//! The simulated Keeper ensemble where a test wants more than the walk in `tests/keeper.rs` shows:
//! what a node does to it, losing data, and the lease.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::keeper::{Keeper, Member, MemberRole};
use keephouse_core::lease::{LEASE_TTL, lock_path};
use keephouse_core::sql::{Query, Sql};
use keephouse_core::{Error, Node, tags};
use keephouse_testkit::state::Timing;
use keephouse_testkit::{Fault, Kind, On, SimCluster};
use tokio::time::{Instant, advance};

const SECOND: Duration = Duration::from_secs(1);

/// Another member and its machine, whose Keeper has not joined.
fn joiner(sim: &SimCluster, votes: bool) -> (Member, Node) {
    use keephouse_core::cloud::{Cloud, LaunchRequest};
    let tags = [(tags::HOST, "k4.sim"), (tags::KEEPER_ID, "4")].map(|(k, v)| (k.to_owned(), v.to_owned()));
    let request = LaunchRequest {
        like: sim.node("k1").id,
        name: "k4".into(),
        tags: tags.into(),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: "k4".into(),
    };
    let node = futures_util::future::FutureExt::now_or_never(async {
        let node = sim.launch(&request).await.unwrap();
        sim.point_name("k4.sim", &node.id).await.unwrap();
        node
    });
    (Member { id: 4, host: "k4.sim".into(), raft_port: 9234, votes }, node.unwrap())
}

fn keeper_unit(sim: &SimCluster, node: &str, verb: &'static str) -> impl Future<Output = ()> {
    let (sim, node) = (sim.clone(), sim.node(node));
    async move {
        let script = Script::new("unit", format!("systemctl {verb} clickhouse-keeper"));
        assert!(sim.run(&node, &script).await.unwrap().success());
    }
}

#[tokio::test(start_paused = true)]
async fn a_restart_moves_the_leader_and_takes_a_while() {
    let sim = SimCluster::shape(1, 1).timing(Timing { start: 15 * SECOND, ..Timing::default() }).build();
    assert_eq!(sim.with(|s| s.leader()), Some(1));
    keeper_unit(&sim, "k1", "restart").await;
    assert_ne!(sim.with(|s| s.leader()), Some(1));
    assert!(sim.status(&sim.node("k1")).await.is_err(), "it does not answer yet");
    let before = sim.with(|s| s.keeper.committed);
    sim.create(&sim.node("k2"), "/x", "1").await.unwrap();
    advance(15 * SECOND).await;
    let status = sim.status(&sim.node("k1")).await.unwrap();
    assert!(status.role == MemberRole::Follower && status.last_committed > before, "it caught up: {status:?}");

    // Restarting the next one before the first is back stops the whole ensemble for a while.
    keeper_unit(&sim, "k2", "restart").await;
    keeper_unit(&sim, "k3", "restart").await;
    assert_eq!(sim.with(|s| s.leader()), None);
    let gave_up = sim.get(&sim.node("k1"), "/x").await;
    assert!(matches!(gave_up, Err(Error::Timeout { after, .. }) if after == 10 * SECOND), "{gave_up:?}");
    assert!(sim.get(&sim.node("k1"), "/x").await.is_err());
    advance(5 * SECOND).await;
    assert_eq!(sim.get(&sim.node("k1"), "/x").await.unwrap().unwrap().data, "1", "the others are back");

    // Also when it takes no time at all.
    let sim = SimCluster::shape(1, 1).build();
    keeper_unit(&sim, "k1", "restart").await;
    assert_ne!(sim.with(|s| s.leader()), Some(1));
}

#[tokio::test(start_paused = true)]
async fn a_member_that_starts_is_deaf_until_it_hears_from_a_leader() {
    let sim = SimCluster::shape(1, 1).build();
    let refused = async |node: &str| {
        let error = sim.status(&sim.node(node)).await.unwrap_err().to_string();
        assert!(error.contains("Connection refused"), "{error}");
    };
    sim.request_remove(&sim.node("k1"), 3).await.unwrap();
    assert_eq!(sim.status(&sim.node("k3")).await.unwrap().role, MemberRole::Follower, "it does not know");
    keeper_unit(&sim, "k3", "restart").await;
    refused("k3").await;

    // One of the two that are left is not enough, and after a restart it does not even answer.
    keeper_unit(&sim, "k1", "stop").await;
    keeper_unit(&sim, "k2", "restart").await;
    refused("k2").await;
    keeper_unit(&sim, "k1", "start").await;
    assert!(sim.status(&sim.node("k2")).await.is_ok());

    // The same when the whole machine was away.
    sim.with(|s| ["k1", "k2"].map(|node| s.stop_machine(node)));
    sim.with(|s| s.start_machine("k2"));
    refused("k2").await;
}

#[tokio::test(start_paused = true)]
async fn a_joiner_follows_long_before_it_has_the_data() {
    let timing = Timing { keeper_change: 3 * SECOND, keeper_catch_up: 20 * SECOND, ..Timing::default() };
    let sim = SimCluster::shape(1, 1).timing(timing).build();
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim, true));
    sim.request_add(&k1, &member, &k4).await.unwrap();
    assert_eq!(sim.members(&k1).await.unwrap().len(), 3, "accepted is not done");
    advance(3 * SECOND).await;
    assert_eq!(sim.members(&k1).await.unwrap().len(), 4);
    let lag = async || {
        // The leader first. The other way round, a cluster that is written to never looks even.
        let goal = sim.status(&k1).await.unwrap().last_committed;
        let status = sim.status(&sim.node("k4")).await.unwrap();
        assert_eq!(status.role, MemberRole::Follower);
        goal.saturating_sub(status.last_committed)
    };
    assert!(lag().await > 0);
    sim.request_leadership(&sim.node("k4")).await.unwrap();
    assert_eq!(sim.with(|s| s.leader()), Some(1), "it is asked, and cannot");
    advance(20 * SECOND).await;
    assert_eq!(lag().await, 0);
    let joiner_first = sim.status(&sim.node("k4")).await.unwrap().last_committed;
    assert!(joiner_first < sim.status(&k1).await.unwrap().last_committed);
}

/// The second request comes before the first has taken effect.
#[tokio::test(start_paused = true)]
async fn changes_of_the_members_queue_up() {
    let timing = Timing { keeper_change: 3 * SECOND, ..Timing::default() };
    let sim = SimCluster::shape(1, 1).timing(timing).build();
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim, true));
    let ids = async || sim.members(&k1).await.unwrap().iter().map(|m| m.id).collect::<Vec<_>>();
    let refused = |result: Result<(), Error>| {
        let error = result.unwrap_err().to_string();
        assert!(error.contains("Bad arguments"), "{error}");
    };
    sim.request_remove(&k1, 3).await.unwrap();
    refused(sim.request_remove(&k1, 3).await);
    sim.request_add(&k1, &member, &k4).await.unwrap();
    refused(sim.request_add(&k1, &member, &k4).await);
    for expected in [&[1, 2, 3][..], &[1, 2], &[1, 2, 4]] {
        assert_eq!(ids().await, expected);
        advance(3 * SECOND).await;
    }
    // One host cannot be two members, and one id not two hosts.
    refused(sim.request_add(&k1, &Member { id: 5, ..member.clone() }, &k4).await);
    refused(sim.request_add(&k1, &Member { host: "k1.sim".into(), ..member }, &k4).await);
    assert_eq!(ids().await, [1, 2, 4]);
}

#[tokio::test(start_paused = true)]
async fn a_learner_does_not_count() {
    let sim = SimCluster::shape(1, 1).build();
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim, false));
    sim.request_add(&k1, &member, &k4).await.unwrap();
    assert_eq!(sim.status(&sim.node("k4")).await.unwrap().role, MemberRole::Observer);
    for node in ["k4", "k3"] {
        keeper_unit(&sim, node, "stop").await;
    }
    assert!(sim.members(&k1).await.is_ok(), "two of three voters, whatever became of the learner");
    keeper_unit(&sim, "k4", "start").await;
    keeper_unit(&sim, "k2", "stop").await;
    assert!(sim.members(&k1).await.is_err(), "one of three voters, whatever the learner says");
}

#[tokio::test]
async fn a_member_without_the_setting_cannot_change_the_ensemble() {
    let sim = SimCluster::shape(1, 1).build();
    sim.with(|s| s.machine_mut("k1").keeper.as_mut().unwrap().reconfiguration = false);
    let error = sim.request_remove(&sim.node("k1"), 3).await.unwrap_err();
    assert!(error.to_string().contains("Unimplemented"), "{error}");
    assert_eq!(sim.status(&sim.node("k1")).await.unwrap().reconfiguration_enabled, Some(false));
    sim.request_remove(&sim.node("k2"), 3).await.unwrap();
    assert_eq!(sim.members(&sim.node("k1")).await.unwrap().len(), 2);
}

/// A member that comes back with its id and an empty disk may vote for a state that lacks what the
/// others had acknowledged.
#[tokio::test]
async fn an_empty_disk_under_an_old_id_loses_writes() {
    let sim = SimCluster::shape(1, 1).table("app.events", 1).build();
    keeper_unit(&sim, "k1", "stop").await;
    sim.create(&sim.node("k2"), "/acknowledged", "by k2 and k3").await.unwrap();
    sim.with(|s| {
        s.stop_machine("k3");
        s.machine_mut("k2").keeper.as_mut().unwrap().committed = 0; // Its disk was replaced.
    });
    assert!(!sim.with(|s| s.keeper.lost_writes), "one of three cannot decide anything");
    keeper_unit(&sim, "k1", "start").await;
    assert!(sim.with(|s| s.keeper.lost_writes));
    assert_eq!(sim.with(|s| s.leader()), Some(1), "the one with more of the data leads");
}

/// Keeper writes to the disk of the machine itself, so a stop that erases the local data disks takes nothing from it.
#[tokio::test]
async fn an_ensemble_knows_nothing_only_when_its_own_disks_are_empty() {
    for is_replaced in [false, true] {
        let sim = SimCluster::shape(1, 2).table("app.events", 1).local_disks().build();
        sim.create(&sim.node("k1"), "/x", "1").await.unwrap();
        sim.with(|s| {
            for node in ["k1", "k2", "k3"] {
                s.stop_machine(node);
                if is_replaced {
                    s.machine_mut(node).keeper.as_mut().unwrap().committed = 0;
                }
            }
            for node in ["k1", "k2", "k3"] {
                s.start_machine(node);
            }
        });
        let key = sim.get(&sim.node("k1"), "/x").await.unwrap();
        assert_eq!(key.map(|key| key.data), (!is_replaced).then(|| "1".to_owned()));
        let readonly = Query::new("SELECT is_readonly FROM system.replicas");
        let rows = sim.query(&sim.node("s1r1"), &readonly).await.unwrap().rows;
        assert_eq!(rows, [[serde_json::json!(u8::from(is_replaced))]], "whether the replica is still registered");
    }
}

#[tokio::test(start_paused = true)]
async fn the_lock_keeps_a_second_run_out() {
    let sim = SimCluster::shape(1, 1).build();
    let first = sim.locked_cx("restart").await.unwrap();
    let second = sim.locked_cx("upgrade");
    let working = async {
        for step in ["one", "two", "three", "four", "five", "six"] {
            first.lease.renew(step).await.unwrap();
            tokio::time::sleep(LEASE_TTL / 4).await;
        }
    };
    let Err(Error::Locked(holder)) = tokio::join!(second, working).0 else { panic!("both runs hold the lock") };
    assert!(holder.contains("restart"), "{holder}");
    first.lease.release().await.unwrap();
    let started = Instant::now();
    let second = sim.locked_cx("upgrade").await.unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO, "a lock that was given back is free at once");
    second.lease.release().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_dead_holder_costs_one_period() {
    let sim = SimCluster::shape(1, 1).build();
    drop(sim.locked_cx("restart").await.unwrap());
    let key = lock_path("sim");
    assert!(sim.with(|s| s.keeper.keys[&key].data.contains("restart")), "it left its key behind");
    let started = Instant::now();
    let next = sim.locked_cx("restart").await.unwrap();
    assert_eq!(started.elapsed(), LEASE_TTL);
    assert_eq!(sim.with(|s| s.keeper.keys[&key].version), 1);
    next.lease.release().await.unwrap();
}

/// A rolling restart of Keeper is what keephouse does, so its own lock must live through one.
#[tokio::test(start_paused = true)]
async fn the_lock_survives_a_rolling_restart_of_keeper() {
    let sim = SimCluster::shape(1, 1).timing(Timing { start: 10 * SECOND, ..Timing::default() }).build();
    let cx = sim.locked_cx("restart").await.unwrap();
    for node in ["k1", "k2", "k3"] {
        keeper_unit(&sim, node, "restart").await;
        cx.lease.renew(node).await.unwrap();
        advance(10 * SECOND).await;
    }
    sim.inject(On::next(Kind::KeeperSet), Fault::ReplyLost);
    cx.lease.renew("a lost reply").await.unwrap();
    assert_eq!(sim.with(|s| s.keeper.keys[&lock_path("sim")].version), 4);
    sim.assert_faults_used();
}

/// The simulator answers as keephouse-keeper does. `tests/keeper.rs` shows what Keeper itself makes of such a joiner.
#[tokio::test(start_paused = true)]
async fn an_unfit_joiner_is_refused() {
    type Change = fn(&mut keephouse_testkit::state::State);
    let unfit: [(&str, Change); 7] = [
        ("part of an ensemble", |s| s.machine_mut("k4").keeper.as_mut().unwrap().joined = true),
        ("was in an ensemble before", |s| s.machine_mut("k4").keeper.as_mut().unwrap().committed = 5),
        ("enable_reconfiguration", |s| s.machine_mut("k4").keeper.as_mut().unwrap().reconfiguration = false),
        ("server_id is 9", |s| s.machine_mut("k4").keeper.as_mut().unwrap().id = 9),
        ("raft_configuration", |s| s.machine_mut("k4").keeper.as_mut().unwrap().lists = [1, 2, 4].into()),
        ("raft_configuration", |s| s.machine_mut("k4").keeper.as_mut().unwrap().lists = (1..=8).collect()),
        ("raft_configuration", |s| s.machine_mut("k4").keeper.as_mut().unwrap().lists = [1, 2, 3].into()),
    ];
    for (why, change) in unfit {
        let sim = SimCluster::shape(1, 1).build();
        let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim, true));
        sim.with(change);
        match sim.request_add(&k1, &member, &k4).await {
            Err(Error::Refused(all)) => {
                assert!(all[0].rule == "keeper-joiner" && all[0].reason.contains(why), "{why}: {all:?}");
            }
            other => panic!("{why}: {other:?}"),
        }
        advance(60 * SECOND).await;
        assert_eq!(sim.members(&k1).await.unwrap().len(), 3, "{why}");
    }

    let sim = SimCluster::shape(1, 1).build();
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim, true));
    let refused = |result: Result<(), Error>| matches!(result, Err(Error::Refused(_)));
    let other = Member { host: "k5.sim".into(), ..member.clone() };
    assert!(refused(sim.request_add(&k1, &other, &k4).await), "another machine than the member's");
    keephouse_core::cloud::Cloud::point_name(&sim, "k4.sim", &k1.id).await.unwrap();
    assert!(refused(sim.request_add(&k1, &member, &k4).await), "the name leads to another machine");

    // Not fit yet is not the same as unfit.
    keephouse_core::cloud::Cloud::point_name(&sim, "k4.sim", &sim.node("s1r1").id).await.unwrap();
    let nobody = sim.request_add(&k1, &member, &k4).await;
    assert!(nobody.is_err() && !refused(nobody), "the name may lead there in a moment");
    keephouse_core::cloud::Cloud::point_name(&sim, "k4.sim", &k4.id).await.unwrap();
    keeper_unit(&sim, "k4", "stop").await;
    let stopped = sim.request_add(&k1, &member, &k4).await;
    assert!(stopped.is_err() && !refused(stopped), "it may still be starting");
    sim.with(|s| s.machine_mut("k4").reachable = false);
    assert!(matches!(sim.request_add(&k1, &member, &k4).await, Err(Error::NotSent { .. })));
    sim.with(|s| s.machine_mut("k4").reachable = true);
    keeper_unit(&sim, "k4", "start").await;
    sim.request_add(&k1, &member, &k4).await.unwrap();
}

/// A caller must cope with both.
#[tokio::test(start_paused = true)]
async fn a_client_waits_for_the_quorum_only_while_the_member_has_not_noticed() {
    // When the call begins, and whether it gets an answer. The others are back 6 seconds later.
    for (begins, answers) in [(0, true), (4, true), (5, false)] {
        let sim = SimCluster::shape(1, 1).build();
        let k1 = sim.node("k1");
        sim.create(&k1, "/x", "1").await.unwrap();
        sim.with(|s| ["k2", "k3"].map(|name| s.stop_machine(name)));
        tokio::time::sleep(begins * SECOND).await;
        let started = Instant::now();
        let call = async { (sim.get(&k1, "/x").await, started.elapsed()) };
        let ((got, after), ()) = tokio::join!(call, async {
            tokio::time::sleep(6 * SECOND).await;
            sim.with(|s| s.start_machine("k2"));
        });
        match got {
            Ok(key) => assert!(answers && key.unwrap().data == "1" && after >= 6 * SECOND, "begun after {begins} s"),
            Err(error) => {
                assert!(!answers && error.to_string().contains("rejected the connection"), "{begins} s: {error}");
                assert_eq!(after, Duration::ZERO, "begun after {begins} s");
            }
        }
    }
    // Nobody comes back.
    let sim = SimCluster::shape(1, 1).build();
    sim.with(|s| ["k2", "k3"].map(|name| s.stop_machine(name)));
    let gave_up = sim.get(&sim.node("k1"), "/x").await;
    assert!(matches!(gave_up, Err(Error::Timeout { after, .. }) if after == 10 * SECOND), "{gave_up:?}");
}

/// To see what Keeper itself would do, a test switches the questions off.
#[tokio::test(start_paused = true)]
async fn keeper_itself_takes_any_joiner() {
    let sim = SimCluster::shape(1, 1).build();
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim, true));
    sim.with(|s| {
        s.checks_joiners = false;
        s.machine_mut("k4").keeper.as_mut().unwrap().committed = 5;
    });
    sim.request_add(&k1, &member, &k4).await.unwrap();
}

/// A joiner before it is added, and a member without a majority, run and serve nobody.
#[tokio::test(start_paused = true)]
async fn a_keeper_without_a_leader_waits() {
    let sim = SimCluster::shape(1, 1).build();
    let (k1, (_, k4)) = (sim.node("k1"), joiner(&sim, true));
    let shut = sim.status(&k4).await;
    assert!(matches!(shut, Err(Error::Exec { .. })), "its client port is closed at first: {shut:?}");
    advance(180 * SECOND).await;
    let status = sim.status(&k4).await.unwrap();
    assert_eq!((status.role, status.server_id), (MemberRole::Waiting, None));
    assert!(sim.get(&k4, "/x").await.is_err());
    keeper_unit(&sim, "k4", "restart").await;
    assert!(sim.status(&k4).await.is_err(), "it starts from the beginning");
    let status = sim.status(&k1).await.unwrap();
    assert!(status.role == MemberRole::Leader && status.server_id == Some(1), "{status:?}");
    sim.with(|s| ["k2", "k3"].map(|name| s.stop_machine(name)));
    assert_eq!(sim.status(&k1).await.unwrap().role, MemberRole::Waiting);
    assert!(matches!(sim.status(&sim.node("k2")).await, Err(Error::NotSent { .. })), "nobody is there to ask");
}
