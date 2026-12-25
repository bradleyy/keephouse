//! What happens to machines, disks, replicas, Keeper and the lock as time goes by.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::cloud::{Cloud, LaunchRequest};
use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::keeper::{Keeper, Member, MemberRole};
use keephouse_core::lease::{LEASE_TTL, lock_path};
use keephouse_core::sql::{Query, Sql};
use keephouse_core::{ClusterName, DiskKind, Error, Node, tags};
use keephouse_server::system;
use keephouse_testkit::state::{KEEPER_UNIT, SERVER_UNIT, State};
use keephouse_testkit::{SimCluster, permit};
use tokio::time::{Instant, advance};

const SECOND: Duration = Duration::from_secs(1);
const LONG: Duration = Duration::from_secs(600);

/// What it is called, and how to do it.
type Change = (&'static str, fn(&mut State));

const FORGET: &str = "SYSTEM DROP REPLICA 's1r2' FROM TABLE app.events";
const SYNC: &str = "SYSTEM SYNC REPLICA app.events LIGHTWEIGHT";

/// A machine like `like`.
fn request(sim: &SimCluster, like: &str, name: &str, more: &[(&str, &str)]) -> LaunchRequest {
    let mut tags = BTreeMap::from([(tags::HOST.to_owned(), format!("{name}.sim"))]);
    tags.extend(more.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())));
    LaunchRequest {
        like: sim.node(like).id,
        name: name.into(),
        tags,
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: name.into(),
    }
}

/// A new replica `s1r3` with the table of `from`.
async fn third_replica(sim: &SimCluster, from: &str) {
    let request = request(sim, from, "s1r3", &[(tags::REPLICA, "s1r3"), (tags::ROLES, "server")]);
    let new = sim.launch(&request).await.unwrap();
    let create = sim.with(|s| s.machine(from).table("app.events").unwrap().create_query.clone());
    let database = "CREATE DATABASE app UUID '11111111-1111-4111-8111-111111111111' ENGINE = Atomic";
    for sql in [database, &create] {
        sim.execute(&new, &Query::new(sql)).await.unwrap();
    }
}

/// The error code that the node gives, or 0, and after how many seconds.
async fn answer(sim: &SimCluster, node: &str, sql: &str) -> (i32, u64) {
    let started = Instant::now();
    let code = match sim.execute(&sim.node(node), &Query::new(sql).with_timeout(LONG)).await {
        Ok(()) => 0,
        Err(Error::Sql { code: Some(code), .. }) => code,
        Err(other) => panic!("{sql}: {other}"),
    };
    (code, started.elapsed().as_secs())
}

async fn seen(sim: &SimCluster, node: &str) -> system::Replica {
    system::replicas(sim, &sim.node(node)).await.unwrap().remove(0)
}

fn rows(sim: &SimCluster, node: &str) -> u64 {
    sim.with(|s| s.machine(node).table("app.events").unwrap().rows())
}

fn switch(state: &mut State, node: &str, unit: &str, on: bool) {
    state.machine_mut(node).services.insert(unit.into(), on);
}

/// Two of the three Keepers.
fn most_keepers(sim: &SimCluster, on: bool) {
    sim.with(|s| ["k2", "k3"].map(|node| switch(s, node, KEEPER_UNIT, on)));
}

async fn systemctl(sim: &SimCluster, node: &str, command: &str) {
    let script = Script::new("unit", format!("systemctl {command}"));
    assert!(sim.run(&sim.node(node), &script).await.unwrap().success());
}

// Machines and disks

#[tokio::test]
async fn a_network_disk_takes_the_data_along() {
    let sim = SimCluster::shape(1, 3).table("app.events", 3).build();
    let (old, zone) = (sim.node("s1r2"), sim.node("s1r2").zone);
    let disk = old.data_disks.as_ref().unwrap()[0].id.clone();
    let uuid = |node: &str| sim.with(|s| s.machine(node).clickhouse.server_uuid.clone());
    let server_uuid = uuid("s1r2");
    let request = LaunchRequest { new_data_disk: false, ..request(&sim, "s1r2", "new", &[]) };
    let new = sim.launch(&request).await.unwrap();
    assert_eq!((new.data_disks, new.zone), (Some(vec![]), zone));
    let version = Query::new("SELECT version()");
    assert!(sim.query(&sim.node("new"), &version).await.is_err(), "ClickHouse waits for its disk");

    sim.stop(&old.id, LONG).await.unwrap();
    sim.with(|s| s.insert("s1r1", "app.events", 7));
    sim.detach_disk(&old.id, &disk, LONG).await.unwrap();
    sim.attach_disk(&new.id, &disk, LONG).await.unwrap();
    assert!(sim.with(|s| s.machine("s1r2").clickhouse.databases.is_empty()));
    assert_eq!((uuid("new"), rows(&sim, "new")), (server_uuid, 3007), "the same server, and it fetches what it missed");
    // The log of Keeper is not on this disk.
    assert_eq!(sim.with(|s| s.machine("new").keeper.as_ref().unwrap().committed), 0);
}

#[tokio::test]
async fn a_stop_erases_local_disks_so_it_is_refused() {
    let refused = |result: Result<(), Error>| matches!(result, Err(Error::Refused(r)) if r[0].rule == "local-disk");
    let sim = SimCluster::shape(1, 2).table("app.events", 3).local_disks().build();
    assert!(refused(sim.stop(&sim.node("s1r2").id, LONG).await));
    assert_eq!(rows(&sim, "s1r2"), 3000);

    // Somebody does it in the console. The node comes back as a new, empty server.
    let uuid = sim.with(|s| s.machine("s1r2").clickhouse.server_uuid.clone());
    sim.with(|s| s.stop_machine("s1r2"));
    sim.with(|s| s.start_machine("s1r2"));
    sim.with(|s| {
        let server = &s.machine("s1r2").clickhouse;
        assert!(!server.databases.contains_key("app") && server.server_uuid != uuid);
    });

    let sim = SimCluster::shape(1, 2).build();
    sim.with(|s| s.machine_mut("s1r1").disks_unknown = true);
    assert!(refused(sim.stop(&sim.node("s1r1").id, LONG).await));
}

/// Each disk loses or keeps its own data, whichever comes first.
#[tokio::test]
async fn a_stop_erases_no_network_disk() {
    let (network, local) = (DiskKind::Network, DiskKind::Local);
    for (first, second) in [(network, local), (local, network)] {
        let sim = SimCluster::shape(1, 2).table("app.events", 3).build();
        sim.with(|s| {
            let machine = s.machine_mut("s1r2");
            let mut other = machine.disks[0].clone();
            (other.id, other.kind, other.data.server_uuid) = ("vol-second".into(), second, "someone".into());
            machine.disks[0].kind = first;
            machine.disks.push(other);
            s.stop_machine("s1r2");
            let machine = s.machine("s1r2");
            assert_eq!(machine.table("app.events").is_none(), first == local, "{first:?} first");
            assert_eq!(machine.disks[1].data.server_uuid.is_empty(), second == local, "{second:?} second");
        });
    }
}

/// A machine that left the list would look like one that is gone, so the whole answer is refused.
#[tokio::test]
async fn a_machine_with_unreadable_tags_spoils_the_list() {
    let sim = SimCluster::shape(1, 3).build();
    sim.with(|s| {
        s.machine_mut("s1r2").tags.remove(tags::SHARD);
        s.machine_mut("s1r3").tags.insert(tags::KEEPER_ID.into(), "three".into());
    });
    let Err(Error::Refused(refusals)) = sim.topology(&ClusterName::new("sim")).await else { panic!("not refused") };
    let machines: Vec<_> = refusals.iter().map(|r| r.reason.split(':').next().unwrap()).collect();
    assert_eq!((refusals[0].rule.as_str(), machines), ("identity-tags", vec!["machine i-0002", "machine i-0003"]));
    assert_eq!(sim.topology(&ClusterName::new("other")).await.unwrap().nodes, []);
}

// Replicas

#[tokio::test(start_paused = true)]
async fn lag_drains_with_the_clock() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    let see = async || {
        let replica = seen(&sim, "s1r2").await;
        (replica.delay_secs, replica.queue_size, rows(&sim, "s1r2"))
    };
    sim.with(|s| s.lag("s1r2", 300 * SECOND, Some(60 * SECOND)));
    assert_eq!(see().await, (Some(300), 1, 1000));
    advance(30 * SECOND).await;
    assert_eq!(see().await, (Some(150), 1, 1000));
    assert_eq!(answer(&sim, "s1r2", SYNC).await, (0, 30));
    assert_eq!(see().await, (Some(0), 0, 2000));

    sim.with(|s| s.lag("s1r2", 300 * SECOND, None));
    advance(3600 * SECOND).await;
    assert_eq!(see().await, (Some(300), 1, 1000));
}

/// `SYSTEM SYNC REPLICA` guards the removal of a node, so a success must mean that the parts are here.
#[tokio::test(start_paused = true)]
async fn a_sync_never_succeeds_without_the_parts() {
    // The only peers go away while a new replica fetches.
    let sim = SimCluster::shape(1, 2).table("app.events", 4).build();
    sim.with(|s| s.timing.fetch = 100 * SECOND);
    third_replica(&sim, "s1r1").await;
    let (answered, ()) = tokio::join!(answer(&sim, "s1r3", SYNC), async {
        tokio::time::sleep(10 * SECOND).await;
        sim.with(|s| ["s1r1", "s1r2"].map(|node| s.terminate_machine(node)));
    });
    assert_eq!((answered, rows(&sim, "s1r3")), ((159, 300), 0));

    // Keeper loses its majority half way, and before.
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    sim.with(|s| s.lag("s1r2", 300 * SECOND, Some(60 * SECOND)));
    let (answered, ()) = tokio::join!(answer(&sim, "s1r2", SYNC), async {
        tokio::time::sleep(10 * SECOND).await;
        most_keepers(&sim, false);
    });
    assert_eq!((answered.0, rows(&sim, "s1r2")), (236, 1000));
    assert_eq!(answer(&sim, "s1r2", SYNC).await, (242, 0));
}

#[tokio::test(start_paused = true)]
async fn a_sync_gives_up_by_itself() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    sim.with(|s| s.lag("s1r2", 300 * SECOND, Some(60 * SECOND)));
    let started = Instant::now();
    let result = sim.execute(&sim.node("s1r2"), &Query::new(SYNC).setting("receive_timeout", 5)).await;
    assert!(matches!(result, Err(Error::Sql { code: Some(159), .. })), "{result:?}");
    assert_eq!(started.elapsed(), 5 * SECOND);
}

#[tokio::test]
async fn nothing_is_fetched_without_a_quorum() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    most_keepers(&sim, false);
    sim.with(|s| s.insert("s1r1", "app.events", 7));
    assert_eq!(rows(&sim, "s1r2"), 1000);
    most_keepers(&sim, true);
    assert_eq!(rows(&sim, "s1r2"), 1007);
}

#[tokio::test(start_paused = true)]
async fn lag_never_loses_the_last_copy() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    sim.with(|s| ["s1r1", "s1r2"].map(|node| s.lag(node, 300 * SECOND, Some(60 * SECOND))));
    advance(60 * SECOND).await;
    assert_eq!((rows(&sim, "s1r1"), rows(&sim, "s1r2")), (2000, 2000));
}

/// A new replica also learns of a part that its peers know of and never got. It must not look complete.
#[tokio::test(start_paused = true)]
async fn a_new_replica_knows_what_its_peers_wait_for() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    sim.with(|s| {
        s.machine_mut("s1r2").reachable = false;
        s.insert("s1r1", "app.events", 7);
    });
    sim.terminate(permit(&sim.node("s1r1"))).await.unwrap();
    sim.with(|s| s.machine_mut("s1r2").reachable = true);
    third_replica(&sim, "s1r2").await;
    assert_eq!(answer(&sim, "s1r3", SYNC).await, (159, 300));
    assert_eq!((seen(&sim, "s1r3").await.queue_size, rows(&sim, "s1r3")), (1, 2000));
}

// Sessions of the servers with Keeper

/// `s1r1`, `s1r2` and three Keepers, with sessions that outlive a server by 30 seconds.
fn with_sessions() -> SimCluster {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    sim.with(|s| s.timing.keeper_session = 30 * SECOND);
    sim
}

#[tokio::test(start_paused = true)]
async fn a_dead_server_looks_active_until_its_session_is_over() {
    let deaths: [Change; 4] = [
        ("terminated", |s| s.terminate_machine("s1r2")),
        ("stopped", |s| s.stop_machine("s1r2")),
        ("killed", |s| switch(s, "s1r2", SERVER_UNIT, false)),
        ("cut off", |s| s.machine_mut("s1r2").reachable = false),
    ];
    for (what, dies) in deaths {
        let sim = with_sessions();
        // The time counts from the loss, not from the last look.
        advance(100 * SECOND).await;
        sim.with(dies);
        for wait in [29, 1] {
            assert!(seen(&sim, "s1r1").await.replica_is_active["s1r2"], "{what}");
            assert_eq!(answer(&sim, "s1r1", FORGET).await, (305, 0), "{what}");
            advance(wait * SECOND).await;
        }
        assert!(!seen(&sim, "s1r1").await.replica_is_active["s1r2"], "{what}");
        assert_eq!(answer(&sim, "s1r1", FORGET).await, (0, 0), "{what}");
    }

    // A server that shuts down says goodbye.
    let sim = with_sessions();
    systemctl(&sim, "s1r2", "stop clickhouse-server").await;
    assert!(!seen(&sim, "s1r1").await.replica_is_active["s1r2"]);
}

#[tokio::test(start_paused = true)]
async fn without_a_leader_nobody_counts_the_time() {
    let sim = with_sessions();
    sim.with(|s| s.terminate_machine("s1r2"));
    most_keepers(&sim, false);
    advance(100 * SECOND).await;
    most_keepers(&sim, true);
    assert!(seen(&sim, "s1r1").await.replica_is_active["s1r2"], "the new leader gives it the whole time once more");
    advance(30 * SECOND).await;
    assert!(!seen(&sim, "s1r1").await.replica_is_active["s1r2"]);
}

#[tokio::test(start_paused = true)]
async fn a_server_without_keeper_takes_a_while_to_say_so() {
    let sim = with_sessions();
    let see = async || {
        let replica = seen(&sim, "s1r1").await;
        (replica.is_readonly, replica.is_session_expired, replica.total_replicas, replica.delay_secs)
    };
    for sql in [FORGET, SYNC] {
        most_keepers(&sim, false);
        advance(10 * SECOND).await;
        assert_eq!(see().await, (false, false, 0, None));
        assert!(seen(&sim, "s1r1").await.zookeeper_exception.contains("Connection loss"));
        assert_eq!(answer(&sim, "s1r1", sql).await, (999, 20), "{sql}");
        assert_eq!(see().await, (true, true, 0, None));
        most_keepers(&sim, true);
        assert_eq!(see().await, (false, false, 2, Some(0)));
    }
}

/// Somebody removed them, or restored Keeper from an old copy.
#[tokio::test(start_paused = true)]
async fn keys_that_go_under_a_running_server_go_unnoticed() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    let keys = sim.with(|s| std::mem::take(&mut s.keeper.replicas));
    let replica = seen(&sim, "s1r1").await;
    assert_eq!((replica.is_readonly, replica.total_replicas, replica.delay_secs), (false, 0, None));
    assert!(replica.zookeeper_exception.contains("No node"), "{replica:?}");
    assert_eq!(answer(&sim, "s1r1", SYNC).await, (999, 0));

    // It looks for them again when it has a new session.
    most_keepers(&sim, false);
    most_keepers(&sim, true);
    assert!(seen(&sim, "s1r1").await.is_readonly);
    sim.with(|s| s.keeper.replicas = keys);
    assert!(!seen(&sim, "s1r1").await.is_readonly);
}

// The Keeper ensemble

/// Another member and its machine, whose Keeper has not joined.
async fn joiner(sim: &SimCluster) -> (Member, Node) {
    let node = sim.launch(&request(sim, "k1", "k4", &[(tags::KEEPER_ID, "4")])).await.unwrap();
    sim.point_name("k4.sim", &node.id).await.unwrap();
    (Member { id: 4, host: "k4.sim".into(), raft_port: 9234, votes: true }, node)
}

#[tokio::test(start_paused = true)]
async fn a_restart_moves_the_leader_and_takes_a_while() {
    let sim = SimCluster::shape(1, 1).build();
    sim.with(|s| s.timing.start = 15 * SECOND);
    assert_eq!(sim.with(|s| s.leader()), Some(1));
    systemctl(&sim, "k1", "stop clickhouse-keeper").await;
    systemctl(&sim, "k1", "start clickhouse-keeper").await;
    assert_eq!(sim.with(|s| s.leader()), Some(2));
    assert!(sim.status(&sim.node("k1")).await.is_err(), "it does not answer yet");
    advance(15 * SECOND).await;
    assert_eq!(sim.status(&sim.node("k1")).await.unwrap().role, MemberRole::Follower);
}

#[tokio::test(start_paused = true)]
async fn a_joiner_follows_long_before_it_has_the_data() {
    let sim = SimCluster::shape(1, 1).build();
    sim.with(|s| (s.timing.keeper_change, s.timing.keeper_catch_up) = (3 * SECOND, 20 * SECOND));
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim).await);
    sim.request_add(&k1, &member, &k4).await.unwrap();
    assert_eq!(sim.members(&k1).await.unwrap().len(), 3, "accepted is not done");
    advance(3 * SECOND).await;
    assert_eq!(sim.members(&k1).await.unwrap().len(), 4);
    for (caught_up, leader) in [(false, 1), (true, 4)] {
        // The leader first. The other way round, a cluster that is written to never looks even.
        let goal = sim.status(&k1).await.unwrap().last_committed;
        let status = sim.status(&k4).await.unwrap();
        assert_eq!((status.role, status.last_committed >= goal), (MemberRole::Follower, caught_up));
        sim.request_leadership(&k4).await.unwrap();
        assert_eq!(sim.with(|s| s.leader()), Some(leader));
        advance(20 * SECOND).await;
    }
}

/// The second request comes before the first has taken effect.
#[tokio::test(start_paused = true)]
async fn changes_of_the_members_queue_up() {
    let sim = SimCluster::shape(1, 1).build();
    sim.with(|s| s.timing.keeper_change = 3 * SECOND);
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim).await);
    sim.request_remove(&k1, 3).await.unwrap();
    assert!(sim.request_remove(&k1, 3).await.unwrap_err().to_string().contains("Bad arguments"));
    sim.request_add(&k1, &member, &k4).await.unwrap();
    assert!(sim.request_add(&k1, &member, &k4).await.unwrap_err().to_string().contains("Bad arguments"));
    for expected in [&[1, 2, 3][..], &[1, 2], &[1, 2, 4]] {
        let ids: Vec<_> = sim.members(&k1).await.unwrap().iter().map(|m| m.id).collect();
        assert_eq!(ids, expected);
        advance(3 * SECOND).await;
    }
}

/// Keeper writes to the disk of the machine itself, so a stop that erases the local data disks takes nothing from it.
#[tokio::test]
async fn an_ensemble_on_empty_disks_knows_nothing() {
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
        assert_eq!(sim.get(&sim.node("k1"), "/x").await.unwrap().is_none(), is_replaced);
        assert_eq!(seen(&sim, "s1r1").await.is_readonly, is_replaced);
    }
}

#[tokio::test(start_paused = true)]
async fn an_unfit_joiner_is_refused() {
    let unfit: [Change; 5] = [
        ("part of an ensemble", |s| s.machine_mut("k4").keeper.as_mut().unwrap().joined = true),
        ("was in an ensemble before", |s| s.machine_mut("k4").keeper.as_mut().unwrap().committed = 5),
        ("server_id is 9", |s| s.machine_mut("k4").keeper.as_mut().unwrap().id = 9),
        ("raft_configuration", |s| s.machine_mut("k4").keeper.as_mut().unwrap().lists = [1, 2, 4].into()),
        ("which is part of an ensemble", |s| drop(s.names.insert("k4.sim".into(), s.machine("k1").id.clone()))),
    ];
    for (why, change) in unfit {
        let sim = SimCluster::shape(1, 1).build();
        let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim).await);
        sim.with(change);
        let error = sim.request_add(&k1, &member, &k4).await.unwrap_err();
        assert!(matches!(&error, Error::Refused(all) if all[0].reason.contains(why)), "{why}: {error}");
        assert_eq!(sim.members(&k1).await.unwrap().len(), 3, "{why}");
    }

    // Not fit yet is not the same as unfit.
    let sim = SimCluster::shape(1, 1).build();
    let (k1, (member, k4)) = (sim.node("k1"), joiner(&sim).await);
    systemctl(&sim, "k4", "stop clickhouse-keeper").await;
    assert!(matches!(sim.request_add(&k1, &member, &k4).await, Err(Error::Exec { .. })));
    systemctl(&sim, "k4", "start clickhouse-keeper").await;
    sim.request_add(&k1, &member, &k4).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_client_waits_only_while_the_member_has_not_noticed() {
    // When the call begins, and what comes of it. Another member is back 6 seconds after that.
    for (begins, answers) in [(0, true), (4, true), (5, false)] {
        let sim = SimCluster::shape(1, 1).build();
        let k1 = sim.node("k1");
        sim.with(|s| ["k2", "k3"].iter().for_each(|node| s.stop_machine(node)));
        advance(begins * SECOND).await;
        let (got, ()) = tokio::join!(sim.get(&k1, "/x"), async {
            tokio::time::sleep(6 * SECOND).await;
            sim.with(|s| s.start_machine("k2"));
        });
        assert_eq!(got.is_ok(), answers, "begun after {begins} s: {got:?}");
    }
    let sim = SimCluster::shape(1, 1).build();
    sim.with(|s| ["k2", "k3"].iter().for_each(|node| s.stop_machine(node)));
    let gave_up = sim.get(&sim.node("k1"), "/x").await;
    assert!(matches!(gave_up, Err(Error::Timeout { after, .. }) if after == 10 * SECOND), "{gave_up:?}");
}

// The lock

#[tokio::test(start_paused = true)]
async fn the_lock_keeps_a_second_run_out() {
    let sim = SimCluster::shape(1, 1).build();
    let first = sim.locked_cx("restart").await.unwrap();
    let working = async {
        for _ in 0..6 {
            first.lease.renew("work").await.unwrap();
            tokio::time::sleep(LEASE_TTL / 4).await;
        }
    };
    let Err(Error::Locked(holder)) = tokio::join!(sim.locked_cx("upgrade"), working).0 else { panic!("not locked") };
    assert!(holder.contains("restart"), "{holder}");
    first.lease.release().await.unwrap();
    let started = Instant::now();
    sim.locked_cx("upgrade").await.unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_dead_holder_costs_one_period() {
    let sim = SimCluster::shape(1, 1).build();
    drop(sim.locked_cx("restart").await.unwrap());
    let started = Instant::now();
    sim.locked_cx("restart").await.unwrap();
    assert_eq!(started.elapsed(), LEASE_TTL);
    assert_eq!(sim.with(|s| s.keeper.keys[&lock_path("sim")].version), 1);
}
