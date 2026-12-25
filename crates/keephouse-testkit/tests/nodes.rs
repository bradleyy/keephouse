//! Machines, disks, names and tags of the simulated cluster.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate};
use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::keeper::Keeper;
use keephouse_core::sql::{Query, Sql};
use keephouse_core::{ClusterName, DiskKind, Error, NodeState, Phase, Refusal, tags};
use keephouse_testkit::state::Timing;
use keephouse_testkit::{SimCluster, permit};
use tokio::time::{Instant, advance};

const SECOND: Duration = Duration::from_secs(1);
const LONG: Duration = Duration::from_secs(600);

/// A machine in the place of `old`: the same tags, but for its name.
fn successor(sim: &SimCluster, old: &str, new_data_disk: bool) -> LaunchRequest {
    let tags = [(tags::OP_PHASE, "joining"), (tags::OP_ID, "op-1"), (tags::OP_REPLACES, sim.node(old).id.as_str())]
        .map(|(k, v)| (k.to_owned(), v.to_owned()));
    LaunchRequest {
        like: sim.node(old).id,
        name: format!("{old}-new"),
        tags: tags.into(),
        user_data: String::new(),
        new_data_disk,
        image: None,
        idempotency_token: format!("op-1-{old}"),
    }
}

async fn answers(sim: &SimCluster, node: &str) -> bool {
    sim.query(&sim.node(node), &Query::new("SELECT version()")).await.is_ok()
}

async fn is_active(sim: &SimCluster, node: &str, unit: &str) -> String {
    let script = Script::new("unit", format!("systemctl is-active {unit}"));
    sim.run(&sim.node(node), &script).await.unwrap().stdout.trim_end().to_owned()
}

fn rows(sim: &SimCluster, node: &str) -> u64 {
    sim.with(|s| s.machine(node).table("app.events").map_or(0, keephouse_testkit::state::Table::rows))
}

#[tokio::test(start_paused = true)]
async fn a_network_disk_takes_the_data_to_another_machine() {
    let sim = SimCluster::shape(1, 3).table("app.events", 3).build();
    let old = sim.node("s1r2");
    let disk = old.data_disks.clone().unwrap()[0].id.clone();
    let uuid = |node: &str| sim.with(|s| s.machine(node).clickhouse.server_uuid.clone());
    let keeper_log = |node: &str| sim.with(|s| s.machine(node).keeper.as_ref().unwrap().committed);
    let (server_uuid, log) = (uuid("s1r2"), keeper_log("s1r2"));
    assert!(log > 0);
    for sql in ["CREATE USER app IDENTIFIED BY 'x'", "CREATE ROLE reader"] {
        sim.execute(&old, &Query::new(sql)).await.unwrap();
    }
    let access = |node: &str| {
        let names = |s: &mut keephouse_testkit::state::State| {
            let server = &s.machine(node).clickhouse;
            server.users.keys().cloned().chain(server.roles.iter().cloned()).collect::<Vec<String>>()
        };
        sim.with(names)
    };

    let new = sim.launch(&successor(&sim, "s1r2", false)).await.unwrap();
    assert_eq!((new.data_disks, new.zone), (Some(vec![]), old.zone.clone()));
    assert!(!answers(&sim, "s1r2-new").await, "ClickHouse waits for its disk");
    assert_eq!(is_active(&sim, "s1r2-new", "clickhouse-server").await, "inactive");

    sim.stop(&old.id, LONG).await.unwrap();
    assert!(!answers(&sim, "s1r2").await);
    sim.with(|s| s.insert("s1r1", "app.events", 7));
    assert_eq!(rows(&sim, "s1r2"), 3000, "a stopped machine keeps its data and gets no more");
    sim.detach_disk(&old.id, &disk, LONG).await.unwrap();
    sim.with(|s| {
        assert!(s.machine("s1r2").clickhouse.databases.is_empty());
        assert_eq!(s.disk(&disk).unwrap().0.data.roles.len(), 1);
        assert_eq!(s.disk(&disk).unwrap().0.data.databases["app"].tables["events"].rows(), 3000);
    });
    sim.attach_disk(&new.id, &disk, LONG).await.unwrap();
    assert!(answers(&sim, "s1r2-new").await);
    assert_eq!(uuid("s1r2-new"), server_uuid, "the same server, on another machine");
    assert_eq!(access("s1r2-new"), ["app", "default", "reader"]);
    assert_eq!(access("s1r2"), ["default"], "this user is in a configuration file, not on the disk");
    assert_eq!(rows(&sim, "s1r2-new"), 3007, "it fetches what it missed");
    assert_eq!((keeper_log("s1r2"), keeper_log("s1r2-new")), (log, 0), "Keeper's log is not on this disk");

    sim.terminate(permit(&old)).await.unwrap();
    assert_eq!(rows(&sim, "s1r2-new"), 3007);
}

/// A server that gets the disk finds the dropped table there and deletes it when the time has come.
#[tokio::test(start_paused = true)]
async fn a_dropped_table_goes_along_with_its_disk() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    let old = sim.node("s1r2");
    let disk = old.data_disks.as_ref().unwrap()[0].id.clone();
    let registered = |sim: &SimCluster| sim.with(|s| s.keeper.replicas.values().any(|names| names.contains("s1r2")));
    sim.execute(&old, &Query::new("DROP TABLE app.events")).await.unwrap();
    let new = sim.launch(&successor(&sim, "s1r2", false)).await.unwrap();
    sim.stop(&old.id, LONG).await.unwrap();
    tokio::time::advance(Duration::from_secs(1000)).await;
    assert!(registered(&sim), "no server runs that could delete it");
    sim.detach_disk(&old.id, &disk, LONG).await.unwrap();
    sim.with(|s| {
        assert!(s.machine(old.id.as_str()).clickhouse.dropped.is_empty());
        assert_eq!(s.disk(&disk).unwrap().0.data.dropped[0].name, "events");
    });
    sim.attach_disk(&new.id, &disk, LONG).await.unwrap();
    assert!(!registered(&sim));
}

#[tokio::test]
async fn a_disk_moves_only_when_that_is_safe() {
    let sim = SimCluster::shape(1, 2).build();
    let (one, two) = (sim.node("s1r1"), sim.node("s1r2"));
    let disk = |node: &keephouse_core::Node| node.data_disks.as_ref().unwrap()[0].id.clone();
    let fails = |result: Result<(), Error>, why: &str| {
        let error = result.unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    };
    fails(sim.detach_disk(&one.id, &disk(&one), LONG).await, "the machine is Running, not stopped");
    fails(sim.attach_disk(&two.id, &disk(&one), LONG).await, "attached to i-0001");
    sim.stop(&one.id, LONG).await.unwrap();
    sim.detach_disk(&one.id, &disk(&one), LONG).await.unwrap();
    fails(sim.attach_disk(&two.id, &disk(&one), LONG).await, "the disk is in sim-1a and the machine in sim-1b");
    // It is no longer there, so there is nothing to detach, whoever has it now.
    sim.detach_disk(&one.id, &disk(&one), LONG).await.unwrap();
    sim.detach_disk(&one.id, &disk(&two), LONG).await.unwrap();
    assert_eq!(sim.node("s1r2").data_disks, two.data_disks);
}

#[tokio::test]
async fn stopping_erases_a_local_disk_so_the_trait_refuses() {
    let sim = SimCluster::shape(1, 2).table("app.events", 3).local_disks().build();
    let node = sim.node("s1r2");
    assert_eq!(node.data_disks.as_ref().unwrap()[0].kind, DiskKind::Local);
    let refused = |result: Result<(), Error>| matches!(result, Err(Error::Refused(r)) if r[0].rule == "local-disk");
    assert!(refused(sim.stop(&node.id, LONG).await));
    assert!(answers(&sim, "s1r2").await);

    // Somebody does it in the console. The node comes back and looks fine, but it is a new, empty server.
    let uuid = sim.with(|s| s.machine("s1r2").clickhouse.server_uuid.clone());
    sim.with(|s| s.stop_machine("s1r2"));
    sim.with(|s| s.start_machine("s1r2"));
    assert!(answers(&sim, "s1r2").await);
    let count = Query::new("SELECT count() FROM system.replicas WHERE is_readonly");
    assert_eq!(sim.query(&sim.node("s1r2"), &count).await.unwrap().rows, [[serde_json::json!(0)]]);
    assert_eq!(rows(&sim, "s1r2"), 0);
    assert_ne!(sim.with(|s| s.machine("s1r2").clickhouse.server_uuid.clone()), uuid);

    let sim = SimCluster::shape(1, 2).build();
    sim.with(|s| s.machine_mut("s1r1").disks_unknown = true);
    let node = sim.node("s1r1");
    assert_eq!(node.data_disks, None, "unknown is not the same as none");
    assert!(refused(sim.stop(&node.id, LONG).await));
}

/// s1r2 has two data disks. ClickHouse uses the first one, and "someone" has used `vol-second`.
fn with_two_disks(first: DiskKind, second: DiskKind) -> SimCluster {
    let sim = SimCluster::shape(1, 2).table("app.events", 3).build();
    sim.with(|s| {
        let mut other = s.machine("s1r2").disks[0].clone();
        (other.id, other.kind) = ("vol-second".into(), second);
        other.data.server_uuid = "someone".into();
        let machine = s.machine_mut("s1r2");
        machine.disks[0].kind = first;
        machine.disks.push(other);
    });
    sim
}

#[tokio::test]
async fn each_disk_takes_its_own_data_along() {
    let sim = with_two_disks(DiskKind::Network, DiskKind::Network);
    let node = sim.node("s1r2").id;
    sim.stop(&node, LONG).await.unwrap();
    sim.detach_disk(&node, "vol-second", LONG).await.unwrap();
    assert_eq!(sim.with(|s| s.disk("vol-second").unwrap().0.data.server_uuid.clone()), "someone");
    assert_eq!(rows(&sim, "s1r2"), 3000);
}

/// Each disk loses or keeps its own data, whichever comes first.
#[tokio::test]
async fn stopping_erases_every_local_disk_and_no_other() {
    let (network, local) = (DiskKind::Network, DiskKind::Local);
    for (first, second) in [(network, local), (local, network), (local, local)] {
        let sim = with_two_disks(first, second);
        sim.with(|s| s.stop_machine("s1r2"));
        assert_eq!(rows(&sim, "s1r2") == 0, first == DiskKind::Local, "{first:?} first");
        let left = sim.with(|s| s.machine("s1r2").disks[1].data.server_uuid.clone());
        assert_eq!(left.is_empty(), second == DiskKind::Local, "{second:?} second");
    }
}

#[test]
#[should_panic(expected = "s1r2 was terminated")]
fn a_terminated_machine_cannot_be_stopped() {
    let sim = SimCluster::shape(1, 2).build();
    sim.with(|s| s.terminate_machine("s1r2"));
    sim.with(|s| s.stop_machine("s1r2"));
}

#[tokio::test]
async fn terminating_takes_only_the_disks_that_die_with_the_node() {
    let sim = SimCluster::shape(1, 3).table("app.events", 3).build();
    sim.with(|s| s.machine_mut("s1r1").disks[0].dies_with_node = true);
    let disk = |node: &str| sim.node(node).data_disks.unwrap()[0].id.clone();
    let (first, second) = (disk("s1r1"), disk("s1r2"));
    for node in ["s1r1", "s1r2"] {
        sim.terminate(permit(&sim.node(node))).await.unwrap();
        assert_eq!((sim.node(node).state, sim.node(node).address), (NodeState::Terminated, None));
    }
    sim.with(|s| {
        assert!(s.disk(&first).is_none());
        let (disk, user) = s.disk(&second).unwrap();
        assert!(user.is_none() && disk.data.databases["app"].tables["events"].rows() == 3000);
    });
}

#[tokio::test(start_paused = true)]
async fn a_name_leads_to_one_machine() {
    let sim = SimCluster::shape(1, 1).build();
    let old = sim.node("k2");
    let new = sim.launch(&successor(&sim, "k2", true)).await.unwrap();
    assert_eq!((new.host.as_str(), new.host == old.host), ("k2.sim", true), "both claim the name");
    assert_ne!(new.address, old.address);
    let leads_to = || sim.with(|s| s.resolve("k2.sim").unwrap().id.clone());
    assert_eq!(leads_to(), old.id);

    sim.with(|s| s.manages_names = false);
    assert_eq!(sim.point_name("k2.sim", &new.id).await.unwrap(), NameUpdate::NotManaged);
    assert_eq!(leads_to(), old.id, "the operator has to do it");
    sim.with(|s| s.manages_names = true);
    assert_eq!(sim.point_name("k2.sim", &new.id).await.unwrap(), NameUpdate::Updated);
    assert_eq!(leads_to(), new.id);

    // The other members reach member 2 by that name, so the old machine is out and the new one is in.
    assert!(sim.members(&old).await.is_err());
    assert_eq!(sim.members(&new).await.unwrap().len(), 3);
}

#[tokio::test]
async fn an_operation_leaves_its_traces_in_the_tags() {
    let sim = SimCluster::shape(1, 2).build();
    assert_eq!((sim.node("s1r2").phase, sim.node("s1r2").operation), (Phase::Active, None));
    let new = sim.launch(&successor(&sim, "s1r2", true)).await.unwrap();
    assert_eq!((new.phase, new.operation.as_deref()), (Phase::Joining, Some("op-1")));
    let done = BTreeMap::from([(tags::OP_PHASE.to_owned(), "active".to_owned())]);
    sim.set_tags(&new.id, &done).await.unwrap();
    assert_eq!(sim.node("s1r2-new").phase, Phase::Active);
    assert_eq!(sim.node("s1r2").phase, Phase::Active, "the old node was not touched");
}

#[tokio::test]
async fn a_node_can_be_impossible_to_copy() {
    let sim = SimCluster::shape(1, 2).build();
    let blocker = Refusal::new("elastic-ip", "s1r1 has an Elastic IP");
    sim.with(|s| s.machine_mut("s1r1").mirror_blockers.push(blocker.clone()));
    assert_eq!(sim.mirror_blockers(&sim.node("s1r1").id).await.unwrap(), [blocker]);
    assert_eq!(sim.mirror_blockers(&sim.node("s1r2").id).await.unwrap(), []);
}

/// Every wait can end in the middle of a run that crashed, so the next run sees these states.
#[tokio::test(start_paused = true)]
async fn everything_takes_its_time() {
    let timing = Timing { stop: 40 * SECOND, disk: 8 * SECOND, start: 12 * SECOND, ..Timing::default() };
    let sim = SimCluster::shape(1, 2).timing(timing).build();
    let (node, name) = (sim.node("s1r1"), ClusterName::new("sim"));
    let state = async || sim.topology(&name).await.unwrap().find("s1r1").unwrap().state;

    let restart = Script::new("restart", "systemctl restart clickhouse-server");
    let started = Instant::now();
    sim.run(&node, &restart).await.unwrap();
    assert_eq!(started.elapsed(), 12 * SECOND, "systemctl waits until ClickHouse is ready");
    let gave_up = sim.run(&node, &restart.clone().with_timeout(5 * SECOND)).await;
    assert!(matches!(gave_up, Err(Error::Timeout { .. })), "{gave_up:?}");
    assert_eq!(is_active(&sim, "s1r1", "clickhouse-server").await, "activating");
    assert!(!answers(&sim, "s1r1").await, "it loads its tables");
    advance(7 * SECOND).await;
    assert!(answers(&sim, "s1r1").await);

    assert!(matches!(sim.stop(&node.id, 10 * SECOND).await, Err(Error::Timeout { .. })));
    assert_eq!(state().await, NodeState::Stopping, "it goes on without us");
    let started = Instant::now();
    sim.stop(&node.id, LONG).await.unwrap();
    assert_eq!(started.elapsed(), 30 * SECOND);
    assert_eq!(state().await, NodeState::Stopped);

    let started = Instant::now();
    let disk = &node.data_disks.as_ref().unwrap()[0].id;
    for _ in 0..2 {
        sim.detach_disk(&node.id, disk, LONG).await.unwrap();
    }
    for _ in 0..2 {
        sim.attach_disk(&node.id, disk, LONG).await.unwrap();
    }
    assert_eq!(started.elapsed(), 16 * SECOND, "what is done already takes no time");
}

/// The provider goes on with what a dead run has asked for, and a new run waits for the rest of it.
#[tokio::test(start_paused = true)]
async fn a_disk_that_is_on_its_way_is_waited_for() {
    let build = async || {
        let sim = SimCluster::shape(1, 1).timing(Timing { disk: 8 * SECOND, ..Timing::default() }).build();
        let node = sim.node("s1r1");
        sim.stop(&node.id, LONG).await.unwrap();
        let disk = node.data_disks.unwrap()[0].id.clone();
        (sim, node.id, disk)
    };
    let gave_up = |result: Result<(), Error>| matches!(result, Err(Error::Timeout { .. }));

    let (sim, node, disk) = build().await;
    assert!(gave_up(sim.detach_disk(&node, &disk, 3 * SECOND).await));
    let started = Instant::now();
    sim.detach_disk(&node, &disk, LONG).await.unwrap();
    assert_eq!(started.elapsed(), 5 * SECOND);
    assert!(gave_up(sim.attach_disk(&node, &disk, 3 * SECOND).await));
    let started = Instant::now();
    sim.attach_disk(&node, &disk, LONG).await.unwrap();
    assert_eq!(started.elapsed(), 5 * SECOND);

    let (sim, node, disk) = build().await;
    assert!(gave_up(sim.detach_disk(&node, &disk, 3 * SECOND).await));
    let started = Instant::now();
    sim.attach_disk(&node, &disk, LONG).await.unwrap();
    assert_eq!(started.elapsed(), 13 * SECOND, "first it has to come off");

    let (sim, node, disk) = build().await;
    sim.detach_disk(&node, &disk, LONG).await.unwrap();
    assert!(gave_up(sim.attach_disk(&node, &disk, 3 * SECOND).await));
    let started = Instant::now();
    sim.detach_disk(&node, &disk, LONG).await.unwrap();
    assert_eq!(started.elapsed(), 13 * SECOND, "first it has to arrive");
    assert_eq!(sim.node("s1r1").data_disks.unwrap(), [], "done means that it is off");
}

#[tokio::test(start_paused = true)]
async fn a_disk_has_an_age_and_an_origin() {
    let sim = SimCluster::shape(1, 1).build();
    let facts = |node: &str| {
        let disk = sim.node(node).data_disks.unwrap().remove(0);
        (disk.created_at, disk.from_snapshot)
    };
    let old = facts("s1r1");
    assert_eq!(old, (sim.node("s1r1").launched_at, Some(false)));
    advance(LONG).await;
    let new = sim.launch(&successor(&sim, "s1r1", true)).await.unwrap();
    assert_eq!(facts("s1r1-new"), (new.launched_at, Some(false)));
    assert_eq!(new.launched_at.unwrap().duration_since(old.0.unwrap()).unsigned_abs(), LONG);

    // A provider may not know, or know that somebody restored the disk.
    let set = |created_at, from_snapshot| {
        sim.with(|s| {
            let disk = &mut s.machine_mut("s1r1").disks[0];
            (disk.created_at, disk.from_snapshot) = (created_at, from_snapshot);
        });
    };
    for wanted in [(None, None), (old.0, Some(true))] {
        set(wanted.0, wanted.1);
        assert_eq!(facts("s1r1"), wanted);
    }
}

fn is_refused<T: std::fmt::Debug>(result: Result<T, Error>, rule: &str, texts: &[&str]) {
    let Err(Error::Refused(refusals)) = result else { panic!("not refused: {result:?}") };
    let all = format!("{refusals:?}");
    assert!(refusals.iter().all(|r| r.rule == rule) && texts.iter().all(|text| all.contains(text)), "{all}");
}

/// A machine that left the list would look like one that is gone, so the whole answer is refused.
#[tokio::test(start_paused = true)]
async fn a_machine_with_unreadable_tags_spoils_the_list() {
    let sim = SimCluster::shape(1, 3).build();
    let name = ClusterName::new("sim");
    sim.with(|s| {
        s.machine_mut("s1r2").tags.remove(tags::SHARD);
        s.machine_mut("s1r3").tags.insert(tags::KEEPER_ID.into(), "three".into());
    });
    let odd = ["s1r2", "s1r3"].map(|name| sim.with(|s| s.machine(name).id.to_string()));
    is_refused(sim.topology(&name).await, "identity-tags", &odd.each_ref().map(String::as_str));
    assert_eq!(sim.topology(&ClusterName::new("other")).await.unwrap().nodes, []);
    sim.with(|s| {
        s.machine_mut("s1r2").tags.insert(tags::SHARD.into(), "1".into());
        s.machine_mut("s1r3").tags.insert(tags::KEEPER_ID.into(), "3".into());
    });
    assert_eq!(sim.topology(&name).await.unwrap().nodes.len(), 3);

    let machines = sim.with(|s| s.machines.len());
    let mut request = successor(&sim, "s1r1", true);
    request.tags.insert(tags::KEEPER_ID.into(), "one".into());
    is_refused(sim.launch(&request).await, "identity-tags", &["s1r1-new"]);
    assert_eq!(sim.with(|s| s.machines.len()), machines, "nothing was launched");
}

/// Shard, replica and Keeper id belong to a role, and the marks of an operation to one machine.
#[tokio::test(start_paused = true)]
async fn a_copy_claims_nothing_that_it_is_not() {
    let sim = SimCluster::shape(1, 3).build();
    sim.set_tags(&sim.node("s1r1").id, &[(tags::OP_ID.into(), "op-0".into())].into()).await.unwrap();
    let copy = async |role: Option<&str>| {
        let mut request = successor(&sim, "s1r1", true);
        request.tags = role.map(|role| (tags::ROLES.into(), role.into())).into_iter().collect();
        request.idempotency_token = format!("{role:?}");
        let node = sim.launch(&request).await.unwrap();
        assert_eq!((node.operation, node.phase), (None, Phase::Active), "s1r1 is part of an operation, not its copy");
        (node.shard, node.replica, node.keeper_id)
    };
    let old = sim.node("s1r1");
    assert!(old.shard.is_some() && old.replica.is_some() && old.keeper_id == Some(1));
    assert_eq!(copy(None).await, (old.shard.clone(), old.replica.clone(), Some(1)));
    assert_eq!(copy(Some("server")).await, (old.shard, old.replica, None));
    assert_eq!(copy(Some("keeper")).await, (None, None, Some(1)));
}

#[tokio::test(start_paused = true)]
async fn an_empty_operation_tag_is_no_operation() {
    let sim = SimCluster::shape(1, 1).build();
    let id = sim.node("s1r1").id;
    for (phase, op, seen) in [("retiring", "op-1", (Phase::Retiring, Some("op-1"))), ("", "", (Phase::Active, None))] {
        let tags = [(tags::OP_PHASE, phase), (tags::OP_ID, op)].map(|(k, v)| (k.to_owned(), v.to_owned()));
        sim.set_tags(&id, &tags.into()).await.unwrap();
        let node = sim.node("s1r1");
        assert_eq!((node.phase, node.operation.as_deref()), seen);
    }
}
