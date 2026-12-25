//! `kh status` against the simulator: what is unknown must show, and what only looks healthy must not.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::{DISKS, GRANTS, LOADER, LOG, TIME_ZONE, Told, cluster, loader, replicas, row, waits};
use keephouse_core::cloud::Traffic;
use keephouse_core::keeper::{Member, MemberRole};
use keephouse_core::{NodeState, tags};
use keephouse_doctor::report::Limits;
use keephouse_doctor::status::{ClusterStatus, Difference, Health, NodeStatus, Probe, ServerStatus, TableStatus, read};
use keephouse_testkit::{Fault, Kind, On, SimCluster};
use serde_json::json;
use tokio::time::Instant;

async fn status(sim: &SimCluster) -> ClusterStatus {
    let status = read(&sim.check_cx(), sim, &Limits::default()).await;
    sim.journal().assert_all_answered();
    status
}

/// The same with a Keeper of the test's own.
async fn with_keeper(sim: &SimCluster, keeper: Told) -> ClusterStatus {
    let mut cx = sim.check_cx();
    cx.keeper = Arc::new(keeper);
    read(&cx, sim, &Limits::default()).await
}

fn node<'a>(status: &'a ClusterStatus, name: &str) -> &'a NodeStatus {
    status.nodes.iter().find(|n| n.node.name == name).unwrap()
}

#[track_caller]
fn server<'a>(status: &'a ClusterStatus, name: &str) -> &'a ServerStatus {
    node(status, name).server.as_ref().unwrap().seen().unwrap()
}

#[track_caller]
fn tables<'a>(status: &'a ClusterStatus, name: &str) -> &'a TableStatus {
    server(status, name).tables.seen().unwrap()
}

fn shard<'a>(status: &'a ClusterStatus, name: &str) -> (Health, &'a str) {
    let shard = status.shards.iter().find(|s| s.shard == name).unwrap();
    (shard.health, &shard.line)
}

fn keeper(status: &ClusterStatus) -> (Health, &str) {
    (status.keeper.health, &status.keeper.line)
}

#[tokio::test(start_paused = true)]
async fn a_healthy_cluster() {
    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r2").in_traffic = false);
    let status = status(&sim).await;

    let names: Vec<_> = status.nodes.iter().map(|n| n.node.name.as_str()).collect();
    assert_eq!(names, ["s1r1", "s1r2", "s2r1", "s2r2"]);
    assert_eq!(shard(&status, "1"), (Health::Healthy, "2 of 2 replicas in sync"));
    assert_eq!(shard(&status, "2"), (Health::Healthy, "2 of 2 replicas in sync"));
    assert_eq!(keeper(&status), (Health::Healthy, "3 of 3 members answer, s1r1 leads"));
    assert_eq!(server(&status, "s1r1").version, "26.8.74.6");
    let disks = server(&status, "s1r1").disks.seen().unwrap();
    assert_eq!((disks[0].total_bytes, disks[0].free_bytes), (Some(1_000_000), Some(400_000)));
    let expected = TableStatus {
        replicated: 1,
        readonly: 0,
        lag_secs: Probe::Seen(0),
        queue_size: 0,
        waiting_secs: Probe::Seen(0),
        log_unread: Probe::Seen(0),
        missing: Probe::Seen(0),
        apart: Probe::Seen(0),
        same_replica_as: vec![],
    };
    assert_eq!(tables(&status, "s2r2"), &expected);
    assert_eq!(node(&status, "s1r1").traffic, Some(Probe::Seen(Traffic::Serving)));
    assert_eq!(node(&status, "s1r2").traffic, Some(Probe::Seen(Traffic::Out)));
    assert_eq!(node(&status, "s1r1").differences, Probe::Seen(vec![]));
    let role = |name| node(&status, name).keeper.as_ref().map(|k| k.seen().unwrap().role);
    assert_eq!(
        (role("s1r1"), role("s1r2"), role("s2r2")),
        (Some(MemberRole::Leader), Some(MemberRole::Follower), None)
    );
    assert!(status.notes.is_empty());

    let text = serde_json::to_string(&status).unwrap();
    assert_eq!(serde_json::from_str::<ClusterStatus>(&text).unwrap(), status, "it reads back as it was written");
}

#[tokio::test(start_paused = true)]
async fn the_json_is_stable() {
    let sim = cluster();
    sim.with(|state| state.stop_machine("s1r2"));
    let mut json = serde_json::to_value(status(&sim).await).unwrap();
    // The node itself is described in keephouse-core. Ids and times differ from run to run.
    json["checked_at"].take();
    json["nodes"].as_array_mut().unwrap().truncate(2);
    for node in json["nodes"].as_array_mut().unwrap() {
        let name = node["node"]["name"].take();
        node["node"] = json!({ "name": name });
    }
    // Another crate of the workspace can make serde_json keep the order in which keys were added.
    insta::with_settings!({ sort_maps => true }, { insta::assert_json_snapshot!(json) });
}

#[tokio::test(start_paused = true)]
async fn a_dead_node_is_unknown_in_every_part() {
    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r2").reachable = false);
    let status = status(&sim).await;
    let dead = node(&status, "s1r2");
    assert!(matches!(dead.server, Some(Probe::Unknown(_))), "{dead:#?}");
    assert!(matches!(dead.keeper, Some(Probe::Unknown(_))), "{dead:#?}");
    assert!(matches!(dead.differences, Probe::Unknown(_)), "{dead:#?}");
    let line = "0 of 2 replicas in sync; s1r1 keeps up, but it may lack tables that only s1r2 has; \
                s1r2 could not be asked";
    assert_eq!(shard(&status, "1"), (Health::Degraded, line));
    assert_eq!(shard(&status, "2").0, Health::Healthy);
    let line = "2 of 3 members answer, s1r1 leads; s1r2 does not answer; Keeper stops if one more fails";
    assert_eq!(keeper(&status), (Health::Degraded, line));
}

#[tokio::test(start_paused = true)]
async fn a_frozen_node_does_not_hold_up_the_rest() {
    let sim = cluster();
    for kind in [Kind::Query, Kind::KeeperStatus] {
        sim.inject(On::next(kind).matching("s1r2").always(), Fault::Hangs);
    }
    let started = Instant::now();
    let status = status(&sim).await;
    assert!(started.elapsed() <= Duration::from_secs(25), "{:?}", started.elapsed());
    sim.assert_faults_used();
    assert_eq!(sim.journal().count("s1r2 keeper"), 1, "it is not asked for the members as well");
    assert!(matches!(node(&status, "s1r2").server, Some(Probe::Unknown(_))));
    assert_eq!(shard(&status, "1").0, Health::Degraded);
    assert_eq!(server(&status, "s1r1").version, "26.8.74.6");
}

#[tokio::test(start_paused = true)]
async fn a_shard_with_no_answer_is_unknown_and_a_stopped_one_fails() {
    let sim = cluster();
    sim.with(|state| {
        state.machine_mut("s1r1").reachable = false;
        state.machine_mut("s1r2").reachable = false;
        state.stop_machine("s2r1");
        state.stop_machine("s2r2");
    });
    let status = status(&sim).await;
    assert_eq!(shard(&status, "1").0, Health::Unknown);
    let line = "0 of 2 replicas in sync; s2r1 is stopped; s2r2 is stopped";
    assert_eq!(shard(&status, "2"), (Health::Failing, line));
    assert_eq!(keeper(&status).0, Health::Unknown, "{}", keeper(&status).1);

    let sim = cluster();
    sim.with(|state| {
        state.stop_machine("s1r1");
        state.machine_mut("s1r2").reachable = false;
    });
    let status = self::status(&sim).await;
    let line = "0 of 2 replicas in sync; s1r1 is stopped; s1r2 could not be asked";
    assert_eq!(shard(&status, "1"), (Health::Unknown, line), "the second one may well serve");
}

/// ClickHouse starts on an empty disk, answers everything, and reports no lag and no queue.
#[tokio::test(start_paused = true)]
async fn an_empty_node_is_not_in_sync() {
    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r2").clickhouse.databases.clear());
    let seen = status(&sim).await;
    assert_eq!(tables(&seen, "s1r2").lag_secs, Probe::Seen(0));
    assert_eq!(tables(&seen, "s1r2").missing, Probe::Seen(1));
    assert_eq!(shard(&seen, "1"), (Health::Degraded, "1 of 2 replicas in sync; s1r2 lacks 1 of 1 tables"));

    // Without its peer nobody can say that a table is missing, but the other shard makes it doubtful.
    sim.with(|state| state.machine_mut("s1r1").reachable = false);
    let seen = status(&sim).await;
    assert_eq!(shard(&seen, "1").0, Health::Unknown, "{}", shard(&seen, "1").1);
    assert!(shard(&seen, "1").1.contains("s1r2 has no replicated tables"), "{}", shard(&seen, "1").1);
}

#[tokio::test(start_paused = true)]
async fn a_new_cluster_without_tables_is_healthy_and_says_so() {
    let sim = cluster();
    sim.with(|state| state.machines.iter_mut().for_each(|m| m.clickhouse.databases.clear()));
    let status = status(&sim).await;
    assert_eq!(shard(&status, "1"), (Health::Healthy, "2 of 2 replicas in sync, no replicated tables"));
}

/// The same statement run again on a new node gives the table a new UUID, and so a Keeper path of its own.
#[tokio::test(start_paused = true)]
async fn a_table_with_its_own_keeper_path_does_not_replicate() {
    let sim = SimCluster::shape(1, 3).table("app.events", 5).build();
    common::answers(&sim);
    let split = |node: &str| {
        sim.with(|state| {
            let replica = state.machine_mut(node).clickhouse.table_mut("app.events").unwrap().replica.as_mut().unwrap();
            replica.path = format!("/clickhouse/tables/of-{node}/1");
            let (path, name) = (replica.path.clone(), replica.name.clone());
            state.keeper.replicas.entry(path).or_default().insert(name);
        });
    };
    split("s1r3");
    let seen = status(&sim).await;
    assert_eq!((&tables(&seen, "s1r1").apart, &tables(&seen, "s1r3").apart), (&Probe::Seen(0), &Probe::Seen(1)));
    let line = "2 of 3 replicas in sync; s1r3 does not replicate 1 of 1 tables with its peers";
    assert_eq!(shard(&seen, "1"), (Health::Degraded, line));

    // With a path each, nobody has a copy, and there is no telling which one is right.
    split("s1r2");
    let seen = status(&sim).await;
    assert_eq!(shard(&seen, "1").0, Health::Failing, "{}", shard(&seen, "1").1);
}

#[tokio::test(start_paused = true)]
async fn a_replica_without_keeper_says_no_delay_and_is_not_believed() {
    let sim = cluster();
    // What 26.8 reports soon after it lost Keeper: writable, no delay, no queue, no replicas.
    replicas(&sim, |name| {
        if name != "s1r2" {
            return vec![];
        }
        vec![
            ("log_entries_behind", json!(null)),
            ("total_replicas", json!(0)),
            ("active_replicas", json!(0)),
            ("zookeeper_exception", json!("Coordination error: Connection loss")),
        ]
    });
    let status = status(&sim).await;
    assert!(matches!(tables(&status, "s1r2").lag_secs, Probe::Unknown(_)));
    assert!(matches!(tables(&status, "s1r2").log_unread, Probe::Unknown(_)));
    let line = "1 of 2 replicas in sync; s1r2 cannot say how far behind it is";
    assert_eq!(shard(&status, "1"), (Health::Degraded, line));
}

#[tokio::test(start_paused = true)]
async fn lag_and_read_only_tables_show() {
    let sim = cluster();
    sim.with(|state| {
        state.lag("s1r2", Duration::from_secs(75), None);
        state.lag("s2r1", Duration::from_secs(30), None);
        state.machine_mut("s2r2").clickhouse.table_mut("app.events").unwrap().replica.as_mut().unwrap().readonly = true;
    });
    let status = status(&sim).await;
    assert_eq!(tables(&status, "s1r2").lag_secs, Probe::Seen(75));
    assert_eq!(tables(&status, "s1r2").queue_size, 1);
    assert_eq!(shard(&status, "1"), (Health::Degraded, "1 of 2 replicas in sync; s1r2 is 75 s behind"));
    assert_eq!(tables(&status, "s2r2").readonly, 1);
    assert_eq!(shard(&status, "2"), (Health::Degraded, "1 of 2 replicas in sync; s2r2 is read-only in 1 of 1 tables"));
}

/// `absolute_delay` counts inserts only. ch2 of a real cluster reported 0 for 100 s while it lacked a
/// partition of a million rows and a column.
#[tokio::test(start_paused = true)]
async fn waiting_work_other_than_a_merge_is_not_in_sync() {
    let line = "1 of 2 replicas in sync; s1r2 has replication work that has waited for 102 s";
    for kind in ["REPLACE_RANGE", "ALTER_METADATA", "MUTATE_PART", "GET_PART", "DROP_RANGE"] {
        let sim = cluster();
        waits(&sim, "s1r2", kind, 102);
        let status = status(&sim).await;
        assert_eq!(shard(&status, "1"), (Health::Degraded, line), "{kind}");
        let tables = tables(&status, "s1r2");
        assert_eq!((&tables.lag_secs, &tables.waiting_secs), (&Probe::Seen(0), &Probe::Seen(102)));
    }
    for (kind, secs) in [("MERGE_PARTS", 6 * 3600), ("GET_PART", 60)] {
        let sim = cluster();
        waits(&sim, "s1r2", kind, secs);
        assert_eq!(shard(&status(&sim).await, "1"), (Health::Healthy, "2 of 2 replicas in sync"), "{kind}");
    }
    let sim = cluster();
    waits(&sim, "s1r2", "GET_PART", 61);
    assert_eq!(shard(&status(&sim).await, "1").0, Health::Degraded);
}

#[tokio::test(start_paused = true)]
async fn a_replica_that_does_not_read_its_log_is_not_in_sync() {
    // At each look the log has 100 more entries, and s1r2 has read this many more.
    let read_by = |entries: u64, replicas_at_the_end: u64| {
        let sim = cluster();
        replicas(&sim, |name| if name == "s1r2" { vec![("log_entries_behind", json!(3))] } else { vec![] });
        let looks = AtomicU64::new(0);
        sim.on_sql(LOG, move |_, _| {
            let look = looks.fetch_add(1, Ordering::Relaxed);
            Ok(row(&[
                ("database", json!("app")),
                ("table", json!("events")),
                ("log_max_index", json!(502 + 100 * look)),
                ("log_pointer", json!(500 + entries * look)),
                ("total_replicas", json!(if look == 0 { 2 } else { replicas_at_the_end })),
            ]))
        });
        sim
    };
    let stuck = status(&read_by(0, 2)).await;
    let line = "1 of 2 replicas in sync; s1r2 does not read the replication log (3 waiting)";
    assert_eq!(shard(&stuck, "1"), (Health::Degraded, line));
    assert_eq!(tables(&stuck, "s1r2").log_unread, Probe::Seen(3));

    let slow = status(&read_by(2, 2)).await;
    assert_eq!(tables(&slow, "s1r2").log_unread, Probe::Seen(1));

    let busy = status(&read_by(90, 2)).await;
    assert_eq!(shard(&busy, "1"), (Health::Healthy, "2 of 2 replicas in sync"), "the 13 left are new");

    let cut_off = status(&read_by(0, 0)).await;
    assert_eq!(shard(&cut_off, "1").1, "1 of 2 replicas in sync; s1r2 cannot say how far behind it is");
}

/// Both serve, so the shard works.
#[tokio::test(start_paused = true)]
async fn a_shard_where_all_are_behind_is_degraded() {
    let sim = cluster();
    sim.with(|state| {
        state.lag("s1r1", Duration::from_secs(61), None);
        state.lag("s1r2", Duration::from_secs(75), None);
        state.lag("s2r1", Duration::from_secs(60), None);
    });
    let status = status(&sim).await;
    let line = "0 of 2 replicas in sync; s1r1 is 61 s behind; s1r2 is 75 s behind";
    assert_eq!(shard(&status, "1"), (Health::Degraded, line));
    assert_eq!(shard(&status, "2").0, Health::Healthy);
}

/// A real replica that was 12 s behind a writer in New York reported a delay of 0, and one in New York
/// 5 hours.
#[tokio::test(start_paused = true)]
async fn ages_mean_nothing_across_time_zones() {
    let zones = |sim: &SimCluster| {
        sim.on_sql(TIME_ZONE, |ask, _| {
            let offset = if ask.machine().name() == "s1r2" { -18000 } else { 0 };
            Ok(row(&[("utc_offset_secs", json!(offset))]))
        });
    };
    let sim = cluster();
    waits(&sim, "s1r2", "GET_PART", 0);
    zones(&sim);
    let seen = status(&sim).await;
    assert!(matches!(&tables(&seen, "s1r2").lag_secs, Probe::Unknown(why) if why.contains("time zones")));
    assert!(matches!(&tables(&seen, "s1r2").waiting_secs, Probe::Unknown(why) if why.contains("time zones")));
    let line = "1 of 2 replicas in sync; s1r2 cannot say how far behind it is";
    assert_eq!(shard(&seen, "1"), (Health::Degraded, line));

    // Nothing waits, so there is no age to get wrong.
    let sim = cluster();
    zones(&sim);
    assert_eq!(shard(&status(&sim).await, "1").0, Health::Healthy);
}

/// A server that was started from a copy of another one's disk takes half of its inserts. Both report no
/// delay, no queue and no missing table.
#[tokio::test(start_paused = true)]
async fn two_servers_that_are_one_replica_are_no_copies() {
    let sim = cluster();
    replicas(&sim, |name| {
        let of = if name == "s1r2" { "s1r1" } else { name };
        vec![("replica_name", json!(of)), ("total_replicas", json!(1)), ("active_replicas", json!(1))]
    });
    let status = status(&sim).await;
    let line = "0 of 2 replicas in sync; s1r1 runs as the same replica as s1r2; s1r2 runs as the same replica as s1r1";
    assert_eq!(shard(&status, "1"), (Health::Failing, line));
    assert_eq!(tables(&status, "s1r1").same_replica_as, ["s1r2"]);
    assert_eq!(shard(&status, "2").0, Health::Healthy);
}

/// The replica that was seen to be incomplete must not turn into a good one when its peer dies.
#[tokio::test(start_paused = true)]
async fn nobody_vouches_for_a_replica_whose_peer_is_silent() {
    let three_tables = || {
        let sim = SimCluster::shape(1, 2).table("app.a", 5).table("app.b", 5).table("app.c", 5).build();
        common::answers(&sim);
        sim
    };
    let sim = three_tables();
    let only_one = |sim: &SimCluster| {
        sim.with(|state| {
            let databases = &mut state.machine_mut("s1r2").clickhouse.databases;
            databases.values_mut().for_each(|db| db.tables.retain(|name, _| name == "a"));
        });
    };
    only_one(&sim);
    assert_eq!(shard(&status(&sim).await, "1").1, "1 of 2 replicas in sync; s1r2 lacks 2 of 3 tables");
    sim.with(|state| state.machine_mut("s1r1").reachable = false);
    let seen = status(&sim).await;
    let line = "0 of 2 replicas in sync; s1r1 could not be asked; \
                s1r2 keeps up, but it may lack tables that only s1r1 has";
    assert_eq!(shard(&seen, "1"), (Health::Degraded, line));
    let left = tables(&seen, "s1r2");
    assert!(matches!((&left.missing, &left.apart), (Probe::Unknown(_), Probe::Unknown(_))), "{left:?}");

    // What is seen to be missing is missing, whatever the silent one has.
    let sim = SimCluster::shape(1, 3).table("app.a", 5).table("app.b", 5).build();
    common::answers(&sim);
    only_one(&sim);
    sim.with(|state| state.stop_machine("s1r3"));
    let seen = status(&sim).await;
    assert_eq!(tables(&seen, "s1r2").missing, Probe::Seen(1));
    assert!(shard(&seen, "1").1.contains("s1r1 keeps up, but it may lack tables that only s1r3 has"));

    // A new node has nothing that the others could lack.
    sim.with(|state| state.machine_mut("s1r3").tags.insert(tags::OP_PHASE.into(), "joining".into()));
    let seen = status(&sim).await;
    assert_eq!(shard(&seen, "1").1, "1 of 3 replicas in sync; s1r2 lacks 1 of 2 tables; s1r3 is stopped");
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_comes_or_goes_is_not_in_sync() {
    let sim = cluster();
    let mut cx = sim.check_cx();
    cx.topology.nodes.iter_mut().for_each(|node| match node.name.as_str() {
        "s1r2" => node.state = NodeState::Pending,
        "s2r2" => node.state = NodeState::Stopping,
        _ => {}
    });
    let status = read(&cx, &sim, &Limits::default()).await;
    assert!(shard(&status, "1").1.ends_with("; s1r2 is still starting"), "{}", shard(&status, "1").1);
    assert!(shard(&status, "2").1.ends_with("; s2r2 is stopping"), "{}", shard(&status, "2").1);
}

#[tokio::test(start_paused = true)]
async fn shards_are_in_the_order_of_their_numbers() {
    let sim = SimCluster::shape(10, 1).table("app.events", 1).build();
    common::answers(&sim);
    let status = status(&sim).await;
    let shards: Vec<_> = status.shards.iter().map(|s| s.shard.as_str()).collect();
    assert_eq!(shards, ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"]);
    assert_eq!(status.nodes.last().unwrap().node.name, "s10r1");
}

#[tokio::test(start_paused = true)]
async fn each_disk_of_the_node_is_told_and_no_object_storage() {
    let sim = cluster();
    sim.on_sql(DISKS, |ask, _| {
        let (is_broken, is_read_only) = (ask.machine().name() == "s1r1", ask.machine().name() == "s1r2");
        let disk = |name: &str, is_remote: bool| {
            row(&[
                ("name", json!(name)),
                ("path", json!("/disk/")),
                ("kind", json!("x")),
                ("total_bytes", json!(null)),
                ("free_bytes", json!(null)),
                ("unreserved_bytes", json!(null)),
                ("keep_free_bytes", json!(0)),
                ("is_remote", json!(is_remote)),
                ("is_read_only", json!(is_read_only)),
                ("is_broken", json!(is_broken)),
            ])
        };
        let (mut disks, more) = (disk("default", false), disk("s3", true));
        disks.rows.extend(more.rows);
        Ok(disks)
    });
    let disks = |status: &ClusterStatus, name: &str| -> Vec<_> {
        let disks = server(status, name).disks.seen().unwrap();
        disks.iter().map(|disk| (disk.name.clone(), disk.is_broken, disk.is_read_only)).collect()
    };
    let read = status(&sim).await;
    assert_eq!(disks(&read, "s1r1"), [("default".to_owned(), true, false)]);
    assert_eq!(disks(&read, "s1r2"), [("default".to_owned(), false, true)]);
    assert_eq!(disks(&read, "s2r1"), [("default".to_owned(), false, false)]);

    // Every server has one. When it shows none, something hides them.
    sim.on_sql(DISKS, |_, _| Ok(keephouse_core::sql::Rows::default()));
    assert!(matches!(server(&status(&sim).await, "s1r1").disks, Probe::Unknown(_)));
}

#[tokio::test(start_paused = true)]
async fn a_cluster_without_machines_is_told_from_an_empty_one() {
    let sim = cluster();
    let mut cx = sim.check_cx();
    cx.topology.nodes.clear();
    let status = read(&cx, &sim, &Limits::default()).await;
    assert_eq!(status.notes, ["no machine is tagged as part of cluster `sim`; check the name"]);
    assert_eq!(keeper(&status).0, Health::Unknown);
}

#[tokio::test(start_paused = true)]
async fn an_old_keeper_gets_a_note() {
    let sim = SimCluster::shape(1, 2).separate_keepers(1).table("app.events", 5).build();
    common::answers(&sim);
    let list: Vec<_> = sim.with(|state| state.keeper.members.values().cloned().collect());
    let name = sim.check_cx().topology.nodes.iter().find(|n| n.keeper_id.is_some()).unwrap().name.clone();
    let mut keeper = Told::just(&[], &[(&name, &list)]);
    keeper.status = Box::new(|_| Box::pin(async { Ok(common::status(MemberRole::Alone, "24.3.1.1")) }));
    let status = with_keeper(&sim, keeper).await;
    assert_eq!(self::keeper(&status).0, Health::Healthy, "{}", self::keeper(&status).1);
    let [note] = status.notes.as_slice() else { panic!("{:?}", status.notes) };
    assert!(note.ends_with(&format!(": {name} (24.3.1.1)")), "{note}");
}

#[tokio::test(start_paused = true)]
async fn tables_are_unknown_while_they_load_and_for_a_user_who_may_not_see_them() {
    let sim = cluster();
    sim.on_sql(LOADER, |ask, _| {
        Ok(match ask.machine().name() {
            "s1r1" => loader(12, 1),
            "s1r2" => loader(0, 2),
            _ => loader(0, 0),
        })
    });
    sim.on_sql(GRANTS, |ask, _| Ok(row(&[("result", json!(u8::from(ask.machine().name() != "s2r1")))])));
    let status = status(&sim).await;
    let reason = |name| match &server(&status, name).tables {
        Probe::Unknown(reason) => reason.as_str(),
        Probe::Seen(tables) => panic!("{name}: {tables:?}"),
    };
    assert!(reason("s1r1").contains("still loading its tables, 12 jobs"), "{}", reason("s1r1"));
    assert!(reason("s1r2").contains("failed to load"), "{}", reason("s1r2"));
    assert!(reason("s2r1").contains("grant it SHOW ON *.*"), "{}", reason("s2r1"));
    assert_eq!(shard(&status, "1").0, Health::Unknown);
    let asked = sim.journal().count("s1r1 query SELECT r.database");
    assert_eq!(asked, 0, "system.replicas hangs while tables load");
}

#[tokio::test(start_paused = true)]
async fn one_part_that_fails_leaves_the_others() {
    let sim = cluster();
    sim.on_sql(DISKS, |ask, _| Err(ask.sql_error(241, "memory limit exceeded")));
    let status = status(&sim).await;
    assert!(matches!(&server(&status, "s1r1").disks, Probe::Unknown(why) if why.contains("memory limit")));
    assert_eq!(tables(&status, "s1r1").replicated, 1);
}

#[tokio::test(start_paused = true)]
async fn swapped_tags_show() {
    let sim = cluster();
    sim.with(|state| {
        state.machine_mut("s2r1").tags.insert(tags::REPLICA.into(), "s2r2".into());
        state.machine_mut("s2r1").tags.insert(tags::SHARD.into(), "1".into());
        state.machine_mut("s1r2").tags.insert(tags::KEEPER_ID.into(), "9".into());
    });
    let status = status(&sim).await;
    let difference = |what: &str, tags: Option<&str>, live: Option<&str>| Difference {
        what: what.into(),
        tags: tags.map(Into::into),
        live: live.map(Into::into),
    };
    let expected = [difference("shard", Some("1"), Some("2")), difference("replica", Some("s2r2"), Some("s2r1"))];
    assert_eq!(node(&status, "s2r1").differences, Probe::Seen(expected.into()));
    let expected = [difference("keeper-id", Some("9"), Some("2"))];
    assert_eq!(node(&status, "s1r2").differences, Probe::Seen(expected.into()));
    assert_eq!(keeper(&status).0, Health::Degraded, "{}", keeper(&status).1);
}

/// A member that was removed goes on calling itself a follower.
#[tokio::test(start_paused = true)]
async fn a_removed_keeper_member_does_not_pass_for_one() {
    let sim = cluster();
    sim.with(|state| drop(state.keeper.members.remove(&3)));
    let status = status(&sim).await;
    let removed = node(&status, "s2r1").keeper.as_ref().unwrap().seen().unwrap();
    assert_eq!((removed.role, &removed.votes), (MemberRole::Follower, &Probe::Seen(false)));
    let expected = Difference { what: "keeper-id".into(), tags: Some("3".into()), live: None };
    assert_eq!(node(&status, "s2r1").differences, Probe::Seen(vec![expected]));
    let line = "2 of 2 members answer, s1r1 leads; s2r1 is tagged as a Keeper node but is no member; \
                Keeper stops if one more fails";
    assert_eq!(keeper(&status), (Health::Degraded, line));
}

/// For some seconds after its leader froze, a follower answers as if nothing had happened.
#[tokio::test(start_paused = true)]
async fn keeper_without_a_leader_in_sight_is_unknown() {
    let sim = cluster();
    sim.inject(On::next(Kind::KeeperStatus).matching("s1r1").always(), Fault::Hangs);
    let status = status(&sim).await;
    let line = "2 of 3 members answer, no leader seen; s1r1 does not answer; Keeper stops if one more fails";
    assert_eq!(keeper(&status), (Health::Unknown, line));

    let sim = cluster();
    for follower in ["s1r2", "s2r1"] {
        sim.inject(On::next(Kind::KeeperStatus).matching(follower).always(), Fault::Hangs);
    }
    let status = self::status(&sim).await;
    let line = "1 of 3 members answer, s1r1 leads; s1r2 does not answer; s2r1 does not answer";
    assert_eq!(keeper(&status), (Health::Unknown, line), "a leader without a majority in sight proves nothing");
}

/// After a replacement the host name belongs to the new machine, and the old one must not borrow its vote.
#[tokio::test(start_paused = true)]
async fn a_replaced_keeper_node_is_told_apart_from_its_successor() {
    let sim = cluster();
    sim.with(|state| {
        let host = state.machine("s2r1").host().to_owned();
        let mut successor = state.keeper.members.remove(&3).unwrap();
        successor.id = 4;
        successor.host.clone_from(&host);
        state.keeper.members.insert(4, successor);
        let new = &mut state.machine_mut("s2r2").tags;
        new.extend([
            (tags::ROLES.to_owned(), "server+keeper".to_owned()),
            (tags::KEEPER_ID.to_owned(), "4".to_owned()),
            (tags::HOST.to_owned(), host),
        ]);
    });
    let status = status(&sim).await;
    let old = node(&status, "s2r1").keeper.as_ref().unwrap().seen().unwrap();
    assert_eq!(old.votes, Probe::Seen(false));
    let expected = Difference { what: "keeper-id".into(), tags: Some("3".into()), live: None };
    assert_eq!(node(&status, "s2r1").differences, Probe::Seen(vec![expected]));
}

/// The survivor of a real ensemble says "This instance is not currently serving requests" once it noticed,
/// and lists no members.
#[tokio::test(start_paused = true)]
async fn keeper_without_a_majority_fails() {
    let sim = cluster();
    sim.with(|state| {
        state.stop_machine("s1r1");
        state.stop_machine("s1r2");
    });
    let status = with_keeper(&sim, Told::like_a_real_one(&sim)).await;
    let line = "no Keeper node leads; s1r1 does not answer; s1r2 does not answer; s2r1 runs but has no leader";
    assert_eq!(keeper(&status), (Health::Failing, line));
    let left = node(&status, "s2r1").keeper.as_ref().unwrap();
    assert_eq!(left.seen().unwrap().role, MemberRole::Waiting);
    assert_ne!(shard(&status, "2").0, Health::Healthy, "its tables are read-only now");

    // The one of two that led goes on for a while.
    let status = with_keeper(&sim, Told::just(&[("s2r1", MemberRole::Alone)], &[])).await;
    let line = "no Keeper node leads; s1r1 does not answer; s1r2 does not answer; s2r1 leads nobody";
    assert_eq!(keeper(&status), (Health::Failing, line));
}

/// A real follower says so only while it has a leader. So the ensemble may well work, and it is `kh` that
/// cannot see it.
#[tokio::test(start_paused = true)]
async fn keeper_that_kh_cannot_read_is_unknown() {
    let sim = cluster();
    let status = with_keeper(&sim, Told::just(&[("s1r1", MemberRole::Follower)], &[])).await;
    let line = "1 of 3 Keeper nodes answer, none leads and none can list the members";
    assert_eq!(keeper(&status), (Health::Unknown, line));

    let status = with_keeper(&sim, Told::just(&[("s1r1", MemberRole::Leader)], &[])).await;
    let line = "1 of 3 Keeper nodes answer, s1r1 says it leads, but none can list the members";
    assert_eq!(keeper(&status), (Health::Unknown, line));

    let status = with_keeper(&sim, Told::just(&[], &[])).await;
    assert_eq!(keeper(&status), (Health::Unknown, "none of the 3 Keeper nodes can be read"));
    let of_node = node(&status, "s1r1").keeper.as_ref().unwrap();
    assert!(matches!(of_node, Probe::Unknown(why) if why.contains("no ClickHouse Keeper")), "{of_node:?}");

    // Where `mntr` is not allowed, the members still answer clients.
    let list = members(&sim);
    let all = [("s1r1", list.as_slice()), ("s1r2", &list), ("s2r1", &list)];
    let status = with_keeper(&sim, Told::just(&[], &all)).await;
    let line = "3 of 3 members answer, no leader seen; s1r1 does not say its role; s1r2 does not say its role; \
                s2r1 does not say its role";
    assert_eq!(keeper(&status), (Health::Unknown, line));
}

/// Its Keeper has no leader before it is a member, which says nothing about the ensemble.
#[tokio::test(start_paused = true)]
async fn a_keeper_that_waits_to_join_does_not_make_the_ensemble_fail() {
    let sim = cluster();
    sim.with(|state| {
        state.stop_machine("s1r1");
        state.stop_machine("s1r2");
        state.machine_mut("s2r1").tags.insert(tags::OP_PHASE.into(), "joining".into());
    });
    let status = with_keeper(&sim, Told::like_a_real_one(&sim)).await;
    assert_eq!(keeper(&status), (Health::Unknown, "none of the 3 Keeper nodes can be read"));
}

fn members(sim: &SimCluster) -> Vec<Member> {
    sim.with(|state| state.keeper.members.values().cloned().collect())
}

#[tokio::test(start_paused = true)]
async fn roles_that_do_not_fit_together_show() {
    use MemberRole::{Alone, Follower, Leader, Observer};
    let sim = cluster();
    let list = members(&sim);
    let say = async |first: MemberRole, second: MemberRole| {
        let roles = [("s1r1", first), ("s1r2", second), ("s2r1", Follower)];
        let status = with_keeper(&sim, Told::just(&roles, &[("s1r1", &list)])).await;
        (status.keeper.health, status.keeper.line)
    };
    let (health, line) = say(Leader, Leader).await;
    assert_eq!((health, line.as_str()), (Health::Failing, "3 of 3 members answer, s1r1 and s1r2 all say they lead"));
    let (health, line) = say(Alone, Follower).await;
    assert_eq!(health, Health::Unknown);
    assert!(line.contains("no leader seen; s1r1 leads nobody"), "{line}");
    let (health, line) = say(Leader, Observer).await;
    assert_eq!(health, Health::Degraded);
    assert!(line.contains("2 of 3 members answer, s1r1 leads; s1r2 votes but says it observes"), "{line}");
}

#[tokio::test(start_paused = true)]
async fn a_member_without_a_vote_counts_for_no_majority_but_shows_when_it_is_down() {
    let sim = cluster();
    sim.with(|state| state.keeper.members.get_mut(&3).unwrap().votes = false);
    let seen = status(&sim).await;
    let line = "2 of 2 members answer, s1r1 leads; Keeper stops if one more fails";
    assert_eq!(keeper(&seen), (Health::Healthy, line));
    let learner = node(&seen, "s2r1").keeper.as_ref().unwrap().seen().unwrap();
    assert_eq!((learner.role, &learner.votes), (MemberRole::Observer, &Probe::Seen(false)));

    sim.with(|state| state.stop_machine("s2r1"));
    let line = "2 of 2 members answer, s1r1 leads; s2r1, which has no vote, does not answer; \
                Keeper stops if one more fails";
    assert_eq!(keeper(&status(&sim).await), (Health::Degraded, line));
}

/// After somebody moved a host name without moving the member.
#[tokio::test(start_paused = true)]
async fn a_member_under_another_host_name_shows() {
    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r2").tags.insert(tags::HOST.into(), "elsewhere".into()));
    let live = members(&sim)[1].host.clone();
    let status = with_keeper(&sim, Told::just(&[], &[("s1r1", &members(&sim))])).await;
    let expected = Difference { what: "keeper-host".into(), tags: Some("elsewhere".into()), live: Some(live) };
    assert_eq!(node(&status, "s1r2").differences, Probe::Seen(vec![expected]));
}

#[tokio::test(start_paused = true)]
async fn keeper_nodes_that_disagree_are_a_failure() {
    use MemberRole::{Alone, Follower, Leader};
    let sim = cluster();
    let list = members(&sim);
    let roles = [("s1r1", Leader), ("s1r2", Follower), ("s2r1", Alone)];
    // Two halves that each go on alone, after somebody forced a recovery.
    let lists = [("s1r1", list.as_slice()), ("s1r2", &list), ("s2r1", &list[2..])];
    let status = with_keeper(&sim, Told::just(&roles, &lists)).await;
    let (health, line) = keeper(&status);
    assert_eq!(health, Health::Failing);
    assert_eq!(line, "the Keeper nodes name different members: s1r1 says 1, 2, 3; s1r2 says 1, 2, 3; s2r1 says 3");
    assert!(matches!(node(&status, "s1r1").keeper.as_ref().unwrap().seen().unwrap().votes, Probe::Unknown(_)));
}

/// `kh node replace` changes the members twice, and the nodes learn of it one after the other. The order
/// in which they list them makes no difference.
#[tokio::test(start_paused = true)]
async fn a_member_that_is_being_added_is_no_split() {
    use MemberRole::{Follower, Leader};
    let sim = cluster();
    let list = members(&sim);
    let mut keeper = Told::just(&[("s1r1", Leader), ("s1r2", Follower), ("s2r1", Follower)], &[]);
    let started = Instant::now();
    keeper.members = Box::new(move |name| {
        let early = name == "s1r2" && started.elapsed() < Duration::from_secs(2);
        let mut list = if early { list[..2].to_vec() } else { list.clone() };
        if name == "s2r1" {
            list.reverse();
        }
        Box::pin(async { Ok(list) })
    });
    let status = with_keeper(&sim, keeper).await;
    assert_eq!(self::keeper(&status), (Health::Healthy, "3 of 3 members answer, s1r1 leads"));
}

#[tokio::test(start_paused = true)]
async fn a_cluster_without_keeper_nodes_says_so() {
    let sim = SimCluster::shape(1, 1).colocated_keepers(0).build();
    common::answers(&sim);
    let status = status(&sim).await;
    assert_eq!(keeper(&status), (Health::Unknown, "no machine is tagged as a Keeper node"));
}

#[tokio::test(start_paused = true)]
async fn one_replica_has_no_second_copy() {
    let sim = SimCluster::shape(1, 1).table("app.events", 5).build();
    common::answers(&sim);
    let status = status(&sim).await;
    assert_eq!(shard(&status, "1"), (Health::Healthy, "1 of 1 replicas in sync; there is no second copy"));
}
