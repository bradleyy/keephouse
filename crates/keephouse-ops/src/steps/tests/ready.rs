//! When a server may get clients: what it is compared with, and what it is told it lacks.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::plan::StepState;
use keephouse_testkit::{Fault, Kind, On, SimCluster};

use super::state;
use crate::observe::{Service, look, readiness, unready};
use crate::steps::*;
use crate::testing::{cluster, op, run, set, warned};

fn target(sim: &SimCluster) -> Target {
    Target::of(&sim.node("s1r1"))
}

fn ready(sim: &SimCluster) -> WaitReady {
    WaitReady::new(target(sim), Duration::from_secs(60))
}

/// The same table on these servers, as `CREATE ... ON CLUSTER` makes it.
fn add_everywhere(sim: &SimCluster, nodes: &[&str], name: &str) {
    sim.with(|state| {
        state.add_local_table(nodes[0], name, 0);
        let (database, table) = name.split_once('.').unwrap();
        let made = state.machine(nodes[0]).table(name).unwrap().clone();
        for node in &nodes[1..] {
            state.machine_mut(node).clickhouse.database(database).tables.insert(table.into(), made.clone());
        }
    });
}

fn change(sim: &SimCluster, node: &str, table: &str, change: impl FnOnce(&mut keephouse_testkit::state::Table)) {
    sim.with(|state| change(state.machine_mut(node).clickhouse.database("app").tables.get_mut(table).unwrap()));
}

/// Why s1r1 does not get its clients back.
async fn missing(sim: &SimCluster) -> String {
    assert_eq!(state(sim, &ready(sim)).await, StepState::Ready);
    run(sim, vec![Box::new(ready(sim))]).await.unwrap_err().to_string()
}

#[tokio::test(start_paused = true)]
async fn a_table_or_view_that_its_peer_has_keeps_a_server_out() {
    let sim = cluster();
    add_everywhere(&sim, &["s1r2"], "app.report");
    change(&sim, "s1r2", "report", |table| table.engine = "View".into());
    let why = missing(&sim).await;
    assert!(why.contains("app.report is missing; s1r2 has it"), "{why}");

    // The other way round nobody misses anything.
    let sim = cluster();
    add_everywhere(&sim, &["s1r1"], "app.report");
    assert_eq!(state(&sim, &ready(&sim)).await, StepState::Done);
    // Nor do tables behind views, whose names nobody uses.
    add_everywhere(&sim, &["s1r2"], "app..inner_id.0193e4a0");
    assert_eq!(state(&sim, &ready(&sim)).await, StepState::Done);
}

#[tokio::test(start_paused = true)]
async fn a_table_of_the_same_name_that_is_another_one_keeps_a_server_out() {
    let sim = cluster();
    add_everywhere(&sim, &["s1r1", "s1r2"], "app.a");
    add_everywhere(&sim, &["s1r1", "s1r2"], "app.b");
    assert_eq!(state(&sim, &ready(&sim)).await, StepState::Done);
    change(&sim, "s1r1", "a", |table| table.uuid = uuid::Uuid::new_v4().to_string());
    let why = missing(&sim).await;
    assert!(why.contains("app.a is not the same table as on s1r2") && !why.contains("app.b"), "{why}");

    let sim = cluster();
    add_everywhere(&sim, &["s1r1", "s1r2"], "app.a");
    change(&sim, "s1r1", "a", |table| table.engine = "Memory".into());
    let why = missing(&sim).await;
    assert!(why.contains("app.a is a table of the kind Memory, and MergeTree on s1r2"), "{why}");
}

/// Somebody made the tables on each server by hand, so they have an id of their own everywhere.
#[tokio::test(start_paused = true)]
async fn ids_that_never_agreed_do_not_matter() {
    let sim = cluster();
    sim.with(|state| {
        for node in ["s1r1", "s1r2"] {
            state.add_local_table(node, "logs.a", 0);
            state.add_local_table(node, "logs.b", 0);
        }
    });
    assert_eq!(state(&sim, &ready(&sim)).await, StepState::Done);
}

#[tokio::test(start_paused = true)]
async fn an_on_cluster_statement_that_waits_for_it_keeps_a_server_out() {
    let sim = cluster();
    set(&sim, "s1r1", "ddl", "s1r1.sim");
    let why = missing(&sim).await;
    assert!(why.contains("ON CLUSTER statement query-0000000001 has not run on it yet"), "{why}");
    set(&sim, "s1r1", "ddl", "s2r1.sim");
    assert_eq!(state(&sim, &ready(&sim)).await, StepState::Done, "it waits for another server");
    sim.inject(On::next(Kind::Query).matching("distributed_ddl_queue AS q").always(), Fault::Fails("no answer".into()));
    let why = missing(&sim).await;
    assert!(why.contains("nobody knows whether an ON CLUSTER statement waits"), "{why}");
}

/// A restart must not leave a cluster with one server less because of something that was there before.
#[tokio::test(start_paused = true)]
async fn what_it_lacked_before_the_stop_is_told_and_does_not_keep_it_out() {
    let sim = cluster();
    add_everywhere(&sim, &["s1r2"], "app.report");
    let stop = StopService::new(target(&sim), Service::Server, &op());
    let (result, warnings) = warned(&sim, vec![Box::new(stop)]).await;
    result.unwrap();
    assert!(warnings.iter().any(|w| w.contains("app.report is missing; s1r2 has it")), "{warnings:?}");
    run(&sim, vec![Box::new(StartService::new(target(&sim), Service::Server)), Box::new(ready(&sim))]).await.unwrap();
    // What came while it was down does.
    add_everywhere(&sim, &["s1r2"], "app.new");
    let why = missing(&sim).await;
    assert!(why.contains("app.new") && !why.contains("app.report"), "{why}");
}

#[tokio::test(start_paused = true)]
async fn a_server_that_nobody_can_be_compared_with_gets_no_clients() {
    let sim = cluster();
    sim.with(|state| drop(state.machine_mut("s1r1").clickhouse.databases.remove("app")));
    let why = missing(&sim).await;
    assert!(why.contains("app.events is missing; s1r2 has it"), "{why}");
    sim.inject(On::next(Kind::Query).matching("s1r2").always(), Fault::Hangs);
    let why = missing(&sim).await;
    assert!(why.contains("nobody knows what it should have, because s1r2 does not answer"), "{why}");

    // A server that is alone in its shard has nobody to ask, and one that keeps running can still be the
    // best that is left.
    let sim = cluster();
    sim.with(|state| state.terminate_machine("s1r2"));
    sim.with(|state| state.keeper.replicas.values_mut().for_each(|names| names.retain(|name| name != "s1r2")));
    assert_eq!(state(&sim, &ready(&sim)).await, StepState::Done);
    let sim = cluster();
    sim.inject(On::next(Kind::Query).matching("s1r2").always(), Fault::Hangs);
    let topology = sim.op_cx().cloud.topology(&sim.op_cx().cluster).await.unwrap();
    assert_eq!(readiness(&sim.op_cx(), &topology, &sim.node("s1r1")).await.1, [""; 0]);
}

#[tokio::test(start_paused = true)]
async fn a_silent_node_costs_no_more_than_our_patience() {
    let sim = cluster();
    sim.inject(On::next(Kind::Query).matching("s1r1").always(), Fault::Hangs);
    let started = tokio::time::Instant::now();
    let topology = sim.op_cx().cloud.topology(&sim.op_cx().cluster).await.unwrap();
    let (_, why) = readiness(&sim.op_cx(), &topology, &sim.node("s1r1")).await;
    assert!(why.iter().any(|why| why.contains("no answer within 20s")), "{why:?}");
    assert_eq!(started.elapsed(), Duration::from_secs(20));
}

/// The replica as its peer sees it, which `is_readonly` and the queue of the node itself do not show.
#[tokio::test(start_paused = true)]
async fn a_replica_that_its_peer_does_not_see_is_not_ready() {
    let sim = cluster();
    let (node, peer) = (sim.node("s1r1"), sim.node("s1r2"));
    let mut reports = look(&sim.op_cx(), &[&node, &peer]).await;
    let mut why = |change: &dyn Fn(&mut BTreeMap<String, bool>)| {
        let Some(Ok(facts)) = &mut reports[1].server else { panic!("s1r2 does not answer") };
        change(&mut facts.replicas[0].replica_is_active);
        unready(&reports[0], &[&reports[1]])
    };
    assert_eq!(why(&|_| ()), [""; 0]);
    assert_eq!(
        why(&|seen| *seen.get_mut("s1r1").unwrap() = false),
        ["s1r2 does not see this node online for app.events"]
    );
    assert_eq!(
        why(&|seen| seen.retain(|name, _| name != "s1r1")),
        ["s1r2 does not know this node as a replica of app.events"]
    );

    let sim = cluster();
    change(&sim, "s1r1", "events", |table| table.replica.as_mut().unwrap().path = "/tables/other".into());
    let why = missing(&sim).await;
    assert!(why.contains("app.events has another Keeper path than on s1r2"), "{why}");
}
