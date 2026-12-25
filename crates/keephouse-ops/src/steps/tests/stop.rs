//! The stop itself: what came in after the drain, how ClickHouse ended, and what that proves about the
//! data of a node that goes.

use std::time::Duration;

use keephouse_core::Node;
use keephouse_core::exec::Output;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{Step, StepState};
use keephouse_testkit::{Fault, Kind, On, SimCluster};

use super::{blocked, state};
use crate::observe::{Activity, Service, service_state};
use crate::steps::*;
use crate::testing::{cluster, cluster_with_keepers, get, happens_only_with_the_lock, op, run, set, warned};

const PATIENCE: Duration = Duration::from_secs(300);

fn target(sim: &SimCluster) -> Target {
    Target::of(&sim.node("s1r1"))
}

fn stop(sim: &SimCluster) -> StopService {
    StopService::new(target(sim), Service::Server, &op())
}

fn drain(sim: &SimCluster, hand_over: HandOver) -> Vec<Box<dyn Step>> {
    vec![
        Box::new(LeaveTraffic::new(target(sim), &op())),
        Box::new(CloseListeners::new(target(sim), &op())),
        Box::new(WaitQuiet::new(target(sim), &op(), PATIENCE)),
        Box::new(Flush::new(target(sim), &op())),
        Box::new(hand_over),
    ]
}

/// A removal that has come as far as the stop, on a server with an empty table of its own.
async fn drained() -> (SimCluster, Node) {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    sim.with(|state| state.add_local_table("s1r1", "app.staging", 0));
    let mut steps: Vec<Box<dyn Step>> = vec![Box::new(Mark::retiring(target(&sim), &op()))];
    steps.extend(drain(&sim, HandOver::before_removal(target(&sim), &op(), RemovalPolicy::default())));
    run(&sim, steps).await.unwrap();
    (sim, node)
}

fn terminate(node: &Node) -> Terminate {
    Terminate::new(node, &op(), RemovalPolicy::default())
}

fn insert(sim: &SimCluster, table: &str) {
    sim.with(|state| state.insert("s1r1", table, 1000));
}

/// A server that is told to stop while it starts cannot be asked what it has.
#[tokio::test(start_paused = true)]
async fn a_server_that_was_stopped_unasked_is_not_settled() {
    let (sim, node) = drained().await;
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    insert(&sim, "app.staging");
    sim.with(|state| state.timing.start = Duration::from_secs(300));
    let operator = sim.clone();
    let starts = tokio::spawn(async move {
        run(&operator, vec![Box::new(StartService::new(target(&operator), Service::Server))]).await
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    let seen = service_state(&sim, &node, Service::Server).await.unwrap();
    assert_eq!(seen.activity, Activity::Starting);
    starts.abort();
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    assert_eq!(blocked(&sim, &terminate(&node)).await, ["unknown-parts"]);
}

/// Another way to stop ClickHouse: `change` happens in the moment of the order.
fn stop_with(sim: &SimCluster, change: impl Fn(&mut keephouse_testkit::Ask) + Send + Sync + 'static) {
    sim.on_script("stop clickhouse-server", move |ask, _| {
        change(ask);
        ask.machine_mut().services.insert("clickhouse-server".into(), false);
        Ok(Output { status: 0, stdout: String::new(), stderr: String::new(), truncated: false })
    });
}

#[tokio::test(start_paused = true)]
async fn an_empty_server_that_stopped_in_order_may_go() {
    let (sim, node) = drained().await;
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    run(&sim, vec![Box::new(terminate(&node))]).await.unwrap();
    assert!(sim.with(|state| !state.machine(node.id.as_str()).is_live()));
}

#[tokio::test(start_paused = true)]
async fn rows_that_came_after_the_drain_keep_the_machine() {
    let (sim, node) = drained().await;
    insert(&sim, "app.staging");
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    assert_eq!(blocked(&sim, &terminate(&node)).await, ["unreplicated-data"]);
    // Whoever does not need them can say so.
    let policy = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    assert_eq!(state(&sim, &Terminate::new(&node, &op(), policy)).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn rows_that_came_with_the_order_keep_the_machine() {
    let (sim, node) = drained().await;
    let name = node.name.clone();
    stop_with(&sim, move |ask| ask.state.insert(&name, "app.staging", 1000));
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    assert_eq!(blocked(&sim, &terminate(&node)).await, ["unreplicated-data"]);
}

#[tokio::test(start_paused = true)]
async fn a_stop_that_was_cut_off_proves_nothing_about_the_data() {
    for (ends, says) in [("cut", "was cut off"), ("unknown", "level `information`")] {
        let (sim, node) = drained().await;
        set(&sim, "s1r1", "ends", ends);
        let (result, warnings) = warned(&sim, vec![Box::new(stop(&sim))]).await;
        result.unwrap();
        assert!(warnings.iter().any(|w| w.contains("s1r1") && w.contains(says)), "{ends}: {warnings:?}");
        let refused = terminate(&node).state(&sim.op_cx()).await.unwrap();
        let StepState::Blocked(refusals) = refused else { panic!("{ends}: it is {refused:?}") };
        assert_eq!(refusals.iter().map(|r| r.rule.as_str()).collect::<Vec<_>>(), ["unknown-parts"], "{ends}");
        assert!(refusals[0].fix.as_ref().unwrap().contains("Start clickhouse-server on s1r1"), "{refusals:?}");

        // That is a way out: the same steps empty and stop it once more.
        run(&sim, vec![Box::new(StartService::new(target(&sim), Service::Server))]).await.unwrap();
        set(&sim, "s1r1", "ends", "orderly");
        assert_eq!(state(&sim, &stop(&sim)).await, StepState::Ready);
        run(&sim, drain(&sim, HandOver::before_removal(target(&sim), &op(), RemovalPolicy::default()))).await.unwrap();
        run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
        assert_eq!(state(&sim, &terminate(&node)).await, StepState::Ready);
    }
}

#[tokio::test(start_paused = true)]
async fn an_orderly_stop_is_not_warned_of() {
    let (sim, _) = drained().await;
    let (result, warnings) = warned(&sim, vec![Box::new(stop(&sim))]).await;
    result.unwrap();
    assert_eq!(warnings, [""; 0]);
}

/// A run that died between the order and the look at how ClickHouse ended leaves only half of a note.
#[tokio::test(start_paused = true)]
async fn terminate_finds_out_how_a_stop_ended_that_nobody_saw() {
    for (ends, goes) in [("orderly", true), ("cut", false)] {
        let (sim, node) = drained().await;
        set(&sim, "s1r1", "ends", ends);
        let ordered = sim.journal().count("run stop clickhouse-server") + 1;
        sim.inject(On::next(Kind::Run).matching("look at what ClickHouse has left"), Fault::ReplyLost);
        assert!(run(&sim, vec![Box::new(stop(&sim))]).await.is_err());
        assert_eq!(state(&sim, &terminate(&node)).await, StepState::Ready, "it has to look first");
        let result = run(&sim, vec![Box::new(terminate(&node))]).await;
        assert_eq!(result.is_ok(), goes, "{ends}: {result:?}");
        assert_eq!(sim.with(|state| state.machine(node.id.as_str()).is_live()), !goes, "{ends}");
        assert_eq!(sim.journal().count("run stop clickhouse-server"), ordered, "one order is enough");
    }
}

/// The note of the stop is still there, but the server has run since.
#[tokio::test(start_paused = true)]
async fn a_server_that_ran_again_and_died_is_not_settled() {
    let (sim, node) = drained().await;
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    assert_eq!(state(&sim, &terminate(&node)).await, StepState::Ready);
    run(&sim, vec![Box::new(StartService::new(target(&sim), Service::Server))]).await.unwrap();
    insert(&sim, "app.staging");
    assert_eq!(blocked(&sim, &terminate(&node)).await, ["runs-again"]);
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    assert_eq!(blocked(&sim, &terminate(&node)).await, ["unknown-parts"]);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_went_down_by_itself_is_not_settled_by_the_step() {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    sim.with(|state| state.add_local_table("s1r1", "app.notes", 7));
    run(&sim, vec![Box::new(Mark::retiring(target(&sim), &op()))]).await.unwrap();
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    assert_eq!(blocked(&sim, &terminate(&node)).await, ["unknown-parts"]);
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    assert_eq!(blocked(&sim, &terminate(&node)).await, ["unknown-parts"], "nobody has emptied it");
}

#[tokio::test(start_paused = true)]
async fn what_came_in_during_the_drain_is_passed_on_before_the_stop() {
    let sim = cluster();
    run(&sim, drain(&sim, HandOver::before_restart(target(&sim), &op()))).await.unwrap();
    // A reload has opened the ports again, and a client was quick.
    let reload = keephouse_core::exec::Script::new(REOPEN_LABEL, "");
    keephouse_core::exec::NodeExec::run(&sim, &sim.node("s1r1"), &reload).await.unwrap();
    set(&sim, "s1r1", "pending", "async .");
    set(&sim, "s1r1", "queries", "1");
    let client = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(20)).await;
        set(&client, "s1r1", "queries", "0");
    });
    sim.clear_journal();
    let started = tokio::time::Instant::now();
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    assert!(started.elapsed() >= Duration::from_secs(20), "it did not wait for the query");
    sim.journal().assert_order(&["STOP LISTEN", "SYSTEM FLUSH ASYNC INSERT QUEUE", "run stop clickhouse-server"]);
    assert_eq!(get(&sim, "s1r1", "pending").unwrap_or_default(), "");
}

/// Rows in memory leave no file behind. Once the server is down, only the note of the stop tells of them.
#[tokio::test(start_paused = true)]
async fn rows_that_wait_in_memory_are_in_the_note_of_the_stop() {
    let (sim, node) = drained().await;
    set(&sim, "s1r1", "pending", "dead-end app.lone");
    let policy = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    run(&sim, vec![Box::new(stop(&sim).before_removal(policy))]).await.unwrap();
    let refused = terminate(&node).state(&sim.op_cx()).await.unwrap();
    let StepState::Blocked(refusals) = refused else { panic!("it is {refused:?}") };
    assert_eq!(refusals[0].rule, "unreplicated-data");
    assert!(refusals[0].reason.contains("app.lone"), "{}", refusals[0]);
    assert_eq!(state(&sim, &Terminate::new(&node, &op(), policy)).await, StepState::Ready);
}

/// What comes in between the last flush and the mark on the files would count as rows that only this node has.
#[tokio::test(start_paused = true)]
async fn a_node_that_goes_is_drained_once_more_after_its_files_are_marked() {
    let (sim, node) = drained().await;
    set(&sim, "s1r1", "pending", "async .");
    sim.clear_journal();
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    let mark = format!("run {MARK_LABEL}");
    sim.journal().assert_order(&[&mark, "SYSTEM FLUSH ASYNC INSERT QUEUE", "run stop clickhouse-server"]);
    assert_eq!(state(&sim, &terminate(&node)).await, StepState::Ready);
}

/// What another operation has seen before its stop says nothing about what was accepted for this one.
#[tokio::test(start_paused = true)]
async fn only_a_stop_by_this_operation_proves_anything() {
    let (sim, node) = drained().await;
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    let seen = service_state(&sim, &node, Service::Server).await.unwrap();
    assert!(seen.proven_stop(op().as_str()).is_some());
    assert!(seen.proven_stop("restart:s1r1:x").is_none());
}

#[tokio::test(start_paused = true)]
async fn a_server_that_never_gets_quiet_is_not_stopped() {
    let sim = cluster();
    // Whatever is flushed, there is more.
    sim.on_sql("SYSTEM FLUSH ASYNC INSERT QUEUE", |_, _| Ok(keephouse_core::sql::Rows::default()));
    set(&sim, "s1r1", "pending", "async .");
    assert!(run(&sim, vec![Box::new(stop(&sim))]).await.is_err());
    assert_eq!(sim.journal().count("run stop clickhouse-server"), 0);
}

/// Nobody can ask a stopped server any more, so the list is made for one that leaves only.
#[tokio::test(start_paused = true)]
async fn the_note_survives_odd_names_of_tables() {
    let sim = cluster_with_keepers();
    sim.with(|state| state.add_local_table("s1r1", "app.odd\nstart 7", 3));
    run(&sim, vec![Box::new(Mark::retiring(target(&sim), &op())), Box::new(stop(&sim))]).await.unwrap();
    let seen = service_state(&sim, &sim.node("s1r1"), Service::Server).await.unwrap();
    let proven = seen.proven_stop(op().as_str()).expect("the name must not change the note");
    assert_eq!(proven.holds.len(), 1, "{proven:?}");
    assert_eq!(sim.journal().0.iter().filter(|c| c.kind == Kind::Run && c.text == "stop clickhouse-server").count(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_server_is_drained_only_when_its_ports_could_open_again() {
    let check = |sim: &SimCluster| CanReload::new(target(sim), &op());
    let loads = |sim: &SimCluster| sim.journal().count("SYSTEM RELOAD CONFIG");
    let sim = cluster();
    let step = check(&sim);
    step.run(&sim.op_cx()).await.unwrap();
    assert_eq!((state(&sim, &step).await, loads(&sim)), (StepState::Done, 1));
    // The files can have changed before the next run.
    assert_eq!(state(&sim, &check(&sim)).await, StepState::Ready);

    set(&sim, "s1r1", "reload", "while parsing setting 'max_connections' value");
    let error = check(&sim).run(&sim.op_cx()).await.unwrap_err().to_string();
    assert!(error.contains("[reload-fails]") && error.contains("max_connections"), "{error}");

    // Loading the files would let the clients in again, and a server that does not run has none.
    let sim = cluster();
    run(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await.unwrap();
    assert_eq!(state(&sim, &check(&sim)).await, StepState::Done);
    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    assert_eq!(state(&sim, &check(&sim)).await, StepState::Done);
    assert_eq!(loads(&sim), 0);
}

#[tokio::test(start_paused = true)]
async fn whoever_has_lost_the_lock_destroys_nothing() {
    let machine = async || {
        let (sim, node) = drained().await;
        run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
        (sim, Box::new(terminate(&node)) as Box<dyn Step>)
    };
    happens_only_with_the_lock(machine, "terminate").await;

    let replica = async || {
        let (sim, node) = drained().await;
        run(&sim, vec![Box::new(stop(&sim)), Box::new(terminate(&node))]).await.unwrap();
        tokio::time::sleep(Duration::from_secs(120)).await;
        (sim, Box::new(ForgetReplica::new(&node, &op(), RemovalPolicy::default())) as Box<dyn Step>)
    };
    happens_only_with_the_lock(replica, "DROP REPLICA").await;

    let member = async || (cluster_with_keepers(), Box::new(RemoveKeeper::new(2)) as Box<dyn Step>);
    happens_only_with_the_lock(member, "keeper_remove").await;
}
