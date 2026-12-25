//! Which cluster an operation may begin with, and what still counts when it goes on.

use keephouse_core::plan::StepState;
use keephouse_core::{NodeState, tags};
use keephouse_testkit::SimCluster;

use super::{blocked, state};
use crate::steps::*;
use crate::testing::{cluster, cluster_with_keepers, op, set, teach, warned};

fn mark(sim: &SimCluster, node: &str) {
    sim.with(|state| state.machine_mut(node).tags.insert(tags::OP_ID.into(), op().to_string()));
}

/// An operation that works on every server finds its own traces everywhere, such as a server that it has just
/// stopped.
#[tokio::test(start_paused = true)]
async fn an_operation_that_is_at_work_everywhere_does_not_stop_itself() {
    let sim = cluster();
    set(&sim, "s1r1", "loading", "1");
    for node in ["s1r1", "s1r2", "s2r1"] {
        mark(&sim, node);
    }
    set(&sim, "s2r2", "loading", "1");
    assert_eq!(blocked(&sim, &CheckFit::all(&op())).await, ["node-not-ready"], "s2r2 is not its own yet");
    mark(&sim, "s2r2");
    sim.clear_journal();
    assert_eq!(state(&sim, &CheckFit::all(&op())).await, StepState::Done);
    assert_eq!(sim.journal().count("query"), 0, "nobody has to be asked for that");
    // The mark of another operation is not its own.
    set(&sim, "s1r2", "loading", "1");
    sim.with(|state| state.machine_mut("s1r2").tags.insert(tags::OP_ID.into(), "restart:x:1".into()));
    assert_eq!(blocked(&sim, &CheckFit::all(&op())).await, ["node-not-ready"]);
}

/// The machine is gone and no longer listed, so nothing but the operation knows whose member that was.
#[tokio::test(start_paused = true)]
async fn a_dead_member_counts_unless_the_operation_removes_it() {
    let sim = cluster_with_keepers();
    let target = Target::of(&sim.node("s1r1"));
    sim.with(|state| {
        state.terminate_machine("k2");
        state.machine_mut("k2").tags.insert(tags::CLUSTER.into(), "another".into());
    });
    for check in [CheckFit::all(&op()), CheckFit::without(&op(), &target), CheckFit::all(&op()).with_leaving([1, 3])] {
        assert_eq!(blocked(&sim, &check).await, ["keeper-member-down"]);
    }
    assert_eq!(state(&sim, &CheckFit::all(&op()).with_leaving([2])).await, StepState::Done);
}

/// Two are dead, and one of them has to go first.
#[tokio::test(start_paused = true)]
async fn a_dead_node_can_go_while_another_one_is_dead() {
    let sim = cluster_with_keepers();
    let target = Target::of(&sim.node("s1r1"));
    sim.with(|state| ["s1r1", "s2r2", "k2"].map(|node| state.stop_machine(node)));
    let check = || CheckFit::without(&op(), &target);
    let mut refused = blocked(&sim, &check()).await;
    refused.sort();
    assert_eq!(refused, ["keeper-member-down", "node-not-running", "node-not-running"]);
    let (result, warnings) = warned(&sim, vec![Box::new(check().despite_dead_nodes())]).await;
    result.unwrap();
    assert!(warnings.iter().any(|w| w.contains("going on although") && w.contains("s2r2")), "{warnings:?}");
    // One that runs and is ill is no dead one.
    set(&sim, "s2r1", "loading", "1");
    assert_eq!(blocked(&sim, &check().despite_dead_nodes()).await, ["node-not-ready"]);
}

/// Nobody is left who could say whether an `ON CLUSTER` statement is running, and none could wait for anybody.
#[tokio::test(start_paused = true)]
async fn the_only_server_of_a_cluster_may_be_down() {
    let sim = teach(SimCluster::shape(1, 1).table("app.events", 5));
    let target = Target::of(&sim.node("s1r1"));
    sim.with(|state| state.stop_machine("s1r1"));
    assert_eq!(sim.node("s1r1").state, NodeState::Stopped);
    assert_eq!(state(&sim, &CheckFit::without(&op(), &target)).await, StepState::Done);
}
