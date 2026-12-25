//! What a load balancer can say about a server, and what that means for its clients.

use std::time::Duration;

use keephouse_core::plan::{Step, StepState};
use keephouse_testkit::SimCluster;

use super::{blocked, state};
use crate::steps::*;
use crate::testing::{cluster, op, run};

fn leave(sim: &SimCluster, node: &str) -> LeaveTraffic {
    LeaveTraffic::new(Target::of(&sim.node(node)), &op())
}

fn join(sim: &SimCluster, node: &str) -> JoinTraffic {
    JoinTraffic::new(Target::of(&sim.node(node)))
}

fn problem(sim: &SimCluster, node: &str, what: &str) {
    sim.with(|state| state.machine_mut(node).traffic_problem = Some(what.into()));
}

/// A server that a load balancer has registered gets clients again as soon as its health check passes, and one
/// that only some of them know gets the clients of those.
#[tokio::test(start_paused = true)]
async fn a_registered_server_is_neither_in_nor_out() {
    let sim = cluster();
    problem(&sim, "s1r1", "one of two target groups does not have it");
    assert_eq!(state(&sim, &leave(&sim, "s1r1")).await, StepState::Ready);
    assert_eq!(state(&sim, &join(&sim, "s1r1")).await, StepState::Ready);
    run(&sim, vec![Box::new(leave(&sim, "s1r1"))]).await.unwrap();
    assert!(!sim.with(|state| state.machine("s1r1").in_traffic));
}

/// Its last clients are still there.
#[tokio::test(start_paused = true)]
async fn a_server_that_drains_has_not_left() {
    let sim = cluster();
    sim.with(|state| state.timing.traffic = Duration::from_secs(60));
    let first = leave(&sim, "s1r1");
    let cx = sim.op_cx();
    let cut_off = tokio::time::timeout(Duration::from_secs(5), first.run(&cx)).await;
    assert!(cut_off.is_err());
    // Nobody else serves, but its new clients are gone already, so nothing is won by a refusal.
    sim.with(|state| ["s1r2", "s2r1", "s2r2"].map(|node| state.machine_mut(node).in_traffic = false));
    assert_eq!(state(&sim, &leave(&sim, "s1r1")).await, StepState::Ready);
    assert_eq!(state(&sim, &join(&sim, "s1r1")).await, StepState::Ready);
    run(&sim, vec![Box::new(leave(&sim, "s1r1"))]).await.unwrap();
    assert_eq!(state(&sim, &leave(&sim, "s1r1")).await, StepState::Done);
}

/// Servers that no new client reaches cannot take over those of the last one.
#[tokio::test(start_paused = true)]
async fn a_server_that_nobody_reaches_is_no_other_server() {
    let sim = cluster();
    for node in ["s1r2", "s2r1", "s2r2"] {
        problem(&sim, node, "the health check fails");
    }
    assert_eq!(blocked(&sim, &leave(&sim, "s1r1")).await, ["last-in-traffic"]);
    sim.with(|state| state.machine_mut("s2r2").traffic_problem = None);
    assert_eq!(state(&sim, &leave(&sim, "s1r1")).await, StepState::Ready);
}

/// Clients find the servers in some way of their own, and keephouse can neither send them away nor call them.
#[tokio::test(start_paused = true)]
async fn without_a_load_balancer_there_is_nothing_to_do() {
    let sim = cluster();
    sim.with(|state| state.has_load_balancer = false);
    assert_eq!(state(&sim, &leave(&sim, "s1r1")).await, StepState::Done);
    assert_eq!(state(&sim, &join(&sim, "s1r1")).await, StepState::Done);
}
