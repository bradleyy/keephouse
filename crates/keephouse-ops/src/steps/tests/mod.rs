//! What single steps refuse and wait for. The tests of the operations run them in order, and kill them at every call.

mod fit;
mod keeper;
mod machine;
mod ready;
mod replica;
mod server;
mod stop;
mod traffic;

use keephouse_core::plan::{Step, StepState};
use keephouse_testkit::SimCluster;

/// The rules that keep a step from running.
async fn blocked(sim: &SimCluster, step: &impl Step) -> Vec<String> {
    match step.state(&sim.op_cx()).await.unwrap() {
        StepState::Blocked(refusals) => refusals.into_iter().map(|r| r.rule).collect(),
        state => panic!("{} is {state:?}", step.id()),
    }
}

async fn state(sim: &SimCluster, step: &impl Step) -> StepState {
    step.state(&sim.op_cx()).await.unwrap()
}
