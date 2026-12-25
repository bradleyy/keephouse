//! A check that can be wrong for a moment.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::Result;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use tokio::time::sleep;

const LOOKS: usize = 4;

/// Looks again before it says that something is on one node only: an `ON CLUSTER` statement makes a table on one
/// server a moment before the others.
pub(super) struct Patient<S>(pub S);

#[async_trait]
impl<S: Step> Step for Patient<S> {
    fn id(&self) -> &str {
        self.0.id()
    }

    fn title(&self) -> String {
        self.0.title()
    }

    fn danger(&self) -> Danger {
        self.0.danger()
    }

    fn timeout(&self) -> Duration {
        self.0.timeout()
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        for _ in 1..LOOKS {
            match self.0.state(cx).await? {
                StepState::Blocked(refusals) if refusals.iter().any(|r| r.rule == "only-on-node") => {
                    sleep(Duration::from_secs(1)).await;
                }
                state => return Ok(state),
            }
        }
        self.0.state(cx).await
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        self.0.run(cx).await
    }
}
