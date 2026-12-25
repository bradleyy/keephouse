//! The end of an operation that brought a new machine.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal, Result};
use tokio::time::{Instant, sleep, timeout};

use super::{Mark, SECOND, Target, halt};

/// [`Mark::finished`], which does not give up at the first error.
///
/// Once the mark is on the machine, nothing connects it with this run any more. If the run then ended with an
/// error, because the reply was lost or the provider did not answer the next question, the operator would run
/// the command again, and get one more node, or have it replaced once more.
pub struct Finish {
    mark: Mark,
    name: String,
}

const PATIENCE: Duration = Duration::from_secs(10 * 60);
const ANSWER: Duration = Duration::from_secs(60);
/// The mark waits until the provider shows it.
const SHOWN: Duration = Duration::from_secs(3 * 60);

impl Finish {
    #[must_use]
    pub fn new(target: Target) -> Self {
        Self { name: target.name().to_owned(), mark: Mark::finished(target) }
    }
}

/// `None` when it took too long.
fn answer<T>(what: std::result::Result<Result<T>, tokio::time::error::Elapsed>) -> Result<T> {
    what.unwrap_or_else(|_| Err(Error::Timeout { what: "the provider".into(), after: ANSWER }))
}

#[async_trait]
impl Step for Finish {
    fn id(&self) -> &str {
        self.mark.id()
    }

    fn title(&self) -> String {
        self.mark.title()
    }

    fn danger(&self) -> Danger {
        self.mark.danger()
    }

    fn timeout(&self) -> Duration {
        2 * PATIENCE + SHOWN + ANSWER
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            match answer(timeout(ANSWER, self.mark.state(cx)).await) {
                Err(error) if Instant::now() >= deadline => {
                    let name = &self.name;
                    let reason = format!("nobody can say whether {name} is marked as in service: {}", brief(error));
                    let refusal = Refusal::new("mark-unknown", reason).with_fix(format!(
                        "Look at the tags of {name} when the provider answers again. With keephouse-op:phase = active \
                         the operation is over, and the same command would begin another one"
                    ));
                    return Err(halt(self.id(), refusal));
                }
                Err(_) => sleep(5 * SECOND).await,
                state => return state,
            }
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let error = match answer(timeout(SHOWN, self.mark.run(cx)).await) {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            // The mark may be there all the same.
            if self.state(cx).await? == StepState::Done {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(error);
            }
            sleep(5 * SECOND).await;
        }
    }
}
