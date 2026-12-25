//! A step with other words, or a second time in one plan.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Result};

/// The same step with a title of its own, and with another id where a plan has it twice: ids are unique in a
/// plan.
pub struct Named {
    id: String,
    title: String,
    step: Box<dyn Step>,
}

impl Named {
    #[must_use]
    pub fn new(step: impl Step + 'static, title: impl Into<String>) -> Self {
        Self { id: step.id().to_owned(), title: title.into(), step: Box::new(step) }
    }

    /// For the second time that a plan has the step.
    #[must_use]
    pub fn again(step: impl Step + 'static, title: impl Into<String>) -> Self {
        Self { id: format!("{}:again", step.id()), ..Self::new(step, title) }
    }
}

#[async_trait]
impl Step for Named {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        self.step.danger()
    }

    fn timeout(&self) -> Duration {
        self.step.timeout()
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        self.step.state(cx).await
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        self.step.run(cx).await.map_err(|error| match error {
            Error::Halted { next, refusals } if next == self.step.id() => {
                Error::Halted { next: self.id.clone(), refusals }
            }
            error => error,
        })
    }
}
