//! Waiting for AWS to get somewhere.
//!
//! The SDK has waiters of its own, but they look every 15 seconds at the least and do not say why
//! something failed.

use std::fmt::Display;
use std::time::Duration;

use keephouse_core::{Error, Result};
use tokio::time::{Instant, sleep};

pub(crate) struct Wait {
    what: String,
    timeout: Duration,
    deadline: Instant,
    pause: Duration,
}

impl Wait {
    pub fn new(what: impl Into<String>, timeout: Duration) -> Self {
        Self { what: what.into(), timeout, deadline: Instant::now() + timeout, pause: Duration::from_secs(1) }
    }

    pub fn left(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    /// The error for when the time is over. `seen` is what was there instead of what was waited for.
    pub fn over(&self, seen: impl Display) -> Error {
        Error::Timeout { what: format!("{} (last seen: {seen})", self.what), after: self.timeout }
    }

    /// Return when it is time for another look.
    ///
    /// # Errors
    /// [`Wait::over`].
    pub async fn again(&mut self, seen: impl Display) -> Result<()> {
        let left = self.left();
        if left.is_zero() {
            return Err(self.over(seen));
        }
        // The last look is at the very end of the time.
        sleep(self.pause.min(left)).await;
        self.pause = (self.pause * 3 / 2).min(Duration::from_secs(10));
        Ok(())
    }
}

/// Words for an error that may pass by itself. Any other error is given back.
pub(crate) fn passing(error: Error) -> Result<String> {
    match error {
        Error::Cloud { operation, message, retryable: true } => Ok(format!("{operation}: {message}")),
        error => Err(error),
    }
}
