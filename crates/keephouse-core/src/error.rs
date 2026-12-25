//! Errors, refusals and process exit codes.

use std::fmt;
use std::time::Duration;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// keephouse looked at the live cluster and declined to act. Nothing was changed by the step
/// that refused.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Refusal {
    /// Stable id of the rule, for example `last-healthy-replica`.
    pub rule: String,
    /// What was observed, in words an operator can check.
    pub reason: String,
    /// What to do about it.
    pub fix: Option<String>,
}

impl Refusal {
    pub fn new(rule: impl Into<String>, reason: impl Into<String>) -> Self {
        Self { rule: rule.into(), reason: reason.into(), fix: None }
    }

    #[must_use]
    pub fn with_fix(mut self, fix: impl Into<String>) -> Self {
        self.fix = Some(fix.into());
        self
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} [{}]", self.reason, self.rule)?;
        if let Some(fix) = &self.fix {
            write!(f, ". {fix}")?;
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("configuration: {0}")]
    Config(String),
    #[error("{0} not found")]
    NotFound(String),
    #[error("refused: {}", join(.0))]
    Refused(Vec<Refusal>),
    /// Refused after earlier steps had changed something. Running the command again continues.
    #[error("stopped before `{next}`: {}", join(.refusals))]
    Halted { next: String, refusals: Vec<Refusal> },
    #[error("cloud: {operation}: {message}")]
    Cloud { operation: String, message: String, retryable: bool },
    /// Nothing happened on the node: the script or statement never left, or the node certainly did not start it.
    /// Every other error leaves open whether it ran.
    #[error("{node}: nothing was sent: {message}")]
    NotSent { node: String, message: String },
    /// The script may have run.
    #[error("command on {node} failed ({status}): {stderr}")]
    Exec { node: String, status: String, stderr: String },
    #[error("ClickHouse on {node}: {message}")]
    Sql { node: String, code: Option<i32>, message: String },
    #[error("timed out after {after:?} waiting for {what}")]
    Timeout { what: String, after: Duration },
    #[error("step `{step}` ran but the cluster does not show its result: {detail}")]
    NotConverged { step: String, detail: String },
    #[error("another keephouse run holds the lock: {0}")]
    Locked(String),
    #[error("stopped before `{next}`; run the same command again to continue")]
    Stopped { next: String },
    #[error(transparent)]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

fn join(refusals: &[Refusal]) -> String {
    refusals.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ")
}

impl From<Refusal> for Error {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(vec![refusal])
    }
}

/// Process exit codes, following `sysexits.h` where it has a match. They agree with
/// rustango's `dbmigrate`, so one CI script can read both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ExitCode {
    Ok = 0,
    Failure = 1,
    /// `kh doctor` found problems at or above the chosen severity.
    Findings = 2,
    /// Refused before changing anything.
    Refused = 65,
    /// Someone else holds the lock, or took it over.
    Locked = 69,
    /// Stopped part way; running the same command again continues.
    Resumable = 75,
}

impl From<&Error> for ExitCode {
    fn from(error: &Error) -> Self {
        match error {
            Error::Refused(_) => Self::Refused,
            Error::Locked(_) => Self::Locked,
            Error::Stopped { .. } | Error::Halted { .. } => Self::Resumable,
            _ => Self::Failure,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_names_the_rule_and_the_fix() {
        let refusal = Refusal::new("last-healthy-replica", "shard 1 has no other healthy replica")
            .with_fix("Add a replica first");
        let error = Error::from(refusal);
        assert_eq!(
            error.to_string(),
            "refused: shard 1 has no other healthy replica [last-healthy-replica]. Add a replica first"
        );
        assert_eq!(ExitCode::from(&error), ExitCode::Refused);
    }
}
