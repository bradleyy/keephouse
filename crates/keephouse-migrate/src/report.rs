//! What the engine tells whoever called it. All of it has a JSON form, described in
//! `docs/migrations.md`, and [`FORMAT`] is its version.
//!
//! Within one version, fields and events may be added. Readers ignore what they do not know.

use std::path::PathBuf;

use jiff::Timestamp;
use keephouse_core::check::Finding;
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal};
use serde::{Deserialize, Serialize};

use crate::action::Rewrites;
use crate::files::Direction;
use crate::ledger::StepId;
use crate::route::Route;

/// The version of the JSON form.
pub const FORMAT: u32 = 1;

/// Why something did not happen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    /// Stable, for example `mutation-failing`.
    pub rule: String,
    pub message: String,
    /// What to do about it.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub fix: Option<String>,
    /// ClickHouse's own error code, if it gave one.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub clickhouse_code: Option<i32>,
}

impl Problem {
    pub(crate) fn new(rule: &str, message: impl Into<String>) -> Self {
        Self { rule: rule.into(), message: message.into(), fix: None, clickhouse_code: None }
    }

    pub(crate) fn with_fix(mut self, fix: impl Into<String>) -> Self {
        self.fix = Some(fix.into());
        self
    }
}

pub(crate) fn one(refusals: Vec<Refusal>) -> Problem {
    let mut all = refusals.into_iter();
    let Some(first) = all.next() else { return Problem::new("refused", "refused") };
    let mut problem = Problem::from(first);
    for more in all {
        problem.message = format!("{}; {}", problem.message, more.reason);
    }
    problem
}

impl From<Refusal> for Problem {
    fn from(refusal: Refusal) -> Self {
        Self { rule: refusal.rule, message: refusal.reason, fix: refusal.fix, clickhouse_code: None }
    }
}

impl From<&Error> for Problem {
    fn from(error: &Error) -> Self {
        match error {
            Error::Refused(refusals) if !refusals.is_empty() => one(refusals.clone()),
            Error::Halted { next, refusals } if !refusals.is_empty() => {
                let problem = one(refusals.clone());
                Self { message: format!("{next}: {}", problem.message), ..problem }
            }
            Error::Locked(_) => Self::new("locked", error.to_string()),
            Error::Stopped { .. } => Self::new("stopped", error.to_string()),
            Error::Config(message) => Self::new("configuration", message),
            // Anything else may repeat what a server says, and that may have a row in it.
            Error::Timeout { .. } | Error::NotSent { .. } | Error::Sql { code: None, .. } => {
                Self::new("no-connection", brief(error))
            }
            // Not a migration or a step.
            Error::NotFound(what) if what.starts_with("a server ") => Self::new("no-connection", brief(error)),
            Error::Sql { code, .. } => Self { clickhouse_code: *code, ..Self::new("clickhouse", brief(error)) },
            _ => Self::new("error", brief(error)),
        }
    }
}

impl From<Problem> for Refusal {
    fn from(problem: Problem) -> Self {
        Self { rule: problem.rule, reason: problem.message, fix: problem.fix }
    }
}

/// How the engine knows that a step is done.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum How {
    /// Every host shows it.
    Seen,
    /// It was so before, and the statement says that this is fine.
    Already,
    /// The server took the statement, and nothing had to change.
    Unchanged,
    /// The server said so. Nothing else can show it.
    Reply,
    /// The server's query log says so, after its reply was lost.
    Log,
    /// Somebody said so with `kh migrate settle`.
    Person,
}

/// What a run would do. Making it changes nothing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub format: u32,
    /// `None` for a single server.
    pub cluster: Option<String>,
    pub database: String,
    /// `host:port` of every server it is for.
    pub hosts: Vec<String>,
    pub direction: Direction,
    /// In the order they run.
    pub migrations: Vec<PlannedMigration>,
    /// While there is one, nothing will run.
    pub refusals: Vec<Refusal>,
    /// What the refusals of the rule `waits-for-outside` are about, for the application that can do it.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub waits: Vec<Wait>,
    pub warnings: Vec<String>,
}

/// Something has to happen outside ClickHouse before a migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wait {
    pub migration: String,
    /// As its `-- requires:` line has it, such as `cot:shop:m_0002_order_sku`.
    pub requires: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedMigration {
    pub id: String,
    pub file: PathBuf,
    /// An earlier run stopped in the middle of it.
    pub resumes: bool,
    /// Without the steps that are done already.
    pub steps: Vec<PlannedStep>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedStep {
    /// Counted from 1 in its part of the file.
    pub step: usize,
    pub line: usize,
    pub title: String,
    /// Changes with the statement, but not with comments or layout. A run compares it with the file, so
    /// that it does what was agreed to.
    #[serde(default)]
    pub fingerprint: String,
    /// `None` when that is known only at its turn.
    pub route: Option<Route>,
    pub rewrites: Rewrites,
    pub undo: Undo,
    /// Data is gone afterwards.
    pub destroys: bool,
    /// The last run sent it and did not see how it ended. Its outcome is looked up first.
    pub unsettled: bool,
    /// `None` when it depends on a step before.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub cost: Option<Cost>,
    /// More that the operator should know, one sentence each.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub notes: Vec<String>,
}

/// What it takes to go back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Undo {
    /// The file has a `-- down` part. It brings the schema back, but no deleted data.
    Down,
    /// The file has none, so somebody would have to write it.
    ByHand,
    /// It deletes data, and no statement brings that back.
    Never,
    /// This is a step down. Applying the migration again undoes it.
    ApplyAgain,
}

/// What a step takes from the servers. What could not be measured is `None`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cost {
    pub rows: Option<u64>,
    /// Compressed bytes that are read and written again on each replica.
    pub bytes: Option<u64>,
    /// Free bytes that a replica needs meanwhile.
    pub needs_free: Option<u64>,
    pub free: Option<u64>,
}

/// Progress. The last event of a run is `finished` or `failed`; without one, the run was cut off.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "kebab-case")]
pub enum Event {
    Started {
        format: u32,
        direction: Direction,
        migrations: usize,
    },
    /// Another run is at work.
    WaitingForLock {
        holder: String,
    },
    MigrationStarted {
        migration: String,
        resumes: bool,
    },
    StepStarted {
        #[serde(flatten)]
        id: StepId,
        title: String,
    },
    /// Sent whenever the reason changes.
    StepWaiting {
        #[serde(flatten)]
        id: StepId,
        reason: String,
    },
    StepFinished {
        #[serde(flatten)]
        id: StepId,
        how: How,
        /// Hosts that could not be asked. The step is not known to be done there.
        unchecked: Vec<String>,
    },
    MigrationFinished {
        migration: String,
    },
    Warning {
        message: String,
    },
    Finished {
        /// The migrations that were applied or reverted, in that order.
        migrations: Vec<String>,
    },
    Failed {
        /// Where it stopped, if it had started a step.
        #[serde(flatten)]
        id: Option<StepId>,
        #[serde(flatten)]
        problem: Problem,
        /// As `kh` would exit: 65 refused, 69 locked, 75 run the same again, 1 anything else.
        exit_code: u8,
    },
}

/// One migration as the ledger has it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationStatus {
    pub id: String,
    pub state: State,
    pub applied_at: Option<Timestamp>,
    /// Somebody said that it was applied; its statements did not run.
    pub by_word: bool,
    /// For `partly`: where it stopped and why, if a run had time to say.
    pub stopped: Option<Stopped>,
}

impl MigrationStatus {
    /// Its up part has run to the end, and no down part has begun. The state does not say so if there is no file.
    #[must_use]
    pub fn is_applied(&self) -> bool {
        self.applied_at.is_some() && self.stopped.is_none()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum State {
    Applied,
    Pending,
    /// A run up or down did not reach its end.
    Partly,
    /// The ledger has it as applied, but there is no such file.
    FileMissing,
    /// It was applied, and the file says something else now.
    FileChanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stopped {
    #[serde(flatten)]
    pub id: StepId,
    /// Nobody knows yet whether its last statement took effect.
    pub unsettled: bool,
    pub problem: Option<Problem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub format: u32,
    pub cluster: Option<String>,
    pub database: String,
    /// In the order they run.
    pub migrations: Vec<MigrationStatus>,
    /// Who took the lock and has not given it back.
    pub holder: Option<Holder>,
    /// Hosts that could not be asked, and those that were left behind and not brought up to date since.
    pub unchecked: Vec<Unchecked>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Holder {
    /// The machine and what runs there.
    pub place: String,
    /// What it came for. `None` when that may be anything.
    pub direction: Option<Direction>,
    /// It gave a sign of life within its lock period. Otherwise the run was cut off.
    pub is_alive: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unchecked {
    pub subject: String,
    pub reason: String,
}

/// Whether the servers still have what the migrations gave them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckReport {
    pub format: u32,
    /// Something is wrong. Empty and nothing unchecked means that all is well.
    pub findings: Vec<Finding>,
    pub unchecked: Vec<Unchecked>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_keep_their_json_form() {
        let id = StepId { migration: "shop/0002_sku".into(), direction: Direction::Up, step: 1, part: None };
        for (event, json) in [
            (
                Event::StepFinished { id: id.clone(), how: How::Seen, unchecked: vec!["ch2:9000".into()] },
                r#"{"event":"step-finished","migration":"shop/0002_sku","direction":"up","step":1,"how":"seen","unchecked":["ch2:9000"]}"#,
            ),
            (
                Event::Failed {
                    id: Some(id),
                    problem: Problem { clickhouse_code: Some(60), ..Problem::new("statement-failed", "no table t") },
                    exit_code: 75,
                },
                r#"{"event":"failed","migration":"shop/0002_sku","direction":"up","step":1,"rule":"statement-failed","message":"no table t","clickhouse_code":60,"exit_code":75}"#,
            ),
            (
                Event::Failed { id: None, problem: Problem::new("locked", "x"), exit_code: 69 },
                r#"{"event":"failed","rule":"locked","message":"x","exit_code":69}"#,
            ),
        ] {
            assert_eq!(serde_json::to_string(&event).unwrap(), json);
            assert_eq!(serde_json::from_str::<Event>(json).unwrap(), event);
        }
    }

    #[test]
    fn an_error_becomes_a_problem_with_its_rule() {
        let refusals = || vec![Refusal::new("no-down", "a").with_fix("Write one"), Refusal::new("half-way", "b")];
        let sql = |code, message: &str| Error::Sql { node: "ch1".into(), code, message: message.into() };
        for (error, rule, message) in [
            (Error::Refused(refusals()), "no-down", "a; b"),
            (Error::Halted { next: "s/1#2".into(), refusals: refusals() }, "no-down", "s/1#2: a; b"),
            (Error::Locked("x".into()), "locked", "another keephouse run holds the lock: x"),
            (
                Error::Stopped { next: "s/1".into() },
                "stopped",
                "stopped before `s/1`; run the same command again to continue",
            ),
            (Error::Config("no urls".into()), "configuration", "no urls"),
            (Error::NotFound("a server to ask".into()), "no-connection", "a server to ask not found"),
            (Error::NotFound("the migration s/9".into()), "error", "the migration s/9 not found"),
            (sql(None, "connection reset"), "no-connection", "ClickHouse on ch1: connection reset"),
            (sql(Some(60), "no table"), "clickhouse", "ClickHouse on ch1: no table"),
        ] {
            let problem = Problem::from(&error);
            assert_eq!((problem.rule.as_str(), problem.message.as_str()), (rule, message));
            assert_eq!(problem.fix.is_some(), rule == "no-down");
            assert_eq!(problem.clickhouse_code, (rule == "clickhouse").then_some(60));
        }
        // It may be of a row.
        let shown = Problem::from(&sql(Some(6), "Cannot parse string 'hunter2' as UInt8")).message;
        assert!(!shown.contains("hunter2") && shown.contains("Cannot parse"), "{shown}");
    }
}
