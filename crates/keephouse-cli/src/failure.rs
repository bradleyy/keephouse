//! A command that did not succeed: what is said about it, and the exit code.

use std::error::Error as _;

use keephouse_core::text::brief;
use keephouse_core::{Error, ExitCode, Refusal};
use serde::Serialize;

/// The last step of a plan of keephouse-ops that only brings nodes back, because something speaks against the rest.
const GIVEN_BACK: &str = "go-on";
const GO_ON: &str = "run the same command again: finished steps are skipped.";
const LOCK_STAYS: &str = "It may have to wait a minute for the lock that this run leaves behind.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// Stable, for scripts.
    pub kind: &'static str,
    pub message: String,
    pub refusals: Vec<Refusal>,
    /// What to do about it.
    pub next: Option<String>,
    pub code: ExitCode,
    /// A step may still be running on its node. The lock then stays, and keeps others out for a while.
    pub left_a_step_alone: bool,
}

/// The last line of a failed `--json` run.
#[derive(Serialize)]
struct Line<'a> {
    event: &'static str,
    kind: &'a str,
    message: &'a str,
    refusals: &'a [Refusal],
    next: Option<&'a str>,
    exit_code: u8,
}

impl Failure {
    /// The command line itself is wrong. rustango's `dbmigrate` uses the same code. clap's own code, 2, would look
    /// like findings of `kh doctor`.
    pub fn usage(message: impl Into<String>) -> Self {
        Self {
            kind: "usage",
            message: message.into(),
            refusals: vec![],
            next: None,
            code: ExitCode::Refused,
            left_a_step_alone: false,
        }
    }

    /// Ctrl-C before any step ran. `state` says how things were left.
    pub fn interrupted(state: &str) -> Self {
        Self {
            kind: "interrupted",
            message: format!("stopped on request. {state}"),
            refusals: vec![],
            next: None,
            code: ExitCode::Failure,
            left_a_step_alone: false,
        }
    }

    /// A second Ctrl-C, while `step` was running.
    pub fn left(step: &str) -> Self {
        Self {
            kind: "left",
            message: format!("left at once, during `{step}`. That step may be half done, or still running on the node"),
            refusals: vec![],
            next: Some(format!("Look at `kh status`, then run the same command again to continue. {LOCK_STAYS}")),
            code: ExitCode::Resumable,
            left_a_step_alone: true,
        }
    }

    /// An error after the plan began. `step_failed` tells an error of a step that ran from one between two steps.
    pub fn while_running(error: &Error, step_failed: bool) -> Self {
        let mut failure = Self::from(error);
        match error {
            // These say for themselves that nothing was changed, or how to go on.
            Error::Refused(_) | Error::Stopped { .. } | Error::Halted { .. } | Error::Locked(_) => {}
            Error::Timeout { .. } if step_failed => {
                failure.next = Some(format!(
                    "The step may still be running on the node. Look at `kh status`, then {GO_ON} {LOCK_STAYS}"
                ));
                failure.left_a_step_alone = true;
            }
            Error::Cloud { retryable: true, .. } => {
                failure.next = Some(format!("This is often temporary. Wait a minute, then {GO_ON}"));
            }
            Error::NotSent { .. } => {
                failure.next =
                    Some(format!("Nothing ran there. See with `kh status` whether the node is up, then {GO_ON}"));
            }
            Error::Sql { code: Some(KEEPER_EXCEPTION), .. } => {
                failure.next = Some(format!("Keeper may just be choosing a leader. Look at `kh status`, then {GO_ON}"));
            }
            _ => failure.next = Some(format!("Fix the cause, then {GO_ON}")),
        }
        failure
    }

    /// Whether the operator asked `kh` to end, and so wants it to end soon.
    pub fn on_request(&self) -> bool {
        matches!(self.kind, "interrupted" | "left" | "stopped")
    }

    pub fn json(&self) -> String {
        let line = Line {
            event: "error",
            kind: self.kind,
            message: &self.message,
            refusals: &self.refusals,
            next: self.next.as_deref(),
            exit_code: self.code as u8,
        };
        super::render::json(&line)
    }
}

/// ClickHouse's own number.
const KEEPER_EXCEPTION: i32 = 999;
const WITHOUT_KEEPER: &str = "Keeper may just be choosing a leader. Look at `kh status`, then try again.";

impl From<&Error> for Failure {
    fn from(error: &Error) -> Self {
        if let Error::Halted { next, refusals } = error
            && next == GIVEN_BACK
        {
            let refused = Self::from(&Error::Refused(refusals.clone()));
            return Self {
                next: Some("The nodes that an earlier run had left out of service are back.".into()),
                ..refused
            };
        }
        let (kind, next) = match error {
            Error::Config(_) => ("config", None),
            Error::NotFound(_) => {
                ("not-found", Some("Check the name: `kh status` lists nodes and `kh backup list` lists backups."))
            }
            Error::Refused(_) => ("refused", None),
            Error::Halted { .. } => {
                ("halted", Some("Earlier steps are done. Fix this, then run the same command again."))
            }
            Error::Cloud { retryable: true, .. } => ("cloud", Some("This is often temporary. Try again in a minute.")),
            Error::Cloud { .. } => ("cloud", None),
            Error::NotSent { .. } => {
                ("not-sent", Some("Nothing ran there. See with `kh status` whether the node is up, then try again."))
            }
            Error::Exec { .. } => ("exec", None),
            Error::Sql { code: Some(KEEPER_EXCEPTION), .. } => ("sql", Some(WITHOUT_KEEPER)),
            Error::Sql { .. } => ("sql", None),
            Error::Timeout { .. } => ("timeout", None),
            Error::NotConverged { .. } => ("not-converged", None),
            Error::Locked(_) => ("locked", Some("Wait for it to finish, then run the command again.")),
            Error::Stopped { .. } => ("stopped", None),
            _ => ("other", None),
        };
        let (refusals, message) = match error {
            Error::Refused(refusals) | Error::Halted { refusals, .. } => (refusals.clone(), error.to_string()),
            // Words of kh itself, with examples of several lines and values in quotes.
            Error::Config(_) | Error::Stopped { .. } => (vec![], error.to_string()),
            // The server repeats the same for every address, several times.
            Error::Sql { code: Some(KEEPER_EXCEPTION), node, message } => {
                let first = message.lines().next().unwrap_or_default();
                (vec![], brief(format!("ClickHouse on {node} cannot work with Keeper: {first}")))
            }
            _ => (vec![], brief(with_causes(error))),
        };
        Self { kind, message, refusals, next: next.map(Into::into), code: error.into(), left_a_step_alone: false }
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::from(&error)
    }
}

/// The message and every cause it does not mention itself.
fn with_causes(error: &Error) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let text = error.to_string();
        if !message.contains(&text) {
            message = format!("{message}: {text}");
        }
        cause = error.source();
    }
    message
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn refused() -> Error {
        Refusal::new("last-healthy-replica", "no other replica").with_fix("Add one").into()
    }

    #[test]
    fn a_refusal_after_work_was_done_does_not_claim_that_nothing_changed() {
        let Error::Refused(refusals) = refused() else { panic!() };
        let back = Failure::while_running(&Error::Halted { next: "go-on".into(), refusals: refusals.clone() }, false);
        assert_eq!((back.kind, back.code, back.refusals.len()), ("refused", ExitCode::Refused, 1));
        assert!(back.next.unwrap().contains("are back"));
        let halted = Failure::while_running(&Error::Halted { next: "destroy".into(), refusals }, true);
        assert_eq!((halted.kind, halted.code, halted.refusals.len()), ("halted", ExitCode::Resumable, 1));
        assert!(halted.next.unwrap().contains("Earlier steps are done"));
        // Core says `Refused` only when nothing was changed, even when a harmless step ran.
        assert_eq!(Failure::while_running(&refused(), true), Failure::from(refused()));
    }

    #[test]
    fn an_error_in_a_plan_says_what_to_do_first() {
        let cloud = |retryable| Error::Cloud { operation: "launch".into(), message: "x".into(), retryable };
        let unsent = Error::NotSent { node: "a".into(), message: "x".into() };
        for (error, first) in [(cloud(true), "Wait a minute"), (cloud(false), "Fix the cause"), (unsent, "is up")] {
            let next = Failure::while_running(&error, true).next.unwrap();
            assert!(next.contains(first) && next.contains(GO_ON), "{error}: {next}");
        }
    }

    #[test]
    fn a_server_without_keeper_is_told_in_one_line() {
        let refusals =
            "\nCode: 999. Coordination::Exception: Keeper server rejected the connection, 10.0.0.1:9181".repeat(9);
        let message = format!("Coordination::Exception: All connection tries failed. nodes: 10.0.0.1:9181{refusals}");
        let error = Error::Sql { node: "a".into(), code: Some(999), message };
        for (failure, first) in [(Failure::from(&error), "try again"), (Failure::while_running(&error, false), GO_ON)] {
            assert!(!failure.message.contains("rejected") && failure.message.contains("tries failed"), "{failure:?}");
            assert!(failure.next.as_ref().is_some_and(|next| next.contains(first)), "{failure:?}");
        }
    }

    #[test]
    fn a_lost_lock_keeps_its_own_code_and_advice() {
        let error = Error::Locked("kh on host b".into());
        let failure = Failure::while_running(&error, true);
        assert_eq!(failure.code, ExitCode::Locked);
        assert!(failure.next.unwrap().contains("Wait for it to finish"));
    }

    #[test]
    fn only_a_step_that_ran_may_still_be_running() {
        let error = Error::Timeout { what: "copy the schema".into(), after: Duration::from_secs(5) };
        let next = |step_failed| {
            let failure = Failure::while_running(&error, step_failed);
            assert_eq!(failure.left_a_step_alone, step_failed);
            failure.next.unwrap()
        };
        assert!(next(true).contains("may still be running"), "{}", next(true));
        assert!(next(false).starts_with("Fix the cause"), "{}", next(false));
    }

    #[test]
    fn scripts_can_tell_the_kinds_of_failure_apart() {
        let text = || "x".to_owned();
        let sql = Error::Sql { node: text(), code: None, message: text() };
        let exec = Error::Exec { node: text(), status: text(), stderr: text() };
        let cloud = Error::Cloud { operation: text(), message: text(), retryable: true };
        let timeout = Error::Timeout { what: text(), after: Duration::ZERO };
        let not_converged = Error::NotConverged { step: text(), detail: text() };
        let kinds = [
            (Error::Config(text()), "config", 1),
            (Error::NotFound(text()), "not-found", 1),
            (refused(), "refused", 65),
            (Error::Halted { next: text(), refusals: vec![] }, "halted", 75),
            (cloud, "cloud", 1),
            (Error::NotSent { node: text(), message: text() }, "not-sent", 1),
            (exec, "exec", 1),
            (sql, "sql", 1),
            (timeout, "timeout", 1),
            (not_converged, "not-converged", 1),
            (Error::Locked(text()), "locked", 69),
            (Error::Stopped { next: text() }, "stopped", 75),
            (Error::Other(text().into()), "other", 1),
        ];
        for (error, kind, code) in kinds {
            let failure = Failure::from(&error);
            assert_eq!((failure.kind, failure.code as u8), (kind, code), "{error}");
        }
    }

    #[test]
    fn causes_are_printed_once() {
        #[derive(Debug)]
        struct Outer(std::io::Error);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("cannot open the file")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let error = Error::Other(Box::new(Outer(std::io::Error::other("disk on fire"))));
        assert_eq!(Failure::from(&error).message, "cannot open the file: disk on fire");
    }

    #[test]
    fn what_a_server_said_is_not_repeated_whole() {
        let message = "Cannot parse 'hunter2' as UInt64: while executing INSERT INTO t VALUES (82364823)".to_owned();
        let sql = Error::Sql { node: "ch-1-1".into(), code: Some(6), message };
        let stderr = "password=hunter2 is wrong\nin query: SELECT 82364823".to_owned();
        let exec = Error::Exec { node: "ch-1-1".into(), status: "exit 1".into(), stderr };
        for error in [sql, exec, Error::Other("cannot read 'hunter2'".into())] {
            for text in [Failure::from(&error).message, Failure::while_running(&error, true).json()] {
                assert!(!text.contains("hunter2") && !text.contains("82364823"), "{text}");
            }
        }
        assert!(Failure::from(&Error::Config("write it as \"/a/b\"".into())).message.ends_with("as \"/a/b\""));
    }

    #[test]
    fn the_json_shape_is_fixed() {
        insta::assert_snapshot!(
            Failure::from(refused()).json(),
            @r#"{"event":"error","kind":"refused","message":"refused: no other replica [last-healthy-replica]. Add one","refusals":[{"rule":"last-healthy-replica","reason":"no other replica","fix":"Add one"}],"next":null,"exit_code":65}"#
        );
    }
}
