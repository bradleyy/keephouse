//! What the commands print: text for people, or JSON as `docs/migrations.md` of keephouse describes it.

use std::path::Path;

use keephouse_core::check::Severity;
use keephouse_core::text::brief;
use keephouse_core::{Error, ExitCode, Result};
use keephouse_migrate::action::Rewrites;
use keephouse_migrate::generate::Draft;
use keephouse_migrate::report::{
    CheckReport, Cost, Event, How, Plan, PlannedMigration, PlannedStep, Problem, State, Status, Stopped, Unchecked,
};
use serde::Serialize;

use crate::App;

#[derive(Debug, Clone)]
pub struct Output {
    pub app: App,
    pub json: bool,
    /// Whom the command is for, if each tenant has a database of its own. The lines of many may follow each other.
    pub tenant: Option<String>,
}

/// One object, and which tenant it is about.
#[derive(Serialize)]
struct OfTenant<'a, T: Serialize> {
    #[serde(flatten)]
    value: &'a T,
    #[serde(skip_serializing_if = "Option::is_none")]
    tenant: Option<&'a str>,
}

/// A plan with the migrations of both databases.
#[derive(Serialize)]
struct Ordered<'a> {
    #[serde(flatten)]
    plan: &'a Plan,
    #[serde(skip_serializing_if = "Option::is_none")]
    order: Option<&'a [String]>,
}

impl Output {
    /// For people only.
    pub fn text(&self, text: &str) {
        if !self.json {
            self.app.write(&mut std::io::stdout().lock(), &self.with_tenant(text));
        }
    }

    /// To the standard error, for people.
    pub fn warn(&self, text: &str) {
        self.app.warn(&self.with_tenant(text));
    }

    fn with_tenant(&self, text: &str) -> String {
        let Some(tenant) = &self.tenant else { return text.to_owned() };
        text.lines().map(|line| format!("{tenant}: {line}")).collect::<Vec<_>>().join("\n")
    }

    /// For programs only: one object on one line.
    ///
    /// # Errors
    /// When it has no JSON form.
    pub fn object(&self, value: &impl Serialize) -> Result<()> {
        if self.json {
            let value = OfTenant { value, tenant: self.tenant.as_deref() };
            let line = serde_json::to_string(&value).map_err(|e| Error::Other(e.into()))?;
            self.app.write(&mut std::io::stdout().lock(), &line);
        }
        Ok(())
    }

    /// `order` is there if the framework's own migrations run too. It has the names of both sides.
    ///
    /// # Errors
    /// See [`Output::object`].
    pub fn plan(&self, plan: &Plan, order: Option<&[String]>) -> Result<()> {
        for warning in &plan.warnings {
            self.text(&format!("Warning: {warning}"));
        }
        let ours = || plan.migrations.iter().map(|m| &m.id).collect();
        let ids: Vec<&String> = order.map_or_else(ours, |order| order.iter().collect());
        if ids.is_empty() && plan.refusals.is_empty() {
            self.text("Nothing to do.");
        }
        for id in ids {
            match plan.migrations.iter().find(|m| m.id == *id) {
                Some(migration) => self.text(&planned(migration)),
                None => self.text(id),
            }
        }
        self.object(&Ordered { plan, order })
    }

    pub fn event(&self, event: &Event) {
        if let Some(text) = in_words(event) {
            self.text(&text);
        }
        if let (Event::Warning { message }, false) = (event, self.json) {
            self.warn(&format!("Warning: {message}"));
        }
        // Events hold nothing that has no JSON form.
        let _ = self.object(event);
    }

    /// The last word of a command that did not succeed, for programs. `told` is the event of an engine that has said it
    /// already, and may know at which step.
    pub fn failure(&self, error: &Error, told: Option<Event>) {
        if !self.json {
            return;
        }
        let code = ExitCode::from(error) as u8;
        self.event(&match told {
            Some(Event::Failed { id: id @ Some(_), problem, .. }) => Event::Failed { id, problem, exit_code: code },
            _ => Event::Failed { id: None, problem: problem(error), exit_code: code },
        });
    }

    /// # Errors
    /// See [`Output::object`].
    pub fn status(&self, status: &Status) -> Result<()> {
        // The ledger names the run that took the lock last, also one that was killed since.
        let at_work = status.holder.as_ref().filter(|holder| holder.is_alive);
        for migration in &status.migrations {
            let state = match migration.state {
                State::Applied => "applied",
                State::Pending => "pending",
                State::Partly => "partly",
                State::FileMissing => "file missing",
                State::FileChanged => "file changed",
            };
            let at = migration.applied_at.map(|at| at.strftime("  %Y-%m-%d %H:%M UTC").to_string()).unwrap_or_default();
            let by_word = if migration.by_word { ", by word" } else { "" };
            self.text(&format!("{state:<13} {}{at}{by_word}", migration.id));
            if let Some(stopped) = &migration.stopped {
                self.text(&format!("              {}", how_far(stopped, at_work.is_some())));
            }
        }
        if let Some(holder) = at_work {
            self.text(&format!("At work: {}", holder.place));
        }
        self.unchecked(&status.unchecked);
        self.object(status)
    }

    /// # Errors
    /// See [`Output::object`].
    pub fn check(&self, report: &CheckReport) -> Result<()> {
        for finding in &report.findings {
            let severity = match finding.severity {
                Severity::Critical => "critical",
                Severity::Warning => "warning",
                Severity::Info => "info",
            };
            self.text(&format!("{severity}: {}: {} [{}]", finding.subject, finding.message, finding.check));
            for line in &finding.evidence {
                self.text(&format!("    {line}"));
            }
            if let Some(fix) = &finding.fix {
                self.text(&format!("    {fix}"));
            }
        }
        self.unchecked(&report.unchecked);
        if report.findings.is_empty() && report.unchecked.is_empty() {
            self.text("No problems found.");
        }
        self.object(report)
    }

    fn unchecked(&self, unchecked: &[Unchecked]) {
        for Unchecked { subject, reason } in unchecked {
            self.text(&format!("not checked: {subject}: {reason}"));
        }
    }

    /// `file` is where the draft was written, if it was.
    ///
    /// # Errors
    /// See [`Output::object`].
    pub fn draft(&self, draft: &Draft, file: Option<&Path>) -> Result<()> {
        #[derive(Serialize)]
        struct Made<'a> {
            #[serde(flatten)]
            draft: &'a Draft,
            file: Option<&'a Path>,
        }
        for step in &draft.steps {
            self.text(&format!("  {}{}", step.title, if step.destroys { " (deletes data)" } else { "" }));
            for note in &step.notes {
                self.text(&format!("     {note}"));
            }
        }
        for note in &draft.notes {
            self.text(note);
        }
        if draft.steps.is_empty() && draft.questions.is_empty() {
            self.text("Nothing to do: the migrations lead to the declared tables.");
        }
        if let Some(file) = file {
            self.text(&format!("Wrote {}. Read it before you apply it.", file.display()));
        }
        self.object(&Made { draft, file })
    }
}

/// How far a migration has come that has begun and not ended.
fn how_far(stopped: &Stopped, is_at_work: bool) -> String {
    let step = stopped.id.step;
    match (&stopped.problem, stopped.unsettled) {
        (Some(problem), _) => format!("stopped at step {step}: {}", problem.message),
        // Nobody has said how that step ended, so it may not have.
        (None, true) if is_at_work => format!("at work on step {step}"),
        (None, true) => format!("stopped at step {step}: the run was cut off"),
        // It is done, and the next one has not begun.
        (None, false) if is_at_work => format!("at work after step {step}"),
        (None, false) => format!("stopped after step {step}: the run was cut off"),
    }
}

/// What people read of a run on the standard output.
fn in_words(event: &Event) -> Option<String> {
    Some(match event {
        Event::WaitingForLock { holder } => format!("Waiting for {holder}, which is at work"),
        Event::MigrationStarted { migration, resumes } => {
            format!("{migration}{}", if *resumes { ", from where it stopped" } else { "" })
        }
        Event::StepStarted { id, title } => format!("  {}. {title}", id.step),
        Event::StepWaiting { reason, .. } => format!("     waiting: {reason}"),
        Event::StepFinished { how, unchecked, .. } => {
            let mut lines = Vec::new();
            if *how == How::Already {
                lines.push("     it was so before".to_owned());
            }
            if !unchecked.is_empty() {
                lines.push(format!("     done, but not checked on {}", unchecked.join(", ")));
            }
            return (!lines.is_empty()).then(|| lines.join("\n"));
        }
        Event::Finished { migrations } if migrations.is_empty() => "Nothing to do.".into(),
        Event::Finished { migrations } => format!("Done: {}.", count(migrations.len(), "migration")),
        // A warning goes to the standard error, and the command ends with the error of one that failed.
        _ => return None,
    })
}

/// An error for people. What a server says may repeat a row or a statement, so that part is made shorter.
#[must_use]
pub fn in_short(error: &Error) -> String {
    if matches!(error, Error::Sql { .. }) { brief(error) } else { error.to_string() }
}

/// The same as in the events of the engine.
#[must_use]
pub fn problem(error: &Error) -> Problem {
    let plain = |rule: &str| Problem { rule: rule.into(), message: in_short(error), fix: None, clickhouse_code: None };
    match error {
        Error::Refused(refusals) | Error::Halted { refusals, .. } if !refusals.is_empty() => {
            let mut problem = Problem::from(refusals[0].clone());
            problem.message = refusals.iter().map(|r| r.reason.as_str()).collect::<Vec<_>>().join("; ");
            problem
        }
        Error::Locked(_) => plain("locked"),
        Error::Stopped { .. } => plain("stopped"),
        Error::NotFound(_) | Error::Timeout { .. } | Error::NotSent { .. } | Error::Sql { code: None, .. } => {
            plain("no-connection")
        }
        Error::Sql { code, .. } => Problem { clickhouse_code: *code, ..plain("clickhouse") },
        _ => plain("error"),
    }
}

fn planned(migration: &PlannedMigration) -> String {
    let mut lines = vec![migration.id.clone()];
    if migration.resumes {
        lines[0].push_str(", from where it stopped");
    }
    for step in &migration.steps {
        lines.push(format!("  {}. {}{}", step.step, step.title, work(step)));
        if step.destroys {
            lines.push("     This cannot be undone".into());
        }
        if step.unsettled {
            lines.push("     An earlier run did not see how this ended, so that is looked up first".into());
        }
        lines.extend(step.notes.iter().map(|note| format!("     {note}")));
    }
    lines.join("\n")
}

/// What a step costs, as far as that is known.
fn work(step: &PlannedStep) -> String {
    let mut parts = Vec::new();
    match step.rewrites {
        Rewrites::Nothing => (),
        Rewrites::Little => parts.push("rewrites small parts".to_owned()),
        Rewrites::Columns => parts.push("rewrites columns".to_owned()),
        Rewrites::Table => parts.push("rewrites the table".to_owned()),
        Rewrites::Unknown => parts.push("nobody can say what it rewrites".to_owned()),
    }
    if let (false, Some(Cost { rows, bytes, seconds, .. })) = (parts.is_empty(), &step.cost) {
        parts.extend(rows.map(|rows| format!("{rows} rows")));
        parts.extend(bytes.map(size));
        parts.extend(seconds.map(|seconds| format!("about {seconds} s")));
    }
    if parts.is_empty() { String::new() } else { format!(" ({})", parts.join(", ")) }
}

fn size(bytes: u64) -> String {
    let (mut value, mut units) = (bytes, ["KiB", "MiB", "GiB", "TiB"].iter());
    let mut unit = "bytes";
    while value >= 10 * 1024
        && let Some(next) = units.next()
    {
        (value, unit) = (value / 1024, next);
    }
    format!("{value} {unit}")
}

fn count(number: usize, thing: &str) -> String {
    format!("{number} {thing}{}", if number == 1 { "" } else { "s" })
}

#[cfg(test)]
mod tests {
    use keephouse_core::Refusal;
    use keephouse_migrate::{Direction, StepId};

    use super::*;
    use crate::app::tests::SHOP;

    #[test]
    fn each_line_and_each_object_says_its_tenant() {
        let out = |tenant: Option<&str>| Output { app: SHOP, json: false, tenant: tenant.map(str::to_owned) };
        assert_eq!(out(Some("acme")).with_tenant("0001_a\n  1. x"), "acme: 0001_a\nacme:   1. x");
        assert_eq!(out(None).with_tenant("0001_a\n  1. x"), "0001_a\n  1. x");
        let event = Event::Finished { migrations: vec![] };
        let json = |tenant| serde_json::to_value(OfTenant { value: &event, tenant }).unwrap();
        assert_eq!(json(Some("acme"))["tenant"], "acme");
        assert_eq!(json(Some("acme"))["event"], json(None)["event"]);
        assert!(json(None).get("tenant").is_none());
    }

    #[test]
    fn people_see_what_a_run_waits_for_and_what_was_not_checked() {
        let words = |event: serde_json::Value| in_words(&serde_json::from_value(event).unwrap());
        let step = |event: serde_json::Value| {
            let mut all = serde_json::json!({ "migration": "0001_a", "direction": "up", "step": 2 });
            all.as_object_mut().unwrap().extend(event.as_object().unwrap().clone());
            words(all)
        };
        let waiting = step(serde_json::json!({ "event": "step-waiting", "reason": "2 parts are left" }));
        assert_eq!(waiting.as_deref(), Some("     waiting: 2 parts are left"));
        let finished = |how: &str, unchecked: &[&str]| {
            step(serde_json::json!({ "event": "step-finished", "how": how, "unchecked": unchecked }))
        };
        assert_eq!(finished("seen", &[]), None);
        assert_eq!(
            finished("already", &["ch2"]).as_deref(),
            Some("     it was so before\n     done, but not checked on ch2")
        );
        let waits = words(serde_json::json!({ "event": "waiting-for-lock", "holder": "kh on a" }));
        assert_eq!(waits.as_deref(), Some("Waiting for kh on a, which is at work"));
    }

    #[test]
    fn a_step_that_is_done_is_told_from_one_that_was_cut_off() {
        let stopped = |unsettled, problem: Option<&str>| {
            let id = StepId { migration: "0001_a".into(), direction: Direction::Up, step: 2, part: None };
            Stopped { id, unsettled, problem: problem.map(|text| Problem::from(Refusal::new("half-way", text))) }
        };
        assert_eq!(how_far(&stopped(true, None), false), "stopped at step 2: the run was cut off");
        assert_eq!(how_far(&stopped(false, None), false), "stopped after step 2: the run was cut off");
        assert_eq!(how_far(&stopped(true, None), true), "at work on step 2");
        assert_eq!(how_far(&stopped(false, None), true), "at work after step 2");
        for unsettled in [true, false] {
            assert_eq!(how_far(&stopped(unsettled, Some("no table")), false), "stopped at step 2: no table");
        }
    }

    #[test]
    fn sizes_are_short() {
        for (bytes, text) in [
            (0, "0 bytes"),
            (10_239, "10239 bytes"),
            (10_240, "10 KiB"),
            (52_428_800, "50 MiB"),
            (u64::MAX, "16777215 TiB"),
        ] {
            assert_eq!(size(bytes), text);
        }
    }

    #[test]
    fn an_error_becomes_a_problem_with_its_rule() {
        let refusals = vec![Refusal::new("no-down", "a").with_fix("Write one"), Refusal::new("half-way", "b")];
        let problem = problem(&Error::Refused(refusals));
        assert_eq!((problem.rule.as_str(), problem.message.as_str()), ("no-down", "a; b"));
        assert_eq!(problem.fix.as_deref(), Some("Write one"));
        assert_eq!(super::problem(&Error::Locked("x".into())).rule, "locked");
        let sql = |code, message: &str| Error::Sql { node: "ch1".into(), code, message: message.into() };
        assert_eq!(super::problem(&sql(None, "connection reset")).rule, "no-connection");
        assert_eq!(super::problem(&sql(Some(60), "no table")).clickhouse_code, Some(60));
    }

    #[test]
    fn a_value_that_a_server_repeats_is_not_shown() {
        let message = "Cannot parse string 'hunter2' as UInt8";
        let error = Error::Sql { node: "ch1".into(), code: Some(6), message: message.into() };
        assert!(!in_short(&error).contains("hunter2") && in_short(&error).contains("Cannot parse"), "{error}");
        assert!(!problem(&error).message.contains("hunter2"));
        let ours = Error::Other("cannot read the table 'x'".into());
        assert_eq!(in_short(&ours), "cannot read the table 'x'");
    }
}
