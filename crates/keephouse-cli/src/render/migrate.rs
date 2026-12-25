//! Migrations: plans, their state, and hosts that differ.

use keephouse_core::check::Severity;

use super::{Page, Tone, count, doctor, list, size};
use crate::backend::Made;
use crate::backend::migrate::{
    CheckReport, Comparison, Cost, Direction, MigrationStatus, Plan, PlannedMigration, PlannedStep, Remedy, Rewrites,
    State, Status, Undo,
};
use crate::terminal::Look;

/// A plan that is only shown. `heading` says for what.
pub fn plan(plan: &Plan, heading: &str, look: Look) -> String {
    let mut page = Page::new(look);
    page.line(Tone::Heading, heading);
    page.item(Tone::Plain, "Database: ", &format!("{}, on {}", plan.database, plan.hosts.join(", ")));
    page.blank();
    if plan.migrations.is_empty() && plan.refusals.is_empty() {
        page.line(Tone::Plain, "Nothing to do.");
    }
    let digits = plan.migrations.len().to_string().len();
    for (number, migration) in (1..).zip(&plan.migrations) {
        page.item(Tone::Plain, &format!("  {number:digits$}. "), &name(migration));
        steps(&mut page, migration);
    }
    warnings(&mut page, &plan.warnings);
    page.finish()
}

pub fn name(migration: &PlannedMigration) -> String {
    format!("{}{}", migration.id, if migration.resumes { ", from where it stopped" } else { "" })
}

/// Each statement, with what it takes and what is left of the data.
pub fn steps(page: &mut Page, migration: &PlannedMigration) {
    const UNDER: &str = "       ";
    for step in &migration.steps {
        page.item(Tone::Plain, "     - ", &format!("line {}: {}", step.line, step.title));
        if let Some(work) = work(step) {
            page.item(Tone::Caution, UNDER, &work);
        }
        if step.destroys {
            page.item(Tone::Danger, UNDER, "This deletes data for good.");
        }
        if step.unsettled {
            page.item(Tone::Caution, UNDER, "An earlier run did not see how this ended, so that is looked up first.");
        }
        for note in &step.notes {
            page.item(Tone::Plain, UNDER, note);
        }
    }
    let has = |undo| migration.steps.iter().any(|step| step.undo == undo);
    let undo = if has(Undo::Never) {
        "not possible for everything it does".into()
    } else if has(Undo::ByHand) {
        "only by hand, because the file has no `-- down` part".into()
    } else if has(Undo::ApplyAgain) {
        "apply it again".into()
    } else {
        format!("kh migrate down {}", migration.id)
    };
    page.item(Tone::Plain, "     Undo: ", &undo);
}

/// What a step writes again, if it does.
fn work(step: &PlannedStep) -> Option<String> {
    let what = match step.rewrites {
        Rewrites::Nothing => return None,
        Rewrites::Little => "Writes small parts again",
        Rewrites::Columns => "Writes columns again",
        Rewrites::Table => "Writes the whole table again",
        Rewrites::Unknown => return Some("Nobody can say how much of the table it writes again.".into()),
    };
    let Some(Cost { rows, bytes, needs_free, free, seconds }) = &step.cost else {
        return Some(format!("{what}. How much that is depends on a step before it."));
    };
    let parts = [
        rows.map(|rows| format!("{rows} rows")),
        bytes.map(size),
        seconds.map(|seconds| format!("about {seconds} s")),
        needs_free.map(|needs| {
            let has = free.map_or("nobody can say how much is".into(), |free| format!("has {}", size(free)));
            format!("needs {} free and {has}", size(needs))
        }),
    ];
    let parts: Vec<_> = parts.into_iter().flatten().collect();
    if parts.is_empty() {
        return Some(format!("{what}. How much that is could not be measured."));
    }
    Some(format!("{what}: {}.", parts.join(", ")))
}

pub fn warnings(page: &mut Page, warnings: &[String]) {
    if !warnings.is_empty() {
        page.blank();
    }
    for warning in warnings {
        page.item(Tone::Caution, "Warning: ", warning);
    }
}

pub fn comparison(comparison: &Comparison, heading: &str, look: Look) -> String {
    let mut page = Page::new(look);
    page.line(Tone::Heading, heading);
    page.item(Tone::Plain, "Database: ", &format!("{}, on {}", comparison.database, comparison.compared.join(", ")));
    page.blank();
    gaps(&mut page, comparison);
    page.finish()
}

/// The hosts after a repair.
pub fn hosts(now: &Comparison, look: Look) -> String {
    let mut page = Page::new(look);
    page.blank();
    gaps(&mut page, now);
    page.finish()
}

/// How each host differs, why, and what a repair runs there.
pub fn gaps(page: &mut Page, comparison: &Comparison) {
    let mut host = "";
    for gap in &comparison.gaps {
        if gap.host != host {
            host = &gap.host;
            page.line(Tone::Heading, host);
        }
        page.item(Tone::Plain, "  - ", &gap.message);
        match &gap.remedy {
            Remedy::Repair { statements, destroys } => {
                for statement in statements {
                    page.paragraph(Tone::Plain, "    Runs: ", statement);
                }
                if *destroys {
                    page.item(Tone::Danger, "    ", "This deletes data for good.");
                }
            }
            Remedy::Person { advice } => page.item(Tone::Caution, "    Left to you: ", advice),
        }
    }
    let away: Vec<_> = comparison.outstanding.iter().map(|o| format!("{}: {}", o.host, o.reason)).collect();
    if comparison.gaps.is_empty() && away.is_empty() {
        page.line(Tone::Plain, "Every host has what the migrations gave it.");
    }
    list(page, Tone::Caution, "Not known to be up to date:", &away);
}

pub fn status(status: &Status, look: Look) -> String {
    let mut page = Page::new(look);
    let rows: Vec<_> = status.migrations.iter().map(row).collect();
    page.table(&["MIGRATION", "STATE", "APPLIED AT", "DETAIL"], &rows);
    if let Some(holder) = &status.holder {
        page.blank();
        let (tone, label) = if holder.is_alive { (Tone::Plain, "At work: ") } else { (Tone::Caution, "Cut off: ") };
        let does = match holder.direction {
            Some(Direction::Up) => ", which applies migrations",
            Some(Direction::Down) => ", which takes migrations back",
            None => "",
        };
        page.item(tone, label, &format!("{}{does}", holder.place));
    }
    unchecked(&mut page, status.unchecked.iter().map(|u| (&u.subject, &u.reason)));
    page.finish()
}

fn row(migration: &MigrationStatus) -> Vec<(Tone, String)> {
    let state = match migration.state {
        State::Applied => (Tone::Good, "applied"),
        State::Pending => (Tone::Plain, "pending"),
        State::Partly => (Tone::Danger, "partly applied"),
        State::FileMissing => (Tone::Caution, "applied, file missing"),
        State::FileChanged => (Tone::Caution, "applied, file changed"),
    };
    let mut detail = Vec::new();
    if migration.by_word {
        detail.push("somebody said so; its statements did not run".to_owned());
    }
    if let Some(stopped) = &migration.stopped {
        let why = stopped.problem.as_ref().map_or("the run was cut off", |problem| &problem.message);
        // The last step that anything is known about. Without a problem and without a doubt, it is done.
        let is_done = stopped.problem.is_none() && !stopped.unsettled;
        detail.push(format!("stopped {} step {}: {why}", if is_done { "after" } else { "at" }, stopped.id.step));
        if stopped.unsettled {
            detail.push("nobody knows yet whether that step ran".into());
        }
    }
    vec![
        (Tone::Plain, migration.id.clone()),
        (state.0, state.1.into()),
        (Tone::Plain, migration.applied_at.map_or_else(|| "-".into(), |at| format!("{at:.0}"))),
        (Tone::Plain, if detail.is_empty() { "-".into() } else { detail.join("; ") }),
    ]
}

pub fn check(report: &CheckReport, look: Look) -> String {
    let mut page = Page::new(look);
    doctor::findings(&mut page, |severity| {
        let findings = report.findings.iter().filter(move |finding| finding.severity == severity);
        findings.map(std::slice::from_ref).collect()
    });
    unchecked(&mut page, report.unchecked.iter().map(|u| (&u.subject, &u.reason)));
    if report.findings.iter().all(|finding| finding.severity == Severity::Info) && report.unchecked.is_empty() {
        page.line(Tone::Good, "The hosts have what the migrations gave them.");
    }
    page.finish()
}

fn unchecked<'a>(page: &mut Page, unchecked: impl Iterator<Item = (&'a String, &'a String)>) {
    let unchecked: Vec<_> = unchecked.map(|(subject, reason)| format!("{subject}: {reason}")).collect();
    list(page, Tone::Caution, "Could not check:", &unchecked);
}

pub fn made(made: &Made, look: Look) -> String {
    let mut page = Page::new(look);
    let draft = &made.draft;
    for step in &draft.steps {
        page.item(Tone::Plain, "  - ", &step.title);
        if step.rebuild {
            page.item(Tone::Caution, "    ", "This copies the whole table.");
        }
        if step.destroys {
            page.item(Tone::Danger, "    ", "This deletes data for good.");
        }
        for note in &step.notes {
            page.item(Tone::Plain, "    ", note);
        }
    }
    for note in &draft.notes {
        page.item(Tone::Plain, "Note: ", note);
    }
    match &made.file {
        Some(file) => {
            let steps = count(draft.steps.len(), "step");
            let words = format!("Wrote {}, with {steps}. Read it before you apply it.", file.display());
            page.line(Tone::Plain, &words);
        }
        None => page.line(Tone::Plain, "Nothing to write: the migrations lead to the declared schema."),
    }
    page.finish()
}
