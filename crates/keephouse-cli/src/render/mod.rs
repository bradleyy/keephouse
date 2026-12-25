//! What the commands print, for people and as JSON.

pub mod backup;
pub mod doctor;
pub mod local;
pub mod migrate;
mod page;
pub mod status;

use keephouse_core::Node;
use keephouse_core::plan::Danger;
use serde::Serialize;

use crate::backend::Details;
use crate::failure::Failure;
use crate::plan::{Preview, StepOutlook, StepPreview};
use crate::terminal::Look;

pub use page::{Page, Tone, clean};

/// What a table says where there was no answer.
const NOT_CHECKED: &str = "could not check";

/// One line of JSON.
pub fn json<T: Serialize>(value: &T) -> String {
    // The types here hold only strings, numbers and lists, which always serialize. If one ever does not, the reader
    // must still get JSON that is not mistaken for a result.
    let text = serde_json::to_string(value).unwrap_or_else(|e| {
        serde_json::json!({ "event": "error", "kind": "output", "message": e.to_string(), "exit_code": 1 }).to_string()
    });
    text + "\n"
}

pub fn plan(preview: &Preview, look: Look) -> String {
    let mut page = Page::new(look);
    page.line(Tone::Heading, &format!("Plan for cluster {}: {}", preview.cluster, preview.change));
    if let Some(node) = &preview.node {
        page.item(Tone::Plain, "Node: ", &describe(node));
    }
    match &preview.details {
        Some(Details::Backup { name }) => page.item(Tone::Plain, "Backup: ", name),
        Some(Details::Version { version }) => page.item(Tone::Plain, "Version: ", &version.to_string()),
        Some(Details::Migrations(plan)) => page.item(Tone::Plain, "Database: ", &plan.database),
        Some(Details::Hosts(comparison)) => page.item(Tone::Plain, "Database: ", &comparison.database),
        None => {}
    }
    if let Some(file) = &preview.config_file {
        page.item(Tone::Plain, "Config: ", file);
    }
    if preview.resumed {
        page.line(Tone::Caution, "An earlier run of this did not finish. This one goes on from there.");
    }
    page.blank();
    let digits = preview.steps.len().to_string().len();
    for (number, step) in (1..).zip(&preview.steps) {
        let (tone, words) = outlook(step);
        let lead = format!("  {number:digits$}. ");
        let planned = match &preview.details {
            Some(Details::Migrations(plan)) => plan.migrations.iter().find(|m| m.id == step.id),
            _ => None,
        };
        match planned {
            // The title has all statements in one line. Here each gets its own, with what it takes.
            Some(migration) => {
                page.item(tone, &lead, &format!("{} ({words})", migrate::name(migration)));
                migrate::steps(&mut page, migration);
            }
            None => page.item(tone, &lead, &format!("{} ({words})", step.title)),
        }
    }
    if preview.steps.is_empty() {
        page.line(Tone::Plain, "  No steps.");
    }
    match &preview.details {
        Some(Details::Migrations(plan)) => migrate::warnings(&mut page, &plan.warnings),
        Some(Details::Hosts(comparison)) => {
            page.blank();
            migrate::gaps(&mut page, comparison);
        }
        Some(Details::Backup { .. } | Details::Version { .. }) | None => {}
    }
    list(&mut page, Tone::Plain, "It will not:", &preview.will_not);
    list(&mut page, Tone::Danger, "You accept:", &preview.accepted);
    page.finish()
}

/// Whether a step runs, and whether that can be undone.
fn outlook(step: &StepPreview) -> (Tone, &'static str) {
    match (step.state, step.danger) {
        // Such a step counts when consent is asked for, because the cluster can change until then.
        (StepOutlook::Done, Danger::Destructive) => {
            (Tone::Danger, "already done; CANNOT BE UNDONE if it has to run again")
        }
        (StepOutlook::Done, _) => (Tone::Quiet, "already done"),
        (_, Danger::None) => (Tone::Plain, "changes nothing"),
        (_, Danger::Reversible) => (Tone::Plain, "can be undone"),
        (_, Danger::Disruptive) => (Tone::Caution, "takes a node out of service for a while"),
        (_, Danger::Destructive) => (Tone::Danger, "CANNOT BE UNDONE"),
    }
}

fn list(page: &mut Page, tone: Tone, heading: &str, items: &[String]) {
    if items.is_empty() {
        return;
    }
    page.blank();
    page.line(Tone::Heading, heading);
    for item in items {
        page.item(tone, "  - ", item);
    }
}

fn describe(node: &Node) -> String {
    let mut text = format!("{} ({})", node.name, node.id);
    if let Some(shard) = &node.shard {
        text += &format!(", shard {shard}");
    }
    if let Some(zone) = &node.zone {
        text += &format!(", {zone}");
    }
    text
}

fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    #[allow(clippy::cast_precision_loss)]
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 { format!("{bytes} B") } else { format!("{value:.1} {}", UNITS[unit]) }
}

fn count(n: usize, noun: &str) -> String {
    let plural = if n == 1 { "" } else { "s" };
    format!("{n} {noun}{plural}")
}

pub fn failure(failure: &Failure, look: Look) -> String {
    let mut page = Page::new(look);
    if failure.refusals.is_empty() {
        page.paragraph(Tone::Danger, "Error: ", &failure.message);
    } else {
        page.line(Tone::Danger, "Refused:");
        for refusal in &failure.refusals {
            page.item(Tone::Plain, "  - ", &format!("{} [{}]", refusal.reason, refusal.rule));
            if let Some(fix) = &refusal.fix {
                page.item(Tone::Plain, "    Fix: ", fix);
            }
        }
    }
    if let Some(next) = &failure.next {
        page.line(Tone::Plain, next);
    }
    page.finish()
}

/// A remark of our own for people, outside any report. It may have several lines.
pub fn note(text: &str, look: Look) -> String {
    let mut page = Page::new(look);
    for line in text.lines() {
        page.item(Tone::Plain, "", line);
    }
    page.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_with_several_lines_stays_one_block() {
        let failure = Failure::usage("the server said:\n\nAll steps are done.\r\nReally");
        let text = super::failure(&failure, Look::default());
        assert_eq!(text, "Error: the server said:\n\n  All steps are done.\n  Really\n");
    }
}
