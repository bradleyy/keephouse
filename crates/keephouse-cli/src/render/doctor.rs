//! What checks found.

use keephouse_core::check::{Finding, Severity};

use super::{Page, Tone, count};
use crate::backend::doctor::{Listed, Report};
use crate::terminal::Look;

/// A finding can show on hundreds of tables. After this many, a number does. `--json` has them all.
const FEW: usize = 5;

pub fn report(report: &Report, look: Look) -> String {
    let mut page = Page::new(look);
    page.line(Tone::Heading, &format!("Cluster {}, {:.0}", report.cluster, report.checked_at));
    page.blank();
    findings(&mut page, |severity| {
        report.problems.iter().filter(|p| p.severity == severity).map(|p| p.findings.as_slice()).collect()
    });
    if !report.unchecked.is_empty() {
        page.line(Tone::Caution, "Could not check: these may hide problems");
        page.blank();
        for unchecked in &report.unchecked {
            let places = unchecked.places.join(", ");
            let places = if places.is_empty() { places } else { format!("{places}: ") };
            page.item(Tone::Plain, "  - ", &format!("{places}{}", unchecked.reason));
            for reason in &unchecked.more_reasons {
                page.item(Tone::Plain, "    Also: ", reason);
            }
            page.item(Tone::Quiet, "    Checks: ", &unchecked.checks.join(", "));
        }
        page.blank();
    }
    if !report.silenced.is_empty() {
        page.line(Tone::Heading, "Silenced in the configuration");
        page.blank();
        for silenced in &report.silenced {
            let Finding { subject, message, check, .. } = &silenced.finding;
            page.item(Tone::Plain, "  - ", &format!("{subject}: {message}"));
            page.item(Tone::Plain, "    Accepted: ", &silenced.reason);
            page.item(Tone::Quiet, "    Check: ", check);
        }
        page.blank();
    }
    for note in &report.notes {
        page.item(Tone::Caution, "Note: ", note);
    }
    let counts = report.counts;
    page.line(
        Tone::Heading,
        &format!(
            "{} critical, {}, {} info. {} passed, {} could not look everywhere.",
            counts.critical,
            count(counts.warning, "warning"),
            counts.info,
            count(counts.passed, "check"),
            counts.unchecked,
        ),
    );
    if report.checks.is_empty() {
        page.line(Tone::Caution, "No check ran, so this says nothing about the cluster.");
    }
    page.finish()
}

/// `of` gives the groups of findings of one severity. Those of one group say the same about different things.
pub fn findings<'a>(page: &mut Page, of: impl Fn(Severity) -> Vec<&'a [Finding]>) {
    for (severity, tone, heading) in [
        (Severity::Critical, Tone::Danger, "Critical: broken, or data is at risk now"),
        (Severity::Warning, Tone::Caution, "Warning: will cause trouble if left alone"),
        (Severity::Info, Tone::Heading, "Info: good to know"),
    ] {
        let groups = of(severity);
        if groups.is_empty() {
            continue;
        }
        page.line(tone, heading);
        page.blank();
        for group in groups {
            show(page, group);
        }
        page.blank();
    }
}

fn show(page: &mut Page, group: &[Finding]) {
    let shown = &group[..group.len().min(FEW)];
    for (number, finding) in shown.iter().enumerate() {
        page.item(Tone::Plain, "  - ", &format!("{}: {}", finding.subject, finding.message));
        for evidence in &finding.evidence {
            page.item(Tone::Plain, "    Seen: ", evidence);
        }
        // Once is enough when the next one needs the same.
        if let Some(fix) = &finding.fix
            && shown.get(number + 1).is_none_or(|next| next.fix != finding.fix)
        {
            page.item(Tone::Plain, "    Fix: ", fix);
        }
    }
    if group.len() > FEW {
        page.item(Tone::Plain, "  - ", &format!("and {} more like these. --json shows all", group.len() - FEW));
    }
    if let Some(finding) = group.first() {
        page.item(Tone::Quiet, "    Check: ", &finding.check);
    }
}

pub fn checks(checks: &[Listed], look: Look) -> String {
    let mut page = Page::new(look);
    let rows: Vec<_> =
        checks.iter().map(|c| vec![(Tone::Plain, c.id.clone()), (Tone::Plain, c.about.clone())]).collect();
    page.table(&["CHECK", "WHAT IT LOOKS FOR"], &rows);
    page.finish()
}
