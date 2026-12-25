//! Making checks and reporting what they saw.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use jiff::Timestamp;
use keephouse_core::check::{Check, CheckCx, Finding, Gap, Looked, Severity};
use keephouse_core::config::Silence;
use keephouse_core::{ClusterName, Error, ExitCode, Result};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, timeout_at};

use crate::ask::{Asker, Lines};
use crate::gaps::{collecting, gap, seen_at};
use crate::{no_machines, version_note};

/// How long to wait. What takes longer is reported as not checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// One question to one node.
    pub call: Duration,
    /// One check. All checks start together and share the nodes, so this includes waiting for others.
    pub check: Duration,
    /// Everything.
    pub whole: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self { call: Duration::from_secs(20), check: Duration::from_secs(60), whole: Duration::from_secs(90) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub cluster: ClusterName,
    pub checked_at: Timestamp,
    pub counts: Counts,
    /// Worst first, then by subject.
    pub problems: Vec<Problem>,
    /// Findings that the configuration accepts. They count nowhere else.
    pub silenced: Vec<Silenced>,
    /// What nobody can say is healthy.
    pub unchecked: Vec<Unchecked>,
    /// Every check that was asked for, by id.
    pub checks: Vec<Checked>,
    /// What the reader should know about the report itself.
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    /// Problems, however many nodes and tables each one shows on.
    pub critical: usize,
    pub warning: usize,
    pub info: usize,
    /// Checks that saw everything they needed and found nothing.
    pub passed: usize,
    /// Checks that could not look everywhere, including those that found something elsewhere.
    pub unchecked: usize,
}

/// One kind of finding, wherever it shows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub check: String,
    pub severity: Severity,
    /// At least one, by subject. Their messages differ at most in numbers and names.
    pub findings: Vec<Finding>,
}

/// A finding that an entry of `silence` in `kh.toml` fits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Silenced {
    pub finding: Finding,
    /// From the configuration.
    pub reason: String,
}

/// Something that could not be looked at, and the checks that needed it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unchecked {
    /// Nodes, mostly. Empty when the check as a whole failed.
    pub places: Vec<String>,
    /// Where there are several places, `<name>` in it stands for each of them.
    pub reason: String,
    /// Other reasons of the same kind. They differ from the first in numbers and names.
    pub more_reasons: Vec<String>,
    pub checks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checked {
    pub id: String,
    pub outcome: Outcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Outcome {
    /// Saw everything it needed and found nothing, or nothing that the configuration does not accept.
    Passed,
    /// Found something. It may still have missed other places; `unchecked` then names it.
    Found,
    /// Found nothing, but could not look everywhere.
    Unknown,
}

/// One line of `kh doctor --list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listed {
    pub id: String,
    pub about: String,
}

/// The checks by id.
#[must_use]
pub fn list(checks: &[Box<dyn Check>]) -> Vec<Listed> {
    let mut all: Vec<_> = checks.iter().map(|c| Listed { id: c.id().into(), about: c.about().into() }).collect();
    all.sort_by(|a, b| a.id.cmp(&b.id));
    all
}

/// Keep the checks that `wanted` names, by id (`replication/lag`) or by group (`replication`). Nothing
/// wanted means every check.
///
/// # Errors
/// When a name fits no check. Leaving it out silently would look like a pass.
pub fn select(checks: Vec<Box<dyn Check>>, wanted: &[String]) -> Result<Vec<Box<dyn Check>>> {
    let fits = |name: &String, id: &str| id == name || id.split_once('/').is_some_and(|(group, _)| group == name);
    if let Some(unknown) = wanted.iter().find(|name| !checks.iter().any(|check| fits(name, check.id()))) {
        let message = format!("there is no check or group of checks named `{unknown}`; kh doctor --list shows them");
        return Err(Error::Other(message.into()));
    }
    Ok(checks.into_iter().filter(|c| wanted.is_empty() || wanted.iter().any(|name| fits(name, c.id()))).collect())
}

/// Refuse entries of `silence` in `kh.toml` that name no check. `all` are the checks there are, not only the chosen ones.
///
/// # Errors
/// When there is such an entry. It does nothing, and the finding it was written for still counts.
pub fn known(all: &[Box<dyn Check>], silence: &[Silence]) -> Result<()> {
    match silence.iter().find(|entry| !all.iter().any(|check| check.id() == entry.check)) {
        None => Ok(()),
        Some(Silence { check, .. }) => Err(Error::Config(format!(
            "`silence` names the check `{check}`, and there is none with that id; kh doctor --list shows them"
        ))),
    }
}

/// Make all checks at once and wait no longer than `limits` allow. Findings that an entry of `silence` fits are listed
/// apart and do not count.
pub async fn run(cx: &CheckCx, checks: &[Box<dyn Check>], limits: &Limits, silence: &[Silence]) -> Report {
    if let Some(reason) = no_machines(&cx.topology) {
        let gaps = [gap("", reason)];
        let made = checks.iter().map(|check| Made { id: check.id(), findings: Vec::new(), gaps: gaps.to_vec() });
        let made = made.collect();
        return Report::new(cx.topology.cluster.clone(), Timestamp::now(), made, Vec::new(), silence);
    }
    let lines = Lines::new(cx, limits.call);
    let end = Instant::now() + limits.whole;
    let made = join_all(checks.iter().map(|check| make(check.as_ref(), cx, &lines, limits, end))).await;
    let notes = version_note(&cx.topology, &lines.versions()).into_iter().collect();
    Report::new(cx.topology.cluster.clone(), Timestamp::now(), made, notes, silence)
}

/// What one check came to.
struct Made {
    id: &'static str,
    findings: Vec<Finding>,
    gaps: Vec<Gap>,
}

async fn make(check: &dyn Check, cx: &CheckCx, lines: &Arc<Lines>, limits: &Limits, end: Instant) -> Made {
    let now = Instant::now();
    let own = now + limits.check;
    let until = own.min(end);
    // The last twentieth is for the check to put together what it has.
    let asker = Asker::new(lines, until - (until - now) / 20);
    let (result, so_far) = collecting(timeout_at(until, check.run(&asker.cx(cx)))).await;
    let Looked { mut findings, mut gaps } = match result {
        Ok(result) => seen_at("", result),
        Err(_) => {
            let what = if own <= end {
                format!("the check was not finished after {} s", limits.check.as_secs())
            } else {
                let whole = limits.whole.as_secs();
                format!("the check was not finished when the time for the whole run, {whole} s, was up")
            };
            Looked { findings: Vec::new(), gaps: [so_far.gaps, vec![gap("", what)]].concat() }
        }
    };
    if asker.is_late() || Instant::now() >= until {
        for mut finding in so_far.findings {
            if !findings.iter().any(|f| (&f.subject, &f.message) == (&finding.subject, &finding.message)) {
                finding.check = check.id().into();
                finding.evidence.push("seen once: there was no time left to look again".into());
                findings.push(finding);
            }
        }
    }
    for (place, reason) in asker.silent() {
        if !gaps.iter().any(|gap| gap.place == place) {
            gaps.push(Gap { place, reason });
        }
    }
    Made { id: check.id(), findings, gaps }
}

impl Report {
    fn new(
        cluster: ClusterName,
        checked_at: Timestamp,
        made: Vec<Made>,
        mut notes: Vec<String>,
        silence: &[Silence],
    ) -> Self {
        let mut checks = Vec::new();
        let mut counts = Counts::default();
        let (mut findings, mut gaps, mut silenced) = (Vec::new(), Vec::new(), Vec::new());
        for mut check in made {
            let entries: Vec<_> = silence.iter().filter(|entry| entry.check == check.id).collect();
            // Only a check that saw everything can say that there is nothing to accept.
            if check.gaps.is_empty() {
                let unused = entries.iter().filter(|entry| !check.findings.iter().any(|found| fits(entry, found)));
                notes.extend(unused.map(|entry| idle(entry)));
            }
            check.findings.retain_mut(|finding| {
                let fitting: Vec<_> = entries.iter().filter(|entry| fits(entry, finding)).collect();
                let entry = fitting.iter().find(|entry| entry.severity >= finding.severity);
                silenced.extend(entry.map(|entry| Silenced { finding: finding.clone(), reason: entry.reason.clone() }));
                if entry.is_none()
                    && let Some(worst) = fitting.iter().map(|entry| entry.severity).max()
                {
                    let worst = if worst == Severity::Info { "as information" } else { "up to a warning" };
                    finding.evidence.push(format!("`silence` in kh.toml accepts this only {worst}"));
                }
                entry.is_none()
            });
            let outcome = match (check.findings.is_empty(), check.gaps.is_empty()) {
                (false, _) => Outcome::Found,
                (true, false) => Outcome::Unknown,
                (true, true) => Outcome::Passed,
            };
            counts.passed += usize::from(outcome == Outcome::Passed);
            counts.unchecked += usize::from(!check.gaps.is_empty());
            checks.push(Checked { id: check.id.into(), outcome });
            findings.extend(check.findings);
            gaps.extend(check.gaps.into_iter().map(|gap| (check.id, gap)));
        }
        checks.sort_by(|a, b| a.id.cmp(&b.id));
        let problems = group_findings(findings);
        for problem in &problems {
            *match problem.severity {
                Severity::Critical => &mut counts.critical,
                Severity::Warning => &mut counts.warning,
                Severity::Info => &mut counts.info,
            } += 1;
        }
        silenced.sort_by(|a, b| {
            let key = |s: &Silenced| (s.finding.check.clone(), s.finding.subject.clone(), s.finding.message.clone());
            key(a).cmp(&key(b))
        });
        silenced.dedup();
        Self { cluster, checked_at, counts, problems, silenced, unchecked: group_gaps(gaps), checks, notes }
    }

    /// The exit code for `--fail-on`. Problems come first. Then doubt: a check that could not look
    /// everywhere, or no check at all, is not success.
    #[must_use]
    pub fn exit_code(&self, fail_on: Severity) -> ExitCode {
        if self.problems.iter().any(|problem| problem.severity >= fail_on) {
            ExitCode::Findings
        } else if !self.unchecked.is_empty() || self.checks.is_empty() {
            ExitCode::Failure
        } else {
            ExitCode::Ok
        }
    }
}

/// Whether the entry is about this finding. It may still be worse than what the entry accepts.
fn fits(entry: &Silence, finding: &Finding) -> bool {
    entry.subject.as_ref().is_none_or(|subject| *subject == finding.subject)
}

fn idle(Silence { check, subject, .. }: &Silence) -> String {
    let about = subject.as_ref().map(|subject| format!(" about {subject}")).unwrap_or_default();
    format!("`silence` in kh.toml accepts findings of {check}{about}, and there are none; you can remove that entry")
}

/// Put findings of one check together when they say the same, apart from names and numbers.
fn group_findings(mut findings: Vec<Finding>) -> Vec<Problem> {
    findings.sort_by(|a, b| (&a.subject, &a.message).cmp(&(&b.subject, &b.message)));
    findings.dedup();
    let mut groups: BTreeMap<(String, Severity, String), Vec<Finding>> = BTreeMap::new();
    for finding in findings {
        let key = (finding.check.clone(), finding.severity, shape(&finding.message, &finding.subject));
        groups.entry(key).or_default().push(finding);
    }
    let mut problems: Vec<_> =
        groups.into_iter().map(|((check, severity, _), findings)| Problem { check, severity, findings }).collect();
    let first = |problem: &Problem| problem.findings.first().map(|f| f.subject.clone());
    problems.sort_by_cached_key(|problem| (std::cmp::Reverse(problem.severity), first(problem), problem.check.clone()));
    problems
}

/// Put together what failed for the same reason: first the checks at one place, then the places where
/// the same checks failed.
fn group_gaps(gaps: Vec<(&str, Gap)>) -> Vec<Unchecked> {
    /// What failed at one place.
    #[derive(Default)]
    struct Failed {
        reasons: Vec<String>,
        checks: BTreeSet<String>,
    }
    let mut by_place: BTreeMap<(String, String), Failed> = BTreeMap::new();
    for (check, Gap { place, reason }) in gaps {
        let failed = by_place.entry((place.clone(), shape(&reason, &place))).or_default();
        failed.reasons.push(reason);
        failed.checks.insert(check.to_owned());
    }
    let mut by_checks: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for ((place, shape), Failed { reasons, checks }) in by_place {
        by_checks.entry((checks, shape)).or_default().push((place, reasons));
    }
    let mut unchecked: Vec<_> = by_checks
        .into_iter()
        .map(|((checks, _), places)| {
            let shared = places.len() > 1;
            let reasons = places.iter().flat_map(|(place, reasons)| {
                reasons
                    .iter()
                    .map(move |reason| if shared { replace_word(reason, place, "<name>") } else { reason.clone() })
            });
            let mut reasons = distinct(reasons).into_iter();
            Unchecked {
                reason: reasons.next().unwrap_or_default(),
                more_reasons: reasons.collect(),
                places: places.into_iter().map(|(place, _)| place).filter(|place| !place.is_empty()).collect(),
                checks: checks.into_iter().collect(),
            }
        })
        .collect();
    unchecked.sort_by(|a, b| (&a.places, &a.checks, &a.reason).cmp(&(&b.places, &b.checks, &b.reason)));
    unchecked
}

/// Each reason once. A query id makes no difference to the reader.
fn distinct(reasons: impl Iterator<Item = String>) -> Vec<String> {
    let is_id = |word: &str| word.len() == 36 && word.chars().all(|c| c.is_ascii_hexdigit() || c == '-');
    let mut known = BTreeSet::new();
    let words = |reason: &String| {
        reason.split(' ').filter(|word| !is_id(bare(word))).map(ToOwned::to_owned).collect::<Vec<_>>()
    };
    reasons.filter(|reason| known.insert(words(reason))).collect()
}

fn replace_word(text: &str, word: &str, by: &str) -> String {
    let replaced = text.split(' ').map(|w| if bare(w) == word { w.replacen(word, by, 1) } else { w.to_owned() });
    replaced.collect::<Vec<_>>().join(" ")
}

fn bare(word: &str) -> &str {
    word.trim_matches(|c: char| c.is_ascii_punctuation())
}

/// The text without what differs from place to place: the words of `name`, and every word with a digit
/// in it, such as a count, a query id or an address.
fn shape(text: &str, name: &str) -> String {
    let names: Vec<_> = name.split_whitespace().collect();
    let varies = |word: &&str| names.contains(&bare(word)) || word.contains(|c: char| c.is_ascii_digit());
    text.split_whitespace().map(|word| if varies(&word) { "#" } else { word }).collect::<Vec<_>>().join(" ")
}
