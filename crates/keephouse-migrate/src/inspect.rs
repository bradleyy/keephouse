//! What was applied, and whether the servers still have it. Changes nothing.

use std::collections::{BTreeMap, BTreeSet};

use jiff::Timestamp;
use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::literal;
use keephouse_core::text::brief;
use keephouse_core::{Error, Result};

use crate::action::{Action, Name, Thing, is_access};
use crate::catchup::CatchUp;
use crate::catchup::report::{Comparison, Gap, What};
use crate::cluster::Look;
use crate::cost::rows_problem;
use crate::engine::{Engine, missed};
use crate::files::{Direction, Set};
use crate::history::{Attempt, History, Past};
use crate::ledger::Ledger;
use crate::planning::has_changed;
use crate::rebuild;
use crate::report::{CheckReport, Event, FORMAT, Holder, MigrationStatus, State, Status, Stopped, Unchecked};
use crate::route::label;

impl Engine {
    /// What the ledger says about every migration.
    ///
    /// # Errors
    /// When no server can read it.
    pub async fn status(&self, set: &Set) -> Result<Status> {
        let history = Ledger::new(self.cluster.clone()).read().await?;
        let mut migrations: Vec<MigrationStatus> = set
            .migrations
            .iter()
            .map(|migration| {
                let past = history.migrations.get(&migration.id);
                let changed = past
                    .and_then(|p| p.applied.as_ref())
                    .is_some_and(|applied| has_changed(migration, &applied.fingerprints));
                status_of(&migration.id, past, if changed { State::FileChanged } else { State::Applied })
            })
            .collect();
        let missing = history.migrations.iter().filter(|(id, _)| set.find(id).is_none());
        migrations.extend(missing.map(|(id, past)| status_of(id, Some(past), State::FileMissing)));
        let sights = self.cluster.everywhere(&Look::default()).await;
        let silent = self.cluster.hosts.iter().zip(sights);
        let silent = silent.filter_map(|(host, sight)| Some(Unchecked { subject: label(host), reason: sight.err()? }));
        // A host that was left behind says so once, whether it answers now or not.
        let silent = silent.filter(|host| !history.outstanding.iter().any(|o| o.host == host.subject));
        let missed = history.outstanding.iter().map(|o| Unchecked { subject: o.host.clone(), reason: missed(o) });
        let unchecked = silent.chain(missed).collect();
        Ok(Status {
            format: FORMAT,
            cluster: self.cluster.name.clone(),
            database: self.cluster.database.clone(),
            migrations,
            holder: history.holder.map(|h| Holder {
                place: h.place,
                direction: h.direction,
                is_alive: history.silent < h.ttl,
            }),
            unchecked,
        })
    }

    /// Compare the servers with what the applied migrations gave them, and with each other.
    ///
    /// With a connection to every host this has the findings of [`CatchUp::compare`] too, which knows why a host is
    /// different and whether `kh migrate repair` can help.
    ///
    /// # Errors
    /// When no server answers. A host that does not is in [`CheckReport::unchecked`].
    pub async fn check(&self, set: &Set) -> Result<CheckReport> {
        let status = self.status(set).await?;
        let mut findings: Vec<Finding> = status.migrations.iter().filter_map(about).collect();
        let history = Ledger::new(self.cluster.clone()).read().await?;
        let mut unchecked = status.unchecked;
        let objects = expected(set, &history, &self.cluster.database);
        let mut on_hosts = Vec::new();
        if !objects.is_empty() {
            on_hosts = self.compare(&objects, &mut unchecked).await;
        }
        findings.extend(rebuild::held_back(&self.cluster, set, &history).await);
        let applied = set.migrations.iter().filter(|m| history.is_applied(&m.id));
        if applied.flat_map(|m| &m.up).any(|step| is_access(&step.sql)) {
            let subject = "roles, policies, quotas, profiles and grants".into();
            let reason = "the migrations make some, and a check does not compare them between the hosts".into();
            unchecked.push(Unchecked { subject, reason });
        }
        if self.cluster.is_direct() {
            match self.compare_hosts(set).await {
                Ok(comparison) => {
                    on_hosts.retain(|found| !found.is_explained(&comparison));
                    findings.extend(comparison.findings());
                    // One that did not answer or that nobody asked has said so. Any other can have several reasons, one
                    // for each table, and that something is outstanding from before is only one of them.
                    let hosts = &self.cluster.hosts;
                    let unasked = |name: &str| hosts.iter().any(|h| h.left_behind && label(h) == name);
                    let is_old = |name: &str| history.outstanding.iter().any(|o| o.host == name) && !unasked(name);
                    let silent = unchecked.iter().map(|u| u.subject.clone()).filter(|host| !is_old(host));
                    let silent: BTreeSet<String> = silent.collect();
                    for host in comparison.unchecked() {
                        if !silent.contains(&host.subject) && !unchecked.contains(&host) {
                            unchecked.push(host);
                        }
                    }
                }
                Err(why) => {
                    let subject = match self.cluster.hosts.len() {
                        1 => "what somebody changed by hand",
                        _ => "differences between the hosts",
                    };
                    unchecked.push(Unchecked { subject: subject.into(), reason: why });
                }
            }
        } else {
            let message = "there is not an address for every host, so this does not look for changes by hand and for \
                           steps that a host has missed";
            (self.listener)(&Event::Warning { message: message.into() });
        }
        findings.extend(on_hosts.into_iter().map(|found| found.finding));
        findings.sort_by_key(|f| std::cmp::Reverse(f.severity));
        Ok(CheckReport { format: FORMAT, findings, unchecked })
    }

    async fn compare_hosts(&self, set: &Set) -> Result<Comparison, String> {
        let compared = async {
            CatchUp::connect(self.cluster.target(), self.options.clone(), self.listener.clone())
                .await?
                .compare(set)
                .await
        };
        compared.await.map_err(|error| match error {
            Error::Refused(why) => why.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "),
            error => brief(error),
        })
    }

    async fn compare(&self, objects: &BTreeSet<Object>, unchecked: &mut Vec<Unchecked>) -> Vec<OnHosts> {
        let array =
            |names: BTreeSet<String>| format!("[{}]", names.iter().map(|n| literal(n)).collect::<Vec<_>>().join(", "));
        let names = |thing: Thing| objects.iter().filter(move |o| o.thing == thing).map(|o| &o.name);
        let texts = |thing: Thing| array(names(thing).map(ToString::to_string).collect());
        let of = "has({databases:Array(String)}, database) AND has({names:Array(String)}, concat(database, '.',";
        let look = Look::default()
            .param("databases", array(names(Thing::Table).filter_map(|n| n.database.clone()).collect()))
            .param("names", texts(Thing::Table))
            .param("own_databases", texts(Thing::Database))
            .param("functions", texts(Thing::Function))
            .select(format!(
                "SELECT 'table', concat(database, '.', name), \
                 if(create_table_query = '', '', lower(hex(sipHash128(create_table_query)))) \
                 FROM system.tables WHERE {of} name))"
            ))
            .select(
                "SELECT 'database', name, lower(hex(sipHash128(engine_full))) FROM system.databases \
                 WHERE has({own_databases:Array(String)}, name)",
            )
            .select(
                "SELECT 'function', name, lower(hex(sipHash128(create_query))) FROM system.functions \
                 WHERE origin = 'SQLUserDefined' AND has({functions:Array(String)}, name)",
            )
            .select(format!(
                "SELECT 'path', concat(database, '.', table), zookeeper_path FROM system.replicas WHERE {of} table))"
            ))
            .select(format!(
                "SELECT 'failing', concat(database, '.', table), toJSONString((mutation_id, latest_fail_reason)) \
                 FROM system.mutations WHERE NOT is_done AND latest_fail_reason != '' AND {of} table))"
            ));
        let sights = self.cluster.everywhere(&look).await;
        let mut hosts = Vec::new();
        for (host, sight) in self.cluster.hosts.iter().zip(&sights) {
            match sight {
                Ok(sight) => hosts.push((host, sight)),
                Err(_) if unchecked.iter().any(|known| known.subject == label(host)) => {}
                Err(reason) => unchecked.push(Unchecked { subject: label(host), reason: reason.clone() }),
            }
        }
        let mut findings = Vec::new();
        for object in objects {
            let name = object.name.to_string();
            let kind = object.thing.as_str();
            let shown = if object.thing == Thing::Table { name.clone() } else { format!("the {kind} {name}") };
            let value = |sight: &crate::cluster::Sight, kind: &str| {
                sight.of(kind).find(|(n, _)| *n == name).map(|(_, value)| value.to_owned())
            };
            let mut find = |check: &str, hosts: Vec<String>, message: String, evidence: Vec<String>, fix: &str| {
                let finding = Finding {
                    check: format!("migrations/{check}"),
                    severity: Severity::Critical,
                    subject: name.clone(),
                    message,
                    evidence,
                    fix: Some(fix.to_owned()),
                };
                findings.push(OnHosts { finding, hosts });
            };
            let without: Vec<String> =
                hosts.iter().filter(|(_, s)| value(s, kind).is_none()).map(|(h, _)| label(h)).collect();
            if !without.is_empty() {
                let message = format!("{shown} is missing on {}", without.join(", "));
                let fix = "Bring the hosts up to date: `kh migrate repair`";
                find("object-missing", without, message, vec![], fix);
            }
            let mut definitions: BTreeMap<String, Vec<String>> = BTreeMap::new();
            let mut paths: BTreeMap<u32, BTreeMap<String, Vec<String>>> = BTreeMap::new();
            for (host, sight) in &hosts {
                let definition = value(sight, kind);
                if definition.as_deref() == Some("") {
                    let reason = "the user may not see how it is defined. GRANT SHOW COLUMNS ON *.* to it".into();
                    unchecked.push(Unchecked { subject: format!("{name} on {}", label(host)), reason });
                } else if let Some(definition) = definition {
                    definitions.entry(definition).or_default().push(label(host));
                }
                if object.thing != Thing::Table {
                    continue;
                }
                if let Some(path) = value(sight, "path") {
                    paths.entry(host.shard).or_default().entry(path).or_default().push(label(host));
                }
                if let Some(failing) = value(sight, "failing") {
                    // The server quotes the value that it fails on, which is nobody's business.
                    let (id, reason): (String, String) = serde_json::from_str(&failing).unwrap_or_default();
                    let evidence = format!("mutation {id}: {}", rows_problem(None, &reason).message);
                    let message = format!("a mutation of {name} fails on {}, and later ones wait for it", label(host));
                    let fix = "Repair the rows it fails on, or stop it with KILL MUTATION";
                    find("mutation-failing", vec![label(host)], message, vec![evidence], fix);
                }
            }
            if definitions.len() > 1 {
                let on = definitions.values().flatten().cloned().collect();
                let groups: Vec<String> = definitions.into_values().map(|h| h.join(", ")).collect();
                let message = format!("{shown} is not defined the same on every host");
                let fix = "Compare what SHOW CREATE says on these hosts";
                find("definition-differs", on, message, groups, fix);
            }
            for (shard, paths) in paths.into_iter().filter(|(_, paths)| paths.len() > 1) {
                let on = paths.values().flatten().cloned().collect();
                let evidence = paths.into_iter().map(|(path, h)| format!("{}: {path}", h.join(", "))).collect();
                let message = format!("the hosts of shard {shard} do not replicate {name} to each other");
                let fix = "Make the table again on the host whose path is wrong";
                find("split-replica", on, message, evidence, fix);
            }
        }
        findings
    }
}

/// A finding of the first look, and the hosts that it is about.
struct OnHosts {
    finding: Finding,
    hosts: Vec<String>,
}

impl OnHosts {
    /// Whether the comparison of the hosts says the same. It knows more about it.
    fn is_explained(&self, comparison: &Comparison) -> bool {
        let explains = |gap: &&Gap| {
            let is_this = !matches!(gap.what, What::Rows | What::Unseen);
            is_this && gap.object == self.finding.subject && self.hosts.contains(&gap.host)
        };
        let explained: BTreeSet<&str> = comparison.gaps.iter().filter(explains).map(|gap| gap.host.as_str()).collect();
        match self.finding.check.as_str() {
            "migrations/object-missing" => explained.len() == self.hosts.len(),
            "migrations/definition-differs" | "migrations/split-replica" => !explained.is_empty(),
            _ => false,
        }
    }
}

/// `applied` is the state to report when the ledger has it as applied.
fn status_of(id: &str, past: Option<&Past>, applied: State) -> MigrationStatus {
    let nothing = Past::default();
    let past = past.unwrap_or(&nothing);
    let last =
        past.open.iter().rev().find(|(_, a)| !matches!(a, Attempt::Done { .. })).or(past.open.iter().next_back());
    let stopped = last.map(|(id, attempt)| Stopped {
        id: id.clone(),
        unsettled: matches!(attempt, Attempt::Open { .. }),
        problem: match attempt {
            Attempt::Open { problem, .. } => problem.clone(),
            Attempt::Failed { problem } => Some(problem.clone()),
            Attempt::Done { .. } => None,
        },
    });
    let state = match (&past.applied, &stopped) {
        // Also when its file is gone, because that hides nothing worse.
        (_, Some(_)) => State::Partly,
        _ if applied == State::FileMissing => State::FileMissing,
        (Some(_), None) => applied,
        (None, None) => State::Pending,
    };
    MigrationStatus {
        id: id.to_owned(),
        state,
        applied_at: past.applied.as_ref().and_then(|a| Timestamp::from_millisecond(a.at).ok()),
        by_word: past.applied.as_ref().is_some_and(|a| a.by_word),
        stopped,
    }
}

fn about(status: &MigrationStatus) -> Option<Finding> {
    let id = &status.id;
    let (check, severity, message, fix) = match status.state {
        State::Applied => return None,
        State::Pending => ("pending", Severity::Info, format!("{id} is not applied"), "kh migrate apply"),
        State::Partly => {
            let down = status.stopped.as_ref().is_some_and(|s| s.id.direction == Direction::Down);
            let doing = if down { "reverted" } else { "applied" };
            ("half-way", Severity::Critical, format!("{id} is only partly {doing}"), "Run the same command again")
        }
        State::FileMissing => (
            "file-missing",
            Severity::Warning,
            format!("{id} is applied, but there is no such file"),
            "Restore the file",
        ),
        State::FileChanged => (
            "file-changed",
            Severity::Warning,
            format!("{id} was changed after it was applied"),
            "Restore the file, and put the change into a new one",
        ),
    };
    let problem = status.stopped.as_ref().and_then(|s| Some(format!("{}: {}", s.id, s.problem.as_ref()?.message)));
    Some(Finding {
        check: format!("migrations/{check}"),
        severity,
        subject: id.clone(),
        message,
        evidence: problem.into_iter().collect(),
        fix: Some(fix.into()),
    })
}

/// Something that the applied migrations left behind.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Object {
    thing: Thing,
    name: Name,
}

fn expected(set: &Set, history: &History, database: &str) -> BTreeSet<Object> {
    let mut objects = BTreeSet::new();
    let applied = set.migrations.iter().filter(|m| history.is_applied(&m.id));
    for step in applied.flat_map(|m| &m.up) {
        match step.action.clone().within(database) {
            Action::Create { thing, name, .. } | Action::Replace { thing, name, .. } => {
                objects.insert(Object { thing, name });
            }
            Action::Drop { thing, name, .. } => {
                if thing == Thing::Database {
                    objects.retain(|o| o.name.database.as_ref() != Some(&name.name));
                }
                objects.remove(&Object { thing, name });
            }
            Action::Rename { thing, from, to } => {
                if thing == Thing::Database {
                    objects = objects.into_iter().map(|o| o.moved(&from.name, &to.name)).collect();
                }
                if objects.remove(&Object { thing, name: from }) {
                    objects.insert(Object { thing, name: to });
                }
            }
            _ => {}
        }
    }
    objects
}

impl Object {
    /// Where a table is after its database has another name.
    fn moved(mut self, from: &str, to: &str) -> Self {
        if self.name.database.as_deref() == Some(from) {
            self.name.database = Some(to.to_owned());
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catchup::report::{Cause, Remedy};

    #[test]
    fn a_comparison_of_the_hosts_knows_more() {
        let found = |check: &str, subject: &str, hosts: &[&str]| OnHosts {
            finding: Finding {
                check: format!("migrations/{check}"),
                severity: Severity::Critical,
                subject: subject.into(),
                message: "m".into(),
                evidence: vec![],
                fix: None,
            },
            hosts: hosts.iter().map(ToString::to_string).collect(),
        };
        let gap = |host: &str, what| Gap {
            host: host.into(),
            object: "d.t".into(),
            what,
            cause: Cause::Joined,
            message: "m".into(),
            remedy: Remedy::Person { advice: "a".into() },
        };
        let says = |gaps: Vec<Gap>, found: OnHosts| {
            let (cluster, database) = (None, "d".into());
            let comparison =
                Comparison { format: FORMAT, cluster, database, compared: vec![], gaps, outstanding: vec![] };
            found.is_explained(&comparison)
        };
        let missing = || vec![gap("ch1", What::Missing)];
        assert!(says(missing(), found("object-missing", "d.t", &["ch1"])));
        assert!(!says(missing(), found("object-missing", "d.u", &["ch1"])));
        assert!(!says(missing(), found("object-missing", "d.t", &["ch1", "ch2"])), "ch2 lacks it too");
        assert!(!says(missing(), found("mutation-failing", "d.t", &["ch1"])));
        assert!(says(vec![gap("ch2", What::Differs)], found("definition-differs", "d.t", &["ch1", "ch2"])));
        assert!(!says(vec![gap("ch2", What::Rows)], found("definition-differs", "d.t", &["ch1", "ch2"])));
    }
}
