//! What was applied, and whether the servers still have it. Changes nothing.

use std::collections::BTreeSet;

use jiff::Timestamp;
use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::literal;
use keephouse_core::text::brief;
use keephouse_core::{Error, Result};

use crate::action::is_access;
use crate::catchup::CatchUp;
use crate::catchup::report::Comparison;
use crate::cluster::Look;
use crate::cost::rows_problem;
use crate::engine::{Engine, missed};
use crate::files::{Direction, Set, Step};
use crate::history::{Attempt, Past};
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

    /// The state of the migrations, the mutations that fail in their databases, and with a connection to every host the
    /// findings of [`CatchUp::compare`].
    ///
    /// # Errors
    /// When no server answers. A host that does not is in [`CheckReport::unchecked`].
    pub async fn check(&self, set: &Set) -> Result<CheckReport> {
        let status = self.status(set).await?;
        let mut findings: Vec<Finding> = status.migrations.iter().filter_map(about).collect();
        let history = Ledger::new(self.cluster.clone()).read().await?;
        let mut unchecked = status.unchecked;
        findings.extend(rebuild::held_back(&self.cluster, set, &history).await);
        let applied = set.migrations.iter().filter(|m| history.is_applied(&m.id));
        let steps: Vec<&Step> = applied.flat_map(|m| &m.up).collect();
        findings.extend(self.failing_mutations(&steps, &mut unchecked).await);
        if steps.iter().any(|step| is_access(&step.sql)) {
            let subject = "roles, policies, quotas, profiles and grants".into();
            let reason = "the migrations make some, and a check does not compare them between the hosts".into();
            unchecked.push(Unchecked { subject, reason });
        }
        if self.cluster.is_direct() {
            match self.compare_hosts(set).await {
                Ok(comparison) => {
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
            let message = "there is not an address for every host, so this does not compare them";
            (self.listener)(&Event::Warning { message: message.into() });
        }
        match self.emptied(set, |id| id).await {
            Ok(emptied) => findings.extend(emptied.map(|refusal| Finding {
                check: format!("migrations/{}", refusal.rule),
                severity: Severity::Critical,
                subject: self.cluster.database.clone(),
                message: refusal.reason,
                evidence: Vec::new(),
                fix: refusal.fix,
            })),
            Err(error) => unchecked.push(Unchecked {
                subject: format!("whether `{}` was deleted and created again", self.cluster.database),
                reason: brief(error),
            }),
        }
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

    /// Also those that no migration made: whoever runs migrations from an application has no `kh doctor`.
    async fn failing_mutations(&self, steps: &[&Step], unchecked: &mut Vec<Unchecked>) -> Vec<Finding> {
        let database = |step: &&Step| {
            step.action.clone().within(&self.cluster.database).object()?.database.as_deref().map(literal)
        };
        let mut databases = BTreeSet::from([literal(&self.cluster.database)]);
        databases.extend(steps.iter().filter_map(database));
        let look = Look::default()
            .param("databases", format!("[{}]", databases.into_iter().collect::<Vec<_>>().join(", ")))
            .select(
                "SELECT 'failing', concat(database, '.', table), toJSONString((mutation_id, latest_fail_reason)) \
                 FROM system.mutations WHERE NOT is_done AND latest_fail_reason != '' \
                 AND has({databases:Array(String)}, database) ORDER BY mutation_id LIMIT 1 BY database, table",
            );
        let mut findings = Vec::new();
        for (host, sight) in self.cluster.hosts.iter().zip(self.cluster.everywhere(&look).await) {
            let host = label(host);
            match sight.and_then(|sight| sight.json::<(String, String)>("failing").map_err(brief)) {
                Ok(failing) => findings.extend(failing.into_iter().map(|(table, (id, reason))| Finding {
                    check: "migrations/mutation-failing".into(),
                    severity: Severity::Critical,
                    message: format!("a mutation of {table} fails on {host}, and later ones wait for it"),
                    subject: table,
                    // The server quotes the value that it fails on, which is nobody's business.
                    evidence: vec![format!("mutation {id}: {}", rows_problem(None, &reason).message)],
                    fix: Some("Repair the rows it fails on, or stop it with KILL MUTATION".into()),
                })),
                Err(_) if unchecked.iter().any(|known| known.subject == host) => {}
                Err(reason) => unchecked.push(Unchecked { subject: host, reason }),
            }
        }
        findings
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
