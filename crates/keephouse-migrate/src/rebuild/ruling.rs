//! What a person's word means for a rebuild that did not come to its end, and which tables were left held back.
//!
//! Until its end a rebuild keeps merges from the table, and for a moment inserts too. Whoever gives it up with
//! `kh migrate settle` ends that as well, because no run comes back to do it.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::literal;
use keephouse_core::{Error, Refusal, Result};

use super::notes::{Note, State};
use super::places::{self, Found, Stand, Which};
use super::shape::{self, Holds};
use super::{End, Work};
use crate::action::{Action, Name};
use crate::cluster::{Cluster, Look};
use crate::cost::ident_of;
use crate::engine::Ruling;
use crate::files::{Direction, Migration, Set, Step};
use crate::history::{Attempt, History, Past};
use crate::ledger::StepId;
use crate::report::Problem;
use crate::route::label;
use crate::run::{Run, StepCx};

/// Make the tables fit what a person says about a migration or a step of it, before that is recorded. Refuses what the
/// tables contradict.
///
/// # Errors
/// [`Error::Refused`] when nothing was changed. After [`Error::Halted`], saying it again goes on.
pub(crate) async fn rule(
    run: &Run<'_>,
    migration: &Migration,
    past: &Past,
    step: Option<usize>,
    ruling: Ruling,
) -> Result<()> {
    let direction = past.half_way().unwrap_or(Direction::Up);
    // About a whole migration the word says whether it is there now, and for that its way back must not have run.
    let is_opposite = step.is_none() && direction == Direction::Down;
    let ruling = match ruling {
        Ruling::Done if is_opposite => Ruling::NotRun,
        Ruling::NotRun if is_opposite => Ruling::Done,
        same => same,
    };
    for (number, notes) in past.notes.iter().filter(|(number, _)| step.is_none_or(|step| step == **number)) {
        let id = StepId { migration: migration.id.clone(), direction, step: *number, part: None };
        let Some(begun) = super::read(notes)?.begun else { continue };
        if matches!(past.open.get(&id), Some(Attempt::Done { .. })) {
            continue;
        }
        let table = begun.table.ok_or_else(|| Error::Other("the ledger does not say which table it was".into()))?;
        // The file may say something else by now, and nothing here depends on it.
        let step =
            Step::read(&format!("DROP TABLE {}", ident_of(&table)), 0).map_err(|why| Error::Other(why.into()))?;
        let cx = StepCx { run, id: &id, step: &step, table, past };
        let mut work = Work::new(&cx)?;
        let agreed = match ruling {
            Ruling::NotRun => work.may_be_given_up(is_opposite).await,
            Ruling::Done => work.may_be_done(is_opposite).await,
        };
        agreed.map_err(|end| error(end, Error::Refused))?;
        let next = id.to_string();
        work.put_away(ruling).await.map_err(|end| error(end, |refusals| Error::Halted { next, refusals }))?;
    }
    Ok(())
}

fn error(end: End, refused: impl FnOnce(Vec<Refusal>) -> Error) -> Error {
    match end {
        End::Problem(problem) | End::Person(problem) => refused(vec![problem.into()]),
        End::Halt(halt) => halt.into_error(),
    }
}

impl Work<'_, '_> {
    /// Whether nothing speaks against `--not-run`, or against `--done` about a migration that was `going_back`. Once the new table has the name, a run that began anew would take it for
    /// the old one, and nobody would copy what only the old one has.
    async fn may_be_given_up(&self, going_back: bool) -> Result<(), End> {
        self.quiet(true).await?;
        if self.stand().await? == Stand::Changed {
            let table = &self.names.table;
            let reason =
                format!("{table} is the new table already, so the rebuild did run, and rows may still be missing");
            let fix = if going_back {
                "Revert the migration again. It copies what is missing and comes to its end. To have the migration after all, \
                 apply it after that"
            } else {
                "Run the migration again. It copies what is missing and comes to its end. To have the old shape back, \
                 revert it after that"
            };
            return Err(Problem::new("changed-places", reason).with_fix(fix).into());
        }
        self.may_drop(&self.names.shadow).await?;
        Ok(())
    }

    /// Whether nothing speaks against `--done`, or against `--not-run` about a migration that was `going_back`.
    async fn may_be_done(&self, going_back: bool) -> Result<(), End> {
        self.quiet(true).await?;
        let table = &self.names.table;
        let not_finished = |why: String| {
            let fix = if going_back {
                let id = &self.cx.id.migration;
                format!(
                    "Revert the migration again. It goes on where it was. If the migration is to stay, say `kh migrate \
                     settle {id} --done`"
                )
            } else {
                "Run the migration again. It goes on where it was. If you do not want the rebuild any more, settle it as \
                 not run"
                    .into()
            };
            Err(End::from(Problem::new("not-finished", why).with_fix(fix)))
        };
        let mut old = BTreeSet::new();
        for (host, place) in self.hosts().iter().zip(self.places().await?) {
            if place.table == Which::Old {
                return not_finished(format!("{table} on {} is still the old table", label(host)));
            }
            if place.old.as_ref() == Some(&self.names.shadow) {
                return not_finished(format!("the rebuild of {table} is not at its end on {}", label(host)));
            }
            old.extend(place.old.filter(|_| place.table == Which::New));
        }
        if self.state.handed_over {
            return Ok(());
        }
        for name in old {
            for (host, seen) in self.hosts().iter().zip(self.raw(&name).await?) {
                let left = seen.filter(|seen| self.state.is_old(&seen.uuid) && !self.is_copied(host.shard, seen));
                if left.is_some() || self.state.open.is_some() {
                    return not_finished(format!(
                        "{name} on {} has rows that were not copied to {table} yet",
                        label(host)
                    ));
                }
            }
        }
        Ok(())
    }

    /// Leave nothing of the rebuild that anybody would stumble over.
    async fn put_away(&mut self, ruling: Ruling) -> Result<(), End> {
        self.set_free().await?;
        self.drop_stagings().await?;
        let (table, shadow) = (self.names.table.clone(), self.names.shadow.clone());
        if ruling == Ruling::NotRun {
            self.drop_new(&shadow).await?;
            self.note(Note::GivenUp).await?;
        }
        let away: Vec<String> = self.hosts().iter().filter(|host| host.left_behind).map(label).collect();
        if !away.is_empty() {
            self.cx.warn(format!(
                "nobody could look at {}. There {table} may still hold back merges or inserts, and {shadow} may be left. Once \
                 the host is back, `kh migrate check` says so",
                away.join(", ")
            ));
        }
        Ok(())
    }
}

/// Tables that a rebuild left without merges, or closed to inserts, while none is open that would let them go again.
/// SYSTEM STOP MERGES shows nowhere, and ends when the server restarts.
pub(crate) async fn held_back(cluster: &Cluster, set: &Set, history: &History) -> Vec<Finding> {
    let mut open = BTreeSet::new();
    for past in history.migrations.values() {
        for (number, notes) in &past.notes {
            let is_done = |(id, attempt): (&StepId, &Attempt)| {
                id.step == *number && id.part.is_none() && matches!(attempt, Attempt::Done { .. })
            };
            if !past.open.iter().any(is_done) {
                // Nobody can tell which tables a newer keephouse is working on. The status says that it is not at its end.
                let Ok(state) = State::of(notes) else { return Vec::new() };
                open.extend(state.begun.into_iter().flat_map(|begun| begun.uuids.into_values()));
                open.extend(state.created.into_iter().flat_map(|created| created.uuids.into_values()));
            }
        }
    }
    let steps = set.migrations.iter().flat_map(|migration| migration.up.iter().chain(&migration.down));
    let mut databases = BTreeSet::from([cluster.database.clone()]);
    databases.extend(steps.filter_map(|step| match &step.action {
        Action::Rebuild { table } => table.database.clone(),
        _ => None,
    }));
    let databases = databases.iter().map(|name| literal(name)).collect::<Vec<_>>().join(", ");
    let look = Look::default().param("databases", format!("[{databases}]")).select(
        "SELECT 'found', toString(uuid), toJSONString((database, name, engine_full)) FROM system.tables \
         WHERE has({databases:Array(String)}, database) \
         AND match(engine_full, 'max_parts_in_total = 0|max_number_of_merges_with_ttl_in_pool = 0')",
    );
    let mut held: BTreeMap<(Name, Holds, String), Vec<String>> = BTreeMap::new();
    for (host, sight) in cluster.hosts().iter().zip(cluster.everywhere(&look).await) {
        // The status names a host that does not answer.
        let found = sight.ok().and_then(|sight| places::read(&sight).ok()).unwrap_or_default();
        for Found { uuid, name, engine_full } in found {
            let limits = shape::limits(&engine_full);
            if let Some(holds) = shape::holds(&limits).filter(|_| !open.contains(&uuid)) {
                let reset = shape::unlimit(&name, &limits, &shape::Limits::new()).join("; ");
                held.entry((name, holds, reset)).or_default().push(label(host));
            }
        }
    }
    held.into_iter().map(|((name, holds, reset), hosts)| finding(&name, holds, &reset, &hosts)).collect()
}

fn finding(table: &Name, holds: Holds, reset: &str, hosts: &[String]) -> Finding {
    let hosts = hosts.join(", ");
    let (severity, message) = match holds {
        Holds::Inserts => (
            Severity::Critical,
            format!("{table} on {hosts} refuses every insert. A rebuild leaves a table like that when nobody ends it"),
        ),
        Holds::Merges => (
            Severity::Warning,
            format!(
                "{table} on {hosts} does not merge its parts. A rebuild leaves a table like that when nobody ends it, and \
                 with too many parts inserts fail"
            ),
        ),
    };
    let merge = format!("SYSTEM START MERGES {}", ident_of(table));
    Finding {
        check: "migrations/held-back".into(),
        severity,
        subject: table.to_string(),
        message,
        evidence: Vec::new(),
        fix: Some(format!("Unless somebody wants it so, on each of these hosts run: {reset}; {merge}")),
    }
}
