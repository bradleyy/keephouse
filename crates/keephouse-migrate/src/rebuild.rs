//! Gives a table another ORDER BY, PARTITION BY, engine or type of a key column, and keeps its rows,
//! while others read and write it.
//!
//! A new table is created next to the old one and filled part by part. The parts of the old table say
//! which rows were copied ([`parts`]), so nothing depends on a time or a column. Then the two tables
//! change places at once, and the parts that were written meanwhile are copied too.
//!
//! Rows go into the new table in two steps, or a crash between them would lose or repeat some. They are
//! written to a staging table first, whose parts have UUIDs. Then the parts themselves are attached to
//! the new table, and their UUIDs show there whether they arrived. What was attempted is in the ledger
//! before it is attempted ([`notes`]).
//!
//! The two tables are told apart by their UUIDs, never by their names alone ([`places`]).
//!
//! Five things need care:
//!
//! * A merge may join copied rows with others. Then the partitions of the new table that have them are
//!   emptied and filled again. To make that rare, a setting of the old table keeps merges from the
//!   parts that are being copied, and at the end from all. Around the exchange SYSTEM STOP MERGES
//!   refuses even an OPTIMIZE.
//! * An insert that began before the exchange still writes to the old table. After the exchange each
//!   host lets go of the old table and opens it again, and that waits for such inserts or fails them,
//!   so their client learns it. Only then the last parts are copied.
//! * While tables change places, ClickHouse takes their materialized views off for a moment. 26.3 and
//!   26.8 store an insert of that moment without showing it to the views, and nobody learns of it. So
//!   for a table with such views, both tables refuse inserts from right before the exchange until right
//!   after it, and the clients get an error.
//! * After the exchange nothing can be emptied any more, because new rows arrive in the same
//!   partitions. So merges of the new table wait until the last parts are in: what was attached can
//!   then always be told from what was not.
//! * A DELETE or an UPDATE right after the exchange does not reach the rows that arrive later. Their block
//!   numbers show it, and then a person has to do it to them too.
//!
//! The old table stays, under another name, until somebody drops it.

mod copy;
mod look;
mod notes;
mod parts;
mod path;
mod places;
mod rights;
mod ruling;
mod shape;
mod swap;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{Error, Moment, Refusal, Result};
use serde_json::Value;
use tokio::time::Instant;

use crate::action::Name;
use crate::cluster::{Cluster, Host, Look, Sight};
use crate::cost;
use crate::facts::server_problem;
use crate::files::Step;
use crate::ledger::Ledger;
use crate::report::Problem;
use crate::route::label;
use crate::run::{Halt, StepCx};
use look::{Seen, Views};
use notes::{Begun, Created, Note, State};
pub(crate) use ruling::{held_back, rule};
use shape::Names;
pub(crate) use shape::engine_refusal;

/// How long a statement may work.
const LONG: Duration = Duration::from_secs(24 * 3600);
/// How long to ask a host that does not answer.
const PATIENCE: Duration = Duration::from_secs(60);

/// What a server does with every statement of a rebuild, whatever the profile of its user says. After a
/// crash its log is asked what became of them.
const LOGGED: [(&str, &str); 4] = [
    ("log_queries", "1"),
    ("log_queries_min_type", "QUERY_START"),
    ("log_queries_min_query_duration_ms", "0"),
    ("log_queries_probability", "1"),
];

/// What stands in the way of a rebuild, as far as earlier steps of the same plan cannot change it. The
/// rest is looked at when its turn comes. Changes nothing.
///
/// `has_begun`: an earlier run did not end it, so the table may be the new one already. `changes`: an earlier step of the
/// plan works on a table.
pub(crate) async fn plan(
    cluster: &Arc<Cluster>,
    step: &Step,
    table: &Name,
    has_begun: bool,
    changes: impl Fn(&Name) -> bool,
) -> Result<Vec<Refusal>> {
    let mut found = of_hosts(cluster.hosts());
    found.extend(shape::engine_refusal(&step.sql));
    if !found.is_empty() || has_begun {
        return Ok(found);
    }
    let names = match free(cluster, step, table, changes).await? {
        Ok((_, names)) => names,
        Err(refusal) => return Ok(vec![refusal]),
    };
    // An earlier step may create it.
    let hosts = now(cluster, table).await?.into_iter().collect::<Option<Vec<_>>>();
    let replicated = hosts.iter().flatten().any(Seen::replicated);
    found.extend(rights::missing(cluster, &names, replicated).await);
    if let Some(hosts) = hosts {
        found.extend(of_table(table, &hosts));
        found.extend(of_room(table, &hosts, 0));
        let sights = look::answers(cluster, &look::merges()).await.map_err(|why| Error::Other(why.into()))?;
        found.extend(shown_twice(cluster, &names, &sights).await?);
    }
    Ok(found)
}

/// Names for the tables of a rebuild that begins now, and their round. `goes`: a table will be gone by then.
///
/// An old table keeps its name, and with some paths in Keeper it stands in the way of a new one. Then the next round has
/// other names. But only an old table of a rebuild that came to its end is known to have nothing that the table lacks.
async fn free(
    cluster: &Arc<Cluster>,
    step: &Step,
    table: &Name,
    goes: impl Fn(&Name) -> bool,
) -> Result<std::result::Result<(u32, Names), Refusal>> {
    let refuse = |name: &Name, what: &str| {
        let reason = format!("there is a table {name} {what}, and it may have rows that {table} lacks");
        Ok(Err(Refusal::new("already-there", reason).with_fix(format!(
            "Compare the two and insert into {table} what it lacks. Then drop {name} or give it another name, on every \
             host, and run this again"
        ))))
    };
    let mut round = 1;
    loop {
        let names = Names::new(&step.fingerprint, round, table);
        if !goes(&names.shadow) && now(cluster, &names.shadow).await?.iter().any(Option::is_some) {
            return refuse(&names.shadow, "from an earlier rebuild");
        }
        let old: Vec<Seen> = now(cluster, &names.old).await?.into_iter().flatten().collect();
        if !old.is_empty() && !goes(&names.old) {
            let finished = Ledger::new(cluster.clone()).read().await?.set_aside;
            if !old.iter().all(|seen| finished.contains(&seen.uuid)) {
                return refuse(&names.old, "from a rebuild whose end is not in the ledger");
            }
        } else if let Some(taken) = path::taken(cluster, &step.sql, &names.shadow, &goes).await? {
            if !taken.by_name {
                return Ok(Err(taken.refusal(table)));
            }
        } else {
            return Ok(Ok((round, names)));
        }
        round += 1;
    }
}

/// The UUIDs of the table that a rebuild set aside, from its notes, once the step is done.
pub(crate) fn set_aside(notes: &[Value]) -> Vec<String> {
    // Notes that cannot be read stop whoever needs them.
    let state = State::of(notes).unwrap_or_default();
    state.begun.filter(|_| state.swapping).map(|begun| begun.uuids.into_values().collect()).unwrap_or_default()
}

/// Whether a table of the engine Merge would show the rows of the new or the old table once more.
async fn shown_twice(cluster: &Cluster, names: &Names, sights: &[Sight]) -> Result<Option<Refusal>> {
    let all: BTreeSet<(&str, &str)> = sights.iter().flat_map(|sight| sight.of("merge")).collect();
    for (merge, engine) in all {
        let reads = match look::reads_too(engine) {
            Some(question) => {
                let query = Query::new(question)
                    .param("d", names.table.database.as_deref().unwrap_or_default())
                    .param("a", &names.shadow.name)
                    .param("b", &names.old.name);
                let answer = cluster.ask(&query).await?;
                answer.rows.first().and_then(|row| row.first()?.as_u64()) != Some(0)
            }
            // Nobody can tell which tables it reads.
            None => true,
        };
        if reads {
            let table = &names.table;
            let reason = format!(
                "the pattern of {merge} may match {} and {} too, and then it shows the rows of {table} twice",
                names.shadow.name, names.old.name
            );
            return Ok(Some(Refusal::new("merge-table", reason).with_fix(format!(
                "Create {merge} again with a pattern for whole names, such as '^{}$'",
                table.name
            ))));
        }
    }
    Ok(None)
}

/// The table on each host.
async fn now(cluster: &Cluster, name: &Name) -> Result<Vec<Option<Seen>>> {
    let sights = look::answers(cluster, &look::table(name)).await;
    sights.and_then(|sights| look::read(cluster, &sights)).map_err(|why| Error::Other(why.into()))
}

/// Do it, or go on with it after a crash. Returns when every host has the new table and all rows.
pub(crate) async fn run(cx: &StepCx<'_>) -> Result<(), Halt> {
    let mut work = Work::new(cx)?;
    let Err(end) = work.all().await else { return Ok(()) };
    let opened = match work.opened {
        None if work.state.swapping => work.open().await.is_ok(),
        opened => opened.unwrap_or(true),
    };
    if !opened {
        cx.warn(format!(
            "inserts into {} may fail with TOO_MANY_PARTS until this has run again, because not every host could be \
             told to take them",
            work.names.table
        ));
    }
    let freed = match end {
        End::Person(_) => work.hand_over().await,
        // Nobody reads or writes the new table yet, so the old one need not wait for the next run.
        _ if !work.state.swapping && work.state.begun.is_some() => work.set_free().await,
        _ => Ok(()),
    };
    if freed.is_err() {
        let limited = &work.names.table;
        cx.warn(format!(
            "merges of {limited} are still held back, because a host does not answer. Run this again soon"
        ));
    }
    Err(match end {
        End::Problem(problem) | End::Person(problem) => cx.stop(problem).await,
        End::Halt(halt) => halt,
    })
}

/// Free space that a rebuild needs on each host: a second copy, and room for the parts on their way.
pub(crate) fn needs(bytes: u64) -> u64 {
    bytes + bytes / 5
}

fn of_hosts(hosts: &[Host]) -> Vec<Refusal> {
    let mut found = Vec::new();
    if hosts.iter().any(|host| host.left_behind) {
        found.push(
            Refusal::new("host-down", "a host that is away would keep the old table and its rows")
                .with_fix("Bring the host back first"),
        );
    } else if !hosts.iter().all(|host| host.direct) {
        found.push(
            Refusal::new("needs-every-host", "a rebuild talks to every host, and the connection leads to any")
                .with_fix("Give the address of every host"),
        );
    }
    found
}

/// Why this table cannot have a rebuild. `hosts` has it as each host sees it.
fn of_table(table: &Name, hosts: &[Seen]) -> Vec<Refusal> {
    let mut found = Vec::new();
    let mut refuse = |rule: &str, reason: String, fix: &str| found.push(Refusal::new(rule, reason).with_fix(fix));
    let Some(first) = hosts.first() else { return found };
    if !first.engine.ends_with("MergeTree") {
        refuse(
            "not-a-mergetree",
            format!("{table} is a {}, which has no parts to copy", first.engine),
            "Create the new table under another name",
        );
        return found;
    }
    if table.name.starts_with(".inner") {
        refuse(
            "table-of-a-view",
            format!("{table} belongs to a materialized view, which would lose it"),
            "Create the view again with `TO` and a table of its own",
        );
    }
    if hosts.len() > 1 && !hosts.iter().all(Seen::replicated) {
        refuse(
            "not-replicated",
            format!("{table} does not replicate, so each host has rows of its own"),
            "Rebuild it on each host by itself",
        );
    }
    if first.database_engine != "Atomic" && (first.database_engine != "Replicated" || !first.replicated()) {
        refuse(
            "needs-atomic",
            format!(
                "a table of the engine {} cannot change places in a database of the engine {}",
                first.engine, first.database_engine
            ),
            "Move it to a database of the engine Atomic",
        );
    }
    if first.engine_full.contains("allow_remote_fs_zero_copy_replication") {
        refuse(
            "zero-copy",
            format!("the replicas of {table} share their files, and nobody has tested a rebuild with that"),
            "Create the new table under another name",
        );
    }
    if hosts.iter().any(|host| host.policies) {
        found.push(hidden_rows(table));
    }
    found
}

/// A change of rows that fails is tried for ever, and holds up every other change.
fn of_changes(table: &Name, hosts: &[Seen]) -> Option<Refusal> {
    let why = hosts.iter().find_map(|seen| seen.failing.as_ref())?;
    let why = cost::rows_problem(None, why).message;
    Some(
        Refusal::new("mutation-failing", format!("a change of rows in {table} fails: {why}"))
            .with_fix("Correct the rows or stop it with KILL MUTATION, then run this again"),
    )
}

/// A row policy belongs to a name, so the other tables of a rebuild have none.
fn hidden_rows(table: &Name) -> Refusal {
    let reason = format!("{table} has a row policy, and the tables that a rebuild makes would show what it hides");
    Refusal::new("row-policy", reason).with_fix(
        "Take SELECT from the users that it is for and drop the policy, in a run before this. Afterwards create the \
         policy again and drop the old table, before these users may read again",
    )
}

/// Whether every host has room for a second copy.
fn of_room(table: &Name, hosts: &[Seen], spare: u64) -> Option<Refusal> {
    let largest = hosts.iter().map(Seen::bytes).max()?;
    let free = hosts.iter().filter_map(|host| host.free).min()? + spare;
    let needs = needs(largest);
    let (needed, there) = (cost::size(needs), cost::size(free));
    (free < needs).then(|| {
        Refusal::new("disk-space", format!("a second copy of {table} needs {needed}, and a host has {there} free"))
            .with_fix("Make room first, or add a disk")
    })
}

/// Whether the rows of the old table can be rows of the new one.
fn compare(names: &Names, old: &Seen, new: &[Seen]) -> Result<(), Problem> {
    let (table, shadow) = (&names.table, &names.shadow);
    let first = &new[0];
    if let Some(refusal) = shape::engine_refusal(&first.engine_full) {
        return Err(refusal.into());
    }
    if new.len() > 1 && !first.replicated() {
        return Err(Problem::new(
            "not-replicated",
            "the new table does not replicate, so each host would have other rows",
        )
        .with_fix("Name an engine that begins with Replicated"));
    }
    let stored = |seen: &Seen| -> BTreeSet<String> {
        seen.columns.iter().filter(|c| c.is_stored()).map(|c| c.name.clone()).collect()
    };
    let (before, after) = (stored(old), stored(first));
    let lacks: Vec<&str> = before.symmetric_difference(&after).map(String::as_str).collect();
    if !lacks.is_empty() {
        let reason =
            format!("{table} and the CREATE TABLE do not have the same columns. The difference: {}", lacks.join(", "));
        return Err(Problem::new("columns-differ", reason)
            .with_fix(format!("Add or drop columns with an ALTER before the rebuild. The next run drops {shadow}")));
    }
    let as_before = |column: &look::Column| {
        old.columns
            .iter()
            .any(|c| (&c.name, &c.kind, &c.expression) == (&column.name, &column.kind, &column.expression))
    };
    let other = first.columns.iter().filter(|column| column.kind == "MATERIALIZED" && !as_before(column));
    let other: Vec<String> = other.map(|column| column.name.clone()).collect();
    if !other.is_empty() {
        return Err(cost::keeps_computed(table, &other).into());
    }
    let last =
        |type_name: &str| ["anyLast", "last_value", "first_value"].iter().any(|function| type_name.contains(function));
    if let Some(column) = first.columns.iter().find(|c| !first.keeps_rows() && last(&c.type_name)) {
        let reason =
            format!("what {} keeps depends on the order of the rows, and a rebuild does not keep that", column.name);
        return Err(Problem::new("order-matters", reason)
            .with_fix("Create the table under another name and fill it with an INSERT while nobody writes"));
    }
    Ok(())
}

/// Why the work ended. A problem is recorded only after merges go on again.
enum End {
    Problem(Problem),
    /// Running this again does not help, so the tables must be left as they should be.
    Person(Problem),
    Halt(Halt),
}

impl From<Problem> for End {
    fn from(problem: Problem) -> Self {
        Self::Problem(problem)
    }
}

impl From<Refusal> for End {
    fn from(refusal: Refusal) -> Self {
        Self::Problem(refusal.into())
    }
}

impl From<Halt> for End {
    fn from(halt: Halt) -> Self {
        Self::Halt(halt)
    }
}

impl From<Error> for End {
    fn from(error: Error) -> Self {
        Self::Halt(error.into())
    }
}

/// What a host says to a statement. The live state decides what became of it.
enum Reply {
    Yes,
    No(Problem),
    /// It may still be at work, or arrive later.
    Lost(String),
}

struct Work<'a, 'b> {
    cx: &'a StepCx<'b>,
    names: Names,
    state: State,
    /// Numbers the tables and statements of this run.
    count: u32,
    /// Copies in a row that failed for a reason that may pass.
    misses: u32,
    /// The old table does not merge at all.
    held: bool,
    /// Whether every host let the table take inserts again, if this run tried that.
    opened: Option<bool>,
    /// The lock of this run lasts for so long, even if the ledger cannot be written.
    lock: Option<Lock>,
    /// The old table has its last name.
    aside: bool,
    /// By shard, parts of the old table that changed when it was too late to copy them again.
    late: BTreeMap<u32, BTreeSet<String>>,
}

/// How long the lock was good for when somebody last looked.
#[derive(Debug, Clone, Copy)]
struct Lock {
    /// Also counts the time for which the computer sleeps, when another run may take the lock.
    since: Moment,
    lasts: Duration,
}

impl Lock {
    fn is_held(&self) -> bool {
        self.since.elapsed() < self.lasts
    }
}

/// What earlier runs say about a rebuild.
/// Whether this note says that a person gave the rebuild up. Then nothing is left of what it had made.
pub(crate) fn is_given_up(note: &Value) -> bool {
    matches!(serde_json::from_value(note.clone()), Ok(notes::Note::GivenUp))
}

fn read(notes: &[Value]) -> Result<State> {
    State::of(notes).map_err(|e| {
        let reason = format!("a newer keephouse worked on this rebuild, and its notes cannot be read: {}", brief(e));
        Refusal::new("newer-ledger", reason).with_fix("Use that version or a later one").into()
    })
}

impl<'a, 'b> Work<'a, 'b> {
    fn new(cx: &'a StepCx<'b>) -> Result<Self> {
        let state = read(cx.notes())?;
        let first = || Names::new(&cx.step.fingerprint, 1, &cx.table);
        let began = |begun: &Begun| begun.names(begun.table.as_ref().unwrap_or(&cx.table));
        let names = state.begun.as_ref().map_or_else(first, began);
        let late = BTreeMap::new();
        Ok(Self { cx, names, state, count: 0, misses: 0, held: false, opened: None, lock: None, aside: false, late })
    }

    async fn all(&mut self) -> Result<(), End> {
        if let Some(refusal) = of_hosts(self.hosts()).into_iter().next() {
            return Err(refusal.into());
        }
        if self.names.table != self.cx.table {
            let reason =
                format!("this step began to rebuild {}, and the file says something else now", self.names.table);
            return Err(Problem::new("changed-step", reason)
                .with_fix("Restore the step as it was, or give that rebuild up: settle it with `kh migrate settle` as not run")
                .into());
        }
        if self.state.begun.is_some() && !self.state.swapping {
            self.notice().await?;
        }
        if self.state.swapping {
            // The names belong to the file as it was then.
            if self.begun()?.fingerprint != self.cx.step.fingerprint {
                return Err(Problem::new(
                    "changed-step",
                    "the tables may have changed places already, and the file says something else now",
                )
                .with_fix("Restore the step as it was, and run this again")
                .into());
            }
            self.quiet(true).await?;
        } else {
            self.begin().await?;
            self.settle().await?;
            self.fill().await?;
        }
        self.swap().await?;
        self.finish().await
    }

    /// Create the new table, unless an earlier run has begun and nothing has changed since.
    async fn begin(&mut self) -> Result<(), End> {
        let table = self.names.table.clone();
        let step = self.cx.step;
        let old = self.everywhere(&table).await?;
        let digests: BTreeSet<String> = old.iter().map(shape::digest).collect();
        let Some(digest) = digests.first().filter(|_| digests.len() == 1).cloned() else {
            return Err(Problem::new("hosts-differ", format!("the hosts have different definitions of {table}"))
                .with_fix("Bring them up to date with `kh migrate repair`, then run this again")
                .into());
        };
        if let Some(refusal) = of_changes(&table, &old) {
            return Err(refusal.into());
        }
        let uuids: BTreeMap<String, String> =
            self.hosts().iter().map(label).zip(old.iter().map(|seen| seen.uuid.clone())).collect();
        if self.goes_on(&uuids, &digest).await? {
            self.quiet(true).await?;
        } else {
            let before = self.state.begun.clone().map(|begun| (begun.names(&table).shadow, begun));
            let own = before.as_ref().map(|(shadow, _)| shadow);
            let mut spare = 0;
            if let Some(own) = own {
                let left = self.may_drop(own).await?;
                spare = left.iter().flatten().map(Seen::bytes).min().unwrap_or(0);
            }
            let (round, names) = free(self.cx.session().cluster(), step, &table, |name| own == Some(name)).await??;
            self.may_begin(&names, &old, spare).await?;
            let mut attempt = 1;
            let mut limits = shape::limits(&old[0].engine_full);
            if let Some((own, begun)) = before {
                self.quiet(true).await?;
                self.cx.say("what the last run made does not fit any more, so the copy starts again");
                // The table that it began with may have another name now, and still wait.
                self.set_free().await?;
                self.drop_new(&own).await?;
                self.drop_stagings().await?;
                attempt = begun.attempt + 1;
                if begun.uuids == uuids {
                    limits = begun.limits;
                }
            }
            self.names = names;
            let begun = Begun {
                attempt,
                table: Some(table),
                fingerprint: step.fingerprint.clone(),
                round,
                uuids,
                digest,
                limits,
            };
            self.note(Note::begun(begun)).await?;
        }
        let shadow = self.names.shadow.clone();
        let create = shape::create(step, &shadow)
            .ok_or_else(|| Problem::new("unknown-statement", "the name of the table is not a plain name"))?;
        let attempt = self.begun()?.attempt;
        self.cx.statement(&format!("create-{attempt}"), &create).await?;
        let new = self.everywhere(&shadow).await?;
        if self.state.created.is_none() {
            let uuids = self.hosts().iter().map(label).zip(new.iter().map(|seen| seen.uuid.clone())).collect();
            self.note(Note::Created(Created { uuids, limits: shape::limits(&new[0].engine_full) })).await?;
        }
        compare(&self.names, &old[0], &new)?;
        self.views(Some(&shadow)).await
    }

    /// Whether what an earlier run has begun still fits the table and the step.
    async fn goes_on(&self, uuids: &BTreeMap<String, String>, digest: &str) -> Result<bool, End> {
        let Some(begun) = &self.state.begun else { return Ok(false) };
        if (&begun.fingerprint, &begun.uuids, begun.digest.as_str()) != (&self.cx.step.fingerprint, uuids, digest) {
            return Ok(false);
        }
        let new = self.raw(&self.names.shadow).await?;
        if new.iter().all(Option::is_some) {
            // Rows go into it only after its UUID is noted.
            let known = |seen: &Seen| self.state.is_new(&seen.uuid) || self.state.created.is_none() && seen.rows() == 0;
            return Ok(new.iter().flatten().all(known));
        }
        let create = format!("create-{}", begun.attempt);
        if self.cx.is_done(&create) {
            return Ok(false);
        }
        // Another table may have got its path meanwhile, and then no run could create it.
        Ok(self.cx.is_open(&create)
            || new.iter().any(Option::is_some)
            || path::taken(self.cx.cluster(), &self.cx.step.sql, &self.names.shadow, |_| false).await?.is_none())
    }

    /// What an earlier step of the migration may have changed since the plan. `spare` bytes become free
    /// first.
    async fn may_begin(&self, names: &Names, old: &[Seen], spare: u64) -> Result<(), End> {
        let table = &names.table;
        let cluster = self.cx.cluster();
        let refusal = of_table(table, old).into_iter().next();
        if let Some(refusal) = refusal.or_else(|| of_room(table, old, spare)) {
            return Err(refusal.into());
        }
        let merges = self.answers(&look::merges()).await?;
        if let Some(refusal) = shown_twice(cluster, names, &merges).await? {
            return Err(refusal.into());
        }
        self.views(None).await?;
        self.cx.say("looking for values that do not fit");
        if let Some(estimate) = cost::examine(cluster, self.cx.step, true, |_| false).await {
            if let Some(refusal) = estimate.refusals.into_iter().next() {
                return Err(refusal.into());
            }
            for note in estimate.notes {
                self.cx.say(note);
            }
        }
        Ok(())
    }

    /// Check the views around the table. `new` is the new table, once it is there.
    async fn views(&self, new: Option<&Name>) -> Result<(), End> {
        let table = &self.names.table;
        let cluster = self.cx.cluster();
        let all = self.around().await?;
        if let Some(view) = all.refreshed.first() {
            return Err(Problem::new("refreshed-view", format!("{view} writes to {table} on a schedule"))
                .with_fix("Stop it with SYSTEM STOP VIEW and drop it, or rebuild the table through the view")
                .into());
        }
        if let Some((view, stream)) = all.streams.first_key_value() {
            let reason = format!("{view} brings rows from {stream}, and nobody has tested a rebuild with that");
            return Err(Problem::new("stream", reason)
                .with_fix(format!("DETACH TABLE {view}, run this, and ATTACH it again. The stream waits meanwhile"))
                .into());
        }
        let Some(new) = new else { return Ok(()) };
        for (view, query) in &all.readers {
            let query = cost::Scan::new(query).with_table(
                table.database.as_deref().unwrap_or_default(),
                &table.name,
                &cost::ident_of(new),
            );
            match cluster.ask(&Query::new(format!("SELECT * FROM ({query}) LIMIT 0"))).await {
                Ok(_) => {}
                Err(Error::Sql { code: Some(code), message, .. }) => {
                    let why = server_problem(Some(code), &message).message;
                    let reason = format!("the materialized view {view} cannot read the new table: {why}");
                    return Err(Problem::new("view-breaks", reason)
                        .with_fix("Every insert would fail. Change or drop the view first")
                        .into());
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// The views around the table on any host.
    async fn around(&self) -> Result<Views, End> {
        let mut all = Views::default();
        for sight in self.answers(&look::views_look()).await? {
            let views = look::views(&sight, &self.names.table).map_err(|why| Error::Other(why.into()))?;
            all.readers.extend(views.readers);
            all.refreshed.extend(views.refreshed);
            all.streams.extend(views.streams);
        }
        Ok(all)
    }

    fn hosts(&self) -> &[Host] {
        self.cx.cluster().hosts()
    }

    fn shards(&self) -> BTreeSet<u32> {
        self.hosts().iter().map(|host| host.shard).collect()
    }

    /// The host that copies the rows of a shard.
    fn copier(&self, shard: u32) -> usize {
        self.hosts().iter().position(|host| host.shard == shard).unwrap_or(0)
    }

    fn begun(&self) -> Result<&Begun> {
        let missing = || Error::Other("the ledger does not say how this rebuild began".into());
        self.state.begun.as_ref().ok_or_else(missing)
    }

    fn may_go_on(&self) -> Result<()> {
        if self.cx.is_stopped() {
            return Err(Error::Stopped { next: format!("the rebuild of {}", self.names.table) });
        }
        Ok(())
    }

    /// Marks the statements of all runs of this rebuild.
    fn tag(&self) -> Result<String> {
        Ok(format!("keephouse:rebuild:{}:", self.id()?))
    }

    /// Other databases may have a step with the same text.
    fn id(&self) -> Result<String> {
        let begun = self.begun()?;
        let short = |text: &str| text.chars().take(8).collect::<String>();
        let table = begun.uuids.values().next().map(|uuid| short(uuid)).unwrap_or_default();
        Ok(format!("{}_{table}", short(&begun.fingerprint)))
    }

    async fn note(&mut self, note: Note) -> Result<(), End> {
        for entry in note.entries().map_err(|e| Error::Other(Box::new(e)))? {
            self.cx.note(entry).await?;
        }
        self.state.take(note);
        Ok(())
    }

    /// Ask every host, for a while if one does not answer.
    async fn answers(&self, look: &Look) -> Result<Vec<Sight>, End> {
        let start = Instant::now();
        loop {
            match look::answers(self.cx.cluster(), look).await {
                Ok(answers) => return Ok(answers),
                Err(why) if start.elapsed() > PATIENCE => {
                    return Err(Problem::new("host-down", why)
                        .with_fix("Bring the host back, then run this again")
                        .into());
                }
                Err(why) => self.cx.say(why),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    /// The table on each host. Fails if it is not the one that this rebuild knows by that name.
    async fn look(&self, name: &Name) -> Result<Vec<Option<Seen>>, End> {
        let found = self.raw(name).await?;
        let out_of_place =
            |seen: &Option<Seen>| seen.as_ref().is_some_and(|seen| self.is_out_of_place(name, &seen.uuid));
        if let Some(host) = found.iter().position(out_of_place) {
            let at = label(&self.hosts()[host]);
            let reason = format!("somebody let another table take the name {name} on {at} during the rebuild");
            return Err(Problem::new("changed-places", reason)
                .with_fix("Run this again. It looks which table is which before it does anything")
                .into());
        }
        Ok(found)
    }

    /// Whatever has the name, on each host.
    async fn raw(&self, name: &Name) -> Result<Vec<Option<Seen>>, End> {
        let sights = self.answers(&look::table(name)).await?;
        let read = look::read(self.cx.cluster(), &sights);
        Ok(read.map_err(|why| Error::Other(why.into()))?)
    }

    /// The table on every host.
    async fn everywhere(&self, name: &Name) -> Result<Vec<Seen>, End> {
        let found = self.look(name).await?;
        let lacking = self.hosts().iter().zip(&found).find(|(_, seen)| seen.is_none()).map(|(host, _)| label(host));
        match (found.into_iter().collect::<Option<Vec<_>>>(), lacking) {
            (Some(all), _) => Ok(all),
            (None, host) => {
                let host = host.unwrap_or_default();
                Err(Problem::new("no-table", format!("{host} has no table {name}"))
                    .with_fix("Bring the hosts up to date with `kh migrate repair`, then run this again")
                    .into())
            }
        }
    }

    async fn on(&self, name: &Name, host: usize) -> Result<Seen, End> {
        self.look(name).await?.swap_remove(host).ok_or_else(|| {
            let host = label(&self.hosts()[host]);
            Problem::new("no-table", format!("the table {name} is gone from {host}"))
                .with_fix("Find out who dropped it, then run this again")
                .into()
        })
    }

    /// Send a statement to one host, once.
    async fn send(&self, host: usize, sql: impl Into<String>, settings: &[(&str, &str)]) -> Result<Reply, End> {
        self.tell(host, &self.query(sql, settings)?, server_problem).await
    }

    /// A statement with the mark of this rebuild. A setting with the name `log_comment` replaces it.
    fn query(&self, sql: impl Into<String>, settings: &[(&str, &str)]) -> Result<Query> {
        let query = Query::new(sql).with_timeout(LONG);
        let query = query.setting("log_comment", format!("{}{}", self.tag()?, self.cx.session().epoch));
        Ok(LOGGED.iter().chain(settings).fold(query, |query, (name, value)| query.setting(*name, *value)))
    }

    /// Send a statement to one host, once. `problem` makes one of what the server says.
    async fn tell(&self, host: usize, query: &Query, problem: fn(Option<i32>, &str) -> Problem) -> Result<Reply, End> {
        if !self.lock.is_some_and(|lock| lock.is_held()) {
            self.cx.session().prove().await?;
        }
        Ok(match self.cx.cluster().tell_host(host, query).await {
            Ok(()) => Reply::Yes,
            Err(Error::Sql { code: Some(code), message, .. }) => {
                let mut problem = problem(Some(code), &message);
                problem.message = format!("{}: {}", label(&self.hosts()[host]), problem.message);
                Reply::No(problem)
            }
            Err(error) => Reply::Lost(brief(error)),
        })
    }

    /// Send a statement that may run any number of times.
    async fn must(&self, host: usize, sql: &str) -> Result<(), End> {
        let mut last = Problem::new("no-connection", "nobody answers");
        for pause in [0, 1, 5] {
            tokio::time::sleep(Duration::from_secs(pause)).await;
            match self.send(host, sql, &[]).await? {
                Reply::Yes => return Ok(()),
                Reply::No(problem) => last = problem,
                Reply::Lost(why) => last = Problem::new("no-connection", why),
            }
        }
        Err(last.with_fix("Run this again when the host is well").into())
    }

    /// Wait until no host works on a statement of this rebuild. With `kill`, cut off what writes to a
    /// staging table: whoever sent it is dead, and nobody uses what it writes.
    async fn quiet(&self, kill: bool) -> Result<(), End> {
        let tag = self.tag()?;
        let look = look::running(&tag);
        loop {
            let sights = self.answers(&look).await?;
            let busy: Vec<usize> =
                (0..sights.len()).filter(|host| sights[*host].of("running").next().is_some()).collect();
            if busy.is_empty() {
                return Ok(());
            }
            if kill {
                for host in busy {
                    let kill = Query::new(
                        "KILL QUERY WHERE query_kind = 'Insert' AND startsWith(Settings['log_comment'], {tag:String}) ASYNC",
                    );
                    // There may be nothing left to kill, and the next look says what is.
                    let _ = self.cx.cluster().tell_host(host, &kill.param("tag", &tag)).await;
                }
            }
            self.cx.say("waiting for a statement of an earlier run to end");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Keep merges of a table from parts above this size. The definition is the same on every host.
    async fn limit(&mut self, table: &Name, bytes: u64, before: &shape::Limits) -> Result<(), End> {
        let own = shape::largest_merge(before).unwrap_or(u64::MAX);
        self.settings(&shape::limit(table, bytes.min(own))).await
    }

    async fn settings(&mut self, sql: &str) -> Result<(), End> {
        self.count += 1;
        let part = format!("settings-{}-{}", self.cx.session().epoch, self.count);
        Ok(self.cx.statement(&part, sql).await?)
    }
}

#[cfg(test)]
mod tests;
