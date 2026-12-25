//! The record of what was done, and the lock, in one table.
//!
//! Every record takes the number after the last one, and the number is also the token by which
//! ClickHouse drops repeated inserts. So of all writers that want a number, one gets it, and a run
//! that was overtaken cannot write any more: it learns so from its next record. That makes the
//! table a lock too, one that works over SQL alone and cannot disagree with the record.
//!
//! The tokens differ from one record to the next. Records that say the same, as after up, down and
//! up again, are therefore all kept.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::sql::{Query, Rows, Sql, literal};
use keephouse_core::text::{brief, one_line};
use keephouse_core::{Error, Moment, Node, Refusal, Result, lease};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::action::Action;
use crate::cluster::{Cluster, Look, Sight, Task, no_answer};
use crate::facts::Before;
use crate::files::Direction;
use crate::history::{Entry, History};
use crate::report::{How, Problem};
use crate::route::Route;

/// The version of the records. A run refuses a ledger with a higher one.
pub(crate) const FORMAT: u32 = 1;

/// How long servers keep trying to give every host the table.
const CREATION: Duration = Duration::from_secs(60);

const UNKNOWN_TABLE: i32 = 60;
const UNKNOWN_DATABASE: i32 = 81;
const ACCESS_DENIED: i32 = 497;

/// Which statement a record is about.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StepId {
    pub migration: String,
    pub direction: Direction,
    /// Counted from 1.
    pub step: usize,
    /// For a step that keephouse carries out as several statements.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub part: Option<String>,
}

impl std::fmt::Display for StepId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}, ", self.migration)?;
        if self.direction == Direction::Down {
            f.write_str("down, ")?;
        }
        write!(f, "step {}", self.step)?;
        self.part.as_ref().map_or(Ok(()), |part| write!(f, " ({part})"))
    }
}

/// What was known when a statement was sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Intent {
    pub fingerprint: String,
    pub title: String,
    pub action: Action,
    pub route: Route,
    pub idempotent: bool,
    /// One for each host that answered.
    pub before: Vec<Before>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "kebab-case")]
pub(crate) enum Record {
    Locked {
        format: u32,
        /// Host and process, never a person's name.
        place: String,
        /// A holder that writes nothing for this long is dead.
        ttl_ms: u64,
        /// What it came for, if it said so. With `None` it may do anything.
        #[serde(skip_serializing_if = "Option::is_none", default)]
        direction: Option<Direction>,
        /// Numbers that somebody took and no host that answers knows. Nothing was done on them,
        /// because their writer was still waiting for a second host to have the record.
        #[serde(skip_serializing_if = "Vec::is_empty", default)]
        skipped: Vec<u64>,
    },
    Beat,
    Released,
    Intent {
        id: StepId,
        intent: Intent,
    },
    /// A note that a step in several statements leaves for itself.
    Progress {
        id: StepId,
        note: Value,
    },
    Done {
        id: StepId,
        fingerprint: String,
        how: How,
        /// Hosts that could not be asked.
        #[serde(skip_serializing_if = "Vec::is_empty", default)]
        unchecked: Vec<String>,
    },
    /// The statement changed nothing. The step may be edited and run again.
    Failed {
        id: StepId,
        problem: Problem,
    },
    /// The outcome is not known, or a person has to act.
    Blocked {
        id: StepId,
        problem: Problem,
    },
    Applied {
        migration: String,
        /// Of its steps up, in order.
        fingerprints: Vec<String>,
        /// Somebody said so; the statements did not run.
        #[serde(skip_serializing_if = "std::ops::Not::not", default)]
        by_word: bool,
    },
    Reverted {
        migration: String,
    },
    /// The database was dropped. Nothing before this counts.
    Forgotten,
}

impl Record {
    /// Columns for people who read the table: event, migration, direction and step.
    fn columns(&self) -> (&'static str, &str, &'static str, usize) {
        let of = |event, id: &'_ StepId| (event, id.direction.as_str(), id.step);
        let (event, direction, step) = match self {
            Self::Locked { .. } => ("locked", "", 0),
            Self::Beat => ("beat", "", 0),
            Self::Released => ("released", "", 0),
            Self::Intent { id, .. } => of("intent", id),
            Self::Progress { id, .. } => of("progress", id),
            Self::Done { id, .. } => of("done", id),
            Self::Failed { id, .. } => of("failed", id),
            Self::Blocked { id, .. } => of("blocked", id),
            Self::Applied { .. } => ("applied", "up", 0),
            Self::Reverted { .. } => ("reverted", "down", 0),
            Self::Forgotten => ("forgotten", "", 0),
        };
        let migration = match self {
            Self::Intent { id, .. }
            | Self::Progress { id, .. }
            | Self::Done { id, .. }
            | Self::Failed { id, .. }
            | Self::Blocked { id, .. } => &id.migration,
            Self::Applied { migration, .. } | Self::Reverted { migration } => migration,
            _ => "",
        };
        (event, migration, direction, step)
    }
}

/// What the hosts say about the table itself.
enum Table {
    Missing,
    /// On some hosts, with the path it has there.
    Partly(Option<String>),
    Ready,
}

pub(crate) struct Ledger {
    pub cluster: Arc<Cluster>,
}

impl Ledger {
    pub fn new(cluster: Arc<Cluster>) -> Self {
        Self { cluster }
    }

    async fn table(&self) -> Result<Table> {
        let look = Look::default()
            .select(
                "SELECT 'table', engine, '' FROM system.tables WHERE database = 'keephouse' AND name = 'migrations'",
            )
            .select(
                "SELECT 'path', zookeeper_path, '' FROM system.replicas WHERE database = 'keephouse' \
                 AND table = 'migrations'",
            );
        let sights = answered(self.cluster.everywhere(&look).await)?;
        let engines: Vec<&str> = sights.iter().flat_map(|s| s.of("table")).map(|(engine, _)| engine).collect();
        let mut paths: Vec<&str> = sights.iter().flat_map(|s| s.of("path")).map(|(path, _)| path).collect();
        let replicas = paths.len();
        paths.sort_unstable();
        paths.dedup();
        if engines.is_empty() {
            return Ok(Table::Missing);
        }
        let shared = self.cluster.name.is_some();
        if shared && (paths.len() > 1 || engines.iter().any(|engine| !engine.starts_with("Replicated"))) {
            return Err(Refusal::new(
                "ledger-split",
                "the hosts do not share one table keephouse.migrations, so each has a record of its own",
            )
            .with_fix("See \"One server becomes a cluster\" in docs/migrations.md")
            .into());
        }
        // While a host creates the table, one system table may show it already and the other not.
        if engines.len() < sights.len() || (shared && replicas < engines.len()) {
            return Ok(Table::Partly(paths.first().map(ToString::to_string)));
        }
        Ok(Table::Ready)
    }

    /// Create the table on every host that lacks it.
    pub async fn create(&self) -> Result<()> {
        let path = match self.table().await? {
            Table::Ready => return Ok(()),
            Table::Partly(path) => path,
            Table::Missing => None,
        };
        let columns = "(scope String, seq UInt64, epoch UInt64, at DateTime64(3, 'UTC') DEFAULT now64(3), run String, \
                       event LowCardinality(String), migration String, direction LowCardinality(String), step UInt32, \
                       detail String CODEC(ZSTD))";
        let statements = match &self.cluster.name {
            Some(name) => {
                let cluster = literal(name);
                let path = literal(&path.unwrap_or_else(|| format!("/keephouse/{name}/migrations")));
                [
                    format!("CREATE DATABASE IF NOT EXISTS keephouse ON CLUSTER {cluster}"),
                    format!(
                        "CREATE TABLE IF NOT EXISTS keephouse.migrations ON CLUSTER {cluster} {columns} \
                         ENGINE = ReplicatedMergeTree({path}, '{{shard}}-{{replica}}') ORDER BY (scope, seq) \
                         SETTINGS replicated_deduplication_window = 10000, \
                         replicated_deduplication_window_seconds = 604800"
                    ),
                ]
            }
            None => [
                "CREATE DATABASE IF NOT EXISTS keephouse".into(),
                format!(
                    "CREATE TABLE IF NOT EXISTS keephouse.migrations {columns} ENGINE = MergeTree \
                     ORDER BY (scope, seq) SETTINGS non_replicated_deduplication_window = 10000"
                ),
            ],
        };
        let start = Instant::now();
        let mut tag = String::new();
        for (number, sql) in statements.into_iter().enumerate() {
            if number > 0 && self.cluster.name.is_some() {
                self.wait_for_the_database().await?;
            }
            tag = format!("keephouse:ledger:{}", uuid::Uuid::new_v4().simple());
            let query = Query::new(sql)
                .setting("log_comment", &tag)
                .setting("distributed_ddl_task_timeout", 0)
                .with_timeout(CREATION);
            self.cluster.tell(&query).await?;
        }
        loop {
            if matches!(self.table().await?, Table::Ready) {
                return Ok(());
            }
            if start.elapsed() > CREATION
                || (start.elapsed() > CREATION / 6 && self.creation_error(&tag).await.is_some())
            {
                let why = self.creation_error(&tag).await.unwrap_or_else(|| "some hosts do not have it yet".into());
                return Err(Refusal::new("ledger-missing", format!("cannot create keephouse.migrations: {why}"))
                    .with_fix(
                        "Every host needs the macros `shard` and `replica`, and the user needs the grants in \
                               docs/migrations.md",
                    )
                    .into());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// A server with a `pool_size` above 1 works on several ON CLUSTER statements at the same time, so the table could
    /// come before its database there. This gives up after a while, and what is really wrong shows with the table.
    async fn wait_for_the_database(&self) -> Result<()> {
        let look = Look::default().select("SELECT 'database', name, '' FROM system.databases WHERE name = 'keephouse'");
        let start = Instant::now();
        while start.elapsed() < CREATION / 6 {
            let sights = answered(self.cluster.everywhere(&look).await)?;
            if sights.iter().all(|sight| sight.of("database").next().is_some()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    async fn creation_error(&self, tag: &str) -> Option<String> {
        let tasks = self.cluster.tasks(tag, &mut None).await.ok()?;
        tasks.into_iter().find_map(|(host, task)| match task {
            Task::Failed(_, why) => Some(format!("{host}: {}", brief(why))),
            _ => None,
        })
    }

    /// Everything that was recorded for this database.
    pub async fn read(&self) -> Result<History> {
        let (entries, (last, age)) = self.entries().await?;
        let silent = Duration::from_millis(age.try_into().unwrap_or(0));
        Ok(History { silent, ..History::fold(entries, last)? })
    }

    /// The records, with the number of the newest one that any host has, and its age.
    pub async fn entries(&self) -> Result<(Vec<Entry>, (u64, i64))> {
        if matches!(self.table().await?, Table::Missing) {
            return Ok((Vec::new(), (0, 0)));
        }
        let look = Look::default()
            .select(
                "SELECT 'entry', run, toJSONString((seq, epoch, toUnixTimestamp64Milli(at), detail)) \
                 FROM keephouse.migrations WHERE scope = {scope:String} AND event != 'beat'",
            )
            .select(
                "SELECT 'last', '', toJSONString((max(seq), toUnixTimestamp64Milli(now64(3)) - \
                 toUnixTimestamp64Milli(max(at)))) FROM keephouse.migrations WHERE scope = {scope:String}",
            )
            .param("scope", &self.cluster.database);
        let mut entries = Vec::new();
        let mut newest = (0, i64::MAX);
        for sight in answered(self.cluster.everywhere(&look).await)? {
            for (run, (seq, epoch, at, detail)) in sight.json::<(u64, u64, i64, String)>("entry")? {
                entries.push(Entry { seq, epoch, at, run, detail });
            }
            for (_, (seq, age)) in sight.json::<(u64, i64)>("last")? {
                if seq > newest.0 || (seq == newest.0 && age < newest.1) {
                    newest = (seq, age);
                }
            }
        }
        Ok((entries, newest))
    }

    /// Take the number `seq` for this record, or say who has it.
    async fn claim(&self, held: &Writer, seq: u64, epoch: u64, record: &Record) -> Result<Claim> {
        #[derive(Serialize)]
        struct Detail<'a> {
            #[serde(flatten)]
            record: &'a Record,
            /// Tells this attempt from an earlier one that nobody waited for. Its row would pass for a new sign of life.
            attempt: u64,
        }
        let scope = &self.cluster.database;
        let attempt = held.attempts.fetch_add(1, Ordering::Relaxed) + 1;
        let detail = serde_json::to_string(&Detail { record, attempt }).map_err(|e| Error::Other(Box::new(e)))?;
        let (event, migration, direction, step) = record.columns();
        let row = json!({
            "scope": scope, "seq": seq, "epoch": epoch, "run": held.run, "event": event, "migration": migration,
            "direction": direction, "step": step, "detail": detail,
        });
        // Plain data, because clickhouse-client would work out anything else itself. The time is the server's.
        let insert = Query::new(format!(
            "INSERT INTO keephouse.migrations (scope, seq, epoch, run, event, migration, direction, step, detail) \
             FORMAT JSONEachRow {row}"
        ))
        .setting("insert_deduplication_token", format!("keephouse/{scope}/{seq}"))
        .setting("insert_deduplicate", 1)
        .setting("deduplicate_insert", "enable")
        .setting("async_insert", 0)
        .with_timeout(held.ttl / 4);
        // One server that hangs must not keep the lock from being renewed.
        let patience = (held.ttl / 12).max(Duration::from_secs(2));
        let look = Look::default()
            .select(
                "SELECT 'entry', run, toJSONString((toUnixTimestamp64Milli(at), detail)) FROM keephouse.migrations \
                 WHERE scope = {scope:String} AND seq = {seq:UInt64}",
            )
            .param("scope", scope)
            .param("seq", seq)
            .within(patience);

        let start = Instant::now();
        loop {
            let mut lacks = String::new();
            // The number is a token, so sending the record again is safe, also to another server while this one is at it.
            let sent = self.cluster.tell_within(&insert, patience).await;
            let sights = match answered(self.cluster.everywhere(&look).await) {
                Ok(sights) => sights,
                Err(error) if start.elapsed() > held.ttl => return Err(error),
                Err(error) => {
                    lacks = brief(error);
                    Vec::new()
                }
            };
            if sights.iter().flat_map(|s| s.of("entry")).any(|(run, _)| run != held.run) {
                return Ok(Claim::Taken);
            }
            let mut own = Vec::new();
            for sight in &sights {
                own.extend(sight.json::<(i64, String)>("entry")?.into_iter().map(|(_, row)| row).next());
            }
            if own.iter().any(|(_, text)| *text != detail) {
                return Ok(Claim::Earlier);
            }
            // One host may die for good right after it said yes.
            let enough = (self.cluster.hosts.len() / 2 + 1).max(2).min(sights.len());
            if let Some((at, _)) = own.first().filter(|_| own.len() >= enough) {
                return Ok(Claim::Mine { at: *at });
            }
            if let Err(error) = &sent {
                lacks = brief(error);
            } else if !sights.is_empty() {
                lacks = format!("{} of the {} hosts that answer have it, and {enough} must", own.len(), sights.len());
            }
            *held.lacks.lock().unwrap_or_else(PoisonError::into_inner) = lacks;
            if start.elapsed() > held.ttl {
                return match sent {
                    Ok(()) if !own.is_empty() => Err(too_few(held.ttl)),
                    Ok(()) => Ok(Claim::Unseen),
                    Err(error) => Err(error),
                };
            }
            let patience = match &sent {
                // The statement does not fit the connection, and that stays so.
                Err(Error::Config(_)) => Duration::ZERO,
                Err(error) if !no_answer(error) => held.ttl / 4,
                _ => held.ttl,
            };
            if start.elapsed() > patience {
                sent?;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

enum Claim {
    /// `at` is the server's time.
    Mine { at: i64 },
    /// A write of this same run, whose reply it never saw.
    Earlier,
    /// Another run has it.
    Taken,
    /// Somebody has the number, but no host that answers has the record.
    Unseen,
}

/// The answers. An error when there is none.
fn answered(sights: Vec<Result<Sight, String>>) -> Result<Vec<Sight>> {
    let mut last = String::new();
    let mut found = Vec::new();
    for sight in sights {
        match sight {
            Ok(sight) => found.push(sight),
            Err(why) => last = why,
        }
    }
    if found.is_empty() {
        return Err(Error::NotFound(format!("a server that can read keephouse.migrations ({last})")));
    }
    Ok(found)
}

fn too_few(after: Duration) -> Error {
    Error::Timeout {
        what: "a second host to have the last record of keephouse.migrations. Is that table replicating?".into(),
        after,
    }
}

fn unseen(after: Duration) -> Error {
    Error::Timeout {
        what:
            "the last record of keephouse.migrations. It exists, but no host that answers has it: either it is still \
               on its way there, or only a host that is down or left behind has it, and that one has to come back"
                .into(),
        after,
    }
}

struct Writer {
    run: String,
    ttl: Duration,
    attempts: AtomicU64,
    /// What the last record still lacks, for when nobody has the time to wait for it.
    lacks: std::sync::Mutex<String>,
}

/// Why a run can no longer trust its lock.
pub(crate) enum Lost {
    /// Somebody has it.
    Taken(Error),
    /// Nobody could be told that this run is alive, for almost as long as the lock lasts by itself.
    Silent { at: Option<StepId>, why: String },
}

/// The lock, held. Records go through here, because only the holder may write them.
pub(crate) struct Session {
    ledger: Ledger,
    writer: Writer,
    /// The number of the record that took the lock. Rises with every run.
    pub epoch: u64,
    /// When the lock was taken, by the server's clock in milliseconds and by ours.
    taken: (i64, Instant),
    /// The number of the last record. Whoever writes the next one keeps it until that is done.
    last: Mutex<u64>,
    /// When the last record was sent. The lock is certain only for a while after that.
    proved: std::sync::Mutex<Moment>,
    /// The step that the run is at.
    at: std::sync::Mutex<Option<StepId>>,
    /// The locks of node operations when this run was allowed to begin: none, or one that somebody left. `None` for work
    /// that is itself a part of a node operation.
    pub passed: Option<Vec<NodesLock>>,
    /// Others may have taken this run for dead while nobody compared the locks of node operations.
    was_silent: AtomicBool,
}

impl Session {
    /// Take the lock. A living holder is waited for until `patience` runs out, and one that shows no
    /// sign of life for its own period is taken to be dead.
    ///
    /// # Errors
    /// [`Error::Locked`] when somebody else still holds it.
    pub async fn acquire(
        cluster: Arc<Cluster>,
        ttl: Duration,
        patience: Duration,
        place: &str,
        direction: Option<Direction>,
        waiting: impl Fn(&str),
    ) -> Result<Self> {
        let ledger = Ledger::new(cluster);
        ledger.create().await?;
        let writer = Writer {
            run: uuid::Uuid::new_v4().simple().to_string(),
            ttl,
            attempts: AtomicU64::new(0),
            lacks: std::sync::Mutex::default(),
        };
        let start = Instant::now();
        let mut watched: Option<(u64, Instant)> = None;
        let mut skipped = Vec::new();
        let mut told = String::new();
        loop {
            let history = ledger.read().await?;
            if let Some(holder) = &history.holder {
                match watched {
                    Some((last, since)) if last == history.last => {
                        if since.elapsed() < holder.ttl {
                            tokio::time::sleep(holder.ttl / 20).await;
                            continue;
                        }
                    }
                    before => {
                        if told != holder.place {
                            waiting(&holder.place);
                            told.clone_from(&holder.place);
                        }
                        if before.is_some() && start.elapsed() >= patience {
                            return Err(Error::Locked(format!("a migration run from {} is at work", holder.place)));
                        }
                        watched = Some((history.last, Instant::now()));
                        continue;
                    }
                }
            }
            let seq = history.last.max(skipped.last().copied().unwrap_or(0)) + 1;
            let record = Record::Locked {
                format: FORMAT,
                place: place.to_owned(),
                ttl_ms: u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX),
                direction,
                skipped: skipped.clone(),
            };
            let sent = Moment::now();
            match ledger.claim(&writer, seq, seq, &record).await? {
                Claim::Mine { at } => {
                    let (last, proved) = (Mutex::new(seq), std::sync::Mutex::new(sent));
                    let taken = (at, Instant::now());
                    let at = std::sync::Mutex::default();
                    let was_silent = AtomicBool::new(false);
                    return Ok(Self { ledger, writer, epoch: seq, taken, last, proved, at, passed: None, was_silent });
                }
                // More than a few cannot come from a host that died.
                Claim::Unseen if skipped.len() < 3 => skipped.push(seq),
                Claim::Unseen => return Err(unseen(ttl)),
                Claim::Earlier | Claim::Taken if start.elapsed() < patience.max(ttl) => watched = None,
                Claim::Earlier | Claim::Taken => {
                    return Err(Error::Locked("other migration runs are always a little faster".into()));
                }
            }
        }
    }

    /// Everything recorded so far.
    pub async fn history(&self) -> Result<History> {
        self.ledger.read().await
    }

    /// Write a record. Returns its number and the server's time, in milliseconds since 1970.
    ///
    /// # Errors
    /// [`Error::Locked`] when another run has taken over.
    pub async fn record(&self, record: &Record) -> Result<(u64, i64)> {
        let mut last = self.last.lock().await;
        loop {
            let seq = *last + 1;
            let sent = Moment::now();
            match self.ledger.claim(&self.writer, seq, self.epoch, record).await? {
                Claim::Mine { at } => {
                    *last = seq;
                    // Somebody may have taken this run for dead. Another run would have the number now, but a node
                    // operation leaves no trace here.
                    if self.proved_at().elapsed() >= self.writer.ttl * 5 / 6 && *record != Record::Released {
                        self.nodes_are_free().await?;
                    }
                    *self.proved.lock().unwrap_or_else(PoisonError::into_inner) = sent;
                    return Ok((seq, at));
                }
                Claim::Earlier => *last = seq,
                Claim::Taken => {
                    return Err(Error::Locked("it was silent for too long, and another run took the lock over".into()));
                }
                Claim::Unseen => return Err(unseen(self.writer.ttl)),
            }
        }
    }

    async fn nodes_are_free(&self) -> Result<()> {
        let Some(passed) = &self.passed else {
            self.was_silent.store(true, Ordering::Relaxed);
            return Ok(());
        };
        let now = NodesLock::read(self.cluster()).await?;
        if now.is_empty() || now == *passed {
            return Ok(());
        }
        let who = NodesLock::holder(&now);
        Err(Error::Locked(format!("this run was silent for too long, and {who} began to work on the nodes")))
    }

    /// Keep the lock while `look` finds out whether somebody works on the nodes, and remember what it found. After a long
    /// silence it has to look again: its answer may be from before that, and an operation may have begun since.
    pub async fn pass<F: Future<Output = Result<Vec<NodesLock>>>>(&mut self, look: impl Fn() -> F) -> Result<()> {
        loop {
            self.was_silent.store(false, Ordering::Relaxed);
            let found = self.while_held(look()).await?;
            if !self.was_silent.load(Ordering::Relaxed) {
                self.passed = Some(found);
                return Ok(());
            }
        }
    }

    /// Make sure, right before something is changed, that the lock is still held and will be for a
    /// while. Returns how long it is certain without another record.
    pub async fn prove(&self) -> Result<Duration> {
        for _ in 0..3 {
            let age = self.proved_at().elapsed();
            if age < self.writer.ttl / 2 {
                return Ok(self.writer.ttl - age);
            }
            self.record(&Record::Beat).await?;
        }
        let what = "a server to renew the lock with. They answer too slowly".into();
        Err(Error::Timeout { what, after: self.writer.ttl / 2 })
    }

    /// Remember which step begins now, for when the lock is lost during it.
    pub fn is_at(&self, step: &StepId) {
        *self.at.lock().unwrap_or_else(PoisonError::into_inner) = Some(step.clone());
    }

    /// When the last record was sent that a host has.
    pub fn proved_at(&self) -> Moment {
        *self.proved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Do something that takes longer than the lock lasts by itself.
    ///
    /// # Errors
    /// [`Lost`] as soon as the lock can no longer be trusted. Others may take it one period after its last record, so the
    /// work is dropped before that.
    pub async fn while_held<T, E: From<Lost>>(&self, work: impl Future<Output = Result<T, E>>) -> Result<T, E> {
        let ttl = self.writer.ttl;
        let lost = |error: Error| match error {
            Error::Locked(_) => Lost::Taken(error),
            error => {
                let at = self.at.lock().unwrap_or_else(PoisonError::into_inner).clone();
                Lost::Silent { at, why: brief(error) }
            }
        };
        // The caller may have done something else since the last time.
        self.prove().await.map_err(lost)?;
        let hold = async {
            let mut was_stopped = false;
            loop {
                if !std::mem::take(&mut was_stopped) {
                    // Not in one piece: while the computer sleeps this timer stands still, and the lock does not.
                    tokio::time::sleep(ttl / 12).await;
                }
                let age = self.proved_at().elapsed();
                if age < ttl / 4 {
                    continue;
                }
                // After a sleep the lock is old, and may still be ours. Only trying shows it.
                let patience = (ttl * 5 / 6).saturating_sub(age).max(ttl / 12);
                let begun = Moment::now();
                let error = match tokio::time::timeout(patience, self.record(&Record::Beat)).await {
                    Ok(Ok(_)) => continue,
                    Ok(Err(error)) => error,
                    Err(_) => {
                        let lacks = self.writer.lacks.lock().unwrap_or_else(PoisonError::into_inner);
                        Error::Timeout { what: format!("the servers to take a record: {lacks}"), after: patience }
                    }
                };
                // Then this sign of life has expired with the program, and that says nothing about the servers.
                was_stopped = begun.elapsed() > patience * 5 / 4;
                let is_old = self.proved_at().elapsed() >= ttl * 5 / 6;
                if matches!(error, Error::Locked(_)) || (is_old && !was_stopped) {
                    return lost(error);
                }
            }
        };
        tokio::select! {
            done = work => done,
            lost = hold => Err(lost.into()),
        }
    }

    pub async fn release(&self) -> Result<()> {
        self.record(&Record::Released).await.map(|_| ())
    }

    /// How long ago this was, a time by the server's clock in milliseconds since 1970.
    pub fn since(&self, at: i64) -> Duration {
        let before = u64::try_from(self.taken.0 - at).unwrap_or(0);
        Duration::from_millis(before) + self.taken.1.elapsed()
    }

    pub fn ttl(&self) -> Duration {
        self.writer.ttl
    }

    pub fn cluster(&self) -> &Arc<Cluster> {
        &self.ledger.cluster
    }
}

/// The lock of node operations, which is a key in Keeper.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct NodesLock {
    value: String,
    /// Rises with every sign of life.
    version: i64,
}

impl NodesLock {
    /// Those that somebody has not given back, whether or not that somebody is alive. None without Keeper.
    pub async fn read(cluster: &Cluster) -> Result<Vec<Self>> {
        if !cluster.keeper {
            return Ok(Vec::new());
        }
        let query = Query::new(
            "SELECT value, version FROM system.zookeeper WHERE name = 'lock' AND value != 'free' AND path IN \
             (SELECT DISTINCT concat('/keephouse/', cluster) FROM system.clusters) ORDER BY path",
        );
        match cluster.ask(&query).await {
            Err(Error::Sql { code: Some(ACCESS_DENIED), message, .. }) => {
                let reason = format!("nobody can tell whether a node operation is running: {}", brief(message));
                Err(Refusal::new("cannot-see-lock", reason)
                    .with_fix("Give the user the grants in docs/migrations.md")
                    .into())
            }
            answer => answer?.decode(),
        }
    }

    pub fn holder(locks: &[Self]) -> String {
        let holder = locks.iter().find_map(|lock| serde_json::from_str::<lease::Holder>(&lock.value).ok());
        holder.map_or_else(|| "a node operation".into(), |h| format!("{} from {}", h.operation, h.place))
    }
}

/// Whether a migration is at work on these servers, for whoever is about to restart or replace a node.
///
/// Take the lock for node operations first, then ask here, and give way if there is an answer: it says who. A
/// migration does the same the other way round. When some run left without releasing the lock, this
/// watches for one lock period to see whether it is alive.
///
/// Servers may be down. Then the others have to know from Keeper that they have every record.
///
/// # Errors
/// When the servers that answer cannot say.
pub async fn at_work(sql: &dyn Sql, servers: &[Node]) -> Result<Option<String>> {
    let mut first: Option<(Locks, Instant)> = None;
    loop {
        let begun = Instant::now();
        let now = Locks::read(sql, servers).await?;
        let mut wait = if now.on_its_way == 0 { Duration::ZERO } else { lease::LEASE_TTL };
        for (scope, lock) in &now.held {
            let Ok(Record::Locked { place, ttl_ms, .. }) = serde_json::from_str(&lock.detail) else {
                return Err(Error::Other(
                    "a newer version of keephouse has written the lock in keephouse.migrations".into(),
                ));
            };
            let before = first.as_ref().map_or(Some(lock), |(first, _)| first.held.get(scope));
            if before.is_none_or(|before| before.last != lock.last) {
                return Ok(Some(format!("{}, in the database `{scope}`", one_line(place))));
            }
            wait = wait.max(Duration::from_millis(ttl_ms));
        }
        let (before, since) = first.get_or_insert_with(|| (now.clone(), Instant::now()));
        if now.on_its_way > before.on_its_way {
            return Ok(Some("somebody whose records only servers have that do not answer".into()));
        }
        // It counts from the end of the first look to the beginning of this one, because a look can take long.
        if begun.saturating_duration_since(*since) >= wait {
            return Ok(None);
        }
        tokio::time::sleep(wait / 20).await;
    }
}

/// The last word on the lock of one database.
#[derive(Debug, Clone, Deserialize)]
struct Lock {
    scope: String,
    /// Rises with every sign of life.
    last: u64,
    is_held: u8,
    detail: String,
}

#[derive(Debug, Clone)]
struct Locks {
    /// Those that nobody has given back, whether or not their holders are alive.
    held: BTreeMap<String, Lock>,
    /// When the newest record was made that no server that answers has yet, in seconds since 1970. 0 without one.
    on_its_way: u64,
}

impl Locks {
    async fn read(sql: &dyn Sql, servers: &[Node]) -> Result<Self> {
        let query = Query::new(
            "SELECT scope, max(seq) AS last, argMaxIf(event, seq, event IN ('locked', 'released')) = 'locked' AS is_held, \
             argMaxIf(detail, seq, event = 'locked') AS detail FROM keephouse.migrations GROUP BY scope",
        );
        let answers = ask_each(sql, servers, &query).await;
        let mut held: BTreeMap<String, Lock> = BTreeMap::new();
        let (mut with_table, mut without, mut silent) = (Vec::new(), Vec::new(), Vec::new());
        for (server, answer) in servers.iter().zip(answers) {
            match answer {
                Ok(rows) => {
                    with_table.push(server.clone());
                    for lock in rows.decode::<Lock>()? {
                        if held.get(&lock.scope).is_none_or(|known| known.last < lock.last) {
                            held.insert(lock.scope.clone(), lock);
                        }
                    }
                }
                Err(Error::Sql { code: Some(UNKNOWN_TABLE | UNKNOWN_DATABASE), .. }) => without.push(server.clone()),
                Err(error) => silent.push(format!("{}: {}", server.name, brief(error))),
            }
        }
        held.retain(|_, lock| lock.is_held == 1);
        let on_its_way = if silent.is_empty() && !servers.is_empty() {
            0
        } else if let Some(newest) = on_its_way(sql, &with_table).await {
            newest
        } else if with_table.is_empty() && has_no_ledger(sql, &without).await {
            0
        } else {
            let silent = if silent.is_empty() { "there is no server".into() } else { silent.join("; ") };
            let what = format!("a server that has every record of keephouse.migrations ({silent})");
            return Err(Error::NotFound(what));
        };
        Ok(Self { held, on_its_way })
    }
}

async fn ask_each(sql: &dyn Sql, servers: &[Node], query: &Query) -> Vec<Result<Rows>> {
    const PATIENCE: Duration = Duration::from_secs(20);
    let query = &query.clone().with_timeout(PATIENCE);
    let ask = async |server: &Node| {
        tokio::time::timeout(PATIENCE, sql.query(server, query)).await.unwrap_or_else(|_| {
            Err(Error::Timeout { what: format!("an answer from {}", server.name), after: PATIENCE })
        })
    };
    join_all(servers.iter().map(ask)).await
}

/// Ask the servers that have the ledger whether Keeper has told them about every record, and when the newest of those was
/// made that they still have to fetch. The only copy can be on a server that is down. `None` when none of them can say.
async fn on_its_way(sql: &dyn Sql, servers: &[Node]) -> Option<u64> {
    #[derive(Deserialize)]
    struct Known {
        knows_all: u8,
        on_its_way: u64,
    }
    let query = Query::new(
        "SELECT NOT is_readonly AND log_pointer > log_max_index AS knows_all, toUInt64((SELECT \
         max(toUnixTimestamp(create_time)) FROM system.replication_queue WHERE database = 'keephouse' AND \
         table = 'migrations' AND type IN ('GET_PART', 'ATTACH_PART'))) AS on_its_way \
         FROM system.replicas WHERE database = 'keephouse' AND table = 'migrations'",
    );
    // A record that was written this very moment is not known to all yet.
    for _ in 0..5 {
        let answers = ask_each(sql, servers, &query).await;
        let known = answers.into_iter().filter_map(|answer| answer.ok()?.decode::<Known>().ok()).flatten();
        if let Some(newest) = known.filter(|k| k.knows_all == 1).map(|k| k.on_its_way).min() {
            return Some(newest);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    None
}

/// Whether Keeper knows of no ledger. Servers without one can be new, or nobody has ever run a migration.
async fn has_no_ledger(sql: &dyn Sql, servers: &[Node]) -> bool {
    #[derive(Deserialize)]
    struct Count {
        ledgers: u64,
    }
    let query = Query::new(
        "SELECT count() AS ledgers FROM system.zookeeper WHERE name = 'migrations' AND path IN \
         (SELECT concat('/keephouse/', name) FROM system.zookeeper WHERE path = '/keephouse')",
    );
    let answers = ask_each(sql, servers, &query).await;
    let counts: Vec<Count> = answers.into_iter().filter_map(|answer| answer.ok()?.decode().ok()).flatten().collect();
    !counts.is_empty() && counts.iter().all(|count| count.ledgers == 0)
}

#[cfg(test)]
mod tests;
