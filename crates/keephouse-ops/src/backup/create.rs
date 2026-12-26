//! `kh backup create`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use futures_util::future::join_all;
use futures_util::stream;
use jiff::{SignedDuration, Timestamp};
use keephouse_core::event::Event;
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState};
use keephouse_core::sql::{Query, ident};
use keephouse_core::text::{brief, few, size, statement};
use keephouse_core::{Error, Node, OLDEST_SUPPORTED, Refusal, Result};
use keephouse_server::system;
use serde::Deserialize;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep};

use super::catalogue::{Backup, Catalogue, Shard};
use super::flush::flush;
use super::job::{Ended, Job, Statement, follow, jobs, jobs_on, start, without_limit};
use super::missing::{missing, table};
use super::place::{Kind, Place, folder, name, parse_name};
use super::store::{Checked, Store, failed, running};
use super::verify::damage;
use crate::observe::{look, unready, unready_but};
use crate::steps::despite_keeper_loss;

pub(super) const CLOCK: &str = "SELECT toUnixTimestamp(now()) AS now";

/// The parts that a lightweight update writes are not in a backup until they have been merged.
pub(super) const PATCHES: &str = "SELECT DISTINCT database, table FROM system.parts
    WHERE active AND startsWith(partition_id, 'patch-') ORDER BY database, table";

pub(super) const DATABASES: &str = "SELECT name, engine FROM system.databases
    WHERE name NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY name";

/// Users, rights and other things that `BACKUP` treats as tables. Not every version has all of them.
pub(super) const SPECIAL: &str = "SELECT name FROM system.tables WHERE database = 'system' AND name IN (
    'users', 'roles', 'settings_profiles', 'row_policies', 'quotas', 'masking_policies', 'functions', 'workloads',
    'resources', 'named_collections') ORDER BY name";

/// Since 26.11 named collections can be in a backup, for a user who may read their secrets. Before,
/// `BACKUP` leaves them out without a word, as it does with workloads and resources.
pub(super) const MAY_READ_COLLECTIONS: &str = "CHECK GRANT SHOW NAMED COLLECTIONS SECRETS ON *";

/// Tables with parts that were accepted by a server which is not there now.
pub(super) const GONE: &str = "SELECT DISTINCT database, table FROM system.replication_queue
    WHERE type IN ('GET_PART', 'ATTACH_PART') AND position(last_exception, 'NO_REPLICA_HAS_PART') > 0
    ORDER BY database, table";

/// An unfinished backup that is older than this is not continued. Neither is one that is older than the
/// newest complete backup: `kh backup prune` deletes it.
const STALE: SignedDuration = SignedDuration::from_hours(24);
const TRIES: u32 = 3;
const MINUTE: Duration = Duration::from_secs(60);
/// How long to wait for parts from other replicas, for rows on their way and for running mutations.
const PATIENCE: Duration = Duration::from_secs(3600);
/// How long to wait for a machine that has rows of its own. One that only restarts is back by then.
const REBOOT: Duration = Duration::from_secs(600);

fn ids(place_of: &str, name: &str) -> String {
    format!("keephouse:{place_of}:{name}:")
}

/// The backup that `kh backup create` is to work on: one that was begun less than a day ago and is not
/// finished, or a new one. It is the subject for [`crate::begin::begin`].
///
/// # Errors
/// When a server or the bucket cannot be asked.
pub async fn next_name(cx: &OpCx, place: &Place, kind: Kind) -> Result<String> {
    place.must_be_of(&cx.cluster)?;
    let store = Store::open(cx, place).await?;
    let catalogue = store.catalogue().await?;
    let mut now = clock(cx, &store.via).await?;

    let topology = cx.cloud.topology(&cx.cluster).await?;
    let newest = catalogue.backups.last().map_or("", |b| b.name.as_str());
    // Each with the folders of its shards that are finished.
    let mut begun: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (_, answer) in jobs_on(cx, &running(&topology), &format!("keephouse:{}:", cx.cluster)).await {
        // A server that is silent now is asked again before anything is written.
        for job in answer.unwrap_or_default().iter().filter(|job| job.runs() || job.is_done()) {
            let mut id = job.id.splitn(4, ':').skip(2);
            let name = id.next().unwrap_or_default();
            let is_fresh = |(at, of): (Timestamp, Kind)| of == kind && now.duration_since(at) < STALE;
            if parse_name(name).is_some_and(is_fresh) && name > newest && !is_listed(&catalogue, name) {
                let finished = begun.entry(name.to_owned()).or_default();
                finished
                    .extend(id.next().filter(|_| job.is_done()).map(|id| format!("{name}/{}", id.replace(':', "/"))));
            }
        }
    }
    while let Some((name, finished)) = begun.pop_last() {
        let Some(why) = too_large(&store, &finished).await else { return Ok(name) };
        let message = format!("{name} was begun and cannot be finished, so another backup is made: {}", brief(why));
        cx.events.emit(Event::Warning { message });
    }
    now = parse_name(newest).map_or(now, |(newest, _)| now.max(newest));
    while is_listed(&catalogue, &name(now, kind)) || *name(now, kind) < *newest {
        now += SignedDuration::from_secs(1);
    }
    Ok(name(now, kind))
}

/// Why a server cannot check one of these folders, when that would be the same at every try. Going on
/// with such a backup would keep every later one from being made.
async fn too_large(store: &Store<'_>, folders: &[String]) -> Option<Error> {
    const TIMEOUT_EXCEEDED: i32 = 159;
    const MEMORY_LIMIT_EXCEEDED: i32 = 241;
    for folder in folders {
        let checked = store.check(folder).await;
        if let Err(error @ Error::Sql { code: Some(TIMEOUT_EXCEEDED | MEMORY_LIMIT_EXCEEDED), .. }) = checked {
            return Some(error);
        }
    }
    None
}

/// The clock of this computer may be wrong, and that of a server matters.
async fn clock(cx: &OpCx, node: &Node) -> Result<Timestamp> {
    #[derive(Deserialize)]
    struct Clock {
        now: i64,
    }
    let clock = cx.sql.query(node, &Query::new(CLOCK)).await?.decode::<Clock>()?;
    let now = clock.first().and_then(|clock| Timestamp::from_second(clock.now).ok());
    now.ok_or_else(|| Error::NotFound(format!("the time on {}", node.name)))
}

fn is_listed(catalogue: &Catalogue, name: &str) -> bool {
    catalogue.get(name).is_some() || catalogue.unreadable.iter().any(|(entry, _)| entry == name)
}

/// Back up every shard of the cluster, users and functions included, to `place`.
///
/// `name` is from [`next_name`]. Shards that an earlier run has finished are kept. The backup itself
/// runs on one server of each shard and does not depend on this process.
///
/// # Errors
/// When the servers or the bucket cannot be asked, and [`Error::Refused`] when an incremental backup
/// has no full one to build on, or only a damaged one.
pub async fn create(cx: &OpCx, place: &Place, name: &str) -> Result<Plan> {
    place.must_be_of(&cx.cluster)?;
    let wrong = || Error::Config(format!("`{name}` is not a name for a backup"));
    let (_, kind) = parse_name(name).ok_or_else(wrong)?;
    let store = Store::open(cx, place).await?;
    let catalogue = store.catalogue().await?;
    let base = match kind {
        Kind::Full => None,
        Kind::Incremental => {
            // Not one that was made after this one was begun: shards that are finished are built on the
            // older one.
            let mut fulls = catalogue.backups.into_iter().filter(|b| b.kind == Kind::Full && *b.name < *name);
            let base = fulls.next_back();
            Some(base.ok_or_else(|| {
                Refusal::new("no-base", format!("there is no full backup in {place} to build on"))
                    .with_fix("Make a full backup first")
            })?)
        }
    };
    refuse_damage(&store, base.as_ref()).await?;
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let shards = topology.shards().into_keys().map(|s| folder("shard", s).map(ToOwned::to_owned));
    let what = What {
        cluster: cx.cluster.to_string(),
        place: place.clone(),
        name: name.to_owned(),
        kind,
        base,
        shards: shards.collect::<Result<_>>()?,
    };
    let mut will_not = vec![
        "Save server settings, the files in /etc or the data of Keeper".to_owned(),
        "Save the rows of a table that is not replicated, except those on the server that makes the backup. The \
         backup says so when another server has rows of its own"
            .into(),
        "Save tables and parts that are detached, or the rows of a Buffer table with no table behind it. The backup \
         says so when there are any"
            .into(),
        "Save users and rights that only another server of the shard has. `kh doctor` finds those".into(),
        "Stop writes. What is written while it runs may be in the backup or not, and not at the same moment for every \
         table and shard"
            .into(),
        "Prove that the data can be restored. Only a restore into another cluster does".into(),
    ];
    if let Some(base) = &what.base {
        will_not.push(format!(
            "Save again what is in {}. This backup cannot be restored without that one, which `kh backup prune` keeps \
             for it",
            base.name
        ));
    }
    let begun = Begun::default();
    let steps: Vec<Box<dyn Step>> = vec![Box::new(BackUp(what.clone(), begun.clone())), Box::new(Enter(what, begun))];
    Ok(Plan { operation: format!("{} backup {name}", kind), steps, will_not })
}

/// Nothing that is built on a damaged backup can be restored.
async fn refuse_damage(store: &Store<'_>, base: Option<&Backup>) -> Result<()> {
    let Some(base) = base else { return Ok(()) };
    let refusal = |problem| {
        Refusal::new("damaged-base", format!("{} would be the base, and it is damaged: {problem}", base.name))
            .with_fix("Make a full backup")
    };
    let refusals: Vec<_> = damage(store, base).await?.into_iter().map(refusal).collect();
    if refusals.is_empty() { Ok(()) } else { Err(Error::Refused(refusals)) }
}

#[derive(Clone)]
struct What {
    cluster: String,
    place: Place,
    name: String,
    kind: Kind,
    base: Option<Backup>,
    shards: Vec<String>,
}

impl What {
    fn folder(&self, shard: &str, attempt: u32) -> String {
        format!("{}/{shard}/{attempt}", self.name)
    }

    /// What this shard is built on. A shard that is newer than the base has nothing, and gets a full
    /// backup.
    fn base_of(&self, shard: &str) -> Option<(&Backup, &Shard)> {
        let base = self.base.as_ref()?;
        Some((base, base.shard(shard)?))
    }

    /// The jobs for this shard, and where they run or ran.
    async fn jobs(&self, cx: &OpCx, shard: &str) -> Result<Vec<(Node, Job)>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let nodes: Vec<_> = running(&topology).into_iter().filter(|n| n.shard.as_deref() == Some(shard)).collect();
        let prefix = format!("{}{shard}:", ids(&self.cluster, &self.name));
        let mut found = Vec::new();
        for (node, answer) in jobs_on(cx, &nodes, &prefix).await {
            // One that cannot be asked may still write into its own folder, which hurts nobody.
            let jobs = answer.unwrap_or_default().into_iter().filter(|job| job.id.starts_with(&prefix));
            found.extend(jobs.map(|job| (node.clone(), job)));
        }
        Ok(found)
    }

    /// The newest attempt that is complete and built on the right base.
    async fn finished(&self, store: &Store<'_>, shard: &str) -> Result<Option<(u32, Checked)>> {
        let attempts = store.attempts(&self.name, shard).await?;
        for attempt in attempts.iter().rev().filter(|attempt| attempt.complete) {
            let checked = store.check(&self.folder(shard, attempt.number)).await?;
            let base = self.base_of(shard).map_or("", |(_, base)| base.uuid.as_str());
            if checked.problems().is_empty() && checked.base_uuid == base {
                return Ok(Some((attempt.number, checked)));
            }
        }
        Ok(None)
    }
}

/// The rule of [`BackUp::choose`].
const NO_REPLICA: &str = "no-healthy-replica";

/// The folders that this process has begun to fill, with what they cannot have, one sentence each.
type Begun = Arc<Mutex<BTreeMap<String, Vec<String>>>>;

/// Runs `BACKUP` on one server of each shard.
struct BackUp(What, Begun);

impl BackUp {
    /// The server that is to do it, or why there is none.
    async fn choose(&self, cx: &OpCx, shard: &str) -> Result<Node> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let nodes: Vec<_> = running(&topology).into_iter().filter(|n| n.shard.as_deref() == Some(shard)).collect();
        let reports = look(cx, &nodes).await;
        let (mut why, mut behind) = (Vec::new(), None);
        for (node, report) in nodes.into_iter().zip(&reports) {
            let peers: Vec<_> = reports.iter().filter(|peer| peer.node.id != node.id).collect();
            let mut unfit = unready_but(report, &peers, |_| true);
            if let Some(facts) = report.facts() {
                if facts.version().is_none_or(|version| version < OLDEST_SUPPORTED) {
                    let (major, minor) = OLDEST_SUPPORTED;
                    unfit.push(format!("ClickHouse {} is older than {major}.{minor}", facts.server.version));
                }
                let listed = facts.clusters.iter().filter(|m| m.cluster == cx.clickhouse_cluster);
                let listed = listed.map(|m| m.shard_num).collect::<BTreeSet<_>>().len();
                if listed > self.0.shards.len() {
                    let reason =
                        format!("{} knows {listed} shards, but only {} have a machine", node.name, self.0.shards.len());
                    return Err(Refusal::new("shard-missing", reason)
                        .with_fix("Bring the missing shard back, or remove it from the cluster")
                        .into());
                }
            }
            match jobs(cx, node, "").await {
                Ok(jobs) => unfit.extend(jobs.iter().find(|job| job.runs()).map(|j| format!("{} still runs", j.id))),
                Err(error) => unfit.push(brief(error)),
            }
            if !unfit.is_empty() {
                why.push(format!("{}: {}", node.name, unfit.join("; ")));
            } else if unready(report, &peers).is_empty() {
                return Ok(node.clone());
            } else {
                behind.get_or_insert(node);
            }
        }
        // It catches up before the backup, which takes longer. That is no reason to have none while the
        // other servers are down.
        if let Some(node) = behind {
            return Ok(node.clone());
        }
        let why = if why.is_empty() { "no machine runs".to_owned() } else { why.join(". ") };
        Err(Refusal::new(NO_REPLICA, format!("shard {shard} has no server that can make a backup. {why}"))
            .with_fix("Repair one of them first")
            .into())
    }

    /// As [`Self::choose`]. A server that has just died may have had a Keeper beside it, and then the others are
    /// without one until they have found the next.
    async fn choose_soon(&self, cx: &OpCx, shard: &str) -> Result<Node> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match self.choose(cx, shard).await {
                Err(Error::Refused(why)) if why[0].rule == NO_REPLICA && Instant::now() < deadline => {
                    let message = format!("looking again for a minute, because {}", why[0].reason);
                    cx.events.emit(Event::StepProgress { step: self.id().to_owned(), message });
                    sleep(Duration::from_secs(5)).await;
                }
                chosen => return chosen,
            }
        }
    }

    /// `notes` say what no backup that begins now can have.
    async fn one_shard(&self, cx: &OpCx, shard: &str, notes: &[String]) -> Result<()> {
        for _ in 0..TRIES {
            // The servers are asked before the bucket. The other way round, a backup that ends in between
            // would be neither running nor finished, and be made again.
            let jobs = self.0.jobs(cx, shard).await?;
            let store = Store::open(cx, &self.0.place).await?;
            if self.0.finished(&store, shard).await?.is_some() {
                return Ok(());
            }
            let used = jobs.iter().map(|(_, job)| job.number()).max().unwrap_or(0);
            let (node, id) = match jobs.into_iter().rfind(|(_, job)| job.runs()) {
                Some((node, job)) => (node, job.id),
                None => {
                    let node = self.choose_soon(cx, shard).await?;
                    despite_keeper_loss(|| prepare(cx, &node)).await?;
                    let in_bucket = store.attempts(&self.0.name, shard).await?;
                    let number = in_bucket.iter().map(|a| a.number).fold(used, u32::max) + 1;
                    let id = format!("{}{shard}:{number}", ids(&self.0.cluster, &self.0.name));
                    let folder = self.0.folder(shard, number);
                    self.1.lock().await.insert(folder.clone(), notes.to_vec());
                    self.start(cx, &node, &id, &folder, shard).await?;
                    (node, id)
                }
            };
            let ended = follow(cx, self.id(), &node, &id).await?;
            // The bucket decides. A backup counts as failed when only its lock could not be deleted.
            let store = Store::open(cx, &self.0.place).await?;
            if self.0.finished(&store, shard).await?.is_some() {
                return Ok(());
            }
            match ended {
                Ended::Vanished => {
                    let message =
                        format!("{} was restarted during the backup, so shard {shard} begins again", node.name);
                    cx.events.emit(Event::Warning { message });
                }
                Ended::Badly(why) => {
                    return Err(failed(&node, &format!("the backup of shard {shard} failed"), &why));
                }
                Ended::Well => {
                    let message = format!(
                        "it calls the backup of shard {shard} complete, but the bucket does not have all of it"
                    );
                    return Err(Error::Sql { node: node.name, code: None, message });
                }
            }
        }
        Err(Error::NotFound(format!("a server that stays up for the whole backup of shard {shard}")))
    }

    /// A name is never older than that of the newest backup. When the clock is behind that one, the name
    /// stands for a moment that has not come yet, and nobody has flushed what will be written until then.
    async fn named_too_late(&self, cx: &OpCx) -> Result<Vec<String>> {
        let via = Store::open(cx, &self.0.place).await?.via;
        let now = clock(cx, &via).await?;
        let is_late = parse_name(&self.0.name).is_some_and(|(named, _)| named > now);
        let note =
            || format!("it was begun at {now} by the clock of {}, so rows written after that may be missing", via.name);
        Ok(is_late.then(note).into_iter().collect())
    }

    async fn start(&self, cx: &OpCx, node: &Node, id: &str, folder: &str, shard: &str) -> Result<()> {
        let mut items: Vec<_> =
            databases(cx, node).await?.saved.iter().map(|d| format!("DATABASE {}", ident(d))).collect();
        for name in special(cx, node).await? {
            if name != "named_collections" || may_read_collections(cx, node).await? {
                items.push(format!("TABLE system.{}", ident(&name)));
            }
        }
        let base = self.0.base_of(shard).map(|(backup, shard)| backup.folder(shard));
        let statement = Statement {
            sql: format!("BACKUP {} TO", items.join(", ")),
            place: &self.0.place,
            folder,
            base: base.as_deref(),
            settings: vec![],
        };
        start(cx, node, id, statement).await
    }
}

pub(super) struct Databases {
    pub saved: Vec<String>,
    /// With their engine.
    pub left_out: Vec<(String, String)>,
}

/// ClickHouse refuses the whole backup when it holds a database that only shows tables of another
/// system.
pub(super) async fn databases(cx: &OpCx, node: &Node) -> Result<Databases> {
    #[derive(Deserialize)]
    struct Database {
        name: String,
        engine: String,
    }
    let rows = cx.sql.query(node, &Query::new(DATABASES)).await?.decode::<Database>()?;
    let mut databases = Databases { saved: vec![], left_out: vec![] };
    for Database { name, engine } in rows {
        if ["Atomic", "Replicated", "Ordinary", "Memory", "Lazy"].contains(&engine.as_str()) {
            databases.saved.push(name);
        } else {
            databases.left_out.push((name, engine));
        }
    }
    Ok(databases)
}

async fn special(cx: &OpCx, node: &Node) -> Result<Vec<String>> {
    #[derive(Deserialize)]
    struct Special {
        name: String,
    }
    let rows = cx.sql.query(node, &Query::new(SPECIAL)).await?.decode::<Special>()?;
    Ok(rows.into_iter().map(|row| row.name).collect())
}

async fn may_read_collections(cx: &OpCx, node: &Node) -> Result<bool> {
    Ok(cx.sql.query(node, &Query::new(MAY_READ_COLLECTIONS)).await?.rows == [[serde_json::json!(1)]])
}

/// Bring onto this server everything that its shard has accepted, in a form that `BACKUP` saves.
async fn prepare(cx: &OpCx, node: &Node) -> Result<()> {
    #[derive(Deserialize)]
    struct Patched {
        database: String,
        table: String,
    }
    // `BACKUP` takes the parts that are here and does not ask the other replicas.
    let replicas = system::replicas(cx.sql.as_ref(), node).await?;
    let sync = |replica: &system::Replica| {
        let statement = format!("SYSTEM SYNC REPLICA {} LIGHTWEIGHT", table(&replica.database, &replica.table));
        let query = Query::new(statement).setting("receive_timeout", PATIENCE.as_secs()).with_timeout(PATIENCE);
        let query = without_limit(query);
        async move { cx.sql.execute(node, &query).await }
    };
    let mut syncing = stream::iter(replicas.iter().map(sync)).buffer_unordered(8);
    let sync_all = async {
        while let Some(synced) = syncing.next().await {
            synced?;
        }
        Ok::<_, Error>(())
    };
    tokio::select! {
        synced = sync_all => synced?,
        refusal = gone(cx, node) => return Err(refusal.into()),
    }

    mutations(cx, node).await?;
    let patched = cx.sql.query(node, &Query::new(PATCHES)).await?.decode::<Patched>()?;
    for Patched { database, table: name } in patched {
        let statement = format!("ALTER TABLE {} APPLY PATCHES", table(&database, &name));
        let query = Query::new(statement).setting("mutations_sync", 1).with_timeout(PATIENCE);
        cx.sql.execute(node, &without_limit(query)).await?;
    }
    Ok(())
}

/// Ends when the server has waited too long for parts that no running server has.
async fn gone(cx: &OpCx, node: &Node) -> Refusal {
    #[derive(Deserialize)]
    struct Gone {
        database: String,
        table: String,
    }
    let mut since = None;
    loop {
        sleep(Duration::from_secs(15)).await;
        // A server that does not answer fails the synchronization too.
        let Ok(rows) = cx.sql.query(node, &Query::new(GONE)).await else { continue };
        let Ok(gone) = rows.decode::<Gone>() else { continue };
        if gone.is_empty() {
            since = None;
            continue;
        }
        let tables: Vec<_> = gone.iter().map(|t| format!("{}.{}", t.database, t.table)).collect();
        let reason = format!("{} waits for parts of {} that no running server has", node.name, few(&tables));
        let Some(since) = since else {
            let minutes = REBOOT.as_secs() / 60;
            let message = format!("{reason}. The backup gives their machine {minutes} minutes to come back");
            cx.events.emit(Event::Warning { message });
            since = Some(Instant::now());
            continue;
        };
        if since.elapsed() >= REBOOT {
            return Refusal::new("parts-missing", reason)
                .with_fix("Start the machine that has them. If it is lost, run `kh node replace` first");
        }
    }
}

/// Wait for the mutations that run now. A backup would have the rows as they were before, and nothing
/// would change them after a restore.
async fn mutations(cx: &OpCx, node: &Node) -> Result<()> {
    let first = system::unfinished_mutations(cx.sql.as_ref(), node).await?;
    let first: BTreeSet<_> = first.into_iter().map(|m| (m.database, m.table, m.mutation_id)).collect();
    let deadline = Instant::now() + PATIENCE;
    while !first.is_empty() {
        let mut left = system::unfinished_mutations(cx.sql.as_ref(), node).await?;
        left.retain(|m| first.contains(&(m.database.clone(), m.table.clone(), m.mutation_id.clone())));
        let Some(next) = left.iter().find(|m| !m.latest_fail_reason.is_empty()).or(left.first()) else { break };
        let what = format!("`{}` on {}.{}", statement(&next.command), next.database, next.table);
        let why = match Some(&next.latest_fail_reason).filter(|reason| !reason.is_empty()) {
            Some(reason) => format!("fails: {}", brief(reason)),
            None if Instant::now() >= deadline => format!("is not finished after {} minutes", PATIENCE.as_secs() / 60),
            None => {
                sleep(Duration::from_secs(5)).await;
                continue;
            }
        };
        return Err(Refusal::new("mutation-unfinished", format!("the mutation {what} on {} {why}", node.name))
            .with_fix("Let it finish, or stop it with KILL MUTATION, and run the command again")
            .into());
    }
    Ok(())
}

#[async_trait]
impl Step for BackUp {
    fn id(&self) -> &'static str {
        "back-up"
    }

    fn title(&self) -> String {
        let shards = self.0.shards.join(", ");
        let what = match &self.0.base {
            Some(base) => format!("what shard {shards} changed since {}", base.name),
            None => format!("shard {shards} to {}/{}", self.0.place, self.0.name),
        };
        format!(
            "Write out rows that wait on every server (asynchronous inserts, Buffer and Distributed tables), apply \
             lightweight updates, and back up {what}"
        )
    }

    /// It adds nothing to the tables that they would not get by themselves, but sooner.
    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(7 * 24 * 3600)
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let store = Store::open(cx, &self.0.place).await?;
        let mut refusals = Vec::new();
        let mut done = true;
        for shard in &self.0.shards {
            let runs = self.0.jobs(cx, shard).await?.iter().any(|(_, job)| job.runs());
            if self.0.finished(&store, shard).await?.is_some() {
                continue;
            }
            done = false;
            if runs {
                continue;
            }
            match self.choose(cx, shard).await {
                Ok(_) => {}
                Err(Error::Refused(why)) => refusals.extend(why),
                Err(error) => return Err(error),
            }
        }
        Ok(match (done, refusals.is_empty()) {
            (true, _) => StepState::Done,
            (_, true) => StepState::Ready,
            _ => StepState::Blocked(refusals),
        })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let mut notes = self.named_too_late(cx).await?;
        notes.extend(flush(cx).await?);
        // One that fails does not keep the others from ending: the next run needs only what is missing.
        join_all(self.0.shards.iter().map(|shard| self.one_shard(cx, shard, &notes))).await.into_iter().collect()
    }
}

/// Writes the entry into the catalogue. Until then there is no backup.
struct Enter(What, Begun);

impl Enter {
    async fn entry(&self, cx: &OpCx, store: &Store<'_>) -> Result<Backup> {
        let What { cluster, name, kind, base, shards, .. } = &self.0;
        let mut backup = Backup::new(name, cluster, *kind, clock(cx, &store.via).await?);
        backup.base = base.as_ref().map(|base| base.name.clone());
        let (mut makers, mut notes) = (BTreeMap::new(), Vec::new());
        for shard in shards {
            let (attempt, checked) = self
                .0
                .finished(store, shard)
                .await?
                .ok_or_else(|| Error::NotFound(format!("a complete backup of shard {shard} in {name}")))?;
            match self.1.lock().await.get(&self.0.folder(shard, attempt)) {
                Some(known) => notes.extend(known.iter().cloned()),
                None => notes.push(
                    "another run of kh began this backup, so rows that waited on a server then may not be in it".into(),
                ),
            }
            let made = self.0.jobs(cx, shard).await?.into_iter().find(|(_, job)| job.number() == attempt);
            makers.extend(made.map(|(node, _)| (shard.clone(), node.name)));
            backup.shards.push(Shard {
                shard: shard.clone(),
                attempt,
                uuid: checked.uuid,
                base_uuid: Some(checked.base_uuid).filter(|uuid| !uuid.is_empty()),
                total_bytes: checked.total_bytes,
                stored_bytes: checked.stored_bytes,
            });
        }
        (backup.version, backup.notes) = missing(cx, store, &backup, &makers, notes).await?;
        // It may have been damaged since this backup was begun, which can take hours.
        refuse_damage(store, base.as_ref()).await?;
        Ok(backup)
    }
}

#[async_trait]
impl Step for Enter {
    fn id(&self) -> &'static str {
        "add-to-catalogue"
    }

    fn title(&self) -> String {
        "Check that every object is in the bucket, and add the backup to the catalogue".into()
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        120 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let catalogue = Store::open(cx, &self.0.place).await?.catalogue().await?;
        Ok(if catalogue.get(&self.0.name).is_some() { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let store = Store::open(cx, &self.0.place).await?;
        let backup = self.entry(cx, &store).await?;
        if let Err(error) = store.add(&backup).await {
            // Only the answer may be lost, and then the next run would make another backup.
            if store.catalogue().await?.get(&backup.name).is_none() {
                return Err(error);
            }
        }
        for note in &backup.notes {
            cx.events.emit(Event::Warning { message: note.clone() });
        }
        let message = format!("{} is complete, {}", backup.name, size(backup.stored_bytes()));
        cx.events.emit(Event::StepProgress { step: self.id().to_owned(), message });
        Ok(())
    }
}
