//! `kh backup restore`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::{join_all, try_join_all};
use keephouse_core::event::Event;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState};
use keephouse_core::sql::{Query, ident, literal};
use keephouse_core::text::few;
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Role, Topology};
use keephouse_schema::{Inventory, Key, Kind, Secrets, lost_parts};
use keephouse_server::system;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::catalogue::{Backup, Shard};
use super::job::{Ended, Job, Statement, follow, jobs, start, without_limit};
use super::missing::{owner, table, version};
use super::place::Place;
use super::store::{Item, PERMISSION, Store, failed, running};
use super::verify::damage;
use crate::begin::OperationId;
use crate::observe::replica_path;
use crate::steps::{CheckFit, CopySchema, Mark, Target, WaitComplete, refusals_of};

/// Copying takes as long as the data needs over the network.
const COPY: Duration = Duration::from_secs(7 * 24 * 3600);

/// What [`restore`] puts back, and into what.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Wanted {
    /// Database and name of single tables. Empty means everything, with users, rights and functions.
    pub tables: Vec<(String, String)>,
    /// Add the rows to tables that have some already. Rows that are in both are there twice then.
    pub into_tables_with_rows: bool,
}

impl Wanted {
    /// The subject for [`crate::begin::begin`]. A second run that wants other tables is another operation, and has to
    /// wait until the first is finished. Whether rows may be added can be decided in between: the first run may have
    /// ended because of that question.
    #[must_use]
    pub fn subject(&self, backup: &str) -> String {
        if self.tables.is_empty() {
            return backup.to_owned();
        }
        // The names of tables may be too long for a tag.
        let hash = Sha256::digest(format!("{:?}", self.tables));
        format!("{backup} {:02x}{:02x}{:02x}{:02x}", hash[0], hash[1], hash[2], hash[3])
    }
}

/// Put a backup back into a cluster with the same shards.
///
/// `topology` and `operation` come from [`crate::begin::begin`] with [`Wanted::subject`], or from
/// [`crate::begin::preview`] to show the plan first.
///
/// # Errors
/// [`Error::Refused`] when the backup is damaged, does not fit the cluster, or lacks one of the tables.
pub async fn restore(
    cx: &OpCx,
    topology: &Topology,
    operation: &OperationId,
    place: &Place,
    name: &str,
    wanted: &Wanted,
) -> Result<Plan> {
    let store = Store::open(cx, place).await?;
    let backup = store.backup(name).await?;
    let base = match &backup.base {
        Some(base) => Some(store.backup(base).await?),
        None => None,
    };
    let servers = fit(topology, &backup)?;
    let mut shards = Vec::new();
    for (shard, nodes) in backup.shards.iter().zip(&servers) {
        let mut items = store.contents(&backup.folder(shard)).await?;
        if !wanted.tables.is_empty() {
            items.retain(|i| wanted.tables.contains(&(i.database.clone(), i.name.clone())));
        }
        shards.push(Part { shard: shard.clone(), on: nodes[0].clone(), items });
    }
    let has = |table: &&(String, String)| shards.iter().all(|s| s.items.iter().any(|i| i.is(table)));
    let lacks: Vec<_> = wanted.tables.iter().filter(|table| !has(table)).map(|(d, t)| format!("{d}.{t}")).collect();
    if !lacks.is_empty() {
        return Err(
            Refusal::new("not-in-backup", format!("{name} does not have {} in every shard", lacks.join(", "))).into()
        );
    }
    let what = What {
        place: place.clone(),
        base,
        backup,
        shards,
        servers: servers.iter().flatten().map(|n| (*n).clone()).collect(),
        wanted: wanted.clone(),
        operation: operation.clone(),
    };

    let mut steps: Vec<Box<dyn Step>> =
        vec![Box::new(Check(what.clone())), Box::new(CheckFit::all(operation)), Box::new(CheckEmpty(what.clone()))];
    let targets: Vec<_> = what.servers.iter().map(Target::of).collect();
    steps.extend(targets.iter().map(|t| Box::new(Mark::working(t.clone(), operation)) as Box<dyn Step>));
    if wanted.tables.is_empty() {
        steps.push(Box::new(Restore::new(&what, Stage::Users)));
    }
    steps.push(Box::new(Restore::new(&what, Stage::Tables)));
    let mut others = Vec::new();
    for nodes in &servers {
        others.extend(nodes[1..].iter().map(|node| (nodes[0], *node)));
    }
    if !others.is_empty() {
        steps.push(Box::new(Restore::new(&what, Stage::Secrets)));
    }
    for (first, node) in &others {
        steps.push(Box::new(CopySchema::new(first, Target::of(node))));
    }
    steps.push(Box::new(Restore::new(&what, Stage::Rows)));
    for (first, node) in others {
        let lost = lost_parts(cx.sql.as_ref(), first).await?;
        steps.push(Box::new(WaitComplete::new(Target::of(node), lost, COPY)));
    }
    steps.push(Box::new(Refresh { what: what.clone(), is_done: AtomicBool::new(false) }));
    steps.extend(targets.into_iter().map(|t| Box::new(Mark::finished(t)) as Box<dyn Step>));
    Ok(Plan { operation: format!("restore {name}"), steps, will_not: will_not(wanted) })
}

fn will_not(wanted: &Wanted) -> Vec<String> {
    let mut will_not = vec![
        "Keep clients away. They see tables that are empty or half full until it has finished".to_owned(),
        "Hold back tables that work by themselves, such as Kafka tables, which start as soon as they are there".into(),
        "Wait for refreshable views. They start at once too, and are computed anew at the end".into(),
        "Check every byte of the backup first".into(),
        "Change or delete tables that are there already, also when the backup does not have them".into(),
        "Put the rows of a table that is not replicated on more than one server of each shard".into(),
    ];
    if wanted.tables.is_empty() {
        will_not.push("Change users, roles and functions that exist already".into());
    } else {
        will_not.push("Restore users, rights and functions, because single tables were asked for".into());
    }
    if wanted.into_tables_with_rows {
        will_not.push("Look for rows that are there already. Those that are also in the backup get doubled".into());
    }
    will_not
}

/// The servers for each shard of the backup, in its order.
fn fit<'a>(topology: &'a Topology, backup: &Backup) -> Result<Vec<Vec<&'a Node>>> {
    let there: Vec<_> = topology.shards().into_keys().collect();
    let saved: BTreeSet<_> = backup.shards.iter().map(|s| s.shard.as_str()).collect();
    if there != saved.iter().copied().collect::<Vec<_>>() {
        let reason = format!(
            "the backup has shard {}, and the cluster has shard {}",
            saved.into_iter().collect::<Vec<_>>().join(", "),
            there.join(", ")
        );
        return Err(Refusal::new("shards-differ", reason)
            .with_fix("Restore into a cluster that has the same shards, by number and name")
            .into());
    }
    let servers = running(topology);
    let of = |shard: &Shard| {
        let nodes: Vec<_> = servers.iter().copied().filter(|n| n.shard.as_ref() == Some(&shard.shard)).collect();
        let none = || Refusal::new("shard-down", format!("no machine of shard {} runs", shard.shard)).into();
        if nodes.is_empty() { Err(none()) } else { Ok(nodes) }
    };
    backup.shards.iter().map(of).collect()
}

impl Item {
    fn is(&self, (database, name): &(String, String)) -> bool {
        self.database == *database && self.name == *name
    }

    fn key(&self) -> (String, String) {
        (self.database.clone(), self.name.clone())
    }

    fn sql(&self) -> String {
        table(&self.database, &self.name)
    }
}

/// One shard of the backup, and the server that reads it.
#[derive(Clone)]
struct Part {
    shard: Shard,
    on: Node,
    /// What is to be restored of it.
    items: Vec<Item>,
}

#[derive(Clone)]
struct What {
    place: Place,
    backup: Backup,
    base: Option<Backup>,
    shards: Vec<Part>,
    servers: Vec<Node>,
    wanted: Wanted,
    operation: OperationId,
}

impl What {
    /// How the ids of all its jobs begin.
    fn prefix(&self) -> String {
        format!("keephouse:restore:{}:", self.operation.as_str().rsplit(':').next().unwrap_or_default())
    }

    /// How the ids of the jobs begin that make the tables of a shard.
    fn tables_prefix(&self, part: &Part) -> String {
        format!("{}{}:{}:", self.prefix(), Stage::Tables.id(), part.shard.shard)
    }

    /// Whether an earlier run has restored the tables of this shard. Only then the rows in them may be its own. The
    /// marks on the machines do not tell: they come before, and the last thing that a run does is to take them away.
    async fn has_tables(&self, cx: &OpCx, part: &Part) -> Result<bool> {
        let prefix = self.tables_prefix(part);
        for server in self.of_shard(part) {
            if jobs(cx, server, &prefix).await?.iter().any(|job| job.id.starts_with(&prefix) && job.is_done()) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A server that took part and does not run now. It may have rows of the backup that no other server has yet, and
    /// jobs that nobody hears of. Another server would restore the same rows once more.
    fn away(&self, topology: &Topology) -> Vec<Refusal> {
        let is_away = |n: &&Node| self.operation.owns(n) && n.has_role(Role::Server) && n.state != NodeState::Running;
        let refusal = |node: &Node| {
            let name = &node.name;
            let reason = format!(
                "{name} is part of this restore, and its machine does not run. It may have rows of the backup that no \
                 other server has yet"
            );
            Refusal::new("server-away", reason).with_fix(format!(
                "Start machine {}, then run the command again. If it is lost, give the restore up with `kh abandon`, \
                 remove {name}, drop the tables that were restored, and restore them again",
                node.id
            ))
        };
        topology.live().filter(is_away).map(refusal).collect()
    }

    fn of_shard<'a>(&'a self, part: &'a Part) -> impl Iterator<Item = &'a Node> {
        self.servers.iter().filter(|n| n.shard.as_ref() == Some(&part.shard.shard))
    }

    /// Tables whose rows replicate to all shards. Each shard has saved all of them, and only the first
    /// one puts them back.
    async fn loaded_elsewhere(&self, cx: &OpCx, part: &Part) -> Result<BTreeSet<(String, String)>> {
        let own = system::replicas(cx.sql.as_ref(), &part.on).await?;
        let mut own: BTreeMap<_, _> = own.into_iter().map(|r| (r.zookeeper_path, (r.database, r.table))).collect();
        let mut elsewhere = BTreeSet::new();
        for before in self.shards.iter().take_while(|p| p.shard.shard != part.shard.shard) {
            for replica in system::replicas(cx.sql.as_ref(), &before.on).await? {
                elsewhere.extend(own.remove(&replica.zookeeper_path));
            }
        }
        Ok(elsewhere)
    }
}

/// The tables of one server.
struct There {
    /// Every table and view, also those that [`Restore::closed`] is about to attach.
    names: BTreeSet<(String, String)>,
    /// Those that nobody can look into, because they are detached.
    detached: Vec<(String, String)>,
    /// Those that keep rows here. A materialized view counts as the table with its rows.
    kept: BTreeMap<(String, String), Kept>,
}

#[derive(Default)]
struct Kept {
    /// Why it counts as a table with rows.
    rows: Option<&'static str>,
    /// ClickHouse does not take it for empty, although it may have no row. After `TRUNCATE` for example.
    has_parts: bool,
}

/// Tables for which another replica has parts in Keeper that this server has not. `tables` has the folder of each
/// replica in Keeper with its table.
pub(super) const ELSEWHERE: &str = "SELECT DISTINCT a.database AS database, a.table AS table
    FROM (
        SELECT path, name FROM system.zookeeper
        WHERE zookeeperName = {keeper:String} AND path IN {folders:Array(String)}
    ) AS z INNER JOIN (
        SELECT t.1 AS folder, t.2 AS database, t.3 AS table
        FROM (SELECT arrayJoin({tables:Array(Tuple(String, String, String))}) AS t)
    ) AS a ON a.folder = z.path
    WHERE (a.database, a.table, z.name) NOT IN (SELECT database, table, name FROM system.parts WHERE active)";

/// See [`ELSEWHERE`]. The parts of a table that was just restored on one server are in its queue on the others, or
/// not even there. For ClickHouse, and for whoever counts its rows, it is empty until then.
async fn elsewhere(cx: &OpCx, server: &Node, replicas: &[&system::Replica]) -> Result<BTreeSet<(String, String)>> {
    #[derive(Deserialize)]
    struct Found {
        database: String,
        table: String,
    }
    let mut by_keeper: BTreeMap<&str, Vec<(String, &system::Replica)>> = BTreeMap::new();
    for replica in replicas {
        for name in replica.replica_is_active.keys().filter(|name| **name != replica.replica_name) {
            let folder = format!("{}/parts", replica_path(&replica.zookeeper_path, name));
            by_keeper.entry(&replica.zookeeper_name).or_default().push((folder, replica));
        }
    }
    let mut found = BTreeSet::new();
    for (keeper, folders) in by_keeper {
        // A server takes parameters of limited length.
        for folders in folders.chunks(100) {
            let list: Vec<_> = folders.iter().map(|(folder, _)| literal(folder)).collect();
            let of = |(folder, r): &(String, &system::Replica)| {
                format!("({}, {}, {})", literal(folder), literal(&r.database), literal(&r.table))
            };
            let query = Query::new(ELSEWHERE)
                .param("keeper", keeper)
                .param("folders", format!("[{}]", list.join(", ")))
                .param("tables", format!("[{}]", folders.iter().map(of).collect::<Vec<_>>().join(", ")));
            let rows = cx.sql.query(server, &query).await?.decode::<Found>()?;
            found.extend(rows.into_iter().map(|row| (row.database, row.table)));
        }
    }
    Ok(found)
}

impl There {
    async fn on(cx: &OpCx, server: &Node) -> Result<Self> {
        let tables = system::tables(cx.sql.as_ref(), server).await?;
        let replicas = system::replicas(cx.sql.as_ref(), server).await?;
        let replicas: BTreeMap<_, _> = replicas.iter().map(|r| ((r.database.as_str(), r.table.as_str()), r)).collect();
        let elsewhere = elsewhere(cx, server, &replicas.values().copied().collect::<Vec<_>>()).await?;
        let mut kept: BTreeMap<_, Kept> = BTreeMap::new();
        for t in tables.iter().filter(|t| t.has_own_data) {
            let replica = replicas.get(&(t.database.as_str(), t.name.as_str()));
            let rows = if t.rows != Some(0) && t.bytes != Some(0) {
                Some("has rows")
            } else if replica.is_some_and(|r| r.total_replicas == 0) {
                Some("cannot ask Keeper whether other replicas have rows")
            } else if replica.is_some_and(|r| r.inserts_in_queue > 0)
                || elsewhere.contains(&(t.database.clone(), t.name.clone()))
            {
                Some("waits for rows that another replica has")
            } else {
                None
            };
            let of_all = kept.entry((t.database.clone(), owner(&tables, t).to_owned())).or_default();
            of_all.rows = of_all.rows.or(rows);
            of_all.has_parts |= rows.is_some() || t.bytes != Some(0);
        }
        let mut names: BTreeSet<_> = tables.iter().map(|t| (t.database.clone(), t.name.clone())).collect();
        let all_detached = all_detached(cx, server).await?;
        names.extend(all_detached.iter().filter(|(_, comes_back)| *comes_back).map(|(key, _)| key.clone()));
        let detached = all_detached.into_iter().map(|(key, _)| key).collect();
        Ok(Self { names, detached, kept })
    }

    /// Why this counts as a table with rows.
    fn rows(&self, item: &Item) -> Option<&'static str> {
        self.kept.get(&item.key())?.rows
    }

    /// It has nothing of what the backup has.
    fn lacks(&self, item: &Item) -> bool {
        !self.names.contains(&item.key())
            || item.has_data && self.kept.get(&item.key()).is_some_and(|kept| kept.rows.is_none())
    }

    /// ClickHouse refuses to restore into it, unless it is told that this is all right.
    fn is_occupied(&self, item: &Item) -> bool {
        item.has_data && self.kept.get(&item.key()).is_some_and(|kept| kept.has_parts)
    }
}

/// Refuses to begin with a backup that is damaged or newer than the cluster.
struct Check(What);

#[async_trait]
impl Step for Check {
    fn id(&self) -> &'static str {
        "check-backup"
    }

    fn title(&self) -> String {
        format!("Check that every object of {} is there", self.0.backup.name)
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let backup = &self.0.backup;
        let mut refusals: Vec<_> = damage(&Store::open(cx, &self.0.place).await?, backup)
            .await?
            .into_iter()
            .map(|problem| Refusal::new("damaged-backup", problem).with_fix("Use another backup"))
            .collect();
        let missing_database = self.missing_databases(cx).await?;
        refusals.extend(missing_database.into_iter().map(|(node, database)| {
            Refusal::new("no-database", format!("{node} has no database {database}"))
                .with_fix(format!("Create it first with CREATE DATABASE {} ON CLUSTER", ident(&database)))
        }));
        for server in &self.0.servers {
            let runs = system::server(cx.sql.as_ref(), server).await?.version;
            if version(&runs).iter().take(2).lt(version(&backup.version).iter().take(2)) {
                let reason =
                    format!("{} runs ClickHouse {runs}, and the backup is from {}", server.name, backup.version);
                refusals.push(
                    Refusal::new("older-server", reason)
                        .with_fix("Upgrade the cluster first; an older version may not read the data of a newer one"),
                );
            }
        }
        Ok(if refusals.is_empty() { StepState::Done } else { StepState::Blocked(refusals) })
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        Ok(())
    }
}

impl Check {
    /// `RESTORE TABLE` does not create the database.
    async fn missing_databases(&self, cx: &OpCx) -> Result<BTreeSet<(String, String)>> {
        let mut missing = BTreeSet::new();
        if self.0.wanted.tables.is_empty() {
            return Ok(missing);
        }
        for server in &self.0.servers {
            let there = super::create::databases(cx, server).await?;
            for (database, _) in &self.0.wanted.tables {
                if !there.saved.contains(database) {
                    missing.insert((server.name.clone(), database.clone()));
                }
            }
        }
        Ok(missing)
    }
}

/// Refuses to write into tables that have rows. Once the tables of a shard are restored, they may be its own.
struct CheckEmpty(What);

#[async_trait]
impl Step for CheckEmpty {
    fn id(&self) -> &'static str {
        "check-empty"
    }

    fn title(&self) -> String {
        if self.0.wanted.into_tables_with_rows {
            "Allow tables that have rows".into()
        } else {
            "Check that the tables to restore are empty or not there".into()
        }
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let away = self.0.away(&cx.cloud.topology(&cx.cluster).await?);
        if !away.is_empty() {
            return Ok(StepState::Blocked(away));
        }
        let mut refusals = Vec::new();
        for part in &self.0.shards {
            if self.0.has_tables(cx, part).await? {
                continue;
            }
            for server in self.0.of_shard(part) {
                let there = There::on(cx, server).await?;
                for item in &part.items {
                    if there.detached.contains(&item.key()) {
                        refusals.push(table_detached(item, server));
                    } else if let Some(rows) = there.rows(item).filter(|_| !self.0.wanted.into_tables_with_rows) {
                        refusals.push(table_has_rows(&format!(
                            "{}.{} {rows} on {}",
                            item.database, item.name, server.name
                        )));
                    }
                }
            }
        }
        Ok(if refusals.is_empty() { StepState::Done } else { StepState::Blocked(refusals) })
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        Ok(())
    }
}

fn table_has_rows(what: &str) -> Refusal {
    Refusal::new("table-has-rows", what).with_fix(
        "Drop or rename the table, restore only other tables, or say that rows may be added to it with \
         --into-tables-with-rows",
    )
}

/// `RESTORE` fails over it, and nobody sees its rows as long as it is.
fn table_detached(item: &Item, server: &Node) -> Refusal {
    let reason = format!("{}.{} is detached on {}, and nobody can see its rows", item.database, item.name, server.name);
    Refusal::new("table-detached", reason).with_fix(format!(
        "Run ATTACH TABLE {} on {} to see what is in it. Drop or rename it if it is not needed",
        item.sql(),
        server.name
    ))
}

/// Which of the tables that a restore makes were there before. Whatever is in the others came after it, or from it.
/// The file is in memory, and without it nobody can tell.
const BEFORE: &str = "/run/keephouse/restore.tables-before";
pub(super) const BEFORE_LABEL: &str = "look which tables were there before the restore";

#[derive(Serialize, Deserialize)]
struct Before {
    operation: String,
    tables: BTreeSet<(String, String)>,
}

/// Users come before tables, because views may run as one of them, and row policies have to be there
/// before the rows. `BACKUP` keeps them like the rows of a table, so a restore without rows has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Users,
    Tables,
    /// Tables with a password, on the other replicas. All others are copied from the first one. But a
    /// server does not show a password, unless it is configured to, and nobody else should see it.
    Secrets,
    Rows,
}

/// Runs `RESTORE`. Not `ON CLUSTER`: that gives a materialized view with its own rows another hidden
/// table on every replica, and they never replicate.
///
/// Users are restored on every server, because their password hashes must not be in any statement.
/// Tables and rows are restored on one server of each shard.
struct Restore {
    what: What,
    stage: Stage,
    /// Jobs that this process saw end well. Rows may go away right after, when they are too old for
    /// their table, and must not be restored for ever.
    ended: Mutex<BTreeSet<String>>,
}

/// One `RESTORE` on one server.
struct Task<'a> {
    on: &'a Node,
    part: &'a Part,
    /// How the ids of all its attempts begin.
    prefix: String,
}

/// What a `RESTORE` still has to do.
struct Todo {
    /// What stands between `RESTORE` and `FROM`.
    elements: String,
    /// Tables that an earlier one has restored, and that are empty or gone since.
    again: Vec<String>,
}

impl Stage {
    fn id(self) -> &'static str {
        match self {
            Self::Users => "restore-users",
            Self::Tables => "restore-tables",
            Self::Secrets => "restore-secrets",
            Self::Rows => "restore-rows",
        }
    }
}

impl Restore {
    fn new(what: &What, stage: Stage) -> Self {
        Self { what: what.clone(), stage, ended: Mutex::default() }
    }

    fn tasks(&self) -> Vec<Task<'_>> {
        let task = |on, part, of: &str| Task { on, part, prefix: format!("{}{}:{of}:", self.what.prefix(), self.id()) };
        let of_part = |part| match self.stage {
            Stage::Users => self.what.of_shard(part).map(|server| task(server, part, &server.name)).collect(),
            Stage::Secrets => {
                let others = self.what.of_shard(part).filter(|server| server.id != part.on.id);
                others.map(|server| task(server, part, &server.name)).collect()
            }
            Stage::Tables | Stage::Rows => vec![task(&part.on, part, &part.shard.shard)],
        };
        self.what.shards.iter().flat_map(of_part).collect()
    }

    /// All attempts so far, the newest one last. Every server that could have been used has to answer:
    /// one that is only cut off may still be writing.
    async fn jobs(&self, cx: &OpCx, task: &Task<'_>) -> Result<Vec<(Node, Job)>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let away = self.what.away(&topology);
        if !away.is_empty() {
            return Err(Error::Refused(away));
        }
        let mut nodes = running(&topology);
        match self.stage {
            Stage::Users | Stage::Secrets => nodes.retain(|n| n.id == task.on.id),
            Stage::Tables | Stage::Rows => nodes.retain(|n| n.shard.as_ref() == Some(&task.part.shard.shard)),
        }
        let answers = try_join_all(nodes.into_iter().map(async |node| {
            let jobs = jobs(cx, node, &task.prefix).await?.into_iter().filter(|job| job.id.starts_with(&task.prefix));
            Ok::<_, Error>(jobs.map(|job| (node.clone(), job)).collect::<Vec<_>>())
        }));
        let mut jobs: Vec<_> = answers.await?.into_iter().flatten().collect();
        jobs.sort_by_key(|(_, job)| job.number());
        Ok(jobs)
    }

    /// `None` when there is nothing left to restore.
    async fn todo(&self, cx: &OpCx, task: &Task<'_>, jobs: &[(Node, Job)]) -> Result<Option<Todo>> {
        let list = |items: &[&Item]| items.iter().map(|i| format!("TABLE {}", i.sql())).collect::<Vec<_>>().join(", ");
        let only = |items: &[&Item]| (!items.is_empty()).then(|| Todo { elements: list(items), again: vec![] });
        if self.stage == Stage::Secrets {
            return Ok(only(&self.with_secrets(cx, task).await?));
        }
        let done = jobs.last().filter(|(_, job)| job.is_done());
        if self.stage == Stage::Users {
            let users: Vec<_> = task.part.items.iter().filter(|i| i.database == "system").collect();
            return Ok(only(&users).filter(|_| done.is_none()));
        }
        let shared = match self.stage {
            Stage::Rows => self.what.loaded_elsewhere(cx, task.part).await?,
            _ => BTreeSet::new(),
        };
        let (shared, own): (Vec<_>, Vec<_>) = task.part.items.iter().partition(|i| shared.contains(&i.key()));
        if let Some((node, job)) = done {
            if self.ended.lock().unwrap_or_else(PoisonError::into_inner).contains(&job.id) {
                return Ok(None);
            }
            // Somebody may have emptied tables that were complete, to begin again with those of another
            // shard that were not.
            let there = There::on(cx, node).await?;
            let is_gone = |i: &&Item| match self.stage {
                Stage::Rows => there.lacks(i),
                _ => !there.names.contains(&i.key()),
            };
            let gone: Vec<_> = own.into_iter().filter(|i| i.database != "system").filter(is_gone).collect();
            let names = gone.iter().map(|i| format!("{}.{}", i.database, i.name)).collect();
            return Ok(only(&gone).map(|todo| Todo { again: names, ..todo }));
        }
        if !self.what.wanted.tables.is_empty() {
            return Ok(only(&own));
        }
        let elements = if shared.is_empty() {
            "ALL".into()
        } else {
            let shared: Vec<_> = shared.iter().map(|i| i.sql()).collect();
            format!("ALL EXCEPT TABLES {}", shared.join(", "))
        };
        Ok(Some(Todo { elements, again: vec![] }))
    }

    /// Tables with a password that the first replica has and this one has not.
    async fn with_secrets<'a>(&self, cx: &OpCx, task: &Task<'a>) -> Result<Vec<&'a Item>> {
        let sql = cx.sql.as_ref();
        let first = Inventory::read(sql, &task.part.on, Secrets::Avoid).await?;
        if !first.objects.iter().any(|object| object.hides_secret) {
            return Ok(vec![]);
        }
        let here = Inventory::read(sql, task.on, Secrets::Avoid).await?;
        let waiting = detached(cx, task.on).await?;
        let get = |kind, database: &Option<String>, name: &str| {
            first.get(&Key { kind, database: database.clone(), name: name.to_owned() })
        };
        let secret = first.objects.iter().filter(|object| {
            let Key { kind, database, name } = &object.key;
            let database_engine = get(Kind::Database, &None, database.as_deref().unwrap_or_default());
            // `RESTORE` gives a table another UUID here, so it would be apart from the first one in Keeper.
            // `CopySchema` can make those when it may send the password, and says so otherwise.
            let is_apart = [Some(*object), get(Kind::InnerTable, database, name)]
                .into_iter()
                .flatten()
                .any(|object| object.definition.contains("{uuid}"));
            object.hides_secret
                && (Kind::Table..=Kind::MaterializedView).contains(kind)
                && here.get(&object.key).is_none()
                && !is_apart
                // Such a database brings its own tables.
                && database_engine.is_none_or(|d| d.engine.as_deref() != Some("Replicated"))
        });
        let find = |key: &Key| {
            task.part.items.iter().find(|i| Some(&i.database) == key.database.as_ref() && i.name == key.name)
        };
        Ok(secret.filter_map(|object| find(&object.key)).filter(|i| !waiting.contains(&i.key())).collect())
    }

    /// `RESTORE TABLE` does not create the database, and it needs the same UUID on every replica.
    async fn create_databases(&self, cx: &OpCx, task: &Task<'_>) -> Result<()> {
        let read = |node| Inventory::read(cx.sql.as_ref(), node, Secrets::Avoid);
        let (first, here) = tokio::try_join!(read(&task.part.on), read(task.on))?;
        let databases = first.objects.iter().filter(|o| o.key.kind == Kind::Database && !o.hides_secret);
        for database in databases.filter(|o| here.get(&o.key).is_none()) {
            let create = database.for_another_replica().replacen("CREATE DATABASE", "CREATE DATABASE IF NOT EXISTS", 1);
            let create = Query::new(create).with_timeout(Duration::from_secs(180));
            // Without the mark, the catch-up of migrations could take it for a change made by hand.
            cx.sql.execute(task.on, &create.setting("log_comment", "keephouse:backup")).await?;
        }
        Ok(())
    }

    /// Tables that nobody can use, although they have been restored.
    ///
    /// `RESTORE` runs with the right to use the role of the machine. Since 26.12 a table in S3 that was
    /// made that way refuses everybody who does not have this right, until it is attached again. One that
    /// is detached was left so by a run that ended in between.
    async fn closed(&self, cx: &OpCx, task: &Task<'_>) -> Result<Vec<String>> {
        const IN_S3: [&str; 8] = ["S3", "COSN", "OSS", "GCS", "Iceberg", "DeltaLake", "Hudi", "Paimon"];
        const ACCESS_DENIED: i32 = 497;
        if ![Stage::Tables, Stage::Secrets].contains(&self.stage) {
            return Ok(vec![]);
        }
        let is_restored = |key: &(String, String)| task.part.items.iter().any(|item| item.is(key));
        let mut closed = detached(cx, task.on).await?;
        closed.retain(is_restored);
        for t in system::tables(cx.sql.as_ref(), task.on).await? {
            let key = (t.database, t.name);
            if !IN_S3.iter().any(|name| t.engine.contains(name)) || !is_restored(&key) {
                continue;
            }
            let describe = Query::new(format!("DESCRIBE TABLE {}", table(&key.0, &key.1)));
            match cx.sql.query(task.on, &describe).await {
                Err(Error::Sql { code: Some(ACCESS_DENIED), message, .. }) if message.contains(PERMISSION) => {
                    closed.push(key);
                }
                Err(error @ Error::Sql { code: None, .. }) => return Err(error),
                _ => {}
            }
        }
        Ok(closed.iter().map(|(database, name)| table(database, name)).collect())
    }

    async fn reopen(&self, cx: &OpCx, task: &Task<'_>) -> Result<()> {
        let waiting = detached(cx, task.on).await?;
        for name in self.closed(cx, task).await? {
            if !waiting.iter().any(|(database, waiting)| table(database, waiting) == name) {
                cx.sql.execute(task.on, &Query::new(format!("DETACH TABLE {name} SYNC"))).await?;
            }
            cx.sql.execute(task.on, &Query::new(format!("ATTACH TABLE {name}"))).await?;
        }
        Ok(())
    }

    async fn work(&self, cx: &OpCx, task: &Task<'_>) -> Result<()> {
        let jobs = self.jobs(cx, task).await?;
        let (node, id) = if let Some((node, job)) = jobs.iter().find(|(_, job)| job.runs()) {
            (node.clone(), job.id.clone())
        } else {
            let Some(todo) = self.todo(cx, task, &jobs).await? else { return self.reopen(cx, task).await };
            let mut settings = match self.stage {
                Stage::Users | Stage::Rows => vec![],
                Stage::Tables | Stage::Secrets => vec!["structure_only = 1"],
            };
            if self.stage == Stage::Tables && jobs.is_empty() {
                self.note_before(cx, task).await?;
            }
            if self.stage == Stage::Rows && self.may_have_parts(cx, task, &todo, !jobs.is_empty()).await? {
                settings.push("allow_non_empty_tables = 1");
            }
            if !todo.again.is_empty() {
                let what = few(&todo.again);
                let message =
                    format!("restored before, and empty or gone on {} now, so once more: {what}", task.on.name);
                cx.events.emit(Event::Warning { message });
            }
            if self.stage == Stage::Secrets {
                self.create_databases(cx, task).await?;
            }
            let id = format!("{}{}", task.prefix, jobs.last().map_or(0, |(_, job)| job.number()) + 1);
            self.start(cx, task, &id, &todo, settings).await?;
            (task.on.clone(), id)
        };
        match follow(cx, self.id(), &node, &id).await? {
            Ended::Well => {
                self.ended.lock().unwrap_or_else(PoisonError::into_inner).insert(id);
                self.reopen(cx, task).await
            }
            Ended::Badly(why) => Err(failed(&node, "RESTORE failed", &why)),
            Ended::Vanished => {
                let message = "it was restarted during RESTORE; run the same command again".into();
                Err(Error::Sql { node: node.name, code: None, message })
            }
        }
    }

    /// Right before the first try makes tables.
    async fn note_before(&self, cx: &OpCx, task: &Task<'_>) -> Result<()> {
        let mut tables = BTreeSet::new();
        for server in self.what.of_shard(task.part) {
            tables.extend(There::on(cx, server).await?.names);
        }
        tables.retain(|key| task.part.items.iter().any(|item| item.is(key)));
        let before = Before { operation: self.what.operation.to_string(), tables };
        let text = serde_json::to_vec(&before).map_err(|error| Error::Config(format!("a list of tables: {error}")))?;
        cx.exec.put_file(task.on, BEFORE, &text, 0o644, "root:root").await
    }

    /// `None` when this server does not know.
    async fn before(&self, cx: &OpCx, task: &Task<'_>) -> Result<Option<BTreeSet<(String, String)>>> {
        let output = cx.exec.run(task.on, &Script::new(BEFORE_LABEL, format!("cat {BEFORE}\nexit 0\n"))).await?;
        let before = serde_json::from_str::<Before>(&output.stdout).ok().filter(|_| !output.truncated);
        Ok(before.filter(|before| before.operation == self.what.operation.as_str()).map(|before| before.tables))
    }

    /// Whether the tables may have parts already. ClickHouse has a check of its own against that. It stays on as long
    /// as nobody has decided otherwise about these tables, because one can fill up after the last look here.
    ///
    /// # Errors
    /// A restore that broke off has put some parts into the tables and not others, and nobody can tell them from rows
    /// that clients have written meanwhile. That is refused, and rows that were there before anything was restored.
    async fn may_have_parts(&self, cx: &OpCx, task: &Task<'_>, todo: &Todo, tried_before: bool) -> Result<bool> {
        // Rows that another shard puts back may have arrived already.
        let shared = self.what.loaded_elsewhere(cx, task.part).await?;
        let there = There::on(cx, task.on).await?;
        let own = || task.part.items.iter().filter(|item| !shared.contains(&item.key()));
        if !todo.again.is_empty() {
            let is_again = |item: &&Item| todo.again.contains(&format!("{}.{}", item.database, item.name));
            return Ok(own().filter(is_again).any(|item| there.is_occupied(item)));
        }
        let into_rows = self.what.wanted.into_tables_with_rows;
        if into_rows && !tried_before {
            return Ok(true);
        }
        // The backup has no rows of a refreshable view that replaces them each time.
        let with_rows = own().filter(|item| item.has_data).filter_map(|item| Some((item, there.rows(item)?)));
        // The server may have forgotten a try, unless it still knows the job that has made the tables.
        let tables = self.what.tables_prefix(task.part);
        let is_first =
            !tried_before && jobs(cx, task.on, &tables).await?.iter().any(|j| j.in_memory && j.id.starts_with(&tables));
        // Without a try, the rows in the tables that it has made are from clients, or from a Kafka table.
        let before = self.before(cx, task).await?;
        let is_ours = |item: &Item| before.as_ref().is_some_and(|before| !before.contains(&item.key()));
        let server = &task.on.name;
        let refusals: Vec<_> = if is_first {
            let strange = with_rows.filter(|(item, _)| !is_ours(item)).map(|(item, rows)| {
                let known = if before.is_some() {
                    "was there before the restore"
                } else {
                    "may have been there before the restore"
                };
                table_has_rows(&format!("{}.{} {known}, and {rows} on {server}", item.database, item.name))
            });
            strange.collect()
        } else {
            let half = with_rows.map(|(item, rows)| {
                let reason = format!(
                    "{}.{} {rows} on {server}, and it is not known whether all of the backup are there",
                    item.database, item.name
                );
                let older = if into_rows || !is_ours(item) { ", also those from before the restore" } else { "" };
                Refusal::new("half-restored", reason).with_fix(format!(
                    "If nothing in it is needed, run TRUNCATE TABLE {} on {server} and then the same command again. It \
                     deletes every row that this shard has{older}. Do not add ON CLUSTER, which would empty the other \
                     shards too",
                    item.sql()
                ))
            });
            half.collect()
        };
        if !refusals.is_empty() {
            return Err(Error::Refused(refusals));
        }
        let are_all_ours = is_first && own().filter(|item| item.has_data).all(is_ours);
        Ok(are_all_ours || own().any(|item| there.is_occupied(item)))
    }

    async fn start(
        &self,
        cx: &OpCx,
        task: &Task<'_>,
        id: &str,
        todo: &Todo,
        settings: Vec<&'static str>,
    ) -> Result<()> {
        let What { place, backup, base, wanted, servers, .. } = &self.what;
        let shard = &task.part.shard;
        let below = base.as_ref().and_then(|base| Some(base.folder(base.shard(&shard.shard)?)));
        if self.stage == Stage::Rows {
            // Before 26.10 a restored row policy hides nothing until then.
            for server in servers {
                cx.sql.execute(server, &Query::new("SYSTEM RELOAD USERS")).await?;
            }
        }
        let folder = backup.folder(shard);
        let sql = format!("RESTORE {} FROM", todo.elements);
        start(cx, task.on, id, Statement { sql, place, folder: &folder, base: below.as_deref(), settings }).await?;
        if self.stage == Stage::Rows && wanted.into_tables_with_rows {
            // After a crash of the server only its log tells that rows have been added already.
            cx.sql.execute(task.on, &without_limit(Query::new("SYSTEM FLUSH LOGS backup_log"))).await?;
        }
        Ok(())
    }
}

pub(super) const DETACHED: &str = "SELECT database, table, toBool(is_permanently) AS stays FROM system.detached_tables
    ORDER BY database, table";

/// Tables that were detached, and whether they come back with the next start of the server.
async fn all_detached(cx: &OpCx, server: &Node) -> Result<Vec<((String, String), bool)>> {
    #[derive(Deserialize)]
    struct Detached {
        database: String,
        table: String,
        stays: bool,
    }
    let rows = cx.sql.query(server, &Query::new(DETACHED)).await?.decode::<Detached>()?;
    Ok(rows.into_iter().map(|t| ((t.database, t.table), !t.stays)).collect())
}

/// Those that come back.
async fn detached(cx: &OpCx, server: &Node) -> Result<Vec<(String, String)>> {
    Ok(all_detached(cx, server).await?.into_iter().filter(|(_, comes_back)| *comes_back).map(|(key, _)| key).collect())
}

#[async_trait]
impl Step for Restore {
    fn id(&self) -> &'static str {
        self.stage.id()
    }

    fn title(&self) -> String {
        let on: Vec<_> = self.tasks().iter().map(|task| task.on.name.as_str()).collect();
        let what = match self.stage {
            Stage::Users => "users, rights and functions",
            Stage::Tables => "databases and empty tables",
            Stage::Secrets => "tables that have a password in them, still empty,",
            Stage::Rows => "the rows",
        };
        format!("Restore {what} on {}", on.join(", "))
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        COPY
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        for task in self.tasks() {
            let jobs = match refusals_of(self.jobs(cx, &task).await)? {
                Ok(jobs) => jobs,
                Err(refusals) => return Ok(StepState::Blocked(refusals)),
            };
            let runs = jobs.iter().any(|(_, job)| job.runs());
            if runs || self.todo(cx, &task, &jobs).await?.is_some() || !self.closed(cx, &task).await?.is_empty() {
                return Ok(StepState::Ready);
            }
        }
        Ok(StepState::Done)
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let tasks = self.tasks();
        if self.stage == Stage::Users {
            // The servers may share their users, and then two at once get in each other's way.
            for task in &tasks {
                self.work(cx, task).await?;
            }
            return Ok(());
        }
        join_all(tasks.iter().map(|task| self.work(cx, task))).await.into_iter().collect()
    }
}

/// Views that replace their rows from time to time. The others only add some.
pub(super) const REFRESHED: &str = "SELECT database, name FROM system.tables WHERE engine = 'MaterializedView'
    AND (database, name) IN (SELECT database, view FROM system.view_refreshes)
    AND NOT match(create_table_query, ' REFRESH (EVERY|AFTER) [^(]*APPEND') ORDER BY database, name";

/// Such a view starts as soon as it is there, and so it has read empty tables. The next time may be a
/// month away, and the backup does not have its rows.
struct Refresh {
    what: What,
    /// In this run. Once more does no harm.
    is_done: AtomicBool,
}

impl Refresh {
    async fn views(&self, cx: &OpCx) -> Result<Vec<(&Node, String)>> {
        #[derive(Deserialize)]
        struct View {
            database: String,
            name: String,
        }
        let is_restored = |key: &(String, String)| self.what.shards.iter().any(|p| p.items.iter().any(|i| i.is(key)));
        let mut views = Vec::new();
        for server in &self.what.servers {
            let found = cx.sql.query(server, &Query::new(REFRESHED)).await?.decode::<View>()?;
            let found = found.into_iter().map(|view| (view.database, view.name)).filter(is_restored);
            views.extend(found.map(|(database, name)| (server, table(&database, &name))));
        }
        Ok(views)
    }
}

#[async_trait]
impl Step for Refresh {
    fn id(&self) -> &'static str {
        "refresh-views"
    }

    fn title(&self) -> String {
        "Compute refreshable views anew, now that the tables have their rows".into()
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let is_done = self.is_done.load(Ordering::Relaxed) || self.views(cx).await?.is_empty();
        Ok(if is_done { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        for (server, view) in self.views(cx).await? {
            cx.sql.execute(server, &Query::new(format!("SYSTEM REFRESH VIEW {view}"))).await?;
        }
        self.is_done.store(true, Ordering::Relaxed);
        Ok(())
    }
}
