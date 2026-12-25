//! What `kh status` shows: every node, shard and Keeper member as it is now.
//!
//! ClickHouse has several signs that look like health and are not. A node with an empty data directory
//! and a node cut off from Keeper both answer `/ping`, and report no queue and no delay. The delay counts
//! only inserted rows, so a replica that lacks a column or a replaced partition reports none either. So a
//! replica counts as in sync only when it answers, may write, runs under a name of its own, was seen to
//! hold every table its peers hold under the same Keeper path, has read the whole replication log, and
//! can say how old its waiting work is.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::Duration;

use futures_util::future::join_all;
use jiff::Timestamp;
use keephouse_core::check::CheckCx;
use keephouse_core::cloud::{Cloud, Traffic};
use keephouse_core::keeper::{Member, MemberRole, MemberStatus};
use keephouse_core::sql::{Query, Sql};
use keephouse_core::{ClusterName, Error, Node, NodeState, Phase, Result, Role};
use keephouse_server::system::{self, QueueSummary, Replica};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep, timeout};

use crate::ask::{Asker, Lines};
use crate::report::Limits;
use crate::{no_machines, version_note};
use keephouse_core::text::brief;

/// A replica this far behind still counts as in sync. Replication always trails a little under writes.
const IN_SYNC_SECS: u64 = 60;

/// What a cluster at work shows for a moment is gone after this long.
const SECOND_LOOK: Duration = Duration::from_secs(3);

/// An answer, or the reason there is none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Probe<T> {
    Seen(T),
    Unknown(String),
}

impl<T> Probe<T> {
    pub fn seen(&self) -> Option<&T> {
        match self {
            Self::Seen(value) => Some(value),
            Self::Unknown(_) => None,
        }
    }
}

impl<T> From<Result<T>> for Probe<T> {
    fn from(result: Result<T>) -> Self {
        result.map_or_else(|error| Self::Unknown(brief(error)), Self::Seen)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterStatus {
    pub cluster: ClusterName,
    pub checked_at: Timestamp,
    /// By shard, then name. Nodes without a shard come last.
    pub nodes: Vec<NodeStatus>,
    pub shards: Vec<ShardStatus>,
    pub keeper: KeeperHealth,
    /// What the reader should know about the answers themselves.
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    /// As the provider and its tags describe it, with roles, shard, replica and phase.
    pub node: Node,
    /// `None` when the node runs no ClickHouse server.
    pub server: Option<Probe<ServerStatus>>,
    /// `None` when the node runs no Keeper.
    pub keeper: Option<Probe<KeeperStatus>>,
    /// Whether clients may reach it now. `None` when the node runs no ClickHouse server.
    pub traffic: Option<Probe<Traffic>>,
    /// Where the tags and the running software disagree.
    pub differences: Probe<Vec<Difference>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerStatus {
    pub version: String,
    pub uptime_secs: u64,
    /// Local disks. Several of them can be folders on one device.
    pub disks: Probe<Vec<DiskStatus>>,
    pub tables: Probe<TableStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskStatus {
    pub name: String,
    pub path: String,
    /// `None` when the disk does not say.
    pub total_bytes: Option<u64>,
    pub free_bytes: Option<u64>,
    /// ClickHouse gave up on it after errors.
    pub is_broken: bool,
    pub is_read_only: bool,
}

/// The replicated tables of one node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableStatus {
    pub replicated: u64,
    pub readonly: u64,
    /// Seconds behind with inserted rows, for the table that is furthest behind. Every other change, such
    /// as a new column or a replaced partition, shows only in the next three.
    pub lag_secs: Probe<u64>,
    /// Replication work that waits. 0 proves nothing: a replica that cannot read the log has none.
    pub queue_size: u64,
    /// How long the oldest of that work has waited, or 0. Merges do not count, as they change no rows and
    /// may take hours.
    pub waiting_secs: Probe<u64>,
    /// Entries of the replication log that the node leaves unread.
    pub log_unread: Probe<u64>,
    /// Tables that another replica of the shard has and this one has not.
    pub missing: Probe<u64>,
    /// Tables whose Keeper path differs from the one its peers use, so they do not replicate.
    pub apart: Probe<u64>,
    /// Nodes that use this node's replica name for the same table. Each of them gets only a part of the
    /// rows, and nothing else shows it.
    pub same_replica_as: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeeperStatus {
    pub role: MemberRole,
    pub version: String,
    /// Whether the ensemble counts it as a voter. A member that was removed goes on calling itself a
    /// follower, so the role does not prove it.
    pub votes: Probe<bool>,
}

/// The tags say one thing and the running software says another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Difference {
    /// `shard`, `replica`, `keeper-id` or `keeper-host`.
    pub what: String,
    /// `None` when there is no such tag.
    pub tags: Option<String>,
    /// `None` when the software knows no such thing.
    pub live: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Health {
    /// Every part of it was seen to be well.
    Healthy,
    /// It works, but not every part of it was seen to be well.
    Degraded,
    /// It was seen not to work.
    Failing,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardStatus {
    pub shard: String,
    pub health: Health,
    /// One line for people.
    pub line: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeeperHealth {
    pub health: Health,
    /// One line for people.
    pub line: String,
}

/// Look at every node that is not terminated. Never fails: what gives no answer is unknown.
pub async fn read(cx: &CheckCx, cloud: &dyn Cloud, limits: &Limits) -> ClusterStatus {
    let lines = Lines::new(cx, limits.call);
    let asked = Asker::new(&lines, Instant::now() + limits.check).cx(cx);
    let mut nodes: Vec<&Node> = cx.topology.live().collect();
    nodes.sort_by_key(|node| (node.shard.is_none(), node.shard.as_deref().map(in_order), &node.name));
    let mut looks = join_all(nodes.into_iter().map(|node| look(&asked, cloud, node, limits))).await;
    if Ensemble::new(&looks).split {
        // While a member comes or goes, the nodes learn of it one after the other.
        sleep(SECOND_LOOK).await;
        let keepers = looks.iter_mut().filter_map(|look| Some((look.node, look.keeper.as_mut()?)));
        join_all(keepers.map(async |(node, keeper)| keeper.members = members(&asked, node, limits).await)).await;
    }
    let notes = [no_machines(&cx.topology), version_note(&cx.topology, &lines.versions())];
    let notes = notes.into_iter().flatten().collect();
    summarise(cx.topology.cluster.clone(), looks, notes)
}

/// Shard 2 comes before shard 10.
fn in_order(shard: &str) -> (u64, &str) {
    (shard.parse().unwrap_or(u64::MAX), shard)
}

/// What one node said.
struct Look<'a> {
    node: &'a Node,
    server: Option<ServerLook>,
    keeper: Option<KeeperLook>,
}

struct ServerLook {
    server: Probe<system::Server>,
    macros: Probe<BTreeMap<String, String>>,
    disks: Probe<Vec<system::Disk>>,
    tables: Probe<Tables>,
    traffic: Probe<Traffic>,
}

struct Tables {
    replicas: Vec<Replica>,
    queue: Vec<QueueSummary>,
    utc_offset_secs: i64,
}

struct KeeperLook {
    says: Probe<MemberStatus>,
    members: Probe<Vec<Member>>,
}

async fn look<'a>(cx: &CheckCx, cloud: &dyn Cloud, node: &'a Node, limits: &Limits) -> Look<'a> {
    let sql = cx.sql.as_ref();
    let server = async {
        let (server, macros, disks, tables, traffic) = tokio::join!(
            probe(limits, system::server(sql, node)),
            probe(limits, system::macros(sql, node)),
            probe(limits, disks(sql, node)),
            probe(limits, tables(sql, node)),
            probe(limits, cloud.traffic(&node.id)),
        );
        ServerLook { server, macros, disks, tables, traffic }
    };
    let keeper = async {
        let (says, members) = tokio::join!(probe(limits, cx.keeper.status(node)), members(cx, node, limits));
        KeeperLook { says, members }
    };
    let (server, keeper) =
        tokio::join!(async { if node.has_role(Role::Server) { Some(server.await) } else { None } }, async {
            if node.has_role(Role::Keeper) { Some(keeper.await) } else { None }
        },);
    Look { node, server, keeper }
}

async fn disks(sql: &dyn Sql, node: &Node) -> Result<Vec<system::Disk>> {
    let disks = system::disks(sql, node).await?;
    if disks.is_empty() {
        return Err(Error::Other("system.disks shows no disk, and a server always has one".into()));
    }
    Ok(disks)
}

async fn members(cx: &CheckCx, node: &Node, limits: &Limits) -> Probe<Vec<Member>> {
    let read = async {
        // Which node says it does not matter, only that all who answer agree.
        let mut members = cx.keeper.members(node).await?;
        members.sort_by_key(|member| member.id);
        Ok(members)
    };
    probe(limits, read).await
}

async fn probe<T>(limits: &Limits, answer: impl Future<Output = Result<T>>) -> Probe<T> {
    match timeout(limits.check, answer).await {
        Ok(result) => result.into(),
        Err(_) => Probe::Unknown(format!("no answer within {} s", limits.check.as_secs())),
    }
}

/// The replicated tables, or the reason why the list would be wrong.
async fn tables(sql: &dyn Sql, node: &Node) -> Result<Tables> {
    #[derive(Deserialize)]
    struct Offset {
        utc_offset_secs: i64,
    }
    // While tables load, and for good once one failed to load, a query on `system.replicas` hangs or
    // fails, although the server answers everything else.
    let loading = system::loading(sql, node).await?;
    if loading.waiting > 0 {
        return Err(Error::Other(format!("it is still loading its tables, {} jobs to go", loading.waiting).into()));
    }
    if loading.failed > 0 {
        let reason = "some table failed to load, and ClickHouse then does not list any; kh doctor says which";
        return Err(Error::Other(reason.into()));
    }
    if !system::sees_every_table(sql, node).await? {
        let reason = "the ClickHouse user may not see every table; grant it SHOW ON *.*, and drop row policies on system tables that apply \
                      to it";
        return Err(Error::Other(reason.into()));
    }
    let mut replicas = system::replicas(sql, node).await?;
    if replicas.iter().any(|r| r.log_entries_behind > Some(0)) {
        leave_out_new_entries(sql, node, &mut replicas).await?;
    }
    let queue = system::replication_queue(sql, node).await?;
    let offset = sql.query(node, &Query::new("SELECT timeZoneOffset(now()) AS utc_offset_secs")).await?;
    let offset =
        offset.decode::<Offset>()?.pop().ok_or_else(|| Error::Other("it does not say its time zone".into()))?;
    Ok(Tables { replicas, queue, utc_offset_secs: offset.utc_offset_secs })
}

/// A table in use always has log entries that its replicas are about to read. Count only those that are
/// still unread a few seconds later.
async fn leave_out_new_entries(sql: &dyn Sql, node: &Node, replicas: &mut [Replica]) -> Result<()> {
    #[derive(Deserialize)]
    struct Log {
        database: String,
        table: String,
        log_max_index: u64,
        log_pointer: u64,
        total_replicas: u64,
    }
    let read = async || {
        let query = "SELECT database, table, log_max_index, log_pointer, total_replicas FROM system.replicas";
        let logs = sql.query(node, &Query::new(query)).await?.decode::<Log>()?;
        Ok::<_, Error>(logs.into_iter().map(|l| ((l.database.clone(), l.table.clone()), l)).collect::<BTreeMap<_, _>>())
    };
    let before = read().await?;
    sleep(SECOND_LOOK).await;
    let after = read().await?;
    for replica in replicas.iter_mut().filter(|r| r.log_entries_behind > Some(0)) {
        let table = (replica.database.clone(), replica.table.clone());
        replica.log_entries_behind = match (before.get(&table), after.get(&table)) {
            // Without Keeper the numbers are all 0.
            (Some(before), Some(after)) if before.total_replicas > 0 && after.total_replicas > 0 => {
                Some((before.log_max_index + 1).saturating_sub(after.log_pointer))
            }
            _ => None,
        };
    }
    Ok(())
}

fn summarise(cluster: ClusterName, looks: Vec<Look>, notes: Vec<String>) -> ClusterStatus {
    let peers = Peers::new(&looks);
    let ensemble = Ensemble::new(&looks);
    let nodes: Vec<_> = looks.iter().map(|look| describe(look, &peers, &ensemble)).collect();
    // A server without tables is as it should be only when the whole cluster has none.
    let no_tables = nodes
        .iter()
        .filter_map(|n| n.server.as_ref())
        .all(|server| server.seen().and_then(|s| s.tables.seen()).is_some_and(|tables| tables.replicated == 0));
    let mut shards: BTreeMap<_, Vec<&NodeStatus>> = BTreeMap::new();
    for node in nodes.iter().filter(|n| n.server.is_some()) {
        if let Some(shard) = &node.node.shard {
            shards.entry(in_order(shard)).or_default().push(node);
        }
    }
    let shards = shards.into_iter().map(|((_, shard), replicas)| shard_status(shard, &replicas, no_tables)).collect();
    let keeper = ensemble.health();
    ClusterStatus { cluster, checked_at: Timestamp::now(), nodes, shards, keeper, notes }
}

fn describe(look: &Look, peers: &Peers, ensemble: &Ensemble) -> NodeStatus {
    let node = look.node;
    let server = look.server.as_ref().map(|look| match &look.server {
        Probe::Unknown(reason) => Probe::Unknown(reason.clone()),
        Probe::Seen(server) => Probe::Seen(ServerStatus {
            version: server.version.clone(),
            uptime_secs: server.uptime_secs,
            disks: look.disks.map(|disks| disks.iter().filter(|d| !d.is_remote).map(DiskStatus::new).collect()),
            tables: look.tables.map(|tables| table_status(tables, node, peers)),
        }),
    });
    let keeper = look.keeper.as_ref().map(|look| {
        look.says.map(|status| KeeperStatus {
            role: status.role,
            version: status.version.clone(),
            votes: ensemble.members.map(|members| ensemble.member(node, members).is_some_and(|m| m.votes)),
        })
    });
    let traffic = look.server.as_ref().map(|look| look.traffic.clone());
    NodeStatus { node: node.clone(), server, keeper, traffic, differences: differences(look, ensemble) }
}

impl<T> Probe<T> {
    fn map<U>(&self, f: impl FnOnce(&T) -> U) -> Probe<U> {
        match self {
            Self::Seen(value) => Probe::Seen(f(value)),
            Self::Unknown(reason) => Probe::Unknown(reason.clone()),
        }
    }
}

impl DiskStatus {
    fn new(disk: &system::Disk) -> Self {
        Self {
            name: disk.name.clone(),
            path: disk.path.clone(),
            total_bytes: disk.total_bytes,
            free_bytes: disk.free_bytes,
            is_broken: disk.is_broken,
            is_read_only: disk.is_read_only,
        }
    }
}

/// Database and name.
type Table<'a> = (&'a str, &'a str);

/// What the nodes say, to compare each one with the others.
#[derive(Default)]
struct Peers<'a> {
    shards: BTreeMap<&'a str, ShardLook<'a>>,
    /// The nodes that act as each replica: by Keeper path and replica name, over all shards.
    replicas: BTreeMap<(&'a str, &'a str), Vec<&'a str>>,
}

#[derive(Default)]
struct ShardLook<'a> {
    /// The Keeper paths in use for each table, and how many replicas use each.
    paths: BTreeMap<Table<'a>, BTreeMap<&'a str, usize>>,
    /// Nodes that may have tables nobody else has shown.
    silent: Vec<&'a str>,
    utc_offsets: BTreeSet<i64>,
}

impl<'a> Peers<'a> {
    fn new(looks: &'a [Look]) -> Self {
        let mut peers = Self::default();
        for look in looks {
            let Some(server) = &look.server else { continue };
            let name = look.node.name.as_str();
            let mut shard = look.node.shard.as_deref().map(|shard| peers.shards.entry(shard).or_default());
            let Probe::Seen(tables) = &server.tables else {
                // A node that is joining gets its tables from the others.
                if let Some(shard) = shard.filter(|_| look.node.phase != Phase::Joining) {
                    shard.silent.push(name);
                }
                continue;
            };
            if let Some(shard) = &mut shard {
                shard.utc_offsets.insert(tables.utc_offset_secs);
            }
            for r in &tables.replicas {
                if let Some(shard) = &mut shard {
                    let users = shard.paths.entry((&r.database, &r.table)).or_default();
                    *users.entry(&r.zookeeper_path).or_default() += 1;
                }
                peers.replicas.entry((&r.zookeeper_path, &r.replica_name)).or_default().push(name);
            }
        }
        peers
    }
}

fn table_status(tables: &Tables, node: &Node, peers: &Peers) -> TableStatus {
    let Tables { replicas, queue, .. } = tables;
    let shard = node.shard.as_deref().and_then(|shard| peers.shards.get(shard));
    let (missing, apart) = match shard {
        Some(shard) => compare_tables(replicas, shard),
        None => {
            let reason = || Probe::Unknown("the node has no shard tag, so it has no peers to compare with".to_owned());
            (reason(), reason())
        }
    };
    let namesakes =
        replicas.iter().filter_map(|r| peers.replicas.get(&(r.zookeeper_path.as_str(), r.replica_name.as_str())));
    let same: BTreeSet<_> = namesakes.flatten().filter(|name| **name != node.name).map(ToString::to_string).collect();

    // Both are missing when the replica lost Keeper, and then its delay of 0 means nothing.
    let known: Vec<_> = replicas.iter().filter_map(|r| Some((r.delay_secs?, r.log_entries_behind?))).collect();
    let blind = replicas.len() - known.len();
    let blind = (blind > 0).then(|| format!("{blind} of {} tables cannot say how far behind they are", replicas.len()));
    let waiting = || queue.iter().filter(|work| work.kind != "MERGE_PARTS");
    // Every server writes times into Keeper in its own time zone, and reads all of them as its own.
    let undated = shard.is_some_and(|shard| shard.utc_offsets.len() > 1) && waiting().next().is_some();
    let undated = undated.then(|| {
        "the servers of this shard use different time zones, so the age of waiting work is unknown".to_owned()
    });
    let or =
        |unknown: Option<&String>, value: u64| unknown.map_or(Probe::Seen(value), |why| Probe::Unknown(why.clone()));
    TableStatus {
        replicated: replicas.len() as u64,
        readonly: replicas.iter().filter(|r| r.is_readonly).count() as u64,
        lag_secs: or(
            blind.as_ref().or(undated.as_ref()),
            known.iter().map(|(delay, _)| *delay).max().unwrap_or_default(),
        ),
        queue_size: replicas.iter().map(|r| r.queue_size).sum(),
        waiting_secs: or(undated.as_ref(), waiting().map(|work| work.oldest_secs).max().unwrap_or_default()),
        log_unread: or(blind.as_ref(), known.iter().map(|(_, unread)| unread).sum()),
        missing,
        apart,
        same_replica_as: same.into_iter().collect(),
    }
}

/// How many tables this replica lacks, and how many it has under a Keeper path of its own.
fn compare_tables(replicas: &[Replica], shard: &ShardLook) -> (Probe<u64>, Probe<u64>) {
    let here: BTreeMap<Table, &str> =
        replicas.iter().map(|r| ((r.database.as_str(), r.table.as_str()), r.zookeeper_path.as_str())).collect();
    let (mut missing, mut apart) = (0, 0);
    for (table, users) in &shard.paths {
        match here.get(table).map(|path| (path, users.get(path).copied().unwrap_or_default())) {
            None => missing += 1,
            Some((path, own)) => {
                let outvoted = users.iter().any(|(other, count)| other != path && *count >= own);
                apart += u64::from(outvoted);
            }
        }
    }
    let silent = shard.silent.join(" or ");
    // What was seen to be wrong stays wrong, whatever the others would say.
    let count = |found: u64, doubt: String| {
        if found == 0 && !silent.is_empty() { Probe::Unknown(doubt) } else { Probe::Seen(found) }
    };
    (
        count(missing, format!("it may lack tables that only {silent} has")),
        count(apart, format!("{silent} does not say which Keeper paths it uses")),
    )
}

fn differences(look: &Look, ensemble: &Ensemble) -> Probe<Vec<Difference>> {
    let node = look.node;
    let mut found = Vec::new();
    let mut compare = |what: &str, tags: Option<String>, live: Option<String>| {
        if tags != live {
            found.push(Difference { what: what.into(), tags, live });
        }
    };
    if let Some(server) = &look.server {
        let macros = match &server.macros {
            Probe::Seen(macros) => macros,
            Probe::Unknown(reason) => return Probe::Unknown(reason.clone()),
        };
        compare("shard", node.shard.clone(), macros.get("shard").cloned());
        compare("replica", node.replica.clone(), macros.get("replica").cloned());
    }
    if look.keeper.is_some() {
        let members = match &ensemble.members {
            Probe::Seen(members) => members,
            Probe::Unknown(reason) => return Probe::Unknown(reason.clone()),
        };
        let member = ensemble.member(node, members);
        // The same host under an id that no tag claims is this node with a wrong tag.
        let by_host = || members.iter().find(|m| m.host == node.host && !ensemble.tagged.contains(&m.id));
        let id = member.or_else(by_host).map(|m| m.id.to_string());
        compare("keeper-id", node.keeper_id.map(|id| id.to_string()), id);
        if let Some(member) = member
            && node.address.as_ref() != Some(&member.host)
        {
            compare("keeper-host", Some(node.host.clone()), Some(member.host.clone()));
        }
    }
    Probe::Seen(found)
}

/// What is known about one replica.
enum Verdict {
    InSync,
    /// It serves, but it is behind, or it was not seen to have everything.
    Serves(String),
    Broken(String),
    Unknown(String),
}

fn verdict(status: &NodeStatus, no_tables: bool) -> Verdict {
    use Verdict::{Broken, InSync, Serves, Unknown};
    let state = match status.node.state {
        NodeState::Running => None,
        NodeState::Pending => Some("is still starting"),
        NodeState::Stopping => Some("is stopping"),
        NodeState::Stopped | NodeState::Terminated => Some("is stopped"),
    };
    if let Some(state) = state {
        return Broken(state.into());
    }
    let Some(server) = status.server.as_ref().and_then(Probe::seen) else {
        return Unknown("could not be asked".into());
    };
    let Some(tables) = server.tables.seen() else { return Unknown("cannot show its tables".into()) };
    let TableStatus { replicated, readonly, .. } = tables;
    if !tables.same_replica_as.is_empty() {
        return Broken(format!("runs as the same replica as {}", tables.same_replica_as.join(" and ")));
    }
    if let Probe::Seen(missing @ 1..) = tables.missing {
        return Broken(format!("lacks {missing} of {} tables", replicated + missing));
    }
    if *readonly > 0 {
        return Broken(format!("is read-only in {readonly} of {replicated} tables"));
    }
    if let Probe::Seen(apart @ 1..) = tables.apart {
        return Broken(format!("does not replicate {apart} of {replicated} tables with its peers"));
    }
    if *replicated == 0 && !no_tables {
        return Unknown("has no replicated tables, and no peer to compare with".into());
    }
    let (Probe::Seen(lag), Probe::Seen(unread), Probe::Seen(waiting)) =
        (&tables.lag_secs, &tables.log_unread, &tables.waiting_secs)
    else {
        return Unknown("cannot say how far behind it is".into());
    };
    if *lag > IN_SYNC_SECS {
        return Serves(format!("is {lag} s behind"));
    }
    if *unread > 0 {
        return Serves(format!("does not read the replication log ({unread} waiting)"));
    }
    if *waiting > IN_SYNC_SECS {
        return Serves(format!("has replication work that has waited for {waiting} s"));
    }
    match &tables.missing {
        Probe::Unknown(doubt) => Serves(format!("keeps up, but {doubt}")),
        Probe::Seen(_) => InSync,
    }
}

fn shard_status(shard: &str, replicas: &[&NodeStatus], no_tables: bool) -> ShardStatus {
    let (mut good, mut serving, mut broken) = (0, 0, 0);
    let mut rest = Vec::new();
    for replica in replicas {
        let (count, what) = match verdict(replica, no_tables) {
            Verdict::InSync => (&mut good, None),
            Verdict::Serves(what) => (&mut serving, Some(what)),
            Verdict::Broken(what) => (&mut broken, Some(what)),
            Verdict::Unknown(what) => (&mut 0, Some(what)),
        };
        *count += 1;
        rest.extend(what.map(|what| format!("{} {what}", replica.node.name)));
    }
    let all = replicas.len();
    let health = match good + serving {
        _ if good == all => Health::Healthy,
        0 if broken == all => Health::Failing,
        0 => Health::Unknown,
        _ => Health::Degraded,
    };
    if all == 1 && good == 1 {
        rest.push("there is no second copy".into());
    }
    let mut line = format!("{good} of {all} replicas in sync");
    if no_tables {
        line += ", no replicated tables";
    }
    for what in rest {
        line += "; ";
        line += &what;
    }
    ShardStatus { shard: shard.into(), health, line }
}

/// The Keeper nodes and what they say about each other.
struct Ensemble<'a> {
    nodes: Vec<(&'a Node, &'a KeeperLook)>,
    /// The member list, when every node that answered gave the same one.
    members: Probe<Vec<Member>>,
    /// Set when they gave different ones.
    split: bool,
    /// Every Keeper id that some tag claims.
    tagged: BTreeSet<u32>,
}

impl<'a> Ensemble<'a> {
    fn new(looks: &'a [Look]) -> Self {
        let nodes: Vec<_> = looks.iter().filter_map(|look| Some((look.node, look.keeper.as_ref()?))).collect();
        let lists: Vec<_> = nodes.iter().filter_map(|(node, look)| Some((node, look.members.seen()?))).collect();
        let split = lists.windows(2).any(|pair| pair[0].1 != pair[1].1);
        let members = match lists.first() {
            _ if split => {
                let ids = |list: &[Member]| list.iter().map(|m| m.id.to_string()).collect::<Vec<_>>().join(", ");
                let said: Vec<_> =
                    lists.iter().map(|(node, list)| format!("{} says {}", node.name, ids(list))).collect();
                Probe::Unknown(format!("the Keeper nodes name different members: {}", said.join("; ")))
            }
            Some((_, list)) => Probe::Seen((*list).clone()),
            None => Probe::Unknown(match nodes.first().map(|(_, look)| &look.members) {
                Some(Probe::Unknown(reason)) => reason.clone(),
                _ => "no machine is tagged as a Keeper node".into(),
            }),
        };
        Self { nodes, members, split, tagged: looks.iter().filter_map(|look| look.node.keeper_id).collect() }
    }

    /// The member this node is. The id decides where there is one: after a replacement the host name
    /// belongs to another machine.
    fn member<'m>(&self, node: &Node, members: &'m [Member]) -> Option<&'m Member> {
        members.iter().find(|m| match node.keeper_id {
            Some(id) => m.id == id,
            None => m.host == node.host,
        })
    }

    fn health(&self) -> KeeperHealth {
        let (health, line) = match &self.members {
            Probe::Seen(members) => self.with_members(members),
            Probe::Unknown(reason) if self.split => (Health::Failing, reason.clone()),
            Probe::Unknown(reason) => self.without_members(reason),
        };
        KeeperHealth { health, line }
    }

    /// The ensemble answered, so it has a majority.
    fn with_members(&self, members: &[Member]) -> (Health, String) {
        let voters = members.iter().filter(|m| m.votes).count();
        let (mut up, mut leaders, mut wrong) = (0, Vec::new(), Vec::new());
        for member in members {
            let Some((node, look)) = self.nodes.iter().find(|(node, _)| self.member(node, members) == Some(member))
            else {
                wrong.push(format!("member {} ({}) is on no machine tagged for it", member.id, member.host));
                continue;
            };
            let role = look.role();
            let fault = match role {
                None | Some(MemberRole::Waiting) => Some(look.fault()),
                Some(MemberRole::Alone) if voters > 1 => Some("leads nobody"),
                Some(MemberRole::Observer) if member.votes => Some("votes but says it observes"),
                Some(MemberRole::Leader | MemberRole::Alone) => {
                    leaders.push(node.name.as_str());
                    None
                }
                Some(_) => None,
            };
            // A node that lists the members is up, also when it does not say what it is.
            let says_nothing = matches!(role, None | Some(MemberRole::Waiting));
            let is_up = fault.is_none() || says_nothing && look.members.seen().is_some();
            up += usize::from(member.votes && is_up);
            if let Some(fault) = fault {
                let vote = if member.votes { "" } else { ", which has no vote," };
                wrong.push(format!("{}{vote} {fault}", node.name));
            }
        }
        for (node, _) in &self.nodes {
            if self.member(node, members).is_none() {
                wrong.push(format!("{} is tagged as a Keeper node but is no member", node.name));
            }
        }
        let majority = voters / 2 + 1;
        let health = match leaders.len() {
            2.. => Health::Failing,
            // Followers go on listing the members for some seconds after they lost their leader.
            0 => Health::Unknown,
            _ if up < majority => Health::Unknown,
            _ if wrong.is_empty() => Health::Healthy,
            _ => Health::Degraded,
        };
        let leader = match leaders.as_slice() {
            [] => "no leader seen".to_owned(),
            [leader] => format!("{leader} leads"),
            several => format!("{} all say they lead", several.join(" and ")),
        };
        let mut line = format!("{up} of {voters} members answer, {leader}");
        for what in &wrong {
            line += "; ";
            line += what;
        }
        if up == majority && voters > 1 {
            line += "; Keeper stops if one more fails";
        }
        (health, line)
    }

    /// The reasons can be long, and each node has its own next to it.
    fn without_members(&self, reason: &str) -> (Health, String) {
        let all = self.nodes.len();
        if all == 0 {
            return (Health::Unknown, reason.to_owned());
        }
        let serves = |role| !matches!(role, None | Some(MemberRole::Waiting));
        let answer = self.nodes.iter().filter(|(_, look)| serves(look.role())).count();
        if let Some((node, _)) = self.nodes.iter().find(|(_, look)| look.role() == Some(MemberRole::Leader)) {
            let line = format!("{answer} of {all} Keeper nodes answer, {} says it leads", node.name);
            return (Health::Unknown, format!("{line}, but none can list the members"));
        }
        // A node that is joining has no leader either, until it is a member.
        let stuck = self.nodes.iter().any(|(node, look)| {
            node.phase != Phase::Joining && matches!(look.role(), Some(MemberRole::Waiting | MemberRole::Alone))
        });
        if stuck {
            let each = self.nodes.iter().map(|(node, look)| match look.role() {
                Some(MemberRole::Alone) => format!("{} leads nobody", node.name),
                None | Some(MemberRole::Waiting) => format!("{} {}", node.name, look.fault()),
                Some(_) => format!("{} says it follows", node.name),
            });
            return (Health::Failing, format!("no Keeper node leads; {}", each.collect::<Vec<_>>().join("; ")));
        }
        let line = match answer {
            0 => format!("none of the {all} Keeper nodes can be read"),
            some => format!("{some} of {all} Keeper nodes answer, none leads and none can list the members"),
        };
        (Health::Unknown, line)
    }
}

impl KeeperLook {
    fn role(&self) -> Option<MemberRole> {
        self.says.seen().map(|status| status.role)
    }

    /// What is wrong with a node that gives no status, or waits for a leader.
    fn fault(&self) -> &'static str {
        match (&self.says, &self.members) {
            (Probe::Seen(_), _) => "runs but has no leader",
            (_, Probe::Seen(_)) => "does not say its role",
            _ => "does not answer",
        }
    }
}
