//! What is true in the cluster now.
//!
//! `/ping`, `/replicas_status`, an empty queue and zero delay are all green on nodes that are empty,
//! cut off, still loading or read-only. So a node is compared with its peers here, every node is
//! asked on its own, and one that does not answer in time is unknown, which is never good.

mod identity;
mod life;
mod removal;
mod replica;
mod service;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::guard::MAX_LOG_BEHIND;
use keephouse_core::keeper::MemberStatus;
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Sql;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Phase, Result, Role, Topology};
use keephouse_keeper::Ensemble;
use keephouse_schema::is_unfinished;
use keephouse_server::system::{self, ClusterMember, Replica, Server, Table};

pub(crate) use identity::NEW_IS_SILENT;
pub use identity::{Identity, confirm_target, identify};
pub(crate) use life::{ONLY_HEARD, Sign, find_or_gone, only_heard, sign_of_life};
pub use removal::observe_removal;
pub(crate) use removal::{PEER_LATE, has_moved, or_late};
#[cfg(test)]
pub(crate) use replica::REPLICA_HOSTS;
pub(crate) use replica::{hosts, is_its_name, is_unknown, replica_path};
pub use service::{Activity, Listeners, Service, ServiceState, listeners, service_state};
pub(crate) use service::{LastStop, Note};

#[cfg(test)]
pub(crate) use identity::OWN_ID_LABEL;

/// How long one node may take to answer before it counts as silent.
pub(crate) const PATIENCE: Duration = Duration::from_secs(20);

/// A replica this far behind does not get traffic, and does not count when another one leaves. The
/// same limit as in [`keephouse_core::guard::RemovalPolicy`].
pub const MAX_DELAY_SECS: u64 = 60;

/// `Err` says why nobody knows.
pub type Answer<T> = std::result::Result<T, String>;

/// What a server says about itself, once it has loaded its tables.
#[derive(Debug, Clone)]
pub struct ServerFacts {
    pub server: Server,
    pub macros: BTreeMap<String, String>,
    pub sees_every_table: bool,
    pub replicas: Vec<Replica>,
    pub tables: Vec<Table>,
    pub clusters: Vec<ClusterMember>,
    /// What did not load and why, up to five. The server runs without them.
    pub failed_to_load: Vec<String>,
}

impl ServerFacts {
    /// Major and minor version. `None` when it reports something else than numbers.
    #[must_use]
    pub fn version(&self) -> Option<(u32, u32)> {
        let mut numbers = self.server.version.split('.').map(str::parse);
        Some((numbers.next()?.ok()?, numbers.next()?.ok()?))
    }
}

/// One node as it is now. A part that the node does not have by its role is `None`.
#[derive(Debug, Clone)]
pub struct NodeReport {
    pub node: Node,
    pub server: Option<Answer<ServerFacts>>,
    /// Ports for clients.
    pub listeners: Option<Answer<Listeners>>,
    /// What the Keeper process says. It does not prove that the process belongs to the ensemble.
    pub keeper: Option<Answer<MemberStatus>>,
}

impl NodeReport {
    /// The facts, when the server answered.
    #[must_use]
    pub fn facts(&self) -> Option<&ServerFacts> {
        self.server.as_ref().and_then(|answer| answer.as_ref().ok())
    }
}

/// Ask every node at the same time, each with its own deadline.
pub async fn look(cx: &OpCx, nodes: &[&Node]) -> Vec<NodeReport> {
    join_all(nodes.iter().copied().map(|node| look_at(cx, node))).await
}

async fn look_at(cx: &OpCx, node: &Node) -> NodeReport {
    let (is_server, is_keeper) = (node.has_role(Role::Server), node.has_role(Role::Keeper));
    let (server, listeners, keeper) = tokio::join!(
        in_time(is_server, server_facts(cx.sql.as_ref(), node)),
        in_time(is_server, listeners(cx.exec.as_ref(), node)),
        in_time(is_keeper, cx.keeper.status(node)),
    );
    NodeReport { node: node.clone(), server, listeners, keeper }
}

async fn in_time<T>(wanted: bool, ask: impl Future<Output = Result<T>>) -> Option<Answer<T>> {
    if !wanted {
        return None;
    }
    Some(match tokio::time::timeout(PATIENCE, ask).await {
        Ok(answer) => answer.map_err(brief),
        Err(_) => Err(format!("no answer within {}s", PATIENCE.as_secs())),
    })
}

/// The Keeper nodes that run.
#[must_use]
pub fn keepers(topology: &Topology) -> Vec<Node> {
    topology.with_role(Role::Keeper).filter(|n| n.state == NodeState::Running).cloned().collect()
}

/// The Keeper ensemble as all its members see it.
///
/// # Errors
/// Those of [`keephouse_keeper::observe`].
pub async fn ensemble(cx: &OpCx, topology: &Topology) -> Result<Ensemble> {
    keephouse_keeper::observe(cx.keeper.as_ref(), &keepers(topology)).await
}

/// What a server says about itself.
///
/// # Errors
/// When it does not answer, and also while it still loads tables: everything it says then is
/// incomplete.
pub async fn server_facts(sql: &dyn Sql, node: &Node) -> Result<ServerFacts> {
    let loading = system::loading(sql, node).await?;
    if loading.waiting > 0 {
        let message = format!("{} table(s) and database(s) are still loading", loading.waiting);
        return Err(Error::Sql { node: node.name.clone(), code: None, message });
    }
    let failed = loading.failures.iter().take(5).map(|failure| format!("{} ({})", failure.job, brief(&failure.reason)));
    let failed_to_load = failed.collect();
    let (server, macros, sees_every_table, replicas, tables, clusters) = tokio::try_join!(
        system::server(sql, node),
        system::macros(sql, node),
        system::sees_every_table(sql, node),
        system::replicas(sql, node),
        system::tables(sql, node),
        system::clusters(sql, node),
    )?;
    // They are on one server only, and gone soon.
    let replicas = replicas.into_iter().filter(|r| !is_unfinished(&r.table)).collect();
    let tables = tables.into_iter().filter(|t| !is_unfinished(&t.name)).collect();
    Ok(ServerFacts { server, macros, sees_every_table, replicas, tables, clusters, failed_to_load })
}

/// Whether this table may keep rows that no other server has. Those that `Buffer` and `Distributed` tables have
/// are on their way to another table, and there are other checks for them.
pub(crate) fn keeps_rows_alone(table: &Table) -> bool {
    let passes_on = ["Buffer", "Distributed"].contains(&table.engine.as_str());
    table.may_hold_unreplicated_rows() && !passes_on && !is_unfinished(&table.name)
}

/// Why this server should not get traffic now, one sentence each. Empty means that it is ready.
///
/// `peers` are the other replicas of its shard. What they have and the node lacks is a reason; without
/// any peer that answers, only the node's own word counts.
#[must_use]
pub fn unready(report: &NodeReport, peers: &[&NodeReport]) -> Vec<String> {
    unready_but(report, peers, |_| false)
}

/// [`unready`], but for some tables it does not matter how many seconds they are behind.
pub(crate) fn unready_but(
    report: &NodeReport,
    peers: &[&NodeReport],
    may_be_behind: impl Fn(&Replica) -> bool,
) -> Vec<String> {
    let mut why: Vec<_> = closed_ports(report).into_iter().collect();
    why.extend(troubles(report, peers, may_be_behind));
    why.extend(
        report
            .facts()
            .map(|facts| unlike_replicas(&facts.replicas, replicas_of(peers)))
            .unwrap_or_default()
            .into_values(),
    );
    why
}

/// Whether clients find a port, or why not.
fn closed_ports(report: &NodeReport) -> Option<String> {
    match report.listeners.as_ref()? {
        Ok(listeners) => {
            let closed: Vec<_> = listeners.closed().map(|port| port.to_string()).collect();
            (!closed.is_empty()).then(|| format!("nothing listens on port {}", closed.join(", ")))
        }
        Err(unknown) => Some(format!("nobody knows which ports are open: {unknown}")),
    }
}

/// What the node says itself, and what its peers say about the replicated tables that it has. Its ports are
/// for [`closed_ports`].
fn troubles(report: &NodeReport, peers: &[&NodeReport], may_be_behind: impl Fn(&Replica) -> bool) -> Vec<String> {
    let mut why = Vec::new();
    let facts = match &report.server {
        Some(Ok(facts)) => facts,
        Some(Err(unknown)) => {
            why.push(format!("ClickHouse does not answer: {unknown}"));
            return why;
        }
        None => return why,
    };
    if !facts.sees_every_table {
        why.push("the ClickHouse user may not see every table, so nobody knows what is missing".into());
    }
    if !facts.failed_to_load.is_empty() {
        why.push(format!("failed to load: {}", facts.failed_to_load.join(", ")));
    }
    let limit = |replica: &Replica| if may_be_behind(replica) { u64::MAX } else { MAX_DELAY_SECS };
    why.extend(facts.replicas.iter().filter_map(|replica| lagging(replica, limit(replica))));
    for peer in peers {
        if let Some(peer_facts) = peer.facts() {
            why.extend(unseen(facts, &peer.node.name, peer_facts));
        }
    }
    why
}

/// Why one replicated table is not in step.
fn lagging(replica: &Replica, max_delay_secs: u64) -> Option<String> {
    let table = format!("{}.{}", replica.database, replica.table);
    Some(if replica.is_session_expired || replica.total_replicas == 0 {
        format!("{table} has no connection to Keeper")
    } else if replica.is_readonly {
        format!("{table} is read-only")
    } else {
        match (replica.delay_secs, replica.log_entries_behind) {
            (Some(delay), _) if delay > max_delay_secs => format!("{table} is {delay}s behind"),
            (_, Some(behind)) if behind > MAX_LOG_BEHIND => format!("{table} is {behind} log entries behind"),
            (Some(_), Some(_)) => return None,
            _ => format!("{table} cannot say how far it is behind"),
        }
    })
}

/// Replicated tables of the node that this peer does not see online.
fn unseen(facts: &ServerFacts, peer: &str, peer_facts: &ServerFacts) -> Vec<String> {
    let mine: BTreeMap<_, _> = facts.replicas.iter().map(|r| (r.zookeeper_path.as_str(), r)).collect();
    // When the peer itself has lost Keeper it knows of nobody, and that is its own problem.
    let theirs = peer_facts.replicas.iter().filter(|theirs| theirs.total_replicas > 0);
    let why = theirs.filter_map(|theirs| {
        let table = format!("{}.{}", theirs.database, theirs.table);
        match theirs.replica_is_active.get(&mine.get(theirs.zookeeper_path.as_str())?.replica_name) {
            Some(true) => None,
            Some(false) => Some(format!("{peer} does not see this node online for {table}")),
            None => Some(format!("{peer} does not know this node as a replica of {table}")),
        }
    });
    why.collect()
}

/// Replicated tables that a peer has and the node has not, or has with other data, by table.
pub(crate) fn unlike_replicas<'a>(
    own: &[Replica],
    peers: impl IntoIterator<Item = (&'a str, &'a [Replica])>,
) -> BTreeMap<String, String> {
    let paths: BTreeSet<_> = own.iter().map(|r| r.zookeeper_path.as_str()).collect();
    let names: BTreeSet<_> = own.iter().map(|r| (&r.database, &r.table)).collect();
    let mut unlike = BTreeMap::new();
    for (peer, theirs) in peers {
        for theirs in theirs.iter().filter(|theirs| !paths.contains(theirs.zookeeper_path.as_str())) {
            let table = format!("{}.{}", theirs.database, theirs.table);
            let why = if names.contains(&(&theirs.database, &theirs.table)) {
                format!("{table} has another Keeper path than on {peer}, so they do not share data")
            } else {
                format!("{table} is missing; {peer} has it")
            };
            unlike.insert(table, why);
        }
    }
    unlike
}

/// The peers that answer, with their replicated tables.
fn replicas_of<'a>(peers: &'a [&'a NodeReport]) -> impl Iterator<Item = (&'a str, &'a [Replica])> {
    peers.iter().filter_map(|peer| Some((peer.node.name.as_str(), peer.facts()?.replicas.as_slice())))
}

/// The other live servers of the node's shard, by their tags. Empty for a node without a shard.
#[must_use]
pub fn shard_peers<'a>(topology: &'a Topology, node: &Node) -> Vec<&'a Node> {
    let same_shard = |other: &&Node| node.shard.is_some() && other.shard == node.shard && other.id != node.id;
    topology.with_role(Role::Server).filter(same_shard).collect()
}

/// How the tables of a server differ from those of its peers, by table. Replicated tables that are
/// missing are left to [`unlike_replicas`].
///
/// A table that most of the shard does not have was made on one server only, and is no reason. Tables
/// that somebody made on each server by hand have an id of their own everywhere, so ids count only where
/// others of the same database agree.
fn unlike_peers(facts: &ServerFacts, peers: &[&NodeReport]) -> BTreeMap<String, String> {
    let key = |table: &Table| (table.database.clone(), table.name.clone());
    let has_id = |table: &Table| table.uuid.chars().any(|c| !matches!(c, '0' | '-'));
    let mine: BTreeMap<_, _> = facts.tables.iter().map(|table| (key(table), table)).collect();
    let mut theirs: BTreeMap<_, Vec<(&str, &Table)>> = BTreeMap::new();
    let mut answered = 0;
    for peer in peers {
        let Some(peer_facts) = peer.facts() else { continue };
        answered += 1;
        // The tables behind views have names of their own on every server.
        for table in peer_facts.tables.iter().filter(|table| !table.name.starts_with('.')) {
            theirs.entry(key(table)).or_default().push((&peer.node.name, table));
        }
    }
    let same_id = |name, own: &Table| theirs.get(name).into_iter().flatten().any(|(_, table)| table.uuid == own.uuid);
    let shares_ids: BTreeSet<_> = mine
        .iter()
        .filter(|(name, own)| has_id(own) && same_id(*name, own))
        .map(|((database, _), _)| database)
        .collect();

    let mut unlike = BTreeMap::new();
    for (name, tables) in &theirs {
        let (table, (peer, other)) = (format!("{}.{}", name.0, name.1), tables[0]);
        let why = match mine.get(name) {
            None if other.is_replicated() || tables.len() * 2 < answered + 1 => continue,
            None => format!("{table} is missing; {peer} has it"),
            Some(own) if tables.iter().all(|(_, other)| other.engine != own.engine) => {
                format!("{table} is a table of the kind {}, and {} on {peer}", own.engine, other.engine)
            }
            Some(own) if has_id(own) && has_id(other) && !same_id(name, own) && shares_ids.contains(&name.0) => {
                format!("{table} is not the same table as on {peer}: it was made again on one of them")
            }
            Some(_) => continue,
        };
        unlike.insert(table, why);
    }
    unlike
}

/// `ON CLUSTER` statements that have not run on this node yet, by their name in the queue.
async fn open_ddl(cx: &OpCx, node: &Node) -> BTreeMap<String, String> {
    match in_time(true, system::unfinished_ddl(cx.sql.as_ref(), node)).await {
        Some(Ok(tasks)) => {
            let its =
                tasks.into_iter().filter(|t| t.host == node.host && t.status != "Finished" && t.exception_code == 0);
            // A server that does not find itself under its own name at its start skips them for good.
            let why = |entry: &str| {
                format!(
                    "the ON CLUSTER statement {entry} has not run on it yet; if it never does, restart \
                     clickhouse-server there"
                )
            };
            its.map(|t| (t.entry.clone(), why(&t.entry))).collect()
        }
        unknown => {
            let why = unknown.and_then(Result::err).unwrap_or_default();
            let why = format!("nobody knows whether an ON CLUSTER statement waits for it: {why}");
            BTreeMap::from([(String::new(), why)])
        }
    }
}

/// Ask a server and the others of its shard, and compare them. The second part is what the node lacks
/// or has in another form, by name.
async fn compared(
    cx: &OpCx,
    topology: &Topology,
    node: &Node,
) -> (NodeReport, Vec<NodeReport>, BTreeMap<String, String>) {
    let mut peers = shard_peers(topology, node);
    peers.retain(|peer| peer.state == NodeState::Running);
    let is_server = node.has_role(Role::Server);
    let ddl = async { if is_server { open_ddl(cx, node).await } else { BTreeMap::new() } };
    let (report, peers, mut unlike) = tokio::join!(look_at(cx, node), look(cx, &peers), ddl);
    match report.facts() {
        Some(facts) => {
            let peers: Vec<_> = peers.iter().collect();
            unlike.extend(unlike_peers(facts, &peers));
            unlike.extend(unlike_replicas(&facts.replicas, replicas_of(&peers)));
        }
        // The reason is that it does not answer.
        None => unlike.clear(),
    }
    (report, peers, unlike)
}

/// What a server that is about to stop lacks, by name. It will be no better when it comes back.
pub(crate) async fn lacking(cx: &OpCx, topology: &Topology, node: &Node) -> BTreeMap<String, String> {
    compared(cx, topology, node).await.2
}

/// [`look`] at a node and its shard, and tell whether it is [`unready`].
pub async fn readiness(cx: &OpCx, topology: &Topology, node: &Node) -> (NodeReport, Vec<String>) {
    let mut peers = shard_peers(topology, node);
    peers.retain(|peer| peer.state == NodeState::Running);
    let (report, peers) = tokio::join!(look_at(cx, node), look(cx, &peers));
    let why = unready(&report, &peers.iter().collect::<Vec<_>>());
    (report, why)
}

/// [`readiness`] of a server that is about to get clients back. It may have missed something while it
/// was away, so its other tables have to be like those of its peers too, no `ON CLUSTER` statement may
/// wait for it, and when there are peers one of them has to say what it should have. What it lacked
/// already when keephouse stopped it does not count, or old differences would keep it out of traffic
/// forever.
pub(crate) async fn readiness_to_return(cx: &OpCx, topology: &Topology, node: &Node) -> (NodeReport, Vec<String>) {
    let (report, mut why) = fitness(cx, topology, node).await;
    why.extend(closed_ports(&report));
    (report, why)
}

/// [`readiness_to_return`], but for the ports, which keephouse may have closed itself.
pub(crate) async fn fitness(cx: &OpCx, topology: &Topology, node: &Node) -> (NodeReport, Vec<String>) {
    let stopped = in_time(node.has_role(Role::Server), service_state(cx.exec.as_ref(), node, Service::Server));
    let ((report, peers, mut unlike), stopped) = tokio::join!(compared(cx, topology, node), stopped);
    if let Some(Ok(server)) = stopped {
        unlike.retain(|name, _| !server.last_stop.lacks.contains(name));
    }
    let mut why = troubles(&report, &peers.iter().collect::<Vec<_>>(), |_| false);
    let mut in_service = peers.iter().filter(|peer| peer.node.phase == Phase::Active).peekable();
    if report.facts().is_some() && in_service.peek().is_some() && in_service.all(|peer| peer.facts().is_none()) {
        let names: Vec<_> = peers.iter().map(|peer| peer.node.name.as_str()).collect();
        why.push(format!("nobody knows what it should have, because {} does not answer", names.join(", ")));
    }
    why.extend(unlike.into_values());
    (report, why)
}
