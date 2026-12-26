//! Replicas: giving a new one its tables and its data, and forgetting one that is gone.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::event::Event;
use keephouse_core::exec::Script;
use keephouse_core::guard::{RemovalPolicy, permit_data_loss_of};
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::{Query, ident, literal};
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Topology};
use keephouse_schema::{Completeness, Inventory, Left, LostParts, Secrets, copy, prove_complete};
use keephouse_server::system;
use serde::Deserialize;

use super::{MINUTE, SECOND, Target, blocked_by, done_unless, done_when, patiently, refusals_of, still_ours, until};
use crate::begin::OperationId;
use crate::observe::{
    NodeReport, find_or_gone, hosts, is_its_name, look, observe_removal, or_late, readiness, replica_path, shard_peers,
};

/// How long a part may be on its way to a replica that is up to date.
const ON_ITS_WAY: Duration = Duration::from_secs(20);

/// Gives a new replica the databases, tables, users and grants of another one of its shard. The rows
/// of replicated tables then come by themselves.
pub struct CopySchema {
    id: String,
    from: Node,
    to: Target,
}

impl CopySchema {
    /// Definitions with passwords are copied too, when `cx.sql` can keep them out of every log.
    #[must_use]
    pub fn new(from: &Node, to: Target) -> Self {
        Self { id: format!("copy-schema:{}", to.name()), from: from.clone(), to }
    }

    async fn plan(&self, cx: &OpCx) -> Result<keephouse_schema::Plan> {
        let to = self.to.get(cx).await?;
        let sql = cx.sql.as_ref();
        let (from, to) = tokio::try_join!(
            Inventory::read(sql, &self.from, Secrets::Send),
            Inventory::read(sql, &to, Secrets::Send)
        )?;
        keephouse_schema::Plan::new(&from, &to, Secrets::Send)
    }
}

/// What has to be put right by hand.
fn by_hand(left: Vec<Left>) -> Vec<Refusal> {
    let refusal = |left: Left| {
        let refusal = Refusal::new("schema-differs", format!("{}: {}", left.key, left.reason));
        match left.fix {
            Some(fix) => refusal.with_fix(fix),
            None => refusal,
        }
    };
    left.into_iter().map(refusal).collect()
}

#[async_trait]
impl Step for CopySchema {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Create the tables of {} on {}", self.from.name, self.to.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        60 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(match refusals_of(self.plan(cx).await)? {
            Err(refusals) => StepState::Blocked(refusals),
            Ok(plan) if plan.steps.is_empty() => done_unless(by_hand(plan.left)),
            Ok(_) => StepState::Ready,
        })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let to = self.to.get(cx).await?;
        let report = copy(cx.sql.as_ref(), &self.from, &to, Secrets::Send).await?;
        let message = format!("{} statements ran on {}", report.applied.len(), to.name);
        cx.events.emit(Event::StepProgress { step: self.id.clone(), message });
        if !report.not_compared.is_empty() {
            let what = report.not_compared.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
            let message = format!(
                "nobody could compare the hidden values, such as passwords, on {} and {}: {what}",
                self.from.name, to.name
            );
            cx.events.emit(Event::Warning { message });
        }
        if report.is_complete() {
            return Ok(());
        }
        Err(Error::Halted { next: self.id.clone(), refusals: by_hand(report.left) })
    }
}

/// Waits until a new replica has every part that the other replicas of its shard have, and until
/// they can fetch from it. An empty queue proves neither: it is empty before the first entry has been
/// read, and other nodes may not find the new one by its name.
pub struct WaitComplete {
    id: String,
    target: Target,
    lost_before: LostParts,
    patience: Duration,
}

/// Where the other replicas fetch this node's parts from.
pub(crate) const INTERSERVER: &str = "SELECT value FROM system.zookeeper \
     WHERE path IN (SELECT replica_path FROM system.replicas LIMIT 1) AND name = 'host'";
pub(crate) const REACH_LABEL: &str = "connect to another replica";

impl WaitComplete {
    /// `lost_before` is what [`keephouse_schema::lost_parts`] said about a peer before the operation
    /// changed anything. A part that is lost since then is a reason not to be complete.
    #[must_use]
    pub fn new(target: Target, lost_before: LostParts, patience: Duration) -> Self {
        Self { id: format!("wait-complete:{}", target.name()), target, lost_before, patience }
    }

    async fn missing(&self, cx: &OpCx) -> Result<Vec<String>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let node = self.target.find(&topology)?.ok_or_else(|| self.target.missing())?;
        let (report, mut missing) = readiness(cx, &topology, node).await;
        let Some(facts) = report.facts() else { return Ok(missing) };

        // What a silent peer has is not lost sight of: nothing destroys it before the guard has looked.
        let peers: Vec<_> =
            shard_peers(&topology, node).into_iter().filter(|p| p.state == NodeState::Running).collect();
        let peers = join_all(
            peers
                .into_iter()
                .map(async |peer| system::server(cx.sql.as_ref(), peer).await.is_ok().then(|| peer.clone())),
        );
        let peers: Vec<_> = peers.await.into_iter().flatten().collect();
        let proof = prove_complete(cx.sql.as_ref(), node, &peers, &self.lost_before, ON_ITS_WAY).await;
        missing.extend(proof.unknown);
        for table in proof.tables {
            match table.state {
                Completeness::Complete => {}
                Completeness::Incomplete { reasons } | Completeness::Unknown { reasons } => {
                    missing.push(format!("{}: {}", table.table, reasons.join(", ")));
                }
            }
        }
        if !facts.replicas.is_empty() {
            missing.extend(self.unreachable(cx, &topology, node).await?);
        }
        Ok(missing)
    }

    /// Peers that cannot open the address under which this node offers its parts.
    async fn unreachable(&self, cx: &OpCx, topology: &Topology, node: &Node) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Registered {
            value: String,
        }
        let unclear = |message: String| Error::Sql { node: node.name.clone(), code: None, message };
        let rows = cx.sql.query(node, &Query::new(INTERSERVER)).await?.decode::<Registered>()?;
        let registered = rows.first().ok_or_else(|| unclear("Keeper has no address for its replicas".into()))?;
        let field = |name: &str| registered.value.lines().find_map(|l| l.strip_prefix(name)).map(str::trim);
        let plain = |host: &&str| host.chars().all(|c| c.is_ascii_alphanumeric() || "._-:".contains(c));
        let address = field("host: ").filter(plain).zip(field("port: ").and_then(|p| p.parse::<u16>().ok()));
        let (host, port) =
            address.ok_or_else(|| unclear("the address that Keeper has for its replicas makes no sense".into()))?;
        let script = format!("timeout 5 bash -c 'exec 3<>\"/dev/tcp/$1/$2\"' _ '{host}' {port}\n");
        let mut unreachable = Vec::new();
        for peer in shard_peers(topology, node).into_iter().filter(|p| p.state == NodeState::Running) {
            match cx.exec.run(peer, &Script::new(REACH_LABEL, script.clone())).await {
                Ok(output) if output.success() => {}
                Ok(_) => unreachable.push(format!("{} cannot connect to {host}:{port} to fetch parts", peer.name)),
                // A peer that cannot be asked cannot fetch anything either way.
                Err(_) => {}
            }
        }
        Ok(unreachable)
    }
}

#[async_trait]
impl Step for WaitComplete {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Wait until {} has all data of its shard", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        self.patience + MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(done_when(self.missing(cx).await?.is_empty()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let what = format!("{} to have all data", self.target.name());
        until(cx, &self.id, &what, (self.patience, 5 * SECOND), || self.missing(cx)).await
    }
}

/// Every replica of the databases with the engine `Replicated`, as this node knows them.
pub(crate) const DATABASE_REPLICAS: &str = "SELECT d.name AS database, c.database_shard_name AS shard, \
     c.database_replica_name AS replica, c.host_name AS host, toBool(c.is_local) AS own, \
     toBool(ifNull(c.is_active, 0)) AS online \
     FROM system.databases AS d INNER JOIN system.clusters AS c ON c.cluster = d.name WHERE d.engine = 'Replicated'";

#[derive(Debug, Deserialize)]
struct DatabaseReplica {
    database: String,
    shard: String,
    replica: String,
    host: String,
    own: bool,
    online: bool,
}

/// What Keeper still knows about a replica that is gone.
struct Leftover {
    on: Node,
    what: String,
    /// The statement that makes Keeper forget it.
    drop: String,
    /// Its session has not ended yet. It does within a minute after the machine is gone.
    online: bool,
}

/// Makes Keeper forget the replicas of a machine that is gone for good. Until then the other replicas
/// keep the replication log for it and `ON CLUSTER` waits for it.
///
/// Its tables need not use the name in its tag, so a replica counts as its own also when Keeper has its
/// host for it. A replica of the same name that lives on another machine is left alone. Tables that are
/// detached on every other replica are not found. Of replicas that nobody uses and that belonged to
/// some other machine the operator is told.
pub struct ForgetReplica {
    id: String,
    node: Node,
    operation: OperationId,
    policy: RemovalPolicy,
}

impl ForgetReplica {
    /// `node` as it was before [`super::Terminate`]. It is refused while the machine exists.
    #[must_use]
    pub fn new(node: &Node, operation: &OperationId, policy: RemovalPolicy) -> Self {
        // A machine that is not listed any more is as gone as a terminated one.
        let node = Node { state: NodeState::Terminated, ..node.clone() };
        Self { id: format!("forget-replica:{}", node.name), node, operation: operation.clone(), policy }
    }

    /// The second part names replicas of other machines that no server uses.
    async fn leftovers(&self, cx: &OpCx, topology: &Topology) -> Result<(Vec<Leftover>, Vec<String>)> {
        let (Some(shard), Some(replica)) = (&self.node.shard, &self.node.replica) else {
            return Ok((vec![], vec![]));
        };
        let peers = shard_peers(topology, &self.node);
        let reports = look(cx, &peers).await;
        // One that is silent may be the one that uses the name now.
        let silent = reports.iter().filter(|r| r.facts().is_none()).map(|r| {
            Refusal::new("peer-unknown", format!("{} does not say which replica it is: {}", r.node.name, why(r)))
                .with_fix("Bring it back or remove it first")
        });
        let silent: Vec<_> = silent.collect();
        if !silent.is_empty() {
            return Err(Error::Refused(silent));
        }
        if reports.is_empty() {
            let reason = format!("shard {shard} has no other server that could be asked");
            return Err(Refusal::new("no-peer", reason).into());
        }

        let mut tables = Vec::new();
        for report in &reports {
            tables.extend(report.facts().map_or(&[][..], |f| &f.replicas).iter().map(|table| (&report.node, table)));
        }
        let used: BTreeSet<_> =
            tables.iter().map(|(_, t)| (t.zookeeper_path.as_str(), t.replica_name.as_str())).collect();
        let mut unused = BTreeMap::new();
        for (on, table) in tables {
            for (name, online) in &table.replica_is_active {
                let key = (table.zookeeper_path.as_str(), name.as_str());
                if !used.contains(&key) {
                    unused.entry(key).or_insert((on, table, *online));
                }
            }
        }
        let hosts =
            hosts(cx, unused.iter().filter(|((_, name), _)| name != replica).map(|(key, (on, ..))| (*on, *key)));
        let hosts = hosts.await?;

        let (mut found, mut strangers) = (Vec::new(), Vec::new());
        for ((path, name), (on, table, online)) in unused {
            let table_name = format!("{}.{}", ident(&table.database), ident(&table.table));
            let drop = format!("SYSTEM DROP REPLICA {} FROM TABLE {table_name}", literal(name));
            let host = hosts.get(&replica_path(path, name));
            let is_its = is_its_name(&self.node, name) || host == Some(&self.node.host);
            if is_its {
                let what = format!("table {}.{}", table.database, table.table);
                found.push(Leftover { on: on.clone(), what, drop, online });
            } else if !online && !topology.live().any(|n| Some(&n.host) == host) {
                strangers.push(drop);
            }
        }

        let mut databases = Vec::new();
        for report in &reports {
            let rows = cx.sql.query(&report.node, &Query::new(DATABASE_REPLICAS)).await?;
            databases.extend(rows.decode::<DatabaseReplica>()?.into_iter().map(|row| (&report.node, row)));
        }
        let key = |row: &DatabaseReplica| (row.database.clone(), row.shard.clone(), row.replica.clone());
        let mut seen: BTreeSet<_> = databases.iter().filter(|(_, row)| row.own).map(|(_, row)| key(row)).collect();
        for (on, row) in databases {
            let has_its_name = row.shard == *shard && row.replica == *replica;
            // Other shards have rows here too, and their servers were not asked.
            let is_its = has_its_name || row.host == self.node.host;
            if !is_its || !seen.insert(key(&row)) {
                continue;
            }
            found.push(Leftover {
                on: on.clone(),
                what: format!("database {}", row.database),
                drop: format!(
                    "SYSTEM DROP DATABASE REPLICA {} FROM SHARD {} FROM DATABASE {}",
                    literal(&row.replica),
                    literal(&row.shard),
                    ident(&row.database)
                ),
                online: row.online,
            });
        }
        Ok((found, strangers))
    }

    /// Refuses when forgetting it would lose data.
    async fn allowed(&self, cx: &OpCx, topology: &Topology) -> Result<()> {
        let seen = observe_removal(cx, topology, &self.node, &self.operation, None).await?;
        permit_data_loss_of(&seen, &self.policy)
            .map_err(|refusals| Error::Refused(or_late(refusals, &seen, topology, &self.policy)))
    }

    async fn look(&self, cx: &OpCx) -> Result<StepState> {
        let (topology, node) = find_or_gone(cx, &self.node.id).await?;
        if node.is_some() {
            let reason = format!("machine {} still exists and could use this replica again", self.node.id);
            return Ok(StepState::Blocked(vec![Refusal::new("machine-exists", reason).with_fix("Destroy it first")]));
        }
        match refusals_of(self.leftovers(cx, &topology).await)? {
            Err(refusals) => Ok(StepState::Blocked(refusals)),
            Ok((found, strangers)) if found.is_empty() => {
                if !strangers.is_empty() {
                    let message = format!(
                        "Keeper still has {} replicas that no server uses. If their machines are gone for good, run: {}",
                        strangers.len(),
                        strangers.join("; ")
                    );
                    cx.events.emit(Event::Warning { message });
                }
                Ok(StepState::Done)
            }
            Ok(_) => {
                let allowed = refusals_of(self.allowed(cx, &topology).await)?;
                Ok(allowed.map_or_else(StepState::Blocked, |()| StepState::Ready))
            }
        }
    }
}

fn why(report: &NodeReport) -> &str {
    match &report.server {
        Some(Err(why)) => why,
        _ => "it did not answer",
    }
}

#[async_trait]
impl Step for ForgetReplica {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        let (shard, replica) = (self.node.shard.as_deref(), self.node.replica.as_deref());
        format!("Forget replica {} of shard {} in Keeper", replica.unwrap_or("-"), shard.unwrap_or("-"))
    }

    fn danger(&self) -> Danger {
        Danger::Destructive
    }

    fn timeout(&self) -> Duration {
        35 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        patiently(cx, self.id(), || self.look(cx), blocked_by).await
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let begun = tokio::time::Instant::now();
        until(cx, &self.id, "Keeper to forget the replica", (30 * MINUTE, 2 * SECOND), || async {
            let topology = cx.cloud.topology(&cx.cluster).await?;
            let (found, _) = self.leftovers(cx, &topology).await?;
            let online: Vec<_> = found
                .iter()
                .filter(|l| l.online)
                .map(|l| format!("the replica of {} is still online", l.what))
                .collect();
            if !online.is_empty() || found.is_empty() {
                return Ok(online);
            }
            if let Err(refusals) = refusals_of(self.allowed(cx, &topology).await)? {
                // A peer that was silent may answer again soon. For anything else somebody has to do something.
                if begun.elapsed() < 5 * MINUTE {
                    return Err(Error::Refused(refusals));
                }
                return Err(Error::Halted { next: self.id.clone(), refusals });
            }
            for leftover in &found {
                // It removes one node of Keeper for each part and queue entry of the replica.
                let drop = Query::new(leftover.drop.clone()).with_timeout(5 * MINUTE);
                still_ours(cx, &self.id).await?;
                cx.sql.execute(&leftover.on, &drop).await?;
            }
            let (left, _) = self.leftovers(cx, &topology).await?;
            Ok(left.iter().map(|l| format!("Keeper still knows the replica of {}", l.what)).collect())
        })
        .await
    }
}
