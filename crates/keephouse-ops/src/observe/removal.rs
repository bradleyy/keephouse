use std::collections::BTreeSet;

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::guard::{RemovalObservation, RemovalPolicy};
use keephouse_core::plan::OpCx;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{DiskKind, Error, Moment, Node, NodeId, NodeState, Refusal, Result, Role, Topology, tags};
use keephouse_server::system;
use tokio::time::timeout;

use super::{PATIENCE, Service, ensemble, keepers, service_state, shard_peers};
use crate::begin::OperationId;

/// What is known about the data on the node that goes.
enum Data {
    /// It answers.
    Alive,
    /// Only these tables are left on this machine alone, apart from the parts that Keeper lists: this
    /// operation emptied and stopped its server and has seen how that ended, or its machine is gone,
    /// or its disk is in use elsewhere.
    Settled(BTreeSet<String>),
    /// It is silent. Tables that do not replicate cannot be ruled out.
    Unknown,
}

/// The rule of a refusal that may be gone in a moment: see [`or_late`].
pub(crate) const PEER_LATE: &str = "peer-late";

/// Asks only the nodes that have just answered. Every question to a silent one would take its full
/// time, and the first answers would be too old to act on before the last one came.
struct Answering<'a> {
    sql: &'a dyn Sql,
    silent: BTreeSet<NodeId>,
}

impl Answering<'_> {
    fn check(&self, node: &Node) -> Result<()> {
        if self.silent.contains(&node.id) {
            return Err(Error::Timeout { what: format!("ClickHouse on {}", node.name), after: PATIENCE });
        }
        Ok(())
    }
}

#[async_trait]
impl Sql for Answering<'_> {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.check(node)?;
        self.sql.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.check(node)?;
        self.sql.execute(node, query).await
    }
}

/// Which of these servers do not answer now.
async fn silent(sql: &dyn Sql, nodes: impl Iterator<Item = &Node>) -> BTreeSet<NodeId> {
    let ask = |node| async move {
        let answers = node_runs(node) && matches!(timeout(PATIENCE, system::server(sql, node)).await, Ok(Ok(_)));
        (!answers).then(|| node.id.clone())
    };
    join_all(nodes.map(ask)).await.into_iter().flatten().collect()
}

fn node_runs(node: &Node) -> bool {
    node.state == NodeState::Running
}

/// Whether the data disk of the node is in use by another machine, so that nothing is lost with it.
///
/// # Errors
/// When the machine has more disks than that one. What is on them would be lost, and nobody has looked.
pub(crate) fn has_moved(topology: &Topology, node: &Node, disk: &str) -> Result<bool> {
    let uses = |n: &Node| n.data_disks.iter().flatten().any(|d| d.id == disk);
    if uses(node) || !topology.live().any(uses) {
        return Ok(false);
    }
    // A machine that is off has lost what was on its local disks.
    let holds_data = |d: &&keephouse_core::DataDisk| d.kind != DiskKind::Local || node_runs(node);
    let left = match &node.data_disks {
        Some(disks) => disks.iter().filter(holds_data).map(|d| d.id.as_str()).collect::<Vec<_>>().join(", "),
        None => "a disk that the provider does not show".to_owned(),
    };
    if left.is_empty() {
        return Ok(true);
    }
    let reason = format!("the machine of {} may still have data on {left}", node.name);
    Err(Refusal::new("disk-left", reason)
        .with_fix("Look what is on it. Move it or detach it at the provider, then run the command again")
        .into())
}

/// Gather what [`keephouse_core::guard`] needs to decide whether `node` may go, from the node, every
/// peer and Keeper. `node` may be terminated already. `moved_disk` is its data disk when the operation
/// gave that to another machine.
///
/// # Errors
/// When Keeper or a peer that has just answered cannot be asked, or the machine has another data disk
/// than the one that moved. What is unknown about the node itself is part of the observation.
pub async fn observe_removal(
    cx: &OpCx,
    topology: &Topology,
    node: &Node,
    operation: &OperationId,
    moved_disk: Option<&str>,
) -> Result<RemovalObservation> {
    // The oldest answer decides how long a permit is good for.
    let observed_at = Moment::now();
    let peers: Vec<_> = shard_peers(topology, node).into_iter().cloned().collect();
    let lost = async {
        let sql = cx.sql.as_ref();
        let sql = Answering { sql, silent: silent(sql, peers.iter().chain([node])).await };
        let is_alive = !sql.silent.contains(&node.id);
        keephouse_schema::observe_removal(&sql, node, &peers).await.map(|lost| (lost, is_alive))
    };
    let (lost, service, keeper_member, is_server) = tokio::join!(
        lost,
        timeout(PATIENCE, service_state(cx.exec.as_ref(), node, Service::Server)),
        is_keeper_member(cx, topology, node),
        is_server(cx, topology, node),
    );
    let (mut lost, is_alive) = lost?;
    let is_server = is_server?;
    let has_moved = moved_disk.map(|disk| has_moved(topology, node, disk)).transpose()? == Some(true);
    let data = if has_moved || node.state == NodeState::Terminated {
        Data::Settled(BTreeSet::new())
    } else if is_alive {
        Data::Alive
    } else {
        match service {
            Ok(Ok(state)) if node_runs(node) => {
                let stop = state.proven_stop(operation.as_str());
                stop.map_or(Data::Unknown, |stop| Data::Settled(stop.holds.clone()))
            }
            _ => Data::Unknown,
        }
    };
    match data {
        Data::Alive => {}
        Data::Settled(holds) => {
            // The guesses from its peers are not needed. What it says itself still counts.
            let is_own_word = |what: &String| what.ends_with("(detached part)") || what.starts_with("whatever else ");
            let own_words = std::mem::take(&mut lost.unreplicated_tables).into_iter().filter(is_own_word);
            lost.unreplicated_tables =
                holds.into_iter().chain(own_words).collect::<BTreeSet<_>>().into_iter().collect();
            lost.parts_only_here = Some(0);
        }
        Data::Unknown => lost.parts_only_here = None,
    }
    if !is_server {
        lost.parts_only_here = Some(0);
    }
    Ok(RemovalObservation {
        cluster: topology.cluster.clone(),
        node: node.id.clone(),
        node_cluster_tag: node.tags.get(tags::CLUSTER).cloned(),
        is_server,
        peers: lost.peers,
        shard_replicated_tables: lost.shard_replicated_tables,
        sees_every_table: lost.sees_every_table,
        unreplicated_tables: lost.unreplicated_tables,
        rows_waiting: lost.rows_waiting,
        parts_only_here: lost.parts_only_here,
        parts_peers_still_need: lost.parts_peers_still_need,
        keeper_member: keeper_member?,
        observed_at,
    })
}

/// What the guard has against it, and which peers are late when no peer is healthy enough. After a lost replica is
/// forgotten, its peers still have to agree that its parts are gone, and until then they are late although nothing is
/// lost any more. Time does not help while parts are lost that the operator has not given up.
pub(crate) fn or_late(
    mut refusals: Vec<Refusal>,
    seen: &RemovalObservation,
    topology: &Topology,
    policy: &RemovalPolicy,
) -> Vec<Refusal> {
    let has = |rule: &str| refusals.iter().any(|refusal| refusal.rule == rule);
    if has("last-healthy-replica") && !has("parts-peers-need") {
        refusals.extend(seen.peers.iter().filter_map(|peer| {
            let delay = peer.max_delay_secs.filter(|delay| *delay > policy.max_peer_delay_secs)?;
            let name = topology.live().find(|node| node.id == peer.node).map(|node| &node.name)?;
            let late = Refusal::new(PEER_LATE, format!("{name} is {delay}s behind"));
            Some(late.with_fix("Wait until it has caught up, then run the command again"))
        }));
    }
    refusals
}

/// By its tag, or because another server has it in its cluster list.
async fn is_server(cx: &OpCx, topology: &Topology, node: &Node) -> Result<bool> {
    if node.has_role(Role::Server) {
        return Ok(true);
    }
    let servers: Vec<_> = topology.with_role(Role::Server).filter(|n| n.state == NodeState::Running).collect();
    let mut failed = None;
    let mut asked = false;
    let ask = |server| timeout(PATIENCE, system::clusters(cx.sql.as_ref(), server));
    for list in join_all(servers.into_iter().map(ask)).await {
        let silent = |_| Err(Error::Timeout { what: "the cluster list of a server".into(), after: PATIENCE });
        match list.unwrap_or_else(silent) {
            Ok(list) if list.iter().any(|c| c.cluster == cx.clickhouse_cluster && c.host_name == node.host) => {
                return Ok(true);
            }
            Ok(_) => asked = true,
            Err(error) => failed = Some(error),
        }
    }
    match failed {
        Some(error) if !asked => Err(error),
        _ => Ok(false),
    }
}

/// Whether the ensemble counts on this very machine.
async fn is_keeper_member(cx: &OpCx, topology: &Topology, node: &Node) -> Result<bool> {
    let ensemble = ensemble(cx, topology).await?;
    // A machine that took over the disk also took over the member.
    let taken_over = keepers(topology).iter().any(|other| {
        other.keeper_id == node.keeper_id && other.tags.get(tags::OP_REPLACES).is_some_and(|id| id == node.id.as_str())
    });
    let is_member = |member: &keephouse_core::keeper::Member| match node.keeper_id {
        Some(id) => member.id == id && !taken_over,
        None => node.has_role(Role::Keeper) && member.host == node.host,
    };
    Ok(ensemble.members.iter().any(is_member))
}
