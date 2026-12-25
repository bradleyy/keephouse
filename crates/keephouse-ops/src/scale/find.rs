//! Which node the operator means, also when its machine is gone.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::keeper::Member;
use keephouse_core::plan::OpCx;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeId, NodeState, Phase, Refusal, Result, Role, Topology, tags};
use keephouse_server::system;

use crate::begin::OperationId;
use crate::observe::{ensemble, hosts, replica_path};
use crate::replace;

/// The node with this name or id.
///
/// Providers forget a destroyed machine after an hour or so. What it was in the cluster stays until somebody
/// takes it out, so ClickHouse and Keeper are asked too.
pub(super) async fn find(cx: &OpCx, topology: &Topology, operation: &OperationId, wanted: &str) -> Result<Node> {
    if let Some(node) = topology.find(wanted) {
        return Ok(node.clone());
    }
    // The provider may have left it out of one answer.
    let topology = &cx.cloud.topology(&cx.cluster).await?;
    let named: Vec<_> = topology.live().filter(|n| n.name == wanted).collect();
    if !named.is_empty() {
        let ids: Vec<_> = named.iter().map(|n| n.id.as_str()).collect();
        let reason = format!("{} machines are called {wanted}: {}", ids.len(), ids.join(", "));
        return Err(Refusal::new("ambiguous-node", reason).with_fix("Give the id instead of the name").into());
    }
    // An earlier run may have come this far, or somebody has destroyed it by hand.
    if let Some(node) = topology.nodes.iter().filter(|n| n.name == wanted).max_by_key(|n| n.launched_at) {
        return Ok(node.clone());
    }
    let left = Left::read(cx, topology).await?;
    left.node(topology, operation, wanted)?.ok_or_else(|| left.not_found(topology, wanted))
}

/// What the cluster still has of machines that nobody lists.
struct Left {
    /// Inactive replicas, by shard and name. The value is the host that Keeper has for them.
    replicas: BTreeMap<(String, String), Option<String>>,
    /// Keeper members, by host.
    members: BTreeMap<String, u32>,
    /// Shards that nobody could be asked about.
    unknown: BTreeMap<String, String>,
}

impl Left {
    async fn read(cx: &OpCx, topology: &Topology) -> Result<Self> {
        let mut left = Self { replicas: BTreeMap::new(), members: BTreeMap::new(), unknown: BTreeMap::new() };
        let mut asked = BTreeSet::new();
        for server in topology.with_role(Role::Server) {
            let Some(shard) = server.shard.clone().filter(|shard| !asked.contains(shard)) else { continue };
            let answers = async {
                if server.state != NodeState::Running {
                    return Err(Error::NotFound(format!("a running server of shard {shard}")));
                }
                inactive(cx, topology, server, &shard).await
            };
            match answers.await {
                Ok(replicas) => {
                    left.unknown.remove(&shard);
                    left.replicas.extend(replicas.into_iter().map(|(name, host)| ((shard.clone(), name), host)));
                    asked.insert(shard);
                }
                Err(error) => drop(left.unknown.insert(shard, brief(error))),
            }
        }
        let members = ensemble(cx, topology).await?.members;
        let is_gone = |m: &Member| topology.live().all(|n| n.host != m.host && n.keeper_id != Some(m.id));
        left.members = members.into_iter().filter(is_gone).map(|m| (m.host, m.id)).collect();
        Ok(left)
    }

    /// Put together from a host or a replica with this name. A Keeper member can also be named by its id, as in
    /// the messages about it.
    fn node(&self, topology: &Topology, operation: &OperationId, wanted: &str) -> Result<Option<Node>> {
        let is_named =
            |host: &str| host == wanted || host.strip_prefix(wanted).is_some_and(|rest| rest.starts_with('.'));
        let fits = |((_, name), host): &(&(String, String), &Option<String>)| {
            name == wanted || host.as_deref().is_some_and(is_named)
        };
        let fitting: Vec<_> = self.replicas.iter().filter(fits).collect();
        if fitting.len() > 1 {
            let say = |((shard, name), host): &(&(String, String), &Option<String>)| {
                format!("{name} of shard {shard} on {}", host.as_deref().unwrap_or("an unknown host"))
            };
            let all: Vec<_> = fitting.iter().map(say).collect();
            let reason = format!("{wanted} can be any of these replicas without a machine: {}", all.join(", "));
            return Err(Refusal::new("ambiguous-node", reason).with_fix("Give the host instead of the name").into());
        }
        let replica = fitting.first().copied();
        let by_id = || self.members.iter().find(|(_, id)| id.to_string() == wanted).map(|(host, _)| host);
        let host = self.members.keys().find(|host| is_named(host));
        let host = host.or_else(|| replica?.1.as_ref()).or_else(|| by_id().filter(|_| replica.is_none()));
        let shard = replica.map(|((shard, _), _)| shard);
        let keeper_id = host.and_then(|host| self.members.get(host)).copied();
        if shard.is_none() && keeper_id.is_none() {
            return Ok(None);
        }
        let roles = [shard.map(|_| Role::Server), keeper_id.map(|_| Role::Keeper)];
        // The step that forgets a replica also finds those with another name, by the host.
        let replica = replica.map_or(wanted, |((_, name), _)| name);
        Ok(Some(Node {
            id: NodeId::new(format!("gone-{wanted}")),
            cluster: topology.cluster.clone(),
            name: wanted.to_owned(),
            roles: roles.into_iter().flatten().collect(),
            shard: shard.cloned(),
            replica: shard.map(|_| replica.to_owned()),
            keeper_id,
            host: host.map_or(wanted, String::as_str).to_owned(),
            address: None,
            phase: Phase::Retiring,
            operation: Some(operation.to_string()),
            data_disks: None,
            zone: None,
            machine_type: None,
            image: None,
            state: NodeState::Terminated,
            launched_at: None,
            tags: BTreeMap::from([(tags::CLUSTER.to_owned(), topology.cluster.to_string())]),
        }))
    }

    fn not_found(&self, topology: &Topology, wanted: &str) -> Error {
        let replicas = self.replicas.keys().map(|(shard, name)| format!("replica {name} of shard {shard}"));
        let members = self.members.iter().map(|(host, id)| format!("Keeper member {id} ({host})"));
        let left: Vec<_> = replicas.chain(members).collect();
        let mut notes: Vec<_> = self
            .unknown
            .iter()
            .map(|(shard, why)| format!("nobody could be asked about shard {shard}: {why}"))
            .collect();
        if !left.is_empty() {
            notes.push(format!(
                "no machine has {}; if one of them was this node, run the command with that name or number",
                left.join(", ")
            ));
        }
        let notes = if notes.is_empty() { String::new() } else { format!(" ({})", notes.join("; ")) };
        Error::NotFound(format!("node `{wanted}` in cluster `{}`{notes}", topology.cluster))
    }
}

/// The replicas in this server's shard that are not online and that no machine has, with their hosts.
async fn inactive(
    cx: &OpCx,
    topology: &Topology,
    server: &Node,
    shard: &str,
) -> Result<BTreeMap<String, Option<String>>> {
    let is_used =
        |name: &str| topology.live().any(|n| n.shard.as_deref() == Some(shard) && n.replica.as_deref() == Some(name));
    let mut paths = BTreeMap::new();
    let tables = system::replicas(cx.sql.as_ref(), server).await?;
    for table in &tables {
        for (name, _) in table.replica_is_active.iter().filter(|(name, active)| !**active && !is_used(name)) {
            paths.entry(name.as_str()).or_insert(table.zookeeper_path.as_str());
        }
    }
    let mut hosts = hosts(cx, paths.iter().map(|(name, path)| (server, (*path, *name)))).await?;
    Ok(paths.into_iter().map(|(name, path)| (name.to_owned(), hosts.remove(&replica_path(path, name)))).collect())
}

/// Whether an unfinished addition or replacement launched this machine, under a name of its own and without clients
/// so far. Then everything on it is a copy, and it can be given up with [`super::remove`].
///
/// A machine that a disk moves to has the name of the old one, and later its data.
pub(crate) fn is_half_made(node: &Node) -> bool {
    let has = |key: &str| node.tags.get(key).is_some_and(|value| !value.is_empty());
    let Some(id) = node.operation.as_deref().and_then(OperationId::parse) else { return false };
    let is_new = match id.kind() {
        super::ADD => true,
        replace::KIND => {
            let launched_by = node.tags.get(tags::OP_LAUNCHED_BY).map(String::as_str);
            launched_by == Some(id.as_str()) && !has(replace::MOVES_DISK) && !has(replace::SERVES)
        }
        _ => false,
    };
    is_new && node.phase != Phase::Active
}

/// Nodes that were launched for an addition, never came into service, and are gone. A machine that ended at
/// once may have been followed by another one of the same name.
pub(super) fn half_made(topology: &Topology) -> Vec<&Node> {
    let was_launched = |n: &&Node| n.tags.get(tags::OP_LAUNCHED_BY).is_some_and(|id| !id.is_empty());
    let is_gone = |n: &&Node| {
        n.state == NodeState::Terminated && n.phase == Phase::Joining && topology.live().all(|l| l.name != n.name)
    };
    let gone = topology.nodes.iter().filter(is_gone).filter(was_launched);
    gone.map(|n| (&n.name, n)).collect::<BTreeMap<_, _>>().into_values().collect()
}
