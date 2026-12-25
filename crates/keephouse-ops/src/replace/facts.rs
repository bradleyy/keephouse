//! What is true about the node that goes, and what an earlier run of the same replacement left behind.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_bootstrap::Version;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{
    DataDisk, DiskKind, Error, Node, NodeId, NodeState, Phase, Refusal, Result, Role, Topology, tags,
};
use keephouse_keeper::Ensemble;
use keephouse_server::system::{self, ClusterMember, Replica};
use serde::Deserialize;
use tokio::time::{Instant, sleep, timeout};

use crate::begin::OperationId;
use crate::observe::{self, Activity, Service, ensemble, find_or_gone, listeners, service_state, shard_peers};
use crate::scale::{next_keeper_id, own_keeper_ids};
use crate::version::{self, Release};

/// Tags on the new machine. A later run needs them when the old machine cannot be asked any more: the
/// provider forgets a terminated one after a while, and a disk between two machines is on neither.
///
/// The old machine gets this one too, because the new one can be the one that is forgotten.
pub(crate) const MOVES_DISK: &str = "keephouse-op:moves-disk";
/// The operation for which the new server has got every table and every part, and clients. The provider cannot
/// tell: without a load balancer it counts every machine as in traffic.
pub(crate) const SERVES: &str = "keephouse-op:serves";
pub(super) const OLD_REPLICA: &str = "keephouse-op:replaces-replica";
pub(super) const OLD_KEEPER: &str = "keephouse-op:replaces-keeper";

/// How long a machine may stay silent before it counts as dead. Commands fail for a moment now and then.
const SILENCE: Duration = Duration::from_secs(45);
const ANSWER: Duration = Duration::from_secs(20);

/// What the node that goes can still do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Condition {
    /// ClickHouse answers. For a node with only Keeper: the machine does.
    Answers,
    /// An earlier run died right after it closed the ports, and locked itself out.
    LockedOut,
    /// This operation has emptied and stopped it.
    Drained,
    /// The machine answers, and ClickHouse on it is down.
    Down,
    /// The machine should run and does not answer.
    Silent,
    Off,
    /// Terminated.
    Gone,
}

/// How the node is replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Way {
    /// The same replica on a new machine, with the same disk and the same name.
    MoveDisk { disk: String },
    /// A new replica gets everything while the old one still serves.
    TakeOver,
    /// The old replica is lost. A new one gets everything from the others.
    Rebuild,
    /// The node runs only Keeper, whose data comes by itself.
    KeeperOnly,
}

/// What the new node is called.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Identity {
    pub name: String,
    pub host: String,
    pub replica: Option<String>,
    pub keeper_id: Option<u32>,
}

pub(super) enum Found {
    /// The replacement has happened already.
    Finished {
        old: Box<Node>,
        new: Box<Node>,
    },
    Open(Box<Facts>),
}

pub(super) struct Facts {
    pub topology: Topology,
    pub old: Node,
    pub condition: Condition,
    /// The machine that an earlier run of this operation launched.
    pub new: Option<Node>,
    /// That one had everything and got clients.
    pub new_serves: bool,
    /// Machines that earlier runs launched and that are gone.
    pub lost: Vec<Node>,
    pub ensemble: Ensemble,
    survey: Survey,
}

fn tag<'a>(node: &'a Node, key: &str) -> Option<&'a str> {
    node.tags.get(key).map(String::as_str).filter(|value| !value.is_empty())
}

pub(super) async fn read(cx: &OpCx, operation: &OperationId) -> Result<Found> {
    let name = operation.subject();
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let ours = |n: &&Node| tag(n, tags::OP_LAUNCHED_BY) == Some(operation.as_str());
    // Whichever run launched them, nobody has finished what they were for.
    let same_command = |n: &&Node| {
        let id = n.operation.as_deref().and_then(OperationId::parse);
        id.is_some_and(|id| id.kind() == operation.kind() && id.subject() == name)
    };
    let lost = |topology: &Topology| -> Vec<Node> {
        let gone = topology.nodes.iter().filter(|n| n.state == NodeState::Terminated);
        // The old machine has the id too, and an earlier operation may have launched it.
        let by_that = |n: &&Node| tag(n, tags::OP_LAUNCHED_BY).is_some_and(|by| n.operation.as_deref() == Some(by));
        gone.filter(by_that).filter(same_command).cloned().collect()
    };

    let launched = one(topology.live().filter(ours), name)?.cloned();
    if let Some(node) = launched.as_ref().filter(|n| n.phase == Phase::Retiring) {
        let reason = format!("the new machine {} was given up and is being removed", node.name);
        return Err(Refusal::new("being-removed", reason)
            .with_fix(format!("Finish that first: run the command that removes {} again", node.name))
            .into());
    }
    let dead = lost(&topology).pop();
    let old = if let Some(launched) = &launched {
        Some(replaced_by(&topology, launched, name))
    } else if let Some(node) = one(topology.live().filter(|n| n.name == name), name)? {
        Some(node.clone())
    } else if let Some(dead) = &dead {
        Some(replaced_by(&topology, dead, name))
    } else {
        // An older machine of that name may have been replaced long ago.
        let dead = topology.nodes.iter().filter(|n| n.name == name);
        dead.max_by_key(|n| n.launched_at).cloned()
    };
    if let Some(old) = old.as_ref().filter(|old| topology.live().all(|n| n.id != old.id)) {
        let successor = topology.live().find(|n| tag(n, tags::OP_REPLACES) == Some(old.id.as_str()));
        if let Some(new) = successor.filter(|n| n.phase == Phase::Active && tag(n, tags::OP_ID).is_none()) {
            return Ok(Found::Finished { old: Box::new(old.clone()), new: Box::new(new.clone()) });
        }
    }

    let condition = match &old {
        Some(old) => condition(cx, old, operation).await?,
        None => Condition::Gone,
    };
    // Finding out may have taken a while.
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let ensemble = steady_ensemble(cx, &topology).await?;
    let silent = old.as_ref().filter(|_| condition == Condition::Silent);
    let survey = Survey::read(cx, &topology, silent).await?;
    let old = match old {
        None => survey.reconstruct(&topology, &ensemble, name)?,
        Some(old) => {
            let is_new = condition == Condition::Gone && launched.is_none() && dead.is_none();
            if is_new && !survey.knows(&topology, &ensemble, &old) {
                let reason = format!("{name} ({}) is terminated, and nothing in the cluster refers to it", old.id);
                return Err(Refusal::new("already-forgotten", reason)
                    .with_fix("If the shard needs another replica, add one with `kh node add`")
                    .into());
            }
            topology.nodes.iter().find(|n| n.id == old.id).cloned().unwrap_or(old)
        }
    };
    // A machine that is not listed any more is as gone as a terminated one.
    let state = if condition == Condition::Gone { NodeState::Terminated } else { old.state };
    let old = Node { state, ..old };
    let new = one(topology.live().filter(ours), name)?.cloned();
    let new_serves = new.as_ref().is_some_and(|n| tag(n, SERVES) == Some(operation.as_str()));
    let lost = lost(&topology);
    Ok(Found::Open(Box::new(Facts { topology, old, condition, new, new_serves, lost, ensemble, survey })))
}

fn one<'a>(mut found: impl Iterator<Item = &'a Node>, name: &str) -> Result<Option<&'a Node>> {
    match (found.next(), found.next()) {
        (Some(one), Some(two)) => {
            Err(Refusal::new("ambiguous-node", format!("both {} and {} are called `{name}`", one.id, two.id))
                .with_fix("Find out which of them is in use, and give the other one another Name tag")
                .into())
        }
        (found, _) => Ok(found),
    }
}

/// The node whose place a machine took. When the provider has forgotten it, the tags say what it was.
fn replaced_by(topology: &Topology, new: &Node, name: &str) -> Node {
    let id = tag(new, tags::OP_REPLACES).unwrap_or_default();
    if let Some(old) = topology.nodes.iter().find(|n| n.id.as_str() == id) {
        return old.clone();
    }
    let keeper_id = tag(new, OLD_KEEPER).and_then(|id| id.parse().ok());
    Node {
        id: NodeId::new(id),
        name: name.to_owned(),
        host: String::new(),
        replica: tag(new, OLD_REPLICA).map(Into::into),
        keeper_id,
        data_disks: None,
        address: None,
        phase: Phase::Active,
        operation: None,
        state: NodeState::Terminated,
        tags: new.tags.iter().filter(|(key, _)| *key == tags::CLUSTER).map(|(k, v)| (k.clone(), v.clone())).collect(),
        ..new.clone()
    }
}

async fn condition(cx: &OpCx, old: &Node, operation: &OperationId) -> Result<Condition> {
    let service = if old.has_role(Role::Server) { Service::Server } else { Service::Keeper };
    let deadline = Instant::now() + SILENCE;
    loop {
        let (_, Some(node)) = find_or_gone(cx, &old.id).await? else { return Ok(Condition::Gone) };
        let node = &node;
        if matches!(node.state, NodeState::Stopped | NodeState::Stopping) {
            return Ok(Condition::Off);
        }
        let state = timeout(ANSWER, service_state(cx.exec.as_ref(), node, service)).await;
        let last = match state {
            Ok(Ok(_)) if service == Service::Keeper => return Ok(Condition::Answers),
            Ok(Ok(state)) => {
                let stopped = state.was_stopped_by(operation.as_str());
                match state.activity {
                    Activity::Stopped | Activity::Stopping if stopped => return Ok(Condition::Drained),
                    Activity::Stopped => return Ok(Condition::Down),
                    _ => {}
                }
                match timeout(ANSWER, system::server(cx.sql.as_ref(), node)).await {
                    Ok(Ok(_)) => return Ok(Condition::Answers),
                    _ if operation.owns(node) && is_locked_out(cx, node).await => return Ok(Condition::LockedOut),
                    Ok(Err(error)) => Condition::hangs(node, &brief(error)),
                    Err(_) => Condition::hangs(node, "no answer in time"),
                }
            }
            silence => {
                // SQL may have a way of its own to a machine that takes no commands.
                let asked = timeout(ANSWER, system::server(cx.sql.as_ref(), node));
                if service == Service::Server && matches!(asked.await, Ok(Ok(_))) {
                    let why = silence.map_or(None, Result::err).map(brief);
                    Condition::takes_no_commands(node, why.as_deref().unwrap_or("no answer in time"))
                } else {
                    Ok(Condition::Silent)
                }
            }
        };
        if Instant::now() >= deadline {
            return last;
        }
        sleep(Duration::from_secs(3)).await;
    }
}

impl Condition {
    fn hangs(node: &Node, why: &str) -> Result<Self> {
        let reason = format!("ClickHouse on {} runs and does not answer: {why}", node.name);
        Err(Refusal::new("server-hangs", reason)
            .with_fix(format!(
                "If it is starting or stopping, wait for that. Otherwise stop clickhouse-server on {} by hand, then \
                 run the command again",
                node.name
            ))
            .into())
    }

    fn takes_no_commands(node: &Node, why: &str) -> Result<Self> {
        let (name, id) = (&node.name, &node.id);
        let reason =
            format!("ClickHouse on {name} serves, and its machine takes no commands, so nobody can empty it: {why}");
        Err(Refusal::new("no-commands", reason)
            .with_fix(format!(
                "Repair the way to machine {id}, on EC2 that is the SSM agent. If you give it up although it serves, \
                 stop it at the provider first. Then run the command again"
            ))
            .into())
    }
}

async fn is_locked_out(cx: &OpCx, node: &Node) -> bool {
    let ports = listeners(cx.exec.as_ref(), node).await;
    ports.is_ok_and(|ports| !ports.any_open(&ports.native) && !ports.any_open(&ports.http))
}

/// The leadership may be moving at this moment.
async fn steady_ensemble(cx: &OpCx, topology: &Topology) -> Result<Ensemble> {
    let deadline = Instant::now() + SILENCE;
    loop {
        match ensemble(cx, topology).await {
            Err(Error::Refused(_)) if Instant::now() < deadline => sleep(Duration::from_secs(3)).await,
            seen => return seen,
        }
    }
}

/// What the servers that answer say about who belongs to the cluster.
struct Survey {
    servers: BTreeMap<NodeId, Seen>,
    /// Hosts that `ON CLUSTER` statements were sent to in the last days, and replicas of `Replicated`
    /// databases. An empty server under such a name would run old statements.
    old_names: BTreeSet<String>,
}

struct Seen {
    version: String,
    shard: Option<String>,
    replicas: Vec<Replica>,
    lists: Vec<ClusterMember>,
}

impl Survey {
    async fn read(cx: &OpCx, topology: &Topology, silent: Option<&Node>) -> Result<Self> {
        let sql = cx.sql.as_ref();
        let running = |n: &&Node| n.state == NodeState::Running && silent.is_none_or(|silent| silent.id != n.id);
        let nodes: Vec<&Node> = topology.with_role(Role::Server).filter(running).collect();
        let ask = async |node: &Node| {
            let all = async {
                tokio::try_join!(system::server(sql, node), system::replicas(sql, node), system::clusters(sql, node))
            };
            let (server, replicas, mut lists) = timeout(ANSWER, all).await.ok()?.ok()?;
            lists.retain(|line| line.cluster == cx.clickhouse_cluster);
            let seen = Seen { version: server.version, shard: node.shard.clone(), replicas, lists };
            Some((node.id.clone(), seen))
        };
        let servers: BTreeMap<_, _> =
            join_all(nodes.iter().map(|node| ask(node))).await.into_iter().flatten().collect();
        let mut old_names = Ok(BTreeSet::new());
        for node in nodes.iter().filter(|n| servers.contains_key(&n.id)) {
            old_names = names_in_keeper(cx, node).await;
            if old_names.is_ok() {
                break;
            }
        }
        Ok(Self { servers, old_names: old_names? })
    }

    /// Whether anything still counts on this node, whose machine is gone.
    fn knows(&self, topology: &Topology, ensemble: &Ensemble, old: &Node) -> bool {
        if self.servers.is_empty() {
            // Nobody can say. What follows refuses for that reason.
            return true;
        }
        let is_free = topology.live().all(|n| n.host != old.host);
        let is_member = ensemble.members.iter().any(|m| Some(m.id) == old.keeper_id && m.host == old.host);
        let is_listed = self.servers.values().flat_map(|s| &s.lists).any(|line| line.host_name == old.host);
        let is_replica = old.replica.as_deref().is_some_and(|name| {
            let taken = topology.live().any(|n| n.shard == old.shard && n.replica.as_deref() == Some(name));
            !taken && self.servers.values().filter(|s| s.shard == old.shard).any(|s| s.registers(name))
        });
        is_member || is_free && is_listed || is_replica
    }

    /// The provider lists a terminated machine for an hour or so, and a node may be missed later. Then
    /// ClickHouse and Keeper still know what it was.
    fn reconstruct(&self, topology: &Topology, ensemble: &Ensemble, name: &str) -> Result<Node> {
        let is_free = |host: &str| topology.live().all(|n| n.host != host);
        let is_named = |host: &str| host == name || host.strip_prefix(name).is_some_and(|rest| rest.starts_with('.'));
        let shards: BTreeSet<&String> = self
            .servers
            .values()
            .filter(|s| s.registers(name))
            .filter_map(|s| s.shard.as_ref())
            .filter(|shard| {
                topology.live().all(|n| n.shard.as_ref() != Some(*shard) || n.replica.as_deref() != Some(name))
            })
            .collect();
        let mut hosts: BTreeSet<&str> = BTreeSet::new();
        for server in self.servers.values().filter(|s| s.shard.as_ref().is_some_and(|shard| shards.contains(shard))) {
            let own = server.lists.iter().find(|line| line.is_local).map(|line| line.shard_num);
            hosts.extend(server.lists.iter().filter(|l| Some(l.shard_num) == own).map(|l| l.host_name.as_str()));
        }
        hosts.extend(ensemble.members.iter().map(|m| m.host.as_str()).filter(|host| is_named(host)));
        hosts.retain(|host| is_free(host));
        let named = hosts.iter().copied().find(|host| is_named(host));
        let host = named.or_else(|| hosts.first().copied().filter(|_| hosts.len() == 1));
        let (shard, host) = match (shards.len(), host) {
            (0 | 1, Some(host)) => (shards.first().map(|shard| (*shard).clone()), host),
            _ => {
                return Err(Error::NotFound(format!(
                    "node `{name}`: no machine has that name, and ClickHouse and Keeper do not know exactly one \
                     replica or member of that name that is missing; it was"
                )));
            }
        };
        let keeper_id = ensemble.members.iter().find(|m| m.host == host).map(|m| m.id);
        let roles = [shard.as_ref().map(|_| Role::Server), keeper_id.map(|_| Role::Keeper)];
        Ok(Node {
            id: NodeId::new(format!("gone-{name}")),
            cluster: topology.cluster.clone(),
            name: name.to_owned(),
            roles: roles.into_iter().flatten().collect(),
            replica: shard.as_ref().map(|_| name.to_owned()),
            shard,
            keeper_id,
            host: host.to_owned(),
            address: None,
            phase: Phase::Active,
            operation: None,
            data_disks: None,
            zone: None,
            machine_type: None,
            image: None,
            state: NodeState::Terminated,
            launched_at: None,
            tags: BTreeMap::from([(tags::CLUSTER.to_owned(), topology.cluster.to_string())]),
        })
    }
}

impl Seen {
    fn registers(&self, replica: &str) -> bool {
        self.replicas.iter().any(|table| table.replica_is_active.contains_key(replica))
    }
}

pub(super) const OLD_NAMES: &str = "SELECT ifNull(q.host, '') AS name FROM system.distributed_ddl_queue AS q \
     UNION DISTINCT SELECT database_replica_name AS name FROM system.clusters";

async fn names_in_keeper(cx: &OpCx, node: &Node) -> Result<BTreeSet<String>> {
    #[derive(Deserialize)]
    struct Used {
        name: String,
    }
    let rows = cx.sql.query(node, &Query::new(OLD_NAMES)).await?.decode::<Used>()?;
    Ok(rows.into_iter().map(|row| row.name).collect())
}

/// Clusters in `remote_servers` that somebody else wrote and that have a host. Those of `Replicated`
/// databases follow the database.
pub(super) const OTHER_LISTS: &str = "SELECT DISTINCT cluster FROM system.clusters \
     WHERE host_name = {host:String} AND cluster != {own:String} AND database_replica_name = '' ORDER BY cluster";

impl Facts {
    /// The new replica has another name. A `Distributed` table over a list that still has the old one would
    /// keep rows for it for ever.
    pub async fn listed_elsewhere(&self, cx: &OpCx) -> Result<Vec<Refusal>> {
        #[derive(Deserialize)]
        struct List {
            cluster: String,
        }
        let query = Query::new(OTHER_LISTS).param("host", &self.old.host).param("own", &cx.clickhouse_cluster);
        let mut refusals = Vec::new();
        for server in self.topology.live().filter(|n| self.survey.servers.contains_key(&n.id)) {
            for List { cluster } in cx.sql.query(server, &query).await?.decode()? {
                let (host, on) = (&self.old.host, &server.name);
                let reason = format!("somebody has put {host} into the cluster `{cluster}` in remote_servers on {on}");
                let fix = format!(
                    "Run SYSTEM FLUSH DISTRIBUTED on the tables that use `{cluster}`, take {host} out of it, then run \
                     the command again. The new replica gets another name"
                );
                refusals.push(Refusal::new("listed-elsewhere", reason).with_fix(fix));
            }
        }
        Ok(refusals)
    }

    pub fn way(&self, policy: &RemovalPolicy) -> Result<Way> {
        let old = &self.old;
        if !old.has_role(Role::Server) {
            return Ok(Way::KeeperOnly);
        }
        let launched = self.new.as_ref().or(self.lost.last());
        // The provider may have forgotten the new machine that had the disk.
        let has_none = old.phase == Phase::Retiring && old.data_disks.as_ref().is_some_and(Vec::is_empty);
        let on_old = || tag(old, MOVES_DISK).filter(|_| has_none).map(Some);
        match launched.map(|n| tag(n, MOVES_DISK)).or_else(on_old) {
            // The disk may be on its way, and then neither machine has it.
            Some(Some(disk)) if self.new.is_some() || self.condition != Condition::Gone => {
                return Ok(Way::MoveDisk { disk: disk.to_owned() });
            }
            Some(None) if self.condition != Condition::Gone => return Ok(self.way_without_disk(policy)),
            _ if self.condition == Condition::Gone => return Ok(Way::Rebuild),
            _ => {}
        }
        let unclear = |rule: &str, reason: String| {
            Refusal::new(rule, reason).with_fix(
                "keephouse replaces nodes with one network disk or with local disks for their data. Correct the tags \
                 of the disks if they are wrong",
            )
        };
        match old.data_disks.as_deref() {
            None => Err(unclear("unknown-disks", format!("nobody knows which data disks {} has", old.name)).into()),
            Some([disk]) if disk.kind == DiskKind::Network => Ok(Way::MoveDisk { disk: disk.id.clone() }),
            Some(disks) if !disks.is_empty() && disks.iter().all(|d| d.kind == DiskKind::Local) => {
                Ok(self.way_without_disk(policy))
            }
            Some(disks) => {
                let count = disks.len();
                Err(unclear("unclear-disks", format!("{} has {count} data disks that could move", old.name)).into())
            }
        }
    }

    fn way_without_disk(&self, policy: &RemovalPolicy) -> Way {
        match self.condition {
            Condition::Silent | Condition::Off | Condition::Gone => Way::Rebuild,
            // It can still be started. Only the operator can say that its data does not matter.
            Condition::Down if policy.accept_unknown_parts => Way::Rebuild,
            _ => Way::TakeOver,
        }
    }

    /// The other replicas of the shard that run.
    pub fn peers(&self) -> Vec<&Node> {
        let mut peers = shard_peers(&self.topology, &self.old);
        let new = self.new.as_ref().map(|n| &n.id);
        peers.retain(|peer| peer.state == NodeState::Running && Some(&peer.id) != new);
        peers
    }

    /// One of them that answers.
    pub fn source(&self) -> Option<&Node> {
        self.peers().into_iter().find(|peer| self.survey.servers.contains_key(&peer.id))
    }

    pub fn is_member(&self, id: Option<u32>) -> bool {
        self.ensemble.members.iter().any(|m| Some(m.id) == id)
    }

    /// Whether the Keeper on the old node takes part. A dead member has to go before a new one comes, and
    /// a live one after that.
    pub fn old_member_is_up(&self) -> bool {
        self.old.keeper_id.is_some_and(|id| self.ensemble.up.contains(&id))
    }

    /// Keeper members that earlier runs have added and whose machines are gone. The provider forgets such a
    /// machine after a while. Then only the id shows that it was one of this operation.
    pub fn dead_members(&self, operation: &OperationId) -> Result<BTreeSet<u32>> {
        let own = own_keeper_ids(operation)?;
        let is_lost = |id: u32| self.lost.iter().any(|n| n.keeper_id == Some(id));
        let is_ours = |id: &u32| is_lost(*id) || own.contains(id);
        let is_dead = |id: &u32| self.topology.live().all(|n| n.keeper_id != Some(*id));
        Ok(self.ensemble.members.iter().map(|m| m.id).filter(is_ours).filter(is_dead).collect())
    }

    /// The machines of earlier runs that are gone and have left something in Keeper.
    pub fn leftovers(&self) -> Vec<&Node> {
        self.lost.iter().filter(|n| self.is_known(n)).collect()
    }

    /// Whether Keeper has ever heard of a machine that was launched for this. Before that it holds nothing.
    pub fn is_known(&self, node: &Node) -> bool {
        // The name of a moved node belongs to the node, not to the machine that was lost.
        let is_own = node.replica.is_some() && node.replica != self.old.replica;
        let registered = |name: &str| self.survey.servers.values().any(|s| s.shard == node.shard && s.registers(name));
        self.is_member(node.keeper_id) || is_own && node.replica.as_deref().is_some_and(registered)
    }

    /// What the new node is called. The same answer for the same cluster: a run that died right after the
    /// launch, before the provider lists the machine, asks for the same one again.
    pub fn identity(&self, way: &Way, operation: &OperationId) -> Result<Identity> {
        let of = |n: &Node| Identity {
            name: n.name.clone(),
            host: n.host.clone(),
            replica: n.replica.clone(),
            keeper_id: n.keeper_id.filter(|_| n.has_role(Role::Keeper)),
        };
        if let Some(launched) = &self.new {
            return Ok(of(launched));
        }
        let old = &self.old;
        if names_one_machine(&old.host) {
            let reason =
                format!("the other nodes reach {} as `{}`, which only its own machine has", old.name, old.host);
            return Err(Refusal::new("host-cannot-move", reason)
                .with_fix("Give every node a DNS name of its own, and use it in the configuration and the host tags")
                .into());
        }
        let keeper_id = if old.has_role(Role::Keeper) { Some(self.unused_keeper_id(operation)?) } else { None };
        if matches!(way, Way::MoveDisk { .. }) {
            return Ok(Identity { keeper_id, ..of(old) });
        }
        let taken = self.names_in_use();
        let (label, domain) = old.host.split_at(old.host.find('.').unwrap_or(old.host.len()));
        let (name, new_label) = (next_name(&old.name, &taken), next_name(label, &taken));
        let host = format!("{new_label}{domain}");
        let replica = old.replica.as_ref().map(|replica| match replica {
            r if *r == old.name => name.clone(),
            r if *r == old.host => host.clone(),
            r if r == label => new_label.clone(),
            r => next_name(r, &taken),
        });
        Ok(Identity { name, host, replica, keeper_id })
    }

    fn unused_keeper_id(&self, operation: &OperationId) -> Result<u32> {
        let nodes = self.topology.nodes.iter().chain([&self.old]).filter_map(|n| n.keeper_id);
        let used: BTreeSet<u32> = nodes.chain(self.ensemble.members.iter().map(|m| m.id)).collect();
        next_keeper_id(operation, &used)
    }

    /// The first part of every name that means a node here, or meant one in the last days.
    fn names_in_use(&self) -> BTreeSet<String> {
        let label = |name: &str| name.split('.').next().unwrap_or_default().to_owned();
        let mut taken = BTreeSet::new();
        for node in &self.topology.nodes {
            taken.extend([label(&node.name), label(&node.host)]);
            taken.extend(node.replica.as_deref().map(label));
        }
        for seen in self.survey.servers.values() {
            taken.extend(seen.replicas.iter().flat_map(|table| table.replica_is_active.keys()).map(|r| label(r)));
            taken.extend(seen.lists.iter().map(|line| label(&line.host_name)));
        }
        taken.extend(self.ensemble.members.iter().map(|m| label(&m.host)));
        taken.extend(self.survey.old_names.iter().map(|host| label(host)));
        taken
    }

    /// What the new node has to run.
    pub async fn release(&self, cx: &OpCx, way: &Way, operation: &OperationId) -> Result<Release> {
        let old = &self.old;
        let is_new = |id: &NodeId| self.new.as_ref().is_some_and(|new| new.id == *id);
        let mut servers = Vec::new();
        for node in self.topology.live().filter(|_| *way != Way::KeeperOnly) {
            if let Some(seen) = self.survey.servers.get(&node.id) {
                servers.push((node, seen.version.parse::<Version>()?));
            }
        }
        let is_silent = |id: &NodeId| *id == old.id && self.condition == Condition::Silent;
        let keepers = observe::keepers(&self.topology).into_iter().filter(|n| !is_new(&n.id) && !is_silent(&n.id));
        let keepers: Vec<Node> = keepers.filter(|_| old.has_role(Role::Keeper)).collect();
        let (own, keepers): (Vec<_>, Vec<_>) =
            version::running(cx, &keepers, Service::Keeper).await?.into_iter().partition(|(n, _)| n.id == old.id);

        // The version that an earlier run has chosen stays, because the disk may have been opened with it.
        let launched_here = |n: &&Node| tag(n, tags::OP_LAUNCHED_BY) == Some(operation.as_str());
        let marked = self
            .new
            .iter()
            .chain(&self.lost)
            .filter(launched_here)
            .chain([old].into_iter().filter(|n| operation.owns(n)));
        let noted = marked.filter_map(|n| tag(n, version::NOTED)).next();
        let of = |fits: &dyn Fn(&Node) -> bool| -> Vec<Version> {
            servers.iter().filter(|(n, _)| !is_new(&n.id) && fits(n)).map(|(_, version)| *version).collect()
        };
        let version = match (noted, way) {
            (Some(noted), _) => Some(noted.parse()?),
            // The disk needs the version that wrote it, or a newer one.
            (None, Way::MoveDisk { .. }) => match of(&|n| n.id == old.id).first() {
                Some(runs) => Some(*runs),
                None => of(&|_| true).into_iter().chain(self.installed_on_old(cx).await).max(),
            },
            (None, Way::TakeOver | Way::Rebuild) => of(&|n| n.shard == old.shard).into_iter().min(),
            (None, Way::KeeperOnly) => {
                let oldest = |nodes: &[(&Node, Version)]| nodes.iter().map(|(_, version)| *version).min();
                oldest(&keepers).or_else(|| oldest(&own))
            }
        };
        let whom = if *way == Way::KeeperOnly { "Keeper node" } else { "server" };
        let version = version.ok_or_else(|| version::unknown(whom))?;
        let beside = if *way == Way::KeeperOnly { &[][..] } else { &keepers };
        Release::new(cx, version, &servers, beside).await
    }

    /// ClickHouse may be down on a machine that still takes commands.
    async fn installed_on_old(&self, cx: &OpCx) -> Option<Version> {
        if matches!(self.condition, Condition::Silent | Condition::Off | Condition::Gone) {
            return None;
        }
        timeout(ANSWER, version::installed(cx, &self.old, Service::Server)).await.ok()?.ok()?.parse().ok()
    }

    /// The machine to copy type, network and disks from.
    pub fn model(&self) -> Result<&Node> {
        let old = &self.old;
        if let Some(live) = self.topology.live().find(|n| n.id == old.id) {
            return Ok(live);
        }
        let running = self.topology.live().filter(|n| n.state == NodeState::Running && n.phase == Phase::Active);
        // The same roles first: a machine for Keeper alone may be tiny.
        let fits = |n: &&Node| {
            let zone = old.zone.is_some() && n.zone == old.zone;
            (n.roles == old.roles, n.roles.is_superset(&old.roles), zone, n.shard == old.shard)
        };
        let model = running.max_by_key(fits).filter(|n| n.roles.is_superset(&old.roles) || !old.has_role(Role::Server));
        model.ok_or_else(|| {
            let reason = format!("{} is gone, and no other machine has its roles", old.name);
            Refusal::new("no-model", reason).with_fix("Add a node by hand first").into()
        })
    }

    pub fn has_disk(&self, node: &Node, disk: &str) -> bool {
        node.data_disks.iter().flatten().any(|d| d.id == disk)
    }
}

/// The disks that a new machine gets when it is made like this one.
pub(super) fn new_disk(model: &Node) -> Result<keephouse_bootstrap::Disk> {
    let disks: &[DataDisk] = model.data_disks.as_deref().unwrap_or_default();
    match disks {
        [disk] if disk.kind == DiskKind::Network => Ok(keephouse_bootstrap::Disk::New),
        [_, ..] if disks.iter().all(|d| d.kind == DiskKind::Local) => {
            let count = u8::try_from(disks.len()).unwrap_or(u8::MAX);
            Ok(keephouse_bootstrap::Disk::Local { count })
        }
        _ => {
            let reason = format!("a machine like {} would not have one network disk or local disks", model.name);
            Err(Refusal::new("unclear-disks", reason).with_fix("Correct the tags of its disks").into())
        }
    }
}

/// An address, or a name that EC2 derives from the address or the id of a machine.
fn names_one_machine(host: &str) -> bool {
    let label = host.split('.').next().unwrap_or_default();
    let is_hex = |id: &str| id.len() >= 8 && id.chars().all(|c| c.is_ascii_hexdigit());
    let is_address = |rest: &str| rest.replace('-', ".").parse::<IpAddr>().is_ok();
    host.is_empty()
        || host.parse::<IpAddr>().is_ok()
        || label.strip_prefix("ip-").is_some_and(is_address)
        || label.strip_prefix("i-").is_some_and(is_hex)
}

/// The same name with a number that is higher than any in use. A number that is free again may still
/// have work waiting for it in Keeper.
fn next_name(name: &str, taken: &BTreeSet<String>) -> String {
    let stem = name.trim_end_matches(|c: char| c.is_ascii_digit());
    let (stem, width) = if stem == name { (format!("{name}-"), 1) } else { (stem.to_owned(), name.len() - stem.len()) };
    let number = |other: &str| {
        let digits = other.strip_prefix(stem.as_str())?;
        digits.chars().all(|c| c.is_ascii_digit()).then(|| digits.parse::<u64>().ok())?
    };
    let highest = taken.iter().filter_map(|other| number(other)).chain(number(name)).max().unwrap_or(1);
    format!("{stem}{:0width$}", highest.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_name_has_the_next_number() {
        let taken = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<BTreeSet<_>>();
        for (name, others, wanted) in [
            ("s1r1", &["s1r2", "s2r7"][..], "s1r3"),
            ("s1r2", &["s1r1"], "s1r3"),
            ("s1r2", &["s1r9", "s1r"], "s1r10"),
            ("ch-009", &["ch-010"], "ch-011"),
            ("ch-99", &[], "ch-100"),
            ("ch", &["ch-1"], "ch-2"),
            ("ch", &["ch-2", "ch-x"], "ch-3"),
            ("7", &["8", "s9"], "9"),
        ] {
            assert_eq!(next_name(name, &taken(others)), wanted, "{name} {others:?}");
        }
    }

    #[test]
    fn some_names_belong_to_a_machine() {
        for host in
            ["", "10.0.0.4", "::1", "ip-10-0-0-4", "ip-10-0-0-4.ec2.internal", "i-0123456789abcdef0.ec2.internal"]
        {
            assert!(names_one_machine(host), "{host}");
        }
        for host in ["s1r1", "ch-1.prod.internal", "ip-server", "i-am-a-server", "clickhouse1"] {
            assert!(!names_one_machine(host), "{host}");
        }
    }
}
