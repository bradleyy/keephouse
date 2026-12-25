//! Add a node to the cluster, or remove one.
//!
//! [`add`] and [`remove`] look at the cluster, change nothing, and give back a plan or the reasons why
//! there is none. Planned again after a crash, with the same [`OperationId`], they give the same plan,
//! and what is done already is skipped.
//!
//! A new replica gets its tables and all their data first. Only then do the other servers list it, and
//! last come the clients. A node that leaves goes the other way: first no server and no client sends it
//! anything, then it hands over what only it has, and only then is it destroyed.
//!
//! [`begin_removal`] takes the lock for [`remove`]. It also takes over a node that an unfinished [`add`] or
//! [replacement](crate::replace) has launched, so one that cannot be finished is given up by removing its node.
//!
//! To show a plan before anybody takes the lock, make it from [`preview`](crate::begin::preview) or
//! [`preview_removal`].
//!
//! ```no_run
//! # use keephouse_core::{Result, config::NewNodes, plan::OpCx};
//! # use keephouse_ops::begin::{MigrationLock, begin};
//! # use keephouse_ops::scale::{self, NewNode, NewRoles};
//! # async fn example(cx: OpCx, settings: NewNodes, migrations: &'static dyn MigrationLock) -> Result<()> {
//! let roles = NewRoles::Server { shard: "1".into() };
//! let begun = begin(cx, scale::ADD, &roles.subject(), "host 1", migrations).await?;
//! let user_data = |new: &NewNode| new.spec(settings.clone())?.user_data();
//! let plan = scale::add(&begun.cx, &begun.topology, &begun.operation, &roles, &user_data).await;
//! match plan {
//!     Ok(plan) => begun.execute(&plan).await,
//!     Err(error) => {
//!         begun.release().await;
//!         Err(error)
//!     }
//! }
//! # }
//! ```

mod find;
mod names;
mod only_here;
mod patient;
mod queues;
#[cfg(test)]
pub(crate) use queues::QUEUES;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub(crate) use find::is_half_made;
use find::{find, half_made};
use keephouse_bootstrap::{Disk, Layout, NodeSpec, ServerSpec};
use keephouse_core::cloud::LaunchRequest;
use keephouse_core::config::NewNodes;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::keeper::Member;
use keephouse_core::plan::{OpCx, Plan, Step};
use keephouse_core::sql::Query;
use keephouse_core::{
    ClusterName, DiskKind, Error, Node, NodeId, NodeState, Phase, Refusal, Result, Role, Topology, tags,
};
use keephouse_keeper::Ensemble;
use keephouse_schema::LostParts;
use keephouse_server::system;
use names::Names;
pub use names::new_keeper_id;
pub(crate) use names::{next_keeper_id, own_keeper_ids};
use only_here::CheckOnlyHere;
use patient::Patient;
use queues::SendQueued;
use serde::Deserialize;

use crate::begin::{self, Begun, MigrationLock, OperationId, Preview, begin};
use crate::observe::{Service, ensemble, is_unknown, keeps_rows_alone, server_facts, shard_peers};
use crate::replace;
use crate::steps::{
    AddKeeper, CanReload, Change, CheckFit, CheckRemovable, CloseListeners, CopySchema, Finish, Flush, ForgetReplica,
    HandOver, JoinTraffic, Launch, LeaveTraffic, Mark, MoveName, Named, RemoveKeeper, StartService, StopService,
    Target, Terminate, UpdateClusterLists, UpdateLists, WaitBoot, WaitComplete, WaitDdl, WaitQuiet, last_in_traffic,
};
use crate::version::{self, Release};

/// The kind for [`crate::begin::begin`] that goes with [`add`]. The subject is [`NewRoles::subject`].
pub const ADD: &str = "add";
/// The kind of [`remove`]. [`begin_removal`] knows what goes with it.
pub const REMOVE: &str = "remove";

const RAFT_PORT: u16 = 9234;

/// Copying a replica takes as long as its data needs over the network.
const COPY: Duration = Duration::from_secs(7 * 24 * 3600);
/// Running queries of clients may take this long to end.
const QUERIES: Duration = Duration::from_secs(3600);

/// What a new node does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NewRoles {
    /// One more replica of a shard.
    Server {
        shard: String,
    },
    /// One more member of the Keeper ensemble.
    Keeper,
    Both {
        shard: String,
    },
}

impl NewRoles {
    /// What an interrupted run is found by.
    #[must_use]
    pub fn subject(&self) -> String {
        match self {
            Self::Server { shard } => format!("shard {shard}"),
            Self::Keeper => "keeper".into(),
            Self::Both { shard } => format!("shard {shard} + keeper"),
        }
    }

    fn shard(&self) -> Option<&str> {
        match self {
            Self::Server { shard } | Self::Both { shard } => Some(shard),
            Self::Keeper => None,
        }
    }

    fn has_keeper(&self) -> bool {
        !matches!(self, Self::Server { .. })
    }
}

/// The machine that [`add`] launches, for whoever writes its user data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewNode {
    pub cluster: ClusterName,
    pub name: String,
    /// Name the other nodes will reach it by.
    pub host: String,
    pub server: Option<NewServer>,
    pub keeper_id: Option<u32>,
    /// What its shard runs, or the Keeper nodes when it joins only them, like `26.8.74.6`.
    pub version: String,
    /// The servers that are in service, and the Keeper members including this one.
    pub layout: Layout,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewServer {
    pub shard: String,
    pub replica: String,
    pub disk: Disk,
}

impl NewNode {
    /// For machines that `keephouse-bootstrap` sets up. The settings must be those of the nodes that are there
    /// already.
    ///
    /// # Errors
    /// When the other nodes run a version that cannot be installed by its number.
    pub fn spec(&self, settings: NewNodes) -> Result<NodeSpec> {
        let server = self.server.clone().map(|NewServer { shard, replica, disk }| ServerSpec { shard, replica, disk });
        Ok(NodeSpec {
            cluster: self.cluster.clone(),
            host: self.host.clone(),
            version: self.version.parse()?,
            server,
            keeper_id: self.keeper_id,
            layout: self.layout.clone(),
            settings,
        })
    }
}

/// Plan one more node, which is a copy of an existing machine with a new name, an empty disk and, for a
/// Keeper member, an id that was never used.
///
/// `user_data` turns the new node into what its machine runs at its first boot, and must give the same
/// text for the same node.
///
/// # Errors
/// [`Error::Refused`] when there is no such shard, no machine to copy, no name to go by, or when nobody knows
/// which version the new node needs. Any other error means that the cluster could not be asked.
pub async fn add(
    cx: &OpCx,
    topology: &Topology,
    operation: &OperationId,
    roles: &NewRoles,
    user_data: &(dyn Fn(&NewNode) -> Result<String> + Sync),
) -> Result<Plan> {
    let model = model(topology, roles)?;
    let members = ensemble(cx, topology).await?.members;
    // An earlier run may have launched the machine already, and then it has its names. A machine that is gone
    // leaves a replica and a Keeper member behind, so the next one gets names of its own.
    let mine = topology.live().find(|n| n.tags.get(tags::OP_LAUNCHED_BY).is_some_and(|id| id == operation.as_str()));
    if let Some(node) = mine.filter(|n| n.phase == Phase::Retiring) {
        return Err(Refusal::new("being-removed", format!("{} was given up and is being removed", node.name))
            .with_fix(format!("Finish that first: run the command that removes {} again", node.name))
            .into());
    }
    let release = release(cx, topology, roles, mine).await?;
    let half_made = half_made(topology);
    let names = match mine {
        Some(node) => Names::of(node),
        None => Names::after(siblings(topology, roles), &used_names(cx, topology, model, &members).await?)?,
    };
    let keeper_id = match mine.and_then(|node| node.keeper_id) {
        _ if !roles.has_keeper() => None,
        Some(id) => Some(id),
        None => {
            let listed = topology.nodes.iter().filter_map(|n| n.keeper_id);
            let others = members.iter().filter(|m| m.host != names.host).map(|m| m.id);
            Some(next_keeper_id(operation, &listed.chain(others).collect())?)
        }
    };
    let is_left = |id: &u32| members.iter().any(|m| m.id == *id) && topology.live().all(|n| n.keeper_id != Some(*id));
    let leaving: Vec<u32> = half_made.iter().filter_map(|n| n.keeper_id).filter(is_left).collect();

    let mut members: Vec<Member> =
        members.into_iter().filter(|m| Some(m.id) != keeper_id && !leaving.contains(&m.id)).collect();
    let others = members.iter().filter(|m| m.votes).count();
    members.extend(keeper_id.map(|id| Member { id, host: names.host.clone(), raft_port: RAFT_PORT, votes: true }));
    let in_service = topology.with_role(Role::Server).filter(|n| n.phase == Phase::Active);
    let server = match (roles.shard(), &names.replica) {
        (Some(shard), Some(replica)) => {
            Some(NewServer { shard: shard.into(), replica: replica.clone(), disk: disk_like(model)? })
        }
        (Some(shard), None) => {
            return Err(Error::Config(format!("the servers of shard {shard} have no tag for their replica name")));
        }
        (None, _) => None,
    };
    let new = NewNode {
        cluster: cx.cluster.clone(),
        name: names.name,
        host: names.host,
        server,
        keeper_id,
        version: release.version.to_string(),
        layout: Layout::new(&cx.clickhouse_cluster, in_service, &members)?,
    };

    let mut steps: Vec<Box<dyn Step>> = vec![Box::new(CheckFit::all(operation).with_leaving(leaving.clone()))];
    for member in &leaving {
        steps.push(Box::new(RemoveKeeper::new(*member)));
    }
    for gone in half_made.iter().filter(|n| n.has_role(Role::Server)) {
        steps.push(Box::new(ForgetReplica::new(gone, operation, RemovalPolicy::default())));
    }
    let launch = Launch::new(launch_request(&new, &model.id, user_data(&new)?, operation), None, operation)
        .with_version(release.version);
    let target = launch.target();
    let boot = if new.server.as_ref().is_some_and(|server| server.disk == Disk::New) {
        WaitBoot::with_new_disk(target.clone(), operation)
    } else {
        WaitBoot::new(target.clone())
    };
    steps.push(Box::new(launch));
    steps.push(Box::new(MoveName::new(&new.host, target.clone())));
    steps.push(Box::new(boot));
    let service = if new.server.is_some() { Service::Server } else { Service::Keeper };
    steps.extend(release.prepare(&target, service, true));
    if new.keeper_id.is_some() {
        steps.push(Box::new(StartService::new(target.clone(), Service::Keeper)));
        steps.push(Box::new(AddKeeper::new(target.clone())));
    }
    let mut will_not = vec!["Restart ClickHouse or Keeper on any other node".to_owned()];
    will_not.extend(release.will_not());
    if let Some(zone) = &model.zone {
        will_not.push(format!("Choose a zone for {}. It is a copy of {} and will run in {zone}", new.name, model.name));
    }
    if let Some(server) = &new.server {
        let facts = server_facts(cx.sql.as_ref(), model).await?;
        let lost_before = facts.replicas.iter().map(|r| (format!("{}.{}", r.database, r.table), r.lost_part_count));
        let lost_before: LostParts = lost_before.collect();
        let copy = || CopySchema::new(model, target.clone());
        let complete = || WaitComplete::new(target.clone(), lost_before.clone(), COPY);
        steps.push(Box::new(StartService::new(target.clone(), Service::Server)));
        steps.extend(release.proof(&target));
        steps.push(Box::new(copy()));
        steps.push(Box::new(complete()));
        let lists = UpdateClusterLists::new().with(target.clone());
        steps.push(if new.keeper_id.is_some() {
            Box::new(UpdateLists::new(lists, [Change::Joined(target.clone())]))
        } else {
            Box::new(lists)
        });
        // Until now ON CLUSTER statements passed the new node by.
        steps.push(Box::new(WaitDdl::new(target.clone())));
        let title = format!("Look again for tables that {} got in the meantime", model.name);
        steps.push(Box::new(Named::again(copy(), title)));
        steps.push(Box::new(Named::again(complete(), format!("Wait until {} has the data of those too", new.name))));
        steps.push(Box::new(JoinTraffic::new(target.clone())));

        will_not
            .push(format!("Move rows from one shard to another. {} gets a copy of shard {}", new.name, server.shard));
        will_not
            .push(format!("Send queries or clients to {} before it has all tables and data of its shard", new.name));
        let alone = facts.tables.iter().filter(|t| keeps_rows_alone(t));
        let alone: Vec<_> = alone.map(|t| format!("{}.{}", t.database, t.name)).collect();
        if !alone.is_empty() {
            will_not.push(format!("Copy the rows of tables that do not replicate: {}", alone.join(", ")));
        }
    } else {
        steps.push(Box::new(UpdateLists::new(UpdateClusterLists::new(), [Change::Joined(target.clone())])));
    }
    steps.push(Box::new(Finish::new(target)));
    if new.keeper_id.is_some() {
        will_not.extend(advice(others + 1));
    }
    Ok(Plan { operation: operation.to_string(), steps, will_not })
}

fn launch_request(new: &NewNode, like: &NodeId, user_data: String, operation: &OperationId) -> LaunchRequest {
    let mut roles = Vec::new();
    let mut tags = BTreeMap::from([(tags::HOST, new.host.clone()), (tags::OP_LAUNCHED_BY, operation.to_string())]);
    if let Some(server) = &new.server {
        roles.push("server");
        tags.insert(tags::SHARD, server.shard.clone());
        tags.insert(tags::REPLICA, server.replica.clone());
    }
    if let Some(id) = new.keeper_id {
        roles.push("keeper");
        tags.insert(tags::KEEPER_ID, id.to_string());
    }
    tags.insert(tags::ROLES, roles.join("+"));
    LaunchRequest {
        like: like.clone(),
        name: new.name.clone(),
        tags: tags.into_iter().map(|(key, value)| (key.to_owned(), value)).collect(),
        user_data,
        new_data_disk: true,
        // `Launch` sets both.
        image: None,
        idempotency_token: String::new(),
    }
}

/// The nodes that the new one joins.
fn siblings<'a>(topology: &'a Topology, roles: &'a NewRoles) -> impl Iterator<Item = &'a Node> {
    topology.live().filter(move |n| n.phase == Phase::Active).filter(move |n| match roles.shard() {
        Some(shard) => n.has_role(Role::Server) && n.shard.as_deref() == Some(shard),
        None => n.has_role(Role::Keeper) && !n.has_role(Role::Server),
    })
}

/// The machine to copy, and for a server also the one to get the tables from: a sibling in the zone that
/// has the fewest of them. Another shard may have smaller disks.
fn model<'a>(topology: &'a Topology, roles: &'a NewRoles) -> Result<&'a Node, Refusal> {
    let in_zone = |zone: &Option<String>| siblings(topology, roles).filter(|n| n.zone == *zone).count();
    let rank = |n: &&Node| (in_zone(&n.zone), n.has_role(Role::Keeper) != roles.has_keeper(), n.name.clone());
    if let Some(model) = siblings(topology, roles).filter(|n| n.state == NodeState::Running).min_by_key(rank) {
        return Ok(model);
    }
    let shards: Vec<_> = topology.shards().into_keys().collect();
    Err(match roles.shard() {
        Some(shard) if !shards.contains(&shard) => {
            Refusal::new("unknown-shard", format!("there is no shard `{shard}`, only {}", shards.join(", ")))
                .with_fix("Name one of them. keephouse adds replicas and no shards: a new shard would start empty")
        }
        Some(shard) => Refusal::new("shard-down", format!("no server of shard {shard} is running"))
            .with_fix("Bring one back first"),
        None => Refusal::new("no-keeper-node", "no running node has only Keeper on it, so there is no machine to copy")
            .with_fix("Add a replica that also runs Keeper"),
    })
}

fn disk_like(model: &Node) -> Result<Disk, Refusal> {
    let disks = model.data_disks.as_deref().unwrap_or_default();
    let is_local = |kind| disks.iter().all(|d| d.kind == kind);
    match u8::try_from(disks.len()) {
        Ok(1) if is_local(DiskKind::Network) => Ok(Disk::New),
        Ok(count @ 1..) if is_local(DiskKind::Local) => Ok(Disk::Local { count }),
        _ => {
            let what = match &model.data_disks {
                None => "the provider does not show its data disks".to_owned(),
                Some(disks) => format!("it has {} data disks", disks.len()),
            };
            let reason = format!("{} cannot be copied: {what}", model.name);
            Err(Refusal::new("unclear-disk", reason)
                .with_fix("A server needs one network disk, or only local ones, with the tag for data disks"))
        }
    }
}

/// The version for the new node: the oldest that its shard runs, or the Keeper nodes when it joins only them. A run
/// that has launched the machine already stays with what it chose.
async fn release(cx: &OpCx, topology: &Topology, roles: &NewRoles, mine: Option<&Node>) -> Result<Release> {
    let in_service = || topology.live().filter(|n| n.state == NodeState::Running && n.phase == Phase::Active);
    let (mut servers, mut keepers) = (Vec::new(), Vec::new());
    if let Some(shard) = roles.shard() {
        let nodes = in_service().filter(|n| n.has_role(Role::Server) && n.shard.as_deref() == Some(shard));
        servers = version::running(cx, nodes, Service::Server).await?;
    }
    if roles.has_keeper() {
        let nodes = in_service().filter(|n| n.has_role(Role::Keeper));
        keepers = version::running(cx, nodes, Service::Keeper).await?;
    }
    let is_server = roles.shard().is_some();
    let (joins, whom) = if is_server { (&servers, "server") } else { (&keepers, "Keeper node") };
    let version = match mine.and_then(|node| node.tags.get(version::NOTED)) {
        Some(noted) => noted.parse()?,
        None => joins.iter().map(|(_, version)| *version).min().ok_or_else(|| version::unknown(whom))?,
    };
    Release::new(cx, version, &servers, if is_server { &keepers } else { &[] }).await
}

/// Replica names that Keeper knows from `Replicated` databases, and hosts in the queue of `ON CLUSTER`. A
/// new server under such a host name would run old statements again.
const USED_NAMES: &str = "SELECT database_replica_name AS name FROM system.clusters \
     WHERE database_shard_name = {shard:String} AND database_replica_name != '' \
     UNION DISTINCT SELECT ifNull(host, '') AS name FROM system.distributed_ddl_queue";

async fn used_names(cx: &OpCx, topology: &Topology, model: &Node, members: &[Member]) -> Result<BTreeSet<String>> {
    #[derive(Deserialize)]
    struct Used {
        name: String,
    }
    let mut used: BTreeSet<String> = members.iter().map(|m| m.host.clone()).collect();
    used.extend(topology.nodes.iter().flat_map(|n| [n.name.clone(), n.host.clone()]));
    if let Some(shard) = model.shard.as_ref().filter(|_| model.has_role(Role::Server)) {
        let of_shard = topology.nodes.iter().filter(|n| n.shard.as_ref() == Some(shard));
        used.extend(of_shard.filter_map(|n| n.replica.clone()));
        let tables = system::replicas(cx.sql.as_ref(), model).await?;
        used.extend(tables.into_iter().flat_map(|t| t.replica_is_active.into_keys()));
        let names = cx.sql.query(model, &Query::new(USED_NAMES).param("shard", shard)).await?;
        used.extend(names.decode::<Used>()?.into_iter().map(|row| row.name));
    }
    Ok(used)
}

/// Members beyond a majority. This many can fail.
fn spare(up: usize, members: usize) -> usize {
    up.saturating_sub(members / 2 + 1)
}

/// An even number of members is no safer than one less.
fn advice(members: usize) -> Option<String> {
    (members > 0 && members.is_multiple_of(2)).then(|| {
        let (now, less) = (spare(members, members), members - 1);
        format!(
            "Bring Keeper to an odd number of members. {members} keep working when {now} of them fail, and so do \
             {less}. Add one more"
        )
    })
}

/// Take the lock for [`remove`]. `node` is a name or an id.
///
/// A node that an unfinished [`add`] or [replacement](crate::replace) has launched belongs to that operation, and
/// nobody else may touch it. So its removal goes on under the same id. That gives up what cannot be finished,
/// because the machine never gets installed for example. The node that was to be replaced stays, and
/// [`abandon`](crate::begin::abandon) takes the mark off it.
///
/// # Errors
/// Those of [`begin()`].
pub async fn begin_removal(cx: OpCx, node: &str, place: &str, migrations: &'static dyn MigrationLock) -> Result<Begun> {
    let (kind, subject) = removal_of(&cx, node).await?;
    begin(cx, kind, &subject, place, migrations).await
}

/// What [`begin_removal`] would find, to show the plan of [`remove`] before anybody takes the lock.
///
/// # Errors
/// Those of [`begin::preview`].
pub async fn preview_removal(cx: &OpCx, node: &str) -> Result<Preview> {
    let (kind, subject) = removal_of(cx, node).await?;
    begin::preview(cx, kind, &subject).await
}

/// Kind and subject of the operation that removes the node.
async fn removal_of(cx: &OpCx, node: &str) -> Result<(&'static str, String)> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let found = topology.find(node);
    let unfinished = found.filter(|n| n.state != NodeState::Terminated && is_half_made(n));
    Ok(match unfinished.and_then(|n| OperationId::parse(n.operation.as_deref()?)) {
        Some(begun) if begun.kind() == ADD => (ADD, begun.subject().to_owned()),
        Some(begun) => (replace::KIND, begun.subject().to_owned()),
        // The machine may be gone when the command is run again, and its id with it.
        None => (REMOVE, found.map_or(node, |n| &n.name).to_owned()),
    })
}

/// A removal that is ready to run.
pub struct Removal {
    pub plan: Plan,
    /// The node that goes. When no machine has its name any more, this is what ClickHouse and Keeper still know of it.
    pub node: Node,
}

/// Plan the removal of a node: its data goes to the other replicas of its shard, and its machine is
/// destroyed. `node` is a name or an id, and for a machine that the provider has forgotten also the name of
/// its replica or its Keeper id. The policy says what the operator has agreed to lose. The operation comes
/// from [`begin_removal`].
///
/// # Errors
/// [`Error::Refused`] when it is the last replica of its shard or the last server with clients, when Keeper
/// could not lose another member afterwards, or when a list of servers that keephouse does not write has the
/// node. Any other error means that the cluster could not be asked.
pub async fn remove(
    cx: &OpCx,
    topology: &Topology,
    operation: &OperationId,
    node: &str,
    policy: RemovalPolicy,
) -> Result<Removal> {
    let node = &find(cx, topology, operation, node).await?;
    let target = Target::of(node);
    let is_server = node.has_role(Role::Server);
    let member = if node.has_role(Role::Keeper) {
        Some(node.keeper_id.ok_or_else(|| Error::Config(format!("{} has no tag for its Keeper id", node.name)))?)
    } else {
        None
    };
    let is_new = is_half_made(node);
    // Nothing is on such a server, and it need not even run.
    let is_unused = is_server && is_new && is_unknown(cx, topology, node).await?;
    let policy = if is_unused {
        RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..policy }
    } else {
        policy
    };

    let mut refusals = Vec::new();
    let mut will_not = vec!["Restart ClickHouse or Keeper on any other node".to_owned()];
    if is_server {
        let shard = node.shard.as_deref().unwrap_or("-");
        let peers: Vec<_> = shard_peers(topology, node).into_iter().map(|n| n.name.as_str()).collect();
        if peers.is_empty() {
            let reason = format!("{} is the last replica of shard {shard}, and its rows are nowhere else", node.name);
            refusals.push(
                Refusal::new("last-replica", reason)
                    .with_fix("Add another replica first. keephouse does not remove shards"),
            );
        }
        refusals.extend(listed_elsewhere(cx, topology, node).await?);
        // `LeaveTraffic` refuses this too, but by then the node is marked as leaving and off every list.
        if node.phase == Phase::Active && node.state == NodeState::Running && cx.cloud.traffic(&node.id).await?.serves()
        {
            refusals.extend(last_in_traffic(cx, topology, node).await?);
        }
        will_not.push(format!("Remove shard {shard} or move its rows. They stay on {}", peers.join(", ")));
        // With one of these the operator has agreed to a loss, and this would not be true.
        if !policy.accept_unknown_parts && policy.accept_lost_parts == 0 && !policy.accept_unreplicated_loss {
            will_not.push(format!(
                "Destroy {} before another server has its rows, and every table, view, user and function that is on it",
                node.name
            ));
        }
        will_not.push(format!("Save the logs of {}, such as system.query_log", node.name));
    }
    if let Some(member) = member {
        let ensemble = ensemble(cx, topology).await?;
        refusals.extend(keeper_refusal(&ensemble, member, &node.name));
        will_not.push(format!("Take {} out of Keeper while the other members are no working majority", node.name));
        will_not.extend(advice(ensemble.members.iter().filter(|m| m.votes && m.id != member).count()));
    }
    will_not.extend(what_stays(node));
    let marked = |n: &&Node| is_new && n.id != node.id && operation.owns(n);
    if let Some(old) = topology.live().find(marked) {
        will_not.push(format!("Take the mark of the replacement off {}. `kh abandon` does that afterwards", old.name));
    }
    if !refusals.is_empty() {
        return Err(Error::Refused(refusals));
    }

    let fit = CheckFit::without(operation, &target);
    let is_dead = node.state != NodeState::Running;
    let mut steps: Vec<Box<dyn Step>> = vec![Box::new(if is_dead { fit.despite_dead_nodes() } else { fit })];
    if is_server && !is_unused {
        steps.push(Box::new(CheckRemovable::new(target.clone(), operation, policy)));
        // Everything on a new node is a copy.
        if !is_new {
            steps.push(Box::new(Patient(CheckOnlyHere::new(node, operation, policy))));
        }
    }
    if is_server && !is_unused {
        // `abandon` gives it back.
        steps.push(Box::new(CanReload::new(target.clone(), operation)));
    }
    steps.push(Box::new(Mark::retiring(target.clone(), operation)));
    if is_server && !is_unused {
        steps.push(Box::new(SendQueued::new(node, policy)));
        steps.push(Box::new(UpdateClusterLists::new()));
        steps.push(Box::new(LeaveTraffic::new(target.clone(), operation)));
        steps.push(Box::new(CloseListeners::new(target.clone(), operation)));
        steps.push(Box::new(WaitQuiet::new(target.clone(), operation, QUERIES)));
        steps.push(Box::new(Flush::before_removal(target.clone(), operation, &policy)));
        steps.push(Box::new(HandOver::before_removal(target.clone(), operation, policy)));
        let stop = StopService::new(target, Service::Server, operation).before_removal(policy);
        steps.push(Box::new(stop.after_hand_over()));
    }
    if let Some(member) = member {
        steps.push(Box::new(RemoveKeeper::new(member)));
        let title = format!("Take {} off the list of Keeper nodes on every node", node.name);
        let lists = UpdateLists::new(UpdateClusterLists::new(), [Change::Left(Box::new(node.clone()))]);
        steps.push(Box::new(Named::again(lists, title)));
    }
    let terminate = Terminate::new(node, operation, policy);
    steps.push(Box::new(if is_unused { terminate.unused() } else { terminate }));
    if is_server {
        steps.push(Box::new(ForgetReplica::new(node, operation, policy)));
    }
    Ok(Removal { plan: Plan { operation: operation.to_string(), steps, will_not }, node: node.clone() })
}

/// Other clusters in `remote_servers` that have the node. A `Distributed` table over one of them would go
/// on taking rows for it.
pub(crate) const LISTS: &str = "SELECT DISTINCT cluster FROM system.clusters \
     WHERE host_name = {host:String} AND cluster != {own:String} AND database_replica_name = '' ORDER BY cluster";

async fn listed_elsewhere(cx: &OpCx, topology: &Topology, node: &Node) -> Result<Vec<Refusal>> {
    #[derive(Deserialize)]
    struct List {
        cluster: String,
    }
    let query = Query::new(LISTS).param("host", &node.host).param("own", &cx.clickhouse_cluster);
    let mut servers: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    for server in topology.with_role(Role::Server).filter(|n| n.id != node.id && n.state == NodeState::Running) {
        for List { cluster } in cx.sql.query(server, &query).await?.decode()? {
            servers.entry(cluster).or_default().push(&server.name);
        }
    }
    let refusal = |(cluster, servers): (String, Vec<&str>)| {
        let reason = format!(
            "the cluster `{cluster}` in remote_servers has {} too, on {}, and keephouse did not write that",
            node.name,
            servers.join(", ")
        );
        let fix = format!(
            "Run SYSTEM FLUSH DISTRIBUTED on the tables that use `{cluster}`, take {} out of it, then run the command \
             again",
            node.host
        );
        Refusal::new("listed-elsewhere", reason).with_fix(fix)
    };
    Ok(servers.into_iter().map(refusal).collect())
}

/// Whether Keeper may lose this member for good.
fn keeper_refusal(ensemble: &Ensemble, member: u32, name: &str) -> Option<Refusal> {
    if let Err(refusal) = ensemble.can_remove(member) {
        return Some(refusal);
    }
    let voters = ensemble.members.iter().filter(|m| m.votes).count();
    let is_voter = ensemble.members.iter().any(|m| m.votes && m.id == member);
    let left = ensemble.up.iter().filter(|id| **id != member).count();
    // A dead member is no help, so its removal takes nothing away.
    if !is_voter || spare(left, voters - 1) > 0 || spare(ensemble.up.len(), voters) == 0 {
        return None;
    }
    let reason = format!("without {name}, Keeper has {left} members and stops when one of them fails");
    Some(Refusal::new("keeper-spare", reason).with_fix("Add another node that runs Keeper first"))
}

/// What a terminated machine leaves behind.
fn what_stays(node: &Node) -> Vec<String> {
    let mut stays = vec![format!("Remove the name {} from your DNS", node.host)];
    match &node.data_disks {
        None => stays.push(format!("Say what becomes of the disks of {}: the provider does not show them", node.name)),
        Some(disks) => {
            let kept: Vec<_> = disks.iter().filter(|d| !d.dies_with_node).map(|d| d.id.as_str()).collect();
            if !kept.is_empty() {
                stays.push(format!("Delete the disk {}. It stays when the machine is gone", kept.join(", ")));
            }
        }
    }
    stays
}
