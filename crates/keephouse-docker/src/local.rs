//! A whole cluster on this computer, and ways to break it.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use futures_util::future::try_join_all;
use keephouse_core::cloud::Cloud;
use keephouse_core::exec::Script;
use keephouse_core::{ClusterName, DiskKind, Error, Node, NodeId, Refusal, Result, Role, Topology, tags};
use tokio::time::Instant;

use crate::cloud::{Docker, members};
use crate::command::{POLL, USUAL, docker, failure, remove, run};
use crate::container::{
    BASE, Container, HELPER, HostConfig, OPENED, SHAPE, Seen, TOKEN, Tags, change_tags, exists_for, is_gone, list, one,
    traffic_network,
};
use crate::disk::LOCAL_SIZE;
use crate::exec::run_script;
use crate::machine::{NewContainer, NewDisk, destroy, digest, make, neighbours, start, waits_for_start};
use crate::user_data::{LocalRole, Peers, render};
use crate::{disk, engine, image, names, notes, traffic};

/// The ClickHouse version a local cluster runs unless told otherwise.
pub const DEFAULT_VERSION: &str = "26.8.74.6";

/// Idle, each of them uses about 120 MB. The limits are what they may grow to.
const SERVER: HostConfig = HostConfig { memory: 1000 * 1024 * 1024, nano_cpus: 2_000_000_000 };
const KEEPER: HostConfig = HostConfig { memory: 300 * 1024 * 1024, nano_cpus: 2_000_000_000 };

/// How long the nodes may take to form a cluster once they are started.
const FORM: Duration = Duration::from_secs(300);

/// How many nodes of each kind, and what they keep their data on.
///
/// The default is the smallest cluster in which a server can be replaced. Its one Keeper is enough for that, but kh
/// never takes the only Keeper down: to try that, ask for three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub keepers: u32,
    pub shards: u32,
    /// Replicas in each shard.
    pub replicas: u32,
    /// A network disk survives a stop and can move to another node. A local disk is small and in memory, and
    /// a stop erases it.
    pub disks: DiskKind,
}

impl Default for Shape {
    fn default() -> Self {
        Self { keepers: 1, shards: 1, replicas: 2, disks: DiskKind::Network }
    }
}

impl fmt::Display for Shape {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} keeper(s), {} shard(s) with {} replica(s) and {} disks",
            self.keepers,
            self.shards,
            self.replicas,
            disk_word(self.disks)
        )
    }
}

impl Shape {
    fn to_label(self) -> String {
        format!("{}/{}/{}/{}", self.keepers, self.shards, self.replicas, disk_word(self.disks))
    }

    fn from_label(label: &str) -> Option<Self> {
        let (numbers, disks) = label.rsplit_once('/')?;
        let disks = [DiskKind::Network, DiskKind::Local].into_iter().find(|kind| disk_word(*kind) == disks)?;
        let mut numbers = numbers.split('/').map(|n| n.parse().ok());
        Some(Self { keepers: numbers.next()??, shards: numbers.next()??, replicas: numbers.next()??, disks })
    }
}

fn disk_word(kind: DiskKind) -> &'static str {
    match kind {
        DiskKind::Network => "network",
        DiskKind::Local => "local",
    }
}

/// What somebody asks for, for [`LocalCluster::resolve`]. `None` is what they did not say.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Wanted {
    pub keepers: Option<u32>,
    pub shards: Option<u32>,
    /// In each shard.
    pub replicas: Option<u32>,
    pub version: Option<String>,
}

/// What [`LocalCluster::up`] leaves behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Up {
    pub topology: Topology,
    /// The servers that `up` made and does not let clients in to yet, by name, each with the reason. The next `up`
    /// looks again.
    pub kept_out: BTreeMap<String, String>,
}

/// A cluster of containers on this computer. The object holds only names; Docker holds the state.
#[derive(Debug, Clone)]
pub struct LocalCluster {
    cluster: ClusterName,
    prefix: String,
}

/// One node as [`LocalCluster::status`] sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalNode {
    pub node: Node,
    pub health: Health,
    /// Where this computer reaches ClickHouse on the node, on 127.0.0.1.
    pub http_port: Option<u16>,
    pub native_port: Option<u16>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Health {
    /// The server answers, reaches Keeper, takes statements with `ON CLUSTER` and has no read-only tables; a Keeper is
    /// part of a quorum.
    Healthy,
    Unhealthy(String),
    /// The node could not be asked.
    Unknown(String),
}

/// A node that [`LocalCluster::up`] makes.
struct Member {
    name: String,
    role: LocalRole,
}

impl Member {
    fn token(&self) -> String {
        digest(&["up", &self.name])
    }
}

impl LocalCluster {
    /// # Errors
    /// When the name does not fit into a host name.
    pub fn new(name: &str) -> Result<Self> {
        check_name("cluster name", name)?;
        Ok(Self { cluster: ClusterName::new(name), prefix: "kh-".into() })
    }

    /// Start every container, network, volume and image name with `prefix` in place of `kh-`, to show what
    /// belongs to whom in one Docker engine. The cluster's own name stays, and it is what kh goes by, so
    /// two clusters need two names whatever their prefixes are.
    ///
    /// # Errors
    /// When the prefix does not fit into a host name.
    pub fn with_prefix(mut self, prefix: &str) -> Result<Self> {
        check_name("prefix and cluster name", &format!("{prefix}{}", self.cluster))?;
        prefix.clone_into(&mut self.prefix);
        Ok(self)
    }

    #[must_use]
    pub fn name(&self) -> &ClusterName {
        &self.cluster
    }

    /// The network of the cluster's nodes, and the first part of all its names.
    #[must_use]
    pub fn network(&self) -> String {
        format!("{}{}", self.prefix, self.cluster)
    }

    /// The network where clients find the servers that are in traffic, under the name `clickhouse`.
    #[must_use]
    pub fn traffic_network(&self) -> String {
        traffic_network(&self.network())
    }

    /// Start the cluster and wait until it works. On a cluster that is there already this starts what
    /// is stopped and makes what is missing, so a run that was interrupted can be repeated.
    ///
    /// What operations did stays done. Once one has added or removed a node, nothing is missing any more. A
    /// machine that was switched off with [`Cloud::stop`] stays off. A server is put into client traffic once,
    /// and only when it has every table that the others have, so one that was lost and made again waits for its
    /// tables and the next `up`: [`Up::kept_out`] says so. Nodes in the middle of an operation are started, but
    /// not waited for: they are well only when the operation has been run again.
    ///
    /// # Errors
    /// A refusal when the cluster runs with another shape or version, when one with another prefix has this
    /// name, or when this Docker cannot run nodes.
    pub async fn up(&self, shape: Shape, version: &str) -> Result<Up> {
        if shape.keepers == 0 || shape.shards == 0 || shape.replicas == 0 {
            return Err(Error::Config(format!("a cluster needs at least one of each node, not {shape}")));
        }
        let there = self.containers().await?;
        self.check_same(&there, shape, version)?;
        self.check_name().await?;
        // A cluster keeps the image it began with. A newer kh has another one for the same version.
        let image = match there.first() {
            Some(container) => {
                engine::check().await?;
                container.config.image.clone()
            }
            None => self.node_image(version).await?,
        };
        let base = self.network();
        self.make_network(&base, &[]).await?;
        // Without a way out it can never become the route that published ports depend on.
        self.make_network(&self.traffic_network(), &["--internal"]).await?;

        if !there.is_empty() {
            tokio::try_join!(disk::sweep(&base, &image, &there), try_join_all(there.iter().map(wake)))?;
        }
        // A change of names may have been interrupted when a node was out of the network.
        try_join_all(there.iter().map(names::settle)).await?;
        if !self.is_changed(&there).await? {
            let all = members_of(shape);
            let is_there = |member: &&Member| there.iter().any(|c| c.config.labels.get(TOKEN) == Some(&member.token()));
            let missing = all.iter().filter(|member| !is_there(member));
            try_join_all(missing.map(|member| self.make_node(member, &all, shape, &image))).await?;
        }
        let (busy, nodes): (Vec<_>, Vec<_>) = neighbours(&base)
            .await?
            .into_iter()
            .partition(|(container, seen)| seen.in_operation() || container.switched_off(seen));
        let deadline = Instant::now() + FORM;
        try_join_all(nodes.iter().map(|(container, _)| wait_formed(container, deadline))).await?;
        let kept_out = open(&nodes, &busy).await?;
        // Another cluster may have taken the name while this one was made.
        self.check_name().await?;
        Ok(Up { topology: Docker.topology(&self.cluster).await?, kept_out })
    }

    /// The shape and version for [`LocalCluster::up`]. What `wanted` leaves out is what `up` made the cluster
    /// with, and for a new one [`Shape::default`] and [`DEFAULT_VERSION`]. Once all nodes that `up` had made are
    /// replaced, it is the same as for a new one, and `up` makes no nodes whatever it says.
    ///
    /// # Errors
    /// When Docker cannot be asked.
    pub async fn resolve(&self, wanted: Wanted) -> Result<(Shape, String)> {
        let there = self.containers().await?;
        let (has, version) = there.iter().find_map(made_with).unwrap_or((Shape::default(), DEFAULT_VERSION));
        let shape = Shape {
            keepers: wanted.keepers.unwrap_or(has.keepers),
            shards: wanted.shards.unwrap_or(has.shards),
            replicas: wanted.replicas.unwrap_or(has.replicas),
            ..has
        };
        Ok((shape, wanted.version.unwrap_or_else(|| version.to_owned())))
    }

    /// Build the node image for a ClickHouse version, unless it is there, and return its name. In
    /// [`LaunchRequest::image`](keephouse_core::cloud::LaunchRequest::image) it launches a node with that version.
    ///
    /// # Errors
    /// When there is no such version, or it could not be downloaded or built, or this Docker cannot run it.
    pub async fn node_image(&self, version: &str) -> Result<String> {
        let image = image::name(&self.prefix, version)?;
        engine::check().await?;
        image::ensure(&image, version).await?;
        Ok(image)
    }

    /// Every node with its health. Empty when there is no such cluster. A node that cannot be read is
    /// listed with the tags it was made with, and its health is unknown.
    ///
    /// # Errors
    /// When Docker cannot be asked.
    pub async fn status(&self) -> Result<Vec<LocalNode>> {
        let nodes = try_join_all(self.containers().await?.iter().map(local_node)).await?;
        let mut nodes: Vec<LocalNode> = nodes.into_iter().flatten().collect();
        nodes.sort_by(|a, b| a.node.name.cmp(&b.node.name));
        Ok(nodes)
    }

    /// Remove the cluster's containers, disks and networks, including nodes launched later and disks that no
    /// node has. The node image stays, because other clusters of this version use it too.
    ///
    /// # Errors
    /// When something could not be removed. Running it again continues.
    pub async fn down(&self) -> Result<()> {
        let removals: [(&[&str], _, &[&str]); 4] = [
            (&["ps", "--all", "--quiet", "--no-trunc"], BASE, &["rm", "--force"]),
            (&["ps", "--all", "--quiet", "--no-trunc"], HELPER, &["rm", "--force"]),
            (&["volume", "ls", "--quiet"], BASE, &["volume", "rm", "--force"]),
            (&["network", "ls", "--quiet", "--no-trunc"], BASE, &["network", "rm", "--force"]),
        ];
        for (list, label, command) in removals {
            let filter = format!("label={label}={}", self.network());
            let found = docker(&[list, &["--filter", &filter]].concat()).await?;
            let found: Vec<&str> = found.lines().collect();
            if !found.is_empty() {
                remove(command, &found).await?;
            }
        }
        Ok(())
    }

    /// Cut the node off from every network, as when its rack loses its switch. Nobody gets an error,
    /// only silence. Commands still reach it. A restart of the container also ends the partition.
    ///
    /// # Errors
    /// When the node is not part of this cluster or does not run.
    pub async fn partition(&self, node: &Node) -> Result<()> {
        // The default route goes with the link, so keep it for `heal`.
        // `*/` because a kernel with network bonding also has a file there, which is no link.
        self.change_links(
            node,
            "cd /run && { [ -e kh-route ] || ip route show default >kh-route; }
for link in /sys/class/net/*/; do link=$(basename \"$link\"); [ \"$link\" = lo ] || ip link set \"$link\" down; done",
        )
        .await
    }

    /// Undo [`LocalCluster::partition`]. Does nothing to a node that is connected. A name that was given to
    /// another node in the meantime stays there.
    ///
    /// # Errors
    /// When the node is not part of this cluster or does not run.
    pub async fn heal(&self, node: &Node) -> Result<()> {
        // A node that lost its name while it was cut off is out of the network, and gets its route with the
        // network. `$route` has no quotes because it is several arguments.
        self.change_links(
            node,
            "for link in /sys/class/net/*/; do link=$(basename \"$link\"); [ \"$link\" = lo ] || ip link set \"$link\" up; done
cd /run && [ -e kh-route ] || exit 0
while read -r route; do
  link=${route##*dev }
  [ ! -e \"/sys/class/net/${link%% *}\" ] || ip route replace $route
done <kh-route
mv kh-route kh-route.old",
        )
        .await?;
        names::settle(&one(&node.id).await?).await
    }

    /// Lose the machine and its disk at once, without a permit: this is the accident that the
    /// operations have to cope with. The disk goes also when it was moved there and would outlive the machine.
    /// It works only on nodes of this local cluster.
    ///
    /// # Errors
    /// When the node is not part of this cluster.
    pub async fn kill_with_disk(&self, node: &Node) -> Result<()> {
        let container = self.member(&node.id).await?;
        let seen = container.look().await?;
        notes::write(&container, &seen, notes::End::Lost).await?;
        destroy(&node.id, &container, &seen, true).await
    }

    async fn containers(&self) -> Result<Vec<Container>> {
        list(&format!("{BASE}={}", self.network())).await
    }

    async fn member(&self, id: &NodeId) -> Result<Container> {
        let container = one(id).await?;
        if container.base() == self.network() {
            return Ok(container);
        }
        let reason = format!("container {id} belongs to {}, not to {}", container.base(), self.network());
        Err(Refusal::new("wrong-cluster", reason).into())
    }

    async fn change_links(&self, node: &Node, script: &str) -> Result<()> {
        let container = self.member(&node.id).await?;
        // Only this one command may change the network; the node itself has no such right.
        let args = ["exec", "--privileged", "--user", "root", &container.id, "/bin/sh", "-euc", script];
        let done = run(&args, None, USUAL).await?;
        if done.ok { Ok(()) } else { Err(failure(&args, format!("{}: {}", node.name, done.stderr))) }
    }

    fn check_same(&self, there: &[Container], shape: Shape, version: &str) -> Result<()> {
        for (old_shape, old_version) in there.iter().filter_map(made_with) {
            if (old_shape, old_version) != (shape, version) {
                let reason = format!(
                    "the cluster `{}` is there already, with {old_shape} and ClickHouse {old_version}",
                    self.cluster
                );
                return Err(Refusal::new("local-cluster-exists", reason)
                    .with_fix("Leave out what it should keep, or remove it first with `kh local down`")
                    .into());
            }
        }
        Ok(())
    }

    /// Whether an operation has added or removed nodes since `up` made the cluster.
    async fn is_changed(&self, there: &[Container]) -> Result<bool> {
        if there.iter().any(|container| made_with(container).is_none()) {
            return Ok(true);
        }
        // When there is nothing, this is a new cluster, whatever is known of an older one.
        let Some(began) = there.iter().map(|container| container.created).min() else { return Ok(false) };
        let notes = notes::read(&format!("{BASE}={}", self.network())).await?;
        let is_there = |id: &NodeId| there.iter().any(|container| container.id == id.as_str());
        Ok(notes.iter().any(|note| note.removed_after(began) && !is_there(&note.node.id)))
    }

    /// The topology and every permit go by the cluster's name, so nobody else may have it.
    async fn check_name(&self) -> Result<()> {
        let nodes = members(&self.cluster).await?;
        let Some((other, _)) = nodes.iter().find(|(container, _)| container.base() != self.network()) else {
            return Ok(());
        };
        let reason = format!(
            "the nodes of `{}` in this Docker engine belong to another cluster `{}`",
            other.base(),
            self.cluster
        );
        Err(Refusal::new("cluster-name-taken", reason).with_fix("Give this cluster another name").into())
    }

    async fn make_network(&self, name: &str, options: &[&str]) -> Result<()> {
        let base = self.network();
        if exists_for(&base, "network", name).await? {
            return Ok(());
        }
        let label = format!("{BASE}={base}");
        let args = [&["network", "create", "--label", &label], options, &[name]].concat();
        let made = run(&args, None, USUAL).await?;
        // Another `up` may have made it in the meantime.
        if made.ok || exists_for(&base, "network", name).await? { Ok(()) } else { Err(failure(&args, made.stderr)) }
    }

    async fn make_node(&self, member: &Member, all: &[Member], shape: Shape, image: &str) -> Result<()> {
        let mut tags = Tags::from([
            (tags::NAME.into(), member.name.clone()),
            (tags::CLUSTER.into(), self.cluster.to_string()),
            (tags::HOST.into(), member.name.clone()),
        ]);
        let mut limits = match &member.role {
            LocalRole::Server { shard, replica } => {
                tags.insert(tags::ROLES.into(), "server".into());
                tags.insert(tags::SHARD.into(), shard.clone());
                tags.insert(tags::REPLICA.into(), replica.clone());
                SERVER
            }
            LocalRole::Keeper { id } => {
                tags.insert(tags::ROLES.into(), "keeper".into());
                tags.insert(tags::KEEPER_ID.into(), id.to_string());
                KEEPER
            }
        };
        let disk = match shape.disks {
            DiskKind::Network => NewDisk::Network,
            DiskKind::Local => {
                limits.memory += LOCAL_SIZE;
                NewDisk::Local
            }
        };
        let container = make(NewContainer {
            base: &self.network(),
            name: &member.name,
            token: &member.token(),
            image,
            limits,
            tags,
            named: true,
            disk,
            label: (SHAPE, &shape.to_label()),
            user_data: &render(&peers_of(member, all), &member.role, &member.name),
        })
        .await?;
        start(&container).await
    }
}

/// Start a node after the computer was off, or after an `up` that ended too early.
async fn wake(container: &Container) -> Result<()> {
    let seen = container.look().await?;
    if container.switched_off(&seen) {
        return Ok(());
    }
    // Whoever took it out of traffic was cut short. It must not get clients again just because it starts.
    if seen.is_draining() {
        traffic::state(&NodeId::new(&container.id)).await?;
    }
    if container.stopped() || waits_for_start(container) { start(container).await } else { Ok(()) }
}

/// Let clients in to each server that `up` has made, once, when it has all tables that there are. Returns the
/// servers that have to wait, and what for.
async fn open(nodes: &[(Container, Seen)], busy: &[(Container, Seen)]) -> Result<BTreeMap<String, String>> {
    let servers = |nodes: &[(Container, Seen)]| {
        let mut servers = Vec::new();
        for (container, seen) in nodes {
            let node = container.node(seen)?;
            if node.has_role(Role::Server) {
                servers.push((node, made_with(container).is_some() && !seen.tags.contains_key(OPENED)));
            }
        }
        Ok::<_, Error>(servers)
    };
    let (servers, busy) = (servers(nodes)?, servers(busy)?);
    let new = || servers.iter().chain(&busy).filter(|(_, is_new)| *is_new).map(|(node, _)| node.name.clone());
    if new().next().is_none() {
        return Ok(BTreeMap::new());
    }
    if !busy.is_empty() {
        let busy: Vec<&str> = busy.iter().map(|(node, _)| node.name.as_str()).collect();
        let why = format!(
            "nobody can tell which tables it needs while a server is switched off or an operation is not over: {}",
            busy.join(", ")
        );
        return Ok(new().map(|name| (name, why.clone())).collect());
    }
    let tables = try_join_all(servers.iter().map(|(node, _)| tables(node))).await?;
    let mut kept_out = BTreeMap::new();
    for ((node, _), own) in servers.iter().zip(&tables).filter(|((_, is_new), _)| *is_new) {
        if let Some(why) = lacks(own, &tables) {
            kept_out.insert(node.name.clone(), why);
            continue;
        }
        traffic::attach(&node.id, FORM).await?;
        change_tags(node.id.as_str(), &Tags::from([(OPENED.into(), "yes".into())])).await?;
    }
    Ok(kept_out)
}

/// What is missing on a server with the tables `own`, when all servers together have `tables`.
fn lacks(own: &BTreeSet<String>, tables: &[BTreeSet<String>]) -> Option<String> {
    let name = |table: &String| table.split('\t').take(2).collect::<Vec<_>>().join(".");
    let missing: BTreeSet<String> = tables.iter().flatten().filter(|table| !own.contains(*table)).map(name).collect();
    let few: Vec<&str> = missing.iter().take(5).map(String::as_str).collect();
    let more =
        if missing.len() > few.len() { format!(" and {} more", missing.len() - few.len()) } else { String::new() };
    (!missing.is_empty()).then(|| {
        format!(
            "another server has tables that this one lacks, or has with another UUID: {}{more}. Create them here with the \
             same UUID, or drop them where nobody needs them",
            few.join(", ")
        )
    })
}

/// The tables on a server, by name and id: under the same name it may have another one than its peers.
async fn tables(node: &Node) -> Result<BTreeSet<String>> {
    let query = "SELECT database, name, uuid FROM system.tables
WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') AND NOT is_temporary";
    let ask = format!("curl -sS --fail -m 30 --data-binary @- http://127.0.0.1:8123/ <<'SQL'\n{query}\nSQL");
    let output = run_script(&node.id, &node.name, &Script::new("list the tables", ask)).await?;
    if output.success() {
        return Ok(output.stdout.lines().map(str::to_owned).collect());
    }
    Err(Error::Exec { node: node.name.clone(), status: output.status.to_string(), stderr: output.stderr })
}

/// `None` for a node that was launched later.
fn made_with(container: &Container) -> Option<(Shape, &str)> {
    let shape = container.config.labels.get(SHAPE)?;
    Some((Shape::from_label(shape)?, image::version_of(&container.config.image)?))
}

fn check_name(what: &str, name: &str) -> Result<()> {
    let fits = name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if fits && name.starts_with(|c: char| c.is_ascii_alphanumeric()) && name.len() <= 40 {
        return Ok(());
    }
    Err(Error::Config(format!(
        "{what} {name:?}: use up to 40 lower-case letters, digits and `-`, and start with a letter or digit"
    )))
}

fn members_of(shape: Shape) -> Vec<Member> {
    let keepers = (1..=shape.keepers).map(|id| Member { name: format!("k{id}"), role: LocalRole::Keeper { id } });
    let servers = (1..=shape.shards).flat_map(|s| {
        (1..=shape.replicas).map(move |r| {
            let name = format!("s{s}r{r}");
            Member { role: LocalRole::Server { shard: s.to_string(), replica: name.clone() }, name }
        })
    });
    keepers.chain(servers).collect()
}

fn peers_of(member: &Member, all: &[Member]) -> Peers {
    let mut peers = Peers::default();
    for other in all.iter().filter(|m| m.name != member.name) {
        match &other.role {
            LocalRole::Server { shard, .. } => peers.servers.push((shard.clone(), other.name.clone())),
            LocalRole::Keeper { id } => peers.keepers.push((*id, other.name.clone())),
        }
    }
    peers
}

/// `None` when the node was destroyed since it was listed.
async fn local_node(container: &Container) -> Result<Option<LocalNode>> {
    let (mut node, health) = match container.look().await.and_then(|seen| container.node(&seen)) {
        Ok(node) => {
            let health = health(container, &node).await;
            (node, health)
        }
        Err(error) => {
            let first = Seen { tags: container.first_tags()?, ..Seen::default() };
            (container.node(&first)?, Health::Unknown(error.to_string()))
        }
    };
    if matches!(health, Health::Unknown(_)) && is_gone(&container.id).await? {
        return Ok(None);
    }
    disk::describe(std::slice::from_mut(&mut node)).await?;
    let server = node.has_role(Role::Server);
    Ok(Some(LocalNode {
        health,
        http_port: container.published(8123).filter(|_| server),
        native_port: container.published(9000).filter(|_| server),
        node,
    }))
}

/// Wait until the node is healthy. When `up` has made it, its first boot must have worked too.
async fn wait_formed(container: &Container, deadline: Instant) -> Result<()> {
    if made_with(container).is_some() {
        let boot = Script::new(
            "wait for the first boot",
            "cloud-init status --wait >/dev/null || { tail -n 20 /var/log/cloud-init-output.log >&2; exit 1; }",
        )
        .with_timeout(FORM);
        let node = &container.config.hostname;
        let booted = run_script(&NodeId::new(&container.id), node, &boot).await?;
        if !booted.success() {
            let stderr = format!(
                "the first boot failed: {}. Remove the cluster with `kh local down` and start it again",
                booted.stderr
            );
            return Err(Error::Exec { node: node.clone(), status: booted.status.to_string(), stderr });
        }
    }
    loop {
        let Some(seen) = local_node(container).await? else { return Ok(()) };
        let reason = match seen.health {
            Health::Healthy => return Ok(()),
            Health::Unhealthy(reason) | Health::Unknown(reason) => reason,
        };
        if Instant::now() >= deadline {
            return Err(Error::Timeout { what: format!("{} to be healthy: {reason}", seen.node.name), after: FORM });
        }
        tokio::time::sleep(POLL).await;
    }
}

async fn health(container: &Container, node: &Node) -> Health {
    if !matches!(container.state.status.as_str(), "running" | "created") {
        return Health::Unhealthy(format!("the container is {}", container.state.status));
    }
    if node.data_disks.as_ref().is_some_and(Vec::is_empty) {
        return Health::Unhealthy("it has no data disk, so nothing runs on it".into());
    }
    let mut checks = String::new();
    if node.has_role(Role::Server) {
        // A server that lost Keeper answers too, and so does one whose tables are still read-only after a restart. One
        // that was up before Keeper makes the queue for `ON CLUSTER` five seconds later, and `kh doctor` reads it.
        checks.push_str(
            "ask() {
  answer=$(curl -sS --fail-with-body -m 5 --data-binary \"$1\" http://127.0.0.1:8123/ 2>&1) || { echo \"$answer\" >&2; exit 1; }
}
ask \"SELECT count() FROM system.zookeeper WHERE path = '/'\"
ask \"SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/task_queue' AND name = 'ddl'\"
[ \"$answer\" = 1 ] || { echo 'it does not take statements with ON CLUSTER yet' >&2; exit 1; }
ask 'SELECT count() FROM system.replicas WHERE is_readonly'
[ \"$answer\" = 0 ] || { echo \"$answer replicated table(s) are read-only\" >&2; exit 1; }\n",
        );
    }
    if node.has_role(Role::Keeper) {
        checks.push_str(
            "exec 3<>/dev/tcp/127.0.0.1/9181 && printf mntr >&3 || exit 1
answer=$(timeout 5 cat <&3 | tr -d '\\0')
grep -qE '^zk_server_state\\s+(leader|follower|observer|standalone)$' <<<\"$answer\" ||
  { echo \"Keeper is in no quorum: ${answer:0:200}\" >&2; exit 1; }\n",
        );
    }
    let script = Script::new("check health", checks).with_timeout(Duration::from_secs(15));
    match run_script(&node.id, &node.name, &script).await {
        Ok(output) if output.success() => Health::Healthy,
        Ok(output) => Health::Unhealthy(output.stderr),
        Err(error) => Health::Unknown(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LARGE: Shape = Shape { keepers: 3, shards: 2, replicas: 2, disks: DiskKind::Network };

    #[test]
    fn a_shape_names_its_nodes_and_survives_in_a_label() {
        let names = |shape| members_of(shape).into_iter().map(|m| m.name).collect::<Vec<_>>();
        assert_eq!(names(Shape::default()), ["k1", "s1r1", "s1r2"]);
        assert_eq!(names(LARGE), ["k1", "k2", "k3", "s1r1", "s1r2", "s2r1", "s2r2"]);
        assert_eq!(Shape::from_label(&LARGE.to_label()), Some(LARGE));
    }

    #[test]
    fn a_server_lacks_what_any_other_has() {
        let tables = |lines: &[&str]| lines.iter().map(|line| (*line).to_owned()).collect::<BTreeSet<_>>();
        let all = [tables(&["d\tt\t1", "d\tu\t2"]), tables(&["d\tt\t9", "d\tu\t2"]), tables(&[])];
        assert_eq!(lacks(&tables(&["d\tt\t1", "d\tu\t2", "d\tt\t9"]), &all), None);
        let why = |own: &BTreeSet<String>| lacks(own, &all).unwrap();
        assert!(why(&all[0]).contains("UUID: d.t. "), "the other one has another `t`: {}", why(&all[0]));
        assert!(why(&all[2]).contains("UUID: d.t, d.u. "), "{}", why(&all[2]));
        let many = [(0..7).map(|n| format!("d\tt{n}\t{n}")).collect::<BTreeSet<_>>()];
        assert!(lacks(&tables(&[]), &many).unwrap().contains("d.t4 and 2 more. "));
    }

    #[test]
    fn a_node_is_not_its_own_peer() {
        let all = members_of(LARGE);
        let peers = peers_of(&all[3], &all);
        assert_eq!(peers.keepers.len(), 3);
        assert_eq!(
            peers.servers,
            [("1".into(), "s1r2".into()), ("2".into(), "s2r1".into()), ("2".into(), "s2r2".into())]
        );
    }

    #[test]
    fn names_must_fit_a_host_name() {
        assert!(LocalCluster::new("local").is_ok());
        for bad in ["", "Local", "a b", "-x", "a/b", &"x".repeat(41)] {
            assert!(LocalCluster::new(bad).is_err(), "{bad}");
        }
        assert_eq!(LocalCluster::new("a").unwrap().with_prefix("b-c-").unwrap().network(), "b-c-a");
        assert!(LocalCluster::new("a").unwrap().with_prefix("--x").is_err());
    }
}
