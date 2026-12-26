//! A whole cluster on this computer.

use std::fmt;
use std::time::Duration;

use futures_util::future::try_join_all;
use keephouse_bootstrap::Layout;
use keephouse_core::cloud::Cloud;
use keephouse_core::exec::Script;
use keephouse_core::keeper;
use keephouse_core::{ClusterName, Error, Node, NodeId, Refusal, Result, Role, Topology, tags};
use tokio::time::Instant;

use crate::cloud::{Docker, members};
use crate::command::{POLL, USUAL, docker, failure, remove, run};
use crate::container::{
    BASE, Container, HELPER, HostConfig, OPENED, SHAPE, Seen, Tags, change_tags, exists_for, is_gone, list,
    traffic_network,
};
use crate::exec::run_script;
use crate::machine::{NewContainer, digest, make, neighbours, start, waits_for_start};
use crate::user_data::CLICKHOUSE_CLUSTER;
use crate::{disk, engine, image, names, traffic, user_data};

/// The ClickHouse version a local cluster runs unless told otherwise.
pub const DEFAULT_VERSION: &str = "26.8.74.6";

/// What a node may grow to. Idle, it uses about 120 MB. An upgrade downloads 240 MB and unpacks them to 770 MB, and what
/// the disk has not written yet counts as memory. All of it has to fit, or a slow disk gets `apt-get` killed.
const LIMITS: HostConfig = HostConfig { memory: 1500 * 1024 * 1024, nano_cpus: 2_000_000_000 };

/// How long the nodes may take to form a cluster once they are started.
const FORM: Duration = Duration::from_secs(300);

/// How many nodes of each kind.
///
/// The default is the smallest cluster in which a server can be replaced. Its one Keeper is enough for that, but kh
/// never takes the only Keeper down: to try that, ask for three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub keepers: u32,
    pub shards: u32,
    /// Replicas in each shard.
    pub replicas: u32,
}

impl Default for Shape {
    fn default() -> Self {
        Self { keepers: 1, shards: 1, replicas: 2 }
    }
}

impl fmt::Display for Shape {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} keeper(s) and {} shard(s) with {} replica(s)", self.keepers, self.shards, self.replicas)
    }
}

impl Shape {
    fn to_label(self) -> String {
        format!("{}/{}/{}", self.keepers, self.shards, self.replicas)
    }

    fn from_label(label: &str) -> Option<Self> {
        let mut numbers = label.split('/').map(|n| n.parse().ok());
        Some(Self { keepers: numbers.next()??, shards: numbers.next()??, replicas: numbers.next()?? })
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
    duty: Duty,
}

enum Duty {
    /// The replica has the name of the node.
    Server {
        shard: String,
    },
    Keeper {
        id: u32,
    },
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

    /// Start every name in Docker with `prefix` in place of `kh-`. kh goes by the cluster's own name, so two clusters
    /// need two names whatever their prefixes are.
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

    /// Make the cluster, or start what is stopped of one that is there, and wait until it works.
    ///
    /// It repairs nothing: what is missing stays missing, a server that left client traffic stays out, and a machine
    /// that was switched off with [`Cloud::stop`] stays off. Nodes in the middle of an operation are started, but not
    /// waited for: they are well only when the operation has been run again.
    ///
    /// # Errors
    /// A refusal when the cluster runs with another shape or version, when the run that made it has not come to its
    /// end, when one with another prefix has this name, or when this Docker cannot run nodes.
    pub async fn up(&self, shape: Shape, version: &str) -> Result<Topology> {
        if shape.keepers == 0 || shape.shards == 0 || shape.replicas == 0 {
            return Err(Error::Config(format!("a cluster needs at least one of each node, not {shape}")));
        }
        let there = self.containers().await?;
        self.check_same(&there, shape, version)?;
        self.check_name().await?;
        if there.is_empty() {
            self.make_nodes(shape, version).await?;
        } else {
            engine::check().await?;
            self.start_nodes().await?;
        }
        let nodes = neighbours(&self.network()).await?;
        let deadline = Instant::now() + FORM;
        let settled = nodes.iter().filter(|(container, seen)| !seen.in_operation() && !container.switched_off(seen));
        try_join_all(settled.map(|(container, _)| wait_formed(container, deadline))).await?;
        if there.is_empty() {
            open(&nodes).await?;
        }
        // Another cluster may have taken the name while this one was made.
        self.check_name().await?;
        Docker.topology(&self.cluster).await
    }

    async fn make_nodes(&self, shape: Shape, version: &str) -> Result<()> {
        let image = self.node_image(version).await?;
        self.make_network(&self.network(), &[]).await?;
        // Without a way out it can never become the route that published ports depend on.
        self.make_network(&self.traffic_network(), &["--internal"]).await?;
        let all = members_of(shape);
        let layout = layout_of(&all)?;
        try_join_all(all.iter().map(|member| self.make_node(member, &layout, shape, &image))).await.map(drop)
    }

    /// Start what went down with the computer.
    async fn start_nodes(&self) -> Result<()> {
        let nodes = neighbours(&self.network()).await?;
        if nodes.iter().all(|(container, seen)| made_with(container).is_some() && !seen.tags.contains_key(OPENED)) {
            let reason = format!("the run that began to make the cluster `{}` has not come to its end", self.cluster);
            return Err(Refusal::new("local-cluster-unfinished", reason)
                .with_fix("Wait for it. If it was cut short, remove what it left with `kh local down` and start again")
                .into());
        }
        let off = nodes.iter().filter(|(container, seen)| {
            (container.stopped() || waits_for_start(container)) && !container.switched_off(seen)
        });
        try_join_all(off.map(|(container, _)| start(container))).await?;
        // A change of names may have been interrupted when a node was out of the network.
        try_join_all(nodes.iter().map(|(container, _)| names::settle(container))).await.map(drop)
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

    async fn containers(&self) -> Result<Vec<Container>> {
        list(&format!("{BASE}={}", self.network())).await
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

    async fn make_node(&self, member: &Member, layout: &Layout, shape: Shape, image: &str) -> Result<()> {
        let name = &member.name;
        let mut tags = Tags::from([
            (tags::NAME.into(), name.clone()),
            (tags::CLUSTER.into(), self.cluster.to_string()),
            (tags::HOST.into(), name.clone()),
        ]);
        let user_data = match &member.duty {
            Duty::Server { shard } => {
                tags.insert(tags::ROLES.into(), "server".into());
                tags.insert(tags::SHARD.into(), shard.clone());
                tags.insert(tags::REPLICA.into(), name.clone());
                user_data::server(layout, shard, name, name)?
            }
            Duty::Keeper { id } => {
                tags.insert(tags::ROLES.into(), "keeper".into());
                tags.insert(tags::KEEPER_ID.into(), id.to_string());
                user_data::keeper(layout, *id)
            }
        };
        let container = make(NewContainer {
            base: &self.network(),
            name,
            token: &member.token(),
            image,
            limits: LIMITS,
            tags,
            named: true,
            disk: true,
            label: (SHAPE, &shape.to_label()),
            user_data: &user_data,
        })
        .await?;
        start(&container).await
    }
}

/// Let clients in to a new cluster. From then on `up` only starts it.
async fn open(nodes: &[(Container, Seen)]) -> Result<()> {
    // `kh doctor` reads this log. By itself the server makes it some seconds after its first query.
    let log = "curl -sS --fail-with-body --data-binary 'SYSTEM FLUSH LOGS query_log' http://127.0.0.1:8123/ >&2";
    let log = Script::new("make the query log", log).with_timeout(Duration::from_secs(60));
    for (container, seen) in nodes {
        let node = container.node(seen)?;
        if node.has_role(Role::Server) {
            let made = run_script(&node.id, &node.name, &log).await?;
            if !made.success() {
                return Err(Error::Exec { node: node.name, status: made.status.to_string(), stderr: made.stderr });
            }
            traffic::attach(&node.id, FORM).await?;
        }
    }
    let opened = Tags::from([(OPENED.into(), "yes".into())]);
    try_join_all(nodes.iter().map(|(container, _)| change_tags(&container.id, &opened))).await.map(drop)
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
    let keepers = (1..=shape.keepers).map(|id| Member { name: format!("k{id}"), duty: Duty::Keeper { id } });
    let servers = (1..=shape.shards).flat_map(|s| {
        (1..=shape.replicas)
            .map(move |r| Member { name: format!("s{s}r{r}"), duty: Duty::Server { shard: s.to_string() } })
    });
    keepers.chain(servers).collect()
}

fn layout_of(members: &[Member]) -> Result<Layout> {
    let (mut servers, mut keepers) = (Vec::new(), Vec::new());
    for Member { name, duty } in members {
        match duty {
            Duty::Server { shard } => servers.push((shard.as_str(), name.as_str())),
            Duty::Keeper { id } => {
                keepers.push(keeper::Member { id: *id, host: name.clone(), raft_port: 9234, votes: true });
            }
        }
    }
    Layout::of_hosts(CLICKHOUSE_CLUSTER, servers, &keepers)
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

    const LARGE: Shape = Shape { keepers: 3, shards: 2, replicas: 2 };

    #[test]
    fn a_shape_names_its_nodes_and_survives_in_a_label() {
        let names = |shape| members_of(shape).into_iter().map(|m| m.name).collect::<Vec<_>>();
        assert_eq!(names(Shape::default()), ["k1", "s1r1", "s1r2"]);
        assert_eq!(names(LARGE), ["k1", "k2", "k3", "s1r1", "s1r2", "s2r1", "s2r2"]);
        assert_eq!(Shape::from_label(&LARGE.to_label()), Some(LARGE));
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
