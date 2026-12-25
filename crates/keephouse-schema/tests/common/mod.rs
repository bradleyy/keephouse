//! Real ClickHouse servers and a Keeper in containers.
#![allow(dead_code, clippy::unwrap_used, reason = "shared by several test binaries")]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, Error, Node, NodeId, NodeState, Phase, Refusal, Result, Role};
use keephouse_server::{Credentials, DirectSql};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

/// The supported versions, server and Keeper.
pub const OLDEST: [&str; 2] = ["clickhouse/clickhouse-server:26.3.84.3", "clickhouse/clickhouse-keeper:26.3"];
pub const MIDDLE: [&str; 2] = ["clickhouse/clickhouse-server:26.8.74.6", "clickhouse/clickhouse-keeper:26.8"];
pub const NEWEST: [&str; 2] = ["clickhouse/clickhouse-server:26.12.5.12-ubuntu", "clickhouse/clickhouse-keeper:26.12"];

/// Run each of these tests with every supported version.
#[macro_export]
macro_rules! on_every_version {
    ($($name:ident)*) => {$(
        mod $name {
            use super::*;

            #[tokio::test]
            #[ignore = "needs Docker"]
            async fn oldest() {
                super::$name(common::OLDEST).await;
            }

            #[tokio::test]
            #[ignore = "needs Docker"]
            async fn middle() {
                super::$name(common::MIDDLE).await;
            }

            #[tokio::test]
            #[ignore = "needs Docker"]
            async fn newest() {
                super::$name(common::NEWEST).await;
            }
        }
    )*};
}

const KEEPER: &str = "<clickhouse><listen_host>0.0.0.0</listen_host><keeper_server>
  <tcp_port>9181</tcp_port><server_id>1</server_id>
  <log_storage_path>/var/lib/clickhouse-keeper/log</log_storage_path>
  <snapshot_storage_path>/var/lib/clickhouse-keeper/snapshots</snapshot_storage_path>
  <raft_configuration><server><id>1</id><hostname>localhost</hostname><port>9234</port></server></raft_configuration>
</keeper_server></clickhouse>";

const USERS: &str = "<clickhouse><users><default>
  <access_management>1</access_management><named_collection_control>1</named_collection_control>
  <show_named_collections>1</show_named_collections><show_named_collections_secrets>1</show_named_collections_secrets>
  <networks replace=\"1\"><ip>::/0</ip></networks>
</default></users></clickhouse>";

async fn docker(args: &[&str], input: &str) -> (bool, String, String) {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let input = input.as_bytes().to_vec();
    let write = tokio::spawn(async move {
        // The command may end without reading everything.
        let _ = stdin.write_all(&input).await;
    });
    let output = child.wait_with_output().await.unwrap();
    write.await.unwrap();
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    (output.status.success(), text(&output.stdout), text(&output.stderr))
}

async fn docker_ok(args: &[&str]) -> String {
    let (success, stdout, stderr) = docker(args, "").await;
    assert!(success, "docker {args:?}: {stderr}");
    stdout.trim().to_owned()
}

pub struct Cluster {
    /// Also the prefix of every container.
    network: String,
    images: [&'static str; 2],
    /// More server configuration, by node name.
    extra: BTreeMap<&'static str, &'static str>,
    pub nodes: Vec<Node>,
    ports: HashMap<NodeId, u16>,
}

impl Cluster {
    /// One server for each `(shard, replica)`, called `s<shard><replica>`, such as `s01r1`.
    pub async fn start(images: [&'static str; 2], members: &[(&str, &str)]) -> Self {
        Self::with_config(images, members, BTreeMap::new()).await
    }

    pub async fn with_config(
        images: [&'static str; 2],
        members: &[(&str, &str)],
        extra: BTreeMap<&'static str, &'static str>,
    ) -> Self {
        let network = format!("kh-test-schema-{}", uuid::Uuid::new_v4().simple());
        docker_ok(&["network", "create", &network]).await;
        let mut cluster = Self { network, images, extra, nodes: Vec::new(), ports: HashMap::new() };
        cluster.create("keeper", images[1], &[("/etc/clickhouse-keeper/keeper_config.xml", KEEPER)]).await;
        cluster.wait_until_keeper_answers().await;
        for (shard, replica) in members {
            let name = format!("s{shard}{replica}");
            cluster.nodes.push(Node {
                id: NodeId::new(cluster.container(&name)),
                cluster: ClusterName::new("test"),
                name,
                roles: BTreeSet::from([Role::Server]),
                shard: Some((*shard).into()),
                replica: Some((*replica).into()),
                keeper_id: None,
                host: "127.0.0.1".into(),
                address: None,
                phase: Phase::default(),
                operation: None,
                data_disks: None,
                zone: None,
                machine_type: None,
                image: None,
                state: NodeState::Running,
                launched_at: None,
                tags: BTreeMap::new(),
            });
        }
        join_all(cluster.nodes.iter().map(|node| cluster.create_server(node))).await;
        for node in cluster.nodes.clone() {
            cluster.wait_for_keeper(&node).await;
        }
        cluster
    }

    async fn create_server(&self, node: &Node) {
        let config = self.config(node);
        let extra = format!("<clickhouse>{}</clickhouse>", self.extra.get(node.name.as_str()).unwrap_or(&""));
        let files = [
            ("/etc/clickhouse-server/config.d/test.xml", config.as_str()),
            ("/etc/clickhouse-server/config.d/z-extra.xml", extra.as_str()),
            ("/etc/clickhouse-server/users.d/test.xml", USERS),
        ];
        self.create(&node.name, self.images[0], &files).await;
    }

    /// A server that keeps its users in Keeper does not start without it.
    async fn wait_until_keeper_answers(&self) {
        let keeper = self.container("keeper");
        let ask = ["exec", &keeper, "clickhouse-keeper", "client", "-h", "127.0.0.1", "-p", "9181", "-q", "ls '/'"];
        let mut last = Default::default();
        for _ in 0..240 {
            last = docker(&ask, "").await;
            // It also succeeds when it cannot connect.
            if last.1.contains("keeper") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        panic!("Keeper does not answer: {last:?}");
    }

    /// Put a new, empty machine in the place of this one.
    pub async fn replace(&mut self, node: &Node) {
        docker_ok(&["rm", "-f", "-v", node.id.as_str()]).await;
        self.create_server(node).await;
        self.wait_for_keeper(node).await;
    }

    async fn wait_for_keeper(&mut self, node: &Node) {
        self.wait(node).await;
        for _ in 0..240 {
            if self.query(node, &Query::new("SELECT name FROM system.zookeeper WHERE path = '/'")).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    fn config(&self, node: &Node) -> String {
        let shards: BTreeSet<_> = self.nodes.iter().map(|n| n.shard.clone().unwrap()).collect();
        let shards = shards.iter().map(|shard| {
            let replicas = self.nodes.iter().filter(|n| n.shard.as_ref() == Some(shard));
            let replicas = replicas.map(|n| format!("<replica><host>{}</host><port>9000</port></replica>", n.name));
            format!("<shard><internal_replication>true</internal_replication>{}</shard>", replicas.collect::<String>())
        });
        let shards: String = shards.collect();
        let (shard, replica) = (node.shard.as_ref().unwrap(), node.replica.as_ref().unwrap());
        format!(
            "<clickhouse><listen_host replace=\"1\">0.0.0.0</listen_host>
            <display_secrets_in_show_and_select>1</display_secrets_in_show_and_select>
            <max_server_memory_usage>1200000000</max_server_memory_usage><mark_cache_size>50000000</mark_cache_size>
            <zookeeper><node><host>keeper</host><port>9181</port></node>
              <session_timeout_ms>10000</session_timeout_ms></zookeeper>
            <distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
            <macros><shard>{shard}</shard><replica>{replica}</replica></macros>
            <remote_servers><main>{shards}</main></remote_servers></clickhouse>"
        )
    }

    pub fn container(&self, name: &str) -> String {
        format!("{}-{name}", self.network)
    }

    async fn create(&self, name: &str, image: &str, files: &[(&str, &str)]) {
        let container = self.container(name);
        docker_ok(&[
            "create",
            "--init",
            "--name",
            &container,
            "--network",
            &self.network,
            "--network-alias",
            name,
            "--hostname",
            name,
            "--memory=1500m",
            "--cpus=2",
            "-p",
            "127.0.0.1::8123",
            "-e",
            "CLICKHOUSE_SKIP_USER_SETUP=1",
            image,
        ])
        .await;
        for (path, text) in files {
            let local = std::env::temp_dir().join(format!("{container}.xml"));
            std::fs::write(&local, text).unwrap();
            docker_ok(&["cp", local.to_str().unwrap(), &format!("{container}:{path}")]).await;
            std::fs::remove_file(local).unwrap();
        }
        docker_ok(&["start", &container]).await;
    }

    async fn wait(&mut self, node: &Node) {
        let port = docker_ok(&["port", node.id.as_str(), "8123"]).await;
        self.ports.insert(node.id.clone(), port.rsplit(':').next().unwrap().parse().unwrap());
        for _ in 0..480 {
            if self.query(node, &Query::new("SELECT 1")).await.is_ok() {
                return;
            }
            if docker_ok(&["inspect", "-f", "{{.State.Running}}", node.id.as_str()]).await != "true" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let (_, _, logs) = docker(&["logs", "--tail", "20", node.id.as_str()], "").await;
        panic!("{} did not start: {logs}", node.name);
    }

    pub async fn stop(&self, name: &str) {
        docker_ok(&["stop", "--time", "20", &self.container(name)]).await;
    }

    /// Docker gives the port a new number. Waits until all tables are loaded.
    pub async fn restart(&mut self, name: &str) {
        docker_ok(&["start", &self.container(name)]).await;
        if let Some(node) = self.nodes.iter().find(|n| n.name == name).cloned() {
            self.wait(&node).await;
            let loading = "SELECT count() FROM system.asynchronous_loader WHERE status = 'PENDING'";
            self.until(&node, loading, "0").await;
        }
    }

    pub async fn shell(&self, node: &Node, script: &str) -> String {
        docker_ok(&["exec", "-i", node.id.as_str(), "sh", "-c", script]).await
    }

    /// Run a script of several statements, which may use `SET`.
    pub async fn script(&self, node: &Node, script: &str) {
        let args = ["exec", "-i", node.id.as_str(), "clickhouse-client", "--multiquery"];
        let (success, _, stderr) = docker(&args, script).await;
        assert!(success, "on {}: {stderr}", node.name);
    }

    /// The machine may be busy, and no test is about how long this takes.
    pub async fn run(&self, node: &Node, sql: &str) {
        self.execute(node, &Query::new(sql).with_timeout(Duration::from_secs(300)))
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// The first value of the first row, as text.
    pub async fn value(&self, node: &Node, sql: &str) -> String {
        let rows = self.query(node, &Query::new(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}")).rows;
        match rows.first().and_then(|row| row.first()) {
            Some(serde_json::Value::String(text)) => text.clone(),
            Some(value) => value.to_string(),
            None => String::new(),
        }
    }

    /// Ask until the answer is `expected`.
    pub async fn until(&self, node: &Node, sql: &str, expected: &str) {
        let mut last = String::new();
        for _ in 0..240 {
            last = self.value(node, sql).await;
            if last == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        panic!("{sql} on {} is still {last}, not {expected}", node.name);
    }

    fn client(&self, node: &Node, user: Credentials) -> Result<DirectSql> {
        let port = self.ports.get(&node.id).copied();
        DirectSql::plain(port.ok_or_else(|| Error::NotFound(node.name.clone()))?, user)
    }
}

/// Reaches each node at its own port, as the user who may do everything.
#[async_trait]
impl Sql for Cluster {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.client(node, Credentials::new("default", None)?)?.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.client(node, Credentials::new("default", None)?)?.execute(node, query).await
    }
}

/// The same as another user.
pub struct As<'a>(pub &'a Cluster, pub &'a str, pub &'a str);

#[async_trait]
impl Sql for As<'_> {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.0.client(node, Credentials::new(self.1, Some(self.2.into()))?)?.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.0.client(node, Credentials::new(self.1, Some(self.2.into()))?)?.execute(node, query).await
    }
}

/// A connection that keeps a history of its commands, and so carries no secret.
pub struct Remembers<'a>(pub &'a Cluster);

impl Remembers<'_> {
    fn check(query: &Query) -> Result<()> {
        let why = "this connection keeps a history of its commands";
        if query.secret { Err(Refusal::new("secret-in-transit", why).into()) } else { Ok(()) }
    }
}

#[async_trait]
impl Sql for Remembers<'_> {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        Self::check(query)?;
        self.0.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        Self::check(query)?;
        self.0.execute(node, query).await
    }
}

/// The target runs this many statements. It does not say that it ran the last one, and nothing after
/// that: the same as when either machine is lost right then.
pub struct Dies<'a> {
    pub cluster: &'a Cluster,
    pub target: &'a Node,
    pub after: usize,
    pub statements: AtomicUsize,
    /// How often it was asked for something afterwards.
    pub in_vain: AtomicUsize,
}

impl<'a> Dies<'a> {
    pub fn after(cluster: &'a Cluster, target: &'a Node, after: usize) -> Self {
        Self { cluster, target, after, statements: AtomicUsize::new(0), in_vain: AtomicUsize::new(0) }
    }

    fn silent(&self) -> Error {
        Error::Sql { node: self.target.name.clone(), code: None, message: "no answer".into() }
    }
}

#[async_trait]
impl Sql for Dies<'_> {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        if node.id == self.target.id && self.statements.load(Ordering::Relaxed) >= self.after {
            self.in_vain.fetch_add(1, Ordering::Relaxed);
            return Err(self.silent());
        }
        self.cluster.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        let before = self.statements.fetch_add(1, Ordering::Relaxed);
        if before >= self.after {
            self.in_vain.fetch_add(1, Ordering::Relaxed);
            return Err(self.silent());
        }
        self.cluster.execute(node, query).await?;
        if before + 1 == self.after { Err(self.silent()) } else { Ok(()) }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let mut containers: Vec<String> = self.nodes.iter().map(|node| node.id.as_str().to_owned()).collect();
        containers.push(self.container("keeper"));
        let _ = std::process::Command::new("docker").args(["rm", "-f", "-v"]).args(containers).output();
        let _ = std::process::Command::new("docker").args(["network", "rm", &self.network]).output();
    }
}
