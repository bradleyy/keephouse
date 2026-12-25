//! A real ClickHouse server in a container, and a [`NodeExec`] that runs scripts in it.
#![allow(dead_code, clippy::unwrap_used, reason = "shared by several test binaries")]

use std::collections::{BTreeMap, BTreeSet};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::sql::{Query, Sql};
use keephouse_core::{ClusterName, Error, Node, NodeId, NodeState, Phase, Result, Role};
use keephouse_server::{Credentials, DirectSql, ExecSql};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

/// The oldest supported version, the next one with long support, and the newest. ClickHouse's plain 26.12
/// image has no shell.
pub const IMAGES: [&str; 3] = [
    "clickhouse/clickhouse-server:26.3.84.3",
    "clickhouse/clickhouse-server:26.8.74.6",
    "clickhouse/clickhouse-server:26.12.5.12-ubuntu",
];

/// It starts and ends with a space.
pub const PASSWORD: &str = r#" pä ss'"$x`id`\%n&=é "#;

const CONFIG: &str = r"<clickhouse>
  <listen_host>0.0.0.0</listen_host>
  <https_port>8443</https_port>
  <openSSL><server>
    <certificateFile>/tls/node.crt</certificateFile><privateKeyFile>/tls/node.key</privateKeyFile>
    <verificationMode>none</verificationMode>
  </server></openSSL>
  <protocols><admin><type>tcp</type><host>127.0.0.1</host><port>9001</port></admin></protocols>
  <zookeeper><node><host>localhost</host><port>9181</port></node><operation_timeout_ms>3000</operation_timeout_ms></zookeeper>
  <auxiliary_zookeepers><second>
    <node><host>localhost</host><port>9181</port></node><root>/second</root>
  </second></auxiliary_zookeepers>
  <macros><shard>01</shard><replica>r1</replica></macros>
  <remote_servers>
    <main><shard><internal_replication>true</internal_replication>
      <replica><host>localhost</host><port>9000</port></replica>
    </shard></main>
    <half_away><shard>
      <replica><host>localhost</host><port>9000</port></replica><replica><host>localhost</host><port>1</port></replica>
    </shard></half_away>
    <nowhere><shard><replica><host>nowhere.invalid</host><port>9000</port></replica></shard></nowhere>
  </remote_servers>
  <storage_configuration><disks>
    <bucket>
      <type>object_storage</type><object_storage_type>local</object_storage_type><metadata_type>local</metadata_type>
      <path>/var/lib/clickhouse/bucket/</path>
    </bucket>
    <reserved><path>/var/lib/clickhouse/reserved/</path><keep_free_space_bytes>1048576</keep_free_space_bytes></reserved>
    <web><type>web</type><endpoint>http://localhost:1/x/</endpoint></web>
  </disks></storage_configuration>
</clickhouse>";

/// Keeper runs as a process of its own, so that a test can stop it under a running server.
const KEEPER: &str = r"<clickhouse><keeper_server>
  <tcp_port>9181</tcp_port><server_id>1</server_id>
  <log_storage_path>/keeper/log</log_storage_path><snapshot_storage_path>/keeper/snapshots</snapshot_storage_path>
  <raft_configuration><server><id>1</id><hostname>localhost</hostname><port>9234</port></server></raft_configuration>
</keeper_server></clickhouse>";

const START: &str = r"set -e
mkdir -p /tls /keeper; cd /tls
[ -f node.crt ] || {
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 2 -subj /CN=kh-test-ca
  openssl req -newkey rsa:2048 -nodes -keyout node.key -out node.csr -subj /CN=node
  printf 'subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\n' > ext
  openssl x509 -req -in node.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out node.crt
  chmod 644 node.key
} 2> /dev/null
if [ -f /etc/keeper.xml ]; then
  clickhouse keeper --config-file=/etc/keeper.xml > /dev/null 2>&1 &
  echo $! > /run/keeper.pid
elif [ -f /etc/mute-keeper ]; then
  perl -MIO::Socket::INET -e '$s = IO::Socket::INET->new(Listen => 99, LocalPort => 9182, ReuseAddr => 1) or die; sleep' &
  echo $! > /run/keeper.pid
  until (: < /dev/tcp/127.0.0.1/9182) 2> /dev/null; do sleep 0.1; done
fi
# As systemd does: a server that dies is started again, and only a stop ends it.
trap 'kill $(cat /run/server.pid); wait; exit' TERM
while true; do
  /entrypoint.sh &
  echo $! > /run/server.pid
  wait $! || true
done";

/// The server waits for an answer longer than any test does. It cannot start while the main Keeper is like that, so this
/// is the other one.
const PATIENT: &str = r#"<clickhouse><auxiliary_zookeepers><second replace="1">
  <node><host>localhost</host><port>9182</port></node><root>/second</root>
  <connection_timeout_ms>900000</connection_timeout_ms><operation_timeout_ms>900000</operation_timeout_ms>
  <session_timeout_ms>900000</session_timeout_ms>
</second></auxiliary_zookeepers></clickhouse>"#;

pub async fn docker(args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let input = input.to_vec();
    let write = tokio::spawn(async move {
        // The command may end without reading everything.
        let _ = stdin.write_all(&input).await;
    });
    let output = child.wait_with_output().await.unwrap();
    write.await.unwrap();
    Output {
        status: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        truncated: false,
    }
}

async fn docker_ok(args: &[&str], input: &[u8]) -> String {
    let output = docker(args, input).await;
    assert!(output.success(), "docker {args:?}: {}", output.stderr);
    output.stdout.trim().to_owned()
}

pub fn node(id: &str, host: &str) -> Node {
    Node {
        id: NodeId::new(id),
        cluster: ClusterName::new("test"),
        name: "ch1".into(),
        roles: BTreeSet::from([Role::Server]),
        shard: Some("01".into()),
        replica: Some("r1".into()),
        keeper_id: None,
        host: host.into(),
        address: None,
        phase: Phase::Active,
        operation: None,
        data_disks: None,
        zone: None,
        machine_type: None,
        image: None,
        state: NodeState::Running,
        launched_at: None,
        tags: BTreeMap::new(),
    }
}

/// Runs scripts in the container, and remembers them and what they printed, as SSM does.
#[derive(Default)]
pub struct DockerExec {
    pub scripts: Mutex<Vec<Script>>,
    pub outputs: Mutex<Vec<Output>>,
}

#[async_trait]
impl NodeExec for DockerExec {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        self.scripts.lock().unwrap().push(script.clone());
        let args = ["exec", "-i", node.id.as_str(), "bash"];
        let output = tokio::time::timeout(script.timeout, docker(&args, script.body.as_bytes()))
            .await
            .map_err(|_| Error::Timeout { what: script.label.clone(), after: script.timeout })?;
        self.outputs.lock().unwrap().push(output.clone());
        Ok(output)
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let write = format!(
            "umask 077; cat > {path}.new && chmod {mode:o} {path}.new && chown {owner} {path}.new && mv {path}.new {path}"
        );
        let output = docker(&["exec", "-i", node.id.as_str(), "sh", "-c", &write], contents).await;
        if output.success() {
            return Ok(());
        }
        Err(Error::Exec { node: node.name.clone(), status: output.status.to_string(), stderr: output.stderr })
    }
}

pub struct Server {
    pub node: Node,
    pub image: &'static str,
    pub http_port: u16,
    pub https_port: u16,
    pub ca: Vec<u8>,
}

impl Server {
    /// Start a server with a user `ops` that has [`PASSWORD`] and may do anything.
    pub async fn start(image: &'static str) -> Self {
        let name = format!("kh-test-server-{}", uuid::Uuid::new_v4().simple());
        let mut server = Self { node: node(&name, "127.0.0.1"), image, http_port: 0, https_port: 0, ca: vec![] };
        let create = [
            "create",
            "--name",
            &name,
            "--memory=1500m",
            "--cpus=2",
            "-p",
            "127.0.0.1::8123",
            "-p",
            "127.0.0.1::8443",
            "-e",
            "CLICKHOUSE_SKIP_USER_SETUP=1",
            "-e",
            "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
            "--entrypoint",
            "bash",
            image,
            "-c",
            START,
        ];
        docker_ok(&create, b"").await;
        let file = std::env::temp_dir().join(format!("{name}.xml"));
        for (text, path) in [(CONFIG, "/etc/clickhouse-server/config.d/test.xml"), (KEEPER, "/etc/keeper.xml")] {
            std::fs::write(&file, text).unwrap();
            docker_ok(&["cp", file.to_str().unwrap(), &format!("{name}:{path}")], b"").await;
        }
        std::fs::remove_file(file).unwrap();
        docker_ok(&["start", &name], b"").await;
        server.wait("SELECT * FROM system.zookeeper WHERE path = '/'").await;
        server.ca = server.shell("cat /tls/ca.crt").await.into_bytes();
        let sql = server.default_user();
        let password = keephouse_core::sql::literal(PASSWORD);
        for statement in [
            &format!("CREATE USER ops IDENTIFIED WITH sha256_password BY {password}"),
            "GRANT CURRENT GRANTS ON *.* TO ops WITH GRANT OPTION",
        ] {
            sql.execute(&server.node, &Query::new(statement)).await.unwrap();
        }
        server
    }

    /// Docker gives the ports new numbers.
    pub async fn restart_without_keeper(&mut self) {
        self.shell("mv /etc/keeper.xml /etc/no-keeper.xml").await;
        self.restart().await;
    }

    /// Where the second Keeper should be, something accepts connections and never answers, until it is killed.
    pub async fn restart_with_a_mute_keeper(&mut self) {
        let config = "/etc/clickhouse-server/config.d/wait.xml";
        self.shell(&format!("touch /etc/mute-keeper && echo '{PATIENT}' > {config} && chmod 644 {config}")).await;
        self.restart().await;
    }

    async fn restart(&mut self) {
        docker_ok(&["restart", self.node.id.as_str()], b"").await;
        self.wait("SELECT 1").await;
    }

    pub async fn signal_keeper(&self, signal: &str) {
        self.shell(&format!("kill -{signal} $(cat /run/keeper.pid)")).await;
    }

    async fn wait(&mut self, until: &str) {
        let port = async |inner: &str| -> u16 {
            let text = docker_ok(&["port", self.node.id.as_str(), inner], b"").await;
            text.rsplit(':').next().unwrap().parse().unwrap()
        };
        (self.http_port, self.https_port) = (port("8123").await, port("8443").await);
        for _ in 0..240 {
            if self.default_user().query(&self.node, &Query::new(until)).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        let logs = docker(&["logs", "--tail", "30", self.node.id.as_str()], b"").await;
        panic!("{} did not start: {}{}", self.image, logs.stdout, logs.stderr);
    }

    pub async fn shell(&self, script: &str) -> String {
        docker_ok(&["exec", "-i", self.node.id.as_str(), "sh", "-c", script], b"").await
    }

    pub fn default_user(&self) -> DirectSql {
        DirectSql::plain(self.http_port, Credentials::new("default", None).unwrap()).unwrap()
    }

    /// Every way to reach this server as `user`, whose password is [`PASSWORD`].
    pub fn clients(&self, user: &str) -> Vec<(&'static str, Box<dyn Sql>)> {
        self.clients_as(&login(user))
    }

    pub fn clients_as(&self, login: &Credentials) -> Vec<(&'static str, Box<dyn Sql>)> {
        vec![
            ("http", Box::new(DirectSql::plain(self.http_port, login.clone()).unwrap())),
            ("https", Box::new(DirectSql::tls(self.https_port, Some(&self.ca), login.clone()).unwrap())),
            ("exec", Box::new(ExecSql::new(Arc::new(DockerExec::default()), login.clone()))),
        ]
    }
}

pub fn login(user: &str) -> Credentials {
    Credentials::new(user, Some(PASSWORD.into())).unwrap()
}

pub fn ops() -> Credentials {
    login("ops")
}

/// Try until `check` returns something.
pub async fn soon<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    for _ in 0..200 {
        if let Some(found) = check().await {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("never saw {what}");
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker").args(["rm", "-f", "-v", self.node.id.as_str()]).output();
    }
}
