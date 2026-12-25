//! Clusters whose Keeper has machines of its own, with only the package `clickhouse-keeper`. The
//! packages come from the repository in the helper container.
//!
//! Configurations are tried on the machine itself. Only that script gets the rights for a network
//! namespace, and it mounts nothing.

use std::sync::Mutex;

use keephouse_bootstrap::Layout;
use keephouse_core::keeper::Member;
use keephouse_core::lease::NoLease;
use keephouse_core::plan::StopFlag;
use keephouse_core::{NodeState, Phase, Role, tags};
use keephouse_keeper::KeeperClient;
use keephouse_server::{Credentials, ExecSql};

use super::common::{BOOT, BOOT_SCRIPT, docker_ok, in_node, own_cgroups};
use super::*;

const NAME: &str = "sim";

pub struct Machines {
    network: String,
    nodes: Mutex<Vec<Machine>>,
}

struct Machine {
    node: Node,
    in_traffic: bool,
}

impl Machines {
    /// One server `s1r1`, and Keepers `k1` and so on.
    pub async fn start(what: &str, server: &str, keeper: &str, keepers: u32) -> Arc<Self> {
        let image = format!("{}-machine", prefix());
        let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/roll/machine");
        let (built, told) = docker(&["build", "-q", "-t", &image, folder]).await;
        assert!(built, "{told}");
        let network = format!("{}-{what}", prefix());
        let machines = Arc::new(Self { network: network.clone(), nodes: Mutex::default() });
        machines.remove();
        let label = format!("keephouse.test={network}");
        let (made, told) = docker(&["network", "create", "--label", &label, &network]).await;
        assert!(made, "{told}");
        start_helper(&network).await;

        let names =
            std::iter::once(("s1r1".to_owned(), None)).chain((1..=keepers).map(|id| (format!("k{id}"), Some(id))));
        let mut nodes = Vec::new();
        for (name, keeper_id) in names {
            let id = machines.launch(&image, &name).await;
            nodes.push(node(id, &name, keeper_id));
        }
        let members: Vec<Member> = nodes
            .iter()
            .filter_map(|n| Some(Member { id: n.keeper_id?, host: n.host.clone(), raft_port: 9234, votes: true }))
            .collect();
        let layout = Layout::new(NAME, nodes.iter().filter(|n| n.has_role(Role::Server)), &members).unwrap();
        for node in nodes {
            let packages = if node.has_role(Role::Keeper) {
                format!("clickhouse-keeper={keeper}")
            } else {
                format!("clickhouse-server={server} clickhouse-client={server} clickhouse-common-static={server}")
            };
            machines.nodes.lock().unwrap().push(Machine { node: node.clone(), in_traffic: true });
            // The other package only has a name like these.
            let install = format!(
                "apt-get -q update && DEBIAN_FRONTEND=noninteractive apt-get install -y -q {packages} clickhouse-backup"
            );
            machines.shell(&node.name, &install).await;
            machines.configure(&node, &layout).await;
        }
        for name in machines.names() {
            let unit = if name == "s1r1" { "clickhouse-server" } else { "clickhouse-keeper" };
            machines.shell(&name, &format!("systemctl enable -q {unit}; systemctl start --no-block {unit}")).await;
        }
        let look = format!(
            "curl -sS http://127.0.0.1:8124/ --data-binary {} 2>&1 || true",
            quoted("SELECT count() > 0 FROM system.zookeeper WHERE path = '/'")
        );
        let until = Instant::now() + Duration::from_secs(120);
        loop {
            let told = machines.shell("s1r1", &look).await;
            if told == "1" {
                break;
            }
            assert!(Instant::now() < until, "s1r1 does not reach Keeper: {told}");
            sleep(Duration::from_millis(500)).await;
        }
        machines
    }

    async fn launch(&self, image: &str, name: &str) -> NodeId {
        let (container, label) = (format!("{}-{name}", self.network), format!("keephouse.test={}", self.network));
        let machine = format!("machine-{container}");
        let mut create = vec!["create", "--name", &container, "--hostname", &machine, "--label", &label];
        create.extend(["--network", &self.network, "--network-alias", name]);
        create.extend(["--memory", "1500m", "--memory-swap", "1500m", "--cpus", "2"]);
        create.extend(own_cgroups().await);
        create.extend(["--security-opt", "seccomp=unconfined"]);
        create.extend(["--tmpfs", "/run", "--tmpfs", "/run/lock", "--tmpfs", "/tmp", image]);
        let id = docker_ok(&create).await;
        let boot = std::env::temp_dir().join(format!("{container}-{}", std::process::id()));
        std::fs::create_dir_all(boot.join(BOOT.trim_start_matches('/')).parent().unwrap()).unwrap();
        std::fs::write(boot.join(BOOT.trim_start_matches('/')), BOOT_SCRIPT).unwrap();
        let (copied, told) = docker(&["cp", "-q", &format!("{}/.", boot.display()), &format!("{id}:/")]).await;
        std::fs::remove_dir_all(boot).unwrap();
        assert!(copied, "{told}");
        let (started, told) = docker(&["start", &id]).await;
        assert!(started, "{told}");
        let up = "until systemctl is-active -q dbus.socket; do sleep 0.2; done";
        let (booted, told) = docker(&in_node(&id, &["timeout", "60", "bash", "-c", up])).await;
        assert!(booted, "{name} does not boot: {told}");
        NodeId::new(id)
    }

    async fn configure(&self, node: &Node, layout: &Layout) {
        let mut files = vec![("/var/lib/cloud/data/instance-id", node.id.to_string())];
        files.push(("/var/lib/keephouse/bootstrapped", node.id.to_string()));
        if let Some(id) = node.keeper_id {
            let id = format!("<clickhouse><keeper_server><server_id>{id}</server_id></keeper_server></clickhouse>");
            files.push(("/etc/clickhouse-keeper/keeper_config.d/40-id.xml", id));
            files
                .push(("/etc/clickhouse-keeper/keeper_config.d/keeper.xml", include_str!("../node/keeper.xml").into()));
            files.push((layout.keeper_file().path, layout.keeper_file().contents));
        } else {
            let macros = "<clickhouse><macros><cluster>sim</cluster><shard>1</shard><replica>s1r1</replica></macros>
                <interserver_http_host>s1r1</interserver_http_host></clickhouse>";
            files.push(("/etc/clickhouse-server/config.d/40-macros.xml", macros.into()));
            files.push(("/etc/clickhouse-server/config.d/server.xml", include_str!("../node/server.xml").into()));
            files.push((
                "/etc/clickhouse-server/config.d/admin-port.xml",
                include_str!("../node/admin-port.xml").into(),
            ));
            files.push(("/etc/clickhouse-server/users.d/users.xml", include_str!("../node/users.xml").into()));
            files.push((layout.cluster_file().path, layout.cluster_file().contents));
        }
        for (path, text) in files {
            self.put_file(node, path, text.as_bytes(), 0o644, "root:root").await.unwrap();
        }
        self.shell(
            &node.name,
            "install -d -o clickhouse -g clickhouse /var/lib/clickhouse-keeper /var/log/clickhouse-keeper",
        )
        .await;
    }

    fn names(&self) -> Vec<String> {
        self.nodes.lock().unwrap().iter().map(|machine| machine.node.name.clone()).collect()
    }

    pub fn node(&self, name: &str) -> Node {
        self.nodes.lock().unwrap().iter().find(|machine| machine.node.name == name).unwrap().node.clone()
    }

    pub async fn shell(&self, node: &str, script: &str) -> String {
        let (done, told) = docker(&in_node(self.node(node).id.as_str(), &["bash", "-c", script])).await;
        assert!(done, "`{script}` on {node}: {told}");
        told
    }

    pub async fn sql(&self, sql: &str) -> String {
        let script = format!("curl -sS --fail-with-body http://127.0.0.1:8124/ --data-binary {}", quoted(sql));
        self.shell("s1r1", &script).await
    }

    /// The same process as before has the same answer.
    pub async fn process(&self, node: &str, unit: &str) -> String {
        self.shell(node, &format!("systemctl show -p ActiveEnterTimestampMonotonic --value {unit}")).await
    }

    pub fn cx(self: &Arc<Self>, started: Option<mpsc::UnboundedSender<String>>) -> OpCx {
        let exec: Arc<dyn NodeExec> = self.clone();
        OpCx {
            cluster: ClusterName::new(NAME),
            clickhouse_cluster: NAME.into(),
            cloud: self.clone(),
            sql: Arc::new(ExecSql::new(exec.clone(), Credentials::new("default", None).unwrap())),
            keeper: Arc::new(KeeperClient::new(exec.clone())),
            exec,
            lease: Arc::new(NoLease),
            events: Arc::new(Watcher::new(started)),
            stop: StopFlag::default(),
        }
    }

    fn remove(&self) {
        let label = format!("label=keephouse.test={}", self.network);
        let docker = |args: &[&str]| {
            let done = std::process::Command::new("docker").args(args).output().unwrap();
            String::from_utf8_lossy(&done.stdout).lines().map(ToOwned::to_owned).collect::<Vec<_>>()
        };
        for id in docker(&["ps", "-aq", "--filter", &label]) {
            docker(&["rm", "-f", "-v", &id]);
        }
        for id in docker(&["network", "ls", "-q", "--filter", &label]) {
            docker(&["network", "rm", &id]);
        }
    }
}

impl Drop for Machines {
    fn drop(&mut self) {
        self.remove();
    }
}

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

fn node(id: NodeId, name: &str, keeper_id: Option<u32>) -> Node {
    let is_server = keeper_id.is_none();
    Node {
        id,
        cluster: ClusterName::new(NAME),
        name: name.into(),
        roles: [if is_server { Role::Server } else { Role::Keeper }].into(),
        shard: is_server.then(|| "1".into()),
        replica: is_server.then(|| name.into()),
        keeper_id,
        host: name.into(),
        address: None,
        phase: Phase::Active,
        operation: None,
        data_disks: Some(vec![]),
        zone: None,
        machine_type: None,
        image: None,
        state: NodeState::Running,
        launched_at: None,
        tags: BTreeMap::new(),
    }
}

#[async_trait]
impl NodeExec for Machines {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let id = node.id.as_str();
        let command = if script.own_network {
            vec!["exec", "--privileged", id, "bash", "-c", &script.body]
        } else {
            in_node(id, &["bash", "-c", &script.body])
        };
        let run = Command::new("docker").args(command).stdin(Stdio::null()).kill_on_drop(true).output();
        let done = timeout(script.timeout, run).await.map_err(|_| Error::Timeout {
            what: format!("{} on {}", script.label, node.name),
            after: script.timeout,
        })?;
        let done = done.unwrap();
        let text = |bytes| String::from_utf8_lossy(bytes).into_owned();
        let output = Output {
            status: done.status.code().unwrap_or(-1),
            stdout: text(&done.stdout),
            stderr: text(&done.stderr),
            truncated: false,
        };
        if script.own_network {
            eprintln!("trial on {}: {} {}", node.name, output.stdout.trim(), output.stderr.trim());
        }
        Ok(output)
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let body = r#"set -e; mkdir -p "$(dirname "$1")"; umask 077; cat >"$1.new"; chmod "$2" "$1.new"; chown "$3" "$1.new"; mv "$1.new" "$1""#;
        let mode = format!("{mode:o}");
        let mut child = Command::new("docker")
            .args(in_node(node.id.as_str(), &["bash", "-c", body, "_", path, &mode, owner]))
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(contents).await.unwrap();
        let status = child.wait().await.unwrap();
        assert!(status.success(), "{path} on {}", node.name);
        Ok(())
    }
}

impl Machines {
    fn change<T>(&self, id: &NodeId, change: impl FnOnce(&mut Machine) -> T) -> T {
        change(self.nodes.lock().unwrap().iter_mut().find(|machine| machine.node.id == *id).unwrap())
    }
}

/// A restart and an upgrade need no more of the provider than this.
#[async_trait]
impl Cloud for Machines {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        let nodes = self.nodes.lock().unwrap().iter().map(|machine| machine.node.clone()).collect();
        Ok(Topology { cluster: cluster.clone(), nodes })
    }

    async fn set_tags(&self, id: &NodeId, new: &BTreeMap<String, String>) -> Result<()> {
        self.change(id, |machine| {
            if let Some(operation) = new.get(tags::OP_ID) {
                machine.node.operation = Some(operation.clone()).filter(|id| !id.is_empty());
            }
        });
        Ok(())
    }

    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        Ok(self.change(id, |machine| if machine.in_traffic { Traffic::Serving } else { Traffic::Out }))
    }

    async fn detach_traffic(&self, id: &NodeId, _: Duration) -> Result<()> {
        self.change(id, |machine| machine.in_traffic = false);
        Ok(())
    }

    async fn attach_traffic(&self, id: &NodeId, _: Duration) -> Result<()> {
        self.change(id, |machine| machine.in_traffic = true);
        Ok(())
    }

    async fn mirror_blockers(&self, _: &NodeId) -> Result<Vec<Refusal>> {
        unreachable!()
    }
    async fn launch(&self, _: &LaunchRequest) -> Result<Node> {
        unreachable!()
    }
    async fn wait_ready(&self, _: &NodeId, _: Duration) -> Result<Node> {
        unreachable!()
    }
    async fn point_name(&self, _: &str, _: &NodeId) -> Result<NameUpdate> {
        unreachable!()
    }
    async fn stop(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn detach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn attach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn terminate(&self, _: RemovalPermit) -> Result<()> {
        unreachable!()
    }
}
