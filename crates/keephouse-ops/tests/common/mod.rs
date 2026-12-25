//! A cluster of real machines: each is a container with systemd, ClickHouse and Keeper. The provider is
//! this file; everything above it is what `kh` uses.
//!
//! `KH_TEST_PREFIX` starts the name of every Docker object. Only one cluster runs at a time. A test
//! removes its cluster when it ends, and before it starts what a killed run of it left behind. Images
//! stay.
//!
//! What it cannot show: a container cannot get another volume, so attaching a disk copies it, and the
//! machines boot without `keephouse-bootstrap`.
#![allow(dead_code, clippy::unwrap_used, clippy::print_stderr, reason = "shared by several test binaries")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use jiff::Timestamp;
use keephouse_bootstrap::Layout;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::keeper::{Keeper as _, Member};
use keephouse_core::lease::NoLease;
use keephouse_core::plan::{OpCx, Plan, Step, StopFlag};
use keephouse_core::{
    ClusterName, DataDisk, DiskKind, Error, Node, NodeId, NodeState, Phase, Refusal, Result, Role, Topology, tags,
};
use keephouse_keeper::KeeperClient;
use keephouse_server::{Credentials, ExecSql};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

pub const OLDEST: &str = "26.3.84.3";
pub const MIDDLE: &str = "26.8.74.6";
pub const NEWEST: &str = "26.12.5.12-ubuntu";

const LABEL: &str = "keephouse.test";
/// The first program of a machine, where the image starts it. It is the one that `kh` uses for local nodes.
pub const BOOT: &str = "/usr/local/lib/kh-local/boot";
pub const BOOT_SCRIPT: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../keephouse-docker/image/boot"));
const NAME: &str = "sim";
/// What keephouse-aws fetches from a node.
const LONGEST_OUTPUT: usize = 1024 * 1024;

static ONE_AT_A_TIME: LazyLock<Arc<tokio::sync::Mutex<()>>> = LazyLock::new(Arc::default);

#[derive(Clone)]
pub struct Docker(Arc<Inner>);

struct Inner {
    /// Also the name of the network.
    prefix: String,
    image: String,
    /// What a container needs so that systemd in it can write to its own cgroups.
    cgroups: &'static [&'static str],
    machines: Mutex<Vec<Machine>>,
    /// Disks between two machines.
    loose: Mutex<Vec<(String, Timestamp)>>,
    launching: tokio::sync::Mutex<()>,
    /// A run that was killed leaves its copy behind, and the next one asks for the same disk.
    attaching: tokio::sync::Mutex<()>,
    _turn: tokio::sync::OwnedMutexGuard<()>,
}

struct Machine {
    id: NodeId,
    tags: BTreeMap<String, String>,
    volume: String,
    /// The disks on it, and when they were made. What was attached later has been copied to `volume`.
    disks: Vec<(String, Timestamp)>,
    in_traffic: bool,
    terminated: bool,
    token: String,
}

async fn docker(args: &[&str], stdin: &[u8]) -> (i32, String, String) {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut pipe = child.stdin.take().unwrap();
    let feed = async {
        // A command that does not read its input closes the pipe early.
        let _ = pipe.write_all(stdin).await;
        drop(pipe);
    };
    let done = tokio::join!(feed, child.wait_with_output()).1.unwrap();
    let text = |bytes: Vec<u8>| String::from_utf8_lossy(&bytes).into_owned();
    (done.status.code().unwrap_or(-1), text(done.stdout), text(done.stderr))
}

/// What it prints on stdout. Warnings of the engine are not part of that.
pub async fn docker_ok(args: &[&str]) -> String {
    let (status, stdout, stderr) = docker(args, b"").await;
    assert_eq!(status, 0, "docker {args:?}: {stderr}");
    stdout.trim().to_owned()
}

/// As keephouse-docker has it. Kiri takes the option that makes them writable and does nothing about it. There the boot
/// script mounts them, and gives the right to do so up before systemd starts.
pub async fn own_cgroups() -> &'static [&'static str] {
    if docker_ok(&["info", "--format", "{{.OperatingSystem}}"]).await == "Kiri" {
        return &["--cgroupns", "private", "--cap-add", "SYS_ADMIN"];
    }
    &["--cgroupns", "private", "--security-opt", "writable-cgroups=true"]
}

/// What starts a command in a node. On Kiri a node may mount, `docker exec` passes that on, and one wrong mount reaches
/// every container of the computer. So nothing that runs in a node gets this right, as in keephouse-docker.
pub fn in_node<'a>(id: &'a str, command: &[&'a str]) -> Vec<&'a str> {
    let without_mounts = ["/usr/bin/setpriv", "--inh-caps=-sys_admin", "--bounding-set=-sys_admin"];
    [&["exec", "-i", id][..], &without_mounts, command].concat()
}

/// A provider goes on with a request that it has received when the caller dies.
async fn to_the_end<T: Send + 'static>(work: impl Future<Output = T> + Send + 'static) -> T {
    tokio::spawn(work).await.unwrap()
}

impl Docker {
    /// `shards` x `replicas` servers called `s1r1` and so on. The first three also run Keeper.
    pub async fn start(what: &str, version: &str, shards: u32, replicas: u32) -> Self {
        let turn = ONE_AT_A_TIME.clone().lock_owned().await;
        let start = std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "c-ops".into());
        let image = format!("{start}-node:{version}");
        let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/node");
        docker_ok(&["build", "-q", "--build-arg", &format!("VERSION={version}"), "-t", &image, folder]).await;

        let prefix = format!("{start}-{what}");
        let cluster = Self(Arc::new(Inner {
            prefix,
            image,
            cgroups: own_cgroups().await,
            machines: Mutex::default(),
            loose: Mutex::default(),
            launching: tokio::sync::Mutex::default(),
            attaching: tokio::sync::Mutex::default(),
            _turn: turn,
        }));
        cluster.0.remove();
        docker_ok(&["network", "create", "--label", &cluster.label(), &cluster.0.prefix]).await;
        let mut nodes = Vec::new();
        for shard in 1..=shards {
            for replica in 1..=replicas {
                let name = format!("s{shard}r{replica}");
                let mut tags = BTreeMap::from([
                    (tags::NAME, name.clone()),
                    (tags::CLUSTER, NAME.into()),
                    (tags::ROLES, "server".into()),
                    (tags::HOST, name.clone()),
                    (tags::SHARD, shard.to_string()),
                    (tags::REPLICA, name),
                ]);
                if nodes.len() < 3 {
                    tags.insert(tags::ROLES, "server+keeper".into());
                    tags.insert(tags::KEEPER_ID, (nodes.len() + 1).to_string());
                }
                nodes.push(tags.into_iter().map(|(k, v)| (k.to_owned(), v)).collect::<BTreeMap<_, _>>());
            }
        }
        let all: Vec<_> = nodes.iter().map(|tags| node(NodeId::new(""), tags, NodeState::Running)).collect();
        join_all(nodes.into_iter().map(|tags| cluster.create(tags, &all, true, ""))).await;
        cluster.0.machines.lock().unwrap().sort_by(|a, b| a.tags[tags::NAME].cmp(&b.tags[tags::NAME]));
        for machine in cluster.0.machines.lock().unwrap().iter_mut() {
            machine.in_traffic = true;
        }
        for node in cluster.nodes().await {
            cluster.wait_up(&node).await;
            let rights = cluster.shell(&node.name, "sed -n 's/^CapBnd:[[:space:]]*//p' /proc/self/status").await;
            let may_mount = u64::from_str_radix(&rights, 16).unwrap() & (1 << 21) != 0;
            assert!(!may_mount, "a command in {} could mount something for the whole computer", node.name);
        }
        cluster
    }

    fn label(&self) -> String {
        format!("{LABEL}={}", self.0.prefix)
    }

    /// A machine that boots into its role. `all` are the nodes that its configuration lists.
    async fn create(&self, tags: BTreeMap<String, String>, all: &[Node], disk: bool, token: &str) -> NodeId {
        let own = node(NodeId::new(""), &tags, NodeState::Running);
        let mut name = format!("{}-{}", self.0.prefix, own.name);
        // A replacement has the name of the old machine.
        let namesakes = self.0.machines.lock().unwrap().iter().filter(|m| m.tags[tags::HOST] == own.host).count();
        if namesakes > 0 {
            let _ = write!(name, "-{namesakes}");
        }
        let volume = format!("{name}-data");
        docker_ok(&["volume", "create", "--label", &self.label(), &volume]).await;
        let mount = format!("{volume}:/var/lib/clickhouse");
        let label = self.label();
        // As on EC2, where a machine is called ip-10-0-0-1.
        let machine = format!("machine-{name}");
        let mut args = vec!["create", "--name", &name, "--hostname", &machine, "--label", &label];
        args.extend(["--network", &self.0.prefix, "--memory", "1500m", "--memory-swap", "1500m", "--cpus", "2"]);
        args.extend(self.0.cgroups);
        args.extend(["--tmpfs", "/run", "--tmpfs", "/run/lock", "--tmpfs", "/tmp", "-v", &mount]);
        // The name of a machine that is launched later is for the operation to set.
        if token.is_empty() {
            args.extend(["--network-alias", &own.host]);
        }
        args.push(&self.0.image);
        let id = docker_ok(&args).await;
        self.configure(&id, &own, all, disk).await;
        self.power_on(&id).await;
        self.0.machines.lock().unwrap().push(Machine {
            id: NodeId::new(&id),
            tags,
            disks: if disk { vec![(volume.clone(), Timestamp::now())] } else { vec![] },
            volume,
            in_traffic: false,
            terminated: false,
            token: token.into(),
        });
        NodeId::new(id)
    }

    /// systemd dies at once when the host is out of inotify instances for a moment.
    async fn power_on(&self, id: &str) {
        for _ in 0..10 {
            docker_ok(&["start", id]).await;
            sleep(Duration::from_millis(400)).await;
            if docker_ok(&["inspect", "-f", "{{.State.Status}}", id]).await == "running" {
                return;
            }
        }
        panic!("{id} does not stay up; the Docker host may be out of inotify instances");
    }

    /// Without its disk a machine starts only Keeper, as `keephouse-bootstrap` does it.
    async fn configure(&self, id: &str, own: &Node, all: &[Node], disk: bool) {
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{}-{id}", self.0.prefix));
        let put = |path: &str, text: &str| {
            let path = root.join(path.trim_start_matches('/'));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        let members: Vec<Member> = all
            .iter()
            .filter_map(|n| Some(Member { id: n.keeper_id?, host: n.host.clone(), raft_port: 9234, votes: true }))
            .collect();
        let layout = Layout::new(NAME, all.iter().filter(|n| n.has_role(Role::Server)), &members).unwrap();
        let wants = root.join("etc/systemd/system/multi-user.target.wants");
        std::fs::create_dir_all(&wants).unwrap();
        let unit = |unit: &str| {
            std::os::unix::fs::symlink(format!("/lib/systemd/system/{unit}"), wants.join(unit)).unwrap();
        };
        if own.has_role(Role::Server) {
            let (shard, replica) = (own.shard.as_deref().unwrap(), own.replica.as_deref().unwrap());
            let macros = format!(
                "<clickhouse><macros><cluster>{NAME}</cluster><shard>{shard}</shard><replica>{replica}</replica></macros>\
                 <interserver_http_host>{}</interserver_http_host></clickhouse>",
                own.host
            );
            put("/etc/clickhouse-server/config.d/40-macros.xml", &macros);
            put(layout.cluster_file().path, &layout.cluster_file().contents);
            if disk {
                unit("clickhouse-server.service");
            }
        }
        if let Some(id) = own.keeper_id {
            let text = format!("<clickhouse><keeper_server><server_id>{id}</server_id></keeper_server></clickhouse>");
            put("/etc/clickhouse-keeper/keeper_config.d/40-id.xml", &text);
            put(layout.keeper_file().path, &layout.keeper_file().contents);
            unit("clickhouse-keeper.service");
        }
        put(BOOT, BOOT_SCRIPT);
        // What the bootstrap leaves behind.
        put("/var/lib/cloud/data/instance-id", id);
        if disk {
            put("/var/lib/keephouse/bootstrapped", id);
        } else {
            // Written at every boot.
            put("/etc/tmpfiles.d/bootstrap.conf", "f /run/keephouse/bootstrap 0644 - - - waiting for the disk\n");
        }
        docker_ok(&["cp", "-q", &format!("{}/.", root.display()), &format!("{id}:/")]).await;
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Asked twice with one token, it gives the same machine.
    async fn launch_once(&self, request: &LaunchRequest) -> Result<Node> {
        let _one = self.0.launching.lock().await;
        let token = &request.idempotency_token;
        let known = self.0.machines.lock().unwrap().iter().find(|m| m.token == *token).map(|m| m.id.clone());
        let id = if let Some(id) = known {
            id
        } else {
            let mut tags = self.0.change(&request.like, |m| m.tags.clone())?;
            tags.extend(request.tags.clone());
            tags.insert(tags::NAME.into(), request.name.clone());
            // A copy is not the member or the replica that the other machine is.
            for (role, key) in [("keeper", tags::KEEPER_ID), ("server", tags::SHARD), ("server", tags::REPLICA)] {
                if !tags[tags::ROLES].contains(role) {
                    tags.remove(key);
                }
            }
            let mut all: Vec<_> = self.nodes().await.into_iter().filter(|n| n.state == NodeState::Running).collect();
            let own = node(NodeId::new(""), &tags, NodeState::Running);
            all.retain(|n| n.host != own.host);
            all.push(own);
            self.create(tags, &all, request.new_data_disk, token).await
        };
        Ok(self.nodes().await.into_iter().find(|n| n.id == id).unwrap())
    }

    async fn wait_up(&self, node: &Node) {
        let deadline = Instant::now() + Duration::from_secs(120);
        while Instant::now() < deadline {
            let ask = self.try_sql(node, "SELECT count() > 0 FROM system.zookeeper WHERE path = '/'").await;
            if ask.is_ok_and(|answer| answer == "1") {
                return;
            }
            sleep(Duration::from_millis(500)).await;
        }
        panic!("{} did not come up", node.name);
    }

    /// Ask through the port that stays open while clients are shut out.
    pub async fn try_sql(&self, node: &Node, sql: &str) -> std::result::Result<String, String> {
        let url = "http://127.0.0.1:8124/?wait_end_of_query=1";
        let ask = in_node(node.id.as_str(), &["curl", "-sS", "--fail-with-body", url, "--data-binary", "@-"]);
        let (status, stdout, stderr) = docker(&ask, sql.as_bytes()).await;
        if status == 0 { Ok(stdout.trim().to_owned()) } else { Err(format!("{stdout}{stderr}")) }
    }

    pub async fn sql(&self, node: &str, sql: &str) -> String {
        let node = self.node(node).await;
        self.try_sql(&node, sql).await.unwrap_or_else(|error| panic!("{} said to `{sql}`: {error}", node.name))
    }

    /// Run a statement again until it gives `wanted`.
    pub async fn eventually(&self, node: &str, sql: &str, wanted: &str) {
        let deadline = Instant::now() + Duration::from_secs(150);
        loop {
            let found = self.try_sql(&self.node(node).await, sql).await;
            if found.as_deref() == Ok(wanted) {
                return;
            }
            assert!(Instant::now() < deadline, "`{sql}` on {node} gives {found:?}, not {wanted}");
            sleep(Duration::from_millis(500)).await;
        }
    }

    pub async fn shell(&self, node: &str, script: &str) -> String {
        let node = self.node(node).await;
        docker(&in_node(node.id.as_str(), &["bash", "-c", script]), b"").await.1.trim().to_owned()
    }

    /// Somebody destroys the machine and what is on it. The provider lists it as terminated.
    pub async fn lose(&self, node: &str) {
        docker_ok(&["rm", "-f", "-v", self.node(node).await.id.as_str()]).await;
    }

    /// The provider lists destroyed machines no more.
    pub async fn forget(&self) {
        let nodes = self.nodes().await;
        let is_gone = |id: &NodeId| nodes.iter().any(|n| n.id == *id && n.state == NodeState::Terminated);
        self.0.machines.lock().unwrap().retain(|m| !is_gone(&m.id));
    }

    /// Power loss. The disk stays.
    pub async fn kill(&self, node: &str) {
        docker_ok(&["kill", self.node(node).await.id.as_str()]).await;
    }

    pub async fn nodes(&self) -> Vec<Node> {
        let filter = format!("label={}", self.label());
        let ids = docker_ok(&["ps", "-aq", "--no-trunc", "--filter", &filter]).await;
        let format = "{{.Id}} {{.State.Status}} {{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}";
        // One that is removed at this moment makes the command fail and is left out.
        let ids: Vec<_> = ["inspect", "-f", format].into_iter().chain(ids.lines()).collect();
        let list = docker(&ids, b"").await.1;
        let states: BTreeMap<_, _> = list.lines().filter_map(|line| line.split_once(' ')).collect();
        let machines = self.0.machines.lock().unwrap();
        let state = |m: &Machine| match states.get(m.id.as_str()) {
            Some(state) if !m.terminated && state.starts_with("running") => NodeState::Running,
            Some(_) if !m.terminated => NodeState::Stopped,
            _ => NodeState::Terminated,
        };
        let address = |m: &Machine| {
            let address = states.get(m.id.as_str())?.split_once(' ')?.1.trim();
            (!address.is_empty()).then(|| address.to_owned())
        };
        let see = |m: &Machine| Node {
            address: address(m),
            data_disks: Some(
                m.disks
                    .iter()
                    .map(|(id, made)| DataDisk {
                        id: id.clone(),
                        kind: DiskKind::Network,
                        dies_with_node: false,
                        created_at: Some(*made),
                        from_snapshot: Some(false),
                    })
                    .collect(),
            ),
            ..node(m.id.clone(), &m.tags, state(m))
        };
        machines.iter().map(see).collect()
    }

    /// The live node of that name.
    pub async fn node(&self, name: &str) -> Node {
        let mut found = self.nodes().await.into_iter().filter(|n| n.name == name && n.state != NodeState::Terminated);
        found.next_back().unwrap_or_else(|| panic!("there is no {name}"))
    }

    pub fn tag(&self, id: &NodeId, key: &str, value: &str) {
        let mut machines = self.0.machines.lock().unwrap();
        machines.iter_mut().find(|m| m.id == *id).unwrap().tags.insert(key.into(), value.into());
    }

    pub async fn keeper_ids(&self) -> Vec<u32> {
        let nodes = self.nodes().await;
        let client = KeeperClient::new(Arc::new(self.clone()));
        for node in nodes.iter().filter(|n| n.keeper_id.is_some() && n.state == NodeState::Running) {
            if let Ok(members) = client.members(node).await {
                return members.into_iter().map(|m| m.id).collect::<BTreeSet<_>>().into_iter().collect();
            }
        }
        panic!("no Keeper member answers");
    }

    pub fn op_cx(&self) -> OpCx {
        let exec: Arc<dyn NodeExec> = Arc::new(self.clone());
        OpCx {
            cluster: ClusterName::new(NAME),
            clickhouse_cluster: NAME.into(),
            cloud: Arc::new(self.clone()),
            sql: Arc::new(ExecSql::new(exec.clone(), Credentials::new("default", None).unwrap())),
            keeper: Arc::new(KeeperClient::new(exec.clone())),
            exec,
            lease: Arc::new(NoLease),
            events: Arc::new(Loud(Instant::now(), None)),
            stop: StopFlag::default(),
        }
    }

    pub async fn run(&self, steps: Vec<Box<dyn Step>>) -> Result<()> {
        Plan { operation: "test".into(), steps, will_not: vec![] }.execute(&self.op_cx()).await
    }

    /// Kill the operation once inside every step that it runs, each time a little later, and run it again
    /// until it ends by itself.
    pub async fn run_with_crashes(&self, steps: impl Fn() -> Vec<Box<dyn Step>>) -> Result<()> {
        let mut killed = BTreeSet::new();
        let mut too_slow = 0;
        loop {
            let (started, mut starts) = mpsc::unbounded_channel();
            let cx = OpCx { events: Arc::new(Loud(Instant::now(), Some(started))), ..self.op_cx() };
            let plan = Plan { operation: "test".into(), steps: steps(), will_not: vec![] };
            let crash = async {
                while let Some(step) = starts.recv().await {
                    if killed.insert(step.clone()) {
                        sleep(Duration::from_millis([100, 700, 1500, 3000][killed.len() % 4])).await;
                        return step;
                    }
                }
                std::future::pending().await
            };
            let ended = tokio::select! {
                step = crash => {
                    eprintln!("---- killed in {step} ----");
                    continue;
                }
                ended = plan.execute(&cx) => ended,
            };
            match ended {
                // On a crowded Docker host a look can take longer than its facts may be old. The operator
                // is told to run the command again.
                Err(Error::Refused(refusals) | Error::Halted { refusals, .. })
                    if too_slow < 4 && refusals.iter().all(|r| r.rule == "stale-observation") =>
                {
                    eprintln!("---- {refusals:?} ----");
                    too_slow += 1;
                }
                ended => return ended,
            }
        }
    }
}

/// Prints the events, and passes on which step has started.
struct Loud(Instant, Option<mpsc::UnboundedSender<String>>);

impl EventSink for Loud {
    fn emit(&self, event: Event) {
        eprintln!("{:>6.1}s {event:?}", self.0.elapsed().as_secs_f32());
        if let (Some(started), Event::StepStarted { step, .. }) = (&self.1, event) {
            let _ = started.send(step);
        }
    }
}

fn node(id: NodeId, tags: &BTreeMap<String, String>, state: NodeState) -> Node {
    let tag = |key: &str| tags.get(key).cloned();
    let roles = tag(tags::ROLES).unwrap_or_default();
    Node {
        address: None,
        id,
        cluster: ClusterName::new(tag(tags::CLUSTER).unwrap_or_default()),
        name: tag(tags::NAME).unwrap_or_default(),
        roles: [("server", Role::Server), ("keeper", Role::Keeper)]
            .into_iter()
            .filter(|(name, _)| roles.contains(name))
            .map(|(_, role)| role)
            .collect(),
        shard: tag(tags::SHARD),
        replica: tag(tags::REPLICA),
        keeper_id: tag(tags::KEEPER_ID).map(|id| id.parse().unwrap()),
        host: tag(tags::HOST).unwrap_or_default(),
        phase: match tag(tags::OP_PHASE).as_deref() {
            Some("joining") => Phase::Joining,
            Some("retiring") => Phase::Retiring,
            _ => Phase::Active,
        },
        operation: tag(tags::OP_ID).filter(|id| !id.is_empty()),
        data_disks: Some(vec![]),
        zone: Some("docker".into()),
        machine_type: None,
        image: None,
        state,
        launched_at: None,
        tags: tags.clone(),
    }
}

impl Inner {
    fn remove(&self) {
        let label = format!("label={LABEL}={}", self.prefix);
        let docker = |args: &[&str]| {
            let done = std::process::Command::new("docker").args(args).output().unwrap();
            String::from_utf8_lossy(&done.stdout).lines().map(ToOwned::to_owned).collect::<Vec<_>>()
        };
        for (list, remove) in [
            (["ps", "-aq", "--filter", &label].as_slice(), ["rm", "-f", "-v"].as_slice()),
            (&["volume", "ls", "-q", "--filter", &label], &["volume", "rm", "-f"]),
            (&["network", "ls", "-q", "--filter", &label], &["network", "rm"]),
        ] {
            let found = docker(list);
            if !found.is_empty() {
                docker(&remove.iter().copied().chain(found.iter().map(String::as_str)).collect::<Vec<_>>());
            }
        }
    }

    fn change<T>(&self, id: &NodeId, change: impl FnOnce(&mut Machine) -> T) -> Result<T> {
        let mut machines = self.machines.lock().unwrap();
        let machine = machines.iter_mut().find(|m| m.id == *id && !m.terminated);
        machine.map(change).ok_or_else(|| Error::NotFound(format!("machine {id}")))
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.remove();
    }
}

fn refused(operation: &str, message: String) -> Error {
    Error::Cloud { operation: operation.into(), message, retryable: false }
}

#[async_trait]
impl NodeExec for Docker {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let args = in_node(node.id.as_str(), &["bash", "-c", &script.body]);
        let (status, stdout, stderr) = timeout(script.timeout, docker(&args, b"")).await.map_err(|_| {
            Error::Timeout { what: format!("{} on {}", script.label, node.name), after: script.timeout }
        })?;
        if stderr.starts_with("Error response from daemon") {
            return Err(Error::NotSent { node: node.name.clone(), message: stderr });
        }
        Ok(Output { status, truncated: stdout.len() + stderr.len() > LONGEST_OUTPUT, stdout, stderr })
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let body = r#"set -e; mkdir -p "$(dirname "$1")"; umask 077; cat >"$1.new"; chmod "$2" "$1.new"; chown "$3" "$1.new"; mv "$1.new" "$1""#;
        let mode = format!("{mode:o}");
        let args = in_node(node.id.as_str(), &["bash", "-c", body, "_", path, &mode, owner]);
        let (status, _, stderr) = docker(&args, contents).await;
        if status == 0 {
            return Ok(());
        }
        Err(Error::Exec { node: node.name.clone(), status: status.to_string(), stderr })
    }
}

#[async_trait]
impl Cloud for Docker {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        let nodes = self.nodes().await.into_iter().filter(|n| n.cluster == *cluster).collect();
        Ok(Topology { cluster: cluster.clone(), nodes })
    }

    async fn mirror_blockers(&self, _: &NodeId) -> Result<Vec<Refusal>> {
        Ok(vec![])
    }

    async fn launch(&self, request: &LaunchRequest) -> Result<Node> {
        let (cluster, request) = (self.clone(), request.clone());
        to_the_end(async move { cluster.launch_once(&request).await }).await
    }

    async fn wait_ready(&self, id: &NodeId, _: Duration) -> Result<Node> {
        for _ in 0..240 {
            let (_, state, _) = docker(&in_node(id.as_str(), &["systemctl", "is-system-running"]), b"").await;
            if ["running", "degraded", "starting"].contains(&state.trim()) {
                return Ok(self.nodes().await.into_iter().find(|n| n.id == *id).unwrap());
            }
            sleep(Duration::from_millis(500)).await;
        }
        Err(refused("wait for a machine", format!("{id} does not boot")))
    }

    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        self.0.change(id, |m| m.tags.extend(tags.clone()))
    }

    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        self.0.change(id, |m| if m.in_traffic { Traffic::Serving } else { Traffic::Out })
    }

    async fn detach_traffic(&self, id: &NodeId, _: Duration) -> Result<()> {
        self.0.change(id, |m| m.in_traffic = false)
    }

    async fn attach_traffic(&self, id: &NodeId, _: Duration) -> Result<()> {
        self.0.change(id, |m| m.in_traffic = true)
    }

    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        let (network, host, id) = (self.0.prefix.clone(), host.to_owned(), id.clone());
        to_the_end(async move {
            docker_ok(&["network", "disconnect", &network, id.as_str()]).await;
            docker_ok(&["network", "connect", "--alias", &host, &network, id.as_str()]).await;
        })
        .await;
        Ok(NameUpdate::Updated)
    }

    async fn stop(&self, id: &NodeId, _: Duration) -> Result<()> {
        self.0.change(id, |_| ())?;
        let id = id.clone();
        to_the_end(async move { docker_ok(&["stop", "-t", "60", id.as_str()]).await }).await;
        Ok(())
    }

    async fn detach_disk(&self, id: &NodeId, disk: &str, _: Duration) -> Result<()> {
        let taken = self.0.change(id, |m| m.disks.extract_if(.., |(d, _)| d == disk).collect::<Vec<_>>())?;
        self.0.loose.lock().unwrap().extend(taken);
        Ok(())
    }

    /// A container cannot get another volume, so what is on the disk is copied.
    async fn attach_disk(&self, id: &NodeId, disk: &str, _: Duration) -> Result<()> {
        if self.0.machines.lock().unwrap().iter().any(|m| m.id != *id && m.disks.iter().any(|(d, _)| d == disk)) {
            return Err(refused("attach a disk", format!("{disk} is on another machine")));
        }
        let (cluster, id, disk) = (self.clone(), id.clone(), disk.to_owned());
        to_the_end(async move {
            let _one = cluster.0.attaching.lock().await;
            let look = |m: &mut Machine| (m.volume.clone(), m.disks.iter().any(|(d, _)| *d == disk));
            let (volume, there) = cluster.0.change(&id, look)?;
            if there {
                return Ok(());
            }
            let (from, to) = (format!("{disk}:/from:ro"), format!("{volume}:/to"));
            let copy = ["run", "--rm", "--label", &cluster.label(), "-v", &from, "-v", &to, "--entrypoint", "cp"];
            docker_ok(&[copy.as_slice(), &[&cluster.0.image, "-a", "/from/.", "/to/"]].concat()).await;
            // The bootstrap goes on by itself.
            let go_on =
                "mkdir -p /var/lib/keephouse; cp /var/lib/cloud/data/instance-id /var/lib/keephouse/bootstrapped
                         systemctl enable -q clickhouse-server; systemctl start --no-block clickhouse-server";
            docker_ok(&in_node(id.as_str(), &["bash", "-c", go_on])).await;
            let disk = cluster.0.loose.lock().unwrap().extract_if(.., |(d, _)| *d == disk).next();
            cluster.0.change(&id, |m| m.disks.extend(disk))
        })
        .await
    }

    async fn terminate(&self, permit: RemovalPermit) -> Result<()> {
        self.0.change(permit.node(), |_| ())?;
        let id = permit.redeem()?;
        let cluster = self.clone();
        to_the_end(async move {
            docker_ok(&["rm", "-f", "-v", id.as_str()]).await;
            cluster.0.change(&id, |m| m.terminated = true)
        })
        .await
    }
}
