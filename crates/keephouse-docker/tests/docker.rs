//! Against a real Docker engine: `cargo test -p keephouse-docker -- --ignored`.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::time::{Duration, Instant};

use jiff::Timestamp;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::{DiskKind, Error, Node, NodeId, NodeState, Phase, Role, Topology, tags};
use keephouse_docker::{DEFAULT_VERSION, Docker, Health, LocalCluster, LocalRole, Shape, Wanted, user_data};
use keephouse_testkit::{contract, permit, stale_permit};
use tokio::sync::Mutex;
use uuid::Uuid;

const PREFIX: &str = "kh-test-docker-";
const MINUTE: Duration = Duration::from_secs(60);
const ONE: Shape = Shape { keepers: 1, shards: 1, replicas: 1, disks: DiskKind::Network };
/// The oldest version that keephouse supports, and later ones. 26.12 comes from another base image than those before.
const VERSIONS: [&str; 3] = ["26.3.84.3", "26.8.74.6", "26.12.5.12"];

/// One cluster at a time. All but one test keep to five nodes.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// Run a test on a fresh cluster and remove the cluster afterwards, also when the test fails.
async fn on_cluster<F>(name: &str, shape: Shape, version: &str, test: impl FnOnce(LocalCluster, Topology) -> F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let _turn = ONE_AT_A_TIME.lock().await;
    let cluster = LocalCluster::new(name).unwrap().with_prefix(PREFIX).unwrap();
    cluster.down().await.unwrap();
    let result = match cluster.up(shape, version).await {
        Ok(up) => tokio::spawn(test(cluster.clone(), up.topology)).await,
        Err(error) => {
            cluster.down().await.unwrap();
            panic!("up: {error}");
        }
    };
    cluster.down().await.unwrap();
    if let Err(failed) = result {
        std::panic::resume_unwind(failed.into_panic());
    }
}

/// What `docker` prints, which must work.
fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn container_exists(id: &NodeId) -> bool {
    docker(&["ps", "--all", "--quiet", "--no-trunc"]).lines().any(|line| line == id.as_str())
}

/// The network disks. Each is a folder with the data and a volume with what is known about it, and none is only one of
/// the two.
fn disks_of(cluster: &LocalCluster) -> Vec<String> {
    let label = format!("label=keephouse.local/network={}", cluster.network());
    let args = ["volume", "ls", "--quiet", "--filter", &label, "--filter", "label=keephouse:disk=data"];
    let mut known: Vec<String> = docker(&args).lines().map(str::to_owned).collect();
    known.sort_unstable();
    let images = docker(&["ps", "--all", "--filter", &label, "--format", "{{.Image}}"]);
    let folders = in_slots_with(cluster, images.lines().next().unwrap(), "LC_ALL=C ls disks");
    assert_eq!(folders.lines().collect::<Vec<_>>(), known);
    known
}

/// The only disk of a node.
fn disk_of(node: &Node) -> String {
    let Some([disk]) = node.data_disks.as_deref() else { panic!("not one disk: {node:#?}") };
    disk.id.clone()
}

fn find(topology: &Topology, name: &str) -> Node {
    topology.find(name).unwrap_or_else(|| panic!("no node {name} in {topology:#?}")).clone()
}

async fn sh(node: &Node, script: &str) -> String {
    let output = Docker.run(node, &Script::new("test", script)).await.unwrap();
    assert!(output.success(), "on {}: {script}: {output:?}", node.name);
    output.stdout.trim_end().to_owned()
}

async fn sql(node: &Node, query: &str) -> String {
    let ask = "curl -sS -w '%{http_code}' --data-binary @- http://127.0.0.1:8123/";
    let answer = sh(node, &format!("{ask} <<'SQL'\n{query}\nSQL")).await;
    let rows = answer.strip_suffix("200").unwrap_or_else(|| panic!("{query} on {}: {answer}", node.name));
    rows.trim_end().to_owned()
}

/// Run a script in the volume with the slots of a cluster.
fn in_slots(cluster: &LocalCluster, node: &Node, script: &str) -> String {
    in_slots_with(cluster, node.image.as_deref().unwrap(), script)
}

fn in_slots_with(cluster: &LocalCluster, image: &str, script: &str) -> String {
    let slots = format!("{}-slots:/slots", cluster.network());
    let args = ["run", "--rm", "--network", "none", "--volume", &slots, "--workdir", "/slots", "--entrypoint", "sh"];
    docker(&[&args[..], &[image, "-c", script]].concat())
}

/// Change the note about the disk of a node that does not run, in the folder of notes that is its own.
fn in_slot(cluster: &LocalCluster, node: &Node, script: &str) {
    let slot = docker(&["inspect", "--format", "{{index .Config.Labels \"keephouse.local/slot\"}}", node.id.as_str()]);
    in_slots(cluster, node, &format!("cd 'nodes/{slot}' && {script}"));
}

/// Launch a machine and wait until it takes commands.
async fn launch(request: &LaunchRequest) -> Node {
    let node = Docker.launch(request).await.unwrap();
    Docker.wait_ready(&node.id, MINUTE).await.unwrap()
}

/// The marks of an operation that has begun with a node.
async fn mark(node: &Node, phase: &str, operation: &str) {
    let marks = [(tags::OP_PHASE, phase), (tags::OP_ID, operation)].map(|(k, v)| (k.to_owned(), v.to_owned()));
    Docker.set_tags(&node.id, &marks.into()).await.unwrap();
}

/// Let the boots of a node take this many seconds, from the next one on.
async fn slow_down(node: &Node, seconds: u32) {
    sh(node, &format!("sed -i '2i sleep {seconds}' /usr/local/bin/first-boot")).await;
}

/// What the load balancer does with the node.
async fn traffic(node: &Node) -> Traffic {
    Docker.traffic(&node.id).await.unwrap()
}

/// Insist that the node is known to the load balancer and gets no clients, for this reason.
async fn is_registered(node: &Node, because: &str) {
    let seen = traffic(node).await;
    assert!(matches!(&seen, Traffic::Registered(why) if why.contains(because)), "{because}: {seen:?}");
}

/// Insist that nothing was done on the node, and that the error says why.
fn not_sent<T: std::fmt::Debug>(answer: Result<T, Error>, because: &str) {
    assert!(matches!(&answer, Err(Error::NotSent { message, .. }) if message.contains(because)), "{answer:?}");
}

/// The rules that made an answer a refusal.
fn refused<T: std::fmt::Debug>(answer: Result<T, Error>) -> String {
    let Err(Error::Refused(why)) = answer else { panic!("should be refused, not {answer:?}") };
    why[0].rule.clone()
}

/// The ClickHouse version of a node, from the name of its image.
fn version_of(node: &Node) -> String {
    let (_, tag) = node.image.as_ref().unwrap().rsplit_once(':').unwrap();
    tag.rsplit_once('-').unwrap().0.to_owned()
}

/// Ask until the answer is `want`. A replica looks only once a minute whether its session with Keeper has ended.
async fn eventually(node: &Node, query: &str, want: &str) {
    let deadline = Instant::now() + 2 * MINUTE;
    loop {
        let got = sql(node, query).await;
        if got == want {
            return;
        }
        assert!(Instant::now() < deadline, "{query} on {} is {got:?}, not {want:?}", node.name);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Where Docker runs in a virtual machine, a published port opens on this computer a moment later than Docker
/// says.
async fn connect(port: u16) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match TcpStream::connect(("127.0.0.1", port)) {
            Ok(stream) => return stream,
            Err(error) => assert!(Instant::now() < deadline, "port {port}: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Another replica for the shard of `like`.
fn one_more(topology: &Topology, like: &Node, name: &str) -> LaunchRequest {
    let role = LocalRole::Server { shard: like.shard.clone().unwrap(), replica: name.into() };
    LaunchRequest {
        like: like.id.clone(),
        name: name.into(),
        tags: BTreeMap::from([(tags::REPLICA.into(), name.into()), (tags::HOST.into(), name.into())]),
        user_data: user_data(topology, &role, name),
        new_data_disk: true,
        image: None,
        // Another test can run at the same time, and a token belongs to one launch in the whole Docker engine.
        idempotency_token: format!("token-of-{name}-in-{}", like.cluster),
    }
}

async fn contract_suites(disks: DiskKind, version: &str) {
    // A name for each kind, so that both tests can run at the same time.
    let name = if disks == DiskKind::Local { "contract-local" } else { "contract-net" };
    on_cluster(name, Shape { disks, ..ONE }, version, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        contract::exec::all(&Docker, &like).await;
        contract::cloud::all(&Docker, cluster.name(), &one_more(&topology, &like, "s1r2")).await;
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_contract_suites_pass_with_network_disks() {
    for version in VERSIONS {
        contract_suites(DiskKind::Network, version).await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_contract_suites_pass_with_local_disks() {
    for version in VERSIONS {
        contract_suites(DiskKind::Local, version).await;
    }
}

/// What `kh local up` starts when nobody says anything else.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_default_shape_starts_in_one_piece() {
    on_cluster("default", Shape::default(), DEFAULT_VERSION, async |cluster, topology| {
        // Without its queue in Keeper this is an error, and `ON CLUSTER` waits.
        assert_eq!(sql(&find(&topology, "s1r1"), "SELECT count() FROM system.distributed_ddl_queue").await, "0");
        assert_eq!(topology.live().map(|n| n.name.as_str()).collect::<Vec<_>>(), ["k1", "s1r1", "s1r2"]);
        let nodes = cluster.status().await.unwrap();
        assert!(nodes.len() == 3 && nodes.iter().all(|n| n.health == Health::Healthy), "{nodes:#?}");
        assert_eq!(nodes.into_iter().map(|n| n.node).collect::<Vec<_>>(), topology.nodes);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_whole_cluster_replicates_breaks_and_recovers() {
    let shape = Shape { keepers: 3, shards: 1, replicas: 2, ..ONE };
    on_cluster("whole", shape, DEFAULT_VERSION, async move |cluster, topology| {
        assert_eq!(topology.live().count(), 5);
        assert_eq!(topology.with_role(Role::Keeper).filter_map(|n| n.keeper_id).collect::<Vec<_>>(), [1, 2, 3]);
        let (first, second) = (find(&topology, "s1r1"), find(&topology, "s1r2"));

        // The same command again changes nothing, and another shape is refused.
        assert_eq!(cluster.up(shape, DEFAULT_VERSION).await.unwrap().topology, topology);
        for (shape, version) in [
            (Shape { replicas: 1, ..shape }, DEFAULT_VERSION),
            (Shape { disks: DiskKind::Local, ..shape }, DEFAULT_VERSION),
            (shape, "26.3.84.3"),
        ] {
            assert_eq!(refused(cluster.up(shape, version).await), "local-cluster-exists");
        }

        // Everything is healthy, and this computer reaches the servers.
        let nodes = cluster.status().await.unwrap();
        assert!(nodes.iter().all(|n| n.health == Health::Healthy), "{nodes:#?}");
        for seen in nodes.iter().filter(|n| n.node.has_role(Role::Server)) {
            let mut http = connect(seen.http_port.unwrap()).await;
            http.write_all(b"GET /ping HTTP/1.0\r\n\r\n").unwrap();
            let mut answer = String::new();
            http.read_to_string(&mut answer).unwrap();
            assert!(answer.ends_with("Ok.\n"), "{answer}");
            connect(seen.native_port.unwrap()).await;
        }

        sql(
            &first,
            "CREATE TABLE t ON CLUSTER main (x UInt64) ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY x",
        )
        .await;
        sql(&first, "INSERT INTO t SELECT number FROM numbers(1000)").await;
        eventually(&second, "SELECT count() FROM t", "1000").await;

        // Everything stops, as when the computer is switched off. `up` brings the same nodes back.
        let ids: Vec<&str> = topology.nodes.iter().map(|n| n.id.as_str()).collect();
        docker(&[&["stop"][..], &ids].concat());
        let stopped = Instant::now();
        let back = cluster.up(shape, DEFAULT_VERSION).await.unwrap().topology;
        // ClickHouse's own pause before it looks for Keeper again is a minute.
        assert!(stopped.elapsed() < Duration::from_secs(50), "back only after {:?}", stopped.elapsed());
        assert_eq!(back.nodes.iter().map(|n| n.id.as_str()).collect::<Vec<_>>(), ids);
        sql(&second, "INSERT INTO t SELECT number FROM numbers(1000, 100)").await;
        eventually(&first, "SELECT count() FROM t", "1100").await;
        sql(&first, "ALTER TABLE t DELETE WHERE x >= 1000 SETTINGS mutations_sync = 2").await;
        eventually(&second, "SELECT count() FROM t", "1000").await;

        // Cut off, a server misses new data and says so. A second cut changes nothing.
        cluster.partition(&second).await.unwrap();
        cluster.partition(&second).await.unwrap();
        sql(&first, "INSERT INTO t SELECT number FROM numbers(500)").await;
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_eq!(sql(&second, "SELECT count() FROM t").await, "1000");
        let nodes = cluster.status().await.unwrap();
        let sick: Vec<&str> =
            nodes.iter().filter(|n| n.health != Health::Healthy).map(|n| n.node.name.as_str()).collect();
        assert_eq!(sick, ["s1r2"], "{nodes:#?}");
        cluster.heal(&second).await.unwrap();
        cluster.heal(&second).await.unwrap();
        eventually(&second, "SELECT count() FROM t", "1500").await;
        sh(&second, "ip route get 1.1.1.1").await;

        // One Keeper less leaves a majority; a lost server is replaced from its peer.
        cluster.kill_with_disk(&find(&topology, "k3")).await.unwrap();
        cluster.kill_with_disk(&first).await.unwrap();
        assert!(!container_exists(&first.id));
        assert_eq!(disks_of(&cluster).len(), 3);
        let left = Docker.topology(cluster.name()).await.unwrap();
        let new = Docker.launch(&one_more(&left, &second, "s1r3")).await.unwrap();
        Docker.attach_traffic(&new.id, MINUTE).await.unwrap();
        sql(&new, "CREATE TABLE t (x UInt64) ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY x").await;
        eventually(&new, "SELECT count() FROM t", "1500").await;

        // `up` now keeps to the nodes that are there, and still to the version.
        assert_eq!(cluster.resolve(Wanted::default()).await.unwrap(), (shape, DEFAULT_VERSION.to_owned()));
        assert_eq!(cluster.up(shape, DEFAULT_VERSION).await.unwrap().topology.live().count(), 4);

        // Nothing is left behind, and a second `down` is fine. The caller runs it.
        cluster.down().await.unwrap();
        let label = format!("label=keephouse.local/network={}", cluster.network());
        for kind in [&["ps", "--all"][..], &["volume", "ls"], &["network", "ls"]] {
            assert_eq!(docker(&[kind, &["--quiet", "--filter", &label]].concat()), "", "{kind:?}");
        }
        assert_eq!(cluster.status().await.unwrap(), []);
    })
    .await;
}

/// After a reboot of this computer `up` is the only way to start the cluster again.
#[tokio::test]
#[ignore = "needs Docker"]
async fn up_changes_nothing_that_operations_did() {
    let shape = Shape { keepers: 3, shards: 1, replicas: 2, ..ONE };
    on_cluster("after", shape, DEFAULT_VERSION, async move |cluster, topology| {
        let nodes = ["k1", "k2", "k3", "s1r1", "s1r2"].map(|name| find(&topology, name));
        let [k1, k2, k3, first, second] = &nodes;
        let reboot = async || {
            let running = docker(&["ps", "--quiet", "--filter", &format!("name={}-", cluster.network())]);
            docker(&[&["stop"][..], &running.lines().collect::<Vec<_>>()].concat());
            let began = Instant::now();
            let topology = cluster.up(shape, DEFAULT_VERSION).await.unwrap().topology;
            assert!(began.elapsed() < 2 * MINUTE, "back only after {:?}", began.elapsed());
            topology.live().map(|n| (n.name.clone(), n.id.clone(), n.state)).collect::<Vec<_>>()
        };
        let are = |nodes: &[(&Node, NodeState)]| {
            nodes.iter().map(|(n, state)| (n.name.clone(), n.id.clone(), *state)).collect::<Vec<_>>()
        };
        let (on, off) = (NodeState::Running, NodeState::Stopped);
        let table = "ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY x";
        sql(first, &format!("CREATE TABLE t ON CLUSTER main (x UInt64) {table}")).await;
        sql(first, "INSERT INTO t SELECT number FROM numbers(100)").await;

        // A Keeper is removed, and the others know that. With an empty disk it would be in no quorum.
        sh(k1, "clickhouse-keeper-client -h 127.0.0.1 -p 9181 -q \"reconfig remove '3'\"").await;
        for keeper in [k1, k2] {
            sh(keeper, "sed -i '/<id>3</d' /etc/clickhouse-keeper/keeper_config.d/zz-keephouse-members.xml").await;
        }
        Docker.terminate(permit(k3)).await.unwrap();
        // An operation has taken a server out of traffic, and is not over.
        mark(second, "retiring", "op-1").await;
        Docker.detach_traffic(&second.id, MINUTE).await.unwrap();
        assert_eq!(reboot().await, are(&[(k1, on), (k2, on), (first, on), (second, on)]));
        assert_eq!((traffic(first).await, traffic(second).await), (Traffic::Serving, Traffic::Out));
        assert_eq!(sql(first, "SELECT count() FROM t").await, "100");

        // It has switched the machine off. An old replica that comes back can do harm.
        Docker.stop(&second.id, MINUTE).await.unwrap();
        assert_eq!(reboot().await, are(&[(k1, on), (k2, on), (first, on), (second, off)]));
        // Somebody starts it all the same. From then on it is a machine like the others.
        docker(&["start", second.id.as_str()]);
        Docker.wait_ready(&second.id, MINUTE).await.unwrap();
        assert_eq!(reboot().await, are(&[(k1, on), (k2, on), (first, on), (second, on)]));

        // The same for one that had crashed before the operation wanted it off.
        docker(&["kill", second.id.as_str()]);
        Docker.stop(&second.id, MINUTE).await.unwrap();
        assert_eq!(reboot().await, are(&[(k1, on), (k2, on), (first, on), (second, off)]));

        // It has removed the machine.
        Docker.terminate(permit(second)).await.unwrap();
        assert_eq!(reboot().await, are(&[(k1, on), (k2, on), (first, on)]));
        // From now on the nodes do not follow the shape, so nothing is missing, whatever gets lost.
        cluster.kill_with_disk(k2).await.unwrap();
        assert_eq!(cluster.resolve(Wanted::default()).await.unwrap().0, shape);
        assert_eq!(disks_of(&cluster).len(), 2);

        // A cluster that has lost everything is made anew, whatever was removed from the old one.
        for node in [k1, first] {
            cluster.kill_with_disk(node).await.unwrap();
        }
        let new = cluster.up(ONE, DEFAULT_VERSION).await.unwrap().topology;
        assert_eq!(new.live().map(|n| n.name.as_str()).collect::<Vec<_>>(), ["k1", "s1r1"]);
        assert_eq!(new.nodes.len(), 5 + 2, "the old ones are still listed as terminated");
        assert_eq!(cluster.up(ONE, DEFAULT_VERSION).await.unwrap().topology, new);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_lost_server_is_made_again_and_gets_clients_when_it_has_the_tables() {
    let shape = Shape { replicas: 2, ..ONE };
    on_cluster("lost", shape, DEFAULT_VERSION, async move |cluster, topology| {
        let (first, second) = (find(&topology, "s1r1"), find(&topology, "s1r2"));
        let both = async |one: &Node, other: &Node| (traffic(one).await, traffic(other).await);
        assert_eq!(both(&first, &second).await, (Traffic::Serving, Traffic::Serving));
        let engine = "(x UInt64) ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY x";
        sql(&first, &format!("CREATE TABLE t ON CLUSTER main {engine}")).await;
        sql(&first, "INSERT INTO t SELECT number FROM numbers(100)").await;

        // A removal that was refused at the last moment is no removal.
        assert_eq!(refused(Docker.terminate(stale_permit(&second)).await), "stale-observation");
        cluster.kill_with_disk(&second).await.unwrap();
        let kept_out = async |because: &str| {
            let up = cluster.up(shape, DEFAULT_VERSION).await.unwrap();
            assert!(up.kept_out.len() == 1 && up.kept_out["s1r2"].contains(because), "{because}: {:?}", up.kept_out);
            up.topology
        };
        let new = find(&kept_out("lacks, or has with another UUID: default.t. Create").await, "s1r2");
        assert_ne!(new.id, second.id);
        // Clients would hear that there is no such table.
        assert_eq!(sql(&new, "EXISTS t").await, "0");
        assert_eq!(both(&first, &new).await, (Traffic::Serving, Traffic::Out));

        let uuid = sql(&first, "SELECT uuid FROM system.tables WHERE name = 't'").await;
        // Keeper takes the lost server for alive until its session ends.
        let alive = "SELECT count() FROM system.zookeeper WHERE path = '/t/replicas/s1r2' AND name = 'is_active'";
        eventually(&first, alive, "0").await;
        sql(&first, "SYSTEM DROP REPLICA 's1r2' FROM TABLE t").await;
        sql(&new, &format!("CREATE TABLE t UUID '{uuid}' {engine}")).await;
        // A table that does not replicate and is on one server only keeps the other one out as well.
        sql(&first, "CREATE TABLE only_here (x UInt8) ENGINE = MergeTree ORDER BY x").await;
        kept_out("default.only_here").await;
        sql(&first, "DROP TABLE only_here SYNC").await;
        // While an operation is busy with the other server, nobody compares.
        mark(&first, "active", "op-1").await;
        kept_out("an operation is not over: s1r1").await;
        assert_eq!(traffic(&new).await, Traffic::Out);
        mark(&first, "active", "").await;
        // Only the new one is let in. Who took the other one out has a reason.
        Docker.detach_traffic(&first.id, MINUTE).await.unwrap();
        assert_eq!(cluster.up(shape, DEFAULT_VERSION).await.unwrap().kept_out, BTreeMap::new());
        assert_eq!(both(&first, &new).await, (Traffic::Out, Traffic::Serving));
        eventually(&new, "SELECT count() FROM t", "100").await;

        // And only once.
        Docker.detach_traffic(&new.id, MINUTE).await.unwrap();
        assert_eq!(cluster.up(shape, DEFAULT_VERSION).await.unwrap().kept_out, BTreeMap::new());
        assert_eq!(traffic(&new).await, Traffic::Out);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn shards_know_each_other() {
    let shape = Shape { shards: 2, replicas: 2, ..ONE };
    on_cluster("shards", shape, DEFAULT_VERSION, async |_, topology| {
        let all =
            "SELECT getMacro('replica'), getMacro('shard') FROM clusterAllReplicas('main', system.one) ORDER BY ALL";
        let first = find(&topology, "s1r1");
        assert_eq!(sql(&first, all).await, "s1r1\t1\ns1r2\t1\ns2r1\t2\ns2r2\t2");
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_others_made_is_left_alone() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let cluster = LocalCluster::new("taken").unwrap().with_prefix(PREFIX).unwrap();
    cluster.down().await.unwrap();
    for (kind, name) in [("network", cluster.network()), ("volume", format!("{}-slots", cluster.network()))] {
        docker(&[kind, "create", &name]);
        let up = cluster.up(ONE, DEFAULT_VERSION).await;
        cluster.down().await.unwrap();
        let still_there = docker(&[kind, "ls", "--quiet", "--filter", &format!("name={name}")]);
        docker(&[kind, "rm", &name]);
        assert_eq!(refused(up), "name-taken", "a {kind} of somebody else was used");
        assert!(!still_there.is_empty(), "the {kind} of somebody else is gone");
    }
}

/// The topology and the permits go by the name, so with two clusters of one name a permit for a node of
/// one would do for the other.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_name_belongs_to_one_cluster() {
    on_cluster("same", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let other = LocalCluster::new("same").unwrap().with_prefix(&format!("{PREFIX}p2-")).unwrap();
        let (up, made) = (other.up(ONE, DEFAULT_VERSION).await, other.status().await.unwrap());
        other.down().await.unwrap();
        assert_eq!((refused(up).as_str(), made), ("cluster-name-taken", vec![]));
        assert_eq!(cluster.up(ONE, DEFAULT_VERSION).await.unwrap().topology, topology);

        // Neither sees the other when both begin at the same moment, so they look again at the end.
        cluster.down().await.unwrap();
        let both = tokio::join!(cluster.up(ONE, DEFAULT_VERSION), other.up(ONE, DEFAULT_VERSION));
        other.down().await.unwrap();
        for up in <[_; 2]>::from(both) {
            assert!(up.is_err() || up.unwrap().topology.nodes.len() == 2, "nodes of two clusters in one topology");
        }
    })
    .await;
}

/// A kh that was built with other image files has another image for the same version.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_newer_kh_keeps_the_cluster_and_its_image() {
    on_cluster("newer", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let image = topology.nodes[0].image.clone().unwrap();
        let old_image = format!("{}-0123456789ab", image.rsplit_once('-').unwrap().0);
        docker(&["tag", &image, &old_image]);
        cluster.down().await.unwrap();
        // A `docker` that cannot read its own configuration warns in front of every answer, and works.
        let use_old_image = "echo 'WARNING: Error loading config file: open config.json: permission denied' >&2
if [ \"$1\" = create ]; then for a; do
  shift; case $a in *-node:*) a=${a%-*}-0123456789ab ;; esac; set -- \"$@\" \"$a\"
done; fi";
        assert!(run_helper(use_old_image, &[("KH_TEST_TASK", "up"), ("KH_TEST_CLUSTER", cluster.name().as_str())]));

        let before = Docker.topology(cluster.name()).await.unwrap();
        assert!(before.nodes.iter().all(|n| n.image.as_ref() == Some(&old_image)), "{before:#?}");
        assert_eq!(cluster.resolve(Wanted::default()).await.unwrap(), (ONE, DEFAULT_VERSION.to_owned()));
        assert_eq!(cluster.up(ONE, DEFAULT_VERSION).await.unwrap().topology, before);
        // What is missing is made like the rest.
        cluster.kill_with_disk(&find(&before, "s1r1")).await.unwrap();
        let after = cluster.up(ONE, DEFAULT_VERSION).await.unwrap().topology;
        assert_eq!(find(&after, "s1r1").image, Some(old_image.clone()));
        docker(&["rmi", &old_image]);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_failed_download_is_what_the_error_says() {
    let _turn = ONE_AT_A_TIME.lock().await;
    // The plain image is there, but from 26.12 on no node can be built from it.
    let offline = "case \"$*\" in
  'image inspect'*-ubuntu | 'image inspect'*-node:*) echo 'Error response from daemon: No such image: x' >&2; exit 1 ;;
  'image inspect'*) echo null; exit 0 ;;
  pull*) echo 'Error response from daemon: dial tcp 192.0.2.1:443: connect: no route to host' >&2; exit 1 ;;
  build*) echo 'this must not be built' >&2; exit 1 ;;
esac";
    let vars = |error| [("KH_TEST_TASK", "no-up"), ("KH_TEST_CLUSTER", "offline"), ("KH_TEST_ERROR", error)];
    assert!(run_helper(offline, &vars("connect: no route to host")));

    // The same for a build: a full disk and a missing network have the same exit status. This one really
    // runs, with whatever builder there is. Only the old one also names the reason when it is to be quiet.
    let mark = format!("{PREFIX}broken-build-{}", std::process::id());
    let broken = format!(
        "case \"$1 $2 $*\" in
  'image inspect '*-node:*) echo 'Error response from daemon: No such image: x' >&2; exit 1 ;;
  build*' --quiet '*) echo 'ERROR: failed to build: exit code: 100' >&2; exit 1 ;;
  build*) for dir; do :; done
    printf 'ARG BASE\\nFROM ${{BASE}}\\nRUN : {mark}; echo no space is left >&2; exit 100\\n' >\"$dir/Dockerfile\" ;;
esac"
    );
    assert!(run_helper(&broken, &vars("no space is left\n")));
    let commands = docker(&["ps", "--all", "--no-trunc", "--format", "{{.Command}}"]);
    assert!(!commands.contains(&mark), "the container of the failed command is still there");
}

/// Before anything is downloaded, built or made.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_docker_that_cannot_run_nodes_is_refused_at_once() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let begins = "case \"$1 $2\" in
  'pull '* | 'build '* | 'create '* | 'run '* | *' create') echo \"$* came before the refusal\" >&2; exit 1 ;;
esac";
    for (question, answer, error) in [
        ("version", "24.0.9 29.5.2", "Docker 28 or later, and the version of this `docker` command is `24.0.9`"),
        ("version", "29.5.2 27.5.1", "Docker 28 or later, and the version of this Docker engine is `27.5.1`"),
        ("info", "1", "cgroups v2, and this Docker engine has version `1`"),
    ] {
        let fake = format!("[ \"$1\" = {question} ] && {{ echo '{answer}'; exit; }}\n{begins}");
        let vars = [("KH_TEST_TASK", "no-up"), ("KH_TEST_CLUSTER", "refused"), ("KH_TEST_ERROR", error)];
        assert!(run_helper(&fake, &vars), "{error}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn two_runs_at_the_same_time_agree() {
    on_cluster("twice", ONE, DEFAULT_VERSION, async |cluster, _| {
        for _ in 0..2 {
            let downs = tokio::join!(cluster.down(), cluster.down());
            assert!(downs.0.is_ok() && downs.1.is_ok(), "{downs:?}");
            let ups = tokio::join!(cluster.up(ONE, DEFAULT_VERSION), cluster.up(ONE, DEFAULT_VERSION));
            let (Ok(one), Ok(other)) = &ups else { panic!("{ups:?}") };
            let (one, other) = (&one.topology, &other.topology);
            let ids = |t: &Topology| t.nodes.iter().map(|n| n.id.clone()).collect::<Vec<_>>();
            assert!(ids(one) == ids(other) && one.nodes.len() == 2, "{ups:#?}");

            let node = find(one, "s1r1");
            let gone = tokio::join!(Docker.terminate(permit(&node)), Docker.terminate(permit(&node)));
            for answer in <[_; 2]>::from(gone) {
                assert!(matches!(answer, Ok(()) | Err(Error::NotFound(_))), "{answer:?}");
            }
            assert_eq!(disks_of(&cluster), [disk_of(&find(one, "k1"))]);
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cluster_keeps_the_shape_and_version_it_has() {
    for version in VERSIONS {
        let shape = Shape { replicas: 2, ..ONE };
        on_cluster("versions", shape, version, async move |cluster, topology| {
            let node = find(&topology, "s1r1");
            assert_eq!(sql(&node, "SELECT version()").await, version);

            // What nobody names stays. What somebody names counts, also when `up` will refuse it.
            let has = (shape, version.to_owned());
            assert_eq!(cluster.resolve(Wanted::default()).await.unwrap(), has);
            let other = Wanted { shards: Some(3), version: Some("26.9".into()), ..Wanted::default() };
            let other = cluster.resolve(other).await.unwrap();
            assert_eq!(other, (Shape { shards: 3, ..shape }, "26.9".to_owned()));
            assert_eq!(refused(cluster.up(other.0, &has.1).await), "local-cluster-exists");
            let new = LocalCluster::new("not-there").unwrap().with_prefix(PREFIX).unwrap();
            let one = Wanted { replicas: Some(1), ..Wanted::default() };
            assert_eq!(new.resolve(one).await.unwrap(), (ONE, DEFAULT_VERSION.to_owned()));

            cluster.partition(&node).await.unwrap();
            sh(&node, "! ip route get 1.1.1.1 2>/dev/null").await;
            cluster.heal(&node).await.unwrap();
            sh(&node, "ip route get 1.1.1.1").await;
        })
        .await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn launches_at_the_same_time_make_one_machine() {
    on_cluster("race", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        let mut request = one_more(&topology, &like, "s1r2");
        request.user_data.push_str("# hunter2\n");
        // A removal that is interrupted leaves the disk behind. The next machine must not start with it.
        let first = launch(&request).await;
        sh(&first, "touch /var/lib/clickhouse/old").await;
        docker(&["rm", "--force", first.id.as_str()]);
        assert_eq!(disks_of(&cluster).len(), 3, "the disk of the first machine should still be there");

        let at_once = |requests: Vec<LaunchRequest>| {
            let launches = requests.into_iter().map(|r| tokio::spawn(async move { Docker.launch(&r).await }));
            let launches: Vec<_> = launches.collect();
            async move {
                let mut answers = Vec::new();
                for launch in launches {
                    answers.push(launch.await.unwrap());
                }
                answers
            }
        };
        let nodes: Vec<Node> = at_once(vec![request.clone(); 4]).await.into_iter().map(Result::unwrap).collect();
        let new = Docker.wait_ready(&nodes[0].id, MINUTE).await.unwrap();
        assert!(nodes.iter().all(|n| n.id == new.id), "{nodes:#?}");
        assert_eq!(Docker.topology(cluster.name()).await.unwrap().nodes.len(), 3);
        // The one of the first machine, and one for each node. The launches that lost left none.
        assert_eq!(disks_of(&cluster).len(), 4);
        sh(&new, "[ ! -e /var/lib/clickhouse/old ] && cloud-init status --wait").await;
        // Nor did they leave their user data, which can hold secrets.
        let folders =
            in_slots(&cluster, &like, "grep -rl hunter2 . || for kind in boot nodes links; do ls $kind | wc -l; done");
        assert_eq!(folders, "4\n4\n4", "one for each machine that there was");
        Docker.attach_traffic(&new.id, MINUTE).await.unwrap();

        // One token is one machine, whatever else the requests ask for. The others hear about it.
        let named = |n: u32| LaunchRequest {
            idempotency_token: "contested".into(),
            name: format!("c{n}"),
            tags: BTreeMap::from([(tags::HOST.into(), format!("c{n}"))]),
            user_data: String::new(),
            ..request.clone()
        };
        let answers = at_once((0..3).map(named).collect()).await;
        let made: Vec<&Node> = answers.iter().flatten().collect();
        assert_eq!(made.len(), 1, "{answers:#?}");
        assert!(answers.iter().flat_map(|a| a.as_ref().err()).all(|e| e.to_string().contains("other settings")));
        Docker.terminate(permit(made[0])).await.unwrap();
        for other in [
            LaunchRequest { user_data: "#!/bin/sh\n".into(), ..request.clone() },
            LaunchRequest { new_data_disk: false, ..request.clone() },
        ] {
            let answer = Docker.launch(&other).await;
            assert!(matches!(&answer, Err(Error::Config(why)) if why.contains("other settings")), "{answer:?}");
        }

        // Another token is another machine, even with the same name.
        let other = LaunchRequest { idempotency_token: "another".into(), name: new.name.clone(), ..request.clone() };
        let other = Docker.launch(&other).await.unwrap();
        assert_ne!(other.id, new.id);
        assert_eq!(other.name, new.name);
        let no_token = LaunchRequest { idempotency_token: String::new(), ..request };
        assert!(Docker.launch(&no_token).await.is_err());
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_launch_copies_the_node_and_takes_only_node_images() {
    on_cluster("copy", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        // Such a container would run and be no use to anybody.
        for image in ["clickhouse/clickhouse-server:26.8.74.6", "kh-test-docker-no-such:image"] {
            let request = LaunchRequest { image: Some(image.into()), ..one_more(&topology, &like, "s1r2") };
            assert_eq!(refused(Docker.launch(&request).await), "not-a-node-image");
        }
        // The marks of an operation belong to the node that it works on.
        mark(&like, "active", "op-1").await;
        let topology = Docker.topology(cluster.name()).await.unwrap();
        let traffic = BTreeMap::from([("keephouse.local/traffic".to_owned(), "attached".to_owned())]);
        let request = LaunchRequest { tags: traffic.clone(), ..one_more(&topology, &like, "s1r2") };
        assert_eq!(refused(Docker.launch(&request).await), "reserved-tag");
        assert_eq!(refused(Docker.set_tags(&like.id, &traffic).await), "reserved-tag");
        // One such node, and nobody could read the topology.
        for (key, value) in [(tags::ROLES, "keeper"), (tags::ROLES, "Server"), (tags::KEEPER_ID, "2"), (tags::HOST, "")]
        {
            let mut request = one_more(&topology, &like, "s1r2");
            request.tags.insert(key.into(), value.into());
            let odd = Docker.launch(&request).await;
            assert!(
                matches!(&odd, Err(Error::Config(why)) if why.contains("no node: tag keephouse:")),
                "{key}: {odd:?}"
            );
        }
        assert_eq!(Docker.topology(cluster.name()).await.unwrap(), topology, "a refusal changes nothing");

        // Limits and image come from the other node, and any tag that EC2 takes is kept.
        let mut request =
            LaunchRequest { idempotency_token: "ends in a space ".into(), ..one_more(&topology, &like, "s1r2") };
        request.tags.insert("team=x".into(), "a = b, 'c' \"d\"".into());
        let copy = Docker.launch(&request).await.unwrap();
        assert_eq!(like.machine_type.as_deref(), Some("docker-2cpu-1000m"));
        assert_eq!((&copy.machine_type, &copy.image), (&like.machine_type, &like.image));
        assert_eq!(copy.tags["team=x"], request.tags["team=x"]);
        assert_eq!((&copy.operation, copy.host.as_str()), (&None, "s1r2"));
        assert_ne!(disk_of(&Docker.wait_ready(&copy.id, MINUTE).await.unwrap()), disk_of(&like));

        // A copy that only runs Keeper is no replica of any shard.
        let keeper = [(tags::ROLES, "keeper"), (tags::KEEPER_ID, "2"), (tags::HOST, "k2")];
        let keeper = keeper.map(|(k, v)| (k.to_owned(), v.to_owned()));
        let keeper = LaunchRequest {
            tags: keeper.into(),
            user_data: String::new(),
            new_data_disk: false,
            ..one_more(&topology, &like, "k2")
        };
        let keeper = launch(&keeper).await;
        assert_eq!((keeper.shard, keeper.replica, keeper.keeper_id), (None, None, Some(2)));
        assert_eq!(keeper.data_disks, Some(vec![]));
        cluster.kill_with_disk(&find(&Docker.topology(cluster.name()).await.unwrap(), "k2")).await.unwrap();

        // Another version, as an upgrade does it.
        let image = cluster.node_image("26.3.84.3").await.unwrap();
        let old_request = LaunchRequest { image: Some(image.clone()), ..one_more(&topology, &like, "s1r3") };
        let old = Docker.launch(&old_request).await.unwrap();
        assert_eq!(old.image, Some(image));
        Docker.attach_traffic(&old.id, MINUTE).await.unwrap();
        assert_eq!(sql(&old, "SELECT version()").await, "26.3.84.3");

        // The same launch again finds its machine, also when the node it was copied from is gone. A launch
        // that made none does not.
        assert_eq!(Docker.launch(&request).await.unwrap().id, copy.id);
        cluster.kill_with_disk(&like).await.unwrap();
        assert_eq!(Docker.launch(&request).await.unwrap().id, copy.id);
        let late = Docker.launch(&LaunchRequest { idempotency_token: "late".into(), ..request.clone() }).await;
        assert!(matches!(late, Err(Error::NotFound(_))), "{late:?}");
        let elsewhere = LaunchRequest {
            like: NodeId::new("0".repeat(64)),
            idempotency_token: "elsewhere".into(),
            ..request.clone()
        };
        assert!(matches!(Docker.launch(&elsewhere).await, Err(Error::NotFound(_))));

        // A machine that is gone does not come back under its old token, as on EC2.
        Docker.terminate(permit(&copy)).await.unwrap();
        cluster.kill_with_disk(&old).await.unwrap();
        for (request, id) in [(&request, &copy.id), (&old_request, &old.id)] {
            let gone = Docker.launch(request).await.unwrap();
            assert_eq!((gone.state, &gone.id, gone.data_disks), (NodeState::Terminated, id, None));
            assert!(!container_exists(id));
        }
        let other = LaunchRequest { name: "x".into(), ..request };
        assert!(matches!(Docker.launch(&other).await, Err(Error::Config(_))), "other settings");
    })
    .await;
}

/// An upgrade changes what runs in a container, and never its image. So a copy needs another one.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_copy_can_have_the_version_that_the_node_was_upgraded_to() {
    on_cluster("image", ONE, "26.3.84.3", async |cluster, topology| {
        let like = find(&topology, "s1r1");
        assert_eq!(Docker.image_for(&like.id, "26.3.84.3").await.unwrap(), like.image, "it has that one");

        let image = Docker.image_for(&like.id, "26.8.74.6").await.unwrap().unwrap();
        assert_eq!(image, cluster.node_image("26.8.74.6").await.unwrap());
        // The run that asked first may have died before the launch. Nothing is built for the next one.
        let builds_nothing = "case \"$1\" in build | pull) echo 'it is there already' >&2; exit 1 ;; esac";
        assert!(run_helper(builds_nothing, &task("image", &cluster, &image)));

        let copy = launch(&LaunchRequest { image: Some(image), ..one_more(&topology, &like, "s1r2") }).await;
        assert_eq!(sh(&copy, "clickhouse-server --version | grep -o '26[0-9.]*[0-9]'").await, "26.8.74.6");
        // And back, as after `kh upgrade --downgrade`.
        assert_eq!(Docker.image_for(&copy.id, "26.3.84.3").await.unwrap(), like.image);

        for wrong in ["latest", "25.8.1.1", ""] {
            let answer = Docker.image_for(&like.id, wrong).await;
            assert!(matches!(answer, Err(Error::Config(_))), "{wrong}: {answer:?}");
        }
        let nobody = Docker.image_for(&NodeId::new("0".repeat(64)), "26.8.74.6").await;
        assert!(matches!(nobody, Err(Error::NotFound(_))), "{nobody:?}");
    })
    .await;
}

/// Runs in a process of its own, started by the tests below with a `docker` that misbehaves.
#[tokio::test]
#[ignore = "started by other tests"]
async fn helper() {
    let Ok(task) = std::env::var("KH_TEST_TASK") else { return };
    let arg = |name: &str| std::env::var(name).unwrap();
    let cluster = LocalCluster::new(&arg("KH_TEST_CLUSTER")).unwrap().with_prefix(PREFIX).unwrap();
    if task == "up" {
        cluster.up(ONE, DEFAULT_VERSION).await.unwrap();
        return;
    }
    if task == "no-up" {
        let error = cluster.up(ONE, "26.12.5.12").await.unwrap_err().to_string();
        assert!(error.contains(&arg("KH_TEST_ERROR")), "{error}");
        return;
    }
    let topology = Docker.topology(cluster.name()).await.unwrap();
    let node = topology.with_role(Role::Server).next().unwrap().clone();
    match task.as_str() {
        "launch" => {
            Docker.launch(&one_more(&topology, &node, &arg("KH_TEST_NAME"))).await.unwrap();
        }
        "boot" => drop(launch(&one_more(&topology, &node, &arg("KH_TEST_NAME"))).await),
        "attach" => {
            let target = find(&topology, &arg("KH_TEST_NAME"));
            Docker.attach_disk(&target.id, &arg("KH_TEST_DISK"), MINUTE).await.unwrap();
        }
        "point" => {
            let target = find(&topology, &arg("KH_TEST_NAME"));
            Docker.point_name("s1r1", &target.id).await.unwrap();
        }
        "put" => {
            let error = Docker.put_file(&node, "/tmp/f", b"new contents", 0o600, "root:root").await.unwrap_err();
            assert!(error.to_string().contains("cut short"), "{error}");
        }
        "run" => {
            let script = Script::new("test", "touch /tmp/ran\ntrue the rest of the script");
            not_sent(Docker.run(&node, &script).await, "cut short");
        }
        "traffic" => {
            let (target, because) = (find(&topology, &arg("KH_TEST_NAME")), arg("KH_TEST_ERROR"));
            let asked = Docker.traffic(&target.id).await.unwrap_err();
            let left = Docker.detach_traffic(&target.id, MINUTE).await.unwrap_err();
            assert!(asked.to_string().contains(&because) && left.to_string().contains(&because), "{asked:?} {left:?}");
            // The node goes as soon as its last client has gone. Nobody may hear that nothing has happened.
            assert!(!matches!(left, Error::NotSent { .. }), "{left:?}");
        }
        "image" => {
            let image = Docker.image_for(&node.id, "26.8.74.6").await.unwrap();
            assert_eq!(image, Some(arg("KH_TEST_NAME")));
        }
        "ask" => drop(Docker.traffic(&find(&topology, &arg("KH_TEST_NAME")).id).await.unwrap()),
        "lose" => cluster.kill_with_disk(&node).await.unwrap(),
        "leave" => Docker.detach_traffic(&find(&topology, &arg("KH_TEST_NAME")).id, MINUTE).await.unwrap(),
        "cut-launch" => {
            let error = Docker.launch(&one_more(&topology, &node, &arg("KH_TEST_NAME"))).await.unwrap_err();
            assert!(error.to_string().contains("cut short"), "{error}");
        }
        "no-boot" => {
            let began = Instant::now();
            let made = Docker.launch(&one_more(&topology, &node, &arg("KH_TEST_NAME"))).await.unwrap();
            let error = Docker.wait_ready(&made.id, 5 * MINUTE).await.unwrap_err().to_string();
            assert!(began.elapsed() < MINUTE, "only after {:?}: {error}", began.elapsed());
            assert!(error.contains("control group") && !error.contains("inotify"), "{error}");
        }
        "detach" => {
            let disk = arg("KH_TEST_DISK");
            assert_eq!(refused(Docker.detach_disk(&node.id, &disk, MINUTE).await), "machine-not-stopped");
        }
        other => panic!("{other}"),
    }
}

/// What [`helper`] is told to do, and with which node.
fn task<'a>(task: &'a str, cluster: &'a LocalCluster, name: &'a str) -> [(&'a str, &'a str); 3] {
    [("KH_TEST_TASK", task), ("KH_TEST_CLUSTER", cluster.name().as_str()), ("KH_TEST_NAME", name)]
}

/// Run [`helper`] with a shell script in front of `docker`. The script sees `$REAL`, the real one.
fn run_helper(script: &str, vars: &[(&str, &str)]) -> bool {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let fake = dir.path().join("docker");
    std::fs::write(&fake, format!("#!/bin/sh\n{script}\nexec \"$REAL\" \"$@\"\n")).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::var("PATH").unwrap();
    let real = std::env::split_paths(&path).map(|dir| dir.join("docker")).find(|file| file.exists()).unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "helper", "--ignored", "--nocapture"])
        .env("PATH", format!("{}:{path}", dir.path().display()))
        .env("REAL", real)
        .envs(vars.iter().copied())
        .status()
        .unwrap();
    status.success()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_launch_that_crashed_is_continued() {
    on_cluster("crash", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        let kill_before = |command: &str| format!("[ \"$1\" = {command} ] && {{ kill -9 $PPID; exit 1; }}");
        // Killed before there is a container. The next try starts from nothing.
        for command in ["volume", "run", "create"] {
            assert!(!run_helper(&kill_before(command), &task("launch", &cluster, "s1r2")));
            assert_eq!(Docker.topology(cluster.name()).await.unwrap(), topology, "before `docker {command}`");
        }
        // The last of them left its user data, which can hold secrets. The next launch takes that away when it
        // is old. What is new could belong to a launch that goes on at this moment.
        let left = |name: &str| in_slots(&cluster, &like, &format!("grep -rl '<replica>{name}<' boot | wc -l"));
        let age = || in_slots(&cluster, &like, "touch -d '11 minutes ago' boot/*");
        assert_eq!(left("s1r2"), "1");
        age();
        assert!(!run_helper(&kill_before("create"), &task("launch", &cluster, "s1r2")));
        assert_eq!(left("s1r2"), "1");
        assert_eq!(in_slots(&cluster, &like, "ls nodes | wc -l"), "3", "two nodes and the launch that was killed");

        // User data that arrives cut short makes no machine, and leaves nothing.
        let cut = "case \"$*\" in *'user data arrived cut short'*) head -c 20 | \"$REAL\" \"$@\"; exit ;; esac";
        assert!(run_helper(cut, &task("cut-launch", &cluster, "s1r9")));
        assert_eq!(Docker.topology(cluster.name()).await.unwrap(), topology);
        assert_eq!(in_slots(&cluster, &like, &format!("ls nodes boot | grep -c {PREFIX}")), "6");

        // Killed after the container was made, and after it was started.
        for (first, name) in [("", "s1r2"), ("\"$REAL\" \"$@\";", "s1r3")] {
            // The user data lists the nodes there are, and the next try has to ask for the same thing.
            let before = Docker.topology(cluster.name()).await.unwrap();
            let kill = format!("[ \"$1\" = start ] && {{ {first} kill -9 $PPID; exit 1; }}");
            assert!(!run_helper(&kill, &task("launch", &cluster, name)));
            let half = find(&Docker.topology(cluster.name()).await.unwrap(), name);
            assert!(!first.is_empty() || half.state == NodeState::Pending, "{half:#?}");

            // An operation that finds the machine in the topology does not launch it again. It comes up all
            // the same, with its user data, as on EC2.
            let whole = Docker.wait_ready(&half.id, MINUTE).await.unwrap();
            assert_eq!(sh(&whole, "cloud-init status --wait; ls /var/lib/kh-local/boot").await, "status: done");
            assert_eq!(sql(&whole, "SELECT getMacro('replica')").await, name);
            Docker.attach_traffic(&whole.id, MINUTE).await.unwrap();
            let again = Docker.launch(&one_more(&before, &like, name)).await.unwrap();
            assert_eq!(again.id, half.id, "{name}");
        }
        let lose = async |name: &str| {
            let node = find(&Docker.topology(cluster.name()).await.unwrap(), name);
            cluster.kill_with_disk(&node).await.unwrap();
        };
        lose("s1r3").await;

        // On EC2 a launch does not wait until the machine takes commands, so nobody may rely on that.
        assert!(run_helper("[ \"$1\" = exec ] && exit 1", &task("launch", &cluster, "s1r4")));
        lose("s1r4").await;
        // Kiri cannot look into a container that is ending at that moment. That is no reason to give up.
        let dir = tempfile::tempdir().unwrap();
        let ending = format!(
            "once={}/once
[ \"$1\" = cp ] && [ ! -e $once ] && {{ touch $once
  echo 'Error response from daemon: container ab: chroot: No such file or directory (os error 2)' >&2; exit 1; }}",
            dir.path().display()
        );
        assert!(run_helper(&ending, &task("ask", &cluster, "s1r1")));
        assert!(dir.path().join("once").exists());
        // systemd can give up at once when the containers of this computer use up what Linux has for that.
        let dir = tempfile::tempdir().unwrap();
        let gives_up = format!(
            "once={}/once
case $1 in
  start) \"$REAL\" \"$@\" || exit; [ -e $once ] || {{ touch $once; \"$REAL\" kill \"$2\" >/dev/null; }}; exit ;;
  container) \"$REAL\" \"$@\" | sed 's/\"ExitCode\": 137/\"ExitCode\": 255/'; exit ;;
  logs) echo 'Failed to allocate manager object: Too many open files'; exit ;;
esac",
            dir.path().display()
        );
        assert!(run_helper(&gives_up, &task("boot", &cluster, "s1r5")), "a boot that failed is tried again");
        assert!(dir.path().join("once").exists());
        let node = find(&Docker.topology(cluster.name()).await.unwrap(), "s1r5");
        assert_eq!(sh(&node, "cloud-init status --wait").await, "status: done");
        lose("s1r5").await;
        // Any other reason stays, and the error names it instead of that one. On Kiri a node starts because it may mount.
        let read_only = "[ \"$1\" = create ] && for a; do
  shift; [ \"$a\" != writable-cgroups=true ] || a=writable-cgroups=false; [ \"$a\" != SYS_ADMIN ] || a=CHOWN
  set -- \"$@\" \"$a\"
done";
        assert!(run_helper(read_only, &task("no-boot", &cluster, "s1r6")));
        lose("s1r6").await;

        // `up` takes old user data away too, and nothing that a node has.
        assert!(!run_helper(&kill_before("create"), &task("launch", &cluster, "s1r7")));
        assert_eq!(left("s1r7"), "1");
        age();
        cluster.up(ONE, DEFAULT_VERSION).await.unwrap();
        assert_eq!(left("s1r7"), "0");
        assert_eq!(in_slots(&cluster, &like, "ls nodes | wc -l"), "3");
        docker(&["restart", like.id.as_str()]);
        assert_eq!(Docker.wait_ready(&like.id, MINUTE).await.unwrap().data_disks, like.data_disks);
    })
    .await;
}

/// What Docker says about a container can come too late or get lost, and the container is there all the same.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_keeps_its_disk_when_the_answer_was_lost() {
    on_cluster("answer", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        let eof = "echo 'error during connect: Post \"http://docker/containers/create\": EOF' >&2; exit 1";
        let create = |instead: &str| format!("[ \"$1\" = create ] && {{ {instead}; }}");
        let lost = create(&format!("\"$REAL\" \"$@\" >/dev/null; {eof}"));
        let is_whole = async |name: &str| {
            let node = find(&Docker.topology(cluster.name()).await.unwrap(), name);
            let node = Docker.wait_ready(&node.id, MINUTE).await.unwrap();
            assert_eq!(disk_of(&node).rsplit('-').next(), Some("disk"));
            assert_eq!(sh(&node, "cloud-init status --wait").await, "status: done", "{name}");
            node
        };

        // A launch goes on with such a container: with one that nobody spoke of, and with one that took Docker longer
        // than anybody waits.
        let late = create("\"$REAL\" \"$@\" >/dev/null; exec sleep 300");
        let helper = |shim: String, name: &'static str| {
            let cluster = cluster.clone();
            tokio::task::spawn_blocking(move || run_helper(&shim, &task("launch", &cluster, name)))
        };
        let (one, other) = (helper(lost.clone(), "s1r2"), helper(late, "s1r3"));
        assert_eq!((one.await.unwrap(), other.await.unwrap()), (true, true));
        for name in ["s1r2", "s1r3"] {
            cluster.kill_with_disk(&is_whole(name).await).await.unwrap();
        }

        // When it comes only after the launch has given up, the next one finds it. Its disk must be there until then.
        let later = create(&format!("(sleep 20; \"$REAL\" \"$@\") >/dev/null 2>&1 & {eof}"));
        assert!(!run_helper(&later, &task("launch", &cluster, "s1r4")));
        let deadline = Instant::now() + 2 * MINUTE;
        while Docker.topology(cluster.name()).await.unwrap().find("s1r4").is_none() {
            assert!(Instant::now() < deadline, "the container did not come");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let made = Docker.launch(&one_more(&topology, &like, "s1r4")).await.unwrap();
        assert_eq!(is_whole("s1r4").await.id, made.id);
        cluster.kill_with_disk(&made).await.unwrap();

        // Docker's own no leaves nothing to wait for, and nothing behind.
        let refuse = create("echo 'Error response from daemon: no space left on device' >&2; exit 1");
        assert!(!run_helper(&refuse, &task("launch", &cluster, "s1r5")));
        assert_eq!(disks_of(&cluster).len(), 2);
        assert_eq!(in_slots(&cluster, &like, "grep -rl '<replica>s1r5<' boot | wc -l"), "0");

        // The same for `up`, which makes a lost server again.
        cluster.kill_with_disk(&like).await.unwrap();
        assert!(run_helper(&lost, &task("up", &cluster, "")));
        assert!(cluster.status().await.unwrap().iter().all(|n| n.health == Health::Healthy));
    })
    .await;
}

/// Somebody tidies up by hand among the disks, and takes that of a machine that has never run.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_that_can_never_start_hides_no_other() {
    on_cluster("never", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        let kill = "[ \"$1\" = start ] && { kill -9 $PPID; exit 1; }";
        let request = one_more(&topology, &like, "s1r2");
        assert!(!run_helper(kill, &task("launch", &cluster, "s1r2")));
        let half = find(&Docker.topology(cluster.name()).await.unwrap(), "s1r2");
        // `docker volume prune` cannot do that. It takes no volume that `rm` would not.
        let rm = Command::new("docker").args(["volume", "rm", &format!("{}-slots", cluster.network())]).output();
        assert!(String::from_utf8(rm.unwrap().stderr).unwrap().contains("in use"));
        in_slots(&cluster, &like, &format!("rm -r 'disks/{}'", disk_of(&half)));

        let seen = Docker.topology(cluster.name()).await.unwrap();
        assert_eq!(
            seen.nodes.iter().filter(|n| n.id != half.id).collect::<Vec<_>>(),
            topology.nodes.iter().collect::<Vec<_>>()
        );
        let odd = find(&seen, "s1r2");
        assert_eq!((odd.state, &odd.data_disks, &odd.tags), (NodeState::Pending, &None, &half.tags));
        // Whoever needs the machine hears which one it is, and how to get rid of it without the others.
        let name = docker(&["inspect", "--format", "{{.Config.Hostname}}", half.id.as_str()]);
        let errors = [Docker.launch(&request).await.err(), cluster.up(ONE, DEFAULT_VERSION).await.err()];
        for error in errors.map(Option::unwrap) {
            assert!(error.to_string().contains(&format!("`docker rm --force {name}`")), "{error}");
        }
        docker(&["rm", "--force", &name]);
        let new = launch(&request).await;
        assert_ne!(new.id, half.id);
        assert_eq!(sh(&new, "cloud-init status --wait").await, "status: done");
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_up_that_crashed_is_continued() {
    on_cluster("again", ONE, DEFAULT_VERSION, async |cluster, _| {
        cluster.down().await.unwrap();
        let vars = task("up", &cluster, "");
        // Killed when Docker had made a container that prepares a node, and not started it yet.
        assert!(!run_helper("[ \"$1\" = run ] && { shift; \"$REAL\" create \"$@\"; kill -9 $PPID; exit 1; }", &vars));
        let slots = format!("volume={}-slots", cluster.network());
        assert_ne!(docker(&["ps", "--all", "--quiet", "--filter", &slots]), "");
        cluster.down().await.unwrap();
        assert_eq!(docker(&["volume", "ls", "--quiet", "--filter", &format!("name={}-", cluster.network())]), "");

        // `down` can come in the middle of a removal. Docker then makes the volume with the disks again, and it is no
        // stranger's volume to the next `up`.
        cluster.up(ONE, DEFAULT_VERSION).await.unwrap();
        let network = cluster.network();
        docker(&["rm", "--force", &format!("{network}-k1")]);
        let down = format!("[ \"$1\" = run ] && \"$REAL\" volume rm {network}-slots >/dev/null");
        assert!(run_helper(&down, &task("lose", &cluster, "")));
        assert!(!run_helper("[ \"$1\" = start ] && { kill -9 $PPID; exit 1; }", &vars));
        let half = cluster.status().await.unwrap();
        assert!(!half.is_empty() && half.iter().all(|n| n.node.state == NodeState::Pending), "{half:#?}");
        assert!(half.iter().all(|n| n.health != Health::Healthy), "{half:#?}");

        // Killed when everything runs and only the clients are missing.
        assert!(!run_helper("[ \"$1 $2\" = 'network connect' ] && { kill -9 $PPID; exit 1; }", &vars));
        let server = find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1");
        assert_eq!(traffic(&server).await, Traffic::Out);

        cluster.up(ONE, DEFAULT_VERSION).await.unwrap();
        let whole = cluster.status().await.unwrap();
        assert!(whole.len() == 2 && whole.iter().all(|n| n.health == Health::Healthy), "{whole:#?}");
        assert!(half.iter().all(|old| whole.iter().any(|new| new.node.id == old.node.id)), "made twice");
        assert_eq!(traffic(&server).await, Traffic::Serving);
    })
    .await;
}

/// Another kh, or somebody with `docker`, may change things at any moment.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_topology_can_be_read_while_it_changes() {
    on_cluster("busy", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let node = find(&topology, "s1r1");
        let changes = tokio::spawn({
            let (cluster, topology, node) = (cluster.clone(), topology.clone(), node.clone());
            async move {
                for round in 0..8 {
                    let request =
                        LaunchRequest { user_data: String::new(), ..one_more(&topology, &node, &format!("n{round}")) };
                    let new = Docker.launch(&request).await.unwrap();
                    let tag = |key: &str| BTreeMap::from([(key.to_owned(), round.to_string())]);
                    let (left, right) = (tag("left"), tag("right"));
                    let both = tokio::join!(Docker.set_tags(&node.id, &left), Docker.set_tags(&node.id, &right));
                    assert!(both.0.is_ok() && both.1.is_ok(), "{both:?}");
                    cluster.kill_with_disk(&new).await.unwrap();
                }
            }
        });
        // A machine that goes is listed as terminated from then on. At no moment is it in neither list.
        let mut listed = 0;
        while !changes.is_finished() {
            let (seen, status) = tokio::join!(Docker.topology(cluster.name()), cluster.status());
            let (seen, status) = (seen.unwrap(), status.unwrap());
            assert!(find(&seen, "s1r1").id == node.id && seen.live().count() <= 3, "{seen:#?}");
            assert!(seen.nodes.len() >= listed, "a machine is gone without a trace: {seen:#?}");
            listed = seen.nodes.len();
            assert!(status.iter().any(|n| n.node.id == node.id) && status.len() <= 3, "{status:#?}");
        }
        changes.await.unwrap();
        assert_eq!(Docker.topology(cluster.name()).await.unwrap().nodes.len(), 2 + 8);
        let tags = find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1").tags;
        assert_eq!((tags["left"].as_str(), tags["right"].as_str()), ("7", "7"));

        // The last change counts, also after one from a computer whose clock was ahead.
        let ahead = Timestamp::now().as_second().unsigned_abs() + 300;
        let ahead = Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, ahead, 0));
        let early = format!("{{\"{}\":\"retiring\",\"{}\":\"op-1\"}}", tags::OP_PHASE, tags::OP_ID);
        sh(&node, &format!("echo '{early}' >/var/lib/kh-local/seen/tags/{ahead}.json")).await;
        let marks = async || {
            let node = find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1");
            (node.phase, node.operation)
        };
        assert_eq!(marks().await, (Phase::Retiring, Some("op-1".into())));
        mark(&node, "active", "op-2").await;
        assert_eq!(marks().await, (Phase::Active, Some("op-2".into())));
        mark(&node, "", "").await;
        assert_eq!(marks().await, (Phase::Active, None));

        // A change that is half written when it is read counts once it is whole. One that stays
        // damaged is an error: nobody knows which tag it was meant to change.
        let half = "cd /var/lib/kh-local/seen/tags; printf '{\"half\"' >z.json; (sleep 0.3; printf '{\"half\":\"yes\"}' >z.json) >/dev/null 2>&1 &";
        sh(&node, half).await;
        assert_eq!(find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1").tags["half"], "yes");
        sh(&node, "printf '{' >/var/lib/kh-local/seen/tags/z.json").await;
        for damaged in [Docker.topology(cluster.name()).await.err(), Docker.terminate(permit(&node)).await.err()] {
            let advice = format!("`docker rm --force {}-s1r1`", cluster.network());
            assert!(damaged.as_ref().is_some_and(|e| e.to_string().contains(&advice)), "{damaged:?}");
        }
        // Other clusters are not troubled by that, and `status` says which node it is.
        assert_eq!(Docker.topology(&keephouse_core::ClusterName::new("another")).await.unwrap().nodes, []);
        let status = cluster.status().await.unwrap();
        let sick: Vec<_> = status.iter().filter(|n| n.health != Health::Healthy).collect();
        assert!(sick.len() == 1 && sick[0].node.id == node.id, "{status:#?}");
        assert!(matches!(&sick[0].health, Health::Unknown(why) if why.contains("tags")), "{sick:#?}");
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn user_data_runs_once_as_root_and_its_failure_shows() {
    on_cluster("boot", ONE, DEFAULT_VERSION, async |_, topology| {
        let like = find(&topology, "s1r1");
        let secret = "correct-horse-battery";
        let run = |name: &str, user_data: String| {
            let request = LaunchRequest { user_data, ..one_more(&topology, &like, name) };
            async move { launch(&request).await }
        };
        let good = run("good", format!("#!/bin/sh\necho {secret} >/dev/null\nid -u >>/root/ran\n"));
        let good = good.await;
        assert_eq!(sh(&good, "cloud-init status --wait; cat /root/ran").await, "status: done\n0");
        // The way keephouse-bootstrap tells, on EC2, that this very machine is set up.
        let set_up = "cd /var/lib; cmp keephouse/bootstrapped cloud/data/instance-id && cat keephouse/bootstrapped";
        assert_eq!(sh(&good, set_up).await, good.id.as_str());
        docker(&["restart", good.id.as_str()]);
        Docker.wait_ready(&good.id, MINUTE).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(sh(&good, "wc -l </root/ran").await, "1", "a reboot must not run the user data again");
        assert_eq!(sh(&good, "cloud-init status --wait").await, "status: done", "a reboot changes no result");
        let inspected = docker(&["inspect", good.id.as_str()]);
        assert!(!inspected.contains(secret));

        // A machine that goes down in the middle does not begin again: nobody knows what a second run does.
        let slow = run("slow", "#!/bin/sh\necho run >>/root/ran\nsleep 5\necho end >>/root/ran\n".into()).await;
        sh(&slow, "until [ -s /root/ran ]; do sleep 0.1; done").await;
        docker(&["restart", slow.id.as_str()]);
        Docker.wait_ready(&slow.id, MINUTE).await.unwrap();
        let status = "cloud-init status --wait; cat /root/ran; tail -n 1 /var/log/cloud-init-output.log";
        let status = sh(&slow, status).await;
        assert!(status.starts_with("status: error\nrun\nthe node went down"), "{status}");
        Docker.terminate(permit(&slow)).await.unwrap();

        for (name, broken) in [("bad", "#!/bin/sh\necho on purpose\nexit 7\n"), ("worse", "echo no interpreter\n")] {
            let node = run(name, broken.into()).await;
            let status = Script::new("status", "cloud-init status --wait");
            let output = Docker.run(&node, &status).await.unwrap();
            assert_eq!((output.status, output.stdout.trim_end()), (1, "status: error"), "{name}");
            let told = sh(&node, "cat /run/keephouse/bootstrap; [ ! -e /var/lib/keephouse/bootstrapped ]").await;
            assert!(told.starts_with("failed: "), "{told}");
            Docker.terminate(permit(&node)).await.unwrap();
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_node_is_a_machine_not_a_process() {
    on_cluster("machine", ONE, DEFAULT_VERSION, async |_, topology| {
        let node = find(&topology, "s1r1");
        let active = async |unit: &str| {
            let output = Docker.run(&node, &Script::new("ask", format!("systemctl is-active {unit}"))).await.unwrap();
            (output.status, output.stdout.trim_end().to_owned())
        };
        sql(&node, "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x").await;
        sql(&node, "INSERT INTO t VALUES (1)").await;

        // Root in a container is not root on a machine. A script that needs a network of its own says so.
        let network = Script::new("test", "unshare -n ip link set lo up");
        assert!(!Docker.run(&node, &network).await.unwrap().success());
        let output = Docker.run(&node, &network.with_own_network()).await.unwrap();
        assert!(output.success(), "{output:?}");

        // Stopped means stopped, and the node stays. Every start has an id of its own.
        let start_id = "systemctl show clickhouse-server -p InvocationID --value";
        let first = sh(&node, start_id).await;
        sh(&node, "systemctl stop clickhouse-server").await;
        assert_eq!(active("clickhouse-server").await, (3, "inactive".into()));
        sh(&node, "! pgrep -f /usr/bin/clickhouse-server").await;
        // `start` returns when the server answers, so this needs no waiting.
        sh(&node, "systemctl daemon-reload && systemctl start clickhouse-server.service").await;
        assert_eq!(sql(&node, "SELECT * FROM t").await, "1");
        let second = sh(&node, start_id).await;
        assert!(first.len() == 32 && second.len() == 32 && first != second, "{first} {second}");
        assert!(sh(&node, "journalctl -u clickhouse-server").await.contains("Stopped ClickHouse Server"));

        // A crash is repaired, as with Restart=always.
        let pid = "systemctl show clickhouse-server -p MainPID --value";
        let old = sh(&node, pid).await;
        sh(&node, &format!("kill -9 {old}")).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(active("clickhouse-server").await, (3, "activating".into()));
        sh(&node, "until systemctl is-active -q clickhouse-server; do sleep 0.1; done").await;
        assert_ne!(sh(&node, pid).await, old);

        // A configuration that does not parse fails the start, and the reason is in the message.
        sh(&node, "echo '<broken' >/etc/clickhouse-server/config.d/99.xml").await;
        let broken = Docker.run(&node, &Script::new("restart", "systemctl restart clickhouse-server")).await.unwrap();
        assert!(!broken.success() && broken.stderr.contains("failed"), "{broken:?}");
        sh(&node, "rm /etc/clickhouse-server/config.d/99.xml && systemctl restart clickhouse-server").await;

        // Only what is enabled comes back after a reboot. The data does in any case.
        for (verb, expected) in [("disable", "inactive"), ("enable", "active")] {
            sh(&node, &format!("systemctl {verb} clickhouse-server")).await;
            docker(&["restart", node.id.as_str()]);
            Docker.wait_ready(&node.id, MINUTE).await.unwrap();
            let deadline = Instant::now() + Duration::from_secs(20);
            while active("clickhouse-server").await.1 != expected {
                assert!(
                    Instant::now() < deadline,
                    "after {verb} and a reboot: {:?}",
                    active("clickhouse-server").await
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        assert_eq!(sql(&node, "SELECT * FROM t").await, "1");
    })
    .await;
}

/// The start of a machine counts from what it says about its disk. On Kiri the first word is sometimes earlier than the
/// start that the engine writes down.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_that_takes_commands_does_not_look_as_if_it_still_starts() {
    on_cluster("boots", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let node = find(&topology, "s1r1");
        let look = async || find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1");
        for _ in 0..5 {
            docker(&["restart", "--time", "20", node.id.as_str()]);
            Docker.wait_ready(&node.id, MINUTE).await.unwrap();
            let now = look().await;
            assert_eq!((now.state, now.data_disks), (NodeState::Running, node.data_disks.clone()));
        }
        // As if its first word had come too early.
        sh(&node, "f=/var/lib/kh-local/seen/mounted; sed 's/^20[0-9]*/2020/' $f >$f.old && mv $f.old $f").await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while look().await.state != NodeState::Running {
            assert!(Instant::now() < deadline, "{}", sh(&node, "cat /var/lib/kh-local/seen/mounted").await);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let note = sh(&node, "cat /var/lib/kh-local/seen/mounted").await;
        assert!(!note.starts_with("2020"), "it looked too early: {note}");
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn terminate_needs_the_right_cluster_and_takes_the_disk() {
    on_cluster("remove", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let node = find(&topology, "s1r1");
        let elsewhere = Node { cluster: keephouse_core::ClusterName::new("prod"), ..node.clone() };
        assert_eq!(refused(Docker.terminate(permit(&elsewhere)).await), "wrong-cluster");

        // The tag counts as it is now, not as it was when the container was made.
        let tag = |value: &str| BTreeMap::from([("keephouse:cluster".to_owned(), value.to_owned())]);
        Docker.set_tags(&node.id, &tag("prod")).await.unwrap();
        assert_eq!(refused(Docker.terminate(permit(&node)).await), "wrong-cluster");
        assert!(Docker.topology(cluster.name()).await.unwrap().find(node.id.as_str()).is_none());
        Docker.set_tags(&node.id, &tag(cluster.name().as_str())).await.unwrap();

        // A container of somebody else is out of reach, and so is a node of another local cluster.
        let image = node.image.clone().unwrap();
        let name = format!("{PREFIX}stranger");
        let stranger = NodeId::new(docker(&["create", "--name", &name, "--memory", "100m", &image]));
        let as_node = Node { id: stranger.clone(), ..node.clone() };
        let not_ours =
            (refused(Docker.terminate(permit(&as_node)).await), cluster.kill_with_disk(&as_node).await.is_err());
        let still_there = container_exists(&stranger);
        docker(&["rm", "--force", stranger.as_str()]);
        assert_eq!(not_ours, ("not-a-local-node".to_owned(), true));
        assert!(still_there);
        let other = LocalCluster::new("other").unwrap().with_prefix(PREFIX).unwrap();
        assert!(other.kill_with_disk(&node).await.is_err());
        assert!(container_exists(&node.id));

        assert_eq!(disks_of(&cluster).len(), 2);
        // A permit that is too old is the last thing to be noticed, and changes nothing.
        let before = Docker.topology(cluster.name()).await.unwrap();
        assert_eq!(refused(Docker.terminate(stale_permit(&node)).await), "stale-observation");
        assert_eq!(Docker.topology(cluster.name()).await.unwrap(), before);

        Docker.terminate(permit(&node)).await.unwrap();
        assert!(!container_exists(&node.id));
        assert_eq!(disks_of(&cluster), [disk_of(&find(&topology, "k1"))]);
        // It stays in the list for a while, with its tags, as on EC2. There is nothing else to do with it.
        let after = Docker.topology(cluster.name()).await.unwrap();
        let gone = after.find(node.id.as_str()).unwrap();
        assert_eq!((gone.state, &gone.data_disks, &gone.address), (NodeState::Terminated, &None, &None));
        assert_eq!((&gone.name, &gone.shard, gone.launched_at), (&node.name, &node.shard, node.launched_at));
        assert_eq!(after.live().map(|n| n.name.as_str()).collect::<Vec<_>>(), ["k1"]);
        assert!(matches!(Docker.set_tags(&node.id, &BTreeMap::new()).await, Err(Error::NotFound(_))));
        assert!(matches!(Docker.wait_ready(&node.id, MINUTE).await, Err(Error::NotFound(_))));
        let elsewhere = Docker.topology(&keephouse_core::ClusterName::new("prod")).await.unwrap();
        assert!(elsewhere.find(node.id.as_str()).is_none());
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn traffic_moves_with_the_name() {
    on_cluster("traffic", Shape { replicas: 2, ..ONE }, DEFAULT_VERSION, async |cluster, topology| {
        let (inside, node) = (find(&topology, "s1r1"), find(&topology, "s1r2"));
        let reachable = || async { sh(&inside, "getent ahostsv4 clickhouse | cut -d' ' -f1 | sort -u").await };
        let both = reachable().await;
        assert_eq!(both.lines().count(), 2, "{both}");
        let addresses = "{{range $name, $net := .NetworkSettings.Networks}}{{$name}} {{$net.IPAddress}}\n{{end}}";
        let addresses = docker(&["inspect", "--format", addresses, node.id.as_str()]);
        let address = addresses.lines().find_map(|l| l.strip_prefix(&format!("{} ", cluster.traffic_network())));
        let address = address.unwrap().to_owned();
        assert!(both.contains(&address));

        // While clients keep coming, a query that is running may finish, and none of the clients fails. On a busy computer
        // each step takes seconds, so a query is much longer than the steps that need it.
        let query = |rows: u32| {
            let ask = format!("SELECT count(sleepEachRow(1)) FROM numbers({rows}) SETTINGS max_block_size = 1");
            let (inside, script) = (inside.clone(), format!("curl -sS --fail -d '{ask}' http://{address}:8123/"));
            tokio::spawn(async move { Docker.run(&inside, &Script::new("query", script)).await.unwrap() })
        };
        let is_running = async || {
            let count = "SELECT count() FROM system.processes WHERE query LIKE 'SELECT count(sleepEachRow(1))%'";
            eventually(&node, count, "1").await;
        };
        const KILL: &str = "KILL QUERY WHERE query LIKE 'SELECT count(sleepEachRow(1))%' SYNC";
        // Kiri gives the addresses of a name always in the same order, so two of the clients choose for themselves.
        let clients = "client() {
  while [ ! -e /run/enough ]; do
    curl -sS --fail -m 20 $($1) -d 'SELECT hostName(), count(sleepEachRow(0.02)) FROM numbers(5)' http://clickhouse:8123/ || echo failed
  done
}
choose() { echo \"--resolve clickhouse:8123:$(getent ahostsv4 clickhouse | cut -d' ' -f1 | sort -u | shuf | paste -sd, -)\"; }
{ client true & client true & client choose & client choose & wait; } | sort | uniq -c";
        // A server prefers its own address, so the clients run where there is none.
        let keeper = find(&topology, "k1");
        docker(&["network", "connect", &cluster.traffic_network(), keeper.id.as_str()]);
        let clients = tokio::spawn({
            let keeper = keeper.clone();
            async move { Docker.run(&keeper, &Script::new("clients", clients)).await.unwrap() }
        });
        let long = query(20);
        is_running().await;
        let began = Instant::now();
        let detach = tokio::spawn({
            let id = node.id.clone();
            async move { Docker.detach_traffic(&id, Duration::MAX).await }
        });
        let new_client = Script::new("new client", format!("curl -sS -m 5 http://{address}:8123/ping"));
        let refused = async || while Docker.run(&inside, &new_client).await.unwrap().status != 7 {};
        refused().await;
        assert!(!detach.is_finished(), "refused while the node drains");
        detach.await.unwrap().unwrap();
        assert!(began.elapsed() > Duration::from_secs(10), "done after {:?}", began.elapsed());
        assert_eq!(long.await.unwrap().stdout, "20\n");
        sh(&keeper, "sleep 1; touch /run/enough").await;
        let answers = clients.await.unwrap();
        assert!(answers.stdout.contains("s1r2\t5") && !answers.stdout.contains("failed"), "{answers:?}");

        let one = reachable().await;
        assert!(one.lines().count() == 1 && !one.contains(&address), "{one}");
        assert_eq!(traffic(&node).await, Traffic::Out);
        assert_eq!(sql(&inside, "SELECT count() FROM clusterAllReplicas('main', system.one)").await, "2");

        // A detach that is interrupted leaves the node turning clients away. The next attach ends that.
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        assert_eq!(reachable().await, both);
        assert_eq!(traffic(&node).await, Traffic::Serving);
        let cut = async || {
            tokio::select! {
                done = Docker.detach_traffic(&node.id, MINUTE) => panic!("nobody was connected: {done:?}"),
                () = refused() => {}
            }
        };
        let long = query(40);
        is_running().await;
        cut().await;
        assert_eq!(Docker.run(&inside, &new_client).await.unwrap().status, 7);
        for _ in 0..2 {
            assert_eq!(traffic(&node).await, Traffic::Draining, "it still has a client, and asking does not cut it off");
        }
        // Nor does a script that did not arrive, or an answer that did not: they say nothing about the clients.
        let cut_short = "case \"$*\" in *'script arrived cut short'*) head -c 16 | \"$REAL\" \"$@\"; exit ;; esac";
        let no_answer = "case \"$*\" in exec*'echo up || echo starting') echo 'error during connect: EOF' >&2; exit 1 ;; esac";
        for (lost, because) in [(cut_short, "cut short"), (no_answer, "error during connect")] {
            let vars = [&task("traffic", &cluster, "s1r2")[..], &[("KH_TEST_ERROR", because)]].concat();
            assert!(run_helper(lost, &vars), "{because}");
            assert_eq!(reachable().await, both, "{because}");
        }
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        assert!(Docker.run(&inside, &new_client).await.unwrap().success());
        assert_eq!(traffic(&node).await, Traffic::Serving);
        assert_eq!(long.await.unwrap().stdout, "40\n");

        // Without one, it leaves as soon as the last client has gone. Whoever asks must not hear that clients
        // reach the node: an operation would take the next one out as well.
        let long = query(60);
        is_running().await;
        cut().await;
        sql(&node, KILL).await;
        long.await.unwrap();
        assert_eq!(Docker.run(&inside, &new_client).await.unwrap().status, 7);
        assert_ne!(reachable().await, one, "nobody has asked since");
        assert_eq!(traffic(&node).await, Traffic::Out);
        assert_eq!(reachable().await, one);
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        assert!(Docker.run(&inside, &new_client).await.unwrap().success());

        // Nor may it get clients again because the computer was switched off in the middle.
        let long = query(60);
        is_running().await;
        cut().await;
        docker(&["stop", node.id.as_str()]);
        long.abort();
        cluster.up(Shape { replicas: 2, ..ONE }, DEFAULT_VERSION).await.unwrap();
        assert_eq!(reachable().await, one);
        assert_eq!(traffic(&node).await, Traffic::Out);
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        // The same when somebody starts only this node, and another one asks.
        let long = query(60);
        is_running().await;
        cut().await;
        docker(&["restart", node.id.as_str()]);
        long.abort();
        assert_eq!(traffic(&node).await, Traffic::Out, "also while it still boots");
        assert_eq!(reachable().await, one);
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();

        let long = query(60);
        is_running().await;
        contract::cloud::a_node_whose_clients_stay_is_draining(&Docker, &node).await;
        long.abort();
        sql(&node, KILL).await;

        // A query that takes too long is cut, and the caller hears of it. The node is out all the same.
        let long = query(60);
        is_running().await;
        let late = Docker.detach_traffic(&node.id, Duration::from_secs(2)).await;
        assert!(matches!(&late, Err(Error::Timeout { what, .. }) if what.contains("cut off")), "{late:?}");
        assert_eq!(reachable().await, one);
        Docker.detach_traffic(&node.id, MINUTE).await.unwrap();
        long.abort();

        // Traffic must not become the way around a partition.
        cluster.partition(&node).await.unwrap();
        let cut_off = Docker.attach_traffic(&node.id, MINUTE).await.unwrap_err();
        assert!(cut_off.to_string().contains("Heal it first"), "{cut_off}");
        assert_eq!(reachable().await, one);
        cluster.heal(&node).await.unwrap();
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        cluster.partition(&node).await.unwrap();
        is_registered(&node, "cut off").await;
        let began = Instant::now();
        contract::cloud::a_half_registered_node_is_neither_in_nor_out(&Docker, &node).await;
        assert!(began.elapsed() < Duration::from_secs(20), "waited for clients that cannot come back");
        cluster.heal(&node).await.unwrap();

        // A server that does not answer is not let in.
        sh(&node, "systemctl stop clickhouse-server").await;
        let early = Docker.attach_traffic(&node.id, Duration::from_secs(2)).await;
        assert!(matches!(early, Err(Error::Timeout { .. })), "{early:?}");
        assert_eq!(reachable().await, one);
        sh(&node, "systemctl start clickhouse-server").await;
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        assert_eq!(reachable().await.lines().count(), 2);

        // One that stops to answer, on any port that clients use, does not serve. It keeps its place.
        sql(&node, "SYSTEM STOP LISTEN TCP").await;
        is_registered(&node, "port 9000 is closed").await;
        sh(&node, "systemctl stop clickhouse-server").await;
        is_registered(&node, "port 8123").await;
        assert_eq!(reachable().await.lines().count(), 2);
        sh(&node, "systemctl start clickhouse-server").await;
        assert_eq!(traffic(&node).await, Traffic::Serving);
        slow_down(&node, 5).await;
        docker(&["restart", node.id.as_str()]);
        is_registered(&node, "still starting").await;
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        sh(&node, "sed -i 2d /usr/local/bin/first-boot").await;
        assert_eq!(traffic(&node).await, Traffic::Serving);

        // A node that hangs or is down can be taken out as well.
        docker(&["pause", node.id.as_str()]);
        let seen = Docker.traffic(&node.id).await;
        let hanging = Docker.detach_traffic(&node.id, MINUTE).await;
        docker(&["unpause", node.id.as_str()]);
        hanging.unwrap();
        assert!(matches!(&seen, Ok(Traffic::Registered(why)) if why.contains("is paused")), "{seen:?}");
        assert_eq!(reachable().await, one);
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        docker(&["stop", node.id.as_str()]);
        is_registered(&node, "is not running").await;
        Docker.detach_traffic(&node.id, MINUTE).await.unwrap();
        docker(&["start", node.id.as_str()]);
        assert_eq!(reachable().await, one);
        assert!(matches!(Docker.traffic(&NodeId::new("0".repeat(64))).await, Err(Error::NotFound(_))));

        // Without the network there is no load balancer, and nothing to wait for. `up` makes it again.
        let balancer = cluster.traffic_network();
        for other in [&inside, &keeper] {
            docker(&["network", "disconnect", &balancer, other.id.as_str()]);
        }
        docker(&["network", "rm", &balancer]);
        for other in [&inside, &node] {
            contract::cloud::without_a_load_balancer_there_is_nothing_to_switch(&Docker, other).await;
        }
        cluster.up(Shape { replicas: 2, ..ONE }, DEFAULT_VERSION).await.unwrap();
        assert_eq!(traffic(&node).await, Traffic::Out);
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        assert_eq!(traffic(&node).await, Traffic::Serving);
    })
    .await;
}

/// `traffic` ends a detach that was cut short. It must not do that to a node that somebody has put back by then.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_look_takes_no_node_out_that_was_put_back() {
    on_cluster("look", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let node = find(&topology, "s1r1");
        let dir = tempfile::tempdir().unwrap();
        let kill = "[ \"$1 $2\" = 'network disconnect' ] && { kill -9 $PPID; exit 1; }";
        // The look has found that no client is left. Or it has found that a detach was cut short, and no more.
        for step in ["'network disconnect '*", "run*flock*"] {
            assert!(!run_helper(kill, &task("leave", &cluster, "s1r1")));
            let (flag, own) = (dir.path().join(Uuid::new_v4().to_string()), cluster.clone());
            let slow = format!("case \"$*\" in {step}) touch '{}'; sleep 6 ;; esac", flag.display());
            let asking = tokio::task::spawn_blocking(move || run_helper(&slow, &task("ask", &own, "s1r1")));
            while !flag.exists() {
                assert!(!asking.is_finished(), "it ended without {step}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
            assert_eq!(traffic(&node).await, Traffic::Serving, "{step}");
            assert!(asking.await.unwrap());
            assert_eq!(traffic(&node).await, Traffic::Serving, "taken out behind the back of `attach_traffic`: {step}");
        }
        // One that dies in the middle is in nobody's way.
        assert!(!run_helper(kill, &task("leave", &cluster, "s1r1")));
        assert!(!run_helper(kill, &task("ask", &cluster, "s1r1")));
        let began = Instant::now();
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        assert!(began.elapsed() < MINUTE, "only after {:?}", began.elapsed());
        assert_eq!(traffic(&node).await, Traffic::Serving);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn scripts_leak_nothing_and_end_in_time() {
    on_cluster("exec", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let node = find(&topology, "s1r1");
        // Neither the node nor this computer shows the script in its list of processes.
        let secret = "hunter2-in-the-script";
        let script = Script::new("list processes", format!("# {secret}\nsleep 3\nps -eww -o args\ncat"));
        let running = tokio::spawn({
            let node = node.clone();
            async move { Docker.run(&node, &script).await.unwrap() }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let here = Command::new("ps").args(["-axww", "-o", "args"]).output().unwrap();
        let here = String::from_utf8_lossy(&here.stdout).into_owned();
        assert!(here.contains(node.id.as_str()) && !here.contains(secret));
        // The `cat` at the end finds an empty stdin, not the rest of anything.
        let output = running.await.unwrap();
        assert!(output.success() && output.stdout.contains("ps -eww"), "{output:?}");
        assert!(!output.stdout.contains(secret), "{output:?}");
        assert_eq!(sh(&node, "ls /run | grep -c kh-script || true").await, "1", "old scripts are removed");

        // Neither systemd nor a script may mount, on any engine. 21 is the number of CAP_SYS_ADMIN.
        for process in ["1", "self"] {
            let rights = sh(&node, &format!("sed -n 's/^CapBnd:[[:space:]]*//p' /proc/{process}/status")).await;
            let rights = u64::from_str_radix(rights.trim(), 16).unwrap();
            assert!(rights != 0 && rights & (1 << 21) == 0, "{process}: {rights:x}");
        }

        // SSM gives a script nothing of what the image or a login sets.
        let names = sh(&node, "env | cut -d= -f1 | sort | tr '\\n' ' '").await;
        assert_eq!(names, "PATH PWD SHLVL _");

        // The time limit also ends what the script started.
        let slow = Script::new("slow", "sleep 987 & sleep 987").with_timeout(Duration::from_secs(1));
        let late = Docker.run(&node, &slow).await;
        assert!(matches!(late, Err(Error::Timeout { .. })), "{late:?}");
        sh(&node, "! pgrep -f 'sleep 987'").await;
        // What a script leaves running can print after the script has ended.
        for late in ["(sleep 0.3; echo late) & echo hi", "(sleep 0.3; printf late) & printf hi"] {
            let output = Docker.run(&node, &Script::new("late", late)).await.unwrap();
            assert!(output.success() && output.stdout.starts_with("hi"), "{late}: {output:?}");
        }
        // A caller that wants no limit gets none.
        let patient = Script::new("patient", "echo hi").with_timeout(Duration::MAX);
        assert_eq!(Docker.run(&node, &patient).await.unwrap().stdout, "hi\n");
        Docker.wait_ready(&node.id, Duration::MAX).await.unwrap();
        // A script may itself end with the status that `timeout` uses.
        assert_eq!(Docker.run(&node, &Script::new("124", "exit 124")).await.unwrap().status, 124);

        // A script that arrives cut short does not run at all.
        let cut = "case \"$*\" in *'script arrived cut short'*) head -c 16 | \"$REAL\" \"$@\"; exit ;; esac";
        assert!(run_helper(cut, &task("run", &cluster, "")));
        assert_eq!(sh(&node, "ls /tmp").await, "");

        // While it starts, a machine takes no commands. On EC2 that lasts a minute or more.
        slow_down(&node, 5).await;
        docker(&["restart", node.id.as_str()]);
        assert_eq!(find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1").state, NodeState::Pending);
        not_sent(
            Docker.run(&node, &Script::new("early", "touch /tmp/early")).await,
            "`early`: the machine is still starting",
        );
        let early = Docker.put_file(&node, "/tmp/early", b"", 0o600, "root:root").await;
        not_sent(early, "`write /tmp/early`: the machine is still starting");
        assert_eq!(Docker.wait_ready(&node.id, MINUTE).await.unwrap().state, NodeState::Running);
        assert_eq!(sh(&node, "ls /tmp").await, "");

        // Contents that arrive cut short leave the old file.
        Docker.put_file(&node, "/tmp/f", b"old", 0o600, "root:root").await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let args = dir.path().join("args");
        let cut = "case \"$*\" in *'/tmp/f 600'*) echo \"$*\" >\"$ARGS\"; head -c 3 | \"$REAL\" \"$@\"; exit ;; esac";
        let vars =
            [("KH_TEST_TASK", "put"), ("KH_TEST_CLUSTER", cluster.name().as_str()), ("ARGS", args.to_str().unwrap())];
        assert!(run_helper(cut, &vars));
        assert!(!std::fs::read_to_string(&args).unwrap().contains("new contents"), "any process can read arguments");
        assert_eq!(sh(&node, "cat /tmp/f; ls -A /tmp | grep -c '^.kh' || true").await, "old0");
        for (path, owner) in [("/tmp/f/f", "root:root"), ("/tmp/f", "nobody-here:root")] {
            let tried = Docker.put_file(&node, path, b"x", 0o600, owner).await;
            assert!(matches!(tried, Err(Error::Exec { .. })), "{tried:?}");
        }
        not_sent(Docker.put_file(&node, "tmp/f", b"x", 0o600, "root:root").await, "absolute file path");
        assert_eq!(sh(&node, "cat /tmp/f").await, "old");
        // Missing folders are made, and others can look into them, whatever the mode of the file.
        Docker.put_file(&node, "/etc/new/it's new/f", b"x", 0o600, "root:root").await.unwrap();
        assert_eq!(sh(&node, "stat -c %a /etc/new /etc/new/* /etc/new/*/f").await, "755\n755\n600");

        // Docker's own refusal means that nothing ran. The same words from a script do not, and nor does a script
        // whose end nobody saw.
        let says = "echo 'Error response from daemon: container x is not running' >&2; exit 1";
        assert_eq!(Docker.run(&node, &Script::new("says", says)).await.unwrap().status, 1);
        let gone = tokio::spawn({
            let node = node.clone();
            async move { Docker.run(&node, &Script::new("gone", "touch /run/began; sleep 60")).await }
        });
        sh(&node, "until [ -e /run/began ]; do sleep 0.1; done").await;
        docker(&["kill", node.id.as_str()]);
        let gone = gone.await.unwrap();
        assert!(!matches!(gone, Ok(_) | Err(Error::NotSent { .. })), "{gone:?}");
        docker(&["start", node.id.as_str()]);
        Docker.wait_ready(&node.id, MINUTE).await.unwrap();
        // The boot has cleared the folder.
        Docker.put_file(&node, "/tmp/f", b"old", 0o600, "root:root").await.unwrap();
        let nobody = Node { id: NodeId::new("0".repeat(64)), ..node.clone() };
        let elsewhere = Node { id: NodeId::new("i-0a"), ..node.clone() };
        let anything = async |node: &Node, because: &str| {
            not_sent(Docker.run(node, &Script::new("anything", "exit 0")).await, because);
            not_sent(Docker.put_file(node, "/tmp/f", b"x", 0o600, "root:root").await, because);
        };
        anything(&nobody, "No such container").await;
        anything(&elsewhere, "64 hex digits").await;
        docker(&["pause", node.id.as_str()]);
        anything(&node, "is paused").await;
        docker(&["unpause", node.id.as_str()]);
        assert_eq!(sh(&node, "cat /tmp/f").await, "old");

        docker(&["stop", node.id.as_str()]);
        anything(&node, "is not running").await;
        let error = Docker.wait_ready(&node.id, MINUTE).await.unwrap_err();
        assert!(error.to_string().contains("exited"), "{error}");
        let nodes = cluster.status().await.unwrap();
        assert!(
            nodes.iter().any(|n| matches!(&n.health, Health::Unhealthy(why) if why.contains("exited"))),
            "{nodes:#?}"
        );
        // `up` brings it back.
        cluster.up(ONE, DEFAULT_VERSION).await.unwrap();
        assert!(cluster.status().await.unwrap().iter().all(|n| n.health == Health::Healthy));
    })
    .await;
}

/// Data and everything else in the folder of ClickHouse goes with the disk, and the disk outlives its nodes.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_disk_moves_with_its_data() {
    for version in VERSIONS {
        on_cluster("disks", ONE, version, async |cluster, topology| {
            let old = find(&topology, "s1r1");
            let disk = disk_of(&old);
            // Who formats a new disk wants to be sure that it is one. It was made just before its machine.
            let made = |node: &Node| node.data_disks.as_ref().unwrap()[0].clone();
            let born = made(&old).created_at.unwrap();
            let age = old.launched_at.unwrap().duration_since(born).as_secs();
            assert!((0..60).contains(&age) && made(&old).from_snapshot == Some(false), "{old:#?}");
            sql(&old, "CREATE TABLE t (x UInt64) ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY x").await;
            sql(&old, "INSERT INTO t SELECT number FROM numbers(1000)").await;
            let server = sql(&old, "SELECT serverUUID()").await;

            // The new node waits for the disk: user data and services would only spoil things without it.
            let role = LocalRole::Server { shard: "1".into(), replica: "s1r1".into() };
            let new = LaunchRequest {
                name: "new".into(),
                tags: BTreeMap::new(),
                user_data: user_data(&topology, &role, "s1r1"),
                new_data_disk: false,
                ..one_more(&topology, &old, "new")
            };
            let new = Docker.wait_ready(&Docker.launch(&new).await.unwrap().id, MINUTE).await.unwrap();
            assert_eq!(new.data_disks, Some(vec![]));
            // An operation stops the old node only when it reads this.
            let progress = "until grep -v running /run/keephouse/bootstrap; do sleep 0.1; done; cloud-init status";
            assert_eq!(sh(&new, progress).await, "waiting for the disk\nstatus: running");
            let start = Docker.run(&new, &Script::new("start", "systemctl start clickhouse-server")).await.unwrap();
            assert!(!start.success(), "ClickHouse started without its disk");
            let ran = "systemctl show -p ExecMainStartTimestampMonotonic --value clickhouse-server";
            assert_eq!(sh(&new, ran).await, "0", "it ran, and failed only later");
            // systemd must not lose patience, or the service stays down when the disk is there at last.
            let often = "for i in 1 2 3 4 5 6 7; do systemctl start clickhouse-server; done 2>/dev/null
                systemctl show -p ActiveState --value clickhouse-server";
            assert_eq!(sh(&new, often).await, "activating");
            let status = cluster.status().await.unwrap();
            let sick = status.iter().find(|n| n.node.id == new.id).unwrap();
            assert!(matches!(&sick.health, Health::Unhealthy(why) if why.contains("no data disk")), "{sick:#?}");
            sh(&new, "systemctl stop clickhouse-server").await;

            assert_eq!(refused(Docker.detach_disk(&old.id, &disk, MINUTE).await), "machine-not-stopped");
            Docker.stop(&old.id, MINUTE).await.unwrap();
            // The machine shut down, and did not just lose its power. Only this line says so.
            let logs = tempfile::tempdir().unwrap();
            let from = format!("{}:/var/log/clickhouse-server/clickhouse-server.log", old.id);
            docker(&["cp", &from, logs.path().to_str().unwrap()]);
            let log = std::fs::read(logs.path().join("clickhouse-server.log")).unwrap();
            assert!(String::from_utf8_lossy(&log).contains("Application: shutting down"));
            assert_eq!(refused(Docker.attach_disk(&new.id, &disk, MINUTE).await), "disk-in-use");
            Docker.detach_disk(&old.id, &disk, MINUTE).await.unwrap();
            // Killed after the note was made that the disk is there, and before the node has it.
            let vars = [
                ("KH_TEST_TASK", "attach"),
                ("KH_TEST_CLUSTER", cluster.name().as_str()),
                ("KH_TEST_NAME", "new"),
                ("KH_TEST_DISK", disk.as_str()),
            ];
            assert!(!run_helper("[ \"$1\" = restart ] && { kill -9 $PPID; exit 1; }", &vars));
            let half = find(&Docker.topology(cluster.name()).await.unwrap(), "new");
            assert_eq!(half.data_disks, Some(vec![]), "a disk that is not mounted yet is not reported");
            Docker.attach_disk(&new.id, &disk, MINUTE).await.unwrap();
            let moved = made(&find(&Docker.topology(cluster.name()).await.unwrap(), "new"));
            assert_eq!((moved.id, moved.created_at), (disk.clone(), Some(born)), "it is no younger on its new machine");

            assert_eq!(sh(&new, "cloud-init status --wait").await, "status: done");
            Docker.point_name("s1r1", &new.id).await.unwrap();
            assert_eq!(sql(&new, "SELECT count(), serverUUID() FROM t").await, format!("1000\t{server}"));
            sql(&new, "INSERT INTO t SELECT number FROM numbers(1000, 10)").await;

            // The old machine has nothing left to start with.
            docker(&["start", old.id.as_str()]);
            let empty = Docker.wait_ready(&old.id, MINUTE).await.unwrap();
            assert_eq!(empty.data_disks, Some(vec![]));
            sh(&empty, "sleep 3; ! pgrep -f /usr/bin/clickhouse-server").await;
            // What `terminate` knows of the disk can be a moment old. It never removes one that moved on.
            in_slot(&cluster, &old, &format!("echo '{disk} dies' >disk"));
            Docker.terminate(permit(&empty)).await.unwrap();
            assert!(disks_of(&cluster).contains(&disk), "the disk of another node is gone");

            // The disk survives its second node too, and a third one can have it.
            Docker.terminate(permit(&new)).await.unwrap();
            assert!(disks_of(&cluster).contains(&disk));
            let like = find(&topology, "k1");
            let mut nodes = Vec::new();
            for name in ["x", "y"] {
                nodes.push(Docker.launch(&spare(&like, name)).await.unwrap());
            }
            // One disk is never on two nodes.
            let both = tokio::join!(
                Docker.attach_disk(&nodes[0].id, &disk, MINUTE),
                Docker.attach_disk(&nodes[1].id, &disk, MINUTE)
            );
            let topology = Docker.topology(cluster.name()).await.unwrap();
            let with_disk: Vec<_> = nodes
                .iter()
                .map(|n| topology.find(n.id.as_str()).unwrap())
                .filter(|n| n.data_disks != Some(vec![]))
                .collect();
            assert!(both.0.is_ok() != both.1.is_ok() && with_disk.len() == 1, "{both:?} {with_disk:#?}");
            assert_eq!(refused(both.0.and(both.1)), "disk-in-use");
            assert_eq!(sh(with_disk[0], "ls -d /var/lib/clickhouse/store").await, "/var/lib/clickhouse/store");
            let k1 = find(&topology, "k1");
            Docker.stop(&k1.id, MINUTE).await.unwrap();
            Docker.detach_disk(&k1.id, &disk_of(&k1), MINUTE).await.unwrap();
            let second = Docker.attach_disk(&with_disk[0].id, &disk_of(&k1), MINUTE).await;
            assert_eq!(refused(second), "no-free-slot");
            let now = Docker.topology(cluster.name()).await.unwrap();
            assert_eq!(disk_of(now.find(with_disk[0].id.as_str()).unwrap()), disk);
            // An operation keeps such a disk. An accident with the disk takes it.
            cluster.kill_with_disk(with_disk[0]).await.unwrap();
            assert!(!disks_of(&cluster).contains(&disk));
        })
        .await;
    }
}

/// A node without a data disk, and without user data.
fn spare(like: &Node, name: &str) -> LaunchRequest {
    LaunchRequest {
        like: like.id.clone(),
        name: name.into(),
        tags: BTreeMap::from([(tags::HOST.into(), name.into())]),
        user_data: String::new(),
        new_data_disk: false,
        image: None,
        idempotency_token: format!("spare-{name}-in-{}", like.cluster),
    }
}

/// On EC2 the folder is on the machine's own root disk then.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_node_without_a_disk_has_a_folder_of_its_own() {
    on_cluster("own", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        let (x, y) = (launch(&spare(&like, "x")).await, launch(&spare(&like, "y")).await);
        sh(&x, "echo from-x >/var/lib/clickhouse/note").await;
        assert_eq!(sh(&y, "ls -A /var/lib/clickhouse").await, "");
        // Whatever a script does there, the node still has no disk, and ClickHouse must not start on that.
        sh(&x, "find /var/lib/clickhouse -mindepth 1 -delete; ! systemctl start clickhouse-server 2>/dev/null").await;
        sh(&x, "echo again >/var/lib/clickhouse/note").await;
        for node in [&x, &y] {
            docker(&["restart", node.id.as_str()]);
            assert_eq!(Docker.wait_ready(&node.id, MINUTE).await.unwrap().data_disks, Some(vec![]));
            let progress = "until grep -v running /run/keephouse/bootstrap; do sleep 0.1; done; cloud-init status";
            assert_eq!(sh(node, progress).await, "waiting for the disk\nstatus: running", "{}", node.name);
        }
        assert_eq!(sh(&x, "cat /var/lib/clickhouse/note").await, "again");

        // A node that loses its disk finds nothing of others either, and ClickHouse does not start there.
        Docker.stop(&like.id, MINUTE).await.unwrap();
        Docker.detach_disk(&like.id, &disk_of(&like), MINUTE).await.unwrap();
        docker(&["start", like.id.as_str()]);
        assert_eq!(Docker.wait_ready(&like.id, MINUTE).await.unwrap().data_disks, Some(vec![]));
        sh(&like, "sleep 3; ! pgrep -f /usr/bin/clickhouse-server").await;
        assert_eq!(sh(&like, "ls -A /var/lib/clickhouse").await, "");

        // A disk that somebody deleted by hand leaves a node as it is. With it the node could not start any more.
        in_slots(&cluster, &like, &format!("rm -r 'disks/{}'", disk_of(&like)));
        let lost = Docker.attach_disk(&y.id, &disk_of(&like), MINUTE).await.unwrap_err().to_string();
        assert!(lost.contains("is gone"), "{lost}");
        docker(&["restart", y.id.as_str()]);
        assert_eq!(Docker.wait_ready(&y.id, MINUTE).await.unwrap().data_disks, Some(vec![]));
        cluster.kill_with_disk(&x).await.unwrap();
    })
    .await;
}

/// Each step is held up at the moment when another one can do harm.
#[tokio::test]
#[ignore = "needs Docker"]
async fn changes_of_a_disk_do_not_get_in_each_others_way() {
    on_cluster("collide", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let old = find(&topology, "s1r1");
        let disk = disk_of(&old);
        let (x, y) = (launch(&spare(&old, "x")).await, launch(&spare(&old, "y")).await);
        let with_disk = |name| [&task("detach", &cluster, name)[..], &[("KH_TEST_DISK", disk.as_str())]].concat();

        // Somebody starts the machine after it was seen to be off. Then it has the disk all the same.
        Docker.stop(&old.id, MINUTE).await.unwrap();
        let start_it = format!("[ \"$1\" = run ] && \"$REAL\" start {} >/dev/null", old.id);
        assert!(run_helper(&start_it, &with_disk("")));
        Docker.wait_ready(&old.id, MINUTE).await.unwrap();
        Docker.stop(&old.id, MINUTE).await.unwrap();
        Docker.detach_disk(&old.id, &disk, MINUTE).await.unwrap();

        // What a neighbour says about its disk can be too early to count, and it soon says it again.
        sh(&y, "sed -i 's/^  sleep .*/  sleep 3/' /usr/local/bin/note-again").await;
        docker(&["restart", y.id.as_str()]);
        let too_early = "until [ -e /run/kh-local/up ]; do sleep 0.05; done
f=/var/lib/kh-local/seen/mounted; sed 's/^20[0-9]*/2020/' $f >$f.old && mv $f.old $f";
        docker(&["exec", y.id.as_str(), "bash", "-c", too_early]);
        Docker.attach_disk(&x.id, &disk, MINUTE).await.unwrap();
        Docker.stop(&x.id, MINUTE).await.unwrap();
        Docker.detach_disk(&x.id, &disk, MINUTE).await.unwrap();
        docker(&["start", x.id.as_str()]);
        Docker.wait_ready(&x.id, MINUTE).await.unwrap();

        // A neighbour that is just starting cannot say which disk it has. That is worth waiting for.
        slow_down(&y, 5).await;
        docker(&["restart", y.id.as_str()]);
        Docker.attach_disk(&x.id, &disk, MINUTE).await.unwrap();
        // A second call finds the machine starting, and must not start it once more, however long that takes.
        slow_down(&x, 30).await;
        docker(&["restart", x.id.as_str()]);
        let started = docker(&["inspect", "--format", "{{.State.StartedAt}}", x.id.as_str()]);
        Docker.attach_disk(&x.id, &disk, MINUTE).await.unwrap();
        assert_eq!(docker(&["inspect", "--format", "{{.State.StartedAt}}", x.id.as_str()]), started);
        sh(&x, "sed -i 2d /usr/local/bin/first-boot").await;
        Docker.stop(&x.id, MINUTE).await.unwrap();
        Docker.detach_disk(&x.id, &disk, MINUTE).await.unwrap();

        // Two attach the same disk at the same time, and each has seen that nobody has it. The pause comes
        // between the last look and the change.
        let pause = "[ \"$1\" = run ] && for a; do
  shift; a=$(printf '%s\\n' \"$a\" | sed 's/^ln -sfn/sleep 5; &/'); set -- \"$@\" \"$a\"
done";
        let attach = |name: &'static str| {
            let (cluster, disk) = (cluster.clone(), disk.clone());
            tokio::task::spawn_blocking(move || {
                run_helper(pause, &[&task("attach", &cluster, name)[..], &[("KH_TEST_DISK", disk.as_str())]].concat())
            })
        };
        let (one, other) = (attach("x"), attach("y"));
        let worked = (one.await.unwrap(), other.await.unwrap());
        assert!(worked.0 != worked.1, "{worked:?}");
        let links = in_slots(&cluster, &old, &format!("readlink links/* | grep -c '{disk}'"));
        assert_eq!(links, "1", "the disk is on two nodes");
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_stop_erases_a_local_disk_so_it_is_refused() {
    let shape = Shape { disks: DiskKind::Local, ..ONE };
    on_cluster("local", shape, DEFAULT_VERSION, async move |cluster, topology| {
        let node = find(&topology, "s1r1");
        let disks = node.data_disks.as_deref().unwrap();
        assert!(matches!(disks, [disk] if disk.kind == DiskKind::Local && disk.dies_with_node), "{disks:?}");
        sql(&node, "CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x").await;
        assert_eq!(refused(Docker.stop(&node.id, MINUTE).await), "local-disk");
        assert_eq!(refused(Docker.attach_disk(&node.id, &disks[0].id, MINUTE).await), "local-disk");
        assert_eq!(sql(&node, "EXISTS t").await, "1");
        assert_eq!(cluster.resolve(Wanted::default()).await.unwrap(), (shape, DEFAULT_VERSION.to_owned()));

        // This is why. A node that is off has nothing left to lose.
        docker(&["stop", node.id.as_str()]);
        Docker.stop(&node.id, MINUTE).await.unwrap();
        docker(&["start", node.id.as_str()]);
        Docker.wait_ready(&node.id, MINUTE).await.unwrap();
        sh(&node, "until systemctl is-active -q clickhouse-server; do sleep 0.1; done").await;
        assert_eq!(sql(&node, "EXISTS t").await, "0");
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_name_moves_to_another_node() {
    for version in VERSIONS {
        on_cluster("names", ONE, version, async |cluster, topology| {
            let (old, keeper) = (find(&topology, "s1r1"), find(&topology, "k1"));
            let request = LaunchRequest { name: "new".into(), ..one_more(&topology, &old, "s1r2") };
            let request = LaunchRequest {
                tags: BTreeMap::from([(tags::REPLICA.into(), "s1r2".into()), (tags::HOST.into(), "s1r1".into())]),
                ..request
            };
            let new = Docker.wait_ready(&Docker.launch(&request).await.unwrap().id, MINUTE).await.unwrap();
            assert_eq!(new.host, "s1r1");
            let leads_to = async |from: &Node, name: &str| {
                sh(from, &format!("getent ahostsv4 '{name}' | cut -d' ' -f1 | sort -u")).await
            };
            let address = async |name: &str| {
                find(&Docker.topology(cluster.name()).await.unwrap(), name).address.unwrap_or_default()
            };
            // A launch takes the name from nobody.
            assert_eq!(leads_to(&keeper, "s1r1").await, address("s1r1").await);
            Docker.attach_traffic(&old.id, MINUTE).await.unwrap();
            Docker.attach_traffic(&new.id, MINUTE).await.unwrap();
            assert_eq!(Docker.point_name("other", &old.id).await.unwrap(), NameUpdate::Updated);

            // Killed when a node is out of the network, first the old one and then the new one. `up` puts it
            // back, and so does the next try.
            let vars =
                [("KH_TEST_TASK", "point"), ("KH_TEST_CLUSTER", cluster.name().as_str()), ("KH_TEST_NAME", "new")];
            let kill = "[ \"$1 $2\" = 'network connect' ] && { kill -9 $PPID; exit 1; }";
            assert!(!run_helper(kill, &vars));
            assert_eq!(address("s1r1").await, "");
            cluster.up(ONE, &version_of(&old)).await.unwrap();
            assert_ne!(address("s1r1").await, "");
            assert!(!run_helper(kill, &vars));
            assert_eq!(address("new").await, "");
            for _ in 0..2 {
                assert_eq!(Docker.point_name("s1r1", &new.id).await.unwrap(), NameUpdate::Updated);
                for from in [&keeper, &old, &new] {
                    assert_eq!(leads_to(from, "s1r1").await, address("new").await, "on {}", from.name);
                    assert_eq!(leads_to(from, "other").await, address("s1r1").await, "on {}", from.name);
                }
            }
            // Both are whole again: way out, port on this computer, traffic, and Keeper.
            for node in cluster.status().await.unwrap() {
                assert_eq!(node.health, Health::Healthy, "{node:#?}");
                sh(&node.node, "ip route get 1.1.1.1").await;
                if let Some(port) = node.http_port {
                    connect(port).await;
                    assert_eq!(traffic(&node.node).await, Traffic::Serving);
                }
            }

            // A node that is cut off loses the name and stays cut off, until it is healed.
            cluster.partition(&new).await.unwrap();
            Docker.point_name("s1r1", &old.id).await.unwrap();
            assert_eq!(leads_to(&keeper, "s1r1").await, address("s1r1").await);
            sh(&new, "! curl -s -m 2 http://k1:9182/ && [ -e /run/kh-route ] && ! ip route get 1.1.1.1").await;
            let blocked = Docker.point_name("s1r1", &new.id).await.unwrap_err();
            assert!(blocked.to_string().contains("heal"), "{blocked}");
            Docker.point_name("s1r1", &old.id).await.unwrap();
            cluster.heal(&new).await.unwrap();
            assert_eq!(leads_to(&new, "s1r1").await, address("s1r1").await);
            sh(&new, "ip route get 1.1.1.1").await;
            eventually(&new, "SELECT count() > 0 FROM system.zookeeper WHERE path = '/'", "1").await;

            // Nor does it matter whether the node runs.
            Docker.stop(&old.id, MINUTE).await.unwrap();
            Docker.point_name("s1r1", &new.id).await.unwrap();
            assert_eq!(leads_to(&keeper, "s1r1").await, address("new").await);
            docker(&["start", old.id.as_str()]);
            assert_eq!(leads_to(&keeper, "s1r1").await, address("new").await);
            for bad in ["", "a b", "--alias", "$(id)"] {
                assert!(matches!(Docker.point_name(bad, &new.id).await, Err(Error::Config(_))), "{bad:?}");
            }
        })
        .await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_a_copy_would_lack_is_a_blocker() {
    on_cluster("blockers", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let node = find(&topology, "s1r1");
        let rules = async || {
            let blockers = Docker.mirror_blockers(&node.id).await.unwrap();
            blockers.into_iter().map(|b| b.rule).collect::<Vec<_>>()
        };
        assert_eq!(rules().await, [""; 0]);
        let extra = format!("{}-extra", cluster.network());
        docker(&["network", "create", &extra]);
        docker(&["network", "connect", &extra, node.id.as_str()]);
        let with_extra = rules().await;
        docker(&["network", "disconnect", &extra, node.id.as_str()]);
        docker(&["network", "rm", &extra]);
        assert_eq!(with_extra, ["extra-network"]);

        // An image can lose its name while a container uses it.
        let image = node.image.clone().unwrap();
        let other = format!("{}-ba9876543210", image.rsplit_once('-').unwrap().0);
        docker(&["tag", &image, &other]);
        let request = LaunchRequest { image: Some(other.clone()), ..one_more(&topology, &node, "s1r2") };
        let copy = launch(&request).await;
        docker(&["rmi", &other]);
        let blockers = Docker.mirror_blockers(&copy.id).await.unwrap();
        assert_eq!(blockers.into_iter().map(|b| b.rule).collect::<Vec<_>>(), ["not-a-node-image"]);
        // Its disk goes with it all the same.
        cluster.kill_with_disk(&copy).await.unwrap();
        assert_eq!(disks_of(&cluster).len(), 2);

        // Nobody knows which disk the node has now.
        sh(&node, "rm /var/lib/kh-local/seen/mounted").await;
        assert_eq!(rules().await, ["unknown-disks"]);
        assert_eq!(refused(Docker.stop(&node.id, MINUTE).await), "unknown-disks");
        assert_eq!(find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1").data_disks, None);
        docker(&["stop", node.id.as_str()]);
        in_slot(&cluster, &node, "rm disk");
        assert_eq!(refused(Docker.detach_disk(&node.id, &disk_of(&node), MINUTE).await), "unknown-disks");
    })
    .await;
}
