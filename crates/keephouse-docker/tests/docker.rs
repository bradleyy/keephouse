//! Against a real Docker engine: `cargo test -p keephouse-docker -- --ignored`.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::process::Command;
use std::time::{Duration, Instant};

use keephouse_bootstrap::{Disk, Layout, NodeSpec, ServerSpec};
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::{Error, Node, NodeId, NodeState, Role, Topology, keeper, tags};
use keephouse_docker::{CLICKHOUSE_CLUSTER, DEFAULT_VERSION, Docker, Health, LocalCluster, Shape, Wanted, user_data};
use keephouse_testkit::{contract, permit, stale_permit};
use tokio::sync::Mutex;

const PREFIX: &str = "kh-test-docker-";
const MINUTE: Duration = Duration::from_secs(60);
const ONE: Shape = Shape { keepers: 1, shards: 1, replicas: 1 };
/// The oldest version that keephouse supports, and later ones. 26.12 comes from another base image than those before.
const VERSIONS: [&str; 3] = ["26.3.84.3", "26.8.74.6", "26.12.5.12"];

/// One cluster at a time.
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

/// The disks. Each is a folder with the data and a volume with what is known about it, and none is only one of the two.
fn disks_of(cluster: &LocalCluster) -> Vec<String> {
    let label = format!("label=keephouse.local/network={}", cluster.network());
    let args = ["volume", "ls", "--quiet", "--filter", &label, "--filter", "label=keephouse:disk=data"];
    let mut known: Vec<String> = docker(&args).lines().map(str::to_owned).collect();
    known.sort_unstable();
    let images = docker(&["ps", "--all", "--filter", &label, "--format", "{{.Image}}"]);
    let folders = in_slots(cluster, images.lines().next().unwrap(), "LC_ALL=C ls disks");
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
fn in_slots(cluster: &LocalCluster, image: &str, script: &str) -> String {
    let slots = format!("{}-slots:/slots", cluster.network());
    let args = ["run", "--rm", "--network", "none", "--volume", &slots, "--workdir", "/slots", "--entrypoint", "sh"];
    docker(&[&args[..], &[image, "-c", script]].concat())
}

/// Launch a machine and wait until it takes commands.
async fn launch(request: &LaunchRequest) -> Node {
    let node = Docker.launch(request).await.unwrap();
    Docker.wait_ready(&node.id, MINUTE).await.unwrap()
}

async fn traffic(node: &Node) -> Traffic {
    Docker.traffic(&node.id).await.unwrap()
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

/// User data for a server of the first shard, with every node of the cluster as its peer.
fn first_boot(topology: &Topology, replica: &str, host: &str) -> String {
    let keepers = topology.with_role(Role::Keeper).map(|k| keeper::Member {
        id: k.keeper_id.unwrap(),
        host: k.host.clone(),
        raft_port: 9234,
        votes: true,
    });
    let servers = topology.with_role(Role::Server);
    let spec = NodeSpec {
        cluster: topology.cluster.clone(),
        host: host.into(),
        version: DEFAULT_VERSION.parse().unwrap(),
        server: Some(ServerSpec { shard: "1".into(), replica: replica.into(), disk: Disk::New }),
        keeper_id: None,
        layout: Layout::new(CLICKHOUSE_CLUSTER, servers, &keepers.collect::<Vec<_>>()).unwrap(),
        settings: NewNodes {
            interserver_password: String::new(),
            cluster_secret: String::new(),
            sql_objects: SqlObjects::default(),
            metrics: false,
        },
    };
    user_data(&spec).unwrap()
}

/// Another replica for the shard of `like`.
fn one_more(topology: &Topology, like: &Node, name: &str) -> LaunchRequest {
    LaunchRequest {
        like: like.id.clone(),
        name: name.into(),
        tags: BTreeMap::from([(tags::REPLICA.into(), name.into()), (tags::HOST.into(), name.into())]),
        user_data: first_boot(topology, name, name),
        new_data_disk: true,
        image: None,
        // Another test can run at the same time, and a token belongs to one launch in the whole Docker engine.
        idempotency_token: format!("token-of-{name}-in-{}", like.cluster),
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

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_contract_suites_pass() {
    for version in VERSIONS {
        on_cluster("contract", ONE, version, async |cluster, topology| {
            let like = find(&topology, "s1r1");
            contract::exec::all(&Docker, &like).await;
            contract::cloud::all(&Docker, cluster.name(), &one_more(&topology, &like, "s1r2")).await;
        })
        .await;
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

        // Nothing is left behind.
        cluster.down().await.unwrap();
        let label = format!("label=keephouse.local/network={}", cluster.network());
        for kind in [&["ps", "--all"][..], &["volume", "ls"], &["network", "ls"]] {
            assert_eq!(docker(&[kind, &["--quiet", "--filter", &label]].concat()), "", "{kind:?}");
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_lost_server_gets_clients_when_it_has_the_tables() {
    let shape = Shape { replicas: 2, ..ONE };
    on_cluster("lost", shape, DEFAULT_VERSION, async move |cluster, topology| {
        let (first, second) = (find(&topology, "s1r1"), find(&topology, "s1r2"));
        let table = "ENGINE = MergeTree ORDER BY x";
        sql(&first, &format!("CREATE TABLE t (x UInt64) {table}")).await;
        cluster.kill_with_disk(&second).await.unwrap();
        let up = cluster.up(shape, DEFAULT_VERSION).await.unwrap();
        // Clients would hear that there is no such table.
        assert!(up.kept_out.len() == 1 && up.kept_out["s1r2"].contains("default.t"), "{:?}", up.kept_out);
        let new = find(&up.topology, "s1r2");
        assert_ne!(new.id, second.id);
        assert_eq!((traffic(&first).await, traffic(&new).await), (Traffic::Serving, Traffic::Out));
        let uuid = sql(&first, "SELECT uuid FROM system.tables WHERE name = 't'").await;
        sql(&new, &format!("CREATE TABLE t UUID '{uuid}' (x UInt64) {table}")).await;
        assert_eq!(cluster.up(shape, DEFAULT_VERSION).await.unwrap().kept_out, BTreeMap::new());
        assert_eq!(traffic(&new).await, Traffic::Serving);
    })
    .await;
}

/// After a reboot of this computer `up` is the only way to start the cluster again.
#[tokio::test]
#[ignore = "needs Docker"]
async fn up_changes_nothing_that_operations_did() {
    let shape = Shape { replicas: 2, ..ONE };
    on_cluster("after", shape, DEFAULT_VERSION, async move |cluster, topology| {
        let nodes = ["k1", "s1r1", "s1r2"].map(|name| find(&topology, name));
        let [k1, first, second] = &nodes;
        let reboot = async || {
            let running = docker(&["ps", "--quiet", "--filter", &format!("name={}-", cluster.network())]);
            docker(&[&["stop"][..], &running.lines().collect::<Vec<_>>()].concat());
            let topology = cluster.up(shape, DEFAULT_VERSION).await.unwrap().topology;
            topology.live().map(|n| (n.id.clone(), n.state)).collect::<Vec<_>>()
        };
        let (on, off) = (NodeState::Running, NodeState::Stopped);
        Docker.detach_traffic(&second.id, MINUTE).await.unwrap();
        assert_eq!(reboot().await, [k1, first, second].map(|node| (node.id.clone(), on)));
        assert_eq!((traffic(first).await, traffic(second).await), (Traffic::Serving, Traffic::Out));
        // An old replica that comes back can do harm.
        Docker.stop(&second.id, MINUTE).await.unwrap();
        assert_eq!(reboot().await, [(k1, on), (first, on), (second, off)].map(|(node, is)| (node.id.clone(), is)));
        Docker.terminate(permit(second)).await.unwrap();
        assert_eq!(reboot().await, [k1, first].map(|node| (node.id.clone(), on)));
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
        })
        .await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_launch_takes_only_what_makes_a_node() {
    on_cluster("copy", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let like = find(&topology, "s1r1");
        // Such a container would run and be no use to anybody.
        for image in ["clickhouse/clickhouse-server:26.8.74.6", "kh-test-docker-no-such:image"] {
            let request = LaunchRequest { image: Some(image.into()), ..one_more(&topology, &like, "s1r2") };
            assert_eq!(refused(Docker.launch(&request).await), "not-a-node-image");
        }
        let traffic = BTreeMap::from([("keephouse.local/traffic".to_owned(), "attached".to_owned())]);
        let request = LaunchRequest { tags: traffic.clone(), ..one_more(&topology, &like, "s1r2") };
        assert_eq!(refused(Docker.launch(&request).await), "reserved-tag");
        assert_eq!(refused(Docker.set_tags(&like.id, &traffic).await), "reserved-tag");
        // One such node, and nobody could read the topology.
        for (key, value) in [(tags::ROLES, "Server"), (tags::KEEPER_ID, "2"), (tags::HOST, "")] {
            let mut request = one_more(&topology, &like, "s1r2");
            request.tags.insert(key.into(), value.into());
            let odd = Docker.launch(&request).await;
            assert!(matches!(&odd, Err(Error::Config(_))), "{key}: {odd:?}");
        }
        assert_eq!(Docker.topology(cluster.name()).await.unwrap(), topology, "a refusal changes nothing");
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
async fn a_node_leaves_traffic_when_its_queries_have_ended() {
    on_cluster("traffic", Shape { replicas: 2, ..ONE }, DEFAULT_VERSION, async |cluster, topology| {
        let (inside, node) = (find(&topology, "s1r1"), find(&topology, "s1r2"));
        let reachable = || async { sh(&inside, "getent ahostsv4 clickhouse | cut -d' ' -f1 | sort -u").await };
        let both = reachable().await;
        assert_eq!(both.lines().count(), 2, "{both}");
        let addresses = "{{range $name, $net := .NetworkSettings.Networks}}{{$name}} {{$net.IPAddress}}\n{{end}}";
        let addresses = docker(&["inspect", "--format", addresses, node.id.as_str()]);
        let address = addresses.lines().find_map(|l| l.strip_prefix(&format!("{} ", cluster.traffic_network())));
        let address = address.unwrap().to_owned();
        let query = |rows: u32| {
            let ask = format!("SELECT count(sleepEachRow(1)) FROM numbers({rows}) SETTINGS max_block_size = 1");
            let (inside, script) = (inside.clone(), format!("curl -sS --fail -d '{ask}' http://{address}:8123/"));
            tokio::spawn(async move { Docker.run(&inside, &Script::new("query", script)).await.unwrap() })
        };
        let is_running = async || {
            let count = "SELECT count() FROM system.processes WHERE query LIKE 'SELECT count(sleepEachRow(1))%'";
            eventually(&node, count, "1").await;
        };

        let long = query(20);
        is_running().await;
        let detach = tokio::spawn({
            let id = node.id.clone();
            async move { Docker.detach_traffic(&id, Duration::MAX).await }
        });
        let new_client = Script::new("new client", format!("curl -sS -m 5 http://{address}:8123/ping"));
        while Docker.run(&inside, &new_client).await.unwrap().status != 7 {}
        assert!(!detach.is_finished(), "refused while the node drains");
        detach.await.unwrap().unwrap();
        assert_eq!(long.await.unwrap().stdout, "20\n");
        assert!(!reachable().await.contains(&address));
        assert_eq!(traffic(&node).await, Traffic::Out);
        Docker.attach_traffic(&node.id, MINUTE).await.unwrap();
        assert_eq!((reachable().await, traffic(&node).await), (both, Traffic::Serving));

        let long = query(60);
        is_running().await;
        contract::cloud::a_node_whose_clients_stay_is_draining(&Docker, &node).await;
        long.abort();
        sql(&node, "KILL QUERY WHERE query LIKE 'SELECT count(sleepEachRow(1))%' SYNC").await;

        // A server that does not answer is not let in.
        Docker.detach_traffic(&node.id, MINUTE).await.unwrap();
        sh(&node, "systemctl stop clickhouse-server").await;
        let early = Docker.attach_traffic(&node.id, Duration::from_secs(2)).await;
        assert!(matches!(early, Err(Error::Timeout { .. })), "{early:?}");
        assert!(!reachable().await.contains(&address));
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn scripts_leak_nothing_and_end_in_time() {
    on_cluster("exec", ONE, DEFAULT_VERSION, async |_, topology| {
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

        // Neither systemd nor a script may mount, on any engine. 21 is the number of CAP_SYS_ADMIN.
        for process in ["1", "self"] {
            let rights = sh(&node, &format!("sed -n 's/^CapBnd:[[:space:]]*//p' /proc/{process}/status")).await;
            let rights = u64::from_str_radix(rights.trim(), 16).unwrap();
            assert!(rights != 0 && rights & (1 << 21) == 0, "{process}: {rights:x}");
        }

        // The time limit also ends what the script started.
        let slow = Script::new("slow", "sleep 987 & sleep 987").with_timeout(Duration::from_secs(1));
        let late = Docker.run(&node, &slow).await;
        assert!(matches!(late, Err(Error::Timeout { .. })), "{late:?}");
        sh(&node, "! pgrep -f 'sleep 987'").await;

        let anything = async |node: &Node, because: &str| {
            not_sent(Docker.run(node, &Script::new("anything", "touch /root/ran")).await, because);
            not_sent(Docker.put_file(node, "/root/ran", b"x", 0o600, "root:root").await, because);
        };
        anything(&Node { id: NodeId::new("0".repeat(64)), ..node.clone() }, "No such container").await;
        docker(&["pause", node.id.as_str()]);
        anything(&node, "is paused").await;
        docker(&["unpause", node.id.as_str()]);

        // Nobody saw the end of this one, so it is not `NotSent`.
        let gone = tokio::spawn({
            let node = node.clone();
            async move { Docker.run(&node, &Script::new("gone", "touch /run/began; sleep 60")).await }
        });
        sh(&node, "until [ -e /run/began ]; do sleep 0.1; done; sed -i '2i sleep 5' /usr/local/bin/first-boot").await;
        docker(&["kill", node.id.as_str()]);
        let gone = gone.await.unwrap();
        assert!(!matches!(gone, Ok(_) | Err(Error::NotSent { .. })), "{gone:?}");
        anything(&node, "is not running").await;
        // While it starts, a machine takes no commands. On EC2 that lasts a minute or more.
        docker(&["start", node.id.as_str()]);
        anything(&node, "the machine is still starting").await;
        Docker.wait_ready(&node.id, MINUTE).await.unwrap();
        sh(&node, "[ ! -e /root/ran ]").await;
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
            sql(&old, "CREATE TABLE t (x UInt64) ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY x").await;
            sql(&old, "INSERT INTO t SELECT number FROM numbers(1000)").await;
            let server = sql(&old, "SELECT serverUUID()").await;

            // The new node waits for the disk: user data and services would only spoil things without it.
            let new = LaunchRequest {
                tags: BTreeMap::new(),
                user_data: first_boot(&topology, "s1r1", "s1r1"),
                new_data_disk: false,
                ..one_more(&topology, &old, "new")
            };
            let new = launch(&new).await;
            assert_eq!(new.data_disks, Some(vec![]));
            let progress = "until grep -v running /run/keephouse/bootstrap; do sleep 0.1; done; cloud-init status";
            assert_eq!(sh(&new, progress).await, "waiting for the disk\nstatus: running");
            let start = Docker.run(&new, &Script::new("start", "systemctl start clickhouse-server")).await.unwrap();
            assert!(!start.success(), "ClickHouse started without its disk");
            sh(&new, "systemctl stop clickhouse-server").await;

            assert_eq!(refused(Docker.detach_disk(&old.id, &disk, MINUTE).await), "machine-not-stopped");
            Docker.stop(&old.id, MINUTE).await.unwrap();
            assert_eq!(refused(Docker.attach_disk(&new.id, &disk, MINUTE).await), "disk-in-use");
            Docker.detach_disk(&old.id, &disk, MINUTE).await.unwrap();
            Docker.attach_disk(&new.id, &disk, MINUTE).await.unwrap();
            assert_eq!(sh(&new, "cloud-init status --wait").await, "status: done");
            Docker.point_name("s1r1", &new.id).await.unwrap();
            assert_eq!(sql(&new, "SELECT count(), serverUUID() FROM t").await, format!("1000\t{server}"));

            // What `terminate` knows of the disk can be a moment old. It never removes one that moved on.
            let slot = "{{index .Config.Labels \"keephouse.local/slot\"}}";
            let slot = docker(&["inspect", "--format", slot, old.id.as_str()]);
            let note = format!("echo '{disk} dies' >'nodes/{slot}/disk'");
            in_slots(&cluster, old.image.as_deref().unwrap(), &note);
            Docker.terminate(permit(&old)).await.unwrap();
            assert!(disks_of(&cluster).contains(&disk), "the disk of another node is gone");

            // The disk survives its second node too. One disk is never on two nodes.
            Docker.terminate(permit(&new)).await.unwrap();
            let like = find(&topology, "k1");
            let (x, y) = (launch(&spare(&like, "x")).await, launch(&spare(&like, "y")).await);
            let both = tokio::join!(Docker.attach_disk(&x.id, &disk, MINUTE), Docker.attach_disk(&y.id, &disk, MINUTE));
            assert!(both.0.is_ok() != both.1.is_ok(), "{both:?}");
            let (holder, other) = if both.0.is_ok() { (x, y) } else { (y, x) };
            assert_eq!(refused(both.0.and(both.1)), "disk-in-use");
            let now = Docker.topology(cluster.name()).await.unwrap();
            assert_eq!(disk_of(now.find(holder.id.as_str()).unwrap()), disk);
            assert_eq!(now.find(other.id.as_str()).unwrap().data_disks, Some(vec![]));
            Docker.stop(&like.id, MINUTE).await.unwrap();
            Docker.detach_disk(&like.id, &disk_of(&like), MINUTE).await.unwrap();
            let second = Docker.attach_disk(&holder.id, &disk_of(&like), MINUTE).await;
            assert_eq!(refused(second), "no-free-slot");
        })
        .await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_name_moves_to_another_node() {
    for version in VERSIONS {
        on_cluster("names", ONE, version, async |cluster, topology| {
            let (old, keeper) = (find(&topology, "s1r1"), find(&topology, "k1"));
            let mut request = one_more(&topology, &old, "s1r2");
            request.name = "new".into();
            request.tags.insert(tags::HOST.into(), "s1r1".into());
            let new = launch(&request).await;
            assert_eq!(new.host, "s1r1");
            let leads_to = async |from: &Node, name: &str| {
                sh(from, &format!("getent ahostsv4 '{name}' | cut -d' ' -f1 | sort -u")).await
            };
            let address = async |name: &str| {
                find(&Docker.topology(cluster.name()).await.unwrap(), name).address.unwrap_or_default()
            };
            // A launch takes the name from nobody.
            assert_eq!(leads_to(&keeper, "s1r1").await, address("s1r1").await);
            assert_eq!(Docker.point_name("other", &old.id).await.unwrap(), NameUpdate::Updated);
            for _ in 0..2 {
                assert_eq!(Docker.point_name("s1r1", &new.id).await.unwrap(), NameUpdate::Updated);
                for from in [&keeper, &old, &new] {
                    assert_eq!(leads_to(from, "s1r1").await, address("new").await, "on {}", from.name);
                    assert_eq!(leads_to(from, "other").await, address("s1r1").await, "on {}", from.name);
                }
            }
            // Both are whole again: way out, port on this computer, and Keeper.
            for node in cluster.status().await.unwrap() {
                assert_eq!(node.health, Health::Healthy, "{node:#?}");
                sh(&node.node, "ip route get 1.1.1.1").await;
            }
            // Nor does it matter whether the node runs.
            Docker.stop(&old.id, MINUTE).await.unwrap();
            Docker.point_name("s1r1", &new.id).await.unwrap();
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
async fn nobody_stops_a_node_whose_disk_is_not_known() {
    on_cluster("unknown", ONE, DEFAULT_VERSION, async |cluster, topology| {
        let node = find(&topology, "s1r1");
        assert_eq!(Docker.mirror_blockers(&node.id).await.unwrap(), []);
        sh(&node, "rm /var/lib/kh-local/seen/mounted").await;
        assert_eq!(Docker.mirror_blockers(&node.id).await.unwrap()[0].rule, "unknown-disks");
        assert_eq!(refused(Docker.stop(&node.id, MINUTE).await), "unknown-disks");
        assert_eq!(find(&Docker.topology(cluster.name()).await.unwrap(), "s1r1").data_disks, None);
        let taken = Docker.attach_disk(&find(&topology, "k1").id, &disk_of(&node), MINUTE).await;
        assert_eq!(refused(taken), "disk-in-use", "its slot still names the disk");
    })
    .await;
}
