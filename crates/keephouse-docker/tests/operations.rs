//! Operations of keephouse-ops on local nodes, which run real user data.

#![allow(clippy::unwrap_used, clippy::print_stderr)]

#[path = "../../keephouse-ops/tests/common/killer.rs"]
mod killer;

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use keephouse_bootstrap::NodeSpec;
use keephouse_core::cloud::Cloud;
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::keeper::Keeper as _;
use keephouse_core::lease::NoLease;
use keephouse_core::plan::{OpCx, Plan, StopFlag};
use keephouse_core::sql::Sql;
use keephouse_core::{DiskKind, Node, NodeState, Result, Topology};
use keephouse_docker::{CLICKHOUSE_CLUSTER, Docker, LocalCluster, LocalRole, Shape, user_data};
use keephouse_keeper::KeeperClient;
use keephouse_ops::begin::{Begun, MigrationLock, OperationId, begin};
use keephouse_ops::observe::Service;
use keephouse_ops::replace::{self, Setup};
use keephouse_ops::roll::{self, Upgrade};
use keephouse_ops::scale::{self, NewRoles};
use keephouse_server::{Credentials, ExecSql};
use killer::Killer;
use tokio::task::LocalSet;

const SHAPE: Shape = Shape { keepers: 1, shards: 1, replicas: 2, disks: DiskKind::Network };

struct Loud(Instant);

impl EventSink for Loud {
    fn emit(&self, event: Event) {
        eprintln!("{:>6.1}s {event:?}", self.0.elapsed().as_secs_f32());
    }
}

fn op_cx(cluster: &LocalCluster) -> Result<OpCx> {
    let exec: Arc<dyn NodeExec> = Arc::new(Docker);
    Ok(OpCx {
        cluster: cluster.name().clone(),
        clickhouse_cluster: CLICKHOUSE_CLUSTER.into(),
        cloud: Arc::new(Docker),
        sql: Arc::new(ExecSql::new(exec.clone(), Credentials::new("default", None)?)),
        keeper: Arc::new(KeeperClient::new(exec.clone())),
        exec,
        lease: Arc::new(NoLease),
        events: Arc::new(Loud(Instant::now())),
        stop: StopFlag::default(),
    })
}

async fn sql(node: &Node, query: &str) -> String {
    let script = Script::new("test", format!("clickhouse-client <<'SQL'\n{query}\nSQL\n"));
    let output = Docker.run(node, &script).await.unwrap();
    assert!(output.success(), "{query} on {}: {output:?}", node.name);
    output.stdout.trim_end().to_owned()
}

fn find(topology: &Topology, name: &str) -> Node {
    topology.find(name).unwrap_or_else(|| panic!("no node {name} in {topology:#?}")).clone()
}

/// A new machine boots so fast that nobody ever waits for it. Here it stops in the middle of that, as one that takes no
/// commands yet, until `goes_on`. The provider shows it as running.
struct SlowBoot {
    network: String,
    goes_on: Arc<AtomicBool>,
    events: Loud,
}

/// The containers of the machines that were launched, `docker ps` with these arguments, and the state each is in.
fn launched(network: &str, more: &[&str]) -> Vec<(String, String)> {
    let network = format!("label=keephouse.local/network={network}");
    let args = ["ps", "--format", "{{.ID}} {{.State}}", "--filter", "label=keephouse.local/request", "--filter"];
    let found = docker(&[&args[..], &[&network], more].concat());
    found.lines().map(|line| line.split_once(' ').map(|(id, state)| (id.into(), state.into())).unwrap()).collect()
}

fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(output.status.success(), "docker {args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn pause(network: &str) {
    // A run that is killed while it launches can leave a machine that has not been switched on.
    for (id, _) in launched(network, &["--filter", "status=created"]) {
        docker(&["start", &id]);
    }
    for (id, state) in launched(network, &[]) {
        if state != "paused" {
            docker(&["pause", &id]);
        }
    }
}

fn unpause(network: &str) {
    for (id, _) in launched(network, &[]) {
        docker(&["unpause", &id]);
    }
}

impl EventSink for SlowBoot {
    fn emit(&self, event: Event) {
        // The run goes on only when this is done, and its next step is to wait for the machine.
        let is_next = |step: &str| step.starts_with("launch") || step.starts_with("check-reload");
        if matches!(&event, Event::StepFinished { step } if is_next(step)) && !self.goes_on.load(Ordering::Relaxed) {
            pause(&self.network);
        }
        self.events.emit(event);
    }
}

/// Holds the user data up, which runs when the disk has come. On EC2 the installation takes that long.
const SLOW_INSTALLATION: &str =
    "set -eu\nfor _ in $(seq 300); do if [ -e /run/kh-local/go-on ]; then break; fi; sleep 1; done\n";

async fn replace(cluster: &LocalCluster, topology: &Topology) {
    let node = find(topology, "s1r1");
    let table = format!(
        "CREATE TABLE t ON CLUSTER {CLICKHOUSE_CLUSTER} (id UInt64)
         ENGINE = ReplicatedMergeTree('/t/{{shard}}', '{{replica}}') ORDER BY id"
    );
    sql(&node, &table).await;
    sql(&node, "INSERT INTO t SELECT number FROM numbers(100)").await;
    sql(&node, "CREATE TABLE only_here (id UInt8) ENGINE = MergeTree ORDER BY id").await;
    sql(&node, "INSERT INTO only_here SELECT 7").await;
    let server = sql(&node, "SELECT serverUUID()").await;

    let disk = node.data_disks.clone().unwrap().remove(0).id;
    let user_data = |spec: &NodeSpec| Ok(first_boot(topology, spec).replacen("set -eu\n", SLOW_INSTALLATION, 1));
    let setup = Setup { user_data: &user_data, settings: settings() };
    let goes_on = Arc::new(AtomicBool::new(false));
    let cx = || {
        let events = Loud(Instant::now());
        let events = Arc::new(SlowBoot { network: cluster.network(), goes_on: goes_on.clone(), events });
        OpCx { events, ..op_cx(cluster).unwrap() }
    };
    let operation = OperationId::new(replace::KIND, "s1r1").unwrap();
    let command = async |cx: OpCx| {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let begun = Begun { cx, operation: operation.clone(), topology, resumed: true };
        let ready = replace::plan(&begun, RemovalPolicy::default(), &setup).await?;
        begun.execute(&ready.plan).await
    };
    let mut killer = Killer::new(cx);
    let (network, boots) = (cluster.network(), goes_on.clone());
    killer.after("wait-install", async move {
        boots.store(true, Ordering::Relaxed);
        unpause(&network);
    });
    // Docker can go on with what the killed run asked for. If the disk came only after the next run has made its plan, that
    // one would wait for all of the installation in wait-install, and nobody kills it there again.
    let (name, moved) = (cluster.name().clone(), disk.clone());
    killer.after("move-disk", async move {
        for _ in 0..20 {
            let topology = Docker.topology(&name).await.unwrap();
            let has_it = |n: &Node| n.data_disks.iter().flatten().any(|d| d.id == moved);
            if topology.nodes.iter().any(|n| n.state == NodeState::Running && has_it(n)) {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    let (name, old) = (cluster.name().clone(), node.id.clone());
    killer.after("wait-boot", async move {
        let topology = Docker.topology(&name).await.unwrap();
        let new = topology.nodes.into_iter().find(|n| n.name == "s1r1" && n.id != old).unwrap();
        // The next run finds the installation still going on.
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Docker.run(&new, &Script::new("test", "touch /run/kh-local/go-on")).await.unwrap();
        });
    });
    // The next step writes the lists of servers and Keeper nodes anew.
    let session = "SELECT client_id FROM system.zookeeper_connection";
    let (before, is_known) = tokio::sync::oneshot::channel();
    let peer = find(topology, "s1r2");
    killer.after("terminate", async move { before.send(sql(&peer, session).await).unwrap() });
    killer.run(command).await.unwrap();
    killer.assert_killed_in(&[
        "launch",
        "mark-retiring",
        "note-disk",
        "leave-traffic",
        "close-listeners",
        "stop-clickhouse-server",
        "power-off",
        "move-name",
        "move-disk",
        "join-traffic",
        "terminate",
        "mark-finished",
    ]);
    killer.assert_killed_inside(&["wait-install", "wait-boot"]);

    let after = Docker.topology(cluster.name()).await.unwrap();
    let live: Vec<_> = after.nodes.iter().filter(|n| n.name == "s1r1" && n.state != NodeState::Terminated).collect();
    let [new] = live[..] else { panic!("not one s1r1: {live:#?}") };
    assert!(new.id != node.id && new.operation.is_none(), "{new:#?}");
    assert_eq!(after.live().count(), 3, "{after:#?}");
    assert_eq!(new.data_disks.as_ref().unwrap()[0].id, disk);
    assert_eq!(sql(new, "SELECT serverUUID()").await, server, "the server came along with its disk");
    assert_eq!(sql(new, "SELECT id FROM only_here").await, "7");
    // For servers that were in the lists already that changes nothing.
    let peer = find(&after, "s1r2");
    let look = Script::new("test", "grep 'Written by kh' /etc/clickhouse-server/config.d/zz-keephouse-cluster.xml");
    assert!(Docker.run(&peer, &look).await.unwrap().success(), "the list was not written");
    sql(&peer, "SYSTEM RELOAD CONFIG").await;
    assert_eq!(sql(&peer, session).await, is_known.await.unwrap(), "the server opened a new session with Keeper");

    // Its peer reaches it by name, and replication goes both ways.
    for (from, to) in [(&peer, new), (new, &peer)] {
        sql(from, "INSERT INTO t SELECT max(id) + 1 FROM t").await;
        sql(to, "SYSTEM SYNC REPLICA t").await;
    }
    for node in [new, &peer] {
        assert_eq!(sql(node, "SELECT count() FROM t").await, "102", "on {}", node.name);
        assert_eq!(sql(node, "SELECT total_replicas FROM system.replicas").await, "2", "on {}", node.name);
    }
}

/// A new machine under the old name, with the old disk. It has to end in the same state wherever the
/// operation dies on the way.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replacement_that_is_killed_again_and_again_keeps_the_disk_and_the_name() {
    for version in ["26.3.84.3", "26.8.74.6", "26.12.5.12"] {
        let cluster = LocalCluster::new("operations").unwrap().with_prefix("kh-test-ops-").unwrap();
        cluster.down().await.unwrap();
        let up = cluster.up(SHAPE, version).await.unwrap();
        // A task of its own, so that the cluster goes also when it fails.
        let work = {
            let cluster = cluster.clone();
            async move { replace(&cluster, &up.topology).await }
        };
        let result = LocalSet::new().run_until(async { tokio::task::spawn_local(work).await }).await;
        cluster.down().await.unwrap();
        result.unwrap();
        eprintln!("==== {version} is done ====");
    }
}

struct NoMigration;

#[async_trait]
impl MigrationLock for NoMigration {
    async fn holder(&self, _: &dyn Sql, _: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

/// A whole command, as `kh` runs it. After one that was killed it waits a minute for the lock.
async fn command(cluster: &LocalCluster, kind: &str, subject: &str, plan: impl AsyncFn(&Begun) -> Result<Plan>) {
    let begun = begin(op_cx(cluster).unwrap(), kind, subject, "test", &NoMigration).await.unwrap();
    let plan = plan(&begun).await.unwrap();
    begun.execute(&plan).await.unwrap();
}

/// Local nodes have no secrets, and [`first_boot`] uses nothing of this.
fn settings() -> NewNodes {
    NewNodes {
        interserver_password: String::new(),
        cluster_secret: String::new(),
        sql_objects: SqlObjects::default(),
        metrics: false,
    }
}

fn first_boot(topology: &Topology, spec: &NodeSpec) -> String {
    let role = match (&spec.server, spec.keeper_id) {
        (Some(server), None) => LocalRole::Server { shard: server.shard.clone(), replica: server.replica.clone() },
        (None, Some(id)) => LocalRole::Keeper { id },
        both => panic!("no local node has {both:?}"),
    };
    user_data(topology, &role, &spec.host)
}

/// Like `kh local` does it.
async fn replaced(cluster: &LocalCluster, name: &str) {
    let topology = Docker.topology(cluster.name()).await.unwrap();
    command(cluster, replace::KIND, name, async |begun| {
        let user_data = |spec: &NodeSpec| Ok(first_boot(&topology, spec));
        let setup = Setup { user_data: &user_data, settings: settings() };
        Ok(replace::plan(begun, RemovalPolicy::default(), &setup).await?.plan)
    })
    .await;
}

async fn added(cluster: &LocalCluster, roles: NewRoles) {
    let topology = Docker.topology(cluster.name()).await.unwrap();
    command(cluster, scale::ADD, &roles.subject(), async |begun| {
        let user_data = |spec: &NodeSpec| Ok(first_boot(&topology, spec));
        let setup = Setup { user_data: &user_data, settings: settings() };
        scale::add(&begun.cx, &begun.topology, &begun.operation, &roles, &setup).await
    })
    .await;
}

/// The image of a container still has the version of `kh local up` after `kh upgrade`. A new one that is made from it
/// must not open the disk of the old one.
#[tokio::test]
#[ignore = "needs Docker"]
async fn after_an_upgrade_a_new_node_runs_what_its_peers_run() {
    let (old, new) = ("26.3.84.3", "26.8.74.6");
    let cluster = LocalCluster::new("upgraded").unwrap().with_prefix("kh-test-ops-").unwrap();
    cluster.down().await.unwrap();
    let up = cluster.up(SHAPE, old).await.unwrap();
    // A task of its own, so that the cluster goes also when it fails.
    let work = {
        let cluster = cluster.clone();
        async move {
            let before = find(&up.topology, "s1r1");
            let table = format!(
                "CREATE TABLE t ON CLUSTER {CLICKHOUSE_CLUSTER} (id UInt64)
                 ENGINE = ReplicatedMergeTree('/t/{{shard}}', '{{replica}}') ORDER BY id"
            );
            sql(&before, &table).await;
            sql(&before, "INSERT INTO t SELECT number FROM numbers(100)").await;
            let server = sql(&before, "SELECT serverUUID()").await;

            let request = Upgrade {
                service: Service::Server,
                version: new.parse().unwrap(),
                downgrade: false,
                accept_outage: false,
            };
            command(&cluster, roll::UPGRADE, &request.subject(), async |begun| {
                roll::upgrade(&begun.cx, &begun.operation, &request).await
            })
            .await;
            assert_eq!(sql(&before, "SELECT version()").await, new);
            sql(&before, "INSERT INTO t SELECT number FROM numbers(100, 100)").await;

            replaced(&cluster, "s1r1").await;
            added(&cluster, NewRoles::Server { shard: "1".into() }).await;
            added(&cluster, NewRoles::Keeper).await;

            let after = Docker.topology(cluster.name()).await.unwrap();
            let moved = find(&after, "s1r1");
            let disks = |node: &Node| node.data_disks.iter().flatten().map(|disk| disk.id.clone()).collect::<Vec<_>>();
            assert!(moved.id != before.id && disks(&moved) == disks(&before), "{moved:#?}");
            assert_eq!(sql(&moved, "SELECT serverUUID()").await, server, "the disk did not move");
            // The upgrade is not finished. So the old version must be able to read what the new servers write too.
            for name in ["s1r1", "s1r2", "s1r3"] {
                let node = find(&after, name);
                assert_eq!(sql(&node, "SELECT version()").await, new, "{name}");
                assert_eq!(sql(&node, "SELECT count() FROM t").await, "200", "{name}");
                let writes = "SELECT value FROM system.merge_tree_settings WHERE name = 'patch_parts_version'";
                assert_eq!(sql(&node, writes).await, "v1", "{name} does not follow the pin");
            }
            // The Keeper nodes were not upgraded.
            let keepers: Vec<_> = after.live().filter(|node| node.keeper_id.is_some()).collect();
            assert_eq!(keepers.len(), 2);
            for keeper in keepers {
                let version = KeeperClient::new(Arc::new(Docker)).status(keeper).await.unwrap().version;
                assert_eq!(version, old, "{}", keeper.name);
            }
        }
    };
    let result = LocalSet::new().run_until(async { tokio::task::spawn_local(work).await }).await;
    cluster.down().await.unwrap();
    result.unwrap();
}
