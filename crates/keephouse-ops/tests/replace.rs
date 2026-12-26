//! `kh node replace` on real machines, while clients read and write all the time and the operation is
//! killed in every step.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common::clients::{
    Clients, DURABLE_KINDS, HOSTS, KEEPERS, KINDS, first_keeper_node, in_traffic, setup, with_tables,
};
use common::killer::Killer;
use common::{Docker, Idle, Names, on_versions, rules};
use futures_util::future::join_all;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::event::Event;
use keephouse_core::guard::{RemovalPermit, RemovalPolicy};
use keephouse_core::keeper::MemberRole;
use keephouse_core::plan::{OpCx, StepState};
use keephouse_core::{ClusterName, DiskKind, Node, NodeId, NodeState, Refusal, Result, Topology, tags};
use keephouse_ops::begin::{Begun, OperationId, begin};
use keephouse_ops::replace;
use keephouse_testkit::docker::docker_ok;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

/// The provider, with what the containers do not do by themselves.
struct Provider {
    docker: Docker,
    /// The data disks are part of the machines. Everything on them is lost when a machine is switched off, so an
    /// operation that does that loses the test.
    has_local_disks: bool,
}

impl Provider {
    /// A paused container is a machine that hangs, and for the provider that one runs.
    async fn show(&self, mut node: Node) -> Node {
        for disk in node.data_disks.iter_mut().flatten().filter(|_| self.has_local_disks) {
            (disk.kind, disk.dies_with_node) = (DiskKind::Local, true);
        }
        let id = format!("id={}", node.id);
        // One that is removed at this moment is not listed, and that is no error.
        let paused = ["ps", "-aq", "--filter", &id, "--filter", "status=paused"];
        if node.state == NodeState::Stopped && !docker_ok(&paused).await.is_empty() {
            node.state = NodeState::Running;
        }
        node
    }
}

#[async_trait]
impl Cloud for Provider {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        let Topology { cluster, nodes } = self.docker.topology(cluster).await?;
        Ok(Topology { cluster, nodes: join_all(nodes.into_iter().map(|node| self.show(node))).await })
    }

    async fn mirror_blockers(&self, id: &NodeId) -> Result<Vec<Refusal>> {
        self.docker.mirror_blockers(id).await
    }

    async fn image_for(&self, like: &NodeId, version: &str) -> Result<Option<String>> {
        self.docker.image_for(like, version).await
    }

    async fn launch(&self, request: &LaunchRequest) -> Result<Node> {
        // The bootstrap waits for a data disk only when there is a server. A container always does.
        let keeper_only = request.tags.get(tags::ROLES).is_some_and(|roles| roles == "keeper");
        let request = LaunchRequest { new_data_disk: request.new_data_disk || keeper_only, ..request.clone() };
        Ok(self.show(self.docker.launch(&request).await?).await)
    }

    async fn wait_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node> {
        Ok(self.show(self.docker.wait_ready(id, timeout).await?).await)
    }

    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        self.docker.set_tags(id, tags).await
    }

    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        self.docker.traffic(id).await
    }

    async fn detach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.docker.detach_traffic(id, timeout).await
    }

    async fn attach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.docker.attach_traffic(id, timeout).await
    }

    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        self.docker.point_name(host, id).await
    }

    async fn stop(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        assert!(!self.has_local_disks, "switching {id} off erases its disk");
        self.docker.stop(id, timeout).await
    }

    async fn detach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        assert!(!self.has_local_disks, "{disk} is a part of {id}");
        self.docker.detach_disk(id, disk, timeout).await
    }

    async fn attach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        assert!(!self.has_local_disks, "{disk} cannot be put into {id}");
        // A machine that is gone holds no disk. Here somebody has to say so.
        let nodes = self.docker.nodes().await;
        for gone in nodes.iter().filter(|n| n.state == NodeState::Terminated && n.id != *id) {
            let _ = self.docker.detach_disk(&gone.id, disk, timeout).await;
        }
        self.docker.attach_disk(id, disk, timeout).await
    }

    async fn terminate(&self, permit: RemovalPermit) -> Result<()> {
        self.docker.terminate(permit).await
    }
}

fn killer(cluster: &Docker, cx: fn(&Docker) -> OpCx) -> Killer<'static> {
    let cluster = cluster.clone();
    Killer::new(move || cx(&cluster))
}

fn operation(node: &str) -> OperationId {
    OperationId::new(replace::KIND, node).unwrap()
}

/// Every run is one of the same operation. Without the lock, for which the next run would wait a minute each time.
fn replacing(operation: OperationId, policy: RemovalPolicy) -> impl AsyncFn(OpCx) -> Result<()> {
    async move |cx: OpCx| {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let begun = Begun { cx, operation: operation.clone(), topology, resumed: true };
        let ready = replace::plan(&begun, policy, &setup()).await?;
        begun.execute(&ready.plan).await
    }
}

/// The whole command, with its lock.
async fn replaced(cx: OpCx, node: &str, policy: RemovalPolicy) -> Result<()> {
    let begun = begin(cx, replace::KIND, node, "test", &Idle).await?;
    match replace::plan(&begun, policy, &setup()).await {
        Ok(ready) => begun.execute(&ready.plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// Makes this node the leader of Keeper, and waits until every server can write there again. A member answers reads by
/// itself, and refuses what it has to pass on until it has found the new leader.
async fn leads_keeper(cluster: &Docker, node: &Node) {
    let keeper = cluster.op_cx().keeper;
    keeper.request_leadership(node).await.unwrap();
    let all_write = async {
        while !keeper.status(node).await.is_ok_and(|status| status.role == MemberRole::Leader) {
            sleep(Duration::from_millis(200)).await;
        }
        for server in cluster.nodes().await {
            while cluster.try_sql(&server, "CREATE DATABASE IF NOT EXISTS app ON CLUSTER sim").await.is_err() {
                sleep(Duration::from_millis(200)).await;
            }
        }
    };
    assert!(timeout(Duration::from_secs(120), all_write).await.is_ok(), "no leader on {}", node.name);
}

/// Ten rows wait on s1r1 for each of two tables, so emptying it takes until a run was killed in that. Those of
/// app.twice came with an asynchronous insert that wants to see them on a second server, and those of app.later are in
/// a buffer. And s1r1 sends its peers no parts of these tables, as when the network is bad.
async fn rows_wait(cluster: &Docker, killer: &mut Killer<'_>) {
    let old = cluster.node("s1r1").await;
    for table in ["twice", "later"] {
        let create = format!(
            "CREATE TABLE app.{table} ON CLUSTER sim (id UInt64)
             ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{shard}}/{table}', '{{replica}}') ORDER BY id
             SETTINGS max_postpone_time_for_failed_replicated_fetches_ms = 1000"
        );
        cluster.sql("s1r1", &create).await;
        cluster.sql("s1r1", &format!("SYSTEM STOP REPLICATED SENDS app.{table}")).await;
    }
    for statement in [
        "CREATE TABLE app.buffer ON CLUSTER sim AS app.later
         ENGINE = Buffer(app, later, 1, 36000, 36000, 1000000, 1000000, 100000000, 100000000)",
        "INSERT INTO app.buffer SELECT number FROM numbers(10)",
        "INSERT INTO app.twice SETTINGS async_insert = 1, wait_for_async_insert = 0, insert_quorum = 2,
         async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 36000000
         VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)",
    ] {
        cluster.sql("s1r1", statement).await;
    }
    assert_eq!(cluster.sql("s1r1", "SELECT count() FROM app.twice").await, "0", "they do not wait");

    let send = |table: &str| {
        let (cluster, old) = (cluster.clone(), old.clone());
        let start = format!("SYSTEM START REPLICATED SENDS app.{table}");
        async move { drop(cluster.try_sql(&old, &start).await.unwrap()) }
    };
    // The next run finds the server still at work for the one that was killed.
    killer.after("flush", soon(send("twice")));
    killer.after("hand-over", send("later"));
}

/// It happens while the next run is on its way.
async fn soon(then: impl Future<Output = ()> + Send + 'static) {
    tokio::spawn(async {
        sleep(Duration::from_secs(20)).await;
        then.await;
    });
}

/// These servers have each row of the two tables once.
async fn assert_nothing_waits(cluster: &Docker, nodes: &[&str], later: u64) {
    for node in nodes {
        for (table, rows) in [("twice", 10), ("later", later)] {
            let found = cluster.sql(node, &format!("SELECT count(), uniqExact(id) FROM app.{table}")).await;
            assert_eq!(found, format!("{rows}\t{rows}"), "app.{table} on {node}");
        }
    }
}

/// From now on ClickHouse on this machine takes long to start, as with large tables. systemd shows it as starting
/// until [`has_loaded`].
const STARTS_SLOWLY: &str = r#"
cat >/usr/local/bin/load <<'LOAD'
#!/bin/bash
echo started >>/tmp/starts
until [ -e /run/loaded ]; do sleep 0.2; done
LOAD
chmod 755 /usr/local/bin/load
unit=/etc/systemd/system/clickhouse-server.service.d
mkdir -p $unit
printf '[Service]\nTimeoutStartSec=infinity\nExecStartPre=/usr/local/bin/load\n' >$unit/slow.conf
systemctl daemon-reload"#;

async fn has_loaded(cluster: Docker, node: &'static str) {
    cluster.shell(node, "touch /run/loaded").await;
}

/// How often systemd began to start ClickHouse since [`STARTS_SLOWLY`].
const STARTS: &str = "grep -c started /tmp/starts";

/// The cluster has exactly these nodes, each knows all of them, and nobody is working on any.
async fn assert_whole(cluster: &Docker, names: &str) {
    let mut live: Vec<_> = cluster.nodes().await.into_iter().filter(|n| n.state != NodeState::Terminated).collect();
    live.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(live.iter().map(|n| n.name.as_str()).collect::<Vec<_>>().join(" "), names);
    assert!(live.iter().all(|n| n.operation.is_none() && n.state == NodeState::Running), "{live:#?}");
    let mut wanted: Vec<_> = live.iter().filter_map(|n| n.keeper_id).collect();
    wanted.sort_unstable();
    assert_eq!(cluster.keeper_ids().await, wanted);
    for node in &live {
        assert!(cluster.traffic(&node.id).await.unwrap().serves(), "{} gets no traffic", node.name);
        assert_eq!(cluster.sql(&node.name, HOSTS).await, names, "{}", node.name);
        assert_eq!(cluster.shell(&node.name, KEEPERS).await, names, "{}", node.name);
        let replicas = "SELECT DISTINCT arrayStringConcat(arraySort(mapKeys(replica_is_active)), ' ') \
                        FROM system.replicas WHERE database = 'app'";
        assert_eq!(cluster.sql(&node.name, replicas).await, names, "{}", node.name);
    }
    // Everybody runs a statement for all, and nobody who is gone is waited for.
    cluster.sql(&live[0].name, "CREATE TABLE app.after ON CLUSTER sim (id UInt8) ENGINE = Memory").await;
    for node in &live {
        assert_eq!(cluster.sql(&node.name, "EXISTS app.after").await, "1", "{}", node.name);
    }
    cluster.sql(&live[0].name, "DROP TABLE app.after ON CLUSTER sim SYNC").await;
}

/// What clients get from a machine that is gone or hangs.
const GONE: [&str; 3] = ["Could not resolve", "timed out", "reset by peer"];

on_versions! {
    [OLDEST MIDDLE NEWEST]
    a_disk_moves
    a_machine_hangs
    a_new_replica_takes_over
    a_lost_replica
    a_server_comes_back
    keeper_nodes
}

on_versions! {
    [OLDEST MIDDLE]
    a_new_machine_is_lost
    nobody_can_judge
}

/// The node keeps its name and its disk, and gets another machine. It leads Keeper.
async fn a_disk_moves(version: &str) {
    let cluster = Docker::start("move", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let old = cluster.node("s1r1").await;
    leads_keeper(&cluster, &old).await;
    let uuid = cluster.sql("s1r1", "SELECT serverUUID()").await;
    let clients = Clients::start(&cluster, "s1r2", 1, KINDS).await;
    // A statement that comes while the node is away waits for it, and is no reason to stop.
    let late = {
        let (cluster, old) = (cluster.clone(), old.id.clone());
        tokio::spawn(async move {
            while cluster.nodes().await.iter().any(|n| n.id == old && n.state == NodeState::Running) {
                sleep(Duration::from_millis(500)).await;
            }
            let create = "CREATE TABLE app.late ON CLUSTER sim (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/late', '{replica}') ORDER BY id";
            // It gives up after three minutes, and the statement stays in the queue.
            let _ = cluster.try_sql(&cluster.node("s1r2").await, create).await;
            cluster.eventually("s1r2", "EXISTS app.late", "1").await;
            cluster.sql("s1r2", "INSERT INTO app.late VALUES (1)").await;
        })
    };

    let mut killer = killer(&cluster, Docker::op_cx);
    rows_wait(&cluster, &mut killer).await;
    // The new machine has no disk yet.
    let new = cluster.clone();
    killer.after("mark-retiring", async move { drop(new.shell("s1r1", STARTS_SLOWLY).await) });
    killer.after("start-clickhouse-server", soon(has_loaded(cluster.clone(), "s1r1")));
    // While no ClickHouse runs under that name, its peers get rows that they do not send it at first.
    let peers = cluster.clone();
    killer.after("remove-keeper", async move {
        let insert = "INSERT INTO app.later SETTINGS insert_quorum = 2 SELECT number + 10 FROM numbers(10)";
        let on = peers.node("s1r2").await;
        // A server that has just lost its Keeper does not count until it has found another one.
        let accepted = async {
            while let Err(error) = peers.try_sql(&on, insert).await {
                assert!(error.contains("TOO_FEW_LIVE_REPLICAS"), "{error}");
                sleep(Duration::from_millis(500)).await;
            }
        };
        assert!(timeout(Duration::from_secs(90), accepted).await.is_ok(), "one of the two servers stays away");
        for peer in ["s1r2", "s1r3"] {
            peers.sql(peer, "SYSTEM STOP REPLICATED SENDS app.later").await;
        }
        // A server that has missed something for less than a minute counts as ready.
        sleep(Duration::from_secs(60)).await;
    });
    let peers = cluster.clone();
    killer.after("wait-ready", async move {
        for peer in ["s1r2", "s1r3"] {
            peers.sql(peer, "SYSTEM START REPLICATED SENDS app.later").await;
        }
    });
    killer.run(replacing(operation("s1r1"), RemovalPolicy::default())).await.unwrap();
    late.await.unwrap();
    killer.assert_killed_inside(&["flush", "hand-over", "start-clickhouse-server", "wait-ready"]);
    killer.assert_killed_in(&[
        "launch",
        "mark-retiring",
        "note-disk",
        "leave-traffic",
        "close-listeners",
        "stop-clickhouse-server",
        "remove-keeper",
        "power-off",
        "move-disk",
        "move-name",
        "add-keeper",
        "join-traffic",
        "terminate",
        "mark-finished",
    ]);
    let new = cluster.node("s1r1").await;
    assert_ne!(new.id, old.id);
    assert!(new.keeper_id > Some(3), "{:?}", new.keeper_id);
    assert_eq!(cluster.sql("s1r1", "SELECT serverUUID()").await, uuid, "it is the same server");
    assert_eq!(cluster.sql("s1r1", "SELECT count() FROM app.late").await, "1");
    for peer in ["s1r2", "s1r3"] {
        let found = cluster.shell(peer, "getent ahostsv4 s1r1 | cut -d' ' -f1 | sort -u").await;
        assert_eq!(Some(found), new.address, "the name on {peer}");
    }
    assert_nothing_waits(&cluster, &["s1r1", "s1r2", "s1r3"], 20).await;
    assert_eq!(cluster.shell("s1r1", STARTS).await, "1", "its start was interrupted");
    assert_whole(&cluster, "s1r1 s1r2 s1r3").await;
    sleep(Duration::from_secs(5)).await;
    let used = clients.check(&GONE).await;
    assert_eq!(used, ["s1r1", "s1r2", "s1r3"]);
}

/// The new machine is lost right after it has got the disk and joined Keeper. The disk outlives it.
async fn a_new_machine_is_lost(version: &str) {
    let cluster = Docker::start("twice", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let clients = Clients::start(&cluster, "s1r2", 1, KINDS).await;
    let old = cluster.node("s1r1").await;
    let command = replacing(operation("s1r1"), RemovalPolicy::default());
    let mut killer = killer(&cluster, on_network_disks);
    let first = {
        let (events, mut seen) = mpsc::unbounded_channel();
        let joined = async {
            while let Some(event) = seen.recv().await {
                if matches!(event, Event::StepFinished { step, .. } if step == "add-keeper:s1r1") {
                    return;
                }
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            () = joined => {}
            ended = killer.patiently(&command, events) => panic!("nothing was lost: {ended:?}"),
        }
        cluster.node("s1r1").await
    };
    assert_ne!(first.id, old.id);
    cluster.lose("s1r1").await;
    eprintln!("---- the new machine is lost ----");

    // Somebody stops ClickHouse on the next one, so the command has to start it.
    let new = cluster.clone();
    killer.after("add-keeper", async move {
        new.shell("s1r1", &format!("{STARTS_SLOWLY}\nsystemctl stop clickhouse-server")).await;
    });
    killer.after("start-clickhouse-server", soon(has_loaded(cluster.clone(), "s1r1")));
    killer.run(command).await.unwrap();
    killer.assert_killed_inside(&["start-clickhouse-server"]);
    killer.assert_killed_in(&["launch", "remove-keeper", "move-disk", "add-keeper", "join-traffic", "terminate"]);
    let second = cluster.node("s1r1").await;
    assert!(second.id != old.id && second.id != first.id);
    assert_ne!(second.keeper_id, first.keeper_id);
    assert_eq!(cluster.shell("s1r1", STARTS).await, "1", "two runs began to start it");
    assert_whole(&cluster, "s1r1 s1r2 s1r3").await;
    sleep(Duration::from_secs(5)).await;
    clients.check(&GONE).await;
}

/// A machine that hangs is switched off, and its disk moves with all that was on it.
async fn a_machine_hangs(version: &str) {
    let cluster = Docker::start("hang", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let clients = Clients::start(&cluster, "s1r2", 1, DURABLE_KINDS).await;
    // Rows that no other replica has when the machine stops answering.
    for peer in ["s1r2", "s1r3"] {
        cluster.sql(peer, "SYSTEM STOP FETCHES app.events").await;
    }
    sleep(Duration::from_secs(5)).await;
    let old = cluster.node("s1r1").await;
    docker_ok(&["pause", old.id.as_str()]).await;
    // The health check of the load balancer.
    cluster.detach_traffic(&old.id, Duration::ZERO).await.unwrap();
    for peer in ["s1r2", "s1r3"] {
        cluster.sql(peer, "SYSTEM START FETCHES app.events").await;
    }
    cluster.eventually("s1r2", "SELECT max(active_replicas) FROM system.replicas", "2").await;

    let mut killer = killer(&cluster, on_network_disks);
    // The peers wait for the parts that only the disk has.
    let policy = RemovalPolicy { max_peer_delay_secs: 24 * 3600, ..RemovalPolicy::default() };
    killer.run(replacing(operation("s1r1"), policy)).await.unwrap();
    killer.assert_killed_in(&["launch", "remove-keeper", "power-off", "move-disk", "move-name", "terminate"]);
    assert_ne!(cluster.node("s1r1").await.id, old.id);
    assert_whole(&cluster, "s1r1 s1r2 s1r3").await;
    sleep(Duration::from_secs(5)).await;
    // A query that another server had passed on to the machine waits there, and ends when that is switched off.
    let ended = "Received from s1r1:9000. DB::Exception: Server shutdown is called";
    clients.check(&[&GONE[..], &[ended]].concat()).await;
}

fn on_local_disks(cluster: &Docker) -> OpCx {
    OpCx { cloud: Arc::new(Provider { docker: cluster.clone(), has_local_disks: true }), ..cluster.op_cx() }
}

fn on_network_disks(cluster: &Docker) -> OpCx {
    OpCx { cloud: Arc::new(Provider { docker: cluster.clone(), has_local_disks: false }), ..cluster.op_cx() }
}

/// The disk cannot move, so a new replica takes over. It stops fetching at the last moment, and nothing but
/// the comparison of the parts shows that: the old one comes back. Later the same command completes.
async fn a_new_replica_takes_over(version: &str) {
    let cluster = Docker::start("over", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    // The gate waits for minutes. A server that misses 1000 log entries meanwhile is copied afresh when it comes back,
    // and sets its own parts aside. The command then refuses to destroy them, which is right, and not what this is about.
    for table in ["app.events", "app.per_kind"] {
        let keep = format!("ALTER TABLE {table} ON CLUSTER sim MODIFY SETTING max_replicated_logs_to_keep = 1000000");
        cluster.sql("s1r1", &keep).await;
    }
    leads_keeper(&cluster, &cluster.node("s1r1").await).await;
    let clients = Clients::start(&cluster, "s1r2", 1, KINDS).await;
    // While the old server runs, the tool waits for a new one that falls behind. The gate is for what goes
    // wrong after that.
    let fault = {
        let cluster = cluster.clone();
        tokio::spawn(async move {
            while cluster.shell("s1r1", "systemctl is-active clickhouse-server").await != "inactive" {
                sleep(Duration::from_millis(100)).await;
            }
            cluster.sql("s1r4", "SYSTEM STOP FETCHES app.events").await
        })
    };

    let mut killer = killer(&cluster, on_local_disks);
    rows_wait(&cluster, &mut killer).await;
    let command = replacing(operation("s1r1"), RemovalPolicy::default());
    let refused = killer.run(&command).await;
    assert!(fault.is_finished(), "it ended before the old server was down: {refused:?}");
    // Killed in the gate as well, so the old one was down while nobody was looking.
    killer.assert_killed_in(&[
        "launch",
        "add-keeper",
        "copy-schema",
        "join-traffic",
        "note-serves",
        "mark-retiring",
        "stop-clickhouse-server",
        "gate",
    ]);
    killer.assert_killed_inside(&["flush", "hand-over"]);
    let reason = format!("{:?}", refused.as_ref().unwrap_err());
    assert_eq!(rules(refused), ["new-replica-incomplete"]);
    assert!(reason.contains("s1r1 is back in service"), "{reason}");
    let old = cluster.node("s1r1").await;
    assert!(cluster.traffic(&old.id).await.unwrap().serves());
    assert!(cluster.keeper_ids().await.contains(&1), "nothing was taken apart");
    // It takes rows again, and has to be emptied again.
    sleep(Duration::from_secs(5)).await;

    cluster.sql("s1r4", "SYSTEM START FETCHES app.events").await;
    killer.killed.clear();
    killer.run(command).await.unwrap();
    killer.assert_killed_in(&[
        "leave-traffic",
        "close-listeners",
        "stop-clickhouse-server",
        "remove-keeper",
        "terminate",
        "forget-replica",
        "update-cluster-lists",
        "mark-finished",
    ]);
    assert_whole(&cluster, "s1r2 s1r3 s1r4").await;
    assert_eq!(cluster.sql("s1r4", "SELECT count() FROM system.tables WHERE database IN ('app', 'rep')").await, "8");
    assert_nothing_waits(&cluster, &["s1r2", "s1r3", "s1r4"], 10).await;
    sleep(Duration::from_secs(5)).await;
    let used = clients.check(&GONE).await;
    assert_eq!(used, ["s1r1", "s1r2", "s1r3", "s1r4"]);
}

/// The machine and its disk are gone, and nobody knows its name any more. A part that only it had needs the operator's
/// word.
async fn a_lost_replica(version: &str) {
    let cluster = Docker::start_with(Names::NoAnswer, "lost", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let clients = Clients::start(&cluster, "s1r2", 1, DURABLE_KINDS).await;
    let old = cluster.node("s1r1").await;
    // So that no insert is answered by a machine that is about to vanish with it.
    cluster.detach_traffic(&old.id, Duration::ZERO).await.unwrap();
    sleep(Duration::from_secs(4)).await;
    cluster.sql("s1r1", "SYSTEM SYNC REPLICA app.events").await;
    for peer in ["s1r2", "s1r3"] {
        for table in ["app.events", "app.per_kind"] {
            cluster.sql(peer, &format!("SYSTEM SYNC REPLICA {table}")).await;
        }
        cluster.sql(peer, "SYSTEM STOP FETCHES app.per_kind").await;
    }
    // Into a table that no client uses, so that this part stays one of its own.
    cluster.sql("s1r1", "INSERT INTO app.per_kind VALUES ('only here', 1)").await;
    cluster.lose("s1r1").await;
    for peer in ["s1r2", "s1r3"] {
        cluster.sql(peer, "SYSTEM START FETCHES app.per_kind").await;
    }
    cluster.eventually("s1r2", "SELECT max(active_replicas) FROM system.replicas", "2").await;

    let mut killer = killer(&cluster, on_local_disks);
    let refused = rules(killer.run(replacing(operation("s1r1"), RemovalPolicy::default())).await);
    assert!(refused.contains(&"parts-peers-need".to_owned()), "{refused:?}");
    assert_eq!(cluster.nodes().await.len(), 3, "nothing was launched");

    let policy = RemovalPolicy { accept_lost_parts: 1, ..RemovalPolicy::default() };
    killer.run(replacing(operation("s1r1"), policy)).await.unwrap();
    killer.assert_killed_in(&[
        "launch",
        "remove-keeper",
        "add-keeper",
        "forget-replica",
        "copy-schema",
        "join-traffic",
    ]);
    assert_whole(&cluster, "s1r2 s1r3 s1r4").await;
    sleep(Duration::from_secs(5)).await;
    clients.check(&GONE).await;
}

/// The operator gives up a machine that does not answer, and it comes back while the new one is made. Clients
/// write to it at once. All that they were told is written has to reach the others before it goes.
async fn a_server_comes_back(version: &str) {
    let cluster = Docker::start("back", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let clients = Clients::start(&cluster, "s1r2", 1, KINDS).await;
    sleep(Duration::from_secs(5)).await;
    let old = cluster.node("s1r1").await;
    docker_ok(&["pause", old.id.as_str()]).await;
    // The load balancer notices that it hangs, and later that it does not.
    cluster.detach_traffic(&old.id, Duration::ZERO).await.unwrap();
    cluster.eventually("s1r2", "SELECT max(active_replicas) FROM system.replicas", "2").await;

    // It has taken rows until the last moment, so the peers may wait for a part that only it has.
    let policy = RemovalPolicy { accept_unknown_parts: true, accept_lost_parts: 1000, ..RemovalPolicy::default() };
    let operation = operation("s1r1");
    let (events, mut seen) = mpsc::unbounded_channel();
    let comes_back = async {
        while let Some(event) = seen.recv().await {
            if matches!(event, Event::StepFinished { step, .. } if step == "add-keeper:s1r4") {
                docker_ok(&["unpause", old.id.as_str()]).await;
                cluster.attach_traffic(&old.id, Duration::ZERO).await.unwrap();
                eprintln!("---- s1r1 is back ----");
            }
        }
    };
    let mut killer = killer(&cluster, on_local_disks);
    let (refused, ()) = tokio::join!(killer.patiently(replacing(operation.clone(), policy), events), comes_back);
    assert_eq!(rules(refused), ["server-is-back"]);
    assert_eq!(cluster.nodes().await.iter().filter(|n| n.state == NodeState::Running).count(), 4);

    // From now on one of the two always has clients.
    let watched = cluster.clone();
    let watcher = tokio::spawn(async move {
        loop {
            let hosts = in_traffic(&watched).await;
            assert!(hosts.contains("s1r1") || hosts.contains("s1r4"), "only {hosts:?} serve");
            sleep(Duration::from_millis(300)).await;
        }
    });
    killer.run(replacing(operation, RemovalPolicy::default())).await.unwrap();
    assert!(!watcher.is_finished(), "{:?}", watcher.await);
    watcher.abort();
    killer.assert_killed_in(&["copy-schema", "join-traffic", "leave-traffic", "stop-clickhouse-server", "terminate"]);
    assert_whole(&cluster, "s1r2 s1r3 s1r4").await;
    sleep(Duration::from_secs(5)).await;
    let used = clients.check(&GONE).await;
    assert_eq!(used, ["s1r1", "s1r2", "s1r3", "s1r4"]);
}

/// Nobody can say whether a server wrote everything out when its log is too quiet, or when systemd had to kill
/// it. The first shows before anything is touched. After the second it goes back to its clients.
async fn nobody_can_judge(version: &str) {
    let cluster = Docker::start("judge", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let clients = Clients::start(&cluster, "s1r2", 1, DURABLE_KINDS).await;
    let level = async |from: &str, to: &str| {
        // The server looks at its configuration every two seconds.
        let file = "/etc/clickhouse-server/config.d/server.xml";
        cluster.shell("s1r1", &format!("sed -i 's/<level>{from}</<level>{to}</' {file}")).await;
        let look = "clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml --key logger.level";
        assert_eq!(cluster.shell("s1r1", look).await, to);
        sleep(Duration::from_secs(5)).await;
    };
    let command = replacing(operation("s1r1"), RemovalPolicy::default());

    level("debug", "warning").await;
    assert_eq!(rules(command(on_local_disks(&cluster)).await), ["log-too-quiet"]);
    assert_eq!(cluster.nodes().await.len(), 3, "nothing was launched");

    level("warning", "information").await;
    let cut = "mkdir -p /run/systemd/system/clickhouse-server.service.d
               printf '[Service]\nKillSignal=SIGKILL\n' >/run/systemd/system/clickhouse-server.service.d/cut.conf
               systemctl daemon-reload";
    cluster.shell("s1r1", cut).await;
    let refused = command(on_local_disks(&cluster)).await;
    let reason = format!("{:?}", refused.as_ref().unwrap_err());
    assert_eq!(rules(refused), ["unseen-end"]);
    assert!(reason.contains("s1r1 is back in service"), "{reason}");
    assert!(cluster.traffic(&cluster.node("s1r1").await.id).await.unwrap().serves());
    assert!(cluster.keeper_ids().await.contains(&1), "nothing was taken apart");

    cluster.shell("s1r1", "rm -r /run/systemd/system/clickhouse-server.service.d; systemctl daemon-reload").await;
    killer(&cluster, on_local_disks).run(command).await.unwrap();
    assert_whole(&cluster, "s1r2 s1r3 s1r4").await;
    sleep(Duration::from_secs(5)).await;
    clients.check(&GONE).await;
}

/// A node with only Keeper is replaced while it lives, and the new one when it is dead. With the lock, as
/// `kh` runs it: a run that is killed keeps the lock, and the next one finds the operation in it.
async fn keeper_nodes(version: &str) {
    let cluster = Docker::start("keeper", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    first_keeper_node(&cluster).await;
    let mut killer = killer(&cluster, on_network_disks);
    killer.run(replacing(operation("k1"), RemovalPolicy::default())).await.unwrap();
    killer.assert_killed_in(&["launch", "mark-retiring", "add-keeper", "remove-keeper", "terminate"]);
    let new = cluster.node("k2").await;
    let first = new.keeper_id.unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, first]);

    cluster.lose("k2").await;
    let started = async {
        while cluster.nodes().await.iter().all(|n| n.name != "k3" || n.state != NodeState::Running) {
            sleep(Duration::from_millis(200)).await;
        }
    };
    let policy = RemovalPolicy::default();
    tokio::select! {
        () = started => {}
        ended = replaced(on_network_disks(&cluster), "k2", policy) => panic!("it was too fast to be killed: {ended:?}"),
    }
    replaced(on_network_disks(&cluster), "k2", policy).await.unwrap();
    let second = cluster.node("k3").await.keeper_id.unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, second]);
    assert!(second > first);
    assert_eq!(cluster.nodes().await.iter().filter(|n| n.name == "k3").count(), 1, "one machine");
    assert_eq!(cluster.shell("s1r1", KEEPERS).await, "k3 s1r1 s1r2 s1r3");

    // Asked once more, it has nothing to do.
    let cx = on_network_disks(&cluster);
    let again = replace::preview(&cx, "k2", policy, &setup()).await.unwrap();
    for step in &again.plan.steps {
        assert_eq!(step.state(&cx).await.unwrap(), StepState::Done, "{}", step.title());
    }
    timeout(Duration::from_secs(300), replaced(cx, "k2", policy)).await.unwrap().unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, second]);
}
