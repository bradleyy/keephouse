//! `kh node replace` on real machines, while clients read and write all the time and the operation is
//! killed in every step.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;
#[path = "replace/killer.rs"]
mod killer;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use common::{Docker, MIDDLE, NEWEST, OLDEST};
use futures_util::future::join_all;
use keephouse_bootstrap::NodeSpec;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::event::Event;
use keephouse_core::guard::{RemovalPermit, RemovalPolicy};
use keephouse_core::keeper::MemberRole;
use keephouse_core::plan::{OpCx, Step, StepState};
use keephouse_core::sql::Sql;
use keephouse_core::{ClusterName, DiskKind, Error, Node, NodeId, NodeState, Refusal, Result, Role, Topology, tags};
use keephouse_ops::begin::{MigrationLock, OperationId, begin};
use keephouse_ops::observe::Service;
use keephouse_ops::replace::{self, Setup};
use keephouse_ops::steps::{AddKeeper, Launch, Mark, MoveName, StartService, UpdateClusterLists, WaitBoot};
use killer::Killer;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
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
        if node.state == NodeState::Stopped && !docker(&paused).await.is_empty() {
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

/// `common` configures the machines and does not run this. It is made all the same, because that checks it.
fn setup() -> Setup<'static> {
    Setup {
        user_data: &NodeSpec::user_data,
        settings: NewNodes {
            interserver_password: "/kh/interserver".into(),
            cluster_secret: "/kh/cluster".into(),
            sql_objects: SqlObjects::InKeeper,
            metrics: false,
        },
    }
}

fn killer(cluster: &Docker, cx: fn(&Docker) -> OpCx, node: &str) -> Killer<'static> {
    let cluster = cluster.clone();
    Killer::new(move || cx(&cluster), setup(), node)
}

struct Idle;

#[async_trait]
impl MigrationLock for Idle {
    async fn holder(&self, _: &dyn Sql, _: &[Node]) -> Result<Option<String>> {
        Ok(None)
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

fn rules(result: Result<()>) -> Vec<String> {
    match result {
        Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) => {
            eprintln!("refused: {refusals:#?}");
            refusals.into_iter().map(|r| r.rule).collect()
        }
        other => panic!("it should have been refused, and gave {other:?}"),
    }
}

/// Parts that were merged go after 30 seconds and not after 8 minutes. These clients make some in every second,
/// and the servers have little memory for the lists of them.
async fn with_tables(cluster: &Docker) {
    for statement in [
        "CREATE DATABASE app ON CLUSTER sim",
        "CREATE TABLE app.events ON CLUSTER sim (id UInt64, what String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/events', '{replica}') ORDER BY id
            SETTINGS old_parts_lifetime = 30",
        "CREATE TABLE app.all ON CLUSTER sim AS app.events ENGINE = Distributed(sim, app, events, id)",
        "CREATE TABLE app.per_kind ON CLUSTER sim (what String, n UInt64)
            ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/per_kind', '{replica}') ORDER BY what
            SETTINGS old_parts_lifetime = 30",
        "CREATE MATERIALIZED VIEW app.counted ON CLUSTER sim TO app.per_kind
            AS SELECT what, count() AS n FROM app.events GROUP BY what",
        "CREATE DATABASE rep ON CLUSTER sim ENGINE = Replicated('/clickhouse/databases/rep', '{shard}', '{replica}')",
    ] {
        cluster.sql("s1r1", statement).await;
    }
    cluster.sql("s1r1", "CREATE TABLE rep.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id").await;
    cluster.sql("s1r1", "INSERT INTO rep.t SELECT number FROM numbers(7)").await;
    cluster.sql("s1r1", "INSERT INTO app.events SELECT number, 'before' FROM numbers(30)").await;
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

/// Inserts ten rows at a time through a random server that gets traffic, in one of the ways in `kinds`:
/// into the table, into the distributed one, and as an asynchronous insert that nobody waits for. An
/// insert that fails is not tried again, because it may have arrived.
const WRITER: &str = r#"
w=$1; shift; kinds=("$@"); n=0
while [ ! -e /tmp/client/stop ]; do
  mapfile -t hosts </tmp/client/traffic
  host=${hosts[RANDOM % ${#hosts[@]}]}
  first=$((w * 100000000 + n * 10)); kind=${kinds[n % ${#kinds[@]}]}; n=$((n + 1))
  into=app.events; settings=
  case $kind in
    distributed) into=app.all ;;
    async) settings='&async_insert=1&wait_for_async_insert=0' ;;
  esac
  url="http://$host:8123/?query=INSERT+INTO+$into+FORMAT+TSV$settings"
  if answer=$(for id in $(seq $first $((first + 9))); do printf '%s\t%s\n' $id $kind; done |
      curl -sS --max-time 30 --fail-with-body --data-binary @- "$url" 2>&1); then
    echo "$first $kind $host" >>/tmp/client/written
  else
    echo "$host $kind $answer" | tr '\n' ' ' | sed 's/ $/\n/' >>/tmp/client/failed-writes
  fi
  sleep 0.3
done"#;

/// Every server that gets traffic has to have the rows that were there from the start.
const READER: &str = r#"
while [ ! -e /tmp/client/stop ]; do
  mapfile -t hosts </tmp/client/traffic
  host=${hosts[RANDOM % ${#hosts[@]}]}
  for table in events all; do
    sql="SELECT count() FROM app.$table WHERE id < 1000"
    answer=$(curl -sS --max-time 30 --fail-with-body --data-binary "$sql" "http://$host:8123/" 2>&1); code=$?
    if [ "$code/$answer" = 0/30 ]; then echo $host >>/tmp/client/reads
    else echo "$host $table $code $answer" | tr '\n' ' ' | sed 's/ $/\n/' >>/tmp/client/failed-reads; fi
  done
  sleep 0.1
done"#;

const KINDS: &str = "plain distributed async";
/// What a server holds in its memory is lost when its machine dies, also when it had said yes.
const DURABLE_KINDS: &str = "plain distributed";

/// Clients that do not know what goes on. They run on a server that stays, and use the servers that the
/// load balancer gives them.
struct Clients {
    cluster: Docker,
    on: &'static str,
    kinds: &'static str,
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Clients {
    async fn start(cluster: &Docker, on: &'static str, kinds: &'static str) -> Self {
        let mut clients = Self { cluster: cluster.clone(), on, kinds, stop: Arc::default(), tasks: vec![] };
        cluster.shell(on, "rm -rf /tmp/client; mkdir /tmp/client").await;
        let mut known = in_traffic(cluster).await;
        cluster.shell(on, &format!("echo '{known}' >/tmp/client/traffic")).await;
        let (balancer, stop) = (cluster.clone(), clients.stop.clone());
        clients.tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let now = in_traffic(&balancer).await;
                if now != known {
                    let write = format!("echo '{now}' >/tmp/client/new; mv /tmp/client/new /tmp/client/traffic");
                    balancer.shell(on, &write).await;
                    known = now;
                }
                sleep(Duration::from_millis(300)).await;
            }
        }));
        let writers = [1, 2, 3].map(|w| format!("set -- {w} {kinds}\n{WRITER}"));
        for script in writers.into_iter().chain([READER.to_owned(), READER.to_owned()]) {
            let cluster = cluster.clone();
            clients.tasks.push(tokio::spawn(async move { drop(cluster.shell(on, &script).await) }));
        }
        clients
    }

    async fn lines(&self, file: &str) -> Vec<String> {
        let text = self.cluster.shell(self.on, &format!("cat /tmp/client/{file} 2>/dev/null")).await;
        text.lines().map(ToOwned::to_owned).collect()
    }

    /// Stop, and check that every row of an insert that was answered is there, once, on every replica.
    /// Gives the servers that were read from.
    async fn check(self) -> BTreeSet<String> {
        self.check_but(&[]).await
    }

    /// Clients may also get these errors.
    async fn check_but(mut self, expected: &[&str]) -> BTreeSet<String> {
        self.stop.store(true, Ordering::Relaxed);
        self.cluster.shell(self.on, "touch /tmp/client/stop").await;
        for task in std::mem::take(&mut self.tasks) {
            task.await.unwrap();
        }
        let (written, failed_writes) = (self.lines("written").await, self.lines("failed-writes").await);
        let (reads, failed_reads) = (self.lines("reads").await, self.lines("failed-reads").await);
        eprintln!(
            "{} inserts answered, {} not; {} reads answered, {} not",
            written.len(),
            failed_writes.len(),
            reads.len(),
            failed_reads.len()
        );
        for failed in failed_writes.iter().chain(&failed_reads) {
            eprintln!("failed: {}", failed.chars().take(300).collect::<String>());
        }
        let rows = whole_blocks(&self.cluster).await;
        let first = |line: &str| line.split(' ').next().unwrap().parse::<u64>().unwrap() / 10;
        let lost: Vec<_> = written.iter().filter(|line| rows.get(&first(line)) != Some(&(10, 10))).collect();
        assert!(lost.is_empty(), "{} of {} answered inserts are not there once: {lost:?}", lost.len(), written.len());
        assert!(written.len() > 100 && reads.len() > 100, "{} inserts and {} reads", written.len(), reads.len());
        // Every kind of insert has to arrive, or its rows prove nothing.
        for kind in self.kinds.split(' ') {
            let answered = written.iter().filter(|line| line.split(' ').nth(1) == Some(kind)).count();
            assert!(answered > 20, "only {answered} inserts of the kind `{kind}` were answered");
        }
        for failed in failed_writes.iter().chain(&failed_reads) {
            // The list of the load balancer is up to a second old, so a client may knock at a closed door.
            let refused = ["Failed to connect", "Couldn't connect", "Could not resolve", "timed out", "reset by peer"];
            let is_expected = refused.iter().chain(expected).any(|why| failed.contains(why));
            assert!(is_expected, "a client got another error: {failed}");
        }
        reads.into_iter().collect()
    }
}

/// How many rows and how many different ones each block of ten ids has. All replicas have to agree.
async fn whole_blocks(cluster: &Docker) -> BTreeMap<u64, (u64, u64)> {
    let nodes = cluster.nodes().await;
    let servers: Vec<_> = nodes.iter().filter(|n| n.has_role(Role::Server) && n.state == NodeState::Running).collect();
    for node in &servers {
        for flush in ["SYSTEM FLUSH ASYNC INSERT QUEUE", "SYSTEM FLUSH DISTRIBUTED app.all"] {
            cluster.try_sql(node, flush).await.unwrap();
        }
    }
    let mut seen = BTreeMap::new();
    for node in &servers {
        cluster.try_sql(node, "SYSTEM SYNC REPLICA app.events").await.unwrap();
        let sql = "SELECT intDiv(id, 10) AS block, count(), uniqExact(id) FROM app.events WHERE id >= 1000 \
                   GROUP BY block ORDER BY block FORMAT TSV";
        seen.insert(node.name.clone(), cluster.try_sql(node, sql).await.unwrap());
        let sql = "SELECT count() FROM app.events WHERE id < 1000";
        assert_eq!(cluster.try_sql(node, sql).await.unwrap(), "30", "{}", node.name);
        assert_eq!(cluster.try_sql(node, "SELECT count() FROM rep.t").await.unwrap(), "7", "{}", node.name);
    }
    let answers: BTreeSet<_> = seen.values().collect();
    assert_eq!(answers.len(), 1, "the replicas {:?} have different rows", seen.keys());
    let block = |line: &str| {
        let numbers: Vec<u64> = line.split('\t').map(|n| n.parse().unwrap()).collect();
        (numbers[0], (numbers[1], numbers[2]))
    };
    answers.first().unwrap().lines().map(block).collect()
}

async fn in_traffic(cluster: &Docker) -> String {
    let mut hosts = Vec::new();
    for node in cluster.nodes().await.into_iter().filter(|n| n.has_role(Role::Server)) {
        if cluster.traffic(&node.id).await.is_ok_and(|traffic| traffic.serves()) {
            hosts.push(node.host);
        }
    }
    hosts.join("\n")
}

const HOSTS: &str = "SELECT arrayStringConcat(arraySort(groupArray(host_name)), ' ') FROM system.clusters \
                     WHERE cluster = 'sim'";
const KEEPERS: &str = "grep -o '<host>[^<]*</host><port>9181' \
                       /etc/clickhouse-server/config.d/zz-keephouse-cluster.xml | sed 's/<host>//; s/<.*//' | sort | \
                       tr '\\n' ' '";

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

/// The node keeps its name and its disk, and gets another machine. It leads Keeper.
async fn a_disk_moves(version: &str) {
    let cluster = Docker::start("move", version, 1, 3).await;
    with_tables(&cluster).await;
    let old = cluster.node("s1r1").await;
    leads_keeper(&cluster, &old).await;
    let uuid = cluster.sql("s1r1", "SELECT serverUUID()").await;
    let clients = Clients::start(&cluster, "s1r2", KINDS).await;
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

    let mut killer = killer(&cluster, Docker::op_cx, "s1r1");
    rows_wait(&cluster, &mut killer).await;
    // The new machine has no disk yet.
    let new = cluster.clone();
    killer.after("mark-retiring", async move { drop(new.shell("s1r1", STARTS_SLOWLY).await) });
    killer.after("start-clickhouse-server", soon(has_loaded(cluster.clone(), "s1r1")));
    // While no ClickHouse runs under that name, its peers get rows that they do not send it at first.
    let peers = cluster.clone();
    killer.after("remove-keeper", async move {
        let insert = "INSERT INTO app.later SETTINGS insert_quorum = 2 SELECT number + 10 FROM numbers(10)";
        peers.sql("s1r2", insert).await;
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
    killer.run().await.unwrap();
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
    assert_nothing_waits(&cluster, &["s1r1", "s1r2", "s1r3"], 20).await;
    assert_eq!(cluster.shell("s1r1", STARTS).await, "1", "its start was interrupted");
    assert_whole(&cluster, "s1r1 s1r2 s1r3").await;
    sleep(Duration::from_secs(5)).await;
    let used = clients.check().await;
    assert_eq!(used, ["s1r1", "s1r2", "s1r3"].map(ToOwned::to_owned).into());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_disk_moves_under_load_on_the_oldest_version() {
    a_disk_moves(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_disk_moves_under_load() {
    a_disk_moves(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_disk_moves_under_load_on_the_newest_version() {
    a_disk_moves(NEWEST).await;
}

/// The new machine is lost right after it has got the disk and joined Keeper. The disk outlives it.
async fn a_new_machine_is_lost(version: &str) {
    let cluster = Docker::start("twice", version, 1, 3).await;
    with_tables(&cluster).await;
    let clients = Clients::start(&cluster, "s1r2", KINDS).await;
    let old = cluster.node("s1r1").await;
    let mut killer = killer(&cluster, on_network_disks, "s1r1");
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
            ended = killer.patiently(events) => panic!("nothing was lost: {ended:?}"),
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
    killer.run().await.unwrap();
    killer.assert_killed_inside(&["start-clickhouse-server"]);
    killer.assert_killed_in(&["launch", "remove-keeper", "move-disk", "add-keeper", "join-traffic", "terminate"]);
    let second = cluster.node("s1r1").await;
    assert!(second.id != old.id && second.id != first.id);
    assert_ne!(second.keeper_id, first.keeper_id);
    assert_eq!(cluster.shell("s1r1", STARTS).await, "1", "two runs began to start it");
    assert_whole(&cluster, "s1r1 s1r2 s1r3").await;
    sleep(Duration::from_secs(5)).await;
    clients.check().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_disk_moves_on_when_the_new_machine_is_lost_on_the_oldest_version() {
    a_new_machine_is_lost(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_disk_moves_on_when_the_new_machine_is_lost() {
    a_new_machine_is_lost(MIDDLE).await;
}

/// A machine that hangs is switched off, and its disk moves with all that was on it.
async fn a_machine_hangs(version: &str) {
    let cluster = Docker::start("hang", version, 1, 3).await;
    with_tables(&cluster).await;
    let clients = Clients::start(&cluster, "s1r2", DURABLE_KINDS).await;
    // Rows that no other replica has when the machine stops answering.
    for peer in ["s1r2", "s1r3"] {
        cluster.sql(peer, "SYSTEM STOP FETCHES app.events").await;
    }
    sleep(Duration::from_secs(5)).await;
    let old = cluster.node("s1r1").await;
    docker(&["pause", old.id.as_str()]).await;
    // The health check of the load balancer.
    cluster.detach_traffic(&old.id, Duration::ZERO).await.unwrap();
    for peer in ["s1r2", "s1r3"] {
        cluster.sql(peer, "SYSTEM START FETCHES app.events").await;
    }
    cluster.eventually("s1r2", "SELECT max(active_replicas) FROM system.replicas", "2").await;

    let mut killer = killer(&cluster, on_network_disks, "s1r1");
    // The peers wait for the parts that only the disk has.
    killer.policy.max_peer_delay_secs = 24 * 3600;
    killer.run().await.unwrap();
    killer.assert_killed_in(&["launch", "remove-keeper", "power-off", "move-disk", "move-name", "terminate"]);
    assert_ne!(cluster.node("s1r1").await.id, old.id);
    assert_whole(&cluster, "s1r1 s1r2 s1r3").await;
    sleep(Duration::from_secs(5)).await;
    // A query that another server had passed on to the machine waits there, and ends when that is switched off.
    clients.check_but(&["Received from s1r1:9000. DB::Exception: Server shutdown is called"]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_that_hangs_is_replaced_under_load_on_the_oldest_version() {
    a_machine_hangs(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_that_hangs_is_replaced_under_load() {
    a_machine_hangs(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_that_hangs_is_replaced_under_load_on_the_newest_version() {
    a_machine_hangs(NEWEST).await;
}

async fn docker(args: &[&str]) -> String {
    let output = tokio::process::Command::new("docker").args(args).output().await.unwrap();
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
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
    with_tables(&cluster).await;
    // The gate waits for minutes. A server that misses 1000 log entries meanwhile is copied afresh when it comes back,
    // and sets its own parts aside. The command then refuses to destroy them, which is right, and not what this is about.
    for table in ["app.events", "app.per_kind"] {
        let keep = format!("ALTER TABLE {table} ON CLUSTER sim MODIFY SETTING max_replicated_logs_to_keep = 1000000");
        cluster.sql("s1r1", &keep).await;
    }
    leads_keeper(&cluster, &cluster.node("s1r1").await).await;
    let clients = Clients::start(&cluster, "s1r2", KINDS).await;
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

    let mut killer = killer(&cluster, on_local_disks, "s1r1");
    rows_wait(&cluster, &mut killer).await;
    let refused = killer.run().await;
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
    killer.run().await.unwrap();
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
    let used = clients.check().await;
    assert_eq!(used, ["s1r1", "s1r2", "s1r3", "s1r4"].map(ToOwned::to_owned).into());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_new_replica_takes_over_under_load_on_the_oldest_version() {
    a_new_replica_takes_over(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_new_replica_takes_over_under_load() {
    a_new_replica_takes_over(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_new_replica_takes_over_under_load_on_the_newest_version() {
    a_new_replica_takes_over(NEWEST).await;
}

/// The machine and its disk are gone. A part that only it had needs the operator's word.
async fn a_lost_replica(version: &str) {
    let cluster = Docker::start("lost", version, 1, 3).await;
    with_tables(&cluster).await;
    let clients = Clients::start(&cluster, "s1r2", DURABLE_KINDS).await;
    let old = cluster.node("s1r1").await;
    // So that no insert is answered by a machine that is about to vanish with it.
    cluster.detach_traffic(&old.id, Duration::ZERO).await.unwrap();
    sleep(Duration::from_secs(4)).await;
    cluster.sql("s1r1", "SYSTEM SYNC REPLICA app.events").await;
    for peer in ["s1r2", "s1r3"] {
        cluster.sql(peer, "SYSTEM SYNC REPLICA app.events").await;
        cluster.sql(peer, "SYSTEM STOP FETCHES app.per_kind").await;
    }
    // Into a table that no client uses, so that this part stays one of its own.
    cluster.sql("s1r1", "INSERT INTO app.per_kind VALUES ('only here', 1)").await;
    cluster.lose("s1r1").await;
    for peer in ["s1r2", "s1r3"] {
        cluster.sql(peer, "SYSTEM START FETCHES app.per_kind").await;
    }
    cluster.eventually("s1r2", "SELECT max(active_replicas) FROM system.replicas", "2").await;

    let mut killer = killer(&cluster, on_local_disks, "s1r1");
    let refused = rules(killer.run().await);
    assert!(refused.contains(&"parts-peers-need".to_owned()), "{refused:?}");
    assert_eq!(cluster.nodes().await.len(), 3, "nothing was launched");

    killer.policy.accept_lost_parts = 1;
    killer.run().await.unwrap();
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
    clients.check().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_lost_replica_is_built_again_under_load_on_the_oldest_version() {
    a_lost_replica(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_lost_replica_is_built_again_under_load() {
    a_lost_replica(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_lost_replica_is_built_again_under_load_on_the_newest_version() {
    a_lost_replica(NEWEST).await;
}

/// The operator gives up a machine that does not answer, and it comes back while the new one is made. Clients
/// write to it at once. All that they were told is written has to reach the others before it goes.
async fn a_server_comes_back(version: &str) {
    let cluster = Docker::start("back", version, 1, 3).await;
    with_tables(&cluster).await;
    let clients = Clients::start(&cluster, "s1r2", KINDS).await;
    sleep(Duration::from_secs(5)).await;
    let old = cluster.node("s1r1").await;
    docker(&["pause", old.id.as_str()]).await;
    // The load balancer notices that it hangs, and later that it does not.
    cluster.detach_traffic(&old.id, Duration::ZERO).await.unwrap();
    cluster.eventually("s1r2", "SELECT max(active_replicas) FROM system.replicas", "2").await;

    let mut killer = killer(&cluster, on_local_disks, "s1r1");
    // It has taken rows until the last moment, so the peers may wait for a part that only it has.
    killer.policy.accept_unknown_parts = true;
    killer.policy.accept_lost_parts = 1000;
    let (events, mut seen) = mpsc::unbounded_channel();
    let comes_back = async {
        while let Some(event) = seen.recv().await {
            if matches!(event, Event::StepFinished { step, .. } if step == "add-keeper:s1r4") {
                docker(&["unpause", old.id.as_str()]).await;
                cluster.attach_traffic(&old.id, Duration::ZERO).await.unwrap();
                eprintln!("---- s1r1 is back ----");
            }
        }
    };
    let (refused, ()) = tokio::join!(killer.once(events), comes_back);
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
    killer.policy = RemovalPolicy::default();
    killer.run().await.unwrap();
    assert!(!watcher.is_finished(), "{:?}", watcher.await);
    watcher.abort();
    killer.assert_killed_in(&["copy-schema", "join-traffic", "leave-traffic", "stop-clickhouse-server", "terminate"]);
    assert_whole(&cluster, "s1r2 s1r3 s1r4").await;
    sleep(Duration::from_secs(5)).await;
    let used = clients.check().await;
    assert_eq!(used, ["s1r1", "s1r2", "s1r3", "s1r4"].map(ToOwned::to_owned).into());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_server_that_comes_back_hands_over_on_the_oldest_version() {
    a_server_comes_back(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_server_that_comes_back_hands_over() {
    a_server_comes_back(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_server_that_comes_back_hands_over_on_the_newest_version() {
    a_server_comes_back(NEWEST).await;
}

/// Nobody can say whether a server wrote everything out when its log is too quiet, or when systemd had to kill
/// it. The first shows before anything is touched. After the second it goes back to its clients.
async fn nobody_can_judge(version: &str) {
    let cluster = Docker::start("judge", version, 1, 3).await;
    with_tables(&cluster).await;
    let clients = Clients::start(&cluster, "s1r2", DURABLE_KINDS).await;
    let level = async |from: &str, to: &str| {
        // The server looks at its configuration every two seconds.
        let file = "/etc/clickhouse-server/config.d/server.xml";
        cluster.shell("s1r1", &format!("sed -i 's/<level>{from}</<level>{to}</' {file}")).await;
        let look = "clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml --key logger.level";
        assert_eq!(cluster.shell("s1r1", look).await, to);
        sleep(Duration::from_secs(5)).await;
    };
    let mut killer = killer(&cluster, on_local_disks, "s1r1");
    let run = async |killer: &Killer<'_>| killer.once(mpsc::unbounded_channel().0).await;

    level("debug", "warning").await;
    assert_eq!(rules(run(&killer).await), ["log-too-quiet"]);
    assert_eq!(cluster.nodes().await.len(), 3, "nothing was launched");

    level("warning", "information").await;
    let cut = "mkdir -p /run/systemd/system/clickhouse-server.service.d
               printf '[Service]\nKillSignal=SIGKILL\n' >/run/systemd/system/clickhouse-server.service.d/cut.conf
               systemctl daemon-reload";
    cluster.shell("s1r1", cut).await;
    let refused = run(&killer).await;
    let reason = format!("{:?}", refused.as_ref().unwrap_err());
    assert_eq!(rules(refused), ["unseen-end"]);
    assert!(reason.contains("s1r1 is back in service"), "{reason}");
    assert!(cluster.traffic(&cluster.node("s1r1").await.id).await.unwrap().serves());
    assert!(cluster.keeper_ids().await.contains(&1), "nothing was taken apart");

    cluster.shell("s1r1", "rm -r /run/systemd/system/clickhouse-server.service.d; systemctl daemon-reload").await;
    killer.run().await.unwrap();
    assert_whole(&cluster, "s1r2 s1r3 s1r4").await;
    sleep(Duration::from_secs(5)).await;
    clients.check().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_stop_that_nobody_can_judge_changes_nothing_on_the_oldest_version() {
    nobody_can_judge(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_stop_that_nobody_can_judge_changes_nothing() {
    nobody_can_judge(MIDDLE).await;
}

/// A node with only Keeper is replaced while it lives, and the new one when it is dead. With the lock, as
/// `kh` runs it: a run that is killed keeps the lock, and the next one finds the operation in it.
async fn keeper_nodes(version: &str) {
    let cluster = Docker::start("keeper", version, 1, 3).await;
    with_tables(&cluster).await;
    let by_hand = OperationId::new("test", "k1").unwrap();
    // A launch at EC2 leaves out the shard and the replica of the model for a node without a server. The one
    // here copies them, and two machines would claim to be s1r1.
    let roles = [(tags::ROLES, "keeper"), (tags::KEEPER_ID, "4"), (tags::HOST, "k1")];
    let request = LaunchRequest {
        like: cluster.node("s1r1").await.id,
        name: "k1".into(),
        tags: roles.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: String::new(),
    };
    let launch = Launch::new(request, None, &by_hand);
    let new = launch.target();
    let steps: Vec<Box<dyn Step>> = vec![
        Box::new(launch),
        Box::new(MoveName::new("k1", new.clone())),
        Box::new(WaitBoot::new(new.clone())),
        Box::new(StartService::new(new.clone(), Service::Keeper)),
        Box::new(AddKeeper::new(new.clone())),
        Box::new(UpdateClusterLists::new()),
        Box::new(Mark::finished(new)),
    ];
    cluster.run(steps).await.unwrap();

    let mut killer = killer(&cluster, on_network_disks, "k1");
    killer.run().await.unwrap();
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

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_nodes_are_replaced_dead_or_alive_on_the_oldest_version() {
    keeper_nodes(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_nodes_are_replaced_dead_or_alive() {
    keeper_nodes(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_nodes_are_replaced_dead_or_alive_on_the_newest_version() {
    keeper_nodes(NEWEST).await;
}
