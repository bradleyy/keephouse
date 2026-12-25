//! `kh node add` and `kh node remove` on real machines, while clients read and write all the time and
//! the operation is killed in every step.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;
#[path = "scale/trouble.rs"]
mod trouble;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use common::{Docker, MIDDLE, NEWEST, OLDEST};
use keephouse_bootstrap::NodeSpec;
use keephouse_core::cloud::{Cloud as _, LaunchRequest};
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{OpCx, Plan, Step};
use keephouse_core::sql::Sql;
use keephouse_core::{Error, Node, NodeId, NodeState, Result, Role, tags};
use keephouse_ops::begin::{MigrationLock, OperationId, begin};
use keephouse_ops::observe::Service;
use keephouse_ops::replace::Setup;
use keephouse_ops::scale::{self, NewRoles, begin_removal};
use keephouse_ops::steps::{AddKeeper, Launch, Mark, MoveName, StartService, UpdateClusterLists, WaitBoot};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::sleep;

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

async fn plan_add(cx: &OpCx, op: &OperationId, roles: &NewRoles) -> Result<Plan> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    scale::add(cx, &topology, op, roles, &setup()).await
}

async fn plan_removal(cx: &OpCx, op: &OperationId, node: &str, policy: RemovalPolicy) -> Result<Plan> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    scale::remove(cx, &topology, op, node, policy).await.map(|removal| removal.plan)
}

struct Watch(mpsc::UnboundedSender<String>);

impl EventSink for Watch {
    fn emit(&self, event: Event) {
        // The clients write down the same clock.
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap();
        eprintln!("{} {event:?}", now.as_secs());
        if let Event::StepStarted { step, .. } = event {
            let _ = self.0.send(step);
        }
    }
}

/// Kill the command once inside every step that it runs, each time a little later, and run it again, with a
/// new plan, until it ends by itself.
async fn with_crashes(cluster: &Docker, plan: impl AsyncFn(&OpCx) -> Result<Plan>) -> Result<()> {
    let mut killed = BTreeSet::new();
    let mut waits = 0;
    loop {
        let (started, mut starts) = mpsc::unbounded_channel();
        let cx = OpCx { events: Arc::new(Watch(started)), ..cluster.op_cx() };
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
            ended = async { plan(&cx).await?.execute(&cx).await } => ended,
        };
        match ended {
            Err(error) if is_passing(&error) && waits < 6 => {
                eprintln!("---- {error} ----");
                waits += 1;
                sleep(Duration::from_secs(2)).await;
            }
            ended => {
                eprintln!("---- killed in {} steps ----", killed.len());
                return ended;
            }
        }
    }
}

/// What an operator answers by waiting a moment and running the command again: the tables of the test have only
/// just been made, and a crowded Docker host can stand still for half a minute, so that no node answers or a
/// look at the cluster takes too long to be relied on.
fn is_passing(error: &Error) -> bool {
    match error {
        Error::Refused(refusals) | Error::Halted { refusals, .. } => {
            let passes = ["stale-observation", "ddl-running"];
            let is_slow = |why: &str| why.contains("no answer within") || why.contains("waiting for Keeper");
            refusals.iter().all(|r| passes.contains(&r.rule.as_str()) || is_slow(&r.reason))
        }
        _ => false,
    }
}

fn rules(result: Result<()>) -> Vec<String> {
    match result {
        Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) => {
            eprintln!("refused: {refusals:#?}");
            let mut rules: Vec<_> = refusals.into_iter().map(|r| r.rule).collect();
            // One for each server that says the same.
            rules.dedup();
            rules
        }
        other => panic!("it should have been refused, and gave {other:?}"),
    }
}

/// Rows with ids below 1000: 30 in each shard.
async fn with_tables(cluster: &Docker, shards: u32) {
    for statement in [
        "CREATE DATABASE app ON CLUSTER sim",
        "CREATE TABLE app.events ON CLUSTER sim (id UInt64, what String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/events', '{replica}') ORDER BY id",
        "CREATE TABLE app.all ON CLUSTER sim AS app.events ENGINE = Distributed(sim, app, events, id)",
        "CREATE TABLE app.per_kind ON CLUSTER sim (what String, n UInt64)
            ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/per_kind', '{replica}') ORDER BY what",
        "CREATE MATERIALIZED VIEW app.counted ON CLUSTER sim TO app.per_kind
            AS SELECT what, count() AS n FROM app.events GROUP BY what",
        "CREATE DATABASE rep ON CLUSTER sim ENGINE = Replicated('/clickhouse/databases/rep', '{shard}', '{replica}')",
    ] {
        cluster.sql("s1r1", statement).await;
    }
    cluster.sql("s1r1", "CREATE TABLE rep.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id").await;
    for shard in 1..=shards {
        for from in [0, 10, 20] {
            let insert = format!("INSERT INTO app.events SELECT number + {from}, 'before' FROM numbers(10)");
            cluster.sql(&format!("s{shard}r1"), &insert).await;
        }
    }
    // Else a server that a test switches off may have rows that nobody else has yet.
    for table in ["app.events", "app.per_kind"] {
        cluster.sql("s1r1", &format!("SYSTEM SYNC REPLICA ON CLUSTER sim {table}")).await;
    }
}

/// Inserts ten rows at a time through a random server that gets traffic: into the table itself, into the
/// distributed one, and as an asynchronous insert that nobody waits for. An insert that fails is not tried
/// again, because it may have arrived.
const WRITER: &str = r#"
w=$1; n=0
while [ ! -e /tmp/client/stop ]; do
  mapfile -t hosts </tmp/client/traffic
  host=${hosts[RANDOM % ${#hosts[@]}]}
  first=$((w * 100000000 + n * 10)); n=$((n + 1))
  table=app.events settings='' kind=plain
  case $((n % 3)) in
    1) table=app.all kind=distributed ;;
    2) settings='&async_insert=1&wait_for_async_insert=0' kind=async ;;
  esac
  began=$(date +%s)
  url="http://$host:8123/?query=INSERT+INTO+$table+FORMAT+TSV$settings"
  if answer=$(for id in $(seq $first $((first + 9))); do printf '%s\t%s\n' $id $kind; done |
      curl -sS --max-time 30 --fail-with-body --data-binary @- "$url" 2>&1); then
    echo "$first $kind $host" >>/tmp/client/written
  else
    echo "$began $host $kind $answer" | tr '\n' ' ' | sed 's/ $/\n/' >>/tmp/client/failed-writes
  fi
  took=$(($(date +%s) - began))
  [ $took -lt 5 ] || echo "$began $host $kind took $took s" >>/tmp/client/slow-writes
  sleep 0.3
done"#;

/// Every server that gets traffic has to have the rows that were there from the start.
const READER: &str = r#"
shards=$1
while [ ! -e /tmp/client/stop ]; do
  mapfile -t hosts </tmp/client/traffic
  host=${hosts[RANDOM % ${#hosts[@]}]}
  for table in events:30 all:$((shards * 30)); do
    sql="SELECT count() FROM app.${table%:*} WHERE id < 1000"
    began=$(date +%s)
    answer=$(curl -sS --max-time 30 --fail-with-body --data-binary "$sql" "http://$host:8123/" 2>&1); code=$?
    if [ "$code/$answer" = "0/${table#*:}" ]; then echo $host >>/tmp/client/reads
    else echo "$began $host $table $code $answer" | tr '\n' ' ' | sed 's/ $/\n/' >>/tmp/client/failed-reads; fi
  done
  sleep 0.1
done"#;

/// When the load balancer changed its list, and what is in it since then.
const NOTE_LIST: &str = r#"echo "$(date +%s) $(tr '\n' ' ' </tmp/client/traffic)" >>/tmp/client/lists"#;

/// Clients that do not know what goes on. They run on a server that stays, and use the servers that the
/// load balancer gives them.
struct Clients {
    cluster: Docker,
    on: &'static str,
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Clients {
    async fn start(cluster: &Docker, on: &'static str, shards: u32) -> Self {
        let mut clients = Self { cluster: cluster.clone(), on, stop: Arc::default(), tasks: vec![] };
        cluster.shell(on, "rm -rf /tmp/client; mkdir /tmp/client").await;
        let mut known = in_traffic(cluster).await;
        cluster.shell(on, &format!("echo '{known}' >/tmp/client/traffic\n{NOTE_LIST}")).await;
        let (balancer, stop) = (cluster.clone(), clients.stop.clone());
        clients.tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let now = in_traffic(&balancer).await;
                if now != known {
                    let write =
                        format!("echo '{now}' >/tmp/client/new; mv /tmp/client/new /tmp/client/traffic\n{NOTE_LIST}");
                    balancer.shell(on, &write).await;
                    known = now;
                }
                sleep(Duration::from_millis(300)).await;
            }
        }));
        let scripts = [(WRITER, 1), (WRITER, 2), (WRITER, 3), (READER, shards), (READER, shards)];
        for (script, argument) in scripts {
            let script = format!("set -- {argument}\n{script}");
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
    async fn check(self, shards: u32) -> Vec<String> {
        self.stop.store(true, Ordering::Relaxed);
        self.cluster.shell(self.on, "touch /tmp/client/stop").await;
        let mut this = self;
        for task in std::mem::take(&mut this.tasks) {
            task.await.unwrap();
        }
        let written = this.lines("written").await;
        let (reads, failed_reads) = (this.lines("reads").await, this.lines("failed-reads").await);
        let failed_writes = this.lines("failed-writes").await;
        eprintln!(
            "{} inserts answered, {} not; {} reads answered, {} not",
            written.len(),
            failed_writes.len(),
            reads.len(),
            failed_reads.len()
        );
        for slow in this.lines("slow-writes").await {
            eprintln!("slow: {slow}");
        }
        for failed in failed_writes.iter().chain(&failed_reads) {
            eprintln!("failed: {}", failed.chars().take(300).collect::<String>());
        }

        let nodes = this.cluster.nodes().await;
        let servers: Vec<_> =
            nodes.iter().filter(|n| n.has_role(Role::Server) && n.state == NodeState::Running).collect();
        for node in &servers {
            for flush in ["SYSTEM FLUSH ASYNC INSERT QUEUE", "SYSTEM FLUSH DISTRIBUTED app.all"] {
                this.cluster.try_sql(node, flush).await.unwrap();
            }
        }
        for node in &servers {
            this.cluster.try_sql(node, "SYSTEM SYNC REPLICA app.events").await.unwrap();
        }
        let mut rows: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
        for shard in 1..=shards {
            let mut seen = BTreeSet::new();
            for node in servers.iter().filter(|n| n.shard == Some(shard.to_string())) {
                let sql = "SELECT intDiv(id, 10) AS block, count(), uniqExact(id) FROM app.events WHERE id >= 1000 \
                           GROUP BY block ORDER BY block FORMAT TSV";
                seen.insert(this.cluster.try_sql(node, sql).await.unwrap());
            }
            assert_eq!(seen.len(), 1, "the replicas of shard {shard} have different rows");
            for line in seen.pop_first().unwrap().lines() {
                let numbers: Vec<u64> = line.split('\t').map(|n| n.parse().unwrap()).collect();
                let block = rows.entry(numbers[0]).or_default();
                *block = (block.0 + numbers[1], block.1 + numbers[2]);
            }
        }
        let is_whole = |line: &&String| {
            let first: u64 = line.split(' ').next().unwrap().parse().unwrap();
            rows.get(&(first / 10)) == Some(&(10, 10))
        };
        let lost: Vec<_> = written.iter().filter(|line| !is_whole(line)).collect();
        assert!(lost.is_empty(), "{} of {} answered inserts are not there once: {lost:?}", lost.len(), written.len());
        for kind in ["plain", "distributed", "async"] {
            let count = written.iter().filter(|line| line.contains(kind)).count();
            assert!(count > 20, "only {count} {kind} inserts were tried");
        }
        assert!(reads.len() > 100, "only {} reads", reads.len());
        let mut servers_used: Vec<_> = reads;
        // The clients hear of a server that leaves a moment later, and may knock at a closed door until then.
        // Anything else is a failure that the operation has caused.
        let lists = this.lines("lists").await;
        for failed in failed_reads.iter().chain(&failed_writes) {
            assert!(is_closed_door(failed, &lists), "a client got an error: {failed}\n{lists:#?}");
        }
        let (asked, failed) = (written.len() + servers_used.len(), failed_reads.len() + failed_writes.len());
        assert!(failed * 100 <= asked, "{failed} of {asked} requests failed");
        servers_used.sort();
        servers_used.dedup();
        servers_used
    }
}

/// Whether a server refused the connection right before the list of the load balancer went on without it.
/// `failed` begins with the time and the host, a line of `lists` with the time.
fn is_closed_door(failed: &str, lists: &[String]) -> bool {
    let is_refused = failed.contains("Failed to connect") || failed.contains("Couldn't connect");
    let mut words = failed.split(' ');
    let (at, host): (u64, &str) = (words.next().unwrap().parse().unwrap(), words.next().unwrap());
    let left = lists.iter().map(|line| line.split_once(' ').unwrap()).find_map(|(changed, hosts)| {
        let changed: u64 = changed.parse().unwrap();
        // The request may have begun with the old list in its hands.
        (changed + 2 >= at && !hosts.split(' ').any(|listed| listed == host)).then_some(changed)
    });
    is_refused && left.is_some_and(|left| left <= at + 10)
}

#[test]
fn only_a_door_that_has_just_closed_is_an_excuse() {
    let lists = ["100 s1r1 s1r2 ", "200 s1r2 ", "300 s1r1 s1r2 "].map(ToOwned::to_owned);
    let refused = |at: u64, host: &str| format!("{at} {host} plain curl: (7) Failed to connect to {host} port 8123");
    for at in [191, 200, 202] {
        assert!(is_closed_door(&refused(at, "s1r1"), &lists), "{at}");
    }
    for at in [150, 189, 303] {
        assert!(!is_closed_door(&refused(at, "s1r1"), &lists), "{at}");
    }
    assert!(!is_closed_door(&refused(200, "s1r2"), &lists), "it is in every list");
    assert!(!is_closed_door("200 s1r1 plain curl: (28) Operation timed out", &lists));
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

async fn joins_and_leaves(version: &str) {
    let cluster = Docker::start("scale", version, 2, 2).await;
    with_tables(&cluster, 2).await;
    let clients = Clients::start(&cluster, "s1r1", 2).await;

    let (op, roles) = (OperationId::new(scale::ADD, "shard 2").unwrap(), NewRoles::Server { shard: "2".into() });
    // A table that comes while the new node is on its way.
    let late = {
        let cluster = cluster.clone();
        tokio::spawn(async move {
            sleep(Duration::from_secs(12)).await;
            let create = "CREATE TABLE app.late ON CLUSTER sim (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/late', '{replica}') ORDER BY id";
            cluster.sql("s1r2", create).await;
            cluster.sql("s2r1", "INSERT INTO app.late VALUES (1)").await;
        })
    };
    with_crashes(&cluster, async |cx| plan_add(cx, &op, &roles).await).await.unwrap();
    late.await.unwrap();
    assert_eq!(cluster.nodes().await.iter().filter(|n| n.name == "s2r3").count(), 1, "one machine");
    let new = cluster.node("s2r3").await;
    assert_eq!((new.operation.clone(), new.replica.as_deref()), (None, Some("s2r3")));
    for server in ["s1r1", "s1r2", "s2r1", "s2r2", "s2r3"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r1 s1r2 s2r1 s2r2 s2r3", "{server}");
    }
    cluster.eventually("s2r3", "SELECT count() FROM app.late", "1").await;
    cluster.eventually("s2r3", "SELECT count() FROM system.tables WHERE database = 'rep'", "1").await;
    // Long enough for the clients to use it.
    sleep(Duration::from_secs(10)).await;

    let op = OperationId::new(scale::REMOVE, "s2r2").unwrap();
    let policy = RemovalPolicy::default();
    with_crashes(&cluster, async |cx| plan_removal(cx, &op, "s2r2", policy).await).await.unwrap();
    let left = cluster.nodes().await;
    assert!(left.iter().all(|n| n.name != "s2r2" || n.state == NodeState::Terminated));
    for server in ["s1r1", "s1r2", "s2r1", "s2r3"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r1 s1r2 s2r1 s2r3", "{server}");
    }
    let known = "SELECT count() FROM system.replicas WHERE mapContains(replica_is_active, 's2r2')";
    assert_eq!(cluster.sql("s2r1", known).await, "0");
    let known = "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/databases/rep/replicas' ORDER BY name";
    assert_eq!(cluster.sql("s1r2", known).await, "1|s1r1\n1|s1r2\n2|s2r1\n2|s2r3");
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3]);
    // Nobody waits for the node that is gone, and the new one is one of them.
    cluster.sql("s1r1", "CREATE TABLE app.after ON CLUSTER sim (id UInt8) ENGINE = Memory").await;
    assert_eq!(cluster.sql("s2r3", "EXISTS app.after").await, "1");
    sleep(Duration::from_secs(5)).await;
    assert_eq!(clients.check(2).await, ["s1r1", "s1r2", "s2r1", "s2r2", "s2r3"], "every server was used");

    // What is left says no to the next one that would go.
    let op = OperationId::new(scale::REMOVE, "s2r3").unwrap();
    let cx = cluster.op_cx();
    plan_removal(&cx, &op, "s2r1", policy).await.map(|_| ()).unwrap_err();
    plan_removal(&cx, &op, "s2r3", policy).await.unwrap();
    // The same command for a node that is gone already has nothing to do.
    let op = OperationId::new(scale::REMOVE, "s2r2").unwrap();
    plan_removal(&cx, &op, "s2r2", policy).await.unwrap().execute(&cx).await.unwrap();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replica_joins_and_another_leaves_under_load_on_the_oldest_version() {
    joins_and_leaves(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replica_joins_and_another_leaves_under_load() {
    joins_and_leaves(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replica_joins_and_another_leaves_under_load_on_the_newest_version() {
    joins_and_leaves(NEWEST).await;
}

/// The node that goes leads Keeper, and the one that comes takes its place there too.
async fn both_roles(version: &str) {
    let cluster = Docker::start("both", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let cx = cluster.op_cx();
    let policy = RemovalPolicy::default();
    let op = OperationId::new(scale::REMOVE, "s1r1").unwrap();
    let early = plan_removal(&cx, &op, "s1r1", policy).await.map(|_| ());
    assert_eq!(rules(early), ["keeper-spare"]);

    cx.keeper.request_leadership(&cluster.node("s1r1").await).await.unwrap();
    let clients = Clients::start(&cluster, "s1r2", 1).await;
    let roles = NewRoles::Both { shard: "1".into() };
    let add = OperationId::new(scale::ADD, &roles.subject()).unwrap();
    with_crashes(&cluster, async |cx| plan_add(cx, &add, &roles).await).await.unwrap();
    let id = scale::new_keeper_id(&add).unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, id]);
    sleep(Duration::from_secs(10)).await;

    with_crashes(&cluster, async |cx| plan_removal(cx, &op, "s1r1", policy).await).await.unwrap();
    assert_eq!(cluster.keeper_ids().await, [2, 3, id]);
    let keepers = "grep -o '<host>[^<]*</host><port>9181' /etc/clickhouse-server/config.d/zz-keephouse-cluster.xml | \
                   sed 's/<host>//; s/<.*//' | sort | tr '\\n' ' '";
    for server in ["s1r2", "s1r3", "s1r4"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r2 s1r3 s1r4", "{server}");
        assert_eq!(cluster.shell(server, keepers).await, "s1r2 s1r3 s1r4", "{server}");
    }
    sleep(Duration::from_secs(5)).await;
    assert_eq!(clients.check(1).await, ["s1r1", "s1r2", "s1r3", "s1r4"]);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_node_with_both_roles_is_exchanged_under_load_on_the_oldest_version() {
    both_roles(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_node_with_both_roles_is_exchanged_under_load() {
    both_roles(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_node_with_both_roles_is_exchanged_under_load_on_the_newest_version() {
    both_roles(NEWEST).await;
}

/// The node `k1` with nothing but Keeper, member 4. The first one of its kind is made by hand.
async fn first_keeper_node(cluster: &Docker) {
    let by_hand = OperationId::new("test", "k1").unwrap();
    let tags = [(tags::ROLES, "keeper"), (tags::KEEPER_ID, "4"), (tags::HOST, "k1")];
    let request = LaunchRequest {
        like: cluster.node("s1r1").await.id,
        name: "k1".into(),
        tags: tags.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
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
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_nodes_come_and_go_on_the_oldest_version() {
    keeper_nodes(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_nodes_come_and_go() {
    keeper_nodes(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_nodes_come_and_go_on_the_newest_version() {
    keeper_nodes(NEWEST).await;
}

async fn keeper_nodes(version: &str) {
    let cluster = Docker::start("keepers", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let cx = cluster.op_cx();
    let op = OperationId::new(scale::ADD, "keeper").unwrap();
    assert_eq!(rules(plan_add(&cx, &op, &NewRoles::Keeper).await.map(|_| ())), ["no-keeper-node"]);

    first_keeper_node(&cluster).await;
    with_crashes(&cluster, async |cx| plan_add(cx, &op, &NewRoles::Keeper).await).await.unwrap();
    let id = scale::new_keeper_id(&op).unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, 4, id]);
    let new = cluster.node("k2").await;
    assert_eq!((new.host.as_str(), new.keeper_id), ("k2", Some(id)));

    let op = OperationId::new(scale::REMOVE, "k1").unwrap();
    with_crashes(&cluster, async |cx| plan_removal(cx, &op, "k1", RemovalPolicy::default()).await).await.unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, id]);
    assert!(cluster.nodes().await.iter().all(|n| n.name != "k1" || n.state == NodeState::Terminated));
    assert_eq!(cluster.sql("s1r2", "SELECT count() FROM app.events").await, "30");
}

struct Idle;

#[async_trait]
impl MigrationLock for Idle {
    async fn holder(&self, _: &dyn Sql, _: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

/// The whole command, with its lock.
async fn remove(cluster: &Docker, node: &str, policy: RemovalPolicy) -> Result<()> {
    remove_with(cluster.op_cx(), node, policy).await
}

async fn remove_with(cx: OpCx, node: &str, policy: RemovalPolicy) -> Result<()> {
    let begun = begin_removal(cx, node, "test", &Idle).await?;
    match scale::remove(&begun.cx, &begun.topology, &begun.operation, node, policy).await {
        Ok(removal) => begun.execute(&removal.plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

async fn add_with(cx: OpCx, roles: &NewRoles) -> Result<()> {
    let begun = begin(cx, scale::ADD, &roles.subject(), "test", &Idle).await?;
    let plan = scale::add(&begun.cx, &begun.topology, &begun.operation, roles, &setup()).await;
    match plan {
        Ok(plan) => begun.execute(&plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// A cluster that somebody else configures, and that writes to every replica by itself. Then a server keeps
/// rows for one replica only.
async fn rows_wait(version: &str) {
    let cluster = Docker::start("queues", version, 2, 2).await;
    with_tables(&cluster, 2).await;
    let servers = ["s1r1", "s1r2", "s2r1", "s2r2"];
    let write = async |servers: &[&str], second: &str, more: &str| {
        let list = format!(
            "<clickhouse><remote_servers replace=\"1\"><sim>
               <shard><replica><host>s1r1</host><port>9000</port></replica>
                      <replica><host>s1r2</host><port>9000</port></replica></shard>
               <shard><replica><host>s2r1</host><port>9000</port></replica>{second}</shard>
             </sim>{more}</remote_servers>
             <zookeeper replace=\"1\"><node><host>s1r1</host><port>9181</port></node>
               <node><host>s1r2</host><port>9181</port></node><node><host>s2r1</host><port>9181</port></node></zookeeper>
             </clickhouse>"
        );
        for server in servers {
            let write = format!(
                "cd /etc/clickhouse-server/config.d; echo '{list}' >yy-mine.xml; rm -f zz-keephouse-cluster.xml
                 clickhouse-client -q 'SYSTEM RELOAD CONFIG'"
            );
            cluster.shell(server, &write).await;
        }
    };
    let second = "<replica><host>s2r2</host><port>9000</port></replica>";
    let alone = "<metrics><shard><replica><host>s2r2</host><port>9000</port></replica></shard></metrics>";
    write(&servers, second, alone).await;
    let policy = RemovalPolicy::default();
    assert_eq!(rules(remove(&cluster, "s2r2", policy).await), ["listed-elsewhere"]);
    write(&servers, second, "").await;

    for statement in [
        "CREATE TABLE app.local ON CLUSTER sim (id UInt64) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE app.each ON CLUSTER sim AS app.local ENGINE = Distributed(sim, app, local, id)",
        "SYSTEM STOP DISTRIBUTED SENDS app.each",
        // Odd ids belong to shard 2.
        "INSERT INTO app.each SELECT number * 2 + 1 FROM numbers(5)",
        "INSERT INTO app.each SETTINGS use_compact_format_in_distributed_parts_names = 0
            SELECT number * 2 + 101 FROM numbers(5)",
    ] {
        cluster.sql("s1r1", statement).await;
    }
    let waits = "SELECT count() FROM system.distribution_queue WHERE data_files > 0";
    assert_eq!(cluster.sql("s1r1", waits).await, "4", "two replicas and two ways to name a folder");

    // The table holds rows that do not replicate, so the operator has to agree. That is found before anything
    // changes.
    let agreed = RemovalPolicy { accept_unreplicated_loss: true, ..policy };
    // The peer is given its rows, and so is the node that goes. Then it is up to the operator.
    assert_eq!(rules(remove(&cluster, "s2r2", agreed).await), ["unmanaged-lists"]);
    assert_eq!(cluster.sql("s1r1", waits).await, "0");
    assert_eq!(cluster.sql("s2r1", "SELECT count() FROM app.local").await, "10");
    assert_eq!(cluster.sql("s2r2", "SELECT count() FROM app.local").await, "10");

    write(&servers[..3], "", "").await;
    remove(&cluster, "s2r2", agreed).await.unwrap();
    assert!(cluster.nodes().await.iter().all(|n| n.name != "s2r2" || n.state == NodeState::Terminated));
    assert_eq!(cluster.sql("s1r1", HOSTS).await, "s1r1 s1r2 s2r1");
    assert_eq!(rules(remove(&cluster, "s2r1", agreed).await), ["last-replica", "keeper-spare"]);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_wait_for_the_node_arrive_before_the_operator_changes_the_lists_on_the_oldest_version() {
    rows_wait(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_wait_for_the_node_arrive_before_the_operator_changes_the_lists() {
    rows_wait(MIDDLE).await;
}
