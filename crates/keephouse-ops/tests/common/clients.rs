//! Clients that read and write all the time while an operation goes on, and the cluster that they use.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use keephouse_bootstrap::NodeSpec;
use keephouse_core::cloud::{Cloud as _, LaunchRequest};
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::plan::Step;
use keephouse_core::{NodeState, Role, tags};
use keephouse_ops::begin::OperationId;
use keephouse_ops::observe::Service;
use keephouse_ops::replace::Setup;
use keephouse_ops::steps::{AddKeeper, Launch, Mark, MoveName, StartService, UpdateClusterLists, WaitBoot};
use keephouse_testkit::docker::docker;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use super::{Docker, in_node};

/// The machines here configure themselves and do not run this. It is made all the same, because that checks it.
pub fn setup() -> Setup<'static> {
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

/// The node `k1` with nothing but Keeper, member 4. The first one of its kind is made by hand.
pub async fn first_keeper_node(cluster: &Docker) {
    let by_hand = OperationId::new("test", "k1").unwrap();
    // A launch at EC2 leaves out the shard and the replica of the model for a node without a server.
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

/// Each shard has 30 rows with ids below 1000. Parts that were merged go after 30 seconds and not after 8 minutes:
/// the clients make some in every second, and the servers have little memory for the lists of them.
pub async fn with_tables(cluster: &Docker, shards: u32) {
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
        "CREATE TABLE rep.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
        "INSERT INTO rep.t SELECT number FROM numbers(7)",
    ] {
        cluster.sql("s1r1", statement).await;
    }
    for shard in 1..=shards {
        let insert = "INSERT INTO app.events SELECT number, 'before' FROM numbers(30)";
        cluster.sql(&format!("s{shard}r1"), insert).await;
    }
    // Else a server that a test switches off may have rows that nobody else has yet.
    for table in ["app.events", "app.per_kind"] {
        cluster.sql("s1r1", &format!("SYSTEM SYNC REPLICA ON CLUSTER sim {table}")).await;
    }
}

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
  began=$(date +%s)
  url="http://$host:8123/?query=INSERT+INTO+$into+FORMAT+TSV$settings"
  if answer=$(for id in $(seq $first $((first + 9))); do printf '%s\t%s\n' $id $kind; done |
      curl -sS --max-time 30 --fail-with-body --data-binary @- "$url" 2>&1); then
    echo "$first $kind $host" >>/tmp/client/written
  else
    echo "$began $host $kind $answer" | tr '\n' ' ' | sed 's/ $/\n/' >>/tmp/client/failed
  fi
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
    else echo "$began $host $table $code $answer" | tr '\n' ' ' | sed 's/ $/\n/' >>/tmp/client/failed; fi
  done
  sleep 0.1
done"#;

/// When the load balancer changed its list, and what is in it since then.
const NOTE_LIST: &str = r#"echo "$(date +%s) $(tr '\n' ' ' </tmp/client/traffic)" >>/tmp/client/lists"#;

pub const KINDS: &str = "plain distributed async";
/// What a server holds in its memory is lost when its machine dies, also when it had said yes.
pub const DURABLE_KINDS: &str = "plain distributed";

/// Clients that do not know what goes on. They run on a server that stays, and use the servers that the
/// load balancer gives them.
pub struct Clients {
    cluster: Docker,
    on: &'static str,
    kinds: &'static str,
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Clients {
    pub async fn start(cluster: &Docker, on: &'static str, shards: u32, kinds: &'static str) -> Self {
        let mut clients = Self { cluster: cluster.clone(), on, kinds, stop: Arc::default(), tasks: vec![] };
        cluster.shell(on, "rm -rf /tmp/client; mkdir /tmp/client").await;
        let mut known = in_traffic(cluster).await;
        cluster.shell(on, &format!("echo '{known}' >/tmp/client/traffic\n{NOTE_LIST}")).await;
        let (balancer, stop) = (cluster.clone(), clients.stop.clone());
        clients.tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let tell = async {
                    let now = in_traffic(&balancer).await;
                    if now == known {
                        return;
                    }
                    let write = format!(
                        "set -e; echo '{now}' >/tmp/client/new; mv /tmp/client/new /tmp/client/traffic\n{NOTE_LIST}"
                    );
                    let on = balancer.node(on).await.id;
                    let told = docker(&in_node(on.as_str(), &["bash", "-c", &write]), "").await;
                    // Else the clients would go on with the old list.
                    if told.success() {
                        known = now;
                    } else {
                        eprintln!("---- the clients did not get their list: {} {} ----", told.status, told.stderr);
                    }
                };
                if timeout(Duration::from_secs(10), tell).await.is_err() {
                    eprintln!("---- Docker does not answer the load balancer ----");
                }
                sleep(Duration::from_millis(300)).await;
            }
        }));
        let writers = [1, 2, 3].map(|w| format!("set -- {w} {kinds}\n{WRITER}"));
        let reader = format!("set -- {shards}\n{READER}");
        for script in writers.into_iter().chain([reader.clone(), reader]) {
            let cluster = cluster.clone();
            clients.tasks.push(tokio::spawn(async move { drop(cluster.shell(on, &script).await) }));
        }
        clients
    }

    async fn lines(&self, file: &str) -> Vec<String> {
        let text = self.cluster.shell(self.on, &format!("cat /tmp/client/{file} 2>/dev/null")).await;
        text.lines().map(ToOwned::to_owned).collect()
    }

    /// Stop, and check that every row of an insert that was answered is there, once, on every replica. Besides
    /// closed doors the clients may get the errors in `expected`. Gives the servers that were read from.
    pub async fn check(mut self, expected: &[&str]) -> Vec<String> {
        self.stop.store(true, Ordering::Relaxed);
        self.cluster.shell(self.on, "touch /tmp/client/stop").await;
        for task in std::mem::take(&mut self.tasks) {
            task.await.unwrap();
        }
        let (written, mut reads) = (self.lines("written").await, self.lines("reads").await);
        let (failed, lists) = (self.lines("failed").await, self.lines("lists").await);
        eprintln!("{} inserts and {} reads answered, {} not", written.len(), reads.len(), failed.len());
        for failed in &failed {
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
        for failed in &failed {
            let is_expected = is_closed_door(failed, &lists) || expected.iter().any(|why| failed.contains(why));
            assert!(is_expected, "a client got an error: {failed}\n{lists:#?}");
        }
        let asked = written.len() + reads.len();
        assert!(failed.len() * 100 <= asked, "{} requests failed, and {asked} did not\n{lists:#?}", failed.len());
        reads.sort();
        reads.dedup();
        reads
    }
}

/// Whether a server refused the connection right before the list of the load balancer went on without it: the clients
/// hear of that a moment later. `failed` begins with the time and the host, a line of `lists` with the time.
pub fn is_closed_door(failed: &str, lists: &[String]) -> bool {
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

/// How many rows and how many different ones each block of ten ids has. All replicas of a shard have to agree.
async fn whole_blocks(cluster: &Docker) -> BTreeMap<u64, (u64, u64)> {
    let nodes = cluster.nodes().await;
    let servers: Vec<_> = nodes.iter().filter(|n| n.has_role(Role::Server) && n.state == NodeState::Running).collect();
    for node in &servers {
        for flush in ["SYSTEM FLUSH ASYNC INSERT QUEUE", "SYSTEM FLUSH DISTRIBUTED app.all"] {
            cluster.try_sql(node, flush).await.unwrap();
        }
    }
    let mut seen: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for node in &servers {
        cluster.try_sql(node, "SYSTEM SYNC REPLICA app.events").await.unwrap();
        let sql = "SELECT intDiv(id, 10) AS block, count(), uniqExact(id) FROM app.events WHERE id >= 1000 \
                   GROUP BY block ORDER BY block FORMAT TSV";
        seen.entry(&node.shard).or_default().insert(cluster.try_sql(node, sql).await.unwrap());
        let sql = "SELECT count() FROM app.events WHERE id < 1000";
        assert_eq!(cluster.try_sql(node, sql).await.unwrap(), "30", "{}", node.name);
        let wanted = if node.shard.as_deref() == Some("1") { "7" } else { "0" };
        assert_eq!(cluster.try_sql(node, "SELECT count() FROM rep.t").await.unwrap(), wanted, "{}", node.name);
    }
    let mut blocks: BTreeMap<_, (u64, u64)> = BTreeMap::new();
    for (shard, answers) in seen {
        assert_eq!(answers.len(), 1, "the replicas of shard {shard:?} have different rows");
        for line in answers.first().unwrap().lines() {
            let numbers: Vec<u64> = line.split('\t').map(|n| n.parse().unwrap()).collect();
            let block = blocks.entry(numbers[0]).or_default();
            *block = (block.0 + numbers[1], block.1 + numbers[2]);
        }
    }
    blocks
}

pub async fn in_traffic(cluster: &Docker) -> String {
    let mut hosts = Vec::new();
    for node in cluster.nodes().await.into_iter().filter(|n| n.has_role(Role::Server)) {
        if cluster.traffic(&node.id).await.is_ok_and(|traffic| traffic.serves()) {
            hosts.push(node.host);
        }
    }
    hosts.join("\n")
}

/// The servers, and with [`KEEPERS`] in a shell the Keeper nodes, that a server knows.
pub const HOSTS: &str = "SELECT arrayStringConcat(arraySort(groupArray(host_name)), ' ') FROM system.clusters \
                         WHERE cluster = 'sim'";
pub const KEEPERS: &str = "grep -o '<host>[^<]*</host><port>9181' \
                           /etc/clickhouse-server/config.d/zz-keephouse-cluster.xml | \
                           sed 's/<host>//; s/<.*//' | sort | tr '\\n' ' '";
