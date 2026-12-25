//! Backups of a real cluster under load, in a real S3 server, with the role of the machines.
//!
//! The bucket is RustFS in a container. The same container answers like the instance metadata service of
//! EC2 and hands out a temporary role, so ClickHouse gets its rights the way it does on a machine there.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Docker, MIDDLE, NEWEST, OLDEST};
use futures_util::future::join_all;
use keephouse_core::event::{Event, EventSink};
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Sql;
use keephouse_core::{ClusterName, Error, Node, NodeState, Result};
use keephouse_ops::backup::{self, Backup, Depth, Kind, Place, Wanted};
use keephouse_ops::begin::{MigrationLock, OperationId, begin};
use keephouse_ops::observe::readiness;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

/// Slow enough that a run can be killed while the servers copy.
const BYTES_PER_SECOND: u32 = 2_000_000;
const PASSWORD: &str = "hunter2-of-app";

struct NoMigrations;

#[async_trait]
impl MigrationLock for NoMigrations {
    async fn holder(&self, _sql: &dyn Sql, _servers: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

async fn docker(args: &[&str]) -> String {
    let done = Command::new("docker").args(args).stdin(Stdio::null()).kill_on_drop(true).output().await.unwrap();
    assert!(done.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&done.stderr));
    String::from_utf8(done.stdout).unwrap().trim().to_owned()
}

fn prefix() -> String {
    std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "c-ops".into())
}

/// The S3 server, removed at the end.
struct Bucket {
    name: String,
}

impl Drop for Bucket {
    fn drop(&mut self) {
        std::process::Command::new("docker").args(["rm", "-f", "-v", &self.name]).output().unwrap();
    }
}

impl Bucket {
    async fn start(what: &str) -> Self {
        let bucket = Self { name: format!("{}-{what}-bucket", prefix()) };
        let image = format!("{}-bucket", prefix());
        let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(&bucket.name);
        std::fs::create_dir_all(&folder).unwrap();
        for (file, text) in [("Dockerfile", DOCKERFILE), ("start.sh", START), ("role.py", ROLE), ("break.sh", BREAK)] {
            std::fs::write(folder.join(file), text).unwrap();
        }
        docker(&["build", "-q", "-t", &image, folder.to_str().unwrap()]).await;
        std::process::Command::new("docker").args(["rm", "-f", "-v", &bucket.name]).output().unwrap();
        let limits = ["--memory=1500m", "--cpus=2"];
        let keys = ["-e", "RUSTFS_ACCESS_KEY=labroot", "-e", "RUSTFS_SECRET_KEY=labrootsecret123"];
        docker(&[&["run", "-d", "--name", &bucket.name][..], &limits, &keys, &[&image]].concat()).await;
        bucket.serve(what).await;
        for _ in 0..300 {
            if docker(&["logs", &bucket.name]).await.contains("ready") {
                return bucket;
            }
            sleep(Duration::from_millis(200)).await;
        }
        panic!("the bucket does not start: {}", docker(&["logs", &bucket.name]).await);
    }

    /// Let this cluster find it as `bucket`.
    async fn serve(&self, what: &str) {
        let network = format!("{}-{what}", prefix());
        docker(&["network", "connect", "--alias", "bucket", &network, &self.name]).await;
    }

    /// `flip` one bit of an object, `cut` its end off, `put` a new one, or `undo` that.
    async fn change(&self, how: &str, key: &str) {
        docker(&["exec", &self.name, "sh", "/break.sh", how, key]).await;
    }

    /// Copy these objects of `prod` into another folder.
    async fn copy(&self, keys: &[String], to: &str) {
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        docker(&[&["exec", &self.name, "sh", "/break.sh", "copy", to][..], &keys].concat()).await;
    }

    /// The key, the secret and the token of the role.
    async fn secrets(&self) -> Vec<String> {
        let address = "http://127.0.0.1/latest/meta-data/iam/security-credentials/node";
        let role: serde_json::Value =
            serde_json::from_str(&docker(&["exec", &self.name, "curl", "-sS", address]).await).unwrap();
        ["AccessKeyId", "SecretAccessKey", "Token"].iter().map(|key| role[key].as_str().unwrap().to_owned()).collect()
    }
}

/// Let the servers find the role, and slow their backups down.
async fn give_role(cluster: &Docker) {
    let script = format!(
        "mkdir -p /etc/systemd/system/clickhouse-server.service.d
        printf '[Service]\\nEnvironment=AWS_EC2_METADATA_SERVICE_ENDPOINT=http://bucket:80\\n' \
            > /etc/systemd/system/clickhouse-server.service.d/role.conf
        echo '<clickhouse><profiles><default><max_backup_bandwidth>{BYTES_PER_SECOND}</max_backup_bandwidth>\
            </default></profiles></clickhouse>' > /etc/clickhouse-server/users.d/90-slow.xml
        systemctl daemon-reload && systemctl restart clickhouse-server"
    );
    let nodes = cluster.nodes().await;
    join_all(nodes.iter().map(|node| cluster.shell(&node.name, &script))).await;
    for node in &nodes {
        cluster.eventually(&node.name, "SELECT count() FROM system.replicas WHERE is_readonly", "0").await;
    }
}

fn place() -> Place {
    Place::new("http://bucket:9000/backups/prod", None, &ClusterName::new("sim")).unwrap()
}

const SCHEMA: [&str; 17] = [
    "CREATE DATABASE app ON CLUSTER sim",
    "CREATE DATABASE keephouse ON CLUSTER sim",
    "CREATE TABLE app.events ON CLUSTER sim (id UInt64, what String) ENGINE =
        ReplicatedMergeTree('/clickhouse/tables/{shard}/events', '{replica}') ORDER BY id",
    "CREATE TABLE app.all ON CLUSTER sim AS app.events ENGINE = Distributed(sim, app, events, id)",
    "CREATE TABLE app.big ON CLUSTER sim (id UInt64, bytes String) ENGINE = ReplicatedMergeTree ORDER BY id",
    "CREATE MATERIALIZED VIEW app.per_kind ON CLUSTER sim (what String, n UInt64) ENGINE = ReplicatedSummingMergeTree
        ORDER BY what AS SELECT what, count() AS n FROM app.events GROUP BY what",
    "CREATE TABLE app.patched ON CLUSTER sim (id UInt64, what String) ENGINE = ReplicatedMergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1",
    // One set of replicas over all shards, like the ledger of `kh migrate`.
    "CREATE TABLE keephouse.migrations ON CLUSTER sim (name String) ENGINE =
        ReplicatedMergeTree('/keephouse/sim/migrations', '{shard}-{replica}') ORDER BY name",
    "CREATE TABLE app.`odd ``name-1` ON CLUSTER sim (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
    "CREATE TABLE app.log ON CLUSTER sim (id UInt64) ENGINE = Log",
    "CREATE TABLE app.buffer ON CLUSTER sim AS app.events ENGINE =
        Buffer(app, events, 1, 600, 600, 1000000, 1000000, 1000000000, 1000000000)",
    "CREATE FUNCTION twice ON CLUSTER sim AS x -> x * 2",
    "CREATE USER app ON CLUSTER sim IDENTIFIED WITH sha256_password BY 'hunter2-of-app'",
    "CREATE ROLE reader ON CLUSTER sim",
    "GRANT ON CLUSTER sim SELECT ON app.* TO reader",
    "GRANT ON CLUSTER sim reader TO app",
    "CREATE ROW POLICY own ON CLUSTER sim ON app.events USING what = 'first' TO app",
];

/// Run a statement `ON CLUSTER`. On a crowded Docker host the servers may still be at it when ClickHouse
/// stops waiting for them.
async fn everywhere(cluster: &Docker, statement: &str) {
    if let Err(error) = cluster.try_sql(&cluster.node("s1r1").await, statement).await {
        assert!(error.contains("distributed_ddl_task_timeout"), "`{statement}`: {error}");
        let open = "SELECT count() FROM system.distributed_ddl_queue WHERE status != 'Finished' OR exception_code != 0";
        cluster.eventually("s1r1", open, "0").await;
    }
}

async fn fill(cluster: &Docker) {
    for statement in SCHEMA {
        everywhere(cluster, statement).await;
    }
    for shard in 1..=2 {
        let node = format!("s{shard}r1");
        for statement in [
            format!("INSERT INTO app.events SELECT number + {shard}000, 'first' FROM numbers(100)"),
            "INSERT INTO app.big SELECT number, randomString(1000) FROM numbers(12000)".into(),
            "INSERT INTO app.patched SELECT number, 'old' FROM numbers(100)".into(),
            "UPDATE app.patched SET what = 'new' WHERE id < 10".into(),
            format!("INSERT INTO app.`odd ``name-1` SELECT {shard}"),
        ] {
            cluster.sql(&node, &statement).await;
        }
    }
    cluster.sql("s2r2", "INSERT INTO keephouse.migrations VALUES ('0001'), ('0002')").await;
    cluster.sql("s1r1", "INSERT INTO app.log VALUES (1)").await;
    cluster.sql("s1r2", "INSERT INTO app.log VALUES (2), (3)").await;
}

/// Clients that write all the time in every way there is, and remember what was acknowledged when.
struct Clients {
    stop: Arc<AtomicBool>,
    /// For each writer, the server's time in milliseconds after the acknowledgement of each block.
    acknowledged: Arc<Mutex<BTreeMap<u64, Vec<i64>>>>,
    read_errors: Arc<Mutex<Vec<String>>>,
    tasks: Vec<JoinHandle<()>>,
}

const ROWS: u64 = 10;

/// The first id of a block. Every writer has its own billion.
fn first_id(writer: u64, block: usize) -> u64 {
    writer * 1_000_000_000 + u64::try_from(block).unwrap() * ROWS
}

impl Clients {
    fn start(cluster: &Docker) -> Self {
        let mut clients =
            Self { stop: Arc::default(), acknowledged: Arc::default(), read_errors: Arc::default(), tasks: vec![] };
        // The last three hold rows for a while that are acknowledged and in no table yet.
        let asynchronous = "async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, \
                            async_insert_busy_timeout_max_ms = 20000, async_insert_busy_timeout_min_ms = 20000";
        for (writer, nodes, table, settings) in [
            (1, ["s1r1", "s1r2"], "app.events", ""),
            (2, ["s2r1", "s2r2"], "app.events", ""),
            (3, ["s2r1", "s2r1"], "app.all", "distributed_background_insert_sleep_time_ms = 3000"),
            (4, ["s2r2", "s2r2"], "app.events", asynchronous),
            (5, ["s2r2", "s2r2"], "app.buffer", ""),
        ] {
            let (cluster, stop, acknowledged) = (cluster.clone(), clients.stop.clone(), clients.acknowledged.clone());
            clients.tasks.push(tokio::spawn(async move {
                let mut block = 0;
                while !stop.load(Ordering::Relaxed) {
                    let (from, to) = (first_id(writer, block), first_id(writer, block + 1));
                    let values: Vec<_> = (from..to).map(|id| format!("({id}, 'w{writer}')")).collect();
                    // A client that got no answer sends the same block again, and it counts once.
                    let mut set = vec![format!("insert_deduplication_token = '{writer}-{block}'")];
                    set.extend((!settings.is_empty()).then(|| settings.to_owned()));
                    let insert =
                        format!("INSERT INTO {table} SETTINGS {} VALUES {}", set.join(", "), values.join(", "));
                    for node in nodes.iter().cycle().skip(block % 2) {
                        let node = cluster.node(node).await;
                        if node.state != NodeState::Running || cluster.try_sql(&node, &insert).await.is_err() {
                            assert!(writer < 3, "writer {writer} cannot send a block twice");
                            sleep(Duration::from_millis(300)).await;
                            continue;
                        }
                        let now = "SELECT toUnixTimestamp64Milli(now64(3))";
                        let now = cluster.try_sql(&node, now).await.map_or(i64::MAX, |now| now.parse().unwrap());
                        acknowledged.lock().unwrap().entry(writer).or_default().push(now);
                        break;
                    }
                    block += 1;
                    sleep(Duration::from_millis(150)).await;
                }
            }));
        }
        let (cluster, stop, errors) = (cluster.clone(), clients.stop.clone(), clients.read_errors.clone());
        clients.tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let node = cluster.node("s2r2").await;
                let read = cluster.try_sql(&node, "SELECT count() FROM app.all").await;
                errors.lock().unwrap().extend(read.err());
                sleep(Duration::from_millis(100)).await;
            }
        }));
        clients
    }

    async fn end(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for task in self.tasks.drain(..) {
            task.await.unwrap();
        }
    }

    /// No block that was acknowledged before the backup was begun is missing, and none is there twice.
    async fn assert_all_in(&self, cluster: &Docker, backup: &Backup) {
        let begun = backup.covers().unwrap().as_millisecond();
        let acknowledged = self.acknowledged.lock().unwrap().clone();
        assert_eq!(acknowledged.len(), 5);
        for (writer, times) in acknowledged {
            let blocks = times.iter().take_while(|time| **time < begun).count();
            assert!(blocks > 10, "writer {writer} wrote only {blocks} blocks before {}", backup.name);
            let (from, to) = (first_id(writer, 0), first_id(writer, blocks));
            let found = format!("SELECT count(), uniqExact(id) FROM app.all WHERE id >= {from} AND id < {to}");
            let wanted = format!("{0}\t{0}", to - from);
            assert_eq!(cluster.sql("s1r2", &found).await, wanted, "writer {writer}, {blocks} blocks");
        }
        assert_eq!(cluster.sql("s1r2", "SELECT count() - uniqExact(id) FROM app.all").await, "0", "rows came twice");
    }
}

/// One run of `kh backup create`, from the first call to the last.
async fn create_with_lock(cx: OpCx, kind: Kind) -> Result<()> {
    let name = backup::next_name(&cx, &place(), kind).await?;
    let begun = begin(cx, backup::CREATE, &name, "test", &NoMigrations).await?;
    let plan = backup::create(&begun.cx, &place(), &name).await?;
    begun.execute(&plan).await
}

/// The same without the lock, which the next run would have to wait for after a crash.
async fn create(cx: &OpCx, kind: Kind) -> Result<()> {
    let name = backup::next_name(cx, &place(), kind).await?;
    backup::create(cx, &place(), &name).await?.execute(cx).await
}

/// Prints the events, and passes on which steps have started and what was warned of.
struct Watch(mpsc::UnboundedSender<String>);

impl EventSink for Watch {
    fn emit(&self, event: Event) {
        eprintln!("{event:?}");
        if let Event::StepStarted { step: text, .. } | Event::Warning { message: text } = event {
            let _ = self.0.send(text);
        }
    }
}

/// Whether a server copies something now.
async fn copies(cluster: &Docker) -> bool {
    let ask = "SELECT count() > 0 FROM system.backups WHERE status IN ('CREATING_BACKUP', 'RESTORING')";
    let nodes = cluster.nodes().await;
    join_all(nodes.iter().map(|node| cluster.try_sql(node, ask)))
        .await
        .into_iter()
        .flatten()
        .any(|answer| answer == "1")
}

/// `kh` rightly gives up when Docker is too busy for a server to answer in time.
fn is_slow(ended: &Result<()>) -> bool {
    let Err(error) = ended else { return false };
    let error = error.to_string();
    let is_slow = ["no answer within", "timed out after 30s"].iter().any(|slow| error.contains(slow));
    if is_slow {
        eprintln!("---- to be run again, because of {error} ----");
    }
    is_slow
}

/// Run a command again as long as the servers are too slow.
async fn patiently(run: impl AsyncFn() -> Result<()>) -> Result<()> {
    for _ in 0..5 {
        let ended = run().await;
        if !is_slow(&ended) {
            return ended;
        }
    }
    run().await
}

/// Kill `kh` soon after the start of every step, and three more times while the servers copy, and run
/// it again until it ends by itself. Returns how often it died while a server copied.
async fn with_crashes(cluster: &Docker, run: impl AsyncFn(OpCx) -> Result<()>) -> usize {
    let mut killed: BTreeMap<String, usize> = BTreeMap::new();
    let (mut while_copying, mut silent) = (0, 0);
    loop {
        let (started, mut starts) = mpsc::unbounded_channel();
        let cx = OpCx { events: Arc::new(Watch(started)), ..cluster.op_cx() };
        let crash = async {
            while let Some(step) = starts.recv().await {
                if step.contains(' ') {
                    continue;
                }
                let times = killed.entry(step.clone()).or_default();
                *times += 1;
                if *times == 1 {
                    sleep(Duration::from_millis(300)).await;
                    return step;
                }
                if *times <= 4 && ["back-up", "restore-rows"].contains(&step.as_str()) {
                    for _ in 0..300 {
                        if copies(cluster).await {
                            while_copying += 1;
                            break;
                        }
                        sleep(Duration::from_millis(100)).await;
                    }
                    return step;
                }
            }
            std::future::pending().await
        };
        tokio::select! {
            step = crash => eprintln!("---- killed in {step} ----"),
            ended = run(cx) => {
                if silent < 5 && is_slow(&ended) {
                    silent += 1;
                    continue;
                }
                ended.unwrap();
                eprintln!("---- done after these crashes: {killed:?}, {while_copying} while a server copied ----");
                return while_copying;
            }
        }
    }
}

async fn list(cluster: &Docker) -> Vec<Backup> {
    let catalogue = backup::list(&cluster.op_cx(), &place()).await.unwrap();
    assert!(catalogue.unreadable.is_empty(), "{:?}", catalogue.unreadable);
    catalogue.backups
}

/// Keys in the bucket, below the place, that `LIKE` this.
async fn objects(cluster: &Docker, like: &str) -> Vec<String> {
    let known = "SELECT count() FROM system.settings WHERE name = 's3_allow_server_credentials_in_user_queries'";
    let set = match cluster.sql("s1r1", known).await.as_str() {
        "0" => "",
        _ => "SETTINGS s3_allow_server_credentials_in_user_queries = 1",
    };
    let list = format!(
        "SELECT substring(_path, length('backups/prod/sim/') + 1) AS key FROM s3('http://bucket:9000/backups/prod/sim/**', 'One')
        WHERE key LIKE '{like}' ORDER BY key {set}"
    );
    cluster.sql("s1r1", &list).await.lines().map(ToOwned::to_owned).collect()
}

/// Start a machine that was killed. systemd dies at once when the Docker host is out of inotify instances
/// for a moment.
async fn power_on(cluster: &Docker, name: &str) {
    for _ in 0..20 {
        docker(&["start", cluster.node(name).await.id.as_str()]).await;
        sleep(Duration::from_secs(1)).await;
        if cluster.node(name).await.state == NodeState::Running {
            return;
        }
    }
    panic!("{name} does not stay up");
}

/// Neither ClickHouse's logs nor its query log have seen a secret.
async fn assert_no_secret_was_logged(cluster: &Docker, bucket: &Bucket) {
    for node in cluster.nodes().await {
        cluster.sql(&node.name, "SYSTEM FLUSH LOGS").await;
        let secrets = bucket.secrets().await;
        // The files come first: the server writes there what it makes of the queries below.
        for secret in &secrets {
            let grep =
                format!("grep -rhF -- '{secret}' /var/log/clickhouse-server | head -n 3 | sed 's|{secret}|SECRET|g'");
            assert_eq!(cluster.shell(&node.name, &grep).await, "", "{}", node.name);
        }
        let tables =
            "SELECT name FROM system.tables WHERE database = 'system' AND name LIKE '%_log' AND total_rows > 0";
        let tables = cluster.sql(&node.name, tables).await;
        assert!(["query_log", "part_log"].iter().all(|name| tables.lines().any(|t| t == *name)), "{tables}");
        let logged = async |text: &str| {
            // Searching for it must not write it into the log.
            let backwards: String = text.chars().rev().collect();
            let mut found = 0;
            for table in tables.lines() {
                let rows = format!(
                    "SELECT count() FROM system.{table} WHERE position(toString(tuple(*)), reverse('{backwards}')) > 0"
                );
                found += cluster.sql(&node.name, &rows).await.parse::<u64>().unwrap();
            }
            found
        };
        // Not every server has used the bucket, but all have written into this table.
        assert!(logged("app.events").await > 0, "this search finds nothing on {}", node.name);
        for secret in &secrets {
            assert_eq!(logged(secret).await, 0, "{}", node.name);
        }
    }
}

fn operation(name: &str, wanted: &Wanted) -> OperationId {
    OperationId::new(backup::RESTORE, &wanted.subject(name)).unwrap()
}

/// One run of `kh backup restore`, without the lock. A later run of the same command has the same id.
async fn restore(cx: &OpCx, id: &OperationId, name: &str, wanted: &Wanted) -> Result<()> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let plan = backup::restore(cx, &topology, id, &place(), name, wanted).await?;
    plan.execute(cx).await
}

async fn assert_nobody_is_marked(cluster: &Docker) {
    for node in cluster.nodes().await {
        assert_eq!(node.operation, None, "{} is still marked", node.name);
    }
}

/// Everything but the rows of the clients is as [`fill`] has left it, on every replica.
async fn assert_as_filled(cluster: &Docker) {
    for shard in 1..=2 {
        for replica in 1..=2 {
            let node = format!("s{shard}r{replica}");
            for (ask, answer) in [
                ("SELECT countIf(what = 'first') FROM app.events", "100"),
                ("SELECT count(), uniqExact(bytes) FROM app.big", "12000\t12000"),
                ("SELECT countIf(what = 'new'), countIf(what = 'old') FROM app.patched", "10\t90"),
                ("SELECT count() FROM keephouse.migrations", "2"),
                ("SELECT id FROM app.`odd ``name-1`", &shard.to_string()),
                ("SELECT sum(n) FROM app.per_kind WHERE what = 'first'", "100"),
                ("SELECT twice(21)", "42"),
            ] {
                cluster.eventually(&node, ask, answer).await;
            }
            // The row policy hides all but a hundred rows.
            let as_app = format!(
                "curl -sS 'http://127.0.0.1:8124/?user=app&password={PASSWORD}' -d 'SELECT count() FROM app.events'"
            );
            assert_eq!(cluster.shell(&node, &as_app).await, "100", "{node}");
        }
    }
    let cx = cluster.op_cx();
    let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
    for node in &topology.nodes {
        assert_eq!(readiness(&cx, &topology, node).await.1, Vec::<String>::new(), "{}", node.name);
    }
    // New rows still replicate, also those that a view keeps.
    cluster.sql("s1r1", "INSERT INTO app.events VALUES (7, 'after')").await;
    cluster.eventually("s1r2", "SELECT sum(n) FROM app.per_kind WHERE what = 'after'", "1").await;
    cluster.sql("s1r1", "ALTER TABLE app.events DELETE WHERE id = 7 SETTINGS mutations_sync = 2").await;
}

async fn lose_everything(cluster: &Docker) {
    for statement in [
        "DROP DATABASE app ON CLUSTER sim SYNC",
        "DROP DATABASE keephouse ON CLUSTER sim SYNC",
        "DROP USER app ON CLUSTER sim",
        "DROP ROLE reader ON CLUSTER sim",
        "DROP FUNCTION twice ON CLUSTER sim",
    ] {
        everywhere(cluster, statement).await;
    }
}

fn rule(result: &Result<()>) -> &str {
    match result {
        Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) => &refusals[0].rule,
        other => panic!("it should have been refused, and gave {other:?}"),
    }
}

/// A full backup with `kh` killed again and again, an incremental one with a server killed, both under
/// load; then everything is lost and comes back.
async fn there_and_back(what: &str, version: &str) {
    let cluster = Docker::start(what, version, 2, 2).await;
    let bucket = Bucket::start(what).await;
    give_role(&cluster).await;
    fill(&cluster).await;
    let mut clients = Clients::start(&cluster);
    sleep(Duration::from_secs(5)).await;

    let cx = cluster.op_cx();
    let crashes = with_crashes(&cluster, async |cx| create(&cx, Kind::Full).await).await;
    assert!(crashes > 0, "the backup was too fast for this test");
    let full = list(&cluster).await.remove(0);
    eprintln!("{full}");
    assert_eq!(list(&cluster).await.len(), 1, "a run that was killed has begun another backup");
    assert!(full.shards.iter().all(|shard| shard.total_bytes > 12_000_000), "{full:?}");
    assert!(full.notes.iter().any(|note| note.contains("only s1r2 has") && note.contains("app.log")), "{full}");
    assert_eq!(
        objects(&cluster, &format!("{}/_/2/%", full.name)).await,
        Vec::<String>::new(),
        "a shard was backed up twice"
    );

    // Enough new data that the server can be killed while it copies.
    cluster.sql("s1r1", "INSERT INTO app.big SELECT number + 12000, randomString(1000) FROM numbers(12000)").await;
    // And rows that nobody else has when it dies.
    cluster.sql("s1r2", "SYSTEM STOP FETCHES app.`odd ``name-1`").await;
    cluster.sql("s1r1", "INSERT INTO app.`odd ``name-1` VALUES (77)").await;
    let (warned, mut warnings) = mpsc::unbounded_channel();
    let run = {
        let cx = OpCx { events: Arc::new(Watch(warned)), ..cluster.op_cx() };
        tokio::spawn(create_with_lock(cx, Kind::Incremental))
    };
    let runs = "SELECT count() > 0 FROM system.backups WHERE status = 'CREATING_BACKUP'";
    cluster.eventually("s1r1", runs, "1").await;
    sleep(Duration::from_secs(2)).await;
    cluster.kill("s1r1").await;
    eprintln!("---- s1r1 is dead ----");
    cluster.sql("s1r2", "SYSTEM START FETCHES app.`odd ``name-1`").await;
    while !warnings.recv().await.unwrap().contains("that no running server has") {}
    power_on(&cluster, "s1r1").await;
    run.await.unwrap().unwrap();
    let incremental = list(&cluster).await.pop().unwrap();
    eprintln!("{incremental}");
    assert_eq!((incremental.kind, incremental.base.as_ref()), (Kind::Incremental, Some(&full.name)));
    assert!(incremental.notes.iter().any(|note| note.contains("s1r1 was started during")), "{incremental}");
    assert!(incremental.shards[1].stored_bytes < 6_000_000, "shard 2 has nothing new: {incremental:?}");
    assert!(!objects(&cluster, &format!("{}/1/2/.backup", incremental.name)).await.is_empty(), "no second attempt");

    cluster.eventually("s1r1", "SELECT countIf(is_readonly) FROM system.replicas", "0").await;
    sleep(Duration::from_secs(5)).await;
    clients.end().await;
    let errors = clients.read_errors.lock().unwrap().clone();
    assert!(errors.len() < 5, "{errors:#?}");
    assert_no_secret_was_logged(&cluster, &bucket).await;

    let report = backup::verify(&cx, &place(), &incremental.name, Depth::Contents).await.unwrap();
    eprintln!("{report}");
    assert!(report.is_sound() && report.read >= 10, "{report}");

    let wanted = Wanted::default();
    let id = operation(&incremental.name, &wanted);
    let refused = restore(&cx, &id, &incremental.name, &wanted).await;
    assert_eq!(rule(&refused), "table-has-rows");

    lose_everything(&cluster).await;
    with_crashes(&cluster, async |cx| restore(&cx, &id, &incremental.name, &wanted).await).await;
    assert_nobody_is_marked(&cluster).await;
    clients.assert_all_in(&cluster, &incremental).await;
    assert_eq!(cluster.sql("s1r2", "SELECT id FROM app.`odd ``name-1` ORDER BY id").await, "1\n77");
    cluster.sql("s1r1", "ALTER TABLE app.`odd ``name-1` DELETE WHERE id = 77 SETTINGS mutations_sync = 2").await;
    cluster.sql("s1r1", "ALTER TABLE app.big DELETE WHERE id >= 12000 SETTINGS mutations_sync = 2").await;
    assert_as_filled(&cluster).await;

    // Back in time, one table only.
    cluster.sql("s1r1", "DROP TABLE app.events ON CLUSTER sim SYNC").await;
    let single = Wanted { tables: vec![("app".into(), "events".into())], ..Wanted::default() };
    restore(&cx, &operation(&full.name, &single), &full.name, &single).await.unwrap();
    assert_nobody_is_marked(&cluster).await;
    clients.assert_all_in(&cluster, &full).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn everything_comes_back_on_the_oldest_version() {
    there_and_back("backup-old", OLDEST).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn everything_comes_back_on_the_middle_version() {
    there_and_back("backup-mid", MIDDLE).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn everything_comes_back_on_the_newest_version() {
    there_and_back("backup-new", NEWEST).await;
}

/// Give clients a limit that no backup and no restore of this size can keep.
async fn limit(cluster: &Docker, seconds: u32) {
    let text = format!("<max_execution_time>{seconds}</max_execution_time>");
    let text = format!("<clickhouse><profiles><default>{text}</default></profiles></clickhouse>");
    for node in cluster.nodes().await {
        cluster.shell(&node.name, &format!("echo '{text}' > /etc/clickhouse-server/users.d/91-limit.xml")).await;
        let ask = "SELECT value FROM system.settings WHERE name = 'max_execution_time'";
        cluster.eventually(&node.name, ask, &seconds.to_string()).await;
    }
}

const FILES: &str = "'http://bucket:9000/backups/files/1.csv', 'labroot', 'labrootsecret123', 'CSV'";

/// Tables that `BACKUP` or `RESTORE` treats in a way of its own.
async fn fill_with_care(cluster: &Docker) {
    let grant = "<show_named_collections_secrets>1</show_named_collections_secrets>";
    let grant = format!("<clickhouse><users><default>{grant}</default></users></clickhouse>");
    for node in cluster.nodes().await {
        cluster.shell(&node.name, &format!("echo '{grant}' > /etc/clickhouse-server/users.d/92-secrets.xml")).await;
        cluster.eventually(&node.name, "CHECK GRANT SHOW NAMED COLLECTIONS SECRETS ON *", "1").await;
    }
    for statement in &SCHEMA[..5] {
        everywhere(cluster, statement).await;
    }
    for statement in [
        "CREATE USER app ON CLUSTER sim IDENTIFIED WITH sha256_password BY 'hunter2-of-app'",
        "CREATE NAMED COLLECTION keys ON CLUSTER sim AS secret = 'hunter2-of-keys'",
        &format!("CREATE TABLE app.files ON CLUSTER sim (id UInt64) ENGINE = S3({FILES})"),
        &format!("CREATE VIEW app.from_files ON CLUSTER sim AS SELECT * FROM s3({FILES}, 'id UInt64')"),
        "CREATE DICTIONARY app.names ON CLUSTER sim (id UInt64, what String) PRIMARY KEY id SOURCE(CLICKHOUSE(
            QUERY 'SELECT 1 AS id, ''one'' AS what' USER 'app' PASSWORD 'hunter2-of-app')) LAYOUT(HASHED()) LIFETIME(0)",
        "CREATE MATERIALIZED VIEW app.refreshed ON CLUSTER sim REFRESH EVERY 1 YEAR (n UInt64) ENGINE = MergeTree
            ORDER BY n AS SELECT sum(id) AS n FROM app.big",
        "CREATE MATERIALIZED VIEW app.appended ON CLUSTER sim REFRESH EVERY 1 YEAR APPEND (n UInt64) ENGINE = MergeTree
            ORDER BY n AS SELECT count() AS n FROM app.big",
        "CREATE TABLE app.queue ON CLUSTER sim (id UInt64) ENGINE = Kafka('nowhere:9092', 'events', 'kh', 'CSV')",
        "CREATE DATABASE shared ON CLUSTER sim ENGINE = Replicated('/databases/shared', '{shard}', '{replica}')",
        "CREATE TABLE app.old ON CLUSTER sim (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
        "CREATE TABLE app.parts ON CLUSTER sim (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id PARTITION BY id",
        "CREATE TABLE app.lone ON CLUSTER sim (id UInt64) ENGINE = Buffer('', '', 1, 600, 600, 1000, 1000, 10000, 10000)",
        "CREATE TABLE app.`.inner.mine` (id UInt64) ENGINE = MergeTree ORDER BY id",
        "INSERT INTO app.files VALUES (1)",
        "INSERT INTO app.big SELECT number, randomString(1000) FROM numbers(24000)",
        "INSERT INTO app.parts VALUES (1), (2)",
        "ALTER TABLE app.parts DETACH PARTITION 2",
    ] {
        everywhere(cluster, statement).await;
    }
    cluster.sql("s1r1", "CREATE TABLE shared.rows (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id").await;
    cluster.eventually("s2r1", "EXISTS TABLE shared.rows", "1").await;
    cluster.sql("s1r1", "INSERT INTO shared.rows VALUES (11)").await;
    cluster.sql("s2r1", "INSERT INTO shared.rows VALUES (21), (22)").await;
    cluster.sql("s1r2", "DETACH TABLE app.old").await;
    cluster.sql("s1r2", "CREATE USER bob").await;
    cluster.sql("s1r2", "INSERT INTO app.lone VALUES (1), (2)").await;
    cluster.sql("s1r1", "SYSTEM REFRESH VIEW app.appended").await;
    cluster.eventually("s1r1", "SELECT max(n) FROM app.appended", "24000").await;
}

/// Everything that is there on every server after [`fill_with_care`].
async fn assert_as_filled_with_care(cluster: &Docker, has_collections: bool) {
    for node in ["s1r1", "s1r2", "s2r1", "s2r2"] {
        for (ask, answer) in [
            ("SELECT sum(id), count() FROM app.all", "499500\t1000"),
            ("SELECT count(), uniqExact(bytes) FROM app.big", if node < "s2" { "24000\t24000" } else { "0\t0" }),
            ("SELECT id FROM app.files", "1"),
            ("SELECT id FROM app.from_files", "1"),
            ("SELECT dictGet('app.names', 'what', 1)", "one"),
            // It was there before the rows.
            ("SELECT n FROM app.refreshed", if node < "s2" { "287988000" } else { "0" }),
            ("SELECT count() FROM app.appended WHERE n = 24000", if node == "s1r1" { "1" } else { "0" }),
            ("SELECT id FROM app.parts", if node < "s2" { "1" } else { "" }),
            (
                "SELECT groupArray(id) FROM (SELECT id FROM shared.rows ORDER BY id)",
                if node < "s2" { "[11]" } else { "[21,22]" },
            ),
            ("SELECT engine FROM system.tables WHERE database = 'app' AND name = 'queue'", "Kafka"),
            ("SELECT count() FROM system.users WHERE name = 'app'", "1"),
            (
                "SELECT count() FROM system.named_collections WHERE name = 'keys'",
                if has_collections { "1" } else { "0" },
            ),
        ] {
            cluster.eventually(node, ask, answer).await;
        }
    }
    // The tables that nobody replicates to by hand do so again.
    cluster.sql("s1r1", "INSERT INTO shared.rows VALUES (12)").await;
    cluster.eventually("s1r2", "SELECT count() FROM shared.rows", "2").await;
}

/// Rows on their way, a server that is silent for a while, `kh` that dies, clients with a short limit,
/// tables with passwords, and a server that dies while it restores.
async fn with_care(what: &str, version: &str) {
    let cluster = Docker::start(what, version, 2, 2).await;
    let bucket = Bucket::start(what).await;
    give_role(&cluster).await;
    fill_with_care(&cluster).await;
    // No table has these for a quarter of an hour: neither where they were sent nor on the other shard.
    let values: Vec<_> = (0..1000).map(|id| format!("({id}, 'x')")).collect();
    let insert = format!(
        "INSERT INTO app.all SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, \
         async_insert_busy_timeout_max_ms = 900000, async_insert_busy_timeout_min_ms = 900000 VALUES {}",
        values.join(", ")
    );
    cluster.sql("s1r1", &insert).await;
    limit(&cluster, 4).await;

    cluster.shell("s2r2", "pkill -STOP -f clickhouse-server").await;
    let run = tokio::spawn(create_with_lock(cluster.op_cx(), Kind::Full));
    let (node, copies) =
        (cluster.node("s1r1").await, "SELECT count() FROM system.backups WHERE status = 'CREATING_BACKUP'");
    while cluster.try_sql(&node, copies).await.as_deref() != Ok("1") {
        assert!(!run.is_finished(), "{:?}", run.await);
        sleep(Duration::from_millis(200)).await;
    }
    cluster.shell("s2r2", "pkill -CONT -f clickhouse-server").await;
    run.abort();
    eprintln!("---- killed while the servers copy ----");
    patiently(async || create_with_lock(cluster.op_cx(), Kind::Full).await).await.unwrap();
    let backup = list(&cluster).await.remove(0);
    eprintln!("{backup}");
    assert!(objects(&cluster, &format!("{}/_/2/%", backup.name)).await.is_empty(), "a shard was backed up twice");
    let notes = backup.notes.join("\n");
    for note in [
        "s2r2 did not answer before the backup, so rows that it had accepted",
        "rows in Buffer tables on s1r2 that have no table behind them are not in the backup: app.lone",
        "detached tables on s1r2 are not in the backup: app.old",
        "detached parts on s1r1 are not in the backup: app.parts",
        "s1r1 made the backup, and only s1r2 has: user bob",
        "not in the backup, but on s1r1: inner table of app.mine",
        "rows that only s1r2 has are not in the backup: app.appended, app.refreshed",
    ] {
        assert!(notes.contains(note), "{note} is not in\n{notes}");
    }
    let has_collections = version == NEWEST;
    assert_eq!(notes.contains("named collection keys"), !has_collections, "{notes}");
    assert_eq!(cluster.sql("s1r2", "SELECT count() FROM app.lone").await, "2", "their only copy is gone");

    limit(&cluster, 0).await;
    for statement in [
        "DROP DATABASE app ON CLUSTER sim SYNC",
        "DROP DATABASE shared ON CLUSTER sim SYNC",
        "DROP USER app ON CLUSTER sim",
        "DROP NAMED COLLECTION keys ON CLUSTER sim",
    ] {
        everywhere(&cluster, statement).await;
    }
    cluster.sql("s1r2", "DROP USER bob").await;
    limit(&cluster, 4).await;
    let restore = async |cx: OpCx| {
        let wanted = Wanted::default();
        let begun = begin(cx, backup::RESTORE, &wanted.subject(&backup.name), "test", &NoMigrations).await?;
        let (cx, name) = (&begun.cx, &backup.name);
        let plan = backup::restore(cx, &begun.topology, &begun.operation, &place(), name, &wanted).await?;
        begun.execute(&plan).await
    };
    let kill = async {
        // The rows of a small table are there, and those of a large one are not.
        let node = cluster.node("s1r1").await;
        let half = "SELECT count() > 0 FROM app.events WHERE (SELECT count() FROM app.big) = 0";
        while cluster.try_sql(&node, half).await.as_deref() != Ok("1") {
            sleep(Duration::from_millis(100)).await;
        }
        cluster.kill("s1r1").await;
        eprintln!("---- s1r1 is dead ----");
    };
    let (ended, killed) = tokio::join!(restore(cluster.op_cx()), timeout(Duration::from_secs(600), kill));
    eprintln!("{}", ended.unwrap_err());
    killed.unwrap();
    power_on(&cluster, "s1r1").await;
    cluster.eventually("s1r1", "SELECT countIf(is_readonly) FROM system.replicas", "0").await;
    let mut ended = patiently(async || restore(cluster.op_cx()).await).await;
    assert_eq!(rule(&ended), "half-restored");
    let mut emptied = Vec::new();
    // The other shard had to do without its Keeper for a moment too. When its job has failed over that, the next run says so.
    for _ in 0..2 {
        let Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) = &ended else { break };
        for refusal in refusals {
            eprintln!("{refusal:?}");
            assert_eq!(refusal.rule, "half-restored");
            let fix = refusal.fix.as_deref().unwrap();
            let (statement, rest) = fix.split_once("run ").unwrap().1.split_once(" on ").unwrap();
            assert!(statement.starts_with("TRUNCATE TABLE `"), "{fix}");
            let node = rest.split_once(' ').unwrap().0;
            cluster.sql(node, statement).await;
            emptied.push(node.to_owned());
        }
        ended = patiently(async || restore(cluster.op_cx()).await).await;
    }
    ended.unwrap();
    assert!(emptied.contains(&"s1r1".to_owned()) && !emptied.iter().any(|node| node.ends_with("r2")), "{emptied:?}");
    assert_nobody_is_marked(&cluster).await;
    limit(&cluster, 0).await;
    assert_as_filled_with_care(&cluster, has_collections).await;
    drop(bucket);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn special_tables_and_broken_runs_on_the_oldest_version() {
    with_care("backup-care-old", OLDEST).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn special_tables_and_broken_runs_on_the_middle_version() {
    with_care("backup-care-mid", MIDDLE).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn special_tables_and_broken_runs_on_the_newest_version() {
    with_care("backup-care-new", NEWEST).await;
}

/// A table of ten thousand parts, which have ten files each.
async fn many_files(what: &str, version: &str) {
    let cluster = Docker::start(what, version, 1, 1).await;
    let _bucket = Bucket::start(what).await;
    give_role(&cluster).await;
    cluster.sql("s1r1", "CREATE DATABASE app").await;
    let table = "CREATE TABLE app.parts (id UInt64) ENGINE = MergeTree ORDER BY id PARTITION BY id
        SETTINGS max_parts_in_total = 100000, old_parts_lifetime = 1";
    cluster.sql("s1r1", table).await;
    let insert = "INSERT INTO app.parts SELECT number FROM numbers(10000) SETTINGS max_partitions_per_insert_block = 0";
    cluster.sql("s1r1", insert).await;
    create(&cluster.op_cx(), Kind::Full).await.unwrap();
    let backup = list(&cluster).await.remove(0);
    let report = backup::verify(&cluster.op_cx(), &place(), &backup.name, Depth::Objects).await.unwrap();
    assert!(report.is_sound(), "{report}");
    let files = "SELECT num_files FROM system.backups WHERE status = 'BACKUP_CREATED'";
    let files: u64 = cluster.sql("s1r1", files).await.parse().unwrap();
    assert!(files > 90_000, "only {files}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_backup_of_many_files_can_be_checked_on_the_oldest_version() {
    many_files("backup-many-old", OLDEST).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_backup_of_many_files_can_be_checked_on_the_middle_version() {
    many_files("backup-many-mid", MIDDLE).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_backup_of_many_files_can_be_checked_on_the_newest_version() {
    many_files("backup-many-new", NEWEST).await;
}

/// Damage of every kind is found, and `prune` deletes what is old and nothing else.
async fn damage_and_prune(what: &str, version: &str) {
    let cluster = Docker::start(what, version, 2, 1).await;
    let bucket = Bucket::start(what).await;
    give_role(&cluster).await;
    for statement in &SCHEMA[..5] {
        everywhere(&cluster, statement).await;
    }
    let insert = |from: u64| format!("INSERT INTO app.events SELECT number + {from}, 'x' FROM numbers(1000)");
    cluster.sql("s1r1", &insert(0)).await;
    let cx = cluster.op_cx();
    create(&cx, Kind::Full).await.unwrap();
    cluster.sql("s1r1", &insert(5000)).await;
    create(&cx, Kind::Incremental).await.unwrap();
    let [first, second] = <[Backup; 2]>::try_from(list(&cluster).await).unwrap();

    let check = async |depth| {
        let report = backup::verify(&cx, &place(), &second.name, depth).await.unwrap();
        eprintln!("{report}");
        report
    };
    assert!(check(Depth::Contents).await.is_sound());
    let part = format!("{}/1/1/data/app/events/%", first.name);
    let files = objects(&cluster, &part).await;
    assert!(files.len() > 5, "{files:?}");
    let mut found = 0;
    for (nth, file) in files.iter().enumerate() {
        bucket.change("flip", file).await;
        if nth == 0 {
            assert!(check(Depth::Objects).await.is_sound(), "the size is the same");
        }
        let report = check(Depth::Contents).await;
        let name = file.rsplit('/').next().unwrap();
        if report.is_sound() {
            assert!(report.does_not_prove().iter().any(|gap| gap.contains(name)), "{name} is broken: {report}");
        } else {
            found += 1;
        }
        bucket.change("undo", file).await;
    }
    assert!(found > 5, "{files:?}");
    bucket.change("cut", &files[0]).await;
    assert!(check(Depth::Objects).await.problems[0].contains("wrong size"));
    bucket.change("remove", &files[0]).await;
    let report = check(Depth::Objects).await;
    // The objects are named as they are called below the folder of the shard.
    let name = files[0].split_once("/1/1/").unwrap().1;
    assert!(report.problems[0].contains("missing") && report.problems[0].contains(name), "{name}: {report}");
    let refused = create(&cx, Kind::Incremental).await;
    assert_eq!(rule(&refused), "damaged-base");
    bucket.change("undo", &files[0]).await;
    assert!(check(Depth::Contents).await.is_sound());

    // ClickHouse reads the base of a copy where it was before.
    bucket.copy(&objects(&cluster, "%").await, "copy").await;
    let copy = Place::new("http://bucket:9000/backups/copy", None, &ClusterName::new("sim")).unwrap();
    let check_copy = async || {
        let report = backup::verify(&cx, &copy, &second.name, Depth::Contents).await.unwrap();
        eprintln!("{report}");
        report
    };
    let report = check_copy().await;
    assert!(
        report.is_sound() && report.does_not_prove().iter().any(|gap| gap.contains("/backups/prod/sim/")),
        "{report}"
    );
    let data = files.iter().find(|file| file.ends_with("/data.bin")).unwrap();
    let copied = format!("../../copy/sim/{data}");
    bucket.change("flip", &copied).await;
    assert!(check(Depth::Contents).await.is_sound());
    let report = check_copy().await;
    assert!(!report.is_sound() && report.problems[0].contains(&format!("of {}", first.name)), "{report}");
    bucket.change("undo", &copied).await;

    // Things that somebody else has put there, and the remains of a backup that was given up.
    for key in
        ["readme.txt", "manual/full/.backup", "20200101T000000Z-full/1/1/data/x", "20200101T000000Z-full/1/1/.lock"]
    {
        bucket.change("put", key).await;
    }
    create(&cx, Kind::Full).await.unwrap();
    create(&cx, Kind::Incremental).await.unwrap();
    let all = list(&cluster).await;
    assert_eq!(all.len(), 4);
    let mine = format!("{}/mine.txt", first.name);
    bucket.change("put", &mine).await;
    let clean = async |cx: OpCx| backup::prune(&cx, &place(), NonZeroU32::MIN).await?.execute(&cx).await;

    // Nothing goes while the newest full backup is damaged, or the entry of a base is not there.
    let newest = format!("{}/1/1/.backup", all[2].name);
    let entry = format!("catalogue/{}.json", first.name);
    let before = objects(&cluster, "%-full/%").await.len();
    for (key, listed) in [(&newest, 4), (&entry, 3)] {
        bucket.change("flip", key).await;
        bucket.change("remove", key).await;
        let left = objects(&cluster, &format!("{}/%", first.name)).await;
        clean(cluster.op_cx()).await.unwrap();
        assert_eq!(list(&cluster).await.len(), listed);
        assert_eq!(objects(&cluster, &format!("{}/%", first.name)).await, left);
        bucket.change("undo", key).await;
    }
    assert_eq!(objects(&cluster, "%-full/%").await.len(), before - 2, "only the remains are gone");
    clean(cluster.op_cx()).await.unwrap();
    let left: Vec<_> = list(&cluster).await.into_iter().map(|b| b.name).collect();
    assert_eq!(left, [&*first.name, &*all[2].name, &*all[3].name], "an object of somebody else keeps the first one");
    assert_eq!(objects(&cluster, "20200101%").await, Vec::<String>::new());

    bucket.change("remove", &mine).await;
    with_crashes(&cluster, clean).await;
    assert_eq!(list(&cluster).await, all[2..]);
    assert_eq!(objects(&cluster, &format!("{}%", first.name)).await, Vec::<String>::new());
    assert_eq!(objects(&cluster, "%me.txt").await, ["readme.txt"]);
    assert_eq!(objects(&cluster, "manual%").await, ["manual/full/.backup"]);
    let report = backup::verify(&cx, &place(), &all[3].name, Depth::Contents).await.unwrap();
    assert!(report.is_sound(), "prune has broken what it keeps: {report}");

    // A machine without a role is told apart from an empty bucket.
    bucket.change("forget-role", "").await;
    cluster.shell("s1r1", "systemctl restart clickhouse-server").await;
    cluster.eventually("s1r1", "SELECT 1", "1").await;
    let Err(error) = backup::list(&cx, &place()).await else { panic!("it can still read") };
    eprintln!("{error}");
    assert!(error.to_string().contains("s3:ListBucket"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn damage_is_found_and_prune_is_careful_on_the_oldest_version() {
    damage_and_prune("backup-prune-old", OLDEST).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn damage_is_found_and_prune_is_careful_on_the_middle_version() {
    damage_and_prune("backup-prune-mid", MIDDLE).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn damage_is_found_and_prune_is_careful_on_the_newest_version() {
    damage_and_prune("backup-prune-new", NEWEST).await;
}

/// The old cluster is gone with its machines, and the new one runs a newer version.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_backup_moves_into_a_new_cluster_with_a_newer_version() {
    let old = Docker::start("backup-from", OLDEST, 2, 2).await;
    let bucket = Bucket::start("backup-from").await;
    give_role(&old).await;
    fill(&old).await;
    create(&old.op_cx(), Kind::Full).await.unwrap();
    let name = list(&old).await[0].name.clone();
    docker(&["network", "disconnect", &format!("{}-backup-from", prefix()), &bucket.name]).await;
    drop(old);

    let new = Docker::start("backup-to", NEWEST, 2, 2).await;
    bucket.serve("backup-to").await;
    give_role(&new).await;
    let wanted = Wanted::default();
    restore(&new.op_cx(), &operation(&name, &wanted), &name, &wanted).await.unwrap();
    assert_nobody_is_marked(&new).await;
    assert_as_filled(&new).await;
    drop(bucket);
}

const DOCKERFILE: &str = r#"FROM rustfs/rustfs:latest
USER root
RUN apk add --no-cache python3 curl
COPY role.py start.sh break.sh /
ENTRYPOINT ["sh", "/start.sh"]
"#;

const START: &str = "set -e\nmkdir -p /data\nrustfs /data &\npython3 -I /role.py\n";

/// The keys are those of a server that lives as long as the test.
const BREAK: &str = r#"set -e
s3() { curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user "$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY" "$@"; }
at="http://127.0.0.1:9000/backups/prod/sim/$2"
case $1 in
    put) echo mine > /tmp/new; s3 -T /tmp/new "$at" ;;
    undo) s3 -T /tmp/old "$at" ;;
    remove) s3 -X DELETE "$at" ;;
    flip) s3 -o /tmp/old "$at"
        python3 -I -c "
b = bytearray(open('/tmp/old', 'rb').read())
b[len(b) // 2] ^= 1
open('/tmp/new', 'wb').write(b)"
        s3 -T /tmp/new "$at" ;;
    cut) s3 -o /tmp/old "$at"
        head -c 3 /tmp/old > /tmp/new
        s3 -T /tmp/new "$at" ;;
    copy) to=$2; shift 2
        for key in "$@"; do
            s3 -o /tmp/one "http://127.0.0.1:9000/backups/prod/sim/$key"
            s3 -T /tmp/one "http://127.0.0.1:9000/backups/$to/sim/$key"
        done ;;
    forget-role) curl -sS -X DELETE http://127.0.0.1/ ;;
esac
"#;

const ROLE: &str = r#""""Answers like the instance metadata service: a role with credentials that expire."""
import datetime
import http.server
import json
import os
import re
import subprocess
import time

KEY, SECRET = os.environ["RUSTFS_ACCESS_KEY"], os.environ["RUSTFS_SECRET_KEY"]


def s3(service, *args):
    sign = ["--aws-sigv4", "aws:amz:us-east-1:" + service, "--user", KEY + ":" + SECRET]
    return subprocess.run(["curl", "-sS", "--fail-with-body", *sign, *args], capture_output=True, text=True)


while s3("s3", "-X", "PUT", "http://127.0.0.1:9000/backups").returncode:
    time.sleep(0.2)
ROLE_ARN = "arn:aws:iam::000000000000:role/node"
ASSUME = f"Action=AssumeRole&Version=2011-06-15&RoleArn={ROLE_ARN}&RoleSessionName=node&DurationSeconds=43200"
answer = s3("sts", "http://127.0.0.1:9000/", "-d", ASSUME)
if answer.returncode:
    raise SystemExit(answer.stdout + answer.stderr)
field = lambda name: re.search(f"<{name}>(.*?)</{name}>", answer.stdout)[1]
expires = datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=11)
role = {
    "Code": "Success",
    "Type": "AWS-HMAC",
    "AccessKeyId": field("AccessKeyId"),
    "SecretAccessKey": field("SecretAccessKey"),
    "Token": field("SessionToken"),
    "Expiration": expires.strftime("%Y-%m-%dT%H:%M:%SZ"),
}


class Metadata(http.server.BaseHTTPRequestHandler):
    def answer(self):
        body = role and {
            "/latest/api/token": "token",
            "/latest/meta-data/iam/security-credentials": "node",
            "/latest/meta-data/iam/security-credentials/node": json.dumps(role),
            "/latest/meta-data/placement/region": "us-east-1",
            "/latest/meta-data/placement/availability-zone": "us-east-1a",
        }.get(self.path.rstrip("/"))
        self.send_response(200 if body else 404)
        self.send_header("Content-Length", str(len(body or "")))
        self.send_header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
        self.end_headers()
        self.wfile.write((body or "").encode())

    do_GET = do_PUT = answer

    def do_DELETE(self):
        role.clear()
        self.answer()

    def log_message(self, *_):
        pass


print("ready", flush=True)
http.server.ThreadingHTTPServer(("0.0.0.0", 80), Metadata).serve_forever()
"#;

/// The first server of the shard is lost while it restores. Its peers have not fetched a row yet, and only their queues
/// say that there are some.
async fn first_server_is_lost(what: &str, version: &str) {
    let cluster = Docker::start(what, version, 1, 3).await;
    let _bucket = Bucket::start(what).await;
    give_role(&cluster).await;
    for statement in &SCHEMA[..5] {
        everywhere(&cluster, statement).await;
    }
    for table in ["app.events SELECT number, 'x'", "app.big SELECT number, randomString(1000)"] {
        cluster.sql("s1r1", &format!("INSERT INTO {table} FROM numbers(24000)")).await;
    }
    create(&cluster.op_cx(), Kind::Full).await.unwrap();
    let name = list(&cluster).await.remove(0).name;
    everywhere(&cluster, "DROP DATABASE app ON CLUSTER sim SYNC").await;

    // It asks for a password now that the others do not have.
    let password = "<interserver_http_credentials><user>a</user><password>b</password></interserver_http_credentials>";
    let file = "/etc/clickhouse-server/config.d/93-interserver.xml";
    cluster.shell("s1r1", &format!("echo '<clickhouse>{password}</clickhouse>' >{file}")).await;
    cluster.sql("s1r1", "SYSTEM RELOAD CONFIG").await;

    let wanted = Wanted::default();
    let id = operation(&name, &wanted);
    let peers = ["s1r2", "s1r3"];
    let kill = async {
        let queue = "SELECT inserts_in_queue > 0 FROM system.replicas WHERE table = 'events'";
        for peer in peers {
            while cluster.try_sql(&cluster.node(peer).await, queue).await.as_deref() != Ok("1") {
                sleep(Duration::from_millis(100)).await;
            }
        }
        cluster.kill("s1r1").await;
        eprintln!("---- s1r1 is dead ----");
    };
    let cx = cluster.op_cx();
    let (ended, killed) = tokio::join!(restore(&cx, &id, &name, &wanted), timeout(Duration::from_secs(600), kill));
    eprintln!("{}", ended.unwrap_err());
    killed.unwrap();
    let nothing_twice = async || {
        for peer in peers {
            assert_eq!(cluster.sql(peer, "SELECT count() FROM app.events").await, "0", "{peer}");
            let restores =
                "SELECT count() FROM system.backups WHERE id LIKE '%:restore-tables:%' OR id LIKE '%:restore-rows:%'";
            assert_eq!(cluster.sql(peer, restores).await, "0", "{peer} restores what s1r1 has restored");
        }
    };
    let refused = restore(&cx, &id, &name, &wanted).await;
    eprintln!("{}", refused.as_ref().unwrap_err());
    assert_eq!(rule(&refused), "server-away");
    nothing_twice().await;

    // Its machine is destroyed, and somebody starts anew. No server has a row, but Keeper knows of some.
    cluster.lose("s1r1").await;
    cx.keeper.request_remove(&cluster.node("s1r2").await, 1).await.unwrap();
    let new = operation(&name, &wanted);
    let anew = async || restore(&cx, &new, &name, &wanted).await;
    let refused = patiently(anew).await;
    eprintln!("{}", refused.as_ref().unwrap_err());
    assert_eq!(rule(&refused), "table-has-rows");
    nothing_twice().await;

    // The way out that the first refusal names.
    cluster.eventually("s1r2", "SELECT max(active_replicas) FROM system.replicas", "2").await;
    cluster.sql("s1r2", "SYSTEM DROP REPLICA 's1r1'").await;
    for peer in peers {
        cluster.sql(peer, "DROP DATABASE app SYNC").await;
    }
    patiently(anew).await.unwrap();
    for peer in peers {
        for table in ["events", "big"] {
            let rows = format!("SELECT count(), uniqExact(id) FROM app.{table}");
            cluster.eventually(peer, &rows, "24000\t24000").await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn rows_that_only_a_lost_server_had_are_not_restored_twice_on_the_oldest_version() {
    first_server_is_lost("backup-lost-old", OLDEST).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn rows_that_only_a_lost_server_had_are_not_restored_twice_on_the_newest_version() {
    first_server_is_lost("backup-lost-new", NEWEST).await;
}
