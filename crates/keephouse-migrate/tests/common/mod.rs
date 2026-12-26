//! A real cluster in containers: one Keeper and four servers, as one shard (`main`, ch1 and ch2) and
//! as two shards (`wide`, all four). All tests of a binary share it, each with a database and a user
//! of its own.
//!
//! `KH_CLICKHOUSE` chooses the version.
#![allow(dead_code, clippy::unwrap_used, reason = "shared by several test binaries")]

pub mod docs;

use std::collections::BTreeSet;
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::io::Write as _;
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use keephouse_core::sql::{Query, Rows, Sql, ident, literal};
use keephouse_core::{Error, Node, Result, Role};
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::cluster::Target;
use keephouse_migrate::report::Event;
use keephouse_migrate::{Direction, Engine, Listener, Options, Request, Set, Source};
use keephouse_server::{Credentials, DirectSql};
pub use keephouse_testkit::docker::blocking::{docker_ok as docker, put as put_file};
use serde_json::Value;
use tokio::sync::{Notify, RwLock, RwLockReadGuard, RwLockWriteGuard, Semaphore, SemaphorePermit};

pub fn version() -> String {
    std::env::var("KH_CLICKHOUSE").unwrap_or_else(|_| "26.12.5.12".into())
}

#[allow(clippy::print_stderr)]
pub fn rules(error: Error) -> Vec<String> {
    // Shown when the test fails.
    eprintln!("{error}");
    match error {
        Error::Refused(refusals) | Error::Halted { refusals, .. } => refusals.into_iter().map(|r| r.rule).collect(),
        other => panic!("{other}"),
    }
}

pub struct Servers {
    prefix: String,
    ports: Mutex<[u16; 4]>,
    /// Whoever stops a server has it for itself.
    calm: RwLock<()>,
}

/// The servers are small, so only so many tests use them at a time.
static SEATS: Semaphore = Semaphore::const_new(16);

static SERVERS: LazyLock<Servers> = LazyLock::new(Servers::start);

const KEEPER: &str = "<clickhouse><logger><level>warning</level><console>1</console></logger>
<listen_host>0.0.0.0</listen_host><keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>
<log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
<snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
<coordination_settings><force_sync>false</force_sync></coordination_settings>
<raft_configuration><server><id>1</id><hostname>k</hostname><port>9234</port></server></raft_configuration>
</keeper_server></clickhouse>";

fn config(number: usize) -> String {
    let replica = |n: usize| format!("<replica><host>ch{n}</host><port>9000</port></replica>");
    let shard =
        |a, b| format!("<shard><internal_replication>true</internal_replication>{}{}</shard>", replica(a), replica(b));
    let quiet: String = [
        "trace_log",
        "text_log",
        "metric_log",
        "latency_log",
        "asynchronous_metric_log",
        "processors_profile_log",
        "query_thread_log",
        "query_views_log",
        "opentelemetry_span_log",
        "asynchronous_insert_log",
        "session_log",
        "query_metric_log",
        "aggregated_zookeeper_log",
        "zookeeper_log",
        "error_log",
        "transposed_metric_log",
        "background_schedule_pool_log",
    ]
    .iter()
    .map(|name| format!("<{name} remove=\"1\"/>"))
    .collect();
    // The limit is above that of the container, because the server counts the pages of its own program.
    format!(
        "<clickhouse><listen_host>0.0.0.0</listen_host><interserver_http_host>ch{number}</interserver_http_host>
<zookeeper><node><host>k</host><port>9181</port></node><session_timeout_ms>10000</session_timeout_ms></zookeeper>
<macros><shard>0{}</shard><replica>r{}</replica></macros>
<distributed_ddl><path>/clickhouse/task_queue/ddl</path><pool_size>8</pool_size></distributed_ddl>
<remote_servers><main>{}</main><other>{}</other><wide>{}{}</wide></remote_servers>
<max_server_memory_usage>1800000000</max_server_memory_usage><mark_cache_size>50000000</mark_cache_size>
<background_schedule_pool_size>64</background_schedule_pool_size>{quiet}</clickhouse>",
        number.div_ceil(2),
        (number + 1) % 2 + 1,
        shard(1, 2),
        shard(3, 4),
        shard(1, 2),
        shard(3, 4),
    )
}

const USERS: &str = "<clickhouse><users><default><access_management>1</access_management></default></users>
<profiles><default><fsync_metadata>0</fsync_metadata></default></profiles></clickhouse>";

impl Servers {
    fn start() -> Self {
        let base = std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-migrate".into());
        let prefix = format!("{base}-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let names: Vec<String> = ["k", "ch1", "ch2", "ch3", "ch4"].iter().map(|n| format!("{prefix}-{n}")).collect();
        // Removes everything when this process ends, however it ends: its input closes then.
        let clean = format!("cat; docker rm -f -v {}; docker network rm {prefix}", names.join(" "));
        let mut reaper = Command::new("sh");
        std::os::unix::process::CommandExt::process_group(&mut reaper, 0);
        let reaper =
            reaper.args(["-c", &clean]).stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn();
        std::mem::forget(reaper.unwrap());

        docker(&["network", "create", &prefix]);
        let image = format!("clickhouse/clickhouse-server:{}", version());
        let limits = ["--memory=1500m", "--cpus=2", "--network", &prefix];
        let run = |name: &str, alias: &str, more: &[&str], command: &[&str]| {
            let mut args = vec!["create", "--name", name, "--hostname", alias, "--network-alias", alias];
            args.extend(limits);
            args.extend(more);
            args.push(&image);
            args.extend(command);
            docker(&args);
        };
        run(&names[0], "k", &["--entrypoint", "clickhouse-keeper"], &["--config-file=/k.xml"]);
        put_file(&names[0], "/k.xml", KEEPER);
        docker(&["start", &names[0]]);
        for (number, name) in names.iter().enumerate().skip(1) {
            run(name, &format!("ch{number}"), &["-p", "127.0.0.1::8123", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1"], &[]);
            put_file(name, "/etc/clickhouse-server/config.d/zz.xml", &config(number));
            put_file(name, "/etc/clickhouse-server/users.d/zz.xml", USERS);
        }
        docker(&["start", &names[1], &names[2], &names[3], &names[4]]);
        let this = Self { prefix, ports: Mutex::new([0; 4]), calm: RwLock::new(()) };
        for number in 1..=4 {
            this.wait(number);
        }
        this
    }

    pub fn container(&self, number: usize) -> String {
        format!("{}-ch{number}", self.prefix)
    }

    /// Until it serves and has its Keeper. Docker gives it another port each time it starts.
    fn wait(&self, number: usize) {
        let start = Instant::now();
        loop {
            let port = docker(&["port", &self.container(number), "8123/tcp"]);
            let port: u16 = port.lines().next().unwrap().rsplit(':').next().unwrap().parse().unwrap();
            let ready = std::net::TcpStream::connect(("127.0.0.1", port)).and_then(|mut stream| {
                stream.set_read_timeout(Some(Duration::from_secs(2)))?;
                stream
                    .write_all(b"GET /?query=SELECT+count()+FROM+system.zookeeper+WHERE+path='/' HTTP/1.0\r\n\r\n")?;
                let mut text = String::new();
                std::io::Read::read_to_string(&mut stream, &mut text).map(|_| text.starts_with("HTTP/1.0 200"))
            });
            if ready.unwrap_or(false) {
                self.ports.lock().unwrap()[number - 1] = port;
                return;
            }
            assert!(start.elapsed() < Duration::from_secs(120), "ch{number} does not start");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    pub fn kill(&self, number: usize) {
        docker(&["kill", &self.container(number)]);
    }

    pub fn revive(&self, number: usize) {
        docker(&["start", &self.container(number)]);
        self.wait(number);
    }

    fn port(&self, number: usize) -> u16 {
        self.ports.lock().unwrap()[number - 1]
    }
}

pub fn node(name: &str) -> Node {
    Node { roles: [Role::Server].into(), ..Node::new(name, "test", name) }
}

/// When a program dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum When {
    Before,
    /// The request is on its way, and nobody waits for the reply.
    During,
    After,
}

/// At which of the statements that change something a program dies.
#[derive(Debug, Clone)]
pub enum Crash {
    At(When, usize),
    /// Once at each that it has not died at before, over all its runs.
    Each(Arc<Deaths>),
}

#[derive(Debug)]
pub struct Deaths {
    pub when: When,
    /// Each of so many scenes takes some of the statements.
    pub parts: u64,
    pub part: u64,
    /// Keeps the same statement on the way up and down apart.
    pub way: Direction,
    pub died_at: Mutex<BTreeSet<String>>,
}

impl Deaths {
    fn dies_at(&self, node: &Node, query: &Query) -> bool {
        // A mark at the end of a statement differs from run to run.
        let what = match record(query) {
            Some(record) => format!("{:?}: {} {}", self.way, record["event"].as_str().unwrap(), record["step"]),
            None => {
                // The scenes are on clusters with different names.
                let sql = match query.sql.split_once(" ON CLUSTER '") {
                    Some((before, after)) => format!("{before}{}", after.split_once('\'').unwrap().1),
                    None => query.sql.clone(),
                };
                format!("{:?}: {}", self.way, sql.chars().take(30).collect::<String>())
            }
        };
        // Without the host, which is another one when the first is slow to answer. Else no scene might die there.
        let mut hasher = DefaultHasher::new();
        what.hash(&mut hasher);
        let is_mine = hasher.finish() % self.parts == self.part;
        let place = if record(query).is_some() { what } else { format!("{what} on {}", node.name) };
        is_mine && self.died_at.lock().unwrap().insert(place)
    }
}

/// The record that this statement writes into the ledger.
pub fn record(query: &Query) -> Option<Value> {
    let (_, row) = query.sql.strip_prefix("INSERT INTO keephouse.migrations ")?.split_once("FORMAT JSONEachRow ")?;
    Some(serde_json::from_str(row).unwrap())
}

/// The statement without the row of a record, which often quotes another statement.
pub fn text(query: &Query) -> &str {
    query.sql.split_once(" FORMAT JSONEachRow ").map_or(&query.sql, |(text, _)| text)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nap {
    /// At this question after the first record in the ledger.
    Question(usize),
    /// Between the record that announces this step and its statement.
    Step(usize),
}

/// The way to the servers, on which things can be made to go wrong.
#[derive(Default)]
pub struct Wire {
    pub user: String,
    pub crash: Option<Crash>,
    pub crashed: Notify,
    pub count: AtomicUsize,
    pub turn: AtomicUsize,
    /// Break the connection after the server has the statement, for statements with this text.
    pub lose_reply_of: Mutex<Option<String>>,
    /// Break the connection to this host before it has the statement with this text.
    pub drop_request: Mutex<Option<(String, String)>>,
    /// The server refuses to store records of this event.
    pub refused_event: Option<&'static str>,
    /// Nothing gets through any more from the first statement on that begins with this text.
    pub cut_at: Option<String>,
    pub is_cut: AtomicBool,
    /// Die at the first statement that begins with this text.
    pub die_at: Option<(When, String)>,
    /// Stop the whole thread at this point, for this long.
    pub freeze: Option<(Nap, Duration)>,
    pub questions: AtomicUsize,
    pub recorded: AtomicBool,
    pub frozen: AtomicBool,
    /// Every statement that changes something, with the host it went to.
    pub sent: Mutex<Vec<(String, String)>>,
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Each statement has a connection of its own, and many tests at once can use up the ports of this machine. The statement
/// was not sent then, and some seconds later there are free ones.
async fn with_a_port<'a, T>(ask: impl Fn() -> BoxFuture<'a, Result<T>> + Send) -> Result<T> {
    let start = Instant::now();
    loop {
        let answer = ask().await;
        let has_none = answer.as_ref().is_err_and(|e| e.to_string().contains("Can't assign requested address"));
        if !has_none || start.elapsed() > Duration::from_secs(60) {
            return answer;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

impl Wire {
    fn client(&self, node: &Node) -> (String, DirectSql) {
        let number = match node.name.strip_prefix("any:") {
            // A load balancer.
            Some(hosts) => {
                let hosts: Vec<usize> = hosts.split(',').map(|n| n.parse().unwrap()).collect();
                hosts[self.turn.fetch_add(1, Ordering::SeqCst) % hosts.len()]
            }
            None => node.name.strip_prefix("ch").unwrap().parse().unwrap(),
        };
        let credentials = Credentials::new(&self.user, None).unwrap();
        (format!("ch{number}"), DirectSql::plain(SERVERS.port(number), credentials).unwrap())
    }

    fn passes(&self, node: &Node) -> Result<()> {
        if self.is_cut.load(Ordering::SeqCst) {
            return Err(broken(node));
        }
        Ok(())
    }

    fn nap(&self, now: Nap) {
        if let Some((_, time)) = self.freeze.filter(|(at, _)| *at == now) {
            self.frozen.store(true, Ordering::SeqCst);
            std::thread::sleep(time);
        }
    }

    fn local(node: &Node) -> Node {
        Node { host: "127.0.0.1".into(), ..node.clone() }
    }
}

#[async_trait]
impl Sql for Wire {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        if self.recorded.load(Ordering::SeqCst) {
            self.nap(Nap::Question(self.questions.fetch_add(1, Ordering::SeqCst) + 1));
        }
        self.passes(node)?;
        let (client, node) = (self.client(node).1, Self::local(node));
        with_a_port(|| client.query(&node, query)).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        // How many beats there are depends on the servers' mood.
        let record = record(query);
        let beat = record.as_ref().is_some_and(|r| r["event"] == "beat");
        let dies = match &self.crash {
            Some(Crash::At(when, at)) if !beat && self.count.fetch_add(1, Ordering::SeqCst) + 1 == *at => Some(*when),
            Some(Crash::Each(deaths)) if !beat && deaths.dies_at(node, query) => Some(deaths.when),
            _ => None,
        };
        let chosen = self.die_at.as_ref().filter(|(_, text)| query.sql.starts_with(text.as_str()));
        let dies = dies.or(chosen.map(|(when, _)| *when));
        if dies == Some(When::Before) {
            self.crashed.notify_one();
            std::future::pending::<()>().await;
        }
        let dropped =
            |(host, text): &mut (String, String)| node.name == *host && self::text(query).contains(text.as_str());
        if self.drop_request.lock().unwrap().take_if(dropped).is_some() {
            return Err(broken(node));
        }
        if record.as_ref().is_some_and(|r| self.refused_event.is_some_and(|event| r["event"] == event)) {
            let message = "Not enough space".into();
            return Err(Error::Sql { node: node.name.clone(), code: Some(243), message });
        }
        if self.cut_at.as_ref().is_some_and(|text| query.sql.starts_with(text)) {
            self.is_cut.store(true, Ordering::SeqCst);
        }
        self.passes(node)?;
        if query.sql.starts_with("INSERT INTO keephouse.") {
            self.recorded.store(true, Ordering::SeqCst);
        }
        let (host, client) = self.client(node);
        self.sent.lock().unwrap().push((host, query.sql.clone()));
        let node = Self::local(node);
        if dies == Some(When::During) {
            let _ = tokio::time::timeout(Duration::from_millis(3), client.execute(&node, query)).await;
            self.crashed.notify_one();
            std::future::pending::<()>().await;
        }
        let answer = with_a_port(|| client.execute(&node, query)).await;
        if dies == Some(When::After) {
            self.crashed.notify_one();
            std::future::pending::<()>().await;
        }
        if let Some(intent) = record.filter(|r| r["event"] == "intent") {
            self.nap(Nap::Step(usize::try_from(intent["step"].as_u64().unwrap()).unwrap()));
        }
        let lose = self.lose_reply_of.lock().unwrap().take_if(|lost| text(query).contains(lost.as_str())).is_some();
        if lose {
            return Err(broken(&node));
        }
        answer
    }
}

pub fn broken(node: &Node) -> Error {
    Error::Sql { node: node.name.clone(), code: None, message: "the connection broke".into() }
}

/// What becomes of a statement that changes something.
pub enum Verdict {
    Passes,
    /// It goes to the server when this is done.
    Waits(BoxFuture<'static, ()>),
    /// The server never gets it.
    FailsBefore(Error),
    /// The server does it, and the program hears this instead.
    FailsAfter(Error),
}

/// A way to the servers on which the test decides about each of these statements.
struct Tap<F>(Arc<dyn Sql>, F);

pub fn tap(sql: Arc<dyn Sql>, judge: impl Fn(&Node, &Query) -> Verdict + Send + Sync + 'static) -> Arc<dyn Sql> {
    Arc::new(Tap(sql, judge))
}

#[async_trait]
impl<F: Fn(&Node, &Query) -> Verdict + Send + Sync> Sql for Tap<F> {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.0.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        match (self.1)(node, query) {
            Verdict::Passes => {}
            Verdict::Waits(until) => until.await,
            Verdict::FailsBefore(error) => return Err(error),
            Verdict::FailsAfter(error) => return self.0.execute(node, query).await.and(Err(error)),
        }
        self.0.execute(node, query).await
    }
}

/// Whether this is one of the statements with this text, of which so many are left.
pub fn is_one_of(query: &Query, sought: &str, left: &AtomicUsize) -> bool {
    text(query).contains(sought) && left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok()
}

pub enum Calm {
    Shared(RwLockReadGuard<'static, ()>),
    Alone(RwLockWriteGuard<'static, ()>),
}

/// A view of `t` that writes into a table.
pub const VIEW: &str = "CREATE TABLE seen (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
                        CREATE MATERIALIZED VIEW reader TO seen AS SELECT id FROM t;";

/// A database, a user that has it as its default, and a folder of migrations.
pub struct Scene {
    pub name: String,
    pub cluster: Option<String>,
    hosts: Vec<usize>,
    pub folder: tempfile::TempDir,
    pub events: Arc<Mutex<Vec<Event>>>,
    pub calm: Calm,
    seat: SemaphorePermit<'static>,
}

impl Scene {
    /// With one shard of two replicas.
    pub async fn new(name: &str) -> Self {
        Self::build(name, Some("main"), &[1, 2], "Atomic", false).await
    }

    /// The same on ch3 and ch4. Not together with [`Self::wide`]: the ledger would be another one.
    pub async fn other(name: &str) -> Self {
        Self::build(name, Some("other"), &[3, 4], "Atomic", false).await
    }

    /// With two shards of two replicas, and nothing else running: two clusters that share hosts must not
    /// create the ledger at the same time.
    pub async fn wide(name: &str) -> Self {
        Self::build(name, Some("wide"), &[1, 2, 3, 4], "Atomic", true).await
    }

    /// With nothing else running, so that servers can be stopped.
    pub async fn alone(name: &str) -> Self {
        Self::build(name, Some("main"), &[1, 2], "Atomic", true).await
    }

    /// In a database with the engine `Replicated`, over `hosts`. Nothing else runs, as above.
    pub async fn replicated(name: &str, hosts: &[usize]) -> Self {
        let engine = format!("Replicated('/databases/{name}', '{{shard}}', '{{replica}}')");
        Self::build(name, None, hosts, &engine, true).await
    }

    /// The same over `main`, by the name of that cluster.
    pub async fn replicated_in_main(name: &str) -> Self {
        let engine = format!("Replicated('/databases/{name}', '{{shard}}', '{{replica}}')");
        Self::build(name, Some("main"), &[1, 2], &engine, false).await
    }

    async fn build(name: &str, cluster: Option<&str>, hosts: &[usize], engine: &str, alone: bool) -> Self {
        let seat = SEATS.acquire().await.unwrap();
        let servers = tokio::task::spawn_blocking(|| &*SERVERS).await.unwrap();
        let calm =
            if alone { Calm::Alone(servers.calm.write().await) } else { Calm::Shared(servers.calm.read().await) };
        let this = Self {
            name: name.into(),
            cluster: cluster.map(str::to_owned),
            hosts: hosts.to_vec(),
            folder: tempfile::tempdir().unwrap(),
            events: Arc::default(),
            calm,
            seat,
        };
        for host in hosts {
            this.root(*host, &format!("CREATE DATABASE {} ENGINE = {engine}", ident(name))).await;
            let name = ident(name);
            this.root(*host, &format!("CREATE USER {name} DEFAULT DATABASE {name}")).await;
            this.root(*host, &format!("GRANT CURRENT GRANTS ON *.* TO {name}")).await;
        }
        this
    }

    /// Wait until the run that goes on meanwhile says this. If it has failed, it never will.
    pub async fn until(&self, what: impl Fn(&Event) -> bool) {
        loop {
            {
                let events = self.events.lock().unwrap();
                if events.iter().any(&what) {
                    return;
                }
                let failed = events.iter().any(|event| matches!(event, Event::Failed { .. }));
                assert!(!failed, "the run ended too early: {events:#?}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until a statement of this migration was sent and is not done yet.
    pub async fn until_at_work(&self, migration: &str) {
        self.until(|event| matches!(event, Event::StepWaiting { id, .. } if id.migration == migration)).await;
    }

    /// Drop everything, because the servers have little memory for the tables of many scenes.
    pub async fn end(self) {
        for host in &self.hosts {
            self.root(*host, &format!("DROP DATABASE {} SYNC", ident(&self.name))).await;
        }
    }

    pub async fn root(&self, host: usize, sql: &str) {
        let client = DirectSql::plain(SERVERS.port(host), Credentials::new("default", None).unwrap()).unwrap();
        let (node, query) = (Wire::local(&node("root")), Query::new(sql));
        with_a_port(|| client.execute(&node, &query)).await.unwrap();
    }

    /// Say this to the Keeper of all servers. Its client reports success whatever happens.
    pub fn keeper(&self, command: &str) -> String {
        let client = ["clickhouse", "keeper-client", "-h", "k", "-p", "9181", "-q", command];
        docker(&[&["exec", &SERVERS.container(1)], &client[..]].concat())
    }

    /// The lock of an operation on the nodes, in the cluster `main`. `beat` rises with every sign of life.
    pub fn lock_nodes(&self, beat: u32) {
        let holder =
            format!(r#"{{"run":"r","operation":"replace-node ch2","place":"ops-1","step":"s","beat":{beat}}}"#);
        for (path, value) in [("/keephouse", "-"), ("/keephouse/main", "-"), ("/keephouse/main/lock", &holder)] {
            self.keeper(&format!("create '{path}' {}", literal(value)));
        }
        self.keeper(&format!("set '/keephouse/main/lock' {}", literal(&holder)));
        assert!(self.keeper("get '/keephouse/main/lock'").contains("replace-node"));
    }

    pub fn free_nodes(&self) {
        self.keeper("rm '/keephouse/main/lock'");
    }

    pub fn servers(&self) -> &'static Servers {
        &SERVERS
    }

    pub fn file(&self, name: &str, text: &str) {
        std::fs::write(self.folder.path().join(name), text).unwrap();
    }

    pub fn set(&self) -> Set {
        Set::read(&[Source { scope: None, folder: self.folder.path().into() }]).unwrap()
    }

    pub fn wire(&self) -> Wire {
        Wire { user: self.name.clone(), ..Wire::default() }
    }

    pub fn target(&self, wire: Arc<dyn Sql>) -> Target {
        let nodes = self.hosts.iter().map(|n| node(&format!("ch{n}"))).collect();
        Target { sql: wire, nodes, cluster: self.cluster.clone() }
    }

    /// One address that leads to another host each time.
    pub fn balanced(&self, wire: Arc<Wire>) -> Target {
        let hosts: Vec<String> = self.hosts.iter().map(ToString::to_string).collect();
        Target { sql: wire, nodes: vec![node(&format!("any:{}", hosts.join(",")))], cluster: self.cluster.clone() }
    }

    pub fn options(&self) -> Options {
        // Short, but longer than a busy test machine may stall.
        Options { lease: Duration::from_secs(15), patience: Duration::from_secs(20), ..Options::default() }
    }

    pub fn listener(&self) -> Listener {
        let events = self.events.clone();
        Arc::new(move |event| events.lock().unwrap().push(event.clone()))
    }

    pub async fn engine(&self) -> Engine {
        self.engine_with(self.target(Arc::new(self.wire())), self.options()).await
    }

    pub async fn engine_with(&self, target: Target, options: Options) -> Engine {
        Engine::connect(target, options, self.listener()).await.unwrap()
    }

    pub async fn apply(&self) -> Result<Vec<String>> {
        self.engine().await.apply(&self.set(), &Request::default(), None).await
    }

    /// The reasons for which a plan is refused.
    pub async fn refusals(&self) -> Vec<String> {
        let plan = self.engine().await.plan(&self.set(), &Request::default()).await.unwrap();
        plan.refusals.into_iter().map(|r| r.rule).collect()
    }

    /// Run until the program "dies". `None` if it reached its end before.
    pub async fn crash(&self, request: &Request, crash: Crash) -> Option<Arc<Wire>> {
        let wire = Arc::new(Wire { crash: Some(crash), ..self.wire() });
        let engine = self.engine_with(self.target(wire.clone()), self.options()).await;
        let set = self.set();
        tokio::select! {
            done = engine.apply(&set, request, None) => match done {
                Ok(_) => None,
                Err(error) => panic!("{request:?}: {error}\n{:#?}", self.events.lock().unwrap()),
            },
            () = wire.crashed.notified() => Some(wire.clone()),
        }
    }

    /// Run until the program "dies" at the first statement that begins with this text.
    pub async fn die_at(&self, when: When, text: &str) {
        let wire = Arc::new(Wire { die_at: Some((when, text.to_owned())), ..self.wire() });
        let engine = self.engine_with(self.target(wire.clone()), self.options()).await;
        let (set, request) = (self.set(), Request::default());
        tokio::select! {
            done = engine.apply(&set, &request, None) => panic!("it did not die: {done:?}"),
            () = wire.crashed.notified() => {}
        }
    }

    /// With `host` left behind.
    pub async fn engine_without(&self, host: &str) -> Engine {
        let options = Options { leave_behind: vec![host.to_owned()], ..self.options() };
        self.engine_with(self.target(Arc::new(self.wire())), options).await
    }

    /// The rules by which a run was refused or stopped.
    pub async fn stopped_by(&self) -> Vec<String> {
        rules(self.apply().await.unwrap_err())
    }

    /// The first value of the first row, on each host.
    pub async fn ask(&self, sql: &str) -> Vec<Value> {
        let wire = self.wire();
        let mut found = Vec::new();
        for host in &self.hosts {
            let rows = wire.query(&node(&format!("ch{host}")), &Query::new(sql)).await.unwrap();
            found.push(rows.rows.first().map_or(Value::Null, |row| row[0].clone()));
        }
        found
    }

    /// How often the servers ran a statement with this text that did not fail.
    pub async fn ran(&self, text: &str) -> u64 {
        let mut count = 0;
        for host in &self.hosts {
            self.run(*host, "SYSTEM FLUSH LOGS query_log").await;
        }
        let user = literal(&self.name);
        let sql = format!(
            "SELECT count() FROM system.query_log WHERE type = 'QueryFinish' AND startsWith(query, {}) \
             AND initial_user = {user}",
            literal(text)
        );
        for answer in self.ask(&sql).await {
            count += answer.as_u64().unwrap();
        }
        count
    }

    pub async fn run(&self, host: usize, sql: &str) {
        let done = self.wire().execute(&node(&format!("ch{host}")), &Query::new(sql)).await;
        done.unwrap_or_else(|error| panic!("{sql} on ch{host}: {error}"));
    }

    /// Every host has the rows. This does not wait for merges, which 26.12 puts off for a minute after a start.
    pub async fn sync(&self, table: &str) {
        for host in &self.hosts {
            self.run(*host, &format!("SYSTEM SYNC REPLICA {} LIGHTWEIGHT", ident(table))).await;
        }
    }

    /// Merge the whole table, which has to be allowed. A merge that runs already is in the way for a moment.
    pub async fn merge(&self, host: usize, table: &str) {
        let merge = format!("OPTIMIZE TABLE {table} FINAL SETTINGS optimize_throw_if_noop = 1, alter_sync = 2");
        let start = Instant::now();
        while let Err(error) = self.wire().execute(&node(&format!("ch{host}")), &Query::new(&merge)).await {
            assert!(start.elapsed() < Duration::from_secs(60), "{merge} on ch{host}: {error}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    pub async fn catch_up(&self) -> CatchUp {
        CatchUp::connect(self.target(Arc::new(self.wire())), self.options(), self.listener()).await.unwrap()
    }

    /// Every host has the table, they are replicas of each other, and nothing is left to do.
    pub async fn same_everywhere(&self, table: &str) {
        let table = literal(table);
        for sql in [
            format!(
                "SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = {table}"
            ),
            format!(
                "SELECT toUInt32(total_replicas) FROM system.replicas WHERE database = currentDatabase() \
                 AND table = {table}"
            ),
        ] {
            let answers = self.ask(&sql).await;
            assert!(answers[0] != Value::Null && answers.iter().all(|a| *a == answers[0]), "{sql}: {answers:?}");
        }
    }
}
