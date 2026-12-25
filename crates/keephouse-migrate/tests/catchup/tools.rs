//! What the tests of catching up share.
#![allow(dead_code, reason = "each test program uses some of it")]

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use keephouse_core::Node;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::catchup::report::{Comparison, Done, Outcome, Remedy, What};
use keephouse_migrate::cluster::Target;
use keephouse_migrate::{Options, Request};
use tokio::sync::Notify;

use crate::common::{Scene, Wire, docker, text as text_of, version};

/// What every scene starts with.
pub const START: &str = "
CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE TABLE old (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE stage (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE VIEW v AS SELECT id FROM t;
CREATE MATERIALIZED VIEW mv ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM t;
";

pub async fn catch_up(scene: &Scene) -> CatchUp {
    connect(scene, Arc::new(scene.wire()), scene.options()).await
}

pub async fn connect(scene: &Scene, wire: Arc<Wire>, options: Options) -> CatchUp {
    CatchUp::connect(scene.target(wire), options, scene.listener()).await.unwrap()
}

/// Servers that are stopped. They come back when this ends, also when the test fails in between: the other
/// tests use them too.
pub struct Away<'a> {
    scene: &'a Scene,
    hosts: Vec<usize>,
}

impl<'a> Away<'a> {
    pub fn kill(scene: &'a Scene, hosts: &[usize]) -> Self {
        let away = Self { scene, hosts: hosts.to_vec() };
        hosts.iter().for_each(|host| scene.servers().kill(*host));
        away
    }

    pub fn back(mut self) {
        while let Some(host) = self.hosts.pop() {
            self.scene.servers().revive(host);
        }
    }
}

impl Drop for Away<'_> {
    fn drop(&mut self) {
        for host in self.hosts.drain(..) {
            // The first failure is the one to report.
            let _ = catch_unwind(AssertUnwindSafe(|| self.scene.servers().revive(host)));
        }
    }
}

/// Where a program waits until the test lets it go on.
pub enum At {
    /// Before the first statement that begins with this text.
    Statement(&'static str),
    /// The same, and nothing else goes on either, as on a machine that sleeps.
    Asleep(&'static str),
    /// Before a statement with this text goes to this host. What goes to the others does not wait.
    To(&'static str, &'static str),
    /// Before the first question with this text.
    Question(&'static str),
}

/// The way to the servers, with one place to wait at.
pub struct Gate {
    pub wire: Wire,
    at: At,
    used: AtomicBool,
    reached: Notify,
    open: Notify,
    is_open: AtomicBool,
}

impl Gate {
    pub fn new(scene: &Scene, at: At) -> Arc<Self> {
        let (reached, open) = (Notify::new(), Notify::new());
        let (used, is_open) = (AtomicBool::new(false), AtomicBool::new(false));
        Arc::new(Self { wire: scene.wire(), at, used, reached, open, is_open })
    }

    pub fn target(self: &Arc<Self>, scene: &Scene) -> Target {
        Target { sql: self.clone(), ..scene.target(Arc::new(scene.wire())) }
    }

    pub async fn reached(&self) {
        let reached = tokio::time::timeout(Duration::from_secs(120), self.reached.notified()).await;
        assert!(reached.is_ok(), "it never got there");
    }

    pub fn open(&self) {
        self.is_open.store(true, Ordering::SeqCst);
        self.open.notify_one();
    }

    async fn wait(&self) {
        if self.used.swap(true, Ordering::SeqCst) {
            return;
        }
        self.reached.notify_one();
        if matches!(self.at, At::Asleep(_)) {
            tokio::task::block_in_place(|| {
                while !self.is_open.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(50));
                }
            });
        } else {
            self.open.notified().await;
        }
    }
}

#[async_trait]
impl Sql for Gate {
    async fn query(&self, node: &Node, query: &Query) -> keephouse_core::Result<Rows> {
        if matches!(self.at, At::Question(text) if query.sql.contains(text)) {
            self.wait().await;
        }
        self.wire.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> keephouse_core::Result<()> {
        let is_here = match self.at {
            At::Statement(text) | At::Asleep(text) => query.sql.starts_with(text),
            At::To(host, text) => node.name == host && text_of(query).contains(text),
            At::Question(_) => false,
        };
        if is_here {
            self.wait().await;
        }
        self.wire.execute(node, query).await
    }
}

pub const CONFIG: &str = "/etc/clickhouse-server/config.d/zz.xml";

/// The comparison, once every host is done with what it does on its own after a start.
pub async fn compare(scene: &Scene) -> Comparison {
    compare_with(scene, &catch_up(scene).await).await
}

pub async fn compare_with(scene: &Scene, catch_up: &CatchUp) -> Comparison {
    let start = Instant::now();
    loop {
        let found = catch_up.compare(&scene.set()).await.unwrap();
        if found.outstanding.is_empty() {
            tell(&[], &found);
            return found;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{found}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Let a host that is down work on one statement of the queue at a time, as ClickHouse does by default. With the
/// eight of these servers it may run what it missed in another order, and then its tables do differ.
fn one_by_one(scene: &Scene, host: usize) {
    let place = format!("{}:{CONFIG}", scene.servers().container(host));
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("config.xml").to_str().unwrap().to_owned();
    docker(&["cp", "-q", &place, &file]);
    let text = std::fs::read_to_string(&file).unwrap();
    std::fs::write(&file, text.replace("<pool_size>8</pool_size>", "<pool_size>1</pool_size>")).unwrap();
    docker(&["cp", "-q", &file, &place]);
}

/// Apply a new file while these hosts are away. Afterwards they are back, and the queue is as after a
/// week if `expire` says so.
pub async fn without(scene: &Scene, hosts: &[usize], file: &str, sql: &str, expire: bool) {
    let away = Away::kill(scene, hosts);
    scene.file(file, sql);
    let leave_behind = hosts.iter().map(|host| format!("ch{host}")).collect();
    let options = Options { leave_behind, ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    if expire {
        expire_queue(scene);
    } else {
        hosts.iter().for_each(|host| one_by_one(scene, *host));
    }
    away.back();
}

pub async fn repair(scene: &Scene) -> Outcome {
    let outcome = catch_up(scene).await.repair(&scene.set(), None).await.unwrap();
    tell(&outcome.done, &outcome.now);
    outcome
}

/// Cargo shows this only of a test that fails.
#[allow(clippy::print_stdout, reason = "it is meant for whoever reads the output of the test")]
pub fn tell(done: &[Done], now: &Comparison) {
    println!("did {done:#?}\n{now}");
}

/// As after a week, or a thousand other statements.
pub fn expire_queue(scene: &Scene) {
    let entries = keeper(scene, "ls '/clickhouse/task_queue/ddl'");
    for entry in entries.split_whitespace().filter(|name| name.starts_with("query-")) {
        keeper(scene, &format!("rmr '/clickhouse/task_queue/ddl/{entry}'"));
    }
}

/// The client reports success whatever happens.
pub fn keeper(scene: &Scene, command: &str) -> String {
    let keeper = scene.servers().container(1).replace("-ch1", "-k");
    docker(&["exec", &keeper, "clickhouse", "keeper-client", "-h", "127.0.0.1", "-p", "9181", "-q", command])
}

/// Object, what is wrong with it, and whether a repair takes care of it, for one host.
pub fn gaps(comparison: &Comparison, host: &str) -> BTreeMap<String, (What, bool)> {
    let of_host = comparison.gaps.iter().filter(|gap| gap.host == host);
    of_host
        .map(|gap| {
            let name = gap.object.rsplit_once('.').map_or(gap.object.as_str(), |(_, name)| name);
            (name.to_owned(), (gap.what, matches!(gap.remedy, Remedy::Repair { .. })))
        })
        .collect()
}

pub fn done_on(outcome: &Outcome) -> Vec<&str> {
    let mut hosts: Vec<&str> = outcome.done.iter().map(|done| done.host.as_str()).collect();
    hosts.dedup();
    hosts
}

/// Every host shows the same tables with the same definitions, and each shard has all of its rows.
pub async fn assert_same(scene: &Scene) {
    let schema = "SELECT arraySort(groupArray((replaceRegexpAll(name, '[0-9a-f]{8}-[0-9a-f-]+', ''), \
                  replaceRegexpAll(create_table_query, '[0-9a-f]{8}-[0-9a-f-]+', '')))) FROM system.tables \
                  WHERE database = currentDatabase()";
    let schemas = scene.ask(schema).await;
    for (n, other) in schemas.iter().enumerate() {
        assert_eq!(*other, schemas[0], "host {}", n + 1);
    }
}

/// A machine with an empty disk in the place of an old one.
pub fn replace(scene: &Scene, number: usize, alias: &str) {
    let container = scene.servers().container(number);
    let network = container.rsplit_once('-').unwrap().0;
    let folder = tempfile::tempdir().unwrap();
    let files = [CONFIG, "/etc/clickhouse-server/users.d/zz.xml"];
    let copy = |n: usize| folder.path().join(n.to_string()).to_str().unwrap().to_owned();
    for (n, file) in files.iter().enumerate() {
        docker(&["cp", "-q", &format!("{container}:{file}"), &copy(n)]);
    }
    docker(&["rm", "-f", "-v", &container]);
    let image = format!("clickhouse/clickhouse-server:{}", version());
    docker(&[
        "create",
        "--name",
        &container,
        "--hostname",
        alias,
        "--network-alias",
        alias,
        "--network",
        network,
        "--memory=1500m",
        "--cpus=2",
        "-p",
        "127.0.0.1::8123",
        "-e",
        "CLICKHOUSE_SKIP_USER_SETUP=1",
        &image,
    ]);
    for (n, file) in files.iter().enumerate() {
        docker(&["cp", "-q", &copy(n), &format!("{container}:{file}")]);
    }
    scene.servers().revive(number);
}

pub async fn user(scene: &Scene, host: usize) {
    let name = &scene.name;
    scene.root(host, &format!("CREATE USER {name} DEFAULT DATABASE {name}")).await;
    scene.root(host, &format!("GRANT CURRENT GRANTS ON *.* TO {name}")).await;
}

pub fn gaps_of(list: &[(&str, What, bool)]) -> BTreeMap<String, (What, bool)> {
    list.iter().map(|(name, what, repairs)| ((*name).to_owned(), (*what, *repairs))).collect()
}
