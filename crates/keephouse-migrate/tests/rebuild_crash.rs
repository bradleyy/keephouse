//! A rebuild whose program dies at every statement that changes something, and one that others get in
//! the way of.
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Scene, When, Wire, node, record};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Result};
use keephouse_migrate::Request;

const OLD: &str = "CREATE TABLE t (id UInt64, sku String, day Date) ENGINE = ReplicatedMergeTree \
                   PARTITION BY toYYYYMM(day) ORDER BY sku;";
const NEW: &str = "-- rebuild
    CREATE TABLE t (id UInt64, sku LowCardinality(String), day Date) ENGINE = ReplicatedMergeTree \
    PARTITION BY toQuarter(day) ORDER BY (day, id);";

/// The rows that were written, and how often each is there.
#[derive(Default)]
struct Written {
    next: Arc<tokio::sync::Mutex<u64>>,
}

impl Written {
    /// Ten rows more, unless the table refuses them because it is about to change places. Whoever sends them
    /// goes on when the program dies that waits for this, so that it is known whether they are there.
    async fn add(&self, wire: &Arc<Wire>, host: usize) {
        let (wire, next) = (wire.clone(), self.next.clone());
        tokio::spawn(Self::send(wire, host, next)).await.unwrap();
    }

    async fn send(wire: Arc<Wire>, host: usize, next: Arc<tokio::sync::Mutex<u64>>) {
        let mut next = next.lock().await;
        let first = *next;
        let sql = format!(
            "INSERT INTO t SELECT number, toString(number % 7), toDate('2026-01-01') + number % 180 \
             FROM numbers({first}, 10) SETTINGS async_insert = 0"
        );
        match wire.execute(&node(&format!("ch{host}")), &Query::new(sql)).await {
            Ok(()) => *next = first + 10,
            Err(Error::Sql { code: Some(252 | 741), .. }) => {}
            Err(error) => panic!("{error}"),
        }
    }

    async fn check(&self, scene: &Scene, table: &str) {
        scene.sync(table).await;
        let sql =
            format!("SELECT toJSONString((count(), uniqExact(id), min(id), max(id))) FROM {table} WHERE id < 1000000");
        let rows = *self.next.lock().await;
        for answer in scene.ask(&sql).await {
            assert_eq!(answer, format!("[{rows},{rows},0,{}]", rows - 1), "{table}");
        }
        // These are there three times.
        let twins =
            scene.ask(&format!("SELECT toJSONString((count(), uniqExact(id))) FROM {table} WHERE id >= 1000000")).await;
        assert!(twins.iter().all(|answer| *answer == "[300,100]"), "{table}: {twins:?}");
    }
}

/// The way to the servers for a program that dies once at each statement, over all its runs.
struct Mortal {
    wire: Arc<Wire>,
    when: When,
    /// Each of so many scenes takes some of the statements.
    part: (u64, u64),
    died_at: Arc<Mutex<BTreeSet<String>>>,
    written: Arc<Written>,
    crashed: tokio::sync::Notify,
}

impl Mortal {
    /// The statement without what differs from run to run. All of that is numbers.
    fn label(node: &Node, query: &Query) -> Option<String> {
        let text = match record(query) {
            Some(record) if record["event"] == "beat" => return None,
            Some(record) => {
                let detail: serde_json::Value = serde_json::from_str(record["detail"].as_str().unwrap()).unwrap();
                let part = detail["id"]["part"].as_str().unwrap_or_default();
                format!(
                    "{} {} {part}{}",
                    record["event"],
                    record["step"],
                    detail["note"]["note"].as_str().unwrap_or_default()
                )
            }
            None => {
                let sql = &query.sql;
                let from = if sql.contains("t__before") { "old" } else { "" };
                format!("{} {from} on {}", sql.chars().take(130).collect::<String>(), node.name)
            }
        };
        // Names of tables have parts made of digits and letters after these.
        let words = text.split_inclusive(|c: char| !c.is_ascii_alphanumeric() && c != '_');
        let text: String = words
            .map(|word| match word.find("rebuild_").or_else(|| word.find("before_")) {
                Some(at) => format!("{}` ", &word[..at + 7]),
                None => word.chars().filter(|c| !c.is_ascii_digit()).collect(),
            })
            .collect();
        // They only make a host look, or ask it to hurry.
        (!text.starts_with("SYSTEM SYNC") && !text.starts_with("SYSTEM FLUSH")).then_some(text)
    }

    fn dies_at(&self, node: &Node, query: &Query) -> bool {
        let Some(label) = Self::label(node, query) else { return false };
        let mut hasher = DefaultHasher::new();
        label.hash(&mut hasher);
        hasher.finish() % self.part.1 == self.part.0 && self.died_at.lock().unwrap().insert(label)
    }
}

#[async_trait]
impl Sql for Mortal {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.wire.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        if query.sql.contains("`t` ") && query.sql.ends_with("max_parts_in_total = 0") {
            // So there is something to copy afterwards.
            self.written.add(&self.wire, 2).await;
        }
        if query.sql.starts_with("EXCHANGE") {
            // 26.3 and 26.8 might store it without showing it to the view.
            let insert = Query::new("INSERT INTO t SETTINGS async_insert = 0 SELECT 2000000, '', today()");
            let answer = self.wire.execute(node, &insert).await;
            assert!(matches!(answer, Err(Error::Sql { code: Some(252), .. })), "{}: {answer:?}", node.name);
        }
        if !self.dies_at(node, query) {
            return self.wire.execute(node, query).await;
        }
        match self.when {
            When::Before => {}
            When::During => {
                let _ = tokio::time::timeout(Duration::from_millis(3), self.wire.execute(node, query)).await;
            }
            When::After => drop(self.wire.execute(node, query).await),
        }
        self.crashed.notify_one();
        std::future::pending().await
    }
}

async fn start(scene: &Scene) -> Arc<Written> {
    let view = "CREATE TABLE seen (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
                CREATE MATERIALIZED VIEW reader TO seen AS SELECT id FROM t;";
    scene.file("0001_t.sql", &format!("{OLD}\n{view}"));
    scene.apply().await.unwrap();
    let written = Arc::new(Written::default());
    for host in [1, 2, 1] {
        written.add(&Arc::new(scene.wire()), host).await;
        let twins = "INSERT INTO t SELECT number, 'twin', toDate('2026-02-02') FROM numbers(1000000, 100) \
                     SETTINGS insert_deduplicate = 0, async_insert = 0";
        scene.run(host, twins).await;
    }
    written
}

/// Run the migration again and again until it does not die any more.
async fn survives(when: When, part: (u64, u64)) -> BTreeSet<String> {
    let scene = Scene::new(&format!("dies_{when:?}_{}", part.0).to_lowercase()).await;
    let written = start(&scene).await;
    scene.file("0002_new.sql", NEW);
    let died_at: Arc<Mutex<BTreeSet<String>>> = Arc::default();
    for run in 0.. {
        let mortal = Arc::new(Mortal {
            wire: Arc::new(scene.wire()),
            when,
            part,
            died_at: died_at.clone(),
            written: written.clone(),
            crashed: tokio::sync::Notify::new(),
        });
        let mut target = scene.target(Arc::new(scene.wire()));
        target.sql = mortal.clone();
        let engine = scene.engine_with(target, scene.options()).await;
        let set = scene.set();
        let request = Request::default();
        let done = tokio::select! {
            done = engine.apply(&set, &request, None) => Some(done),
            () = mortal.crashed.notified() => None,
        };
        let places = died_at.lock().unwrap().clone();
        match done {
            Some(Ok(_)) => break,
            Some(Err(error @ (Error::Halted { .. } | Error::Refused(_)))) => {
                panic!("{error}\nafter it died at {places:#?}")
            }
            // The servers are busy with the other scenes, and the run gave up the lock. The next one goes on.
            Some(Err(_)) | None => {}
        }
        assert!(run < 60, "{places:#?}");
        written.add(&Arc::new(scene.wire()), 1 + run % 2).await;
    }
    written.check(&scene, "t").await;
    written.check(&scene, "seen").await;
    scene.same_everywhere("t").await;
    for (sql, expected) in [
        ("SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't__')", 1),
        (
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND match(engine_full, '_to_merge|merges_with_ttl|max_parts')",
            0,
        ),
        // Staging tables have the start of the UUID of the old table in their names.
        (
            "SELECT count() FROM system.tables WHERE database = 'keephouse' AND splitByChar('_', name)[3] = (SELECT \
             substring(toString(uuid), 1, 8) FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't__'))",
            0,
        ),
    ] {
        assert!(scene.ask(sql).await.iter().all(|answer| *answer == expected), "{sql}");
    }
    scene.end().await;
    died_at.lock().unwrap().clone()
}

/// The servers are small, so one kind of death at a time.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn survives_everywhere(when: When) {
    const SCENES: u64 = 5;
    let _turn = TURN.lock().await;
    let scenes: Vec<_> = (0..SCENES).map(|part| tokio::spawn(survives(when, (part, SCENES)))).collect();
    let mut places = BTreeSet::new();
    for scene in scenes {
        places.extend(scene.await.unwrap());
    }
    for place in [
        "begun",
        "created",
        "staged",
        "attached",
        "swapping",
        "CREATE TABLE IF NOT EXISTS keephouse",
        "INSERT INTO keephouse",
        "ATTACH PARTITION",
        "DROP TABLE IF EXISTS keephouse",
        "EXCHANGE",
        "RENAME",
        "SYSTEM RESTART REPLICA",
        "RESET SETTING",
        "max_parts_in_total = ",
    ] {
        assert!(places.iter().any(|p| p.contains(place)), "it never died at {place}, only at {places:#?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_program_may_die_while_the_server_works() {
    survives_everywhere(When::During).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_program_may_die_before_it_hears_the_answer() {
    survives_everywhere(When::After).await;
}
