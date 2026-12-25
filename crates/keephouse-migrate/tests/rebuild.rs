//! A table gets another shape while others use it, and no row is lost or doubled.
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Scene, Wire, node};
use keephouse_core::Error;
use keephouse_core::sql::{Query, Sql as _};
use keephouse_migrate::Request;
use serde_json::Value;

const OLD: &str = "CREATE TABLE t (id UInt64, sku String, day Date, n Nullable(String), m UInt64 MATERIALIZED id * 2, \
                   up String ALIAS upper(sku)) ENGINE = ReplicatedMergeTree PARTITION BY toYYYYMM(day) ORDER BY sku;";
const NEW: &str = "-- rebuild
    CREATE TABLE t (id UInt64, sku LowCardinality(String), day Date, n Nullable(UInt32), m UInt64 MATERIALIZED id * 2, \
                   up String ALIAS upper(sku)) ENGINE = ReplicatedMergeTree PARTITION BY toMonday(day) ORDER BY (day, id);";

/// Counts every row as often as it is there, whatever its place and types.
const CONTENT: &str = "SELECT concat(toString(count()), ' ', toString(sum(cityHash64(id, toString(sku), day, \
                       toString(n), m)))) FROM ";

async fn content(scene: &Scene, table: &str) -> Vec<Value> {
    scene.ask(&format!("{CONTENT}{table}")).await
}

/// `count` rows from `first` on, over three months.
fn rows(first: u64, count: u64) -> String {
    format!(
        "INSERT INTO t (id, sku, day, n) SELECT number, concat('sku', toString(number % 7)), \
         toDate('2026-01-01') + number % 90, if(number % 5 = 0, NULL, toString(number)) FROM numbers({first}, {count})"
    )
}

/// After a rebuild of `t`: every host has the new table with nothing left over from the work.
async fn is_tidy(scene: &Scene) {
    scene.same_everywhere("t").await;
    for (sql, expected) in [
        (
            "SELECT count() FROM system.tables WHERE database = 'keephouse' AND splitByChar('_', name)[3] IN \
             (SELECT substring(toString(uuid), 1, 8) FROM system.tables WHERE database = currentDatabase())",
            0,
        ),
        ("SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '%rebuild%'", 0),
        ("SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't__before_')", 1),
        (
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND match(engine_full, '_to_merge|merges_with_ttl|max_parts')",
            0,
        ),
        ("SELECT count() FROM system.replicas WHERE database = currentDatabase() AND is_readonly", 0),
    ] {
        for answer in scene.ask(sql).await {
            assert_eq!(answer, Value::from(expected), "{sql}");
        }
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_table_gets_another_shape_and_keeps_its_rows() {
    let scene = Scene::new("rebuild_shape").await;
    scene.file("0001_t.sql", OLD);
    scene.file(
        "0002_views.sql",
        "CREATE TABLE sums (sku String, ids UInt64) ENGINE = ReplicatedSummingMergeTree ORDER BY sku;
         CREATE MATERIALIZED VIEW reader TO sums AS SELECT sku, sum(id) AS ids FROM t GROUP BY sku;
         CREATE TABLE feed (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         CREATE MATERIALIZED VIEW writer TO t AS SELECT id, 'fed' AS sku, toDate('2026-01-05') AS day, CAST(NULL, 'Nullable(String)') AS n FROM feed;",
    );
    scene.apply().await.unwrap();
    // Three parts with the same rows, and some that are deleted.
    for host in [1, 2, 1] {
        scene.run(host, &format!("{} SETTINGS insert_deduplicate = 0", rows(0, 1000))).await;
    }
    scene.run(1, "INSERT INTO t (id, sku, day, n, m) SETTINGS insert_allow_materialized_columns = 1 VALUES (7, 'x', '2026-02-03', '1', 99)").await;
    scene.run(1, "INSERT INTO feed VALUES (1)").await;
    scene.sync("t").await;
    scene.run(1, "DELETE FROM t WHERE id % 10 = 3 SETTINGS lightweight_deletes_sync = 2").await;
    let before = content(&scene, "t").await;

    scene.file("0003_new.sql", NEW);
    let engine = scene.engine().await;
    let plan = engine.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals, []);
    let cost = plan.migrations[0].steps[0].cost.clone().unwrap();
    assert!(cost.bytes.unwrap() > 0 && cost.needs_free > cost.bytes, "{cost:?}");
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();

    is_tidy(&scene).await;
    scene.sync("t").await;
    assert_eq!(content(&scene, "t").await, before);
    let shape = "SELECT concat(partition_key, ' ', sorting_key) FROM system.tables WHERE database = currentDatabase() AND name = 't'";
    assert_eq!(scene.ask(shape).await[0], Value::from("toMonday(day) day, id"));
    // Views see inserts into the new table once, and the copy did not go through them.
    scene.run(2, "INSERT INTO feed VALUES (1000000)").await;
    scene.sync("sums").await;
    let sums = scene.ask("SELECT sum(ids) FROM sums").await;
    assert_eq!(sums[0], Value::from(3 * (0..1000).sum::<u64>() + 7 + 1 + 1_000_000));
    assert_eq!(engine.check(&scene.set()).await.unwrap().findings, []);
    // Nothing is left to do.
    assert_eq!(scene.apply().await.unwrap(), [""; 0]);
    scene.end().await;
}

/// What a writer was told about each of its inserts.
#[derive(Default)]
struct Writers {
    stop: AtomicBool,
    /// Every row has a number of its own.
    next: AtomicU64,
    /// The first of ten numbers, and whether the server said yes.
    told: Mutex<BTreeMap<u64, bool>>,
}

impl Writers {
    /// Insert ten rows at a time through one host until told to stop. `way` is the INSERT up to the
    /// columns, and its settings.
    async fn write(self: Arc<Self>, wire: Arc<Wire>, host: usize, into: &'static str, settings: &'static str) {
        while !self.stop.load(Ordering::SeqCst) {
            let first = self.next.fetch_add(10, Ordering::SeqCst);
            let columns = if into == "feed" { "(id)" } else { "(id, sku, day)" };
            let values: Vec<String> = (first..first + 10)
                .map(|id| match into {
                    "feed" => format!("({id})"),
                    _ => format!("({id}, 'sku{}', toDate('2026-01-01') + {})", id % 7, id % 60),
                })
                .collect();
            let sql = format!("INSERT INTO {into} {columns} SETTINGS {settings} VALUES {}", values.join(", "));
            let start = Instant::now();
            let answer = wire.execute(&node(&format!("ch{host}")), &Query::new(sql)).await;
            self.told.lock().unwrap().insert(first, answer.is_ok());
            // Slow servers get fewer rows, or the rebuild rightly says that they are too busy for it.
            tokio::time::sleep(start.elapsed().max(Duration::from_millis(150))).await;
        }
    }
}

/// Slow servers may not keep up with the writers while merges are held back. Then it says so, and goes on
/// when it runs again.
async fn apply_until_done(scene: &Scene) {
    for _ in 0..5 {
        match scene.apply().await {
            Err(Error::Halted { refusals, .. }) if refusals.iter().any(|refusal| refusal.rule == "too-busy") => {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            done => {
                done.unwrap();
                return;
            }
        }
    }
    panic!("too busy five times");
}

/// Every insert that the server took is there once, through every way to write. What it refused is
/// there at most once.
#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_arrive_meanwhile_are_kept_once() {
    let scene = Scene::new("rebuild_busy").await;
    scene.file("0001_t.sql", OLD);
    scene.file(
        "0002_views.sql",
        "CREATE TABLE seen (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         CREATE MATERIALIZED VIEW reader TO seen AS SELECT id FROM t;
         CREATE TABLE feed (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         CREATE MATERIALIZED VIEW writer TO t AS SELECT id, 'fed' AS sku, toDate('2026-01-05') AS day FROM feed;
         CREATE TABLE buffer AS t ENGINE = Buffer(currentDatabase(), t, 1, 0, 1, 10, 100, 1000, 10000);",
    );
    scene.apply().await.unwrap();
    let writers = Arc::new(Writers::default());
    let mut tasks = Vec::new();
    for (host, into, settings) in [
        (1, "t", "async_insert = 0"),
        (2, "t", "async_insert = 0"),
        (1, "t", "async_insert = 1, wait_for_async_insert = 1"),
        (2, "feed", "async_insert = 0"),
        (1, "buffer", "async_insert = 0"),
        (2, "buffer", "async_insert = 0"),
    ] {
        tasks.push(tokio::spawn(writers.clone().write(Arc::new(scene.wire()), host, into, settings)));
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Twice, so that there are two exchanges to get over.
    scene.file("0003_new.sql", NEW);
    apply_until_done(&scene).await;
    scene.file("0004_back.sql", &format!("-- rebuild\n{}", OLD.replace("ORDER BY sku", "ORDER BY (sku, id)")));
    apply_until_done(&scene).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    writers.stop.store(true, Ordering::SeqCst);
    for task in tasks {
        task.await.unwrap();
    }
    for host in [1, 2] {
        scene.run(host, "OPTIMIZE TABLE buffer").await;
    }
    for table in ["t", "seen"] {
        scene.sync(table).await;
    }

    let told = writers.told.lock().unwrap().clone();
    assert!(told.len() > 200, "{} inserts are not much of a test", told.len());
    for table in ["t", "seen"] {
        for answer in scene
            .ask(&format!(
                "SELECT toJSONString(groupArray((id, n))) FROM (SELECT id, count() AS n FROM {table} GROUP BY id)"
            ))
            .await
        {
            let there: BTreeMap<u64, u64> =
                serde_json::from_str::<Vec<(u64, u64)>>(answer.as_str().unwrap()).unwrap().into_iter().collect();
            for (first, yes) in &told {
                for id in *first..first + 10 {
                    let count = there.get(&id).copied().unwrap_or(0);
                    assert!(count == 1 || (!yes && count == 0), "row {id} is {count} times in {table}, told {yes}");
                }
            }
        }
    }
    scene.end().await;
}
