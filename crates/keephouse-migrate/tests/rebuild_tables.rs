//! Rebuilds of other engines, larger tables, more shards and other databases, and hosts that go away.
#![allow(clippy::unwrap_used)]

mod common;
mod rebuild_meddler;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use common::{Scene, Wire, node, text};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Result};
use keephouse_migrate::Request;
use rebuild_meddler::{apply_at_last, said};

/// Insert through one host again and again, in the shape of an existing table, until told to stop.
fn keep_writing(scene: &Scene, host: usize, sql: String, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<u64> {
    let wire = scene.wire();
    tokio::spawn(async move {
        let mut count = 0;
        while !stop.load(Ordering::SeqCst) {
            let query = Query::new(sql.replace("$n", &count.to_string())).setting("async_insert", 0);
            match wire.execute(&node(&format!("ch{host}")), &query).await {
                Ok(()) => count += 1,
                // The tables are about to change places.
                Err(Error::Sql { code: Some(252 | 741), .. }) => {}
                Err(error) => panic!("{error}"),
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        count
    })
}

/// Rebuild `t` while somebody writes and merges it. `answer` reads the same before and after, once
/// everything is merged.
async fn rebuild(name: &str, old: &str, insert: &str, new: &str, answer: &str) {
    let scene = Scene::new(name).await;
    scene.file("0001_t.sql", old);
    scene.apply().await.unwrap();
    // The same rows go to a table that stays as it is.
    let twin = "CREATE TABLE twin AS t; CREATE MATERIALIZED VIEW to_twin TO twin AS SELECT * FROM t;";
    scene.file("0002_twin.sql", twin);
    scene.apply().await.unwrap();
    for host in [1, 2, 1] {
        scene.run(host, &insert.replace("$n", &format!("10{host}"))).await;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writers = [1, 2].map(|host| keep_writing(&scene, host, insert.to_owned(), stop.clone()));
    let merger = {
        let (wire, stop) = (scene.wire(), stop.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                // It fails now and then, because the table is another one or a merge runs already.
                let _ = wire.execute(&node("ch1"), &Query::new("OPTIMIZE TABLE t FINAL")).await;
                tokio::time::sleep(Duration::from_millis(700)).await;
            }
        })
    };
    scene.file("0003_new.sql", new);
    scene.apply().await.unwrap();
    stop.store(true, Ordering::SeqCst);
    for writer in writers {
        assert!(writer.await.unwrap() > 3);
    }
    merger.await.unwrap();
    for table in ["t", "twin"] {
        scene.sync(table).await;
        scene
            .run(1, &format!("OPTIMIZE TABLE {table} FINAL SETTINGS optimize_throw_if_noop = 1, alter_sync = 2"))
            .await;
    }
    let expected = scene.ask(&answer.replace("$t", "twin")).await;
    assert_eq!(scene.ask(&answer.replace("$t", "t")).await, expected);
    assert_eq!(expected[0], expected[1]);
    assert_ne!(expected[0], serde_json::json!("[]"));
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_table_that_keeps_the_newest_version_gets_another_key() {
    rebuild(
        "rebuild_replacing",
        "CREATE TABLE t (id UInt32, shop UInt8, v UInt64, s String) ENGINE = ReplicatedReplacingMergeTree(v) \
         ORDER BY id;",
        "INSERT INTO t SELECT number % 200, 1, $n * 1000 + number, toString($n) FROM numbers(300)",
        "-- rebuild\nCREATE TABLE t (id UInt64, shop UInt8, v UInt64, s String) \
         ENGINE = ReplicatedReplacingMergeTree(v) PARTITION BY id % 3 ORDER BY (shop, id);",
        "SELECT toJSONString(groupArray((id, shop, v, s))) FROM (SELECT * FROM $t ORDER BY id)",
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_table_of_events_becomes_one_of_sums() {
    rebuild(
        "rebuild_summing",
        // The new partitions need the new type.
        "CREATE TABLE t (day String, shop UInt8, n UInt64) ENGINE = ReplicatedMergeTree ORDER BY day;",
        "INSERT INTO t SELECT toDate('2026-01-01') + number % 5, number % 3, $n + number FROM numbers(300)",
        "-- rebuild\nCREATE TABLE t (day Date, shop UInt8, n UInt64) ENGINE = ReplicatedSummingMergeTree(n) \
         PARTITION BY toYYYYMM(day) ORDER BY (shop, day);",
        "SELECT toJSONString(groupArray(x)) FROM (SELECT (day, shop, sum(n)) AS x FROM $t GROUP BY day, shop ORDER BY x)",
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_table_of_states_gets_another_key() {
    rebuild(
        "rebuild_states",
        "CREATE TABLE t (day Date, shop UInt8, total SimpleAggregateFunction(sum, UInt64), \
         people AggregateFunction(uniqExact, UInt64)) ENGINE = ReplicatedAggregatingMergeTree ORDER BY (day, shop);",
        "INSERT INTO t SELECT toDate('2026-01-01') + number % 5 AS d, number % 3 AS s, sum(number), \
         uniqExactState(number + $n) FROM numbers(300) GROUP BY d, s",
        "-- rebuild\nCREATE TABLE t (day Date, shop UInt8, total SimpleAggregateFunction(sum, UInt64), \
         people AggregateFunction(uniqExact, UInt64)) ENGINE = ReplicatedAggregatingMergeTree \
         PARTITION BY toYYYYMM(day) ORDER BY (shop, day);",
        "SELECT toJSONString(groupArray(x)) FROM (SELECT (day, shop, sum(total), uniqExactMerge(people)) AS x \
         FROM $t GROUP BY day, shop ORDER BY x)",
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn everything_that_belongs_to_a_table_is_made_anew() {
    let columns = "id Int64 CODEC(Delta, ZSTD), at DateTime, s String DEFAULT 'none', n Nullable(Int32), \
                   up String MATERIALIZED upper(s), low String ALIAS lower(s), extra String EPHEMERAL 'e'";
    let rest = "INDEX words s TYPE bloom_filter GRANULARITY 2, PROJECTION by_s (SELECT s, count() GROUP BY s)";
    let end = "TTL at + INTERVAL 100 YEAR SETTINGS index_granularity = 512, min_bytes_for_wide_part = 0";
    rebuild(
        "rebuild_rich",
        &format!("CREATE TABLE t ({columns}, {rest}) ENGINE = ReplicatedMergeTree ORDER BY id SAMPLE BY id {end};")
            .replace("Int64 CODEC", "UInt32 CODEC"),
        "INSERT INTO t (id, at, s, n) SELECT number, toDateTime('2026-01-01 00:00:00') + $n, \
         concat('s', toString(number % 9)), if(number % 5 = 0, NULL, number) FROM numbers(300)",
        &format!(
            "-- rebuild\nCREATE TABLE t ({columns}, {rest}) ENGINE = ReplicatedMergeTree ORDER BY (at, id) {end};"
        ),
        "SELECT toJSONString(groupArray(x)) FROM (SELECT (id, at, s, n, up, low) AS x FROM $t ORDER BY id, at)",
    )
    .await;
}

/// Merges are held back step by step while a table is copied that takes a while.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_larger_table_is_copied_in_rounds() {
    let scene = Scene::new("rebuild_large").await;
    scene.file("0001_t.sql", "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    // 200 MB that cannot be compressed, in two parts, and many small parts.
    let fill = |from: u64, rows: u64| {
        format!(
            "INSERT INTO t SELECT number, randomString(1000) FROM numbers({from}, {rows}) SETTINGS async_insert = 0, \
             max_insert_block_size = 200000, min_insert_block_size_rows = 200000, max_block_size = 200000, \
             min_insert_block_size_bytes = 0, max_insert_threads = 1"
        )
    };
    for from in [0, 100_000] {
        let query = Query::new(fill(from, 100_000)).with_timeout(Duration::from_secs(300));
        scene.wire().execute(&node("ch1"), &query).await.unwrap();
    }
    for n in 0..10 {
        scene.run(2, &fill(200_000 + n * 1000, 1000)).await;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let insert = "INSERT INTO t SELECT 1000000 + $n, randomString(100)".to_owned();
    let writer = keep_writing(&scene, 2, insert, stop.clone());
    scene.file(
        "0002_new.sql",
        "-- rebuild\nCREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree \
                                PARTITION BY id % 2 ORDER BY (s, id);",
    );
    scene.events.lock().unwrap().clear();
    scene.apply().await.unwrap();
    stop.store(true, Ordering::SeqCst);
    let more = writer.await.unwrap();
    scene.sync("t").await;
    let sql = "SELECT toJSONString((toUInt32(count()), toUInt32(uniqExact(id)), sum(length(s)), max(id))) FROM t";
    let rows = 210_000 + more;
    let expected = format!("[{rows},{rows},{},{}]", 210_000_000 + more * 100, 1_000_000 + more - 1);
    assert_eq!(scene.ask(sql).await, [expected.clone(), expected]);
    let said = said(&scene);
    assert!(!said.iter().any(|text| text.contains("copied again")), "{said:?}");
    assert!(said.iter().filter(|text| text.starts_with("copying")).count() > 1, "{said:?}");
    // 1/8 of the table, and then none at all.
    let flush = Query::new("SYSTEM FLUSH LOGS query_log").with_timeout(Duration::from_secs(300));
    scene.wire().execute(&node("ch1"), &flush).await.unwrap();
    let limits = "SELECT toJSONString(groupUniqArray(toUInt64OrZero(extract(query, 'max_space_in_pool = ([0-9]+)')) > 1)) \
                  FROM system.query_log WHERE type = 'QueryFinish' AND query LIKE \
                  '%`rebuild_large`.`t` %MODIFY SETTING max_bytes_to_merge%'";
    assert!(scene.ask(limits).await[0].as_str().unwrap().len() > 4, "both kinds");
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn each_shard_keeps_its_rows() {
    let scene = Scene::wide("rebuild_wide").await;
    scene.file("0001_t.sql", "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    let insert = "INSERT INTO t SELECT number, toString($n) FROM numbers(100) SETTINGS insert_deduplicate = 0";
    for (host, count) in [(1, 3), (2, 2), (3, 1), (4, 1)] {
        for n in 0..count {
            scene.run(host, &insert.replace("$n", &n.to_string())).await;
        }
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writers = [2, 3].map(|host| keep_writing(&scene, host, insert.to_owned(), stop.clone()));
    scene.file(
        "0002_new.sql",
        "-- rebuild\nCREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree \
                                PARTITION BY id % 4 ORDER BY (s, id);",
    );
    scene.apply().await.unwrap();
    stop.store(true, Ordering::SeqCst);
    let [first, second] = writers;
    let (first, second) = (first.await.unwrap(), second.await.unwrap());
    scene.sync("t").await;
    let counts = scene.ask("SELECT toUInt32(count()) FROM t").await;
    let expected = [500 + first * 100, 500 + first * 100, 200 + second * 100, 200 + second * 100];
    assert_eq!(counts, expected);
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replicated_database_works_too() {
    for in_main in [false, true] {
        // Not both at once: the first wants the servers for itself.
        let scene = if in_main {
            Scene::replicated_in_main("rebuild_db2").await
        } else {
            Scene::replicated("rebuild_db", &[1, 2]).await
        };
        scene.file("0001_t.sql", "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;");
        scene.apply().await.unwrap();
        for host in [1, 2] {
            scene.run(host, "INSERT INTO t SELECT number, 'x' FROM numbers(100) SETTINGS insert_deduplicate = 0").await;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writer = keep_writing(&scene, 2, "INSERT INTO t VALUES (1000 + $n, 'y')".into(), stop.clone());
        scene.file(
            "0002_new.sql",
            "-- rebuild\nCREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree \
                                    PARTITION BY id % 4 ORDER BY (s, id);",
        );
        scene.apply().await.unwrap();
        stop.store(true, Ordering::SeqCst);
        let more = writer.await.unwrap();
        scene.sync("t").await;
        let counts = scene.ask("SELECT toUInt32(count()) FROM t").await;
        assert!(counts.iter().all(|count| *count == 200 + more), "{counts:?} {more}");
        let key =
            scene.ask("SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't'").await;
        assert!(key.iter().all(|key| *key == "s, id"), "{key:?}");
        scene.end().await;
    }
}

/// Stops a server right before a statement with this text is sent.
struct Killer {
    wire: Wire,
    servers: &'static common::Servers,
    text: &'static str,
    host: usize,
    killed: AtomicBool,
}

#[async_trait]
impl Sql for Killer {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.wire.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        if text(query).contains(self.text) && !self.killed.swap(true, Ordering::SeqCst) {
            let (servers, host) = (self.servers, self.host);
            tokio::task::spawn_blocking(move || servers.kill(host)).await.unwrap();
        }
        self.wire.execute(node, query).await
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_host_may_go_away_and_come_back() {
    for (number, (text, host)) in [
        ("ATTACH PARTITION", 1),
        ("INSERT INTO keephouse.`rebuild", 2),
        ("max_parts_in_total = 0", 1),
        ("EXCHANGE TABLES", 2),
        ("RENAME TABLE", 2),
        ("RESTART REPLICA", 1),
    ]
    .into_iter()
    .enumerate()
    {
        let scene = Scene::alone(&format!("rebuild_kill{number}")).await;
        scene.file(
            "0001_t.sql",
            "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;
             CREATE TABLE seen (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
             CREATE MATERIALIZED VIEW reader TO seen AS SELECT id FROM t;",
        );
        scene.apply().await.unwrap();
        for host in [1, 2] {
            scene
                .run(host, "INSERT INTO t SELECT number, 'x' FROM numbers(1000) SETTINGS insert_deduplicate = 0")
                .await;
        }
        scene.file(
            "0002_new.sql",
            "-- rebuild\nCREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree \
                                    PARTITION BY id % 4 ORDER BY (s, id);",
        );
        let wire = scene.wire();
        let killer = Arc::new(Killer { wire, servers: scene.servers(), text, host, killed: AtomicBool::new(false) });
        let mut target = scene.target(Arc::new(scene.wire()));
        target.sql = killer;
        let engine = scene.engine_with(target, scene.options()).await;
        let answer = engine.apply(&scene.set(), &Request::default(), None).await;
        assert!(answer.is_err(), "{text}: {answer:?}");
        // The other host goes on taking rows while nobody is there to run the command again.
        let insert = Query::new("INSERT INTO t SETTINGS async_insert = 0 VALUES (5000, 'alone')");
        let alone = scene.wire().execute(&node(&format!("ch{}", 3 - host)), &insert).await;
        assert!(alone.is_ok(), "{text}: {alone:?}");
        let servers = scene.servers();
        tokio::task::spawn_blocking(move || servers.revive(host)).await.unwrap();
        apply_at_last(&scene).await;
        scene.sync("t").await;
        scene.sync("seen").await;
        for table in ["t", "seen"] {
            let count = scene.ask(&format!("SELECT toUInt32(count()) FROM {table}")).await;
            assert_eq!(count, [2001, 2001], "{text}: {table}");
        }
        scene.same_everywhere("t").await;
        scene.end().await;
    }
}
