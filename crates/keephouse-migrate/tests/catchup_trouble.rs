//! Catching up on clusters that are busy, hang, or have lost something.
#![allow(clippy::unwrap_used)]

mod common;
#[path = "catchup/tools.rs"]
mod tools;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{Scene, docker, node};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::plan::OpCx;
use keephouse_core::sql::{Query, Sql};
use keephouse_migrate::Options;
use keephouse_migrate::catchup::report::{Cause, Remedy, What};
use keephouse_testkit::SimCluster;
use serde_json::json;
use tools::{START, assert_same, catch_up, compare, connect, gaps, gaps_of, keeper, repair, replace, tell, user};

struct Quiet;

impl EventSink for Quiet {
    fn emit(&self, _event: Event) {}
}

/// Rows arrive all the time, so each replica is always a little behind.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn while_rows_arrive() {
    let scene = Scene::wide("busy").await;
    let table = |n| format!("CREATE TABLE t{n} (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;\n");
    let tables: String = (1..=6).map(table).collect();
    scene.file("0001_start.sql", &format!("{tables}CREATE VIEW v AS SELECT id FROM t1;"));
    scene.apply().await.unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let writers = (1..=4).map(|host| {
        let (wire, stop) = (scene.wire(), stop.clone());
        tokio::spawn(async move {
            for n in 0u64.. {
                if stop.load(Ordering::SeqCst) {
                    return n;
                }
                let sql = format!("INSERT INTO t{} VALUES ({})", n % 6 + 1, n * 10 + host);
                wire.execute(&node(&format!("ch{host}")), &Query::new(sql)).await.unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            0
        })
    });
    let writers: Vec<_> = writers.collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    // If it waited for a moment without any rows on their way, it would use up all of this.
    let options = Options { patience: Duration::from_secs(120), ..scene.options() };
    let catch_up = Arc::new(connect(&scene, Arc::new(scene.wire()), options).await);
    let set = Arc::new(scene.set());
    let mut busy = Vec::new();
    for _ in 0..20 {
        let found = catch_up.compare(&set).await.unwrap();
        busy.extend((!found.is_level()).then(|| found.to_string()));
    }
    scene.run(4, "DROP VIEW v").await;
    let shown = catch_up.compare(&set).await.unwrap();
    let start = Instant::now();
    let operation = catch_up.clone().operation(set.clone(), &shown);
    let sim = SimCluster::shape(1, 1).build();
    let cx = OpCx { lease: operation.lease.clone(), events: Arc::new(Quiet), ..sim.op_cx() };
    let result = operation.plan.execute(&cx).await;
    operation.lease.release().await.unwrap();
    let took = start.elapsed();
    stop.store(true, Ordering::SeqCst);
    for writer in writers {
        assert!(writer.await.unwrap() > 20);
    }
    result.unwrap();
    assert!(busy.is_empty(), "{busy:#?}");
    assert!(took < Duration::from_secs(120), "{took:?}");
    assert_same(&scene).await;
    let notes = "SELECT count() FROM keephouse.migrations WHERE scope = 'busy' AND event = 'progress' \
                 AND JSONExtractArrayRaw(detail, 'note', 'outstanding') != []";
    assert_eq!(scene.ask(notes).await[0], json!(0), "being busy is nothing to remember");
    scene.end().await;
}

/// A host that takes connections and never answers holds up nobody else.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn while_a_host_hangs() {
    let scene = Scene::wide("hangs").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    scene.run(2, "DROP VIEW v").await;
    let catch_up = catch_up(&scene).await;
    let container = scene.servers().container(4);
    docker(&["pause", &container]);
    let start = Instant::now();
    let outcome = catch_up.repair(&scene.set(), None).await;
    let took = start.elapsed();
    docker(&["unpause", &container]);
    let outcome = outcome.unwrap();
    tell(&outcome.done, &outcome.now);
    assert_eq!(outcome.done.len(), 1);
    assert_eq!(outcome.now.outstanding.iter().map(|o| o.host.as_str()).collect::<Vec<_>>(), ["ch4:9000"]);
    assert!(took < Duration::from_secs(120), "{took:?}");
    assert!(repair(&scene).await.now.is_level());
    assert_same(&scene).await;
    scene.end().await;
}

/// On one shard, what somebody does by hand to a replicated table reaches every host.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_change_by_hand_that_every_host_has() {
    let scene = Scene::new("drift").await;
    let create = "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         CREATE TABLE u (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         ALTER TABLE t ADD COLUMN n UInt8;";
    scene.file("0001_start.sql", create);
    scene.apply().await.unwrap();
    assert!(compare(&scene).await.is_level());
    // Clocks may differ by five seconds, so what changed right after a migration may be from it.
    tokio::time::sleep(Duration::from_secs(7)).await;
    scene.run(1, "ALTER TABLE t DROP COLUMN n").await;
    scene.run(1, "ALTER TABLE u ADD COLUMN by_hand String").await;
    scene.run(1, "SYSTEM FLUSH LOGS query_log").await;
    scene.sync("t").await;
    scene.sync("u").await;
    let found = compare(&scene).await;
    tell(&[], &found);
    assert_eq!(gaps(&found, "ch1:9000"), gaps_of(&[("t", What::Drifted, false), ("u", What::Drifted, false)]));
    assert_eq!(gaps(&found, "ch2:9000"), gaps_of(&[("t", What::Drifted, false)]));
    let by_hand = |cause: &Cause| matches!(cause, Cause::ByHand { host, .. } if host == "ch1:9000");
    assert!(found.gaps.iter().all(|gap| by_hand(&gap.cause)));
    assert!(found.gaps[0].message.contains("column n"), "{}", found.gaps[0].message);
    // A migration that says the same makes it official.
    let same = "ALTER TABLE t DROP COLUMN IF EXISTS n;\nALTER TABLE u ADD COLUMN IF NOT EXISTS by_hand String;";
    // The query log knows a change only to the second.
    tokio::time::sleep(Duration::from_secs(2)).await;
    scene.file("0002_same.sql", same);
    scene.apply().await.unwrap();
    assert!(compare(&scene).await.is_level());
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn rows_that_nothing_brings_back() {
    let scene = Scene::new("lost").await;
    scene.file("0001_start.sql", "CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    for host in 1..=2 {
        scene.run(host, "INSERT INTO plain VALUES (5)").await;
    }
    scene.run(2, "DROP TABLE plain SYNC").await;
    let found = compare(&scene).await;
    assert!(found.gaps[0].message.contains("without its rows"), "{found}");
    let outcome = repair(&scene).await;
    assert_eq!(gaps(&outcome.now, "ch2:9000"), gaps_of(&[("plain", What::Rows, false)]));
    // It is still so for whoever looks next, and until there are rows.
    assert_eq!(gaps(&repair(&scene).await.now, "ch2:9000"), gaps_of(&[("plain", What::Rows, false)]));
    scene.run(2, "INSERT INTO plain VALUES (5)").await;
    assert!(repair(&scene).await.now.is_level());
    scene.end().await;
}

/// DROP TABLE without SYNC keeps the rows for eight minutes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_table_dropped_by_accident() {
    let scene = Scene::wide("accident").await;
    let create = "CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;";
    scene.file("0001_start.sql", create);
    scene.apply().await.unwrap();
    for host in 1..=4 {
        scene.run(host, "INSERT INTO plain VALUES (5)").await;
    }
    scene.run(3, "INSERT INTO t VALUES (5)").await;
    scene.sync("t").await;
    scene.run(4, "DROP TABLE plain").await;
    scene.run(4, "DROP TABLE t").await;
    let outcome = repair(&scene).await;
    assert!(outcome.done.is_empty(), "a new table would take the place of the old one");
    assert_eq!(
        gaps(&outcome.now, "ch4:9000"),
        gaps_of(&[("plain", What::Missing, false), ("t", What::Missing, false)])
    );
    for gap in &outcome.now.gaps {
        let Remedy::Person { advice } = &gap.remedy else { panic!("{gap:?}") };
        // What it says is what works.
        let (_, rest) = advice.split_once("UNDROP TABLE ").unwrap_or_else(|| panic!("{advice}"));
        let (table, _) = rest.split_once(". ").unwrap();
        scene.run(4, &format!("UNDROP TABLE {table}")).await;
    }
    assert!(repair(&scene).await.now.is_level());
    assert_eq!(scene.ask("SELECT count() FROM plain").await, [1; 4]);
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT count() FROM t").await, [0, 0, 1, 1]);
    scene.end().await;
}

/// Both machines of a shard are new. Nobody has its rows any more, and Keeper does not know that.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_shard_that_was_replaced() {
    let scene = Scene::wide("lostshard").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    for host in [1, 3] {
        scene.run(host, "INSERT INTO t VALUES (1, 'a')").await;
    }
    scene.sync("t").await;
    for host in [3, 4] {
        replace(&scene, host, &format!("ch{host}"));
        user(&scene, host).await;
    }
    let found = compare(&scene).await;
    tell(&[], &found);
    let t = found.gaps.iter().find(|gap| gap.host == "ch3:9000" && gap.object == "lostshard.t").unwrap();
    assert!(matches!(t.remedy, Remedy::Repair { destroys: true, .. }), "{t:#?}");
    assert!(t.message.contains("rows of shard 2 are lost"), "{}", t.message);
    let outcome = catch_up(&scene).await.repair(&scene.set(), Some(&found)).await.unwrap();
    tell(&outcome.done, &outcome.now);
    assert_eq!((outcome.now.repairs().count(), outcome.now.outstanding.len()), (0, 0));
    assert_same(&scene).await;
    scene.run(3, "INSERT INTO t VALUES (2, 'b')").await;
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toString(groupArray(id)) FROM t").await, ["[1]", "[1]", "[2]", "[2]"]);
    let replicas = "SELECT toUInt32(max(total_replicas) = 2 AND min(active_replicas) = 2) FROM system.replicas \
                    WHERE database = 'lostshard'";
    assert_eq!(scene.ask(replicas).await, [1; 4]);
    scene.end().await;
}

/// Keeper holds the place of a dead machine until its session ends.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn right_after_a_machine_was_replaced() {
    let scene = Scene::wide("atonce").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    // Its session lasts ten seconds, and a machine comes back in less.
    replace(&scene, 4, "ch4");
    user(&scene, 4).await;
    let outcome = repair(&scene).await;
    assert_eq!((outcome.now.repairs().count(), outcome.now.outstanding.len()), (0, 0));
    assert_same(&scene).await;
    scene.end().await;
}

/// The same, for longer than somebody wants to wait.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn while_keeper_holds_the_place_of_a_dead_machine() {
    let scene = Scene::wide("held").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    let mut places = Vec::new();
    for table in ["keephouse.migrations", "held.t"] {
        let path = "SELECT max(concat(zookeeper_path, '/replicas/', replica_name)) FROM system.replicas";
        let path = scene.ask(&format!("{path} WHERE concat(database, '.', table) = '{table}'")).await;
        places.push(path[3].as_str().unwrap().to_owned());
    }
    replace(&scene, 4, "ch4");
    user(&scene, 4).await;
    for place in &places {
        // Once the session of the old machine is over, the test has one that lasts.
        let start = Instant::now();
        while keeper(&scene, &format!("ls '{place}'")).contains("is_active") {
            assert!(start.elapsed() < Duration::from_secs(60), "{place}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        keeper(&scene, &format!("create '{place}/is_active' 'x'"));
    }
    let hasty = async || {
        let options = Options { patience: Duration::from_secs(2), ..scene.options() };
        connect(&scene, Arc::new(scene.wire()), options).await.repair(&scene.set(), None).await
    };
    let error = hasty().await.unwrap_err().to_string();
    assert!(error.contains("place-taken") && error.contains("open session of ch4"), "{error}");
    keeper(&scene, &format!("rm '{}/is_active'", places[0]));
    let now = hasty().await.unwrap().now;
    let reasons: Vec<&str> = now.outstanding.iter().map(|o| o.reason.as_str()).collect();
    assert!(
        reasons.iter().any(|why| why.contains("held.t in Keeper is still held by an open session of ch4")),
        "{now}"
    );
    assert_eq!(
        scene.ask("SELECT count() FROM system.tables WHERE database = 'held' AND name = 't'").await[3],
        json!(0)
    );
    keeper(&scene, &format!("rm '{}/is_active'", places[1]));
    let outcome = repair(&scene).await;
    assert_eq!((outcome.now.repairs().count(), outcome.now.outstanding.len()), (0, 0), "{}", outcome.now);
    assert_same(&scene).await;
    scene.end().await;
}
