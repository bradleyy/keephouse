//! What a repair makes sure of before it changes something, and when it stops.
#![allow(clippy::unwrap_used)]

mod common;
#[path = "catchup/tools.rs"]
mod tools;

use std::sync::Arc;
use std::time::Duration;

use common::docs::documented_grants;
use common::{Scene, put_file};
use keephouse_core::plan::StopFlag;
use keephouse_core::{Error, Result};
use keephouse_migrate::Options;
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::catchup::report::{Outcome, What};
use serde_json::json;
use tokio::task::JoinHandle;
use tools::{
    At, Gate, START, assert_same, catch_up, compare, connect, done_on, gaps, gaps_of, keeper, repair, replace, tell,
    without,
};

const TWO_VIEWS: &str = "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE VIEW a AS SELECT id FROM t;
CREATE VIEW b AS SELECT id FROM t;";

/// Start a repair, and return when it is at the gate.
async fn started(scene: &Scene, gate: &Arc<Gate>, options: Options) -> JoinHandle<Result<Outcome>> {
    let catch_up = CatchUp::connect(gate.target(scene), options, scene.listener()).await.unwrap();
    let set = scene.set();
    let run = tokio::spawn(async move { catch_up.repair(&set, None).await });
    gate.reached().await;
    run
}

async fn views(scene: &Scene) -> serde_json::Value {
    let views = "SELECT toString(arraySort(groupArray(name))) FROM system.tables \
                 WHERE database = currentDatabase() AND engine = 'View'";
    scene.ask(views).await[1].clone()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn somebody_else_has_the_lock() {
    let scene = Scene::new("locked").await;
    scene.file("0001_start.sql", TWO_VIEWS);
    scene.apply().await.unwrap();
    scene.run(2, "DROP VIEW a").await;
    scene.run(2, "DROP VIEW b").await;
    let gate = Gate::new(&scene, At::Statement("CREATE VIEW"));
    let first = started(&scene, &gate, scene.options()).await;
    let hasty = Options { wait_for_lock: Duration::from_secs(2), ..scene.options() };
    let second = connect(&scene, Arc::new(scene.wire()), hasty).await.repair(&scene.set(), None).await;
    assert!(matches!(second, Err(Error::Locked(_))), "{second:?}");
    assert_eq!(views(&scene).await, "[]", "the first one still waits, and the second one did nothing");
    gate.open();
    assert!(first.await.unwrap().unwrap().now.is_level());
    scene.end().await;
}

/// Whoever adds a node has the lock for that, and gives the new one its tables under it. Nobody else may.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_node_operation_is_at_work() {
    let scene = Scene::wide("nodes").await;
    scene.file("0001_start.sql", TWO_VIEWS);
    scene.apply().await.unwrap();
    scene.run(3, "DROP VIEW a").await;
    scene.run(4, "DROP VIEW a").await;
    let holder = |beat: u32| {
        let holder = json!({"run": "r", "operation": "add-node ch4", "place": "ops-1", "step": "s", "beat": beat});
        format!("'{holder}'")
    };
    for (path, value) in [("", "'-'"), ("/wide", "'-'"), ("/wide/lock", holder(0).as_str())] {
        keeper(&scene, &format!("create '/keephouse{path}' {value}"));
    }
    assert!(keeper(&scene, "get '/keephouse/wide/lock'").contains("add-node"));
    let (catch_up, set) = (catch_up(&scene).await, scene.set());
    let beats = async {
        for beat in 1.. {
            tokio::time::sleep(Duration::from_secs(1)).await;
            keeper(&scene, &format!("set '/keephouse/wide/lock' {}", holder(beat)));
        }
    };
    let both = async { (catch_up.repair(&set, None).await, catch_up.repair_host(&set, "ch4").await) };
    let (refused, done) = tokio::select! {
        both = both => both,
        () = beats => unreachable!(),
    };
    keeper(&scene, "rm '/keephouse/wide/lock'");
    assert!(matches!(&refused, Err(Error::Locked(why)) if why.contains("add-node ch4 from ops-1")), "{refused:?}");
    let done = done.unwrap();
    assert_eq!(done_on(&done), ["ch4:9000"]);
    assert_eq!(gaps(&done.now, "ch3:9000"), gaps_of(&[("a", What::Missing, true)]));
    assert_eq!(done_on(&repair(&scene).await), ["ch3:9000"]);
    scene.end().await;
}

/// A machine that sleeps for a while, such as a laptop, does not know that another run took it for dead.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_lock_is_lost_in_the_middle() {
    let scene = Scene::new("takeover").await;
    scene.file("0001_start.sql", TWO_VIEWS);
    scene.apply().await.unwrap();
    scene.run(2, "DROP VIEW a").await;
    scene.run(2, "DROP VIEW b").await;
    let gate = Gate::new(&scene, At::Asleep("CREATE VIEW"));
    let options = Options { lease: Duration::from_secs(5), ..scene.options() };
    let run = started(&scene, &gate, options).await;
    let outcome = repair(&scene).await;
    assert_eq!((outcome.done.len(), outcome.now.is_level()), (2, true));
    gate.open();
    let error = run.await.unwrap().unwrap_err();
    assert!(matches!(error, Error::Locked(_)), "{error}");
    let sent = gate.wire.sent.lock().unwrap().iter().filter(|(_, sql)| sql.starts_with("CREATE VIEW")).count();
    assert_eq!(sent, 1, "one was on its way, and no other follows");
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn somebody_stops_a_repair() {
    let scene = Scene::new("stopped").await;
    scene.file("0001_start.sql", TWO_VIEWS);
    scene.apply().await.unwrap();
    scene.run(2, "DROP VIEW a").await;
    scene.run(2, "DROP VIEW b").await;
    let gate = Gate::new(&scene, At::Statement("CREATE VIEW"));
    let stop = StopFlag::default();
    let run = started(&scene, &gate, Options { stop: stop.clone(), ..scene.options() }).await;
    stop.stop();
    gate.open();
    let error = run.await.unwrap().unwrap_err();
    assert!(matches!(&error, Error::Stopped { next } if next.contains("stopped.b on ch2:9000")), "{error}");
    assert_eq!(views(&scene).await, "['a']");
    // It gave the lock back, so nobody has to wait until that expires.
    let hasty = Options { wait_for_lock: Duration::ZERO, ..scene.options() };
    let outcome = connect(&scene, Arc::new(scene.wire()), hasty).await.repair(&scene.set(), None).await.unwrap();
    assert_eq!((outcome.done.len(), outcome.now.is_level()), (1, true));
    scene.end().await;
}

/// Between the look and the statement somebody puts another table there.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_table_changes_right_before_its_statement() {
    let scene = Scene::wide("swapped").await;
    let create = |name: &str| format!("CREATE TABLE {name} (id UInt64) ENGINE = MergeTree ORDER BY id;\n");
    scene.file("0001_start.sql", &["a", "b", "c", "d"].map(create).concat());
    scene.apply().await.unwrap();
    let more = "ALTER TABLE a ADD COLUMN n UInt8;
         ALTER TABLE b ADD COLUMN n UInt8;
         DROP TABLE c;
         DROP TABLE d;";
    without(&scene, &[4], "0002_more.sql", more, true).await;

    let gate = Gate::new(&scene, At::Statement("ALTER TABLE"));
    let run = started(&scene, &gate, scene.options()).await;
    scene.run(4, "ALTER TABLE b ADD COLUMN mine String").await;
    scene.run(4, "DROP TABLE d SYNC").await;
    scene.run(4, create("d").trim_end().trim_end_matches(';')).await;
    scene.run(4, "INSERT INTO d VALUES (7)").await;
    gate.open();
    let outcome = run.await.unwrap().unwrap();
    tell(&outcome.done, &outcome.now);
    let left = [("b", What::Differs, false), ("d", What::LeftOver, false)];
    assert_eq!(gaps(&outcome.now, "ch4:9000"), gaps_of(&left));
    assert_eq!(outcome.done.len(), 2);
    assert_eq!(scene.ask("SELECT count() FROM system.columns WHERE database = 'swapped' AND name = 'n'").await[3], 1);
    let rows = "SELECT sum(total_rows) FROM system.tables WHERE database = currentDatabase() AND name = 'd'";
    assert_eq!(scene.ask(rows).await[3], json!(1));
    scene.end().await;
}

/// A Distributed table is made anew when it changes, and the old one may have rows that nobody has yet.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn rows_that_were_not_sent() {
    let scene = Scene::wide("unsent").await;
    let start = "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         CREATE TABLE d (id UInt64) ENGINE = Distributed(wide, unsent, t, id);
         CREATE TABLE e (id UInt64) ENGINE = Distributed(wide, unsent, t, id);";
    scene.file("0001_start.sql", start);
    scene.apply().await.unwrap();
    let more = "ALTER TABLE d ADD COLUMN n UInt8;\nALTER TABLE e ADD COLUMN n UInt8;";
    without(&scene, &[4], "0002_more.sql", more, true).await;
    for table in ["d", "e"] {
        scene.run(4, &format!("SYSTEM STOP DISTRIBUTED SENDS {table}")).await;
        let insert = "SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0 VALUES (2)";
        scene.run(4, &format!("INSERT INTO {table} {insert}")).await;
    }
    // A power cut may leave such a file.
    let queue = "SELECT max(data_path) FROM system.distribution_queue \
                 WHERE database = 'unsent' AND table = 'd' AND data_files = 1";
    let file = format!("{}1.bin", scene.ask(queue).await[3].as_str().unwrap());
    put_file(&scene.servers().container(4), &file, "spoiled");

    for _ in 0..2 {
        let outcome = repair(&scene).await;
        let why: Vec<&str> = outcome.now.outstanding.iter().map(|o| o.reason.as_str()).collect();
        assert!(why.len() == 1 && why[0].contains("unsent.d could not be repaired"), "{why:?}");
    }
    let outcome = repair(&scene).await;
    assert!(outcome.now.outstanding[0].reason.contains("has rows that it could not send"), "{}", outcome.now);
    let tables = "SELECT toString(arraySort(groupArray(name))) FROM system.tables WHERE database = currentDatabase()";
    assert_eq!(scene.ask(tables).await[3], "['d','d.keephouse','e','t']");
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(sum(id)) FROM t").await.iter().filter(|sum| **sum == json!(2)).count(), 2);
    // Whoever has looked at them can throw them away.
    scene.run(4, "DROP TABLE `d.keephouse` SYNC").await;
    assert!(repair(&scene).await.now.is_level());
    assert_same(&scene).await;
    scene.end().await;
}

/// Some features have to be allowed, and somebody did that for the migration.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn what_was_allowed_once_is_allowed_again() {
    let scene = Scene::new("allowed").await;
    let allow = |value: &str| format!("ALTER USER allowed SETTINGS {value}");
    for host in 1..=2 {
        scene.root(host, &allow("allow_suspicious_low_cardinality_types = 1")).await;
    }
    scene.file("0001_start.sql", "CREATE TABLE lc (x LowCardinality(UInt64)) ENGINE = MergeTree ORDER BY tuple();");
    scene.apply().await.unwrap();
    for host in 1..=2 {
        scene.root(host, &allow("NONE")).await;
    }
    scene.run(2, "DROP TABLE lc SYNC").await;
    let outcome = repair(&scene).await;
    assert_eq!((outcome.done.len(), outcome.now.is_level()), (1, true));
    scene.end().await;
}

/// Those in the documentation, and with less than that it says which right is missing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn few_rights_are_enough() {
    let mut grants = documented_grants("### Rights", "few");
    grants.push("GRANT CREATE, DROP, ALTER, SELECT, INSERT ON few.* TO few".into());
    let first = grants.len();
    let mut see = documented_grants("#### For repair and a full check", "few");
    let drop_replica = see.pop().unwrap();
    let scene = Scene::wide("few").await;
    for host in 1..=4 {
        scene.root(host, "REVOKE ALL ON *.* FROM few").await;
        for grant in &grants {
            scene.root(host, grant).await;
        }
    }
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    let error = catch_up(&scene).await.compare(&scene.set()).await.unwrap_err().to_string();
    assert!(see.iter().all(|grant| error.contains(grant.trim_end_matches(" TO few"))), "{error}");
    grants.extend(see);
    for host in 1..=4 {
        for grant in &grants[first..] {
            scene.root(host, grant).await;
        }
    }
    let more = "ALTER TABLE plain ADD COLUMN n UInt8;\nALTER TABLE t ADD COLUMN n UInt8;
         RENAME TABLE plain TO flat;\nDROP TABLE old;\nCREATE VIEW w AS SELECT 1 AS x;";
    without(&scene, &[4], "0002_more.sql", more, true).await;
    let outcome = repair(&scene).await;
    assert!(!outcome.done.is_empty() && outcome.now.is_level(), "{}", outcome.now);
    assert_same(&scene).await;

    replace(&scene, 4, "ch4");
    scene.root(4, "CREATE USER few DEFAULT DATABASE few").await;
    for grant in &grants {
        scene.root(4, grant).await;
    }
    let left = repair(&scene).await.now.outstanding;
    assert!(left.iter().any(|o| o.host == "ch4:9000" && o.reason.contains("SYSTEM DROP REPLICA")), "{left:#?}");
    for host in 1..=4 {
        scene.root(host, &drop_replica).await;
    }
    let outcome = repair(&scene).await;
    assert_eq!((outcome.now.repairs().count(), outcome.now.outstanding.len()), (0, 0), "{}", outcome.now);
    assert_same(&scene).await;
    scene.end().await;
}

/// The definition is the same everywhere, and still the host is not done.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_mutation_is_still_at_work() {
    let scene = Scene::wide("slow").await;
    let start = "CREATE TABLE t (id UInt64, n UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         CREATE TABLE u (id UInt64, n UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;";
    scene.file("0001_start.sql", start);
    scene.apply().await.unwrap();
    for table in ["t", "u"] {
        scene.run(3, &format!("INSERT INTO {table} VALUES (1, 1)")).await;
        scene.sync(table).await;
    }
    scene.run(4, "SYSTEM STOP MERGES t").await;
    scene.run(4, "SYSTEM STOP PULLING REPLICATION LOG u").await;
    let change = |table: &str| format!("ALTER TABLE {table} UPDATE n = n + 1 WHERE 1;\n");
    scene.file("0002_change.sql", &["t", "u"].map(change).concat());
    // It answers, and the migration does not wait for it.
    let options = Options { leave_behind: vec!["ch4".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &keephouse_migrate::Request::default(), None).await.unwrap();
    // An application does this all the time, and nobody waits for it.
    let of_app = |n: usize| format!("ALTER TABLE u UPDATE n = n + {n} WHERE 1");

    let hasty = Options { patience: Duration::from_secs(2), ..scene.options() };
    let catch_up_now = connect(&scene, Arc::new(scene.wire()), hasty).await;
    let found = catch_up_now.repair(&scene.set(), None).await.unwrap().now;
    tell(&[], &found);
    assert!(found.gaps.is_empty() && !found.is_level());
    let reasons: Vec<&str> = found.outstanding.iter().map(|o| o.reason.as_str()).collect();
    assert!(reasons.iter().any(|why| why.contains("of slow.t is still at work")), "{reasons:?}");
    assert!(reasons.iter().any(|why| why.contains("slow.u")), "{reasons:?}");
    assert!(found.outstanding.iter().all(|o| o.host == "ch4:9000" && o.busy), "{found:?}");
    scene.run(4, "SYSTEM START MERGES t").await;
    scene.run(4, "SYSTEM START PULLING REPLICATION LOG u").await;
    assert!(compare(&scene).await.is_level());

    tokio::time::sleep(Duration::from_secs(6)).await;
    scene.run(4, "SYSTEM STOP MERGES u").await;
    scene.run(3, &of_app(1)).await;
    let found = catch_up(&scene).await.compare(&scene.set()).await.unwrap();
    assert!(found.is_level(), "{found}");
    scene.run(4, "SYSTEM START MERGES u").await;
    scene.end().await;
}
