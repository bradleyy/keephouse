//! Rebuilds whose tables are not where the ledger says: somebody let them change places by hand, gave the rebuild up, or
//! put another table there.
#![allow(clippy::unwrap_used)]

mod common;
mod rebuild_meddler;

use std::sync::Arc;

use common::{Scene, When, Wire, node};
use keephouse_core::check::Finding;
use keephouse_core::sql::{Query, Sql as _};
use keephouse_core::{Error, Result};
use keephouse_migrate::{Goal, Request, Ruling};
use rebuild_meddler::{LIMITED, apply_at_last, said, table_like};
use serde_json::Value;

const T: &str = "CREATE TABLE t (id UInt64, sku String) ENGINE =";
const OLD: &str = "ReplicatedMergeTree ORDER BY id";
const NEW: &str = "ReplicatedMergeTree ORDER BY (sku, id)";
/// The first statement after everything was copied.
const COPIED: &str = "SYSTEM FLUSH ASYNC INSERT QUEUE";

/// A table with the rows 0 to 99, and a migration that gives it another engine and takes that back.
async fn scene(name: &str, before: &str, up: &str, down: &str) -> Scene {
    let scene = Scene::new(name).await;
    scene.file("0001_t.sql", &format!("{T} {before};"));
    scene.apply().await.unwrap();
    add(&scene, 0, 100).await;
    scene.file("0002_r.sql", &format!("-- rebuild\n{T} {up};\n-- down\n-- rebuild\n{T} {down};\n"));
    scene
}

async fn insert(scene: &Scene, table: &str, first: u64, rows: u64) -> Result<()> {
    let sql = format!("INSERT INTO {table} SELECT number, toString(number) FROM numbers({first}, {rows})");
    scene.wire().execute(&node("ch1"), &Query::new(sql)).await
}

async fn add(scene: &Scene, first: u64, rows: u64) {
    insert(scene, "t", first, rows).await.unwrap();
    scene.sync("t").await;
}

/// Every row from 0 on is there once, on every host.
async fn has(scene: &Scene, table: &str, rows: u64) {
    scene.sync(table).await;
    let found = scene.ask(&format!("SELECT toJSONString((count(), uniqExact(id), max(id) + 1)) FROM {table}")).await;
    assert_eq!(found, vec![Value::from(format!("[{rows},{rows},{rows}]")); found.len()], "{table}");
}

async fn key(scene: &Scene) -> Vec<Value> {
    scene.ask("SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't'").await
}

async fn count(scene: &Scene, start: &str) -> Vec<Value> {
    let sql =
        format!("SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '{start}')");
    scene.ask(&sql).await
}

async fn on_both(scene: &Scene, sql: &str) {
    for host in [1, 2] {
        scene.run(host, sql).await;
    }
}

/// The rule, and all that a person reads.
fn refused<T: std::fmt::Debug>(answer: Result<T>) -> (String, String) {
    let error = answer.unwrap_err();
    let text = error.to_string();
    let (Error::Refused(all) | Error::Halted { refusals: all, .. }) = error else { panic!("{text}") };
    (all[0].rule.clone(), text)
}

async fn settle(scene: &Scene, step: Option<usize>, ruling: Ruling) -> Result<()> {
    // The lock of a program that died has to expire first.
    scene.engine().await.settle(&scene.set(), "0002_r", step, ruling).await
}

async fn findings(scene: &Scene) -> Vec<Finding> {
    scene.engine().await.check(&scene.set()).await.unwrap().findings
}

fn back() -> Request {
    Request { goal: Goal::Revert("0002_r".into()), ..Request::default() }
}

async fn run(scene: &Scene, request: &Request) -> Result<Vec<String>> {
    scene.engine().await.apply(&scene.set(), request, None).await
}

/// The program died before the exchange, and a person who read the statement somewhere finishes it by hand.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn tables_that_changed_places_by_hand_keep_every_row() {
    let scene = scene("by_hand", OLD, NEW, OLD).await;
    scene.die_at(When::Before, COPIED).await;
    // Only the old table has these.
    add(&scene, 100, 10).await;
    let shadow = table_like(&scene, "t__rebuild_").await;
    on_both(&scene, &format!("EXCHANGE TABLES t AND {shadow}")).await;
    // And only the new one these.
    insert(&scene, "t", 110, 10).await.unwrap();
    for when in [When::Before, When::After] {
        scene.die_at(when, "RENAME TABLE").await;
    }
    apply_at_last(&scene).await;
    has(&scene, "t", 120).await;
    assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
    assert!(said(&scene).iter().any(|s| s.contains("changed places")), "{:?}", said(&scene));
    let old = table_like(&scene, "t__before_").await;
    has(&scene, &old, 110).await;
    assert_eq!((count(&scene, "t__").await, scene.ask(LIMITED).await), (vec![1.into(); 2], vec![0.into(); 2]));
    scene.end().await;
}

/// The program saw the exchange, and somebody took it back after it had died.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn tables_that_were_put_back_by_hand_stop_the_rebuild() {
    let scene = scene("put_back", OLD, NEW, OLD).await;
    scene.die_at(When::Before, "RENAME TABLE").await;
    let shadow = table_like(&scene, "t__rebuild_").await;
    insert(&scene, "t", 100, 10).await.unwrap();
    scene.sync("t").await;
    let exchange = format!("EXCHANGE TABLES `put_back`.`t` AND `put_back`.`{shadow}`");
    on_both(&scene, &exchange).await;
    add(&scene, 110, 10).await;
    let (rule, text) = refused(scene.apply().await);
    assert_eq!(rule, "changed-places", "{text}");
    assert!(text.contains(&exchange) && text.contains("not run"), "{text}");
    // Rows that came in between are nowhere else.
    assert_eq!(refused(settle(&scene, None, Ruling::NotRun).await).0, "rows-differ");
    assert_eq!(scene.ask(&format!("SELECT countIf(id >= 100) FROM {shadow}")).await, [10, 10]);

    on_both(&scene, &exchange).await;
    scene.apply().await.unwrap();
    has(&scene, "t", 120).await;
    assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
    scene.end().await;
}

/// Only one host has the new table under the name. Whatever the program did there would be wrong on the other.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn tables_that_changed_places_on_one_host_stop_the_rebuild() {
    let scene = scene("by_half", OLD, NEW, OLD).await;
    scene.die_at(When::Before, COPIED).await;
    add(&scene, 100, 10).await;
    let shadow = table_like(&scene, "t__rebuild_").await;
    let exchange = format!("EXCHANGE TABLES `by_half`.`t` AND `by_half`.`{shadow}`");
    scene.run(1, &exchange).await;
    let (rule, text) = refused(scene.apply().await);
    assert_eq!(rule, "changed-places", "{text}");
    assert!(text.contains(&exchange) && text.contains("ch2"), "{text}");
    // Nobody waits for the rebuild with their merges and inserts.
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    assert_eq!(count(&scene, "t__rebuild_").await, [1, 1]);
    assert_eq!(refused(settle(&scene, None, Ruling::NotRun).await).0, "changed-places");

    // The way out that the message names.
    scene.run(2, &exchange).await;
    scene.apply().await.unwrap();
    has(&scene, "t", 110).await;
    assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
    scene.end().await;
}

/// While it had the name, the new table got rows that no other has. Then somebody took that back.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_new_table_with_rows_of_its_own_is_not_dropped() {
    let scene = scene("own_rows", OLD, NEW, OLD).await;
    scene.die_at(When::Before, COPIED).await;
    let shadow = table_like(&scene, "t__rebuild_").await;
    let exchange = format!("EXCHANGE TABLES t AND {shadow}");
    on_both(&scene, &exchange).await;
    insert(&scene, "t", 100, 10).await.unwrap();
    scene.sync("t").await;
    on_both(&scene, &exchange).await;
    // Another shape: the copy would start from nothing.
    scene.file("0002_r.sql", &format!("-- rebuild\n{T} ReplicatedMergeTree ORDER BY (id, sku);"));
    let (rule, text) = refused(scene.apply().await);
    assert_eq!(rule, "rows-differ", "{text}");
    assert!(text.contains(&shadow) && text.contains("10 rows"), "{text}");
    has(&scene, &shadow, 110).await;
    assert_eq!(refused(settle(&scene, None, Ruling::NotRun).await).0, "rows-differ");
    has(&scene, &shadow, 110).await;

    // The way out that the message names.
    scene.run(1, &format!("INSERT INTO t SELECT * FROM {shadow} WHERE id >= 100")).await;
    on_both(&scene, &format!("DROP TABLE {shadow} SYNC")).await;
    scene.apply().await.unwrap();
    has(&scene, "t", 110).await;
    assert_eq!(key(&scene).await, ["id, sku", "id, sku"]);
    scene.end().await;
}

/// Another table has the name now, and the one that the rebuild began with is gone.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_only_copy_of_a_table_is_not_dropped() {
    let scene = scene("only_copy", OLD, NEW, OLD).await;
    scene.die_at(When::Before, COPIED).await;
    let shadow = table_like(&scene, "t__rebuild_").await;
    on_both(&scene, "DROP TABLE t SYNC").await;
    on_both(&scene, "CREATE TABLE t (id UInt64, sku String) ENGINE = ReplicatedMergeTree('/t/only_copy/t', '{replica}') ORDER BY id").await;
    add(&scene, 0, 1).await;
    let (rule, text) = refused(scene.apply().await);
    assert_eq!(rule, "table-changed", "{text}");
    assert!(text.contains(&shadow) && text.contains("100 rows"), "{text}");
    has(&scene, &shadow, 100).await;

    // The way out that the message names.
    on_both(&scene, &format!("DROP TABLE {shadow} SYNC")).await;
    scene.apply().await.unwrap();
    has(&scene, "t", 1).await;
    assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
    scene.end().await;
}

/// The tables have changed places, so nobody can say that the step did not run.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_rebuild_that_changed_the_table_is_not_called_not_run() {
    for (name, text) in [("not_run_a", "EXCHANGE TABLES"), ("not_run_b", "RENAME TABLE")] {
        let scene = scene(name, OLD, NEW, OLD).await;
        scene.die_at(When::Before, "EXCHANGE TABLES").await;
        // Only the old table has these.
        add(&scene, 100, 10).await;
        scene.die_at(When::After, text).await;
        // And only the new one these.
        add(&scene, 110, 10).await;
        for step in [None, Some(1)] {
            let (rule, text) = refused(settle(&scene, step, Ruling::NotRun).await);
            assert_eq!(rule, "changed-places", "{text}");
        }
        // Rows are missing, so it is not done either.
        let (rule, text) = refused(settle(&scene, None, Ruling::Done).await);
        assert_eq!(rule, "not-finished", "{text}");
        scene.apply().await.unwrap();
        has(&scene, "t", 120).await;
        assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
        scene.end().await;
    }
}

/// Of a table that a rebuild set aside, the ledger knows that every row was copied. Of another one with such a name it
/// does not.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn an_old_table_that_the_ledger_does_not_know_is_not_passed_over() {
    let scene = scene("unknown_old", OLD, NEW, OLD).await;
    run(&scene, &Request::default()).await.unwrap();
    let old = table_like(&scene, "t__before_").await;
    run(&scene, &back()).await.unwrap();
    on_both(&scene, &format!("RENAME TABLE {old} TO kept")).await;
    on_both(
        &scene,
        &format!(
            "CREATE TABLE {old} AS kept ENGINE = ReplicatedMergeTree('/t/unknown_old/x', '{{replica}}') ORDER BY id"
        ),
    )
    .await;
    insert(&scene, &old, 900, 1).await.unwrap();
    let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals.iter().map(|r| r.rule.as_str()).collect::<Vec<_>>(), ["already-there"]);
    assert!(plan.refusals[0].reason.contains(&old), "{}", plan.refusals[0]);

    // The one that the rebuild set aside is known, whoever moved it meanwhile.
    on_both(&scene, &format!("DROP TABLE {old} SYNC")).await;
    on_both(&scene, &format!("RENAME TABLE kept TO {old}")).await;
    run(&scene, &Request::default()).await.unwrap();
    has(&scene, "t", 100).await;
    scene.end().await;
}

const VIEW: [&str; 2] = [
    "CREATE TABLE seen ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
    "CREATE MATERIALIZED VIEW v ON CLUSTER main TO seen AS SELECT id FROM t",
];

/// Somebody gives up a rebuild that died. The table must work as before.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_rebuild_that_is_given_up_leaves_nothing_behind() {
    for (name, view, when, text) in [
        // Merges are held back.
        ("give_up_a", false, When::After, "INSERT INTO keephouse.`rebuild"),
        ("give_up_b", false, When::After, "ALTER TABLE `give_up_b`.`t__rebuild"),
        // And the table refuses every insert.
        ("give_up_c", true, When::Before, "EXCHANGE TABLES"),
    ] {
        let scene = scene(name, OLD, NEW, OLD).await;
        for sql in VIEW.iter().filter(|_| view) {
            scene.run(1, sql).await;
        }
        scene.die_at(when, text).await;
        assert_eq!(scene.ask(LIMITED).await, [if view { 2 } else { 1 }; 2]);
        settle(&scene, None, Ruling::NotRun).await.unwrap();
        assert_eq!(scene.ask(LIMITED).await, [0, 0], "{name}");
        assert_eq!(count(&scene, "t__").await, [0, 0], "{name}");
        let stagings = "SELECT count() FROM system.tables WHERE database = 'keephouse' AND splitByChar('_', name)[3] = \
                        (SELECT substring(toString(uuid), 1, 8) FROM system.tables WHERE database = currentDatabase() AND name = 't')";
        assert_eq!(scene.ask(stagings).await, [0, 0], "{name}");
        add(&scene, 100, 10).await;
        has(&scene, "t", 110).await;
        on_both(&scene, "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1").await;

        // Whoever changes their mind begins anew.
        scene.apply().await.unwrap();
        has(&scene, "t", 110).await;
        assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
        scene.end().await;
    }
}

/// About a whole migration the word says whether it is there. On the way back that is the opposite of what the step did.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_migration_on_its_way_back_is_settled_by_whether_it_is_there() {
    for name in ["stays", "goes"] {
        let scene = scene(name, OLD, NEW, OLD).await;
        scene.apply().await.unwrap();
        // It dies in the copy, so the table still has the shape that the migration gave it.
        let wire =
            Arc::new(Wire { die_at: Some((When::After, "INSERT INTO keephouse.`rebuild".to_owned())), ..scene.wire() });
        let engine = scene.engine_with(scene.target(wire.clone()), scene.options()).await;
        let (set, request) = (scene.set(), back());
        tokio::select! {
            done = engine.apply(&set, &request, None) => panic!("it did not die: {done:?}"),
            () = wire.crashed.notified() => {}
        }
        let (rule, text) = refused(settle(&scene, None, Ruling::NotRun).await);
        assert!(rule == "not-finished" && text.contains("Revert the migration again"), "{text}");
        if name == "stays" {
            settle(&scene, None, Ruling::Done).await.unwrap();
            assert_eq!(findings(&scene).await, []);
            assert_eq!(
                (scene.ask(LIMITED).await, count(&scene, "t__re").await),
                (vec![0.into(); 2], vec![0.into(); 2])
            );
            assert_eq!(scene.apply().await.unwrap(), [""; 0], "it is there");
            assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
        }
        assert_eq!(run(&scene, &back()).await.unwrap(), ["0002_r"]);
        assert_ne!(key(&scene).await, ["sku, id", "sku, id"]);
        has(&scene, "t", 100).await;
        let found: Vec<String> = findings(&scene).await.into_iter().map(|finding| finding.check).collect();
        assert_eq!(found, ["migrations/pending"]);
        scene.end().await;
    }
}

async fn dies_settling(scene: &Scene, when: When, text: &str) {
    let wire = Arc::new(Wire { die_at: Some((when, text.to_owned())), ..scene.wire() });
    let engine = scene.engine_with(scene.target(wire.clone()), scene.options()).await;
    let set = scene.set();
    tokio::select! {
        done = engine.settle(&set, "0002_r", Some(1), Ruling::NotRun) => panic!("it did not die at {text}: {done:?}"),
        () = wire.crashed.notified() => {}
    }
}

/// The same for one step, and the program that puts everything away dies again and again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn giving_up_may_be_interrupted() {
    let scene = scene("give_up_d", OLD, NEW, OLD).await;
    scene.die_at(When::After, "INSERT INTO keephouse.`rebuild").await;
    for (when, text) in [
        (When::After, "ALTER TABLE `give_up_d`.`t`"),
        (When::After, "SYSTEM START MERGES"),
        (When::Before, "DROP TABLE IF EXISTS `give_up_d`"),
        (When::After, "DROP TABLE IF EXISTS `give_up_d`"),
    ] {
        dies_settling(&scene, when, text).await;
    }
    settle(&scene, Some(1), Ruling::NotRun).await.unwrap();
    assert_eq!((scene.ask(LIMITED).await, count(&scene, "t__").await), (vec![0.into(); 2], vec![0.into(); 2]));
    scene.apply().await.unwrap();
    has(&scene, "t", 100).await;
    scene.end().await;
}

/// A table that a rebuild held back, and no rebuild that would let it go again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_check_finds_a_table_that_is_still_held_back() {
    let scene = scene("held_back", OLD, NEW, OLD).await;
    let about = async |scene: &Scene| -> Vec<Finding> {
        let all = findings(scene).await;
        all.into_iter().filter(|f| f.check.starts_with("migrations/held-back")).collect()
    };
    scene.die_at(When::After, "INSERT INTO keephouse.`rebuild").await;
    // The migration is not at its end, and that is what a check says. Running it again lets the table go.
    assert_eq!(about(&scene).await, []);
    // A host that is away does not learn that the rebuild was given up.
    let engine = scene.engine_without("ch2").await;
    engine.settle(&scene.set(), "0002_r", None, Ruling::NotRun).await.unwrap();
    assert!(said(&scene).iter().any(|s| s.contains("ch2") && s.contains("check")), "{:?}", said(&scene));
    std::fs::remove_file(scene.folder.path().join("0002_r.sql")).unwrap();
    assert_eq!(scene.ask(LIMITED).await, [0, 1]);
    let found = about(&scene).await;
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!((found[0].subject.as_str(), found[0].check.as_str()), ("held_back.t", "migrations/held-back"));
    assert!(found[0].message.contains("ch2") && !found[0].message.contains("ch1"), "{found:?}");

    // Whoever does what it says has the table as it was.
    let fix = found[0].fix.clone().unwrap();
    for sql in fix.split_once("run: ").unwrap().1.split("; ") {
        scene.run(2, sql).await;
    }
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    assert_eq!(about(&scene).await, []);

    // Worse than a table that does not merge is one that takes no rows.
    scene.run(1, "ALTER TABLE t MODIFY SETTING max_parts_in_total = 0").await;
    let found = about(&scene).await;
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].severity, keephouse_core::check::Severity::Critical);
    assert!(found[0].message.contains("ch1") && found[0].message.contains("insert"), "{found:?}");
    scene.end().await;
}

/// Somebody edits the step of a rebuild that died, and it is about another table now.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_step_that_turns_to_another_table_does_not_forget_the_first() {
    let scene = scene("other_table", OLD, NEW, OLD).await;
    scene.run(1, "CREATE TABLE u ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id").await;
    scene.die_at(When::After, "INSERT INTO keephouse.`rebuild").await;
    scene.file("0002_r.sql", "-- rebuild\nCREATE TABLE u (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY tuple();");
    let (rule, text) = refused(scene.apply().await);
    assert_eq!(rule, "changed-step", "{text}");
    assert!(text.contains("other_table.t,") && text.contains("not run"), "{text}");
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);

    // The way out that the message names.
    settle(&scene, None, Ruling::NotRun).await.unwrap();
    assert_eq!(count(&scene, "t__").await, [0, 0]);
    scene.apply().await.unwrap();
    assert_eq!(count(&scene, "u__before_").await, [1, 1]);
    has(&scene, "t", 100).await;
    scene.end().await;
}

/// `--done` for a rebuild that has not reached the table.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_rebuild_that_did_not_change_the_table_is_not_called_done() {
    let scene = scene("not_done", OLD, NEW, OLD).await;
    scene.die_at(When::Before, COPIED).await;
    for step in [None, Some(1)] {
        let (rule, text) = refused(settle(&scene, step, Ruling::Done).await);
        assert_eq!(rule, "not-finished", "{text}");
    }
    assert_eq!(key(&scene).await, ["id", "id"]);
    scene.apply().await.unwrap();
    has(&scene, "t", 100).await;
    scene.end().await;
}

fn at(path: &str) -> String {
    format!("ReplicatedMergeTree('{path}', '{{replica}}')")
}

/// There, back and there again, with a path in Keeper that the file names.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_path_that_another_table_has_is_refused_before_anything_happens() {
    let [a, b, c] = ["a", "b", "c"].map(|end| at(&format!("/t/paths/{{shard}}/{end}")));
    let scene =
        scene("paths", &format!("{a} ORDER BY id"), &format!("{b} ORDER BY (sku, id)"), &format!("{c} ORDER BY id"))
            .await;
    run(&scene, &Request::default()).await.unwrap();
    run(&scene, &back()).await.unwrap();
    // The table that the way back set aside is at the path of the way there.
    let sql =
        "SELECT any(table) FROM system.replicas WHERE database = currentDatabase() AND endsWith(zookeeper_path, '/b')";
    let holder = scene.ask(sql).await[0].as_str().unwrap().to_owned();
    assert!(holder.starts_with("t__before_"), "{holder}");
    let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals.iter().map(|r| r.rule.as_str()).collect::<Vec<_>>(), ["same-path"]);
    let text = plan.refusals[0].to_string();
    assert!(text.contains(&holder) && text.contains("/t/paths/01/b") && text.contains("SYNC"), "{text}");

    // Not when an earlier step takes that table away.
    let file = scene.folder.path().join("0002_r.sql");
    let step = std::fs::read_to_string(&file).unwrap();
    std::fs::write(&file, format!("DROP TABLE {holder} SYNC;\n{step}")).unwrap();
    assert_eq!(scene.refusals().await, [""; 0]);
    std::fs::write(&file, step).unwrap();

    // A server keeps the path of a table for some minutes when it was dropped without SYNC.
    on_both(&scene, &format!("DROP TABLE {holder}")).await;
    let (rule, text) = refused(run(&scene, &Request::default()).await);
    assert_eq!(rule, "same-path");
    assert!(text.contains("minutes") && !text.contains(&holder), "{text}");
    let uuid = "SELECT toString(any(uuid)) FROM system.dropped_tables WHERE database = currentDatabase()";
    for (host, uuid) in [1, 2].into_iter().zip(scene.ask(uuid).await) {
        scene.run(host, &format!("UNDROP TABLE {holder} UUID '{}'", uuid.as_str().unwrap())).await;
        scene.run(host, &format!("DROP TABLE {holder} SYNC")).await;
    }
    run(&scene, &Request::default()).await.unwrap();
    has(&scene, "t", 100).await;
    assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
    scene.end().await;
}

/// The name of the table is in the path, and the first old table is dropped, as the documentation advises.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_path_with_the_name_of_the_table_does_not_stop_the_next_rebuild() {
    let engine = at("/t/tpath/{shard}/{table}");
    let scene = scene(
        "tpath",
        &format!("{engine} ORDER BY id"),
        &format!("{engine} ORDER BY (sku, id)"),
        &format!("{engine} ORDER BY id"),
    )
    .await;
    run(&scene, &Request::default()).await.unwrap();
    let first = table_like(&scene, "t__before_").await;
    run(&scene, &back()).await.unwrap();
    on_both(&scene, &format!("DROP TABLE {first} SYNC")).await;
    // A later run knows which names this one took.
    scene.die_at(When::After, "INSERT INTO keephouse.`rebuild").await;
    assert_eq!(count(&scene, "t__rebuild_").await, [1, 1]);
    assert!(table_like(&scene, "t__rebuild_").await.ends_with("_2"));
    run(&scene, &Request::default()).await.unwrap();
    has(&scene, "t", 100).await;
    assert_eq!(key(&scene).await, ["sku, id", "sku, id"]);
    scene.end().await;
}
