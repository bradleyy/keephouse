//! Hosts that miss things more than once, and whose tables have a past.
#![allow(clippy::unwrap_used)]

mod common;
#[path = "catchup/tools.rs"]
mod tools;

use common::Scene;
use keephouse_migrate::catchup::report::{Cause, Comparison, Gap, Remedy, What};
use serde_json::json;
use tools::{assert_same, compare, expire_queue, gaps, gaps_of, repair, without};

fn gap<'a>(found: &'a Comparison, host: &str, object: &str) -> &'a Gap {
    let gap = found.gaps.iter().find(|gap| gap.host == host && gap.object.ends_with(object));
    gap.unwrap_or_else(|| panic!("{object} on {host}: {found:#?}"))
}

fn advice(gap: &Gap) -> &str {
    let Remedy::Person { advice } = &gap.remedy else { panic!("{gap:#?}") };
    advice
}

/// The queue brought the first changes. When the host misses another one later, only that is missing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_step_never_runs_twice() {
    let scene = Scene::wide("twice").await;
    scene.file("0001_start.sql", "CREATE TABLE plain (id UInt64, n UInt64, s String) ENGINE = MergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    // From here on the values would not survive the same statements.
    let types = "ALTER TABLE plain DROP COLUMN s;
         ALTER TABLE plain ADD COLUMN s UInt64;
         ALTER TABLE plain MODIFY COLUMN n UInt8;
         ALTER TABLE plain MODIFY COLUMN n UInt64;";
    without(&scene, &[4], "0002_types.sql", types, false).await;
    // The queue still knows that it ran there, and a repair writes that down.
    assert!(compare(&scene).await.is_level());
    assert!(repair(&scene).await.done.is_empty());
    expire_queue(&scene);
    assert!(compare(&scene).await.is_level());
    for host in 1..=4 {
        scene.run(host, "INSERT INTO plain (id, n, s) VALUES (1, 300, 42)").await;
    }
    without(&scene, &[4], "0003_more.sql", "ALTER TABLE plain ADD COLUMN y UInt8;", true).await;
    let rows = "SELECT toString((n, s)) FROM plain";
    let outcome = repair(&scene).await;
    assert!(outcome.now.is_level());
    assert_eq!(outcome.done.len(), 1);
    assert_eq!(scene.ask(rows).await, ["(300,42)"; 4]);

    // A definition that the ledger does not know may be anything, so the statements are left to a person.
    scene.run(4, "ALTER TABLE plain ADD COLUMN mine UInt8").await;
    scene.run(4, "SYSTEM FLUSH LOGS query_log").await;
    without(&scene, &[4], "0004_more.sql", "ALTER TABLE plain ADD COLUMN z UInt8;", true).await;
    let outcome = repair(&scene).await;
    assert_eq!(gaps(&outcome.now, "ch4:9000"), gaps_of(&[("plain", What::Differs, false)]));
    assert!(outcome.done.is_empty());
    assert_eq!(scene.ask(rows).await, ["(300,42)"; 4]);
    // Once that is undone, there is no doubt any more.
    scene.run(4, "ALTER TABLE plain DROP COLUMN mine").await;
    assert!(repair(&scene).await.now.is_level());
    assert_same(&scene).await;
    assert_eq!(scene.ask(rows).await, ["(300,42)"; 4]);
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_shard_that_was_away_twice() {
    let scene = Scene::wide("shardtwice").await;
    scene.file("0001_start.sql", "CREATE TABLE t (id UInt64, n UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    let narrow = "ALTER TABLE t MODIFY COLUMN n UInt8;\nALTER TABLE t MODIFY COLUMN n UInt64;";
    without(&scene, &[3, 4], "0002_n.sql", narrow, true).await;
    without(&scene, &[3, 4], "0003_y.sql", "ALTER TABLE t ADD COLUMN y UInt8;", true).await;
    // The definition is the same before and after the first two, so nobody can see that they are missing.
    let unseen = |found: &Comparison| {
        assert!(found.gaps.iter().all(|gap| gap.what == What::Unseen), "{found}");
        assert!(found.outstanding.is_empty(), "{found}");
        found.gaps.len()
    };
    let outcome = repair(&scene).await;
    assert_eq!((outcome.done.len(), unseen(&outcome.now)), (1, 4));
    for host in [1, 3] {
        scene.run(host, "INSERT INTO t (id, n) VALUES (1, 300)").await;
    }
    scene.sync("t").await;
    without(&scene, &[3, 4], "0004_z.sql", "ALTER TABLE t ADD COLUMN z UInt8;", true).await;
    let outcome = repair(&scene).await;
    assert_eq!((outcome.done.len(), unseen(&outcome.now)), (1, 4));
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT n FROM t").await, [300; 4]);
    assert_same(&scene).await;
    scene.end().await;
}

/// Then it has later steps already when somebody repairs it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_that_came_back_in_between() {
    let scene = Scene::wide("between").await;
    scene.file("0001_start.sql", "CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    scene.run(4, "INSERT INTO plain VALUES (7)").await;
    // What is not on its disk yet is lost when it dies.
    scene.run(4, "SYSTEM FLUSH LOGS query_log").await;
    let missed = "ALTER TABLE plain ADD COLUMN a UInt64;\nALTER TABLE plain MODIFY COLUMN a UInt8;";
    without(&scene, &[4], "0002_a.sql", missed, true).await;
    scene.file("0003_b.sql", "ALTER TABLE plain ADD COLUMN b UInt8;\nALTER TABLE plain ADD COLUMN c UInt8;");
    scene.apply().await.unwrap();
    let outcome = repair(&scene).await;
    assert!(outcome.now.is_level());
    // Both steps, and the new column gets its place.
    assert_eq!(outcome.done.len(), 3);
    assert_same(&scene).await;
    assert_eq!(scene.ask("SELECT toString(groupArray(id)) FROM plain").await[3], "[7]");
    assert!(repair(&scene).await.done.is_empty());

    // The ledger has what the table was before the later step. With a change by hand that is something else.
    without(&scene, &[4], "0004_d.sql", "ALTER TABLE plain ADD COLUMN d UInt8;", true).await;
    scene.run(4, "ALTER TABLE plain ADD COLUMN mine UInt8").await;
    scene.file("0005_e.sql", "ALTER TABLE plain ADD COLUMN e UInt8;");
    scene.apply().await.unwrap();
    let outcome = repair(&scene).await;
    assert!(outcome.done.is_empty());
    assert_eq!(gaps(&outcome.now, "ch4:9000"), gaps_of(&[("plain", What::Differs, false)]));
    scene.end().await;
}

/// Without ON CLUSTER each host gives a table a UUID of its own, so that tells nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn tables_that_each_host_made_for_itself() {
    let scene = Scene::wide("adopted").await;
    let create = |name: &str| format!("CREATE TABLE IF NOT EXISTS {name} (id UInt64) ENGINE = MergeTree ORDER BY id;");
    for host in 1..=4 {
        for (name, rows) in [("plain", 1000), ("live", 1), ("next", 2)] {
            scene.run(host, create(name).trim_end_matches(';')).await;
            scene.run(host, &format!("INSERT INTO {name} SELECT {rows} FROM numbers({rows})")).await;
        }
    }
    scene.file("0001_start.sql", &["plain", "live", "next"].map(create).join("\n"));
    scene.apply().await.unwrap();
    without(&scene, &[4], "0002_archive.sql", "RENAME TABLE plain TO archive;", true).await;
    let found = compare(&scene).await;
    assert_eq!(gaps(&found, "ch4:9000"), gaps_of(&[("archive", What::Moved, true)]), "{found}");
    assert!(repair(&scene).await.now.is_level());
    assert_eq!(scene.ask("SELECT count() FROM archive").await, [1000; 4]);

    // The usual way to swap two tables.
    let swap = "RENAME TABLE live TO old;\nRENAME TABLE next TO live;";
    without(&scene, &[4], "0003_swap.sql", swap, true).await;
    assert!(repair(&scene).await.now.is_level());
    assert_eq!(scene.ask("SELECT toString((count(), any(id))) FROM live").await, ["(2,2)"; 4]);
    assert_eq!(scene.ask("SELECT toString((count(), any(id))) FROM old").await, ["(1,1)"; 4]);
    assert_same(&scene).await;

    // Whether this is the table that was dropped, nobody can prove.
    without(&scene, &[4], "0004_drop.sql", "DROP TABLE archive;", true).await;
    let outcome = repair(&scene).await;
    assert!(outcome.done.is_empty());
    assert_eq!(gaps(&outcome.now, "ch4:9000"), gaps_of(&[("archive", What::LeftOver, false)]));
    assert!(
        advice(gap(&outcome.now, "ch4:9000", ".archive")).contains("run DROP TABLE `adopted`.`archive` SYNC there")
    );
    assert_eq!(scene.ask("SELECT toString((count(), any(id))) FROM live").await, ["(2,2)"; 4]);
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn tables_that_renames_replaced() {
    let scene = Scene::wide("renames").await;
    let start = "CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;";
    scene.file("0001_start.sql", start);
    scene.apply().await.unwrap();
    for host in 1..=4 {
        scene.run(host, "INSERT INTO plain VALUES (666)").await;
    }
    let replace = "CREATE TABLE plain_new (id UInt64) ENGINE = MergeTree ORDER BY id;
         RENAME TABLE plain TO plain_old;
         RENAME TABLE plain_new TO plain;
         DROP TABLE plain_old;
         CREATE TABLE t_new (id UInt64, n UInt8) ENGINE = ReplicatedMergeTree ORDER BY id;
         RENAME TABLE t TO t_old;
         RENAME TABLE t_new TO t;
         DROP TABLE t_old;";
    without(&scene, &[4], "0002_replace.sql", replace, true).await;
    scene.run(3, "INSERT INTO t VALUES (1, 1)").await;
    let found = compare(&scene).await;
    let both = [("plain", What::Differs, true), ("t", What::Differs, true)];
    assert_eq!(gaps(&found, "ch4:9000"), gaps_of(&both), "{found}");
    assert!(found.gaps.iter().all(|gap| matches!(gap.remedy, Remedy::Repair { destroys: true, .. })), "{found}");
    assert!(repair(&scene).await.now.is_level());
    let uuids = "SELECT toString(groupArray(uuid)) FROM (SELECT uuid FROM system.tables \
                 WHERE database = currentDatabase() ORDER BY name)";
    let uuids = scene.ask(uuids).await;
    assert!(uuids.iter().all(|all| *all == uuids[0]), "{uuids:?}");
    assert_eq!(scene.ask("SELECT count() FROM plain").await, [0; 4]);
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT count() FROM t").await, [0, 0, 1, 1]);
    scene.end().await;
}

/// Applications do such things all the time, and none of it changes what a table is.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn what_changes_no_definition_explains_nothing() {
    let scene = Scene::wide("noop").await;
    let create = |name: &str| format!("CREATE TABLE {name} (id UInt64) ENGINE = MergeTree ORDER BY id;\n");
    scene.file("0001_start.sql", &["a", "b", "c"].map(create).concat());
    scene.apply().await.unwrap();
    let alter = |name: &str| format!("ALTER TABLE {name} ADD COLUMN n UInt8;\n");
    without(&scene, &[4], "0002_more.sql", &["a", "b", "c"].map(alter).concat(), true).await;
    scene.run(4, "CREATE TABLE IF NOT EXISTS a (id UInt64) ENGINE = MergeTree ORDER BY id").await;
    scene.run(4, "TRUNCATE TABLE b").await;
    scene.run(4, "ALTER TABLE c DROP PARTITION tuple()").await;
    scene.run(4, "SYSTEM FLUSH LOGS query_log").await;
    let found = compare(&scene).await;
    assert!(found.gaps.iter().all(|gap| matches!(gap.cause, Cause::Missed { .. })), "{found}");
    let outcome = repair(&scene).await;
    assert!(outcome.now.is_level());
    assert_eq!(outcome.done.len(), 3);
    assert_same(&scene).await;
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn better_views_made_by_hand_stay() {
    let scene = Scene::wide("better").await;
    scene.file(
        "0001_start.sql",
        "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE VIEW `my-view` AS SELECT id FROM t;
         CREATE VIEW v AS SELECT id FROM t;
         CREATE VIEW w AS SELECT id FROM t;",
    );
    scene.apply().await.unwrap();
    let more = "CREATE OR REPLACE VIEW `my-view` AS SELECT id, 1 AS x FROM t;
         CREATE OR REPLACE VIEW v AS SELECT id, 1 AS x FROM t;
         CREATE OR REPLACE VIEW w AS SELECT id, 1 AS x FROM t;
         ALTER TABLE t MODIFY SETTING old_parts_lifetime = 100;";
    without(&scene, &[4], "0002_more.sql", more, true).await;
    scene.run(4, "CREATE OR REPLACE VIEW `my-view` AS SELECT id, 1 AS x, 'by hand' AS y FROM t").await;
    scene.run(4, "CREATE OR REPLACE VIEW v AS SELECT id, 1 AS x, 'by hand' AS y FROM t").await;
    scene.run(4, "ALTER TABLE t MODIFY SETTING merge_with_ttl_timeout = 7").await;
    scene.run(4, "SYSTEM FLUSH LOGS query_log").await;
    let found = compare(&scene).await;
    assert!(matches!(gap(&found, "ch4:9000", ".my-view").cause, Cause::ByHand { .. }), "{found}");
    assert!(matches!(gap(&found, "ch4:9000", ".v").cause, Cause::ByHand { .. }), "{found}");
    // An upgrade of the server starts a new query log, and many have a TTL on theirs.
    scene.root(4, "TRUNCATE TABLE system.query_log").await;
    let outcome = repair(&scene).await;
    let left = [("my-view", What::Differs, false), ("v", What::Differs, false), ("t", What::Differs, false)];
    assert_eq!(gaps(&outcome.now, "ch4:9000"), gaps_of(&left));
    assert!(outcome.now.gaps.iter().all(|gap| gap.cause == Cause::Unknown));
    // This one is still as it was before the step.
    assert_eq!(outcome.done.len(), 1);
    let by_hand = "SELECT toUInt32(countIf(create_table_query LIKE '%by hand%')) FROM system.tables \
                   WHERE database = currentDatabase()";
    assert_eq!(scene.ask(by_hand).await, [0, 0, 0, 2]);
    assert!(advice(gap(&outcome.now, "ch4:9000", ".t")).contains("RESET SETTING merge_with_ttl_timeout"));
    scene.end().await;
}

/// A table that a repair made, and one whose name changed after its columns did.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_that_misses_something_again() {
    let scene = Scene::wide("again").await;
    scene.file("0001_start.sql", "CREATE TABLE r (id UInt64) ENGINE = MergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    let create = "CREATE TABLE p (id UInt64) ENGINE = MergeTree ORDER BY id;";
    without(&scene, &[4], "0002_more.sql", create, true).await;
    assert!(repair(&scene).await.now.is_level());
    scene.run(4, "INSERT INTO r VALUES (7)").await;
    let more = "ALTER TABLE p ADD COLUMN n UInt8;
         ALTER TABLE r ADD COLUMN n UInt8;
         RENAME TABLE r TO r2;
         ALTER TABLE r2 ADD COLUMN m UInt8;";
    without(&scene, &[4], "0003_more.sql", more, true).await;
    let outcome = repair(&scene).await;
    assert!(outcome.now.is_level());
    assert_eq!(outcome.done.len(), 4);
    assert_same(&scene).await;
    assert_eq!(scene.ask("SELECT count() FROM r2").await[3], json!(1));

    // A machine that was set up anew gets later changes like all others.
    tools::replace(&scene, 4, "ch4");
    tools::user(&scene, 4).await;
    repair(&scene).await;
    without(&scene, &[4], "0004_more.sql", "ALTER TABLE p ADD COLUMN k UInt8;", true).await;
    let outcome = repair(&scene).await;
    assert_eq!(outcome.now.repairs().count(), 0);
    assert_eq!(outcome.done.len(), 1);
    assert_same(&scene).await;
    scene.end().await;
}
