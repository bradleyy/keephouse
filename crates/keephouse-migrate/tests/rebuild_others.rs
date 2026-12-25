//! What others do to a table while it is rebuilt, and tables that cannot be rebuilt.
#![allow(clippy::unwrap_used)]

mod common;
mod rebuild_meddler;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use common::docs::documented_grants;
use common::{Scene, When, Wire, node};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Result};
use keephouse_migrate::report::Event;
use keephouse_migrate::{Goal, Request, Ruling};
use rebuild_meddler::{COPIED, LIMITED, SWAPPING, meddle, rule, said, table_like};
use serde_json::Value;

const OLD: &str = "CREATE TABLE t (id UInt64, sku String, day Date, note String) ENGINE = ReplicatedMergeTree \
                   PARTITION BY toYYYYMM(day) ORDER BY sku;";
const NEW: &str = "-- rebuild
    CREATE TABLE t (id UInt64, sku String, day Date, note String) ENGINE = ReplicatedMergeTree \
    PARTITION BY toQuarter(day) ORDER BY (day, id);";
/// The program dies before it sends the statement.
const DIES: Option<When> = Some(When::Before);
const ROWS: &str = "INSERT INTO t SELECT number, toString(number % 7), toDate('2026-01-01') + number % 180, 'x' \
                    FROM numbers(1000)";

/// The rows of a table, however they are stored.
async fn content(scene: &Scene, table: &str) -> Vec<Value> {
    let sql =
        format!("SELECT concat(toString(count()), ' ', toString(sum(cityHash64(id, sku, day, note)))) FROM {table}");
    scene.ask(&sql).await
}

async fn old_table(name: &str) -> Scene {
    let scene = Scene::new(name).await;
    scene.file("0001_t.sql", OLD);
    scene.apply().await.unwrap();
    for host in [1, 2] {
        scene.run(host, &format!("{ROWS} SETTINGS insert_deduplicate = 0")).await;
    }
    scene.sync("t").await;
    scene.file("0002_new.sql", NEW);
    scene
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn changes_of_copied_rows_are_copied_too() {
    for (number, change) in [
        "OPTIMIZE TABLE t FINAL",
        "ALTER TABLE t DROP PARTITION 202602",
        "ALTER TABLE t UPDATE note = 'changed' WHERE id < 50",
        "DELETE FROM t WHERE id % 3 = 1",
        "TRUNCATE TABLE t",
    ]
    .into_iter()
    .enumerate()
    {
        let scene = old_table(&format!("rebuild_change{number}")).await;
        // The same happens to a table that stays as it is.
        for host in [1, 2] {
            scene.run(host, "CREATE TABLE twin AS t ENGINE = MergeTree PARTITION BY toYYYYMM(day) ORDER BY sku").await;
            scene.run(host, "INSERT INTO twin SELECT * FROM t").await;
        }
        let more =
            "INSERT INTO t SELECT number, 'late', toDate('2026-02-01') + number % 90, 'late' FROM numbers(5000, 100)";
        let to_twin = |sql: &str| sql.replace(" t ", " twin ");
        let does = [change.to_owned(), more.to_owned()];
        let twins: Vec<(usize, String)> =
            [1, 2].iter().flat_map(|host| does.iter().map(|sql| (*host, to_twin(&format!("{sql} "))))).collect();
        let mut all: Vec<(usize, &str)> = does.iter().map(|sql| (1, sql.as_str())).collect();
        all.extend(twins.iter().map(|(host, sql)| (*host, sql.as_str())));
        // The second time is the new table.
        meddle(&scene, (COPIED, 2), &all, None).await.unwrap().unwrap_or_else(|e| panic!("{change}: {e}"));
        scene.sync("t").await;
        for host in [1, 2] {
            scene.run(host, "ALTER TABLE twin DELETE WHERE 0 SETTINGS mutations_sync = 1").await;
        }
        assert_eq!(content(&scene, "t").await, content(&scene, "twin").await, "{change}");
        scene.end().await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_change_right_at_the_exchange_is_not_swallowed() {
    let change_rows = [(1, "ALTER TABLE t UPDATE note = 'changed' WHERE id < 50")];
    let drop_rows = [(1, "ALTER TABLE t DROP PARTITION 202602")];
    for (number, change) in [change_rows, drop_rows].into_iter().enumerate() {
        let scene = old_table(&format!("rebuild_late{number}")).await;
        let stopped = meddle(&scene, (SWAPPING, 1), &change, None).await.unwrap();
        assert_eq!(rule(stopped), "changed-late");
        // It says so every time, until a person settles it. Meanwhile the tables merge as they should.
        for _ in 0..2 {
            assert_eq!(scene.ask(LIMITED).await, [0, 0]);
            scene.run(1, "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1, alter_sync = 2").await;
            assert_eq!(rule(scene.apply().await), "changed-late");
        }
        let (engine, set) = (scene.engine().await, scene.set());
        let not_run = engine.settle(&set, "0002_new", None, Ruling::NotRun).await;
        assert_eq!(rule(not_run.map(|()| Vec::new())), "changed-places");
        engine.settle(&set, "0002_new", None, Ruling::Done).await.unwrap();
        assert_eq!(scene.apply().await.unwrap(), [""; 0]);
        scene.end().await;
    }

    // A merge at that moment has to wait.
    let scene = old_table("rebuild_merge").await;
    let merge = [
        (1, "INSERT INTO t SELECT number, 'late', toDate('2026-02-01'), 'late' FROM numbers(5000, 100)"),
        (1, "OPTIMIZE TABLE t FINAL SETTINGS alter_sync = 0"),
        // Nobody can wait for a merge that is held back, so this is time for one that is not.
        (1, "SELECT sleep(3) FORMAT Null"),
    ];
    meddle(&scene, (SWAPPING, 1), &merge, None).await.unwrap().unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(count()) FROM t").await, [2100, 2100]);
    // The old table is free to merge again.
    let old =
        "SELECT any(name) FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't__before_')";
    let old = scene.ask(old).await[0].as_str().unwrap().to_owned();
    scene.run(1, &format!("OPTIMIZE TABLE {old} FINAL SETTINGS optimize_throw_if_noop = 1, alter_sync = 2")).await;
    scene.end().await;

    // A new column is not in the new table. All that is known there arrives all the same.
    let scene = old_table("rebuild_late_column").await;
    let changes = [
        (1, "ALTER TABLE t ADD COLUMN more UInt8"),
        (1, "INSERT INTO t SELECT number, 'late', toDate('2026-02-01'), 'late', 1 FROM numbers(5000, 100)"),
    ];
    let stopped = meddle(&scene, (SWAPPING, 1), &changes, None).await.unwrap();
    assert_eq!(rule(stopped), "changed-late");
    assert_eq!(rule(scene.apply().await), "changed-late");
    scene.engine().await.settle(&scene.set(), "0002_new", Some(1), Ruling::Done).await.unwrap();
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(count()) FROM t").await, [2100, 2100]);
    scene.end().await;
}

/// Rows that came right before the exchange are copied after it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_change_right_after_the_exchange_is_not_forgotten() {
    let late = [(1, "INSERT INTO t SELECT number, 'late', toDate('2026-02-01'), 'late' FROM numbers(5000, 100)")];
    let blocks = " SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;";
    let delete = [(2, "DELETE FROM t WHERE id >= 4990")];
    let update = [(
        2,
        "UPDATE t SET note = 'new' WHERE id < 10 SETTINGS allow_experimental_lightweight_update = 1, async_insert = 0",
    )];
    let merge = [
        (1, "INSERT INTO t SELECT 4000, 'new', toDate('2026-02-01'), 'new'"),
        (1, "INSERT INTO t SELECT 4001, 'new', toDate('2026-02-01'), 'new'"),
        (1, "OPTIMIZE TABLE t FINAL"),
    ];
    let empty = [(2, "TRUNCATE TABLE t")];
    for (number, (does, before, refused, left)) in [
        (&delete[..], "RENAME TABLE", true, 100),
        (&empty, "RENAME TABLE", true, 100),
        (&empty, "SYSTEM RESTART REPLICA", false, 0),
        (&update, "RENAME TABLE", true, 100),
        // They have arrived by then.
        (&delete, "SYSTEM RESTART REPLICA", false, 0),
        // They are about to arrive, and what others merge there says nothing about them.
        (&merge, r#""note":"staged""#, false, 100),
    ]
    .into_iter()
    .enumerate()
    {
        let scene = old_table(&format!("rebuild_after{number}")).await;
        scene.file("0002_new.sql", &NEW.replace(';', blocks));
        assert!(meddle(&scene, ("EXCHANGE", 1), &late, DIES).await.is_none());
        let answer = meddle(&scene, (before, 1), does, None).await.unwrap();
        if refused {
            assert_eq!(rule(answer), "changed-late", "{does:?}");
            assert_eq!(rule(scene.apply().await), "changed-late", "{does:?}");
        } else {
            answer.unwrap_or_else(|e| panic!("{does:?}: {e}"));
        }
        assert_eq!(scene.ask(LIMITED).await, [0, 0]);
        scene.sync("t").await;
        let there = scene.ask("SELECT toUInt32(countIf(id >= 4990)) FROM t").await;
        assert_eq!(there, [left, left], "{does:?}");
        scene.end().await;
    }
}

/// Servers that have no memory left for so many copies, before and after the exchange. Right before it,
/// somebody inserts rows.
struct Short {
    wire: Wire,
    left: AtomicUsize,
    afterwards: usize,
    swaps: AtomicBool,
}

#[async_trait]
impl Sql for Short {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.wire.query(node, query).await
    }

    async fn execute(&self, to: &Node, query: &Query) -> Result<()> {
        if query.sql.starts_with("EXCHANGE") && !self.swaps.swap(true, Ordering::SeqCst) {
            let more = "INSERT INTO t SELECT number, 'late', toDate('2026-02-01'), 'late' FROM numbers(5000, 100)";
            self.wire.execute(&node("ch1"), &Query::new(more)).await?;
            self.left.store(self.afterwards, Ordering::SeqCst);
        }
        let less = |left: usize| left.checked_sub(1);
        if query.sql.starts_with("INSERT INTO keephouse.`rebuild")
            && self.left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, less).is_ok()
        {
            let message = "memory limit exceeded".to_owned();
            return Err(Error::Sql { node: to.name.clone(), code: Some(241), message });
        }
        self.wire.execute(to, query).await
    }
}

/// It is not the rows that are at fault, so nobody has to do anything about them.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_server_that_is_short_of_memory_is_asked_again() {
    let scene = old_table("rebuild_memory").await;
    let run = async |left, afterwards| {
        let mut target = scene.target(Arc::new(scene.wire()));
        let left = AtomicUsize::new(left);
        target.sql = Arc::new(Short { wire: scene.wire(), left, afterwards, swaps: AtomicBool::new(false) });
        let engine = scene.engine_with(target, scene.options()).await;
        engine.apply(&scene.set(), &Request::default(), None).await
    };
    let count = "SELECT toUInt32(count()) FROM t";
    run(2, 2).await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask(count).await, [2100, 2100]);

    scene.file("0003_back.sql", &format!("-- rebuild\n{}", OLD.replace("ORDER BY sku", "ORDER BY (sku, id)")));
    assert_eq!(rule(run(0, usize::MAX).await), "statement-failed");
    // It has changed places, and what is missing comes with the next run.
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask(count).await, [2200, 2200]);
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn another_definition_starts_the_copy_again() {
    let scene = old_table("rebuild_again").await;
    let before = content(&scene, "t").await;
    let change = (1, "ALTER TABLE t MODIFY COLUMN note String DEFAULT 'none'");
    let stopped = meddle(&scene, (COPIED, 1), &[change], None).await.unwrap();
    assert_eq!(rule(stopped), "table-changed");
    scene.apply().await.unwrap();
    assert_eq!(content(&scene, "t").await, before);
    scene.end().await;

    // The program dies when everything is copied, and somebody changes the file.
    let scene = old_table("rebuild_again2").await;
    assert!(meddle(&scene, (COPIED, 2), &[], DIES).await.is_none());
    let other = NEW.replace("(day, id)", "(id, day)");
    scene.file("0002_new.sql", &other);
    // Once the tables may have changed places, it is too late for that.
    assert!(meddle(&scene, ("EXCHANGE", 1), &[], DIES).await.is_none());
    scene.file("0002_new.sql", NEW);
    assert_eq!(rule(scene.apply().await), "changed-step");
    scene.file("0002_new.sql", &other);
    scene.apply().await.unwrap();
    assert_eq!(content(&scene, "t").await, before);
    let key = "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't'";
    assert_eq!(scene.ask(key).await, ["id, day", "id, day"]);
    // The first run held back merges when it died, and that is not how the table was.
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_cannot_be_rebuilt_is_left_alone() {
    let scene = old_table("rebuild_refused").await;
    let before = content(&scene, "t").await;
    let tables = "SELECT arrayStringConcat(arraySort(groupArray(name)), ' ') FROM system.tables WHERE database = currentDatabase() AND name LIKE 't%'";
    let new = |columns: &str, engine: &str| format!("-- rebuild\nCREATE TABLE t ({columns}) ENGINE = {engine};");
    let columns = "id UInt64, sku String, day Date, note String";
    // What the plan can see already.
    for (engine, expected) in [
        ("ReplicatedReplacingMergeTree ORDER BY id", "order-matters"),
        ("ReplicatedCollapsingMergeTree(id) ORDER BY id", "order-matters"),
        ("Log", "not-a-mergetree"),
    ] {
        scene.file("0002_new.sql", &new(columns, engine));
        assert_eq!(scene.refusals().await, [expected], "{engine}");
    }
    scene.file("0002_new.sql", NEW);
    let engine = scene.engine_with(scene.balanced(Arc::new(scene.wire())), scene.options()).await;
    let plan = engine.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals[0].rule, "needs-every-host");

    // What is looked at when its turn comes, because an earlier step may change it.
    let plain = "ReplicatedMergeTree ORDER BY (day, id)";
    for (setup, columns, engine, expected, cleanup) in [
        ("", "id UInt64, sku String", "ReplicatedMergeTree ORDER BY id", "columns-differ", ""),
        ("", "id UInt64, sku String, day Date, note String, more UInt8", plain, "columns-differ", ""),
        ("", "id UInt8, sku String, day Date, note String", plain, "values-do-not-fit", ""),
        ("", columns, "MergeTree ORDER BY id", "not-replicated", ""),
        // Nobody can count these beforehand, but the copy stops at the first.
        ("", "id UInt64, sku Array(String), day Date, note String", plain, "statement-failed", ""),
        (
            "CREATE MATERIALIZED VIEW v ENGINE = Log AS SELECT toStartOfDay(day) AS d FROM t",
            "id UInt64, sku String, day String, note String",
            "ReplicatedMergeTree ORDER BY id",
            "view-breaks",
            "DROP TABLE v",
        ),
        (
            "CREATE MATERIALIZED VIEW v REFRESH EVERY 1 YEAR APPEND TO t EMPTY AS SELECT 1::UInt64 AS id, '' AS sku, today() AS day, '' AS note",
            columns,
            plain,
            "refreshed-view",
            "DROP TABLE v",
        ),
        (
            "CREATE TABLE q (id UInt64) ENGINE = Kafka SETTINGS kafka_broker_list = 'localhost:1', kafka_topic_list = 'x', \
             kafka_group_name = 'x', kafka_format = 'JSONEachRow'; CREATE MATERIALIZED VIEW v TO t AS SELECT id FROM q",
            columns,
            plain,
            "stream",
            "DROP TABLE v; DROP TABLE q",
        ),
    ] {
        for host in [1, 2] {
            for sql in setup.split("; ").filter(|sql| !sql.is_empty()) {
                scene.run(host, sql).await;
            }
        }
        scene.file("0002_new.sql", &new(columns, engine));
        let answer = scene.apply().await;
        assert_eq!(rule(answer), expected, "{columns} {engine} {setup}");
        for host in [1, 2] {
            for sql in cleanup.split("; ").filter(|sql| !sql.is_empty()) {
                scene.run(host, sql).await;
            }
        }
    }
    // Merges go on, and the table is as it was.
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    assert_eq!(content(&scene, "t").await, before);

    // In the end the right file works, and takes away what the others left.
    scene.file("0002_new.sql", NEW);
    scene.apply().await.unwrap();
    assert_eq!(content(&scene, "t").await, before);
    let left = scene.ask(tables).await;
    assert!(left.iter().all(|names| names.as_str().unwrap().split(' ').count() == 2), "{left:?}");
    scene.end().await;
}

/// A table with a view refuses inserts during the exchange, and not a moment longer.
#[tokio::test]
#[ignore = "needs Docker"]
async fn inserts_go_on_right_after_the_exchange() {
    let scene = old_table("rebuild_open").await;
    let view = "CREATE TABLE seen (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
                CREATE MATERIALIZED VIEW reader TO seen AS SELECT id FROM t WHERE id >= 5000;";
    scene.file("0002_new.sql", &format!("{view}\n{NEW}"));
    // The next statement after it.
    let more = [
        (1, "INSERT INTO t SETTINGS async_insert = 0 SELECT 5001, 'new', toDate('2026-02-01'), 'new'"),
        (2, "INSERT INTO t SETTINGS async_insert = 0 SELECT 5002, 'new', toDate('2026-02-01'), 'new'"),
    ];
    meddle(&scene, ("RENAME TABLE", 1), &more, None).await.unwrap().unwrap();
    for (table, rows) in [("t", 2002), ("seen", 2)] {
        scene.sync(table).await;
        assert_eq!(scene.ask(&format!("SELECT toUInt32(count()) FROM {table}")).await, [rows, rows], "{table}");
    }
    scene.end().await;
}

/// The same rows come twice, and the program dies when it knows of the second ones but has not attached
/// them. The next run must not take the first ones for them, and ClickHouse must not drop them as a repeat.
#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_look_the_same_are_told_apart() {
    let scene = Scene::new("rebuild_same").await;
    scene.file("0001_t.sql", OLD);
    scene.apply().await.unwrap();
    scene.run(1, ROWS).await;
    scene.file("0002_new.sql", NEW);
    assert!(meddle(&scene, (SWAPPING, 1), &[], DIES).await.is_none());
    scene.run(1, &format!("{ROWS} SETTINGS insert_deduplicate = 0")).await;
    let before = content(&scene, "t").await;
    assert!(meddle(&scene, ("ATTACH PARTITION", 1), &[], DIES).await.is_none());
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(count()) FROM t").await, [2000, 2000]);
    assert_eq!(content(&scene, "t").await[0], before[0]);
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn values_are_looked_at_before_anything_is_made() {
    let scene = Scene::new("rebuild_fit_first").await;
    scene.file("0001_t.sql", OLD);
    scene.apply().await.unwrap();
    scene.run(1, ROWS).await;
    // The plan cannot say it, because the first step changes the table.
    let new = NEW.replace("id UInt64", "id UInt8");
    scene.file("0002_new.sql", &format!("ALTER TABLE t COMMENT COLUMN note 'x';\n{new}"));
    assert_eq!(scene.refusals().await, [""; 0]);
    let answer = scene.apply().await;
    assert!(format!("{answer:?}").contains("744 rows"), "{answer:?}");
    assert_eq!(rule(answer), "values-do-not-fit");
    let made = "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't__')";
    assert_eq!(scene.ask(made).await, [0, 0]);
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_value_that_arrives_later_must_fit_too() {
    let scene = Scene::new("rebuild_fit").await;
    scene.file("0001_t.sql", OLD);
    scene.apply().await.unwrap();
    scene.run(1, &ROWS.replace("numbers(1000)", "numbers(200)")).await;
    scene.file("0002_new.sql", &NEW.replace("id UInt64", "id UInt8"));
    let more = [(2, "INSERT INTO t SELECT 300, 'late', toDate('2026-02-01'), 'late'")];
    let refused = meddle(&scene, (COPIED, 1), &more, None).await.unwrap();
    assert_eq!(rule(refused), "values-do-not-fit");
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    scene.run(1, "ALTER TABLE t DELETE WHERE id = 300 SETTINGS mutations_sync = 2").await;
    // After the last look at the old table, a person has to help.
    let refused = meddle(&scene, (SWAPPING, 1), &more, None).await.unwrap();
    assert_eq!(rule(refused), "values-do-not-fit");
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    let kind = "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'id'";
    assert_eq!(scene.ask(kind).await, ["UInt8", "UInt8"]);
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(count()) FROM t").await, [200, 200]);
    scene.end().await;
}

/// Rows that a copy would not see, or see as they were.
#[tokio::test]
#[ignore = "needs Docker"]
async fn hidden_rows_stop_a_rebuild() {
    let scene = Scene::new("rebuild_hidden").await;
    let settings = "SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1";
    scene.file("0001_t.sql", &OLD.replace("ORDER BY sku", &format!("ORDER BY sku {settings}")));
    scene.apply().await.unwrap();
    scene.run(1, ROWS).await;
    scene.file("0002_new.sql", NEW);
    scene
        .run(1, "UPDATE t SET note = 'patched' WHERE id < 10 SETTINGS allow_experimental_lightweight_update = 1")
        .await;
    scene.sync("t").await;
    let before = content(&scene, "t").await;
    assert_eq!(rule(scene.apply().await), "patch-parts");
    scene.run(1, "ALTER TABLE t APPLY PATCHES SETTINGS mutations_sync = 2").await;

    // Somebody hides rows from the program right before it copies them.
    let policy = "CREATE ROW POLICY some ON rebuild_hidden.t USING id >= 500 TO rebuild_hidden";
    let hides = [(1, policy), (2, policy)];
    let stopped = meddle(&scene, ("INSERT INTO keephouse.`rebuild", 1), &hides, None).await.unwrap();
    assert_eq!(rule(stopped), "rows-missing");
    // From then on it stops before it copies.
    assert_eq!(rule(scene.apply().await), "row-policy");
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    for host in [1, 2] {
        scene.root(host, "DROP ROW POLICY some ON rebuild_hidden.t").await;
    }
    scene.run(1, "DELETE FROM t WHERE id = 700 SETTINGS lightweight_deletes_sync = 2").await;
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(count()) FROM t").await, [999, 999]);
    assert_eq!(scene.ask("SELECT toUInt32(countIf(note = 'patched')) FROM t").await, [10, 10]);
    assert_ne!(content(&scene, "t").await, before);
    scene.end().await;

    let scene = Scene::new("rebuild_hidden_late").await;
    scene.file("0001_t.sql", &OLD.replace("ORDER BY sku", &format!("ORDER BY sku {settings}")));
    scene.apply().await.unwrap();
    scene.run(1, ROWS).await;
    scene.sync("t").await;
    scene.file("0002_new.sql", NEW);
    let update = "UPDATE t SET note = 'patched' WHERE id < 10 SETTINGS allow_experimental_lightweight_update = 1";
    assert_eq!(rule(meddle(&scene, (SWAPPING, 1), &[(1, update)], None).await.unwrap()), "changed-late");
    scene.end().await;
}

/// With a user that has nothing but the grants in the documentation and those for its own database.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_documented_grants_are_enough_for_a_rebuild() {
    let scene = old_table("rebuild_rights").await;
    let before = content(&scene, "t").await;
    scene.run(1, "CREATE MATERIALIZED VIEW reader ON CLUSTER main ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM t").await;
    let grant = async |grants: &[String]| {
        for (host, grant) in [1, 2].into_iter().flat_map(|host| grants.iter().map(move |grant| (host, grant))) {
            scene.root(host, grant).await;
        }
    };
    let name = "rebuild_rights";
    grant(&[
        format!("REVOKE ALL ON *.* FROM {name}"),
        format!("GRANT CREATE, DROP, ALTER, SELECT, INSERT ON {name}.* TO {name}"),
    ])
    .await;
    grant(&documented_grants("### Rights", name)).await;
    grant(&documented_grants("#### For a rebuild", name)).await;
    // The second run reads what the first one left, and what the logs say about it.
    assert!(meddle(&scene, ("EXCHANGE", 1), &[], DIES).await.is_none());
    scene.apply().await.unwrap();
    assert_eq!(content(&scene, "t").await, before);
    let events = std::mem::take(&mut *scene.events.lock().unwrap());
    assert!(!events.iter().any(|event| matches!(event, Event::Warning { .. })), "{events:#?}");
    scene.end().await;
}

/// A right that is missing on one host shows before anything has begun. Without the look before, a rebuild stops part way
/// for each of these, or waits for ever.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_missing_right_stops_a_rebuild_before_it_begins() {
    let name = "rebuild_less";
    let scene = old_table(name).await;
    let grants: Vec<String> = [format!("GRANT CREATE, DROP, ALTER, SELECT, INSERT ON {name}.* TO {name}")]
        .into_iter()
        .chain(documented_grants("### Rights", name))
        .chain(documented_grants("#### For a rebuild", name))
        .collect();
    let own = format!("`{name}`.*");
    let rights = [
        ("SYSTEM MERGES", "*.*"),
        ("SYSTEM SYNC REPLICA", "*.*"),
        ("SYSTEM RESTART REPLICA", "*.*"),
        ("SYSTEM FLUSH ASYNC INSERT QUEUE", "*.*"),
        // Without it nobody knows what other databases read of the table.
        ("SHOW COLUMNS", "*.*"),
        ("DROP TABLE", "`keephouse`.*"),
        ("INSERT", &own),
        ("CREATE TABLE", &own),
        ("DROP TABLE", &own),
        ("ALTER SETTINGS", &own),
        ("ALTER DELETE", &own),
    ];
    for host in [1, 2] {
        scene.root(host, &format!("REVOKE ALL ON *.* FROM {name}")).await;
        for grant in &grants {
            scene.root(host, grant).await;
        }
    }
    let engine = scene.engine().await;
    let (set, latest) = (scene.set(), Request::default());
    for (right, place) in rights {
        scene.root(2, &format!("REVOKE {right} ON {place} FROM {name}")).await;
        let plan = engine.plan(&set, &latest).await.unwrap();
        let [refusal] = &plan.refusals[..] else { panic!("{right}: {:?}", plan.refusals) };
        assert_eq!(refusal.rule, "missing-right");
        let named = format!("on ch2:9000: {right} ON {place}");
        assert!(refusal.reason.ends_with(&named), "{named}: {}", refusal.reason);
        assert!(matches!(scene.apply().await, Err(Error::Refused(_))), "{right}");
        for grant in &grants {
            scene.root(2, grant).await;
        }
    }
    // Whoever has these rights only here does not even see that there are other tables.
    const OF_TABLES: &str = "SHOW TABLES, SYSTEM MERGES, SYSTEM SYNC REPLICA, SYSTEM RESTART REPLICA";
    scene.root(2, &format!("REVOKE {OF_TABLES}, SHOW COLUMNS ON *.* FROM {name}")).await;
    scene.root(2, &format!("GRANT {OF_TABLES} ON {name}.* TO {name}")).await;
    let refusals = engine.plan(&set, &latest).await.unwrap().refusals;
    let [refusal] = &refusals[..] else { panic!("{refusals:?}") };
    assert!(refusal.reason.ends_with("on ch2:9000: SHOW COLUMNS ON *.*, SHOW TABLES ON *.*"), "{}", refusal.reason);
    for grant in &grants {
        scene.root(2, grant).await;
    }
    // Rights for these tables alone are enough.
    let before = content(&scene, "t").await;
    assert_eq!(engine.plan(&set, &latest).await.unwrap().refusals, []);
    scene.apply().await.unwrap();
    assert_eq!(content(&scene, "t").await, before);
    scene.end().await;
}

/// Each rebuild keeps the table that was there before it, so there is one under the first name when the same step runs
/// again.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_rebuild_goes_there_and_back_and_there_again() {
    let scene = old_table("rebuild_back").await;
    let before = content(&scene, "t").await;
    scene.file("0002_new.sql", &format!("{NEW}\n-- down\n-- rebuild\n{OLD}"));
    let back = Request { goal: Goal::Revert("0002_new".into()), ..Request::default() };
    let engine = scene.engine().await;
    let mut there = Vec::new();
    for request in [Request::default(), back.clone(), Request::default(), back] {
        let plan = engine.plan(&scene.set(), &request).await.unwrap();
        assert_eq!(plan.refusals, []);
        engine.apply(&scene.set(), &request, Some(&plan)).await.unwrap();
        if request.goal == Goal::Latest {
            there.push(content(&scene, "t").await);
        } else {
            assert_eq!(content(&scene, "t").await, before);
        }
    }
    assert_eq!(there[0], there[1]);
    let kept =
        "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't__before_')";
    assert_eq!(scene.ask(kept).await[0], 4);

    // Nobody knows whose this is, so it stays, and the plan says so.
    let shadow = "SELECT any(replace(name, '__before_', '__rebuild_')) FROM system.tables WHERE \
                  database = currentDatabase() AND name LIKE 't\\_\\_before\\_%' AND name NOT LIKE '%\\_2'";
    let shadow = scene.ask(shadow).await[0].as_str().unwrap().to_owned();
    scene.run(1, &format!("CREATE TABLE {shadow} (a UInt8) ENGINE = Memory")).await;
    let plan = engine.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals.iter().map(|r| r.rule.as_str()).collect::<Vec<_>>(), ["already-there"]);
    scene.end().await;
}

/// Whatever a policy hides in a table, or a Merge table reads by a pattern: it would show in the tables that a
/// rebuild makes.
#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_do_not_show_where_nobody_expects_them() {
    let scene = old_table("rebuild_shown").await;
    let made = "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 't__')";
    for (create, drop, expected) in [
        (
            "CREATE ROW POLICY own ON rebuild_shown.t USING id < 10 TO default",
            "DROP ROW POLICY own ON rebuild_shown.t",
            Some("row-policy"),
        ),
        ("CREATE TABLE every AS t ENGINE = Merge(currentDatabase(), '^t')", "DROP TABLE every", Some("merge-table")),
        (
            "CREATE TABLE every AS t ENGINE = Merge(REGEXP('^rebuild_shown$'), '_')",
            "DROP TABLE every",
            Some("merge-table"),
        ),
        ("CREATE TABLE every AS t ENGINE = Merge('default', '^t')", "DROP TABLE every", None),
        ("CREATE TABLE every AS t ENGINE = Merge(currentDatabase(), '^t\\\\d*$')", "SELECT 1", None),
    ] {
        for host in [1, 2] {
            scene.run(host, create).await;
        }
        let refusals: Vec<&str> = expected.into_iter().collect();
        assert_eq!(scene.refusals().await, refusals, "{create}");
        // The plan may be older than the policy.
        if let Some(expected) = expected {
            let change = format!("ALTER TABLE t COMMENT COLUMN note 'x{expected}';\n{NEW}");
            scene.file("0002_new.sql", &change);
            assert_eq!(rule(scene.apply().await), expected, "{create}");
            assert_eq!(scene.ask(made).await, [0, 0]);
            scene.file("0002_new.sql", NEW);
        }
        for host in [1, 2] {
            scene.run(host, drop).await;
        }
    }
    let before = content(&scene, "every").await;
    scene.apply().await.unwrap();
    assert_eq!(content(&scene, "every").await, before);
    scene.end().await;
}

/// A MATERIALIZED column keeps what is stored. When the new table computes it in another way, the plan says so.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_computed_column_has_to_change_before() {
    let scene = Scene::new("rebuild_computed").await;
    let create = |expression: &str, key: &str| {
        format!(
            "CREATE TABLE t (id UInt64, s String, m String MATERIALIZED {expression}) ENGINE = ReplicatedMergeTree \
             ORDER BY {key};"
        )
    };
    scene.file("0001_t.sql", &create("upper(concat(s, 'a'))", "id"));
    scene.apply().await.unwrap();
    scene.run(1, "INSERT INTO t (id, s) SELECT number, 'x' FROM numbers(100)").await;
    for (expression, refused) in [
        ("lower(concat(s, 'a'))", true),
        ("upper(concat(s, 'A'))", true),
        // The same in other words.
        ("UPPER(s || 'a')", false),
    ] {
        scene.file("0002_new.sql", &format!("-- rebuild\n{}", create(expression, "(s, id)")));
        let expected: &[&str] = if refused { &["materialized-differs"] } else { &[] };
        assert_eq!(scene.refusals().await, expected, "{expression}");
    }
    scene.apply().await.unwrap();
    // A step before it may change the expression, so the plan cannot say it. Then the run does.
    let new = format!("-- rebuild\n{}", create("concat('new', s)", "(m, id)"));
    scene.file("0003_more.sql", &format!("ALTER TABLE t COMMENT COLUMN s 'x';\n{new}"));
    assert_eq!(scene.refusals().await, [""; 0]);
    assert_eq!(rule(scene.apply().await), "materialized-differs");
    let change = "ALTER TABLE t MODIFY COLUMN m String MATERIALIZED concat('new', s);
                  ALTER TABLE t MATERIALIZE COLUMN m;";
    scene.file("0003_more.sql", &format!("ALTER TABLE t COMMENT COLUMN s 'x';\n{change}\n{new}"));
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(countIf(m = 'newx')) FROM t").await, [100, 100]);
    scene.end().await;
}

/// The server quotes values in its errors. They stay out of what the program says and of the ledger.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_error_does_not_show_what_is_in_the_rows() {
    let scene = Scene::new("rebuild_secret").await;
    let create = |columns: &str| format!("CREATE TABLE t ({columns}) ENGINE = ReplicatedMergeTree ORDER BY id;");
    scene.file("0001_t.sql", &create("id UInt64, email String, a Array(String)"));
    scene.apply().await.unwrap();
    scene.run(1, "INSERT INTO t SELECT number, 'hunter2@example.org', ['hunter2'] FROM numbers(10)").await;
    for (columns, expected, says) in [
        (
            "id UInt64, email String, a Array(String), CONSTRAINT plain CHECK position(email, '2') = 0",
            "statement-failed",
            "a row breaks the constraint `plain`",
        ),
        ("id UInt64, email String, a Array(UInt8)", "statement-failed", "the server fails on a value with error 6"),
    ] {
        scene.file("0002_new.sql", &format!("-- rebuild\n{}", create(columns)));
        let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
        let answer = scene.apply().await;
        let text = format!("{answer:?} {:?}", scene.events.lock().unwrap());
        assert_eq!(rule(answer), expected, "{columns}");
        assert!(text.contains(says), "{text}");
        assert!(!text.contains("hunter2") && !format!("{plan:?}").contains("hunter2"), "{text} {plan:?}");
    }
    let mutation = "ALTER TABLE t UPDATE email = toString(toUInt8(email)) WHERE 1 SETTINGS mutations_sync = 0";
    scene.run(1, mutation).await;
    let fails = "SELECT toUInt8(count() > 0) FROM system.mutations WHERE database = currentDatabase() \
                 AND latest_fail_reason != ''";
    while scene.ask(fails).await.iter().all(|answer| *answer == 0) {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    scene.file("0002_new.sql", &format!("-- rebuild\n{}", create("id UInt64, email String, a Array(String)")));
    let answer = scene.apply().await;
    let text = format!("{answer:?} {:?}", scene.events.lock().unwrap());
    assert_eq!(rule(answer), "mutation-failing");
    assert!(text.contains("error 6") && !text.contains("hunter2"), "{text}");
    let ledger = "SELECT toUInt32(countIf(position(detail, 'hunter2') > 0)) FROM keephouse.migrations";
    assert_eq!(scene.ask(ledger).await, [0, 0]);
    let stop = "KILL MUTATION WHERE database = currentDatabase() SYNC";
    scene.run(1, stop).await;
    scene.apply().await.unwrap();
    scene.end().await;
}

/// Lists hold values that no query can ask the new type about.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_plan_refuses_what_the_copy_would_stop_at() {
    let scene = Scene::new("rebuild_lists").await;
    let create = |type_name: &str, key: &str| {
        format!("CREATE TABLE t (id UInt64, c {type_name}) ENGINE = ReplicatedMergeTree ORDER BY {key};")
    };
    scene.file("0001_t.sql", &create("Array(UInt32)", "id"));
    scene.apply().await.unwrap();
    scene.run(1, "INSERT INTO t SELECT number, [number] FROM numbers(256)").await;
    scene.run(1, "INSERT INTO t VALUES (1000, [300])").await;
    let new = format!("-- rebuild\n{}", create("Array(UInt8)", "(id, c)"));
    scene.file("0002_new.sql", &new);
    assert_eq!(scene.refusals().await, ["values-do-not-fit"]);
    // Rows that somebody deleted do not count, and are not missing either.
    scene.run(1, "DELETE FROM t WHERE id > 100 SETTINGS lightweight_deletes_sync = 2").await;
    scene.sync("t").await;
    let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
    let step = &plan.migrations[0].steps[0];
    assert!(plan.refusals.is_empty() && !step.destroys, "{plan:?}");
    assert!(!step.notes.concat().contains("rows were checked"), "{:?}", step.notes);
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(count()) FROM t").await, [101, 101]);
    scene.end().await;
}

/// Whoever writes to the new table before its time, or takes it away.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_new_table_that_somebody_touched_is_not_taken() {
    let scene = old_table("rebuild_touched").await;
    let before = content(&scene, "t").await;
    // It dies when the new table is there.
    assert!(meddle(&scene, ("INSERT INTO keephouse.`rebuild", 1), &[], DIES).await.is_none());
    let shadow = table_like(&scene, "t__rebuild_").await;
    let more = format!("INSERT INTO {shadow} SELECT 7, 'more', toDate('2026-02-01'), 'more'");
    let stopped = meddle(&scene, (COPIED, 1), &[(1, more.as_str())], None).await.unwrap();
    assert_eq!(rule(stopped), "rows-differ");
    assert_eq!(rule(scene.apply().await), "rows-differ");
    let drop = format!("DROP TABLE {shadow} SYNC");
    let stopped = meddle(&scene, (COPIED, 1), &[(2, drop.as_str())], None).await.unwrap();
    assert_eq!(rule(stopped), "no-table");
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);

    // The hosts must have the same table to begin with.
    scene.run(1, "ALTER TABLE t MODIFY SETTING merge_max_block_size = 4096").await;
    assert_eq!(rule(scene.apply().await), "hosts-differ");
    scene.run(1, "ALTER TABLE t RESET SETTING merge_max_block_size").await;
    // The other host still has the row that is in no other table.
    assert_eq!(rule(scene.apply().await), "rows-differ");
    assert_eq!(scene.ask(LIMITED).await, [0, 0]);
    scene.run(1, &drop).await;
    scene.apply().await.unwrap();
    assert_eq!(content(&scene, "t").await, before);
    scene.end().await;
}

/// A merge right before the exchange puts copied parts together with a deleted row, and the number that the
/// DELETE took is missing between their blocks.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_merge_after_a_delete_changes_nothing() {
    let scene = Scene::new("rebuild_masked").await;
    scene.file("0001_t.sql", &OLD.replace("PARTITION BY toYYYYMM(day) ", ""));
    scene.apply().await.unwrap();
    scene.run(1, ROWS).await;
    scene.run(1, "DELETE FROM t WHERE id < 10 SETTINGS lightweight_deletes_sync = 2").await;
    scene.run(1, &ROWS.replace("SELECT number", "SELECT 1000 + number")).await;
    scene.sync("t").await;
    scene.file("0002_new.sql", NEW);
    // The merge is asked for before SYSTEM STOP MERGES, when everything is copied. Nobody waits for it.
    let merge = [(1, "OPTIMIZE TABLE t FINAL SETTINGS alter_sync = 1")];
    meddle(&scene, ("SYSTEM STOP MERGES", 1), &merge, None).await.unwrap().unwrap();
    assert!(!said(&scene).iter().any(|text| text.contains("copied again")), "{:?}", said(&scene));
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toUInt32(count()) FROM t").await, [1990, 1990]);
    scene.end().await;
}

/// An insert that began before the exchange and does not end is cut off after five minutes. Its client hears
/// of it, and what it had written by then is not lost.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_insert_that_does_not_end_is_cut_off() {
    let scene = old_table("rebuild_endless").await;
    let wire = scene.wire();
    let endless = tokio::spawn(async move {
        let sql = "INSERT INTO t SELECT 10000 + number, toString(sleepEachRow(1)), toDate('2026-01-01'), 'slow' \
                   FROM numbers(900) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, async_insert = 0, \
                   min_insert_block_size_bytes = 0, max_insert_threads = 1";
        let query = Query::new(sql).with_timeout(std::time::Duration::from_secs(1200));
        wire.execute(&node("ch1"), &query).await
    });
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    scene.apply().await.unwrap();
    assert!(endless.await.unwrap().is_err(), "the client believes that its rows are there");
    assert!(said(&scene).iter().any(|text| text.contains("waiting for 1 inserts")), "{:?}", said(&scene));
    let old = table_like(&scene, "t__before_").await;
    for table in ["t", &old] {
        scene.sync(table).await;
    }
    let slow = |table: &str| format!("SELECT toUInt32(uniqExact(id)) FROM {table} WHERE note = 'slow'");
    let there = scene.ask(&slow("t")).await;
    assert_eq!(there, scene.ask(&slow(&old)).await);
    assert!(there[0].as_u64().unwrap() > 200, "{there:?}");
    assert_eq!(scene.ask("SELECT toUInt32(count() - uniqExact(id)) FROM t WHERE note = 'slow'").await, [0, 0]);
    scene.end().await;
}
