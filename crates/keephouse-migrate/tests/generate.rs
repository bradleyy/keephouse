//! `migrate make` against a real server.
#![allow(clippy::unwrap_used)]

#[path = "common/docs.rs"]
mod docs;
#[path = "generate/place.rs"]
mod place;

use keephouse_migrate::generate::{Question, Schema};
use keephouse_migrate::{Engine, Set, Source};
use place::{Place, Server, dropped, none, one, refusals, renamed, run, schema, table, try_run};
use serde_json::{Value, json};

#[tokio::test]
#[ignore = "needs Docker"]
async fn another_spelling_of_a_table_is_no_difference() {
    let place = Place::new("spelling").await;
    let pairs = [
        ("CREATE TABLE k1 (a UInt8) ENGINE = MergeTree ORDER BY (a)", json!({"order_by": ["a"]})),
        ("CREATE TABLE k2 (a UInt8) ENGINE = MergeTree() ORDER BY tuple(a) PARTITION BY tuple()", json!({"order_by": ["(a)"]})),
        ("CREATE TABLE k3 (a UInt8) ENGINE MergeTree PRIMARY KEY a", json!({"order_by": ["a"]})),
        ("CREATE TABLE k4 (a UInt8, PRIMARY KEY (a)) ENGINE MergeTree", json!({"order_by": ["a"], "primary_key": ["a"]})),
        ("CREATE TABLE k5 (a UInt8) ENGINE MergeTree PRIMARY KEY a ORDER BY (a, a + 1)", json!({"order_by": ["a", "(a+1)"]})),
        ("CREATE TABLE k6 (a UInt8) ENGINE MergeTree ORDER BY () PARTITION BY (a % 2)", json!({"order_by": [], "partition_by": "a%2"})),
        ("CREATE TABLE k7 (a UInt8) ENGINE MergeTree PARTITION BY (a % 2, a % 3) ORDER BY a", json!({"order_by": ["a"], "partition_by": "tuple(a%2, a%3)"})),
        (
            "CREATE TABLE s1 (a UInt8) ENGINE MergeTree ORDER BY a SETTINGS min_bytes_for_wide_part = '0', ttl_only_drop_parts = 1, merge_with_ttl_timeout = 5",
            json!({"order_by": ["a"], "settings": {"min_bytes_for_wide_part": 0, "ttl_only_drop_parts": true, "merge_with_ttl_timeout": "5", "index_granularity": 8192}}),
        ),
        ("CREATE TABLE e1 (a UInt8) ENGINE SummingMergeTree((a)) ORDER BY tuple()", json!({"engine": "SummingMergeTree(a)", "order_by": []})),
        (
            "CREATE TABLE e2 (a UInt8) ENGINE = ReplicatedReplacingMergeTree('/x/{shard}/e2', '{replica}', a) ORDER BY tuple()",
            json!({"engine": "ReplicatedReplacingMergeTree(a)", "order_by": []}),
        ),
        ("CREATE TABLE e3 (a UInt8) ENGINE = ReplicatedMergeTree() ORDER BY tuple()", json!({"engine": "ReplicatedMergeTree", "order_by": []})),
        (
            "CREATE TABLE e4 (a UInt8) ENGINE = Distributed(far, currentDatabase(), k1, rand())",
            json!({"engine": "Distributed('far', 'spelling', 'k1', rand())"}),
        ),
        (
            "CREATE TABLE e5 (a UInt8) ENGINE = Distributed('{cluster}', '', k1)",
            json!({"engine": "Distributed('{cluster}', '', 'k1')"}),
        ),
        ("CREATE TABLE e6 (a UInt8) ENGINE = Merge(spelling, '^k')", json!({"engine": "Merge(currentDatabase(), '^k')"})),
        ("CREATE TABLE e7 (a UInt8) ENGINE = Null()", json!({"engine": "Null"})),
        ("CREATE TABLE e8 (a UInt8) ENGINE = Memory", json!({"engine": "Memory"})),
        (
            "CREATE TABLE t1 (a UInt8, d Date) ENGINE MergeTree ORDER BY a TTL (d + INTERVAL 1 DAY) DELETE, d + INTERVAL 2 DAY TO DISK 'default'",
            json!({"order_by": ["a"], "ttl": "d+toIntervalDay(1), d + interval 2 day to disk 'default'"}),
        ),
        (
            "CREATE TABLE i1 (a UInt8, d Date, INDEX i (a) TYPE minmax, INDEX j lower(toString(d)) TYPE set(0) GRANULARITY 3,
                PROJECTION p (SELECT a, COUNT(), sum(a == 1) GROUP BY a)) ENGINE MergeTree ORDER BY a",
            json!({
                "order_by": ["a"],
                "indexes": [
                    {"name": "i", "expression": "a", "type": "minmax", "granularity": 1},
                    {"name": "j", "expression": "LOWER(toString(d))", "type": "set( 0 )", "granularity": 3}
                ],
                "projections": [{"name": "p", "query": "select a, count(), sum((a = 1)) group by a"}]
            }),
        ),
        (r"CREATE TABLE `o``d d` (`select` UInt8, `a.b` UInt8 COMMENT 'it''s \\ x') ENGINE MergeTree ORDER BY `select` COMMENT 'a;b'", json!({
            "name": "o`d d", "order_by": ["`select`"], "comment": "a;b",
            "columns": [{"name": "select", "type": "UInt8"}, {"name": "a.b", "type": "UInt8", "comment": "it's \\ x"}]
        })),
    ];
    let mut file = String::new();
    let mut declared = Vec::new();
    for (sql, more) in pairs {
        file += &format!("{sql};\n");
        let mut table = json!({"name": sql.split(' ').nth(2).unwrap(), "engine": "MergeTree", "columns": [{"name": "a", "type": "UInt8"}]});
        if sql.contains("d Date") {
            table["columns"].as_array_mut().unwrap().push(json!({"name": "d", "type": "Date"}));
        }
        for (key, value) in more.as_object().unwrap() {
            table[key] = value.clone();
        }
        declared.push(table);
    }
    file += "CREATE DICTIONARY names (id UInt64, name String) PRIMARY KEY id SOURCE(HTTP(URL 'http://x/' FORMAT 'CSV')) LAYOUT(FLAT()) LIFETIME(1);
        CREATE TABLE d1 (a UInt8, n String DEFAULT dictGet('names', 'name', a)) ENGINE MergeTree ORDER BY a;
        CREATE VIEW v AS SELECT a FROM k1 WHERE a > 1;
        CREATE MATERIALIZED VIEW m1 TO k1 AS SELECT a FROM e7 WHERE a == 1 AND a IN (SELECT a FROM v);
        CREATE MATERIALIZED VIEW m2 TO spelling.k2 AS WITH x AS (SELECT 1 AS b) SELECT e7.a FROM spelling.e7, x WHERE dictGet(names, 'name', e7.a) <> '';
        CREATE TABLE copy AS k5;";
    declared.push(json!({"name": "copy", "engine": "MergeTree", "order_by": ["a", "a + 1"], "columns": [{"name": "a", "type": "UInt8"}]}));
    declared.push(json!({"name": "d1", "engine": "MergeTree", "order_by": ["a"], "columns": [
        {"name": "a", "type": "UInt8"},
        {"name": "n", "type": "String", "default": "dictGet('spelling.names', 'name', a)"}
    ]}));
    let views = json!([
        {"name": "m1", "to": "k1", "query": "select a from spelling.e7 where (a = 1) and a in (select a from spelling.v)"},
        {"name": "m2", "to": "k2", "query": "WITH x AS (SELECT 1 AS b)\nSELECT e7.a\nFROM e7, x\nWHERE dictGet('names', 'name', e7.a) != ''"}
    ]);
    place.write("0001_all.sql", &file);
    let declared = schema(&json!(declared), &views);
    let draft = place.make(&declared, &none()).await.unwrap();
    assert_eq!((&draft.steps, &draft.questions), (&vec![], &vec![]), "{}", draft.contents);
    assert_eq!(draft.notes, ["Not in the schema, and left alone because the files were written by hand: names, v"]);

    // From nothing, the same schema becomes files that need no more files.
    let empty = place.beside("spelling").await;
    empty.write(
        "0001_first.sql",
        "CREATE DICTIONARY names (id UInt64, name String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(1);
        CREATE TABLE k0 (a UInt8) ENGINE = Null; CREATE VIEW v AS SELECT a FROM k0;",
    );
    empty.step(&declared, &none()).await;
    empty.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_file_leads_there_whatever_the_way() {
    let place = Place::new("detours").await;
    place.write(
        "0001_a.sql",
        "CREATE DATABASE IF NOT EXISTS detours_other;
         CREATE TABLE detours_other.x (id UInt64) ENGINE = Memory;
         CREATE TABLE a (id UInt64, gone String) ENGINE = MergeTree ORDER BY id;
         INSERT INTO a SELECT number, 'x' FROM numbers(10);
         ALTER TABLE a UPDATE gone = 'y' WHERE id = 1;
         ALTER TABLE a RENAME COLUMN gone TO stays;
         ALTER TABLE detours.a ADD COLUMN IF NOT EXISTS n Int32 DEFAULT 1 FIRST, DROP COLUMN IF EXISTS nothing;
         CREATE TABLE IF NOT EXISTS a (z UInt8) ENGINE = Memory;
         RENAME TABLE a TO b;
         CREATE TABLE a (id UInt64) ENGINE = Memory;
         EXCHANGE TABLES a AND b;
         DROP TABLE IF EXISTS c;
         OPTIMIZE TABLE a FINAL;
         SYSTEM FLUSH LOGS;
         CREATE FUNCTION detours_f AS (x) -> x + 1;
         TRUNCATE TABLE b;",
    );
    place.write(
        "0002_b.sql",
        "-- rebuild
         CREATE TABLE a (n Int32, id UInt64, stays String) ENGINE = ReplacingMergeTree ORDER BY (id, n);
         ALTER TABLE a MODIFY SETTING ttl_only_drop_parts = 1;
         ALTER TABLE a RESET SETTING ttl_only_drop_parts;
         CREATE OR REPLACE TABLE b (id UInt8) ENGINE = Null;",
    );
    let declared = json!([
        {"name": "a", "engine": "ReplacingMergeTree", "order_by": ["id", "n"], "columns": [
            {"name": "n", "type": "Int32"}, {"name": "id", "type": "UInt64"}, {"name": "stays", "type": "String"}
        ]},
        {"name": "b", "engine": "Null", "columns": [{"name": "id", "type": "UInt8"}]}
    ]);
    let draft = place.make(&schema(&declared, &json!([])), &none()).await.unwrap();
    assert_eq!((draft.steps, draft.questions, draft.notes), (vec![], vec![], vec![]));
    place.end();
}

/// Two declared schemas, and what the file between them has to say.
struct Turn {
    name: &'static str,
    from: Value,
    to: Value,
    views: [Value; 2],
    drops: &'static [&'static str],
    /// Runs in the live database before the change.
    rows: &'static str,
    says: &'static [&'static str],
    /// A query on the live database after the change, and its result.
    leaves: (&'static str, &'static str),
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_change_is_written_runs_and_can_be_undone() {
    let nothing = || [json!([]), json!([])];
    let turns = [
        Turn {
            name: "turn_columns",
            from: json!([table("t", &[("a", "Int32"), ("b", "String"), ("c", "Enum8('x' = 1)")], json!({}))]),
            to: json!([table("t", &[("n", "UInt8"), ("a", "Int64"), ("c", "Enum8('x' = 1, 'y' = 2)")], json!({}))]),
            views: nothing(),
            drops: &["t.b"],
            rows: "INSERT INTO t VALUES (1, -5, 'q', 'x')",
            says: &[
                "ADD COLUMN `n` UInt8 AFTER `id`",
                "MODIFY COLUMN `a` Int64",
                "MODIFY COLUMN `c` Enum8('x' = 1, 'y' = 2)",
                "-- This deletes the values of `b`.\nALTER TABLE `t` DROP COLUMN `b`;",
            ],
            leaves: ("SELECT * FROM t", "1\t0\t-5\tx"),
        },
        Turn {
            name: "turn_nulls",
            from: json!([table(
                "t",
                &[
                    ("a", "Nullable(Int64)"),
                    ("b", "LowCardinality(Nullable(String))"),
                    ("c", "Int8"),
                    ("d", "Nullable(String)"),
                    ("e", "Nullable(String)")
                ],
                json!({})
            )]),
            to: json!([{"name": "t", "engine": "MergeTree", "order_by": ["id"], "columns": [
                {"name": "id", "type": "UInt64"},
                {"name": "a", "type": "Int16"},
                {"name": "b", "type": "LowCardinality(String)"},
                {"name": "c", "type": "Nullable(Int8)"},
                {"name": "d", "type": "String", "default": "'none'"},
                {"name": "e", "type": "String", "default": "concat(d, toString(id))"}
            ]}]),
            views: nothing(),
            drops: &[],
            rows: "INSERT INTO t VALUES (1, NULL, NULL, 3, NULL, NULL), (2, 300, 'x', 4, 'y', 'z')",
            says: &[
                "-- NULL becomes the default of its type in `a`. This counts them:\n--     SELECT count() FROM `t` WHERE `a` IS NULL",
                "SELECT count() FROM `t` WHERE toString(CAST(CAST(`a`, 'Nullable(Int16)'), 'Nullable(Int64)')) != toString(`a`)",
                "MODIFY COLUMN `d` String DEFAULT 'none'",
                // The server cannot compute it from other columns, and would not say so.
                "MODIFY COLUMN `e` DEFAULT concat(d, toString(id))",
                "MODIFY COLUMN `a` REMOVE DEFAULT",
            ],
            leaves: ("SELECT * FROM t ORDER BY id", "1\t0\t\t3\tnone\t\n2\t300\tx\t4\ty\tz"),
        },
        Turn {
            name: "turn_values",
            from: json!([{"name": "t", "engine": "MergeTree", "order_by": ["id"], "columns": [
                {"name": "id", "type": "UInt64"},
                {"name": "a", "type": "UInt64", "default": "1"},
                {"name": "b", "type": "UInt64", "default": "'5'"},
                {"name": "c", "type": "UInt64", "default": "id"},
                {"name": "d", "type": "UInt64", "alias": "id"},
                {"name": "e", "type": "UInt64"},
                {"name": "f", "type": "UInt64", "materialized": "id + 1"},
                {"name": "h", "type": "UInt64", "ephemeral": "7"},
                {"name": "i", "type": "UInt64"},
                {"name": "j", "type": "UInt64", "alias": "id"},
                {"name": "l", "type": "DateTime64(6)", "ephemeral": "now64(6)"}
            ]}]),
            to: json!([{"name": "t", "engine": "MergeTree", "order_by": ["id"], "columns": [
                {"name": "id", "type": "UInt64"},
                {"name": "a", "type": "UInt64", "default": "2"},
                {"name": "b", "type": "String"},
                {"name": "c", "type": "UInt64", "materialized": "id"},
                {"name": "d", "type": "UInt64", "default": "id"},
                {"name": "e", "type": "UInt64", "alias": "id * 2"},
                {"name": "f", "type": "UInt64", "materialized": "id + 2"},
                {"name": "h", "type": "UInt64", "default": "8"},
                {"name": "i", "type": "UInt64", "ephemeral": "9"},
                {"name": "j", "type": "UInt64", "default": "id", "codec": "ZSTD(3)"},
                {"name": "l", "type": "DateTime64(6)", "default": "now64(6)"},
                {"name": "g", "type": "UUID", "default": "generateUUIDv4()"},
                {"name": "uses_k", "type": "UInt64", "materialized": "k + 1"},
                {"name": "k", "type": "UInt64", "default": "3"}
            ]}]),
            views: nothing(),
            drops: &[],
            rows: "INSERT INTO t (id, e) VALUES (1, 9)",
            says: &[
                "MODIFY COLUMN `b` REMOVE DEFAULT;",
                "MODIFY COLUMN `c` MATERIALIZED id",
                "-- Rows that are there have no value of `d`. They show what the new expression gives.\n",
                "MODIFY COLUMN `d` DEFAULT id",
                "MODIFY COLUMN `j` DEFAULT id",
                "ALTER TABLE `t` MODIFY COLUMN `j` CODEC(ZSTD(3));",
                "ALTER TABLE `t` MATERIALIZE COLUMN `l`;",
                "-- This deletes the values of `e`.\n-- Queries that read `e` fail between these two statements.\n\
                 ALTER TABLE `t` DROP COLUMN `e`;\n\nALTER TABLE `t` ADD COLUMN `e` UInt64 ALIAS id * 2 AFTER `d`;",
                "ALTER TABLE `t` MATERIALIZE COLUMN `g`;",
            ],
            leaves: (
                "SELECT id, a, b, c, d, e, f, h, j, uses_k, (SELECT any((g, l)) FROM t) = (SELECT any((g, l)) FROM t) FROM t",
                "1\t1\t5\t1\t1\t2\t2\t8\t1\t4\t1",
            ),
        },
        Turn {
            name: "turn_details",
            from: json!([{"name": "t", "engine": "MergeTree", "order_by": ["id"], "columns": [
                {"name": "id", "type": "UInt64"},
                {"name": "day", "type": "Date"},
                {"name": "a", "type": "UInt64", "default": "1", "comment": "one", "codec": "ZSTD(3)", "ttl": "day + INTERVAL 1 DAY"},
                {"name": "b", "type": "UInt64", "default": "1", "comment": "one", "codec": "ZSTD(3)", "ttl": "day + INTERVAL 1 DAY"},
                {"name": "c", "type": "UInt64"}
            ]}]),
            to: json!([{"name": "t", "engine": "MergeTree", "order_by": ["id"], "columns": [
                {"name": "id", "type": "UInt64"},
                {"name": "day", "type": "Date"},
                {"name": "a", "type": "UInt64"},
                {"name": "b", "type": "Int64", "default": "-1", "comment": "it's two", "codec": "Delta, LZ4", "ttl": "day + INTERVAL 9 YEAR"},
                {"name": "c", "type": "UInt64", "default": "1", "comment": "one", "codec": "ZSTD(3)", "ttl": "day + INTERVAL 9 YEAR"}
            ]}]),
            views: nothing(),
            drops: &[],
            rows: "INSERT INTO t VALUES (1, today(), 2, 3, 4)",
            says: &[
                "MODIFY COLUMN `a` REMOVE DEFAULT,",
                "-- Rows from before `c` was added may show the new default.\n",
                "MODIFY COLUMN `a` REMOVE TTL",
                "MODIFY COLUMN `b` Int64 DEFAULT -1 COMMENT 'it\\'s two' CODEC(Delta(8), LZ4) TTL day + toIntervalYear(9)",
                "MODIFY COLUMN `c` DEFAULT 1 COMMENT 'one' CODEC(ZSTD(3)) TTL day + toIntervalYear(9)",
            ],
            leaves: ("SELECT a, b, c FROM t", "2\t3\t4"),
        },
        Turn {
            name: "turn_table",
            from: json!([table(
                "t",
                &[("a", "String"), ("day", "Date")],
                json!({
                    "ttl": "day + INTERVAL 30 YEAR", "comment": "old",
                    "settings": {"merge_with_ttl_timeout": 1000, "ttl_only_drop_parts": 1},
                    "indexes": [{"name": "i", "expression": "a", "type": "minmax"}, {"name": "j", "expression": "a", "type": "set(1)"}],
                    "projections": [{"name": "p", "query": "SELECT a ORDER BY a"}, {"name": "q", "query": "SELECT a ORDER BY a"}]
                })
            )]),
            to: json!([table(
                "t",
                &[("a", "String"), ("day", "Date")],
                json!({
                    "ttl": "day + INTERVAL 20 YEAR", "comment": "new",
                    "settings": {"merge_with_ttl_timeout": 2000, "min_bytes_for_wide_part": 0},
                    "indexes": [{"name": "i", "expression": "lower(a)", "type": "minmax"}, {"name": "k", "expression": "a", "type": "set(1)"}],
                    "projections": [{"name": "p", "query": "SELECT a, day ORDER BY a"}]
                })
            )]),
            views: nothing(),
            drops: &[],
            rows: "INSERT INTO t VALUES (1, 'x', today())",
            says: &[
                "    DROP INDEX `i`,\n    DROP INDEX `j`,\n    DROP PROJECTION `p`,\n    DROP PROJECTION `q`;",
                "-- This deletes every row for which the new TTL has run out.\nALTER TABLE `t` MODIFY TTL day + toIntervalYear(20)",
                "MODIFY SETTING merge_with_ttl_timeout = 2000, min_bytes_for_wide_part = 0;",
                "RESET SETTING ttl_only_drop_parts;",
                "MODIFY COMMENT 'new';",
                "    ADD INDEX `i` lower(a) TYPE minmax GRANULARITY 1,",
            ],
            leaves: ("SELECT count() FROM t", "1"),
        },
        Turn {
            name: "turn_order",
            from: json!([table("t", &[("a", "String")], json!({}))]),
            to: json!([table("t", &[("a", "String"), ("b", "UInt8")], json!({"order_by": ["id", "b"]}))]),
            views: nothing(),
            drops: &[],
            rows: "INSERT INTO t VALUES (1, 'x')",
            says: &["ADD COLUMN `b` UInt8,\n    MODIFY ORDER BY (id, b);"],
            leaves: (
                "SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't'",
                "id, b\tid",
            ),
        },
        Turn {
            name: "turn_views",
            from: json!([
                table("raw", &[("old", "UInt64"), ("kept", "UInt64")], json!({})),
                table("sums", &[("n", "UInt64")], json!({"engine": "SummingMergeTree"})),
                table("others", &[("n", "UInt64")], json!({}))
            ]),
            to: json!([
                {"name": "raw", "engine": "MergeTree", "order_by": ["id"], "columns": [
                    {"name": "id", "type": "UInt64"},
                    {"name": "new", "type": "UInt64"},
                    {"name": "kept", "type": "UInt64", "alias": "id * 2"}
                ]},
                table("sums", &[("n", "UInt64"), ("m", "UInt64")], json!({"engine": "SummingMergeTree"})),
                table("others", &[("n", "UInt64")], json!({}))
            ]),
            views: [
                json!([
                    {"name": "mv", "to": "sums", "query": "SELECT id, old AS n FROM raw"},
                    {"name": "goes", "to": "others", "query": "SELECT id FROM raw"},
                    {"name": "moves", "to": "others", "query": "SELECT id, kept AS n FROM raw"}
                ]),
                json!([
                    {"name": "mv", "to": "sums", "query": "SELECT id, new AS n, 7 AS m FROM raw"},
                    {"name": "moves", "to": "sums", "query": "SELECT id FROM raw"}
                ]),
            ],
            drops: &["raw.old"],
            rows: "INSERT INTO raw VALUES (1, 5, 6)",
            says: &[
                "DROP VIEW `goes`;",
                "ALTER TABLE `mv` MODIFY QUERY\nSELECT id, new AS n, 7 AS m FROM raw;",
                "-- Rows that arrive between these two statements do not get to the view's table.\nDROP VIEW `moves`;\n\n\
                 CREATE MATERIALIZED VIEW `moves` TO `sums` AS\nSELECT id FROM raw;",
                "ALTER TABLE `raw` DROP COLUMN `old`;",
            ],
            leaves: ("SELECT id, n, m FROM sums", "1\t5\t0"),
        },
        Turn {
            name: "turn_reach",
            from: json!([
                table("local", &[("a", "String"), ("b", "UInt8")], json!({})),
                table(
                    "wide",
                    &[("a", "String"), ("b", "UInt8")],
                    json!({"engine": "Distributed('default', currentDatabase(), 'local', rand())", "order_by": null})
                ),
                table(
                    "all",
                    &[("a", "String")],
                    json!({"engine": "Merge(currentDatabase(), '^loc')", "order_by": null})
                )
            ]),
            to: json!([
                table("local", &[("a", "String"), ("c", "UInt8")], json!({})),
                table(
                    "wide",
                    &[("a", "String"), ("c", "UInt8")],
                    json!({"engine": "Distributed('default', currentDatabase(), 'local', rand())", "order_by": null})
                ),
                table(
                    "all",
                    &[("a", "String")],
                    json!({"engine": "Merge(currentDatabase(), '^local$')", "order_by": null})
                )
            ]),
            views: nothing(),
            drops: &["wide.b", "local.b"],
            rows: "INSERT INTO local VALUES (1, 'x', 2)",
            says: &[
                "ALTER TABLE `local` ADD COLUMN `c` UInt8 AFTER `a`;\n\nALTER TABLE `wide` ADD COLUMN `c` UInt8 AFTER `a`;",
                "ALTER TABLE `wide` DROP COLUMN `b`;\n\n-- This deletes the values of `b`.\n\
                 -- Rows that still wait in `wide` do not fit any more after this. Send them first, on every host:\n\
                 --     SYSTEM FLUSH DISTRIBUTED `wide`;\nALTER TABLE `local` DROP COLUMN `b`;",
                "-- This table holds no rows of its own.\nCREATE OR REPLACE TABLE `all`",
                "ENGINE = Merge(currentDatabase(), '^loc');",
            ],
            leaves: ("SELECT id, a, c FROM wide", "1\tx\t0"),
        },
    ];
    let checks = turns.iter().flat_map(|turn| [turn.check(false), turn.check(true)]);
    futures_util::future::join_all(checks).await;
}

impl Turn {
    async fn check(&self, replicated: bool) {
        let Turn { name, from, to, views, drops, rows, says, leaves } = self;
        let engine = if replicated { "Replicated" } else { "" };
        let name = &if replicated { format!("{name}_replicated") } else { (*name).to_owned() };
        let declared = |tables: &Value, views: &Value| {
            let tables = ["MergeTree", "SummingMergeTree"].iter().fold(tables.to_string(), |text, plain| {
                text.replace(&format!("\"{plain}\""), &format!("\"{engine}{plain}\""))
            });
            schema(&serde_json::from_str(&tables).unwrap(), views)
        };
        let place = Place::new(name).await;
        place.step(&declared(from, &views[0]), &none()).await;
        place.apply().await;
        let before = place.live();
        place.run(rows);
        let goal = declared(to, &views[1]);
        let text = place.step(&goal, &dropped(drops)).await;
        for part in *says {
            assert!(text.contains(part), "{name}: {part}\nis not in\n{text}");
        }
        place.apply().await;
        assert_eq!(place.run(leaves.0), leaves.1, "{name}");

        // What the live tables are now is what the schema would make of nothing.
        let fresh = place.beside(&format!("{name}_fresh")).await;
        fresh.step(&goal, &none()).await;
        fresh.apply().await;
        if !name.starts_with("turn_order") {
            let own = |text: &String| text.replace(&format!("{name}_fresh"), name);
            assert_eq!(sorted(place.live()), sorted(fresh.live().iter().map(own).collect()), "{name}");
        }
        fresh.end();

        let last = place.set().migrations.last().unwrap().id.clone();
        place.revert(&last).await;
        if !name.starts_with("turn_order") {
            assert_eq!(sorted(place.live()), sorted(before), "{name} after\n{text}");
        }
        place.end();
    }
}

/// The server keeps settings, indexes and projections in the order in which they came, and a view's
/// columns as they were.
fn sorted(tables: Vec<String>) -> Vec<Vec<String>> {
    let parts = |text: &String| {
        let text = match text.strip_prefix("CREATE MATERIALIZED VIEW ") {
            Some(view) => format!("{} {}", view.split(" (`").next().unwrap(), view.split_once(" AS ").unwrap().1),
            None => text.replace(" SETTINGS ", ", ").replace(" COMMENT ", ", COMMENT "),
        };
        let mut parts: Vec<String> = text.split(", ").map(|p| p.trim_end_matches(')').to_owned()).collect();
        parts.sort();
        parts
    };
    tables.iter().map(parts).collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_no_alter_can_do_becomes_a_rebuild() {
    let place = Place::new("rebuilds").await;
    let base = json!({"partition_by": "toYYYYMM(day)", "order_by": ["id", "a"], "primary_key": ["id"]});
    let columns = [("a", "UInt32"), ("day", "Date"), ("n", "Nullable(UInt32)")];
    let change = |key: &str, value: Value| {
        let mut to = table("t", &columns, base.clone());
        to[key] = value;
        to
    };
    let mut wider = table("t", &columns, base.clone());
    wider["columns"][1]["type"] = json!("UInt64");
    let mut shorter = table("t", &[("day", "Date"), ("n", "Nullable(UInt32)")], base.clone());
    shorter["order_by"] = json!(["id"]);
    let cases = [
        (
            "engine",
            change("engine", json!("ReplacingMergeTree(id)")),
            "the engine changes from MergeTree to ReplacingMergeTree(id)",
        ),
        (
            "replicated",
            change("engine", json!("ReplicatedMergeTree")),
            "the engine changes from MergeTree to ReplicatedMergeTree",
        ),
        ("partition", change("partition_by", json!("toYear(day)")), "PARTITION BY changes"),
        ("order", change("order_by", json!(["id", "day"])), "the sorting key changes"),
        ("primary", change("primary_key", json!(["id", "a"])), "the sorting key changes"),
        ("key_type", wider, "ALTER of key column a"),
        ("order_more", change("order_by", json!(["id", "a", "day"])), "Existing column day is used in the expression"),
        ("setting", change("settings", json!({"index_granularity": 1024})), "Setting 'index_granularity' is readonly"),
    ];
    place.step(&one(&table("t", &columns, base.clone())), &none()).await;
    for (name, to, why) in cases {
        let to = one(&to);
        let draft = place.make(&to, &none()).await.unwrap();
        assert!(draft.steps.len() == 1 && draft.steps[0].rebuild, "{name}: {:#?}", draft.steps);
        assert_eq!((draft.name.as_str(), draft.steps[0].title.as_str()), ("change_t", "rebuild table t"));
        assert!(draft.steps[0].notes[0].contains(why), "{name}: {:?}", draft.steps[0].notes);
        let (up, down) = draft.contents.split_once("\n-- down\n").unwrap();
        assert!(up.contains("\n-- rebuild\nCREATE TABLE `t`\n"), "{name}: {up}");
        // Rows in the longer order are in the shorter one too.
        let back = if name == "order_more" {
            "ALTER TABLE `t` MODIFY ORDER BY (id, a);"
        } else {
            "-- rebuild\nCREATE TABLE `t`\n"
        };
        assert!(down.contains(back), "{name}: {down}");
        assert_eq!(draft.steps[0].destroys, name == "engine", "{name}: {:?}", draft.steps[0].notes);
        let copied = if name == "engine" { "copies the rows." } else { "copies every row." };
        assert!(draft.steps[0].notes[0].ends_with(copied), "{name}: {:?}", draft.steps[0].notes);
        // The mark is read, and the file leads there.
        let path = draft.write(place.folder.path(), None).unwrap().unwrap();
        assert_eq!(place.set().migrations[1].up[0].title, "rebuild table t");
        assert_eq!(place.make(&to, &none()).await.unwrap().steps, [], "{name}");
        std::fs::remove_file(path).unwrap();
    }

    // Dropping a column of the sorting key: the key first, if the server takes that, else a rebuild.
    let draft = place.make(&one(&shorter), &none()).await.unwrap();
    assert!(draft.steps.iter().any(|s| s.destroys || s.rebuild), "{:#?}", draft.steps);

    let mut replacing = table("r", &columns, base.clone());
    replacing["engine"] = json!("ReplacingMergeTree(id)");
    let first = place.step(&schema(&json!([table("t", &columns, base.clone()), replacing]), &json!([])), &none()).await;
    replacing["order_by"] = json!(["id"]);
    let fewer = schema(&json!([table("t", &columns, base.clone()), replacing]), &json!([]));
    let draft = place.make(&fewer, &none()).await.unwrap();
    assert!(draft.steps[0].destroys && draft.contents.contains("become one"), "{first}\n{}", draft.contents);

    // The old table keeps its path in Keeper, so the new one needs another.
    let kept = |order: &str| {
        let engine = "ReplicatedMergeTree('/kept/{shard}', '{replica}')";
        table("kept", &[("a", "UInt8")], json!({"engine": engine, "order_by": [order]}))
    };
    let both = |order: &str| schema(&json!([table("t", &columns, base.clone()), kept(order)]), &json!([]));
    let text = place.step(&both("id"), &dropped(&["r"])).await;
    assert!(text.contains("ENGINE = ReplicatedMergeTree('/kept/{shard}', '{replica}')\n"), "{text}");
    let text = place.step(&both("a"), &none()).await;
    assert!(
        text.contains("-- The old table keeps its path in Keeper.") && text.contains("ENGINE = ReplicatedMergeTree\n"),
        "{text}"
    );

    // The copy would mix up the order in which the rows came.
    let unsure = one(&change("engine", json!("ReplacingMergeTree")));
    let refusal = refusals(place.make(&unsure, &none()).await).remove(0);
    assert!(refusal.rule == "by-hand" && refusal.reason.contains("without a version"), "{refusal:?}");

    // A view needs the new column before the rebuild has it.
    let mut to = change("engine", json!("ReplacingMergeTree(id)"));
    to["columns"].as_array_mut().unwrap().push(json!({"name": "fresh", "type": "UInt8"}));
    let sums = table("sums", &[("fresh", "UInt8")], json!({}));
    let view = |query: &str| json!([{"name": "mv", "to": "sums", "query": query}]);
    let with_view = schema(&json!([table("t", &columns, base), sums]), &view("SELECT id FROM t"));
    place.step(&with_view, &dropped(&["kept"])).await;
    let text = place.step(&schema(&json!([to, sums]), &view("SELECT id, fresh FROM t")), &none()).await;
    let at = |part: &str| text.find(part).unwrap_or_else(|| panic!("{part} is not in\n{text}"));
    assert!(at("ADD COLUMN `fresh`") < at("MODIFY QUERY") && at("MODIFY QUERY") < at("-- rebuild"), "{text}");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_rebuild_brings_the_rows_over() {
    let place = Place::new("copies").await;
    let sums = table("sums", &[("n", "UInt64")], json!({}));
    let from = json!({
        "name": "t", "engine": "MergeTree", "order_by": ["key", "id"], "columns": [
            {"name": "id", "type": "UInt32"},
            {"name": "key", "type": "String"},
            {"name": "was", "type": "UInt64"},
            {"name": "shown", "type": "UInt64", "alias": "id * 2"},
            {"name": "stays", "type": "String", "default": "'x'"}
        ],
        "indexes": [{"name": "i", "expression": "key", "type": "minmax"}]
    });
    let to = json!({
        "name": "t", "engine": "ReplacingMergeTree(id)", "order_by": ["id"], "partition_by": "id % 2", "columns": [
            {"name": "id", "type": "UInt64"},
            {"name": "was", "type": "UInt64", "alias": "id * 3"},
            {"name": "shown", "type": "UInt64"},
            {"name": "new", "type": "UInt64", "default": "id + 1"},
            {"name": "stays", "type": "LowCardinality(String)", "default": "'x'"}
        ]
    });
    let view = |query: &str| json!([{"name": "mv", "to": "sums", "query": query}]);
    place.step(&schema(&json!([from, sums]), &view("SELECT id, was AS n FROM t")), &none()).await;
    place.apply().await;
    place.run("INSERT INTO t SELECT number, 'k', 5, 's' FROM numbers(1000)");
    let ours = |place: &Place| {
        let tables = place.live().into_iter().filter(|text| !text.starts_with("CREATE TABLE t__before_"));
        sorted(tables.collect())
    };
    let before = ours(&place);

    let goal = schema(&json!([to, sums]), &view("SELECT id, new AS n FROM t"));
    let text = place.step(&goal, &dropped(&["t.key"])).await;
    place.apply().await;
    let rows = "SELECT count(), sum(id), sum(was), sum(shown), sum(new), any(stays) FROM t";
    assert_eq!(place.run(rows), "1000\t499500\t1498500\t0\t500500\ts", "{text}");
    assert!(
        text.contains("-- Rows that are there have no value of `shown`. They show the default of its type.\n"),
        "{text}"
    );
    place.run("INSERT INTO t (id) VALUES (5000)");
    assert_eq!(place.run("SELECT n FROM sums WHERE id = 5000"), "5001");
    let fresh = place.beside("copies_fresh").await;
    fresh.step(&goal, &none()).await;
    fresh.apply().await;
    assert_eq!(ours(&place), sorted(fresh.live()), "{text}");
    fresh.end();

    place.revert(&place.set().migrations[1].id).await;
    assert_eq!(ours(&place), before, "{text}");
    assert_eq!(place.run("SELECT count(), sum(id), any(stays) FROM t WHERE id < 5000"), "1000\t499500\ts");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_rename_is_asked_for_and_keeps_the_rows() {
    let place = Place::new("renames").await;
    let sums = table("sums", &[("n", "UInt64")], json!({}));
    let views = |query: &str, to: &str| json!([{"name": "mv", "to": to, "query": query}]);
    let old = table(
        "events",
        &[("sku", "String"), ("n", "UInt64")],
        json!({
            "indexes": [{"name": "i", "expression": "lower(sku)", "type": "minmax"}]
        }),
    );
    place.step(&schema(&json!([old, sums]), &views("SELECT id, n FROM events", "sums")), &none()).await;
    place.apply().await;
    place.run("INSERT INTO events VALUES (1, 'x', 5)");
    let before = place.live();

    let new = table(
        "facts",
        &[("code", "LowCardinality(String)"), ("count", "UInt64")],
        json!({
            "indexes": [{"name": "i", "expression": "lower(code)", "type": "minmax"}]
        }),
    );
    let totals = table("totals", &[("n", "UInt64")], json!({}));
    let goal = schema(&json!([new, totals]), &views("SELECT id, count AS n FROM facts", "totals"));

    let ask = |gone: &str, candidates: &[&str]| Question {
        gone: gone.into(),
        candidates: candidates.iter().map(ToString::to_string).collect(),
    };
    let draft = place.make(&goal, &none()).await.unwrap();
    assert_eq!(draft.questions, [ask("events", &["facts", "totals"]), ask("sums", &["facts", "totals"])]);
    assert_eq!((draft.steps.len(), draft.contents.as_str()), (0, ""));
    let missing = draft.check().unwrap_err();
    assert_eq!(refusals::<()>(Err(missing))[0].rule, "missing-files");
    assert_eq!(refusals(draft.write(place.folder.path(), None)).len(), 2);

    let tables_only = renamed(&[("events", "facts"), ("sums", "totals")]);
    let draft = place.make(&goal, &tables_only).await.unwrap();
    assert_eq!(draft.questions, [ask("events.sku", &["code", "count"]), ask("events.n", &["code", "count"])]);

    let wrong = renamed(&[("events", "facts"), ("sums", "totals"), ("events.sku", "cod")]);
    assert_eq!(refusals(place.make(&goal, &wrong).await)[0].rule, "rename");

    let answers = renamed(&[("events", "facts"), ("sums", "totals"), ("events.sku", "code"), ("events.n", "count")]);
    let text = place.step(&goal, &answers).await;
    for part in [
        "-- New rows do not get to mv from here until it is changed below.\nRENAME TABLE `events` TO `facts`;",
        "-- Inserts fail from here until mv is changed below.\nRENAME TABLE `sums` TO `totals`;",
        "ALTER TABLE `facts` RENAME COLUMN `n` TO `count`, RENAME COLUMN `sku` TO `code`;",
        "ALTER TABLE `facts` MODIFY COLUMN `code` LowCardinality(String);",
    ] {
        assert!(text.contains(part), "{part}\nis not in\n{text}");
    }
    assert!(!text.contains("INDEX") && !text.contains("DROP TABLE"), "{text}");
    place.apply().await;
    place.run("INSERT INTO facts VALUES (2, 'y', 6)");
    assert_eq!(place.run("SELECT id, code, count FROM facts ORDER BY id"), "1\tx\t5\n2\ty\t6");
    assert_eq!(place.run("SELECT id, n FROM totals ORDER BY id"), "1\t5\n2\t6");

    place.revert("0002_rename_events_and_more").await;
    assert_eq!(sorted(place.live()), sorted(before));
    assert_eq!(place.run("SELECT id, sku, n FROM events ORDER BY id"), "1\tx\t5\n2\ty\t6");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn dropped_means_new_and_key_columns_keep_their_names() {
    let place = Place::new("drops").await;
    place.step(&one(&table("t", &[("a", "String")], json!({}))), &none()).await;
    let goal = one(&table("t", &[("b", "String")], json!({})));
    let draft = place.make(&goal, &dropped(&["t.a"])).await.unwrap();
    let steps: Vec<(&str, bool)> = draft.steps.iter().map(|s| (s.title.as_str(), s.destroys)).collect();
    assert_eq!(steps, [("alter table t: add column b", false), ("alter table t: drop column a", true)]);

    let mut key = table("t", &[("a", "String")], json!({"order_by": ["key"]}));
    key["columns"][0]["name"] = json!("key");
    let refusal = refusals(place.make(&one(&key), &renamed(&[("t.id", "key")])).await).remove(0);
    assert_eq!(refusal.rule, "rename");
    assert!(refusal.reason.contains("t.id") && refusal.reason.contains("key"), "{refusal:?}");

    // Files of a person are not undone because nobody declares what they made.
    place.write("0002_mine.sql", "CREATE TABLE mine (id UInt64) ENGINE = MergeTree ORDER BY id;");
    let empty = schema(&json!([]), &json!([]));
    let draft = place.make(&empty, &none()).await.unwrap();
    assert_eq!(
        draft.steps.iter().map(|s| (s.sql.as_str(), s.destroys)).collect::<Vec<_>>(),
        [("DROP TABLE `t`", true)]
    );
    assert!(draft.contents.contains("-- This deletes every row of the table.\nDROP TABLE `t`;"), "{}", draft.contents);
    assert!(draft.notes[0].ends_with(": mine"), "{:?}", draft.notes);
    let draft = place.make(&empty, &dropped(&["mine"])).await.unwrap();
    assert_eq!(draft.steps.len(), 2);
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn nothing_outside_the_throwaway_databases_is_touched() {
    let place = Place::new("still").await;
    run("DROP DATABASE IF EXISTS still_other; CREATE DATABASE still_other;
         CREATE TABLE still_other.x (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE still_other.names (id UInt64, a String) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE still_other.y (id UInt64) ENGINE = MergeTree ORDER BY id;");
    // What a project has that never saw keephouse before, with other systems it works with.
    let sql = "CREATE TABLE t (id UInt64, a String) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE sums (id UInt64) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE still_other.z (id UInt64) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE queue (id UInt64) ENGINE = Kafka SETTINGS kafka_broker_list = 'k:1', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'CSV';
        CREATE MATERIALIZED VIEW reads_queue TO still.t AS SELECT id, 'q' AS a FROM queue;
        CREATE MATERIALIZED VIEW reads_live TO sums AS SELECT id FROM still.t;
        CREATE MATERIALIZED VIEW reads_other TO t AS SELECT id, 'o' AS a FROM still_other.x;
        CREATE MATERIALIZED VIEW fills_other TO still_other.y AS SELECT id FROM t;
        ALTER TABLE fills_other MODIFY QUERY SELECT id + 1 AS id FROM t;
        CREATE MATERIALIZED VIEW refreshes REFRESH EVERY 1 SECOND TO sums AS SELECT id FROM t;
        ALTER TABLE refreshes MODIFY REFRESH EVERY 2 SECOND;
        CREATE MATERIALIZED VIEW holds ENGINE = MergeTree ORDER BY id AS SELECT id FROM t;
        CREATE DICTIONARY names (id UInt64, a String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'still_other' TABLE 'names')) LAYOUT(FLAT()) LIFETIME(1);
        ALTER TABLE t ADD COLUMN n String DEFAULT dictGet('still.names', 'a', id);
        INSERT INTO t (id) VALUES (1);
        ALTER TABLE t DELETE WHERE id = 1;
        TRUNCATE TABLE sums;";
    place.write("0001_all.sql", sql);
    // The same objects live. The queue stands still, as there is no Kafka.
    let live = sql
        .split(';')
        .filter(|s| !s.contains("INSERT") && !s.contains("DELETE") && !s.contains("queue") && !s.contains("REFRESH"));
    place.run(&live.collect::<Vec<_>>().join(";"));
    place.run("INSERT INTO t (id, a) VALUES (1, 'x'), (2, 'y'); INSERT INTO still_other.x VALUES (3);");
    let snapshot = || {
        run("SELECT database, name, uuid, create_table_query, total_rows, dependencies_table, metadata_modification_time
             FROM system.tables WHERE database IN ('still', 'still_other') ORDER BY ALL")
    };
    let before = snapshot();
    let start = run("SELECT now64(6)");

    let mut declared = table("t", &[("a", "LowCardinality(String)"), ("n", "String")], json!({}));
    declared["columns"][2]["default"] = json!("dictGet('names', 'a', id)");
    let views = json!([{"name": "reads_live", "to": "sums", "query": "SELECT id + 1 AS id FROM t"}]);
    let goal = schema(
        &json!([
            declared,
            table("sums", &[], json!({})),
            table("fresh", &[], json!({"engine": "ReplicatedMergeTree"}))
        ]),
        &views,
    );
    let draft = place.make(&goal, &none()).await.unwrap();
    let titles: Vec<&str> = draft.steps.iter().map(|s| s.title.as_str()).collect();
    assert_eq!(
        titles,
        ["create table fresh", "alter table t: modify column a", "alter table reads_live: modify query"]
    );
    assert!(draft.contents.contains("ENGINE = ReplicatedMergeTree\n") && !draft.contents.contains("keephouse_make"));

    assert_eq!(snapshot(), before);
    let strays = run(&format!(
        "SYSTEM FLUSH LOGS;
         SELECT query FROM system.query_log WHERE user = 'still' AND event_time_microseconds > '{start}' AND query_kind NOT IN ('Select', 'Describe')
         AND type != 'QueryStart' AND (exception_code != 0 OR NOT arrayAll(d -> d LIKE 'keephouse_make_%', databases))"
    ));
    assert_eq!(strays, "", "these went astray");
    let shared = "SELECT query FROM system.query_log WHERE user = 'still' AND query LIKE 'CREATE TABLE%Replicated%'";
    assert_eq!(run(shared), "", "a table nobody drops in Keeper");
    // A real view would take part in the inserts of the table that it reads.
    let hooks = run(&format!(
        "SELECT query FROM system.query_log WHERE user = 'still' AND event_time_microseconds > '{start}'
         AND query LIKE 'CREATE MATERIALIZED VIEW%' AND query LIKE '%still%'"
    ));
    assert_eq!(hooks, "", "these views would have seen live rows");
    let count = run(&format!(
        "SELECT count() FROM system.query_log WHERE user = 'still' AND event_time_microseconds > '{start}' AND query_kind IN ('Create', 'Alter')"
    ));
    assert!(count.parse::<usize>().unwrap() > 40, "the log holds only {count} statements");
    assert_eq!(place.left_over(), "");
    place.end();
    run("DROP DATABASE still_other");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_cannot_be_right_is_refused() {
    let place = Place::new("refused").await;
    place.write(
        "0001_all.sql",
        "CREATE TABLE t (id UInt64, a String, b String, CONSTRAINT c CHECK id > 0) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE sums (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE VIEW plain AS SELECT id, a FROM t;
         CREATE MATERIALIZED VIEW mv TO sums AS SELECT id FROM t WHERE b != '';
         CREATE TABLE queue (id UInt64) ENGINE = Kafka SETTINGS kafka_broker_list = 'k:1', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'CSV';
         CREATE MATERIALIZED VIEW timed REFRESH EVERY 1 DAY TO sums AS SELECT id FROM t;
         CREATE TABLE slow (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE MATERIALIZED VIEW slowly REFRESH EVERY 1 DAY TO slow AS SELECT id FROM t;",
    );
    let full = table("t", &[("a", "String"), ("b", "String")], json!({}));
    let sums = table("sums", &[], json!({}));
    let memory = |engine: &str| table("m", &[], json!({"engine": engine, "order_by": null}));
    let view = |name: &str, to: &str, query: &str| json!([{"name": name, "to": to, "query": query}]);
    let mut sorted_by_a = full.clone();
    sorted_by_a["order_by"] = json!(["a"]);
    for (tables, views, rule, says) in [
        (
            json!([table("t", &[("a", "String")], json!({}))]),
            json!([]),
            "breaks",
            "`mv` is not in the schema, and would no longer work",
        ),
        (
            json!([table("t", &[("b", "String")], json!({}))]),
            json!([]),
            "breaks",
            "`plain` is not in the schema, and would no longer work",
        ),
        (json!([sorted_by_a]), json!([]), "by-hand", "CONSTRAINT c CHECK id > 0"),
        (json!([table("queue", &[], json!({}))]), json!([]), "schema", "`queue` is a table with the engine Kafka"),
        (json!([table("plain", &[], json!({}))]), json!([]), "schema", "`plain` is another kind of object"),
        (json!([memory("S3Queue('x')")]), json!([]), "schema", "cannot compare tables with the engine S3Queue"),
        (json!([table("m", &[("a", "Strin")], json!({}))]), json!([]), "schema", "`m`: Unknown data type family"),
        (json!([table("m", &[], json!({"order_by": ["b"]}))]), json!([]), "schema", "`m`: "),
        (json!([full, sums]), view("v", "sums", "SELECT nothing AS id FROM t"), "schema", "`v`: "),
        (
            json!([full, sums]),
            view("v", "sums", "SELECT id FROM refused_other.x"),
            "schema",
            "`v`: the view works with another database",
        ),
        (json!([full, sums]), view("v", "refused_other.x", "SELECT id FROM t"), "schema", "`v`: "),
        (
            json!([full, sums, table("more", &[], json!({}))]),
            view("timed", "more", "SELECT id FROM t"),
            "by-hand",
            "REFRESH EVERY 1 DAY",
        ),
    ] {
        run(
            "CREATE DATABASE IF NOT EXISTS refused_other; CREATE TABLE IF NOT EXISTS refused_other.x (id UInt64) ENGINE = Null;",
        );
        let refusal = refusals(place.make(&schema(&tables, &views), &none()).await).remove(0);
        assert!(refusal.rule == rule && refusal.reason.contains(says), "{says}: {refusal:?}");
        assert!(!refusal.to_string().contains("keephouse_make"), "{refusal}");
    }
    // The refresh is not there in the throwaway database, but it would fail all the same.
    let gone =
        place.make(&schema(&json!([full, table("sums", &[], json!({}))]), &json!([])), &dropped(&["slow"])).await;
    let refusal = refusals(gone).remove(0);
    assert!(
        refusal.rule == "breaks" && refusal.reason.contains("`slowly`") && refusal.reason.contains("fills `slow`"),
        "{refusal:?}"
    );
    // What the schema has no word for does not stand in the way of other changes, and stays.
    let wider = table("t", &[("a", "String"), ("b", "LowCardinality(String)")], json!({}));
    let timed = view("timed", "sums", "SELECT id + 1 AS id FROM t");
    let text = place.step(&schema(&json!([wider, sums]), &timed), &none()).await;
    assert!(text.contains("ALTER TABLE `timed` MODIFY QUERY\nSELECT id + 1 AS id FROM t;"), "{text}");

    place.write("0003_wrong.sql", "ALTER TABLE t ADD COLUMN x UInt8 DEFAULT no_such_function(1);");
    let refusal = refusals(place.make(&one(&full), &none()).await).remove(0);
    assert!(refusal.rule == "replay" && refusal.reason.contains("0003_wrong.sql, line 1, does not run"), "{refusal:?}");
    assert_eq!(place.left_over(), "");
    run("DROP DATABASE refused_other");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn each_scope_has_its_own_schema() {
    let place = Place::new("scopes").await;
    let folders = ["billing", "shop"].map(|scope| place.folder.path().join(scope));
    for folder in &folders {
        std::fs::create_dir(folder).unwrap();
    }
    let set = || {
        // `shop` comes first unless something says otherwise.
        let source = |i: usize, scope: &str| Source { scope: Some(scope.into()), folder: folders[i].clone() };
        Set::read(&[source(1, "shop"), source(0, "billing")]).unwrap()
    };
    let make = async |scope: &str, schema: &Schema| -> keephouse_core::Result<_> {
        let engine: &Engine = &place.engine;
        engine.make(&set(), Some(scope), schema, &none()).await
    };
    let invoices = one(&table("invoices", &[("sum", "UInt64")], json!({})));
    make("billing", &invoices).await.unwrap().write(&folders[0], None).unwrap();
    let totals = schema(
        &json!([table("totals", &[("sum", "UInt64")], json!({}))]),
        &json!([{"name": "totals_mv", "to": "totals", "query": "SELECT id, sum FROM invoices"}]),
    );
    let draft = make("shop", &totals).await.unwrap();
    assert!(draft.contents.contains("\n-- requires: billing/0001_create_invoices\n"), "{}", draft.contents);
    assert_eq!(draft.notes, Vec::<String>::new());
    draft.write(&folders[1], None).unwrap();
    assert_eq!(
        set().migrations.iter().map(|m| m.id.clone()).collect::<Vec<_>>(),
        ["billing/0001_create_invoices", "shop/0001_create_totals_and_more"]
    );
    make("shop", &totals).await.unwrap().check().unwrap();
    make("billing", &invoices).await.unwrap().check().unwrap();

    assert!(refusals(make("shop", &invoices).await)[0].reason.contains("belongs to the migrations of billing"));
    // What another scope needs cannot go.
    let fewer = one(&table("invoices", &[], json!({})));
    assert_eq!(refusals(make("billing", &fewer).await)[0].rule, "breaks");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_rights_in_the_documentation_are_enough() {
    let guide = include_str!("../src/generate/schema.md");
    let mut grants = docs::documented_grants("#### For make", "limited");
    let first = grants.remove(0);
    let place =
        Place::with_rights("limited", first.strip_prefix("GRANT ").unwrap().split_once(" TO ").unwrap().0).await;
    run(&format!("{}; CREATE TABLE limited.t (id UInt64) ENGINE = Null", grants.join("; ")));
    place.write(
        "0001_all.sql",
        "CREATE TABLE t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         CREATE DICTIONARY d (id UInt64, a String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(FLAT()) LIFETIME(1);
         CREATE VIEW v AS SELECT id FROM t;
         CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR TO t AS SELECT number AS id FROM numbers(1);
         CREATE TABLE u AS t;
         EXCHANGE TABLES t AND u;",
    );
    // The example of the documentation is the schema.
    let example = guide.split_once("```json\n").unwrap().1.split_once("```").unwrap().0;
    let example = Schema::parse(example).unwrap();
    place.step(&example, &none()).await;
    place.step(&one(&table("events", &[], json!({}))), &none()).await;
    assert_eq!(place.left_over(), "");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn old_leftovers_are_removed_and_the_work_of_others_is_not() {
    let place = Place::new("leftovers").await;
    let now: u64 = run("SELECT toUnixTimestamp(now())").parse().unwrap();
    let names = [
        (format!("keephouse_make_{}_0a1b2c3d_0", now - 4000), false),
        (format!("keephouse_make_{}_0a1b2c3d_1", now - 3000), true),
        ("keephouse_make_mine".to_owned(), true),
        ("keephouse_make_2024".to_owned(), true),
        (format!("keephouse_make_{}", now - 4000), true),
        (format!("keephouse_make_{}_0a1b2c3d", now - 4000), true),
        (format!("keephouse_make_{}_backups_1", now - 4000), true),
    ];
    for (name, stays) in &names {
        let sql = format!("CREATE DATABASE {name}; CREATE TABLE {name}.t (id UInt64) ENGINE = MergeTree ORDER BY id;");
        if let Err(error) = try_run(&sql) {
            // Another test that makes a file right now may have removed the old one between the two statements.
            assert!(!stays && error.contains("UNKNOWN_DATABASE"), "{name}: {error}");
        }
    }
    place.make(&one(&table("t", &[], json!({}))), &none()).await.unwrap();
    for (name, stays) in names {
        assert_eq!(
            run(&format!("SELECT count() FROM system.databases WHERE name = '{name}'")),
            if stays { "1" } else { "0" },
            "{name}"
        );
        run(&format!("DROP DATABASE IF EXISTS {name}"));
    }
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_old_server_is_refused() {
    let server = tokio::task::spawn_blocking(|| Server::start("25.8")).await.unwrap();
    let engine = server.connect("default").await;
    let set = Set::default();
    let refusal = refusals(engine.make(&set, None, &one(&table("t", &[], json!({}))), &none()).await).remove(0);
    assert_eq!(refusal.rule, "old-server");
    assert!(refusal.reason.contains("25.8"), "{refusal}");
}
