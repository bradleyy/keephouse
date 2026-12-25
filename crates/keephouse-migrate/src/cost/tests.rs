use std::process::Command;
use std::time::Instant;

use keephouse_server::Credentials;

use super::*;
use crate::connect::by_address;

fn name() -> Name {
    Name { database: Some("shop".into()), name: "t".into() }
}

fn table() -> Table {
    let column = |name: &str, bytes| live::Column {
        name: name.into(),
        type_name: "UInt32".into(),
        computed: None,
        bytes,
        in_key: name == "id",
    };
    Table {
        rows: 1000,
        bytes: 1000,
        compact_bytes: 100,
        largest_part: 500,
        parts: 3,
        columns: vec![column("id", 200), column("a", 300), column("b", 400)],
        indexes: [("i".to_owned(), "lower(a)".to_owned())].into(),
        views: [("shop.v".to_owned(), "SELECT id, b FROM shop.t".to_owned())].into(),
        free: Some(2000),
        drop_limit: 900,
        ..Table::default()
    }
}

fn read(sql: &str) -> Step {
    Step::read(sql, 1).unwrap()
}

fn rules(estimate: &Estimate) -> Vec<&str> {
    estimate.refusals.iter().map(|r| r.rule.as_str()).collect()
}

#[test]
fn sizes_are_short() {
    for (bytes, expected) in
        [(0, "0 bytes"), (1023, "1023 bytes"), (1536, "1.5 KiB"), (5 << 40, "5 TiB"), (3 << 50, "3072 TiB")]
    {
        assert_eq!(size(bytes), expected);
    }
}

#[test]
fn bytes_are_those_of_the_columns_and_of_small_parts() {
    let table = table();
    for (sql, bytes) in [
        ("ALTER TABLE t ADD COLUMN c UInt8, COMMENT COLUMN a 'x'", 0),
        ("ALTER TABLE t MODIFY SETTING merge_max_block_size = 1", 0),
        ("ALTER TABLE t DROP COLUMN a, DROP COLUMN b", 100),
        ("ALTER TABLE t UPDATE b = b + 1 WHERE id = 1", 500),
        // The index is computed again, from the same column.
        ("ALTER TABLE t UPDATE a = 1 WHERE id = 1", 400),
        ("ALTER TABLE t MATERIALIZE INDEX i", 400),
        ("ALTER TABLE t MODIFY COLUMN b TTL d + INTERVAL 1 DAY", 500),
        ("ALTER TABLE t DELETE WHERE id = 1", 1000),
        ("DELETE FROM t WHERE id = 1", 100),
        ("ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY", 1000),
        ("ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0", 0),
        ("OPTIMIZE TABLE t FINAL", 1000),
        ("ALTER TABLE t DROP PARTITION 1", 0),
    ] {
        let step = read(sql);
        assert_eq!(work(&step.action, &step, &table).bytes(&table), Some(bytes), "{sql}");
    }
    let step = read("ALTER TABLE t MATERIALIZE COLUMN b");
    assert_eq!(work(&step.action, &step, &table).bytes(&table), None);
}

/// What an estimate needs of a column.
#[derive(Debug, PartialEq, Eq)]
struct Stated {
    name: String,
    type_name: Option<String>,
    default: bool,
    ttl: bool,
    computed: Option<String>,
}

fn stated_by(sql: &str) -> Vec<Stated> {
    let columns = stated(&read(sql)).unwrap().into_iter().map(|column| {
        let is = |kind| column.default.as_ref().filter(|default| default.kind == kind);
        Stated {
            name: word(&column.name).unwrap(),
            type_name: stated_type(&column),
            default: is(DefaultKind::Default).is_some(),
            ttl: column.ttl.is_some(),
            computed: is(DefaultKind::Materialized).and_then(|default| default.expression.clone()),
        }
    });
    columns.collect()
}

fn column(name: &str, type_name: Option<&str>, ttl: bool) -> Stated {
    Stated { name: name.into(), type_name: type_name.map(Into::into), default: false, ttl, computed: None }
}

fn with_default(mut stated: Stated) -> Stated {
    stated.default = true;
    stated
}

#[test]
fn modified_columns_are_found_with_their_types() {
    for (sql, expected) in [
        ("ALTER TABLE t MODIFY COLUMN a UInt64", vec![column("a", Some("UInt64"), false)]),
        (
            "alter table d.t modify column if exists `a``b` Array(Nullable(String)) default [], add column c UInt8, \
             modify column n.x Decimal(10, 2) TTL d + INTERVAL 1 DAY",
            vec![
                with_default(column("a`b", Some("Array(Nullable(String))"), false)),
                column("n.x", Some("Decimal(10, 2)"), true),
            ],
        ),
        ("ALTER TABLE t ALTER COLUMN a TYPE String NULL", vec![column("a", Some("Nullable(String)"), false)]),
        ("ALTER TABLE t MODIFY COLUMN a DOUBLE PRECISION NOT NULL", vec![column("a", Some("DOUBLE PRECISION"), false)]),
        ("ALTER TABLE t MODIFY COLUMN a DEFAULT 7", vec![with_default(column("a", None, false))]),
        ("ALTER TABLE t MODIFY COLUMN a REMOVE DEFAULT", vec![column("a", None, false)]),
        ("ALTER TABLE t MODIFY COLUMN a REMOVE TTL", vec![column("a", None, false)]),
        ("ALTER TABLE t MODIFY COLUMN a CODEC(ZSTD(3))", vec![column("a", None, false)]),
        ("ALTER TABLE t MODIFY COMMENT 'modify column x'", vec![]),
        // Brackets around a command, and columns with the name of a clause.
        ("ALTER TABLE t (MODIFY COLUMN a UInt64 AFTER ttl)", vec![column("a", Some("UInt64"), false)]),
        ("ALTER TABLE t MODIFY COLUMN a String DEFAULT ttl", vec![with_default(column("a", Some("String"), false))]),
    ] {
        assert_eq!(stated_by(sql), expected, "{sql}");
    }
}

#[test]
fn created_columns_are_told_from_what_else_is_in_the_brackets() {
    let sql = "CREATE TABLE IF NOT EXISTS shop.t (id UInt64, `b c` LowCardinality(String) DEFAULT concat('a', 'b'), \
               INDEX i (id) TYPE minmax, d DateTime('UTC') TTL d + INTERVAL 1 DAY, PROJECTION p (SELECT id ORDER BY d), \
               m UInt8 MATERIALIZED id % 2, n MATERIALIZED f(id, 'CODEC') + 1 CODEC(ZSTD), PRIMARY KEY (id)) \
               ENGINE = MergeTree ORDER BY (id, d)";
    let computed = |stated: Stated, expression: &str| Stated { computed: Some(expression.into()), ..stated };
    let expected = [
        column("id", Some("UInt64"), false),
        with_default(column("b c", Some("LowCardinality(String)"), false)),
        column("d", Some("DateTime('UTC')"), true),
        computed(column("m", Some("UInt8"), false), "id % 2"),
        computed(column("n", None, false), "f(id, 'CODEC') + 1"),
    ];
    assert_eq!(stated_by(sql), expected);
    assert_eq!(
        stated_by("CREATE TABLE t (primary UInt8 MATERIALIZED a NOT IN (1, 2), statistics UInt8) ENGINE = Memory"),
        [
            computed(column("primary", Some("UInt8"), false), "a NOT IN (1, 2)"),
            column("statistics", Some("UInt8"), false)
        ]
    );
}

#[test]
fn updated_columns_end_at_the_condition() {
    let updated = |sql| {
        let mut table = table();
        table.indexes.clear();
        let step = read(sql);
        work(&step.action, &step, &table)
    };
    let columns = |names: &[&str]| Work::Columns(names.iter().map(|name| (*name).to_owned()).collect());
    assert_eq!(updated("ALTER TABLE t UPDATE a = if(b, 1, 2), `c d` = 3 WHERE e = 1"), columns(&["a", "c d"]));
    assert_eq!(updated("ALTER TABLE t UPDATE n.x = [1] IN PARTITION 1 WHERE 1"), columns(&["n.x"]));
    assert_eq!(updated("ALTER TABLE t (UPDATE a = 1 WHERE where = 1)"), columns(&["a"]));
    assert_eq!(updated("ALTER TABLE t DELETE WHERE a = 1"), Work::Everything);
}

#[test]
fn a_moved_partition_is_no_small_change() {
    for (sql, expected) in [
        ("ALTER TABLE t MOVE PARTITION 1 TO DISK 'cold'", Rewrites::Table),
        ("ALTER TABLE t MOVE PART 'all_1_1_0' TO VOLUME 'cold'", Rewrites::Table),
        ("ALTER TABLE t MOVE PART 'all_1_1_0' TO SHARD '/t'", Rewrites::Unknown),
        ("ALTER TABLE t MOVE PARTITION 1 TO TABLE u", Rewrites::Nothing),
        ("ALTER TABLE t FETCH PARTITION 1 FROM '/t'", Rewrites::Unknown),
    ] {
        let step = read(sql);
        assert_eq!(work(&step.action, &step, &table()).class(), expected, "{sql}");
    }
    let moved = |bytes| {
        let mut estimate = Estimate::default();
        room(&name(), &table(), &Work::Partition, bytes, Some(1), &mut estimate);
        (estimate.cost.bytes, estimate.cost.needs_free, estimate.cost.free, estimate.notes.concat())
    };
    // The free space of the disks together says nothing about the one it moves to.
    let (bytes, needs, free, notes) = moved(Some(2048));
    assert_eq!((bytes, needs, free), (Some(2048), Some(2048), None));
    assert!(notes.contains("needs 2 KiB"), "{notes}");
    let (bytes, needs, _, notes) = moved(None);
    assert_eq!((bytes, needs), (None, None));
    assert!(notes.contains("Nobody knows"), "{notes}");
}

/// As the servers say it, on 26.3 and 26.12.
#[test]
fn an_error_about_rows_does_not_show_them() {
    for (code, message, expected) in [
        (
            Some(469),
            "Constraint `my c` for table shop.t (ee05c912) is violated at row 1. Expression: (position(s, 'a') = 0). \
             Column values: s = 'hunter2'. (VIOLATED_CONSTRAINT)",
            "a row breaks the constraint `my c`",
        ),
        (
            Some(6),
            "Cannot parse string 'hunter2 (SECRET)' as UInt8: syntax error at begin of string: while executing \
             'FUNCTION CAST(__table1.s :: 2)'. (CANNOT_PARSE_TEXT)",
            "error 6 (CANNOT_PARSE_TEXT)",
        ),
        // What a mutation says about its failure is not cut.
        (
            None,
            "Code: 691. DB::Exception: Unknown element 'hunter2' for enum: While executing MergeTreeSequentialSource. \
             (UNKNOWN_ELEMENT_OF_ENUM) (version 26.3.84.3 (official build))",
            "error 691 (UNKNOWN_ELEMENT_OF_ENUM)",
        ),
        // A long message lost its end.
        (Some(27), "Cannot parse input: expected '(' before: 'hunter2 (hunter2)", "error 27. Its log"),
        (None, "hunter2", "error unknown"),
        (
            Some(395),
            "a value of n does not fit into UInt8: while executing 'x'",
            "a value of n does not fit into UInt8",
        ),
        (Some(241), "Query memory limit exceeded (MEMORY_LIMIT_EXCEEDED)", "Query memory limit exceeded"),
    ] {
        let said = rows_problem(code, message).message;
        assert!(said.contains(expected) && !said.contains("hunter2"), "{message}: {said}");
    }
}

#[test]
fn room_and_waiting_are_told() {
    let look = |table: &Table| {
        let mut estimate = Estimate::default();
        room(&name(), table, &Work::Everything, Work::Everything.bytes(table), Some(100), &mut estimate);
        estimate
    };
    let well = look(&table());
    assert_eq!(rules(&well), [""; 0]);
    assert_eq!(well.notes.len(), 1);
    assert_eq!((well.cost.bytes, well.cost.needs_free, well.cost.seconds), (Some(1000), Some(1000), Some(10)));

    assert_eq!(rules(&look(&Table { free: Some(549), ..table() })), ["disk-space"]);
    let tight = look(&Table { free: Some(551), merging: 2048, unfinished: 2, ..table() });
    assert_eq!(rules(&tight), [""; 0]);
    for (note, expected) in
        tight.notes.iter().zip(["may need up to 1000 bytes", "merges of 2 KiB", "2 earlier changes"])
    {
        assert!(note.contains(expected), "{note}");
    }

    let mut nothing = Estimate::default();
    room(&name(), &Table { free: Some(0), ..table() }, &Work::Nothing, Some(0), None, &mut nothing);
    assert!(nothing.refusals.is_empty() && nothing.notes.is_empty());
}

#[test]
fn keys_views_and_the_limit_for_drops_are_seen() {
    let look = |sql: &str, conversions: &[Conversion]| {
        let mut estimate = Estimate::default();
        keys_and_views(&read(sql), &name(), &table(), conversions, |_| false, &mut estimate);
        estimate
    };
    let to = |new: &str| [Conversion { column: "id".into(), old: "UInt32".into(), new: new.into(), default: false }];
    assert_eq!(rules(&look("ALTER TABLE t MODIFY COLUMN id UInt64", &to("UInt64"))), ["key-column"]);
    assert!(look("ALTER TABLE t MODIFY COLUMN id DateTime", &to("DateTime")).refusals.is_empty());
    assert_eq!(rules(&look("ALTER TABLE t DROP COLUMN id", &[])), ["key-column"]);
    let renamed = look("ALTER TABLE t RENAME COLUMN b TO c", &[]);
    assert!(renamed.refusals.is_empty());
    assert!(renamed.notes[0].contains("shop.v"), "{:?}", renamed.notes);
    assert!(look("ALTER TABLE t RENAME COLUMN a TO c", &[]).notes.is_empty());
    // ClickHouse 26.12 names a view to everybody, but not everybody may see its query.
    let mut hidden = Estimate::default();
    let table_of_others = Table { views: [("other.v".to_owned(), String::new())].into(), ..table() };
    let rename = read("ALTER TABLE t RENAME COLUMN b TO c");
    keys_and_views(&rename, &name(), &table_of_others, &[], |_| false, &mut hidden);
    assert!(hidden.notes[0].contains("may not see how the view other.v is defined"), "{:?}", hidden.notes);
    // An earlier step takes care of the view.
    let mut later = Estimate::default();
    let changed = |view: &str| view == "shop.v";
    keys_and_views(&read("ALTER TABLE t RENAME COLUMN b TO c"), &name(), &table(), &[], changed, &mut later);
    assert_eq!(later.notes, Vec::<String>::new());

    for (sql, expected) in
        [("DROP TABLE t", ["too-large-to-drop"].as_slice()), ("DROP TABLE t SETTINGS max_table_size_to_drop = 0", &[])]
    {
        let mut estimate = Estimate::default();
        dropped(&name(), &table(), &read(sql), &mut estimate);
        assert_eq!(rules(&estimate), expected, "{sql}");
    }
}

/// A server of its own.
struct Lab {
    container: String,
    cluster: Cluster,
}

impl Drop for Lab {
    fn drop(&mut self) {
        docker(&["rm", "-f", "-v", &self.container]);
    }
}

fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

impl Lab {
    async fn start(cluster: Option<&str>) -> Self {
        let base = std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-migrate".into());
        let version = std::env::var("KH_CLICKHOUSE").unwrap_or_else(|_| "26.12.5.12".into());
        let container = format!("{base}-{}", uuid::Uuid::new_v4().simple());
        let image = format!("clickhouse/clickhouse-server:{version}");
        let limits = ["--memory=1500m", "--cpus=2", "-p", "127.0.0.1::8123", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1"];
        docker(&[&["run", "-d", "--name", &container], &limits[..], &[&image]].concat());
        let port = docker(&["port", &container, "8123/tcp"]);
        let address = format!("http://127.0.0.1:{}", port.lines().next().unwrap().rsplit(':').next().unwrap());
        let start = Instant::now();
        loop {
            let credentials = Credentials::new("default", None).unwrap();
            let target =
                by_address(std::slice::from_ref(&address), cluster.map(Into::into), None, &credentials).unwrap();
            match Cluster::connect(target, &[]).await {
                Ok(cluster) => return Self { container, cluster },
                Err(error) if start.elapsed() > Duration::from_secs(90) => {
                    docker(&["rm", "-f", "-v", &container]);
                    panic!("{error}");
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(300)).await,
            }
        }
    }

    async fn run(&self, sql: &str) {
        let query = Query::new(sql).setting("async_insert", 0).setting("alter_sync", 0).setting("mutations_sync", 0);
        let told = self.cluster.tell(&query.setting("lightweight_delete_mode", "alter_update")).await;
        told.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn numbers(&self, sql: &str) -> Vec<u64> {
        let rows = self.cluster.ask(&Query::new(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}")).rows;
        let number = |value: &serde_json::Value| value.as_u64().or_else(|| value.as_str()?.parse().ok()).unwrap();
        rows[0].iter().map(number).collect()
    }

    /// Wait for the mutations of the table. `false` if one fails.
    async fn settle(&self, table: &str) -> bool {
        loop {
            let sql = format!(
                "SELECT countIf(NOT is_done), countIf(NOT is_done AND latest_fail_reason != '') FROM system.mutations \
                 WHERE database = 'default' AND table = '{table}'"
            );
            match self.numbers(&sql).await[..] {
                [0, _] => return true,
                [_, 0] => tokio::time::sleep(Duration::from_millis(20)).await,
                _ => return false,
            }
        }
    }
}

/// What each statement really reads and writes, in a table with a file for each column and in one
/// with a file for all.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_estimate_is_what_the_server_does() {
    let lab = Lab::start(None).await;
    for (index, (sql, class)) in [
        ("ALTER TABLE {t} ADD COLUMN x UInt8 DEFAULT 7", Rewrites::Nothing),
        ("ALTER TABLE {t} ADD COLUMN x UInt32, MODIFY ORDER BY (id, x)", Rewrites::Nothing),
        ("ALTER TABLE {t} ADD INDEX j a TYPE minmax", Rewrites::Nothing),
        ("ALTER TABLE {t} ADD PROJECTION q (SELECT a ORDER BY a)", Rewrites::Nothing),
        ("ALTER TABLE {t} MODIFY COLUMN a DEFAULT 7", Rewrites::Nothing),
        ("ALTER TABLE {t} MODIFY COLUMN a CODEC(ZSTD(3))", Rewrites::Nothing),
        ("ALTER TABLE {t} COMMENT COLUMN a 'x'", Rewrites::Nothing),
        ("ALTER TABLE {t} MODIFY COLUMN a DateTime", Rewrites::Nothing),
        ("ALTER TABLE {t} MODIFY COLUMN e Enum8('x' = 1, 'y' = 2)", Rewrites::Nothing),
        ("ALTER TABLE {t} MODIFY SETTING merge_max_block_size = 4096", Rewrites::Nothing),
        (
            "ALTER TABLE {t} MODIFY TTL d + INTERVAL 90 YEAR SETTINGS materialize_ttl_after_modify = 0",
            Rewrites::Nothing,
        ),
        ("ALTER TABLE {t} RENAME COLUMN s TO s2", Rewrites::Little),
        ("ALTER TABLE {t} DROP COLUMN s", Rewrites::Little),
        ("ALTER TABLE {t} DROP INDEX i", Rewrites::Little),
        ("DELETE FROM {t} WHERE id < 10", Rewrites::Little),
        ("ALTER TABLE {t} MODIFY COLUMN a UInt64", Rewrites::Columns),
        ("ALTER TABLE {t} MODIFY COLUMN s LowCardinality(String), MODIFY COLUMN a Int64", Rewrites::Columns),
        ("ALTER TABLE {t} MODIFY COLUMN a Nullable(UInt32)", Rewrites::Columns),
        ("ALTER TABLE {t} MODIFY COLUMN s String TTL d + INTERVAL 90 YEAR", Rewrites::Columns),
        ("ALTER TABLE {t} UPDATE a = a + 1 WHERE id < 10", Rewrites::Columns),
        ("ALTER TABLE {t} ADD INDEX j s TYPE minmax; ALTER TABLE {t} MATERIALIZE INDEX j", Rewrites::Columns),
        (
            "ALTER TABLE {t} ADD PROJECTION q (SELECT a, s ORDER BY a); ALTER TABLE {t} MATERIALIZE PROJECTION q",
            Rewrites::Columns,
        ),
        ("ALTER TABLE {t} ADD COLUMN x UInt64 DEFAULT a; ALTER TABLE {t} MATERIALIZE COLUMN x", Rewrites::Columns),
        ("ALTER TABLE {t} DELETE WHERE id < 10", Rewrites::Table),
        ("ALTER TABLE {t} MODIFY TTL d + INTERVAL 90 YEAR", Rewrites::Table),
    ]
    .into_iter()
    .enumerate()
    {
        for kind in ["wide", "compact"] {
            let name = format!("{kind}{index}");
            let least = if kind == "wide" { "0" } else { "1000000000" };
            lab.run(&format!(
                "CREATE TABLE {name} (id UInt64, a UInt32, s String, w String, d Date DEFAULT today(), \
                 e Enum8('x' = 1) DEFAULT 'x', m UInt64 DEFAULT toUInt64(a) * 3, INDEX i w TYPE minmax) ENGINE = MergeTree \
                 ORDER BY id SETTINGS min_bytes_for_wide_part = {least}, old_parts_lifetime = 1000"
            ))
            .await;
            lab.run(&format!(
                "INSERT INTO {name} (id, a, s, w) SELECT number, cityHash64(number) % 100000, hex(sipHash64(number, 1) % 50000), \
                 hex(sipHash128(number)) FROM numbers(100000)"
            ))
            .await;
            let sql = sql.replace("{t}", &name);
            let sql = match sql.split_once("; ") {
                Some((first, second)) => {
                    lab.run(first).await;
                    second
                }
                None => &sql,
            };
            let step = read(sql);
            let estimate = examine(&lab.cluster, &step, true, |_| false).await.unwrap();
            assert_eq!(estimate.rewrites, Some(class), "{name}: {sql}");
            assert_eq!(estimate.cost.rows, Some(100_000));
            assert!(estimate.refusals.is_empty(), "{:?}", estimate.refusals);
            assert!(estimate.cost.free.unwrap() > estimate.cost.needs_free.unwrap());
            if sql.contains("MATERIALIZE COLUMN") && kind == "wide" {
                assert_eq!(estimate.cost.bytes, None);
                continue;
            }
            let predicted = estimate.cost.bytes.unwrap();

            lab.run(&step.sql).await;
            assert!(lab.settle(&name).await, "{sql}");
            lab.run("SYSTEM FLUSH LOGS part_log").await;
            let [count, read, written] = lab
                .numbers(&format!(
                    "SELECT count(), sum(ProfileEvents['ReadBufferFromFileDescriptorReadBytes']), \
                     sum(ProfileEvents['WriteBufferFromFileDescriptorWriteBytes']) FROM system.part_log \
                     WHERE event_type = 'MutatePart' AND table = '{name}' AND error = 0"
                ))
                .await[..]
            else {
                panic!("three numbers")
            };
            let whole = lab
                .numbers(&format!(
                    "SELECT max(bytes_on_disk) FROM system.parts WHERE database = 'default' AND table = '{name}' \
                     AND level = 0 AND data_version = 1"
                ))
                .await[0];
            let said = format!("{name}: {sql}: said {predicted} of {whole}, read {read}, wrote {written} in {count}");
            // Marks, checksums and lists of columns come on top.
            let small = 40_000;
            // Another type or codec may need more room.
            assert!(written <= predicted + predicted / 2 + small, "{said}");
            match class {
                Rewrites::Nothing => assert_eq!((count, predicted), (0, 0), "{said}"),
                Rewrites::Little if kind == "wide" => assert_eq!(predicted, 0, "{said}"),
                // 26.3 leaves the files as they are, and converts them when it reads.
                _ if sql.contains("Nullable") && written < small => {}
                _ if kind == "compact" || class == Rewrites::Table => {
                    assert!(predicted >= whole * 9 / 10 && read >= predicted / 3, "{said}");
                }
                _ => assert!(predicted > small && read + small >= predicted && predicted < whole * 2 / 3, "{said}"),
            }
        }
    }
}

/// For every pair of types: rows that are said to fit do, and for the others the server fails or
/// stores another value.
#[tokio::test]
#[ignore = "needs Docker"]
async fn values_that_do_not_fit_are_counted() {
    let lab = Lab::start(Some("default")).await;
    // The type before and after, the values, and how many do not fit and how many change.
    for (index, (old, new, values, unfit_expected, differ_expected)) in [
        ("String", "UInt8", "'1', '255'", 0, 0),
        ("String", "UInt8", "'1', '256', '', 'x', '007', '-1'", 4, 1),
        ("LowCardinality(String)", "Int32", "'1', 'x'", 1, 0),
        ("Nullable(String)", "Nullable(UInt8)", "'1', NULL, 'x'", 1, 0),
        ("String", "Date", "'2026-01-01', 'no date'", 1, 0),
        ("String", "UUID", "'61f0c404-5cb3-11e7-907b-a6006ad3dba0', 'no'", 1, 0),
        ("String", "FixedString(2)", "'ab', 'abc'", 1, 0),
        ("String", "Enum8('a' = 1, 'b' = 2)", "'a', 'b', 'c'", 1, 0),
        ("String", "LowCardinality(Nullable(String))", "'a', ''", 0, 0),
        ("UInt32", "UInt8", "1, 255, 256, 300", 2, 0),
        ("Int32", "UInt32", "1, -1", 1, 0),
        ("UInt32", "UInt64", "1, 4294967295", 0, 0),
        ("Float64", "Int32", "1, 1.5, 1e30, nan", 3, 0),
        ("Float64", "Float32", "0.5, 1e300", 1, 0),
        ("Decimal(18, 4)", "Decimal(9, 4)", "1.5, 123456789.5", 1, 0),
        ("Date32", "Date", "'1969-12-31', '1970-01-01', '2149-06-06', '2150-01-01'", 2, 0),
        (
            "DateTime64(3, 'UTC')",
            "DateTime('UTC')",
            "'1969-12-31 23:00:00', '2026-01-01 00:00:00.5', '2107-01-01 00:00:00'",
            2,
            1,
        ),
        ("DateTime('UTC')", "Date", "'2026-01-01 00:00:00', '2026-01-01 00:00:01'", 0, 1),
        ("Enum8('a' = 1, 'b' = 2)", "Enum8('a' = 1)", "'a', 'b'", 1, 0),
        ("Enum8('a' = 1, 'b' = 2)", "Enum8('a' = 1, 'c' = 2)", "'a', 'b'", 0, 1),
        ("Enum8('a' = 1)", "Enum16('a' = 1, 'z' = 1000)", "'a'", 0, 0),
        ("Enum8('a' = 1)", "Int8", "'a'", 0, 0),
        ("Nullable(UInt8)", "UInt8 DEFAULT 9", "1, NULL", 0, 1),
        ("UInt8", "Nullable(UInt8)", "1, 0", 0, 0),
        ("Array(UInt32)", "Array(UInt8)", "[1, 2], [300]", 0, 1),
        ("Array(String)", "Array(UInt8)", "['1'], ['2', '3']", 0, 0),
        ("Tuple(UInt32, String)", "Tuple(UInt64, String)", "(1, 'a')", 0, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let name = Name { database: Some("default".into()), name: format!("t{index}") };
        let case = format!("{old} -> {new}: {values}");
        lab.run(&format!("CREATE TABLE {name} (id UInt32, c {old}) ENGINE = MergeTree ORDER BY id")).await;
        lab.run(&format!("CREATE TABLE b{index} (id UInt32, c Nullable(String)) ENGINE = MergeTree ORDER BY id")).await;
        let rows = format!(
            "SELECT number, arrayElement(CAST([{values}], {}), number + 1) FROM numbers(length([{values}]))",
            literal(&format!("Array({old})"))
        );
        lab.run(&format!("INSERT INTO {name} {rows}")).await;
        lab.run(&format!("INSERT INTO b{index} SELECT id, toString(c) FROM {name}")).await;

        let step = read(&format!("ALTER TABLE {name} MODIFY COLUMN c {new}"));
        let table = Table::read(&lab.cluster, &name).await.unwrap();
        let found = conversions(&lab.cluster, &step.action, &step, &table).await;
        let [conversion] = found.as_slice() else { panic!("{case}: {found:?}") };
        let bad = conversion.unfit();
        let said = unfit(&lab.cluster, &name, &table, conversion, bad.as_deref()).await;
        let said = said.unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_eq!((said.unfit, said.differ), (unfit_expected, differ_expected), "{case}");
        assert_eq!(said.checked, table.rows, "{case}");
        let estimate = examine(&lab.cluster, &step, true, |_| false).await.unwrap();
        assert_eq!(rules(&estimate), if unfit_expected > 0 { vec!["values-do-not-fit"] } else { vec![] }, "{case}");
        assert_eq!(estimate.loses_values, unfit_expected + differ_expected > 0, "{case}");

        lab.run(&step.sql).await;
        let ended = lab.settle(&name.name).await;
        assert!(ended || unfit_expected > 0, "{case}: the server fails and nobody said so");
        if ended && !conversion.new.starts_with("Enum") {
            let [lost, other] = lab
                .numbers(&format!(
                    "SELECT countIf(ifNull(toString(CAST(n.c, {})), 'NULL') != ifNull(b.c, 'NULL')), \
                     countIf(ifNull(toString(n.c), 'NULL') != ifNull(b.c, 'NULL')) \
                     FROM {name} AS n JOIN b{index} AS b USING (id)",
                    literal(old)
                ))
                .await[..]
            else {
                panic!("two numbers")
            };
            assert!((said.differ..=said.differ + said.unfit).contains(&lost), "{case}: {lost} lost something");
            assert!(other >= said.unfit, "{case}: only {other} are other values now");
        }
    }

    // Not even the search can read these.
    lab.run("CREATE TABLE a (c Array(String)) ENGINE = MergeTree ORDER BY tuple()").await;
    lab.run("INSERT INTO a VALUES (['x'])").await;
    let estimate =
        examine(&lab.cluster, &read("ALTER TABLE a MODIFY COLUMN c Array(UInt8)"), true, |_| false).await.unwrap();
    assert!(estimate.loses_values && estimate.notes[0].contains("Nobody knows"), "{:?}", estimate.notes);
    lab.run("CREATE TABLE n (c Nullable(UInt8)) ENGINE = MergeTree ORDER BY tuple()").await;
    let estimate = examine(&lab.cluster, &read("ALTER TABLE n MODIFY COLUMN c UInt8"), true, |_| false).await.unwrap();
    assert_eq!(rules(&estimate), ["needs-default"]);
    assert!(examine(&lab.cluster, &read("ALTER TABLE missing MODIFY COLUMN c UInt8"), true, |_| false).await.is_none());
}
