//! Rebuilds on a server that stands alone.
#![allow(clippy::unwrap_used)]

mod common;
mod rebuild_meddler;

use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{When, docker, version};
use keephouse_core::sql::{Query, Sql as _};
use keephouse_core::{Node, Result};
use keephouse_migrate::connect::by_address;
use keephouse_migrate::{Engine, Options, Request, Set, Source};
use keephouse_server::{Credentials, DirectSql};
use rebuild_meddler::{LIMITED, Meddler, rule};

/// A Keeper inside the server, for tables that replicate to nobody, and a disk with little room.
/// The limit of memory is above that of the container, because the server counts the pages of its own program.
const CONFIG: &str = "<clickhouse><keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>
<log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
<snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
<raft_configuration><server><id>1</id><hostname>localhost</hostname><port>9234</port></server></raft_configuration>
</keeper_server><zookeeper><node><host>localhost</host><port>9181</port></node></zookeeper>
<macros><shard>01</shard><replica>r1</replica></macros>
<storage_configuration><disks><small><path>/small/</path></small></disks><policies>
<small><volumes><only><disk>small</disk></only></volumes></small>
<two><volumes><hot><disk>default</disk></hot><cold><disk>small</disk></cold></volumes></two>
</policies></storage_configuration>
<max_server_memory_usage>1800000000</max_server_memory_usage><mark_cache_size>50000000</mark_cache_size></clickhouse>";

/// What the program told while it worked.
type Said = Arc<std::sync::Mutex<Vec<String>>>;

struct Server {
    container: String,
    port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        docker(&["rm", "-f", "-v", &self.container]);
    }
}

impl Server {
    fn start() -> Self {
        let base = std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-migrate".into());
        let container = format!("{base}-{}", uuid::Uuid::new_v4().simple());
        let image = format!("clickhouse/clickhouse-server:{}", version());
        let limits = ["--memory=1500m", "--cpus=2", "--tmpfs", "/small:size=48m,mode=1777"];
        let open = ["-p", "127.0.0.1::8123", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1"];
        docker(&[&["create", "--name", &container], &limits[..], &open, &[&image]].concat());
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(CONFIG.as_bytes()).unwrap();
        let readable = std::os::unix::fs::PermissionsExt::from_mode(0o644);
        std::fs::set_permissions(file.path(), readable).unwrap();
        let path = format!("{container}:/etc/clickhouse-server/config.d/keeper.xml");
        docker(&["cp", "-q", file.path().to_str().unwrap(), &path]);
        docker(&["start", &container]);
        let port = docker(&["port", &container, "8123/tcp"]);
        let port = port.lines().next().unwrap().rsplit(':').next().unwrap().parse().unwrap();
        Self { container, port }
    }

    async fn engine(&self, said: Said) -> Engine {
        self.engine_over(said, None).await
    }

    /// Apply all of this while somebody meddles. `None` if the program died there.
    async fn meddle(
        &self,
        set: &Set,
        at: (&'static str, usize),
        does: &[&str],
        dies: Option<When>,
    ) -> Option<Result<Vec<String>>> {
        let (node, sql) = self.sql();
        let does = does.iter().map(|sql| (node.clone(), (*sql).to_owned())).collect();
        let meddler = Meddler::new(Arc::new(sql), at, does, dies);
        let engine = self.engine_over(Said::default(), Some(meddler.clone())).await;
        meddler.watch(engine.apply(set, &Request::default(), None)).await
    }

    async fn engine_over(&self, said: Said, meddler: Option<Arc<Meddler>>) -> Engine {
        let address = format!("http://127.0.0.1:{}", self.port);
        let credentials = Credentials::new("default", None).unwrap();
        let start = Instant::now();
        loop {
            let mut target = by_address(std::slice::from_ref(&address), None, None, &credentials).unwrap();
            if let Some(meddler) = &meddler {
                target.sql = meddler.clone();
            }
            let said = said.clone();
            let options = Options { lease: Duration::from_secs(15), ..Options::default() };
            let listener = Arc::new(move |event: &keephouse_migrate::report::Event| {
                said.lock().unwrap().push(format!("{event:?}"))
            });
            match Engine::connect(target, options, listener).await {
                Ok(engine) => return engine,
                Err(error) => assert!(start.elapsed() < Duration::from_secs(90), "{error}"),
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    fn sql(&self) -> (Node, DirectSql) {
        let node = Node { host: "127.0.0.1".into(), ..common::node("one") };
        (node, DirectSql::plain(self.port, Credentials::new("default", None).unwrap()).unwrap())
    }

    async fn run(&self, sql: &str) -> Result<()> {
        let (node, client) = self.sql();
        client.execute(&node, &Query::new(sql).with_timeout(Duration::from_secs(120))).await
    }

    /// Wait until these parts are one, which a merge has written.
    async fn until_alone(&self, parts: &str) {
        let sql = format!(
            "SELECT count() = 1 AND min(level) > 0 FROM system.parts WHERE database = currentDatabase() AND {parts}"
        );
        let start = Instant::now();
        while self.number(&sql).await == 0 {
            assert!(start.elapsed() < Duration::from_secs(180), "{parts}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn number(&self, sql: &str) -> u64 {
        let (node, client) = self.sql();
        let rows = client.query(&node, &Query::new(sql)).await.unwrap().rows;
        rows[0][0].as_u64().or_else(|| rows[0][0].as_str()?.parse().ok()).unwrap()
    }
}

fn set(folder: &tempfile::TempDir, name: &str, text: &str) -> Set {
    std::fs::write(folder.path().join(name), text).unwrap();
    Set::read(&[Source { scope: None, folder: folder.path().into() }]).unwrap()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_plain_table_is_rebuilt_and_may_replicate_then() {
    let server = Arc::new(Server::start());
    let said = Arc::default();
    let engine = server.engine(Arc::clone(&said)).await;
    let folder = tempfile::tempdir().unwrap();
    let latest = Request::default();
    let old = "CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE log (id UInt64) ENGINE = MergeTree ORDER BY id;
        CREATE MATERIALIZED VIEW reader TO log AS SELECT id FROM t;";
    engine.apply(&set(&folder, "0001_t.sql", old), &latest, None).await.unwrap();
    server.run("INSERT INTO t SELECT number, 'x' FROM numbers(1000)").await.unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..3_u64)
        .map(|writer| {
            let (server, stop) = (server.clone(), stop.clone());
            tokio::spawn(async move {
                let mut taken = Vec::new();
                let mut count = 0;
                while !stop.load(Ordering::SeqCst) {
                    let id = 10_000 + writer * 1_000_000 + count;
                    // The last one waits in the queue of the server for a while.
                    let settings =
                        if writer == 2 { "async_insert = 1, wait_for_async_insert = 1" } else { "async_insert = 0" };
                    let answer = server.run(&format!("INSERT INTO t SETTINGS {settings} VALUES ({id}, 'y')")).await;
                    taken.push((id, answer.is_ok()));
                    count += 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                taken
            })
        })
        .collect();
    // One insert that is under way when the tables change places. It begins with the copy, however slow the
    // server is.
    let slow = {
        let (server, said) = (server.clone(), Arc::clone(&said));
        tokio::spawn(async move {
            while !said.lock().unwrap().iter().any(|event: &String| event.contains("copying")) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            server
                .run("INSERT INTO t SELECT 5000000 + number, toString(sleepEachRow(1)) FROM numbers(90) SETTINGS max_block_size = 1")
                .await
        })
    };
    for (name, text) in [
        (
            "0002_plain.sql",
            "CREATE TABLE t (id UInt64, s LowCardinality(String)) ENGINE = MergeTree PARTITION BY id % 4 ORDER BY (s, id);",
        ),
        (
            "0003_replicated.sql",
            "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree('/t/{database}/{table}', '{replica}') ORDER BY (s, id);",
        ),
    ] {
        let set = set(&folder, name, &format!("-- rebuild\n{text}"));
        engine.apply(&set, &latest, None).await.unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    stop.store(true, Ordering::SeqCst);
    slow.await.unwrap().unwrap();
    let mut taken = Vec::new();
    for writer in writers {
        taken.extend(writer.await.unwrap());
    }
    let said = said.lock().unwrap().join("\n");
    assert!(said.contains("waiting for 1 inserts"), "{said}");
    // Nobody but the client knows about an insert that waited in the queue and failed.
    let lost = taken.iter().any(|(id, yes)| !yes && *id >= 2_010_000);
    assert_eq!(lost, said.contains("asynchronous inserts failed"), "{taken:?} {said}");
    for table in ["t", "log"] {
        assert_eq!(server.number(&format!("SELECT count() - uniqExact(id) FROM {table}")).await, 0, "{table}");
        assert_eq!(server.number(&format!("SELECT count() FROM {table} WHERE id < 1000")).await, 1000);
        assert_eq!(server.number(&format!("SELECT count() FROM {table} WHERE id >= 5000000")).await, 90);
        for (id, yes) in &taken {
            let there = server.number(&format!("SELECT count() FROM {table} WHERE id = {id}")).await;
            assert!(there == 1 || (!yes && there == 0), "{id} is {there} times in {table}, told {yes}");
        }
    }
    let engine =
        "SELECT countIf(engine = 'ReplicatedMergeTree') FROM system.tables WHERE database = 'default' AND name = 't'";
    assert_eq!(server.number(engine).await, 1);
}

/// Rows and values run out while the table is copied, and ClickHouse takes them away when it likes.
#[tokio::test]
#[ignore = "needs Docker"]
async fn what_has_expired_does_not_stop_a_rebuild() {
    let server = Server::start();
    let said = Arc::default();
    let engine = server.engine(Arc::clone(&said)).await;
    let folder = tempfile::tempdir().unwrap();
    let mut tables = Vec::new();
    for engine in ["MergeTree", "ReplicatedMergeTree('/t/{table}', '{replica}')"] {
        for (kind, ttl, rest) in [
            ("value", "TTL at + INTERVAL 5 DAY", ""),
            ("row", "", "TTL at + INTERVAL 5 DAY"),
            ("part", "", "TTL at + INTERVAL 5 DAY SETTINGS ttl_only_drop_parts = 1"),
        ] {
            let name = format!("{kind}_{}", engine[..5].to_lowercase());
            let create = format!("CREATE TABLE {name} (id UInt64, at DateTime, c String {ttl}) ENGINE = {engine}");
            tables.push((kind, name, create, rest));
        }
    }
    let create = |shape: &str| -> Vec<String> {
        tables.iter().map(|(_, _, create, rest)| format!("{create} {shape} {rest};")).collect()
    };
    let latest = Request::default();
    engine.apply(&set(&folder, "0001_t.sql", &create("ORDER BY id").join("\n")), &latest, None).await.unwrap();
    for (_, name, ..) in &tables {
        // One part with rows of all ages, and one that is old as a whole.
        for (first, age) in [(0, "number * 86400"), (100, "86400 * 9")] {
            let sql = format!("INSERT INTO {name} SELECT {first} + number, now() - {age}, 'c' FROM numbers(40)");
            server.run(&sql).await.unwrap();
        }
    }
    let new = create("PARTITION BY toYYYYMM(at) ORDER BY (at, id)").join("\n-- rebuild\n");
    let set = set(&folder, "0002_new.sql", &format!("-- rebuild\n{new}"));
    let answer = engine.apply(&set, &latest, None).await;
    let said = said.lock().unwrap().join("\n");
    answer.unwrap_or_else(|e| panic!("{e}\n{said}"));
    assert!(!said.contains("copied again"), "{said}");
    for (kind, name, ..) in &tables {
        server.run(&format!("OPTIMIZE TABLE {name} FINAL")).await.unwrap();
        let (rows, young) =
            (server.number(&format!("SELECT count() FROM {name}")).await, format!("{name} WHERE c = 'c'"));
        let young = server.number(&format!("SELECT count() FROM {young} AND id < 5")).await;
        assert_eq!(young, 5, "{name}");
        match *kind {
            "value" => assert_eq!(rows, 80, "{name}"),
            "row" => assert_eq!(rows, 5, "{name}"),
            _ => assert!((5..80).contains(&rows), "{name}: {rows}"),
        }
    }
}

/// Parts that a merge has replaced are gone after a moment.
const FORGETS: &str = "SETTINGS old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, \
                       max_cleanup_delay_period = 1";

/// The program dies before it hears that rows were attached, and before it runs again ClickHouse has written
/// them anew. The part has another UUID then, and the one that is looked for is gone.
#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_were_written_anew_are_not_attached_twice() {
    let server = Server::start();
    let engine = server.engine(Said::default()).await;
    let create = |rest: &str| format!("CREATE TABLE t (id UInt64, at DateTime) ENGINE = MergeTree {rest};");

    // Some rows expire while nobody looks.
    let folder = tempfile::tempdir().unwrap();
    engine.apply(&set(&folder, "0001_t.sql", &create("ORDER BY id")), &Request::default(), None).await.unwrap();
    server.run("INSERT INTO t SELECT number, now() - toIntervalHour(number) FROM numbers(1000)").await.unwrap();
    let new = create(&format!("ORDER BY (at, id) TTL at + INTERVAL 30 DAY {FORGETS}"));
    let new = set(&folder, "0002_new.sql", &format!("-- rebuild\n{new}"));
    assert!(server.meddle(&new, ("ATTACH PARTITION", 1), &[], Some(When::After)).await.is_none());
    server.until_alone("startsWith(table, 't__rebuild_')").await;
    engine.apply(&new, &Request::default(), None).await.unwrap();
    assert_eq!(server.number("SELECT count() - uniqExact(id) FROM t").await, 0);
    assert_eq!(server.number("SELECT count() FROM t WHERE id < 700").await, 700);

    // Somebody merges the table after the exchange.
    let new = create(&format!("PARTITION BY toDate(at) ORDER BY id {FORGETS}"));
    let new = set(&folder, "0003_day.sql", &format!("-- rebuild\n{new}"));
    let late = ["INSERT INTO t SELECT 5000 + number, toStartOfDay(now()) + toIntervalDay(3) FROM numbers(100)"];
    assert!(server.meddle(&new, ("EXCHANGE", 1), &late, Some(When::Before)).await.is_none());
    assert!(server.meddle(&new, ("ATTACH PARTITION", 1), &[], Some(When::After)).await.is_none());
    server.run("OPTIMIZE TABLE t FINAL").await.unwrap();
    server.until_alone("table = 't' AND partition = toString(today() + 3)").await;
    engine.apply(&new, &Request::default(), None).await.unwrap();
    assert_eq!(server.number("SELECT count() - uniqExact(id) FROM t").await, 0);
    assert_eq!(server.number("SELECT count() FROM t WHERE id >= 5000").await, 100);
}

/// A table without replicas is detached for a moment, to see whether anybody still writes to it. The program
/// may die in that moment.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_table_that_was_left_detached_comes_back() {
    let server = Server::start();
    let engine = server.engine(Said::default()).await;
    let folder = tempfile::tempdir().unwrap();
    let old = "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;";
    engine.apply(&set(&folder, "0001_t.sql", old), &Request::default(), None).await.unwrap();
    server.run("INSERT INTO t SELECT number FROM numbers(1000)").await.unwrap();
    for (number, (at, when)) in
        [("DETACH TABLE", When::After), ("ATTACH TABLE IF NOT EXISTS", When::Before)].into_iter().enumerate()
    {
        let new =
            format!("CREATE TABLE t (id UInt64) ENGINE = MergeTree PARTITION BY id % {} ORDER BY id;", number + 2);
        let new = set(&folder, &format!("000{}_new.sql", number + 2), &format!("-- rebuild\n{new}"));
        let first = 5000 + 1000 * number;
        let late = format!("INSERT INTO t SELECT {first} + number FROM numbers(100)");
        assert!(server.meddle(&new, ("EXCHANGE", 1), &[&late], Some(When::Before)).await.is_none());
        assert!(server.meddle(&new, (at, 1), &[], Some(when)).await.is_none());
        server.run(&format!("INSERT INTO t SELECT {first} + 500")).await.unwrap();
        engine.apply(&new, &Request::default(), None).await.unwrap_or_else(|e| panic!("{at}: {e}"));
        assert_eq!(server.number("SELECT count() - uniqExact(id) FROM t").await, 0, "{at}");
        assert_eq!(server.number(&format!("SELECT count() FROM t WHERE id >= {first}")).await, 101, "{at}");
    }
    assert_eq!(server.number("SELECT count() FROM t").await, 1202);
}

/// There must be room for a second copy, and it can go while the work goes on.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_full_disk_stops_the_copy() {
    let server = Server::start();
    let engine = server.engine(Said::default()).await;
    let folder = tempfile::tempdir().unwrap();
    let create = |name: &str, rest: &str| {
        format!("CREATE TABLE {name} (id UInt64, s String CODEC(NONE)) ENGINE = MergeTree {rest};")
    };
    let small = "SETTINGS storage_policy = 'small'";
    let old = create("t", &format!("PARTITION BY id % 3 ORDER BY id {small}"));
    let more = create("more", &format!("ORDER BY id {small}"));
    let latest = Request::default();
    engine.apply(&set(&folder, "0001_t.sql", &old), &latest, None).await.unwrap();
    let fill =
        |table: &str, mb: u64| format!("INSERT INTO {table} SELECT number, randomString(1000) FROM numbers({mb}000)");
    for _ in 0..2 {
        server.run(&fill("t", 7)).await.unwrap();
    }
    let new = create("t", &format!("ORDER BY (s, id) {small}"));
    let new = set(&folder, "0002_new.sql", &format!("-- rebuild\n{new}"));
    server.run(&more).await.unwrap();
    server.run(&fill("more", 22)).await.unwrap();
    let plan = engine.plan(&new, &latest).await.unwrap();
    let rules: Vec<&str> = plan.refusals.iter().map(|refusal| refusal.rule.as_str()).collect();
    assert_eq!(rules, ["disk-space"], "{plan:?}");
    server.run("DROP TABLE more SYNC").await.unwrap();
    assert_eq!(engine.plan(&new, &latest).await.unwrap().refusals, []);

    // The new table is there, and then somebody else takes the room.
    server.run(&more).await.unwrap();
    let filler = fill("more", 22);
    let stopped = server.meddle(&new, ("t__rebuild_", 1), &[&filler], None).await.unwrap();
    assert_eq!(rule(stopped), "disk-space");
    assert_eq!(server.number(LIMITED).await, 0);
    assert_eq!(rule(engine.apply(&new, &latest, None).await), "disk-space");
    server.run("DROP TABLE more SYNC").await.unwrap();
    engine.apply(&new, &latest, None).await.unwrap();
    assert_eq!(server.number("SELECT count() FROM t").await, 14_000);
}

/// A partition that goes to another disk is as much to write as it is large.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_partition_that_moves_has_a_price() {
    let server = Server::start();
    let engine = server.engine(Said::default()).await;
    let folder = tempfile::tempdir().unwrap();
    let old = "CREATE TABLE t (id UInt64, day Date, s String CODEC(NONE)) ENGINE = MergeTree PARTITION BY (day, id % 2) \
               ORDER BY id SETTINGS storage_policy = 'two';";
    let latest = Request::default();
    engine.apply(&set(&folder, "0001_t.sql", old), &latest, None).await.unwrap();
    for (day, rows) in [("2026-01-01", 1000), ("2026-01-02", 6000)] {
        server
            .run(&format!("INSERT INTO t SELECT number, '{day}', randomString(1000) FROM numbers({rows})"))
            .await
            .unwrap();
    }
    for (what, expected) in [
        ("PARTITION ('2026-01-01', 1) TO DISK 'small'", Some(500_000)),
        ("PARTITION ('2026-01-02', 1) TO VOLUME 'cold'", Some(3_000_000)),
        ("PARTITION ID '20260102-0' TO VOLUME 'cold'", Some(3_000_000)),
        ("PARTITION ('2027-01-01', 1) TO DISK 'small'", None),
    ] {
        let sql = format!("ALTER TABLE t MOVE {what};");
        let plan = engine.plan(&set(&folder, "0002_move.sql", &sql), &latest).await.unwrap();
        let cost = plan.migrations[0].steps[0].cost.clone().unwrap();
        let close = |bytes: u64, to: u64| bytes >= to && bytes < to + to / 10;
        assert!(
            expected.map_or(cost.bytes.is_none(), |to| cost.bytes.is_some_and(|b| close(b, to))),
            "{what}: {cost:?}"
        );
        assert_eq!(cost.needs_free, cost.bytes, "{what}");
    }
}
