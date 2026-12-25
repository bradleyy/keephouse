//! Rebuilds that do not hear what became of a statement, and hosts that do not answer.
#![allow(clippy::unwrap_used)]

mod common;
mod rebuild_meddler;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::{Scene, When, Wire, docker, node, text};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Result};
use keephouse_migrate::{Options, Request};
use rebuild_meddler::{LIMITED, apply, apply_at_last, meddle, rule, said, table_like};
use serde_json::json;

/// Parts that a merge has replaced are gone after a moment.
const FORGETS: &str = "old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, \
                       max_cleanup_delay_period = 1";

/// Wait until this is 1 on every host.
async fn until(scene: &Scene, sql: &str) {
    let start = Instant::now();
    while scene.ask(sql).await.iter().any(|answer| *answer != 1) {
        assert!(start.elapsed() < Duration::from_secs(180), "{sql}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Take from the logs of all hosts what they know about the rebuild of this scene.
async fn forget_statements(scene: &Scene) {
    for host in [1, 2] {
        scene.run(host, "SYSTEM FLUSH LOGS query_log").await;
        let forget = "ALTER TABLE system.query_log DELETE WHERE position(query, currentDatabase()) > 0 \
                      AND startsWith(log_comment, 'keephouse:rebuild:') SETTINGS mutations_sync = 1";
        scene.run(host, forget).await;
    }
}

/// The program dies before it hears that rows were attached. Then ClickHouse writes them again, because
/// some of them have expired, and forgets the parts with the UUIDs that a later run looks for.
#[tokio::test]
#[ignore = "needs Docker"]
async fn attached_rows_that_expire_are_not_attached_twice() {
    for forgotten in [false, true] {
        let scene = Scene::new(&format!("doubt_ttl_{forgotten}")).await;
        let columns = "id UInt64, at DateTime";
        scene.file("0001_t.sql", &format!("CREATE TABLE t ({columns}) ENGINE = ReplicatedMergeTree ORDER BY id;"));
        scene.apply().await.unwrap();
        scene.run(1, HOURS).await;
        scene.file("0002_new.sql", &expires("ORDER BY (at, id)"));
        assert!(meddle(&scene, ("ATTACH PARTITION", 1), &[], Some(When::After)).await.is_none());
        let alone = "SELECT toUInt8(count() = 1 AND min(level) > 0) FROM system.parts \
                     WHERE database = currentDatabase() AND startsWith(table, 't__rebuild')";
        until(&scene, alone).await;
        if forgotten {
            forget_statements(&scene).await;
        }
        scene.events.lock().unwrap().clear();
        apply_at_last(&scene).await;
        // Without a word from the log it copies them again.
        assert_eq!(copies(&scene), usize::from(forgotten), "{:?}", said(&scene));
        assert_eq!(young(&scene).await, ["[0,700]", "[0,700]"], "the log was emptied: {forgotten}");
        scene.end().await;
    }
}

/// It takes a while to attach many partitions, and ClickHouse writes the first anew before the last has
/// arrived. The answers of the server say enough then.
#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_may_expire_while_others_are_attached() {
    let scene = Scene::new("doubt_early").await;
    let columns = "id UInt64, at DateTime";
    scene.file("0001_t.sql", &format!("CREATE TABLE t ({columns}) ENGINE = ReplicatedMergeTree ORDER BY id;"));
    scene.apply().await.unwrap();
    scene.run(1, HOURS).await;
    scene.file("0002_new.sql", &expires("PARTITION BY id % 4 ORDER BY (at, id)"));
    let slow = Slow { wire: scene.wire(), time: Duration::from_secs(12), left: AtomicUsize::new(4), loses: None };
    apply(&scene, Arc::new(slow)).await.unwrap();
    assert_eq!(copies(&scene), 1, "{:?}", said(&scene));
    assert_eq!(young(&scene).await, ["[0,700]", "[0,700]"]);
    scene.end().await;
}

/// A row for each hour of the last weeks.
const HOURS: &str = "INSERT INTO t SELECT number, now() - toIntervalHour(number) FROM numbers(1000)";

fn expires(shape: &str) -> String {
    format!(
        "-- rebuild\nCREATE TABLE t (id UInt64, at DateTime) ENGINE = ReplicatedMergeTree {shape} \
         TTL at + INTERVAL 30 DAY SETTINGS {FORGETS};"
    )
}

/// How often rows were copied.
fn copies(scene: &Scene) -> usize {
    said(scene).iter().filter(|text| text.starts_with("copying")).count()
}

/// The rows that are there twice, and those that have not expired.
async fn young(scene: &Scene) -> Vec<serde_json::Value> {
    scene.sync("t").await;
    scene.ask("SELECT toJSONString((count() - uniqExact(id), countIf(id < 700))) FROM t").await
}

/// The same after the exchange, when somebody merges the table by hand.
#[tokio::test]
#[ignore = "needs Docker"]
async fn attached_rows_that_were_merged_are_not_attached_twice() {
    for forgotten in [false, true] {
        let scene = Scene::new(&format!("doubt_merged_{forgotten}")).await;
        let create = |key: &str, settings: &str| {
            format!(
                "CREATE TABLE t (id UInt64, day Date) ENGINE = ReplicatedMergeTree PARTITION BY day ORDER BY {key} \
                 {settings};"
            )
        };
        scene.file("0001_t.sql", &create("id", ""));
        scene.apply().await.unwrap();
        scene.run(1, "INSERT INTO t SELECT number, toDate('2026-01-01') FROM numbers(1000)").await;
        scene.file("0002_new.sql", &format!("-- rebuild\n{}", create("(day, id)", &format!("SETTINGS {FORGETS}"))));
        let late = [(1, "INSERT INTO t SELECT 5000 + number, toDate('2026-01-02') FROM numbers(100)")];
        assert!(meddle(&scene, ("EXCHANGE", 1), &late, Some(When::Before)).await.is_none());
        assert!(meddle(&scene, ("ATTACH PARTITION", 1), &[], Some(When::After)).await.is_none());
        scene.run(1, "OPTIMIZE TABLE t FINAL SETTINGS alter_sync = 2").await;
        let alone = "SELECT toUInt8(count() = 1 AND min(level) > 0) FROM system.parts \
                     WHERE database = currentDatabase() AND table = 't' AND partition = '2026-01-02'";
        until(&scene, alone).await;
        if forgotten {
            forget_statements(&scene).await;
            // Nobody can tell, so a person has to look.
            assert_eq!(rule(scene.apply().await), "rows-unclear");
            assert_eq!(scene.ask(LIMITED).await, [0, 0]);
        } else {
            apply_at_last(&scene).await;
        }
        scene.sync("t").await;
        let rows = scene.ask("SELECT toJSONString((count(), uniqExact(id))) FROM t").await;
        assert_eq!(rows, ["[1100,1100]", "[1100,1100]"], "the log was emptied: {forgotten}");
        scene.end().await;
    }
}

/// Takes its time with each of the first statements that attach rows, and may lose the answers.
struct Slow {
    wire: Wire,
    time: Duration,
    left: AtomicUsize,
    /// What the program hears of these statements: nothing, and maybe the server neither.
    loses: Option<When>,
}

#[async_trait]
impl Sql for Slow {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.wire.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        let less = |left: usize| left.checked_sub(1);
        let slow = text(query).contains("ATTACH PARTITION")
            && self.left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, less).is_ok();
        if !slow {
            return self.wire.execute(node, query).await;
        }
        tokio::time::sleep(self.time).await;
        if self.loses != Some(When::Before) {
            self.wire.execute(node, query).await?;
        }
        match self.loses {
            None => Ok(()),
            Some(_) => Err(Error::Sql { node: node.name.clone(), code: None, message: "the connection broke".into() }),
        }
    }
}

const OLD: &str = "CREATE TABLE t (id UInt64, day Date) ENGINE = ReplicatedMergeTree ORDER BY id;";
const NEW: &str = "-- rebuild\nCREATE TABLE t (id UInt64, day Date) ENGINE = ReplicatedMergeTree \
                   PARTITION BY day ORDER BY (day, id);";

/// The list of what goes where is longer than the ledger takes at once, and to attach it all takes longer
/// than anybody waits for a host.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_copy_into_many_partitions_arrives() {
    let scene = Scene::new("doubt_many").await;
    scene.file("0001_t.sql", OLD);
    scene.apply().await.unwrap();
    let rows = "INSERT INTO t SELECT number, toDate('2020-01-01') + number % 2500 FROM numbers(50000)";
    scene.run(1, rows).await;
    scene.file("0002_new.sql", NEW);
    let slow = Slow { wire: scene.wire(), time: Duration::from_secs(8), left: AtomicUsize::new(8), loses: None };
    let start = Instant::now();
    apply(&scene, Arc::new(slow)).await.unwrap_or_else(|e| panic!("after {:?}: {e}", start.elapsed()));
    scene.sync("t").await;
    let count = "SELECT toJSONString((count(), uniqExact(id), uniqExact(_partition_id))) FROM t";
    assert_eq!(scene.ask(count).await, ["[50000,50000,2500]", "[50000,50000,2500]"]);
    let long = "SELECT toUInt8(max(length(detail)) < 100000 AND countIf(detail LIKE '%\"piece\"%') > 5) \
                FROM keephouse.migrations";
    assert_eq!(scene.ask(long).await[0], 1);
    scene.end().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_connection_that_breaks_loses_and_repeats_nothing() {
    for (number, (loses, times, works)) in [
        (When::After, 3, true),
        (When::Before, 3, true),
        // At some point it is up to somebody else.
        (When::Before, 50, false),
    ]
    .into_iter()
    .enumerate()
    {
        let scene = Scene::new(&format!("doubt_lost{number}")).await;
        scene.file("0001_t.sql", OLD);
        scene.apply().await.unwrap();
        scene.run(1, "INSERT INTO t SELECT number, toDate('2026-01-01') + number % 4 FROM numbers(1000)").await;
        scene.file("0002_new.sql", NEW);
        let left = AtomicUsize::new(times);
        let slow = Slow { wire: scene.wire(), time: Duration::ZERO, left, loses: Some(loses) };
        let answer = apply(&scene, Arc::new(slow)).await;
        if works {
            answer.unwrap();
        } else {
            assert_eq!(rule(answer), "outcome-unknown");
            scene.apply().await.unwrap();
        }
        scene.sync("t").await;
        let rows = scene.ask("SELECT toJSONString((count(), uniqExact(id))) FROM t").await;
        assert_eq!(rows, ["[1000,1000]", "[1000,1000]"], "{loses:?} {times}");
        scene.end().await;
    }
}

/// Refuses the first EXCHANGE on some hosts, as a server without its Keeper does.
struct Refuses {
    wire: Wire,
    on: Mutex<Vec<&'static str>>,
}

#[async_trait]
impl Sql for Refuses {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.wire.query(node, query).await
    }

    async fn execute(&self, to: &Node, query: &Query) -> Result<()> {
        let refuses = query.sql.starts_with("EXCHANGE") && {
            let mut on = self.on.lock().unwrap();
            on.iter().position(|name| *name == to.name).map(|index| on.remove(index)).is_some()
        };
        if refuses {
            let message = "Coordination error: Connection loss".into();
            return Err(Error::Sql { node: to.name.clone(), code: Some(999), message });
        }
        self.wire.execute(to, query).await
    }
}

/// When only one host has the new table, there is no way back to the copy: the other host needs it too.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_exchange_that_a_host_refuses_is_finished_later() {
    for (number, on) in [vec!["ch2"], vec!["ch1"], vec!["ch1", "ch2"]].into_iter().enumerate() {
        let scene = Scene::new(&format!("doubt_refused{number}")).await;
        let view = "CREATE TABLE seen (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
                    CREATE MATERIALIZED VIEW reader TO seen AS SELECT id FROM t;";
        scene.file("0001_t.sql", &format!("{OLD}\n{view}"));
        scene.apply().await.unwrap();
        scene.run(1, "INSERT INTO t SELECT number, toDate('2026-01-01') + number % 4 FROM numbers(1000)").await;
        scene.file("0002_new.sql", NEW);
        let refuses = Refuses { wire: scene.wire(), on: Mutex::new(on.clone()) };
        assert!(apply(&scene, Arc::new(refuses)).await.is_err(), "{on:?}");
        let new = "SELECT toUInt8(sorting_key = 'day, id') FROM system.tables WHERE database = currentDatabase() \
                   AND name = 't'";
        let has_new = |host: &str| u8::from(!on.contains(&host));
        assert_eq!(scene.ask(new).await, [has_new("ch1"), has_new("ch2")]);
        // Both take rows, whichever table they have.
        for host in [1, 2] {
            for n in 0..5 {
                let id = 5000 + host * 100 + n;
                scene.run(host, &format!("INSERT INTO t SELECT {id}, today() SETTINGS async_insert = 0")).await;
            }
        }
        apply_at_last(&scene).await;
        assert_eq!(scene.ask(new).await, [1, 1]);
        for table in ["t", "seen"] {
            scene.sync(table).await;
            let rows = scene.ask(&format!("SELECT toJSONString((count(), uniqExact(id))) FROM {table}")).await;
            assert_eq!(rows, ["[1010,1010]", "[1010,1010]"], "{on:?}: {table}");
        }
        scene.end().await;
    }
}

/// Stops a container in the middle of what it does, right before a statement with this text is sent.
struct Freezer {
    wire: Wire,
    text: &'static str,
    container: String,
    /// It goes on after this time.
    time: Option<Duration>,
    frozen: Arc<AtomicBool>,
}

#[async_trait]
impl Sql for Freezer {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.wire.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        if text(query).contains(self.text) && !self.frozen.swap(true, Ordering::SeqCst) {
            docker(&["pause", &self.container]);
            if let Some(time) = self.time {
                let container = self.container.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(time).await;
                    docker(&["unpause", &container]);
                });
            }
        }
        self.wire.execute(node, query).await
    }
}

/// Insert row after row through one host, each with a number of its own. The numbers that it took, and the
/// longest time in which it took none.
fn write_rows(scene: &Scene, host: usize, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<(Vec<u64>, Duration)> {
    let wire = scene.wire();
    tokio::spawn(async move {
        let (mut taken, mut longest, mut last) = (Vec::new(), Duration::ZERO, Instant::now());
        for id in host as u64 * 1_000_000.. {
            if stop.load(Ordering::SeqCst) {
                break;
            }
            let sql = format!("INSERT INTO t SETTINGS async_insert = 0 VALUES ({id}, '2026-01-01')");
            match wire.execute(&node(&format!("ch{host}")), &Query::new(sql)).await {
                Ok(()) => {
                    taken.push(id);
                    longest = longest.max(last.elapsed());
                    last = Instant::now();
                }
                Err(Error::Sql { code: Some(252 | 741), .. }) => {}
                Err(error) => panic!("{error}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        (taken, longest.max(last.elapsed()))
    })
}

/// A table with a view refuses inserts while the tables change places. A host that hangs then must not
/// keep the other one from taking them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_that_hangs_does_not_stop_inserts_into_the_other() {
    for (number, (text, most)) in [
        // Right before the exchange. The healthy host has the new table at once.
        ("EXCHANGE TABLES", 5),
        // When this one does not refuse inserts in time, the other takes them again.
        ("`t` MODIFY SETTING max_parts_in_total = 0", 15),
    ]
    .into_iter()
    .enumerate()
    {
        let scene = Scene::alone(&format!("doubt_hang{number}")).await;
        let view = "CREATE TABLE seen (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
                    CREATE MATERIALIZED VIEW reader TO seen AS SELECT id FROM t;";
        scene.file("0001_t.sql", &format!("{OLD}\n{view}"));
        scene.apply().await.unwrap();
        scene.run(1, "INSERT INTO t SELECT number, toDate('2026-01-01') + number % 4 FROM numbers(1000)").await;
        scene.file("0002_new.sql", NEW);
        let stop = Arc::new(AtomicBool::new(false));
        let writer = write_rows(&scene, 1, stop.clone());
        let frozen = Arc::new(AtomicBool::new(false));
        let container = scene.servers().container(2);
        let freezer =
            Freezer { wire: scene.wire(), text, container: container.clone(), time: None, frozen: frozen.clone() };
        // The program has half a minute, and then somebody kills it.
        let limit = async {
            while !frozen.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            tokio::time::sleep(Duration::from_secs(40)).await;
        };
        // As long as the lock of a real run.
        let options = Options { lease: Duration::from_secs(60), ..scene.options() };
        let mut target = scene.target(Arc::new(scene.wire()));
        target.sql = Arc::new(freezer);
        let engine = scene.engine_with(target, options).await;
        let (set, latest) = (scene.set(), Request::default());
        let freezes = engine.apply(&set, &latest, None);
        let answer = tokio::select! {
            answer = freezes => Some(answer),
            () = limit => None,
        };
        assert!(!matches!(answer, Some(Ok(_))), "{text}: {answer:?}");
        docker(&["unpause", &container]);
        // A lease has to end first, and the sessions of the host that slept.
        apply_at_last(&scene).await;
        stop.store(true, Ordering::SeqCst);
        let (taken, longest) = writer.await.unwrap();
        assert!(
            longest < Duration::from_secs(most),
            "{text}: nothing went in for {longest:?}. {answer:?} {:?}",
            said(&scene)
        );
        let expected = json!(format!("[{0},{0}]", 1000 + taken.len()));
        for table in ["t", "seen"] {
            scene.sync(table).await;
            let rows = scene.ask(&format!("SELECT toJSONString((count(), uniqExact(id))) FROM {table}")).await;
            assert_eq!(rows, [expected.clone(), expected.clone()], "{text}: {table}");
        }
        scene.end().await;
    }
}

/// Nothing can be attached while Keeper is away, and no table changes places.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn keeper_may_go_away_for_a_while() {
    for (number, text) in ["INSERT INTO keephouse.`rebuild", "ATTACH PARTITION", "EXCHANGE TABLES", "RESTART REPLICA"]
        .into_iter()
        .enumerate()
    {
        let scene = Scene::alone(&format!("doubt_keeper{number}")).await;
        scene.file("0001_t.sql", OLD);
        scene.apply().await.unwrap();
        for host in [1, 2] {
            let rows = "INSERT INTO t SELECT number, toDate('2026-01-01') + number % 4 FROM numbers(1000)";
            scene.run(host, &format!("{rows} SETTINGS insert_deduplicate = 0")).await;
        }
        scene.file("0002_new.sql", NEW);
        let container = scene.servers().container(1).replace("-ch1", "-k");
        // Longer than a session lasts.
        let time = Some(Duration::from_secs(20));
        let freezer = Freezer { wire: scene.wire(), text, container, time, frozen: Arc::default() };
        let answer = apply(&scene, Arc::new(freezer)).await;
        assert!(!matches!(answer, Err(Error::Other(_))), "{text}: {answer:?}");
        // The container goes on by itself before that.
        tokio::time::sleep(Duration::from_secs(20)).await;
        apply_at_last(&scene).await;
        scene.sync("t").await;
        let rows = scene.ask("SELECT toJSONString((count(), uniqExact(id))) FROM t").await;
        assert_eq!(rows, ["[2000,1000]", "[2000,1000]"], "{text}: {answer:?}");
        assert_eq!(scene.ask(LIMITED).await, [0, 0]);
        let old = table_like(&scene, "t__before_").await;
        assert_eq!(scene.ask(&format!("SELECT toUInt32(count()) FROM {old}")).await, [2000, 2000], "{text}");
        scene.end().await;
    }
}
