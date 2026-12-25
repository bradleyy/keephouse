//! One server without a Keeper, reached by its address as an application would.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Verdict, broken, docker, tap};
use keephouse_core::sql::Query;
use keephouse_migrate::cluster::Target;
use keephouse_migrate::connect::by_address;
use keephouse_migrate::{Engine, Goal, Options, Request, Route, Ruling, Set, Source};
use keephouse_server::Credentials;
use keephouse_testkit::docker::Cleanup;

/// Start it and connect to it.
async fn engine(version: &str) -> (Cleanup, Engine) {
    let (server, address) = start(version);
    let credentials = Credentials::new("default", None).unwrap();
    let engine = connect(|| by_address(std::slice::from_ref(&address), None, None, &credentials).unwrap()).await;
    (server, engine)
}

fn start(version: &str) -> (Cleanup, String) {
    let base = std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-migrate".into());
    let name = format!("{base}-{}", uuid::Uuid::new_v4().simple());
    let server = Cleanup::of(&name);
    let image = format!("clickhouse/clickhouse-server:{version}");
    let limits = ["--memory=1500m", "--cpus=2", "-p", "127.0.0.1::8123", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1"];
    docker(&[&["run", "-d", "--name", &name], &limits[..], &[&image]].concat());
    let port = docker(&["port", &name, "8123/tcp"]);
    let address = format!("http://127.0.0.1:{}", port.lines().next().unwrap().rsplit(':').next().unwrap());
    (server, address)
}

/// Until it answers.
async fn connect(target: impl Fn() -> Target) -> Engine {
    let start = Instant::now();
    loop {
        let options = Options { lease: Duration::from_secs(15), ..Options::default() };
        match Engine::connect(target(), options, Arc::new(|_| {})).await {
            Ok(engine) => return engine,
            Err(error) => assert!(start.elapsed() < Duration::from_secs(90), "{error}"),
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

fn set(text: &str) -> (tempfile::TempDir, Set) {
    let folder = tempfile::tempdir().unwrap();
    std::fs::write(folder.path().join("0001_all.sql"), text).unwrap();
    let set = Set::read(&[Source { scope: None, folder: folder.path().into() }]).unwrap();
    (folder, set)
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn one_server_needs_no_cluster() {
    let (_server, engine) = engine(&common::version()).await;
    let (_folder, set) = set("CREATE TABLE a (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
        INSERT INTO a VALUES (1, 'x');
        ALTER TABLE a UPDATE s = concat(s, 'y') WHERE id = 1;
        CREATE TABLE b AS a;
        EXCHANGE TABLES a AND b;
        ALTER TABLE b MODIFY COLUMN s LowCardinality(String), ADD COLUMN n UInt8;
        CREATE FUNCTION one AS () -> 1;
        -- down
        DROP FUNCTION one;
        DROP TABLE a; DROP TABLE b;");
    let latest = Request::default();
    let plan = engine.plan(&set, &latest).await.unwrap();
    assert_eq!(plan.refusals, []);
    assert!(plan.migrations[0].steps.iter().all(|s| s.route == Some(Route::Once)));
    for _ in 0..2 {
        assert_eq!(engine.apply(&set, &latest, None).await.unwrap(), ["0001_all"]);
        assert_eq!(engine.check(&set).await.unwrap().findings, []);
        let back = Request { goal: Goal::Revert("0001_all".into()), ..Request::default() };
        assert_eq!(engine.apply(&set, &back, None).await.unwrap(), ["0001_all"]);
    }
}

/// The ledger is in another database, so it still says that everything is applied.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_database_that_was_made_anew_is_not_up_to_date() {
    let (_server, address) = start(&common::version());
    let credentials = Credentials::new("default", None).unwrap();
    let target = || by_address(std::slice::from_ref(&address), None, None, &credentials).unwrap();
    let engine = connect(target).await;
    let run = async |sql: &str| target().sql.execute(&target().nodes[0], &Query::new(sql)).await.unwrap();
    let (_folder, set) = set("CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;");
    let latest = Request::default();
    let refusals = async || engine.plan(&set, &latest).await.unwrap().refusals;
    engine.apply(&set, &latest, None).await.unwrap();
    assert_eq!(refusals().await, []);

    run("DROP TABLE a SYNC").await;
    let found = refusals().await;
    assert!(found.len() == 1 && found[0].rule == "database-emptied", "{found:?}");
    let fix = found[0].fix.as_deref().unwrap();
    assert!(fix.contains("`kh migrate settle 0001_all --not-run`"), "{fix}");
    assert!(engine.apply(&set, &latest, None).await.is_err());
    let report = engine.check(&set).await.unwrap();
    assert!(report.findings.iter().any(|f| f.check == "migrations/database-emptied"), "{report:?}");
    // Who says that it is applied needs no table.
    engine.settle(&set, "0001_all", None, Ruling::NotRun).await.unwrap();
    engine.settle(&set, "0001_all", None, Ruling::Done).await.unwrap();
    assert_eq!(refusals().await, []);

    engine.settle(&set, "0001_all", None, Ruling::NotRun).await.unwrap();
    assert_eq!(engine.apply(&set, &latest, None).await.unwrap(), ["0001_all"]);
    assert_eq!(refusals().await, []);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_old_server_is_not_changed() {
    let (_server, engine) = engine("25.8").await;
    let (_folder, set) = set("CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;");
    let plan = engine.plan(&set, &Request::default()).await.unwrap();
    assert_eq!(plan.refusals[0].rule, "old-server");
    assert!(plan.refusals[0].reason.contains("25.8."), "{:?}", plan.refusals);
    assert!(engine.apply(&set, &Request::default(), None).await.is_err());
    assert_eq!(engine.status(&set).await.unwrap().migrations.len(), 1);
}

/// Nothing drops the second copy of an INSERT into a table without replication.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_statement_that_arrives_late_is_not_sent_twice() {
    let (_server, address) = start(&common::version());
    // The database of the credentials is the one that migrations use.
    let credentials = Credentials::new("default", None).unwrap();
    let plain = || by_address(std::slice::from_ref(&address), None, None, &credentials).unwrap();
    let node = plain().nodes[0].clone();
    drop(connect(plain).await);
    plain().sql.execute(&node, &Query::new("CREATE DATABASE app")).await.unwrap();
    let credentials = credentials.clone().in_database("app").unwrap();
    // The connection breaks at once, and a proxy hands the INSERT to the server this much later.
    let late = Arc::new(Mutex::new(None));
    let engine = connect(|| {
        let target = by_address(std::slice::from_ref(&address), None, None, &credentials).unwrap();
        let (proxy, late) = (target.sql.clone(), late.clone());
        let sql = tap(target.sql.clone(), move |node, query| {
            let late = if query.sql.starts_with("INSERT INTO t") { late.lock().unwrap().take() } else { None };
            let Some(late) = late else { return Verdict::Passes };
            let (proxy, to, query) = (proxy.clone(), node.clone(), query.clone());
            tokio::spawn(async move {
                tokio::time::sleep(late).await;
                let _ = proxy.execute(&to, &query).await;
            });
            Verdict::FailsBefore(broken(node))
        });
        Target { sql, ..target }
    })
    .await;
    assert_eq!(engine.cluster().database(), "app");
    // A server counts its age in whole seconds. Until it is a second old, nobody can say that its log is complete.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let table = "CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;";
    let slow = "INSERT INTO t SELECT number, toString(sleepEachRow(1)) FROM numbers(3) SETTINGS max_block_size = 1, function_sleep_max_microseconds_per_block = 0;";
    let (_folder, set) = set(&format!("{table}\n{slow}\n{slow}"));
    *late.lock().unwrap() = Some(Duration::from_secs(4));
    engine.apply(&set, &Request::default(), None).await.unwrap();
    assert_eq!(*late.lock().unwrap(), None, "the fault did not happen");
    let count = plain().sql.query(&node, &Query::new("SELECT toUInt32(count()) FROM app.t")).await.unwrap();
    assert_eq!(count.rows[0][0], 6);
}

/// A user who may not read `system.zookeeper` is not taken for one who has no Keeper, and the other way round.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_user_with_few_rights_needs_no_keeper() {
    let (_server, address) = start(&common::version());
    let admin = Credentials::new("default", None).unwrap();
    let plain = || by_address(std::slice::from_ref(&address), None, None, &admin).unwrap();
    let node = plain().nodes[0].clone();
    drop(connect(plain).await);
    let grants = common::docs::documented_grants("### Rights", "few");
    let setup = ["CREATE USER few", "GRANT CREATE, DROP, ALTER, SELECT, INSERT ON default.* TO few"];
    for sql in setup
        .map(str::to_owned)
        .into_iter()
        .chain(grants)
        .chain(["REVOKE SELECT ON system.zookeeper FROM few".to_owned()])
    {
        plain().sql.execute(&node, &Query::new(sql)).await.unwrap();
    }
    let few = Credentials::new("few", None).unwrap();
    let engine = connect(|| by_address(std::slice::from_ref(&address), None, None, &few).unwrap()).await;
    let (_folder, set) = set("CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\nINSERT INTO a VALUES (1);");
    assert_eq!(engine.apply(&set, &Request::default(), None).await.unwrap(), ["0001_all"]);
}
