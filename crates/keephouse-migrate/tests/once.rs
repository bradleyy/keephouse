//! What has an effect has it once: when it is lost or late, when a host is gone, when two runs begin
//! together, and when a person says how it ended.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{Scene, When, Wire, rules};
use keephouse_core::error::{Error, ExitCode};
use keephouse_core::event::{Event as CoreEvent, EventSink};
use keephouse_core::plan::OpCx;
use keephouse_migrate::report::{Event, State};
use keephouse_migrate::{Direction, Engine, Options, Request, Ruling};
use keephouse_testkit::SimCluster;
use serde_json::{Value, json};

const TABLE: &str = "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\n";

async fn with_table(scene: Scene) -> Scene {
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    scene
}

/// Each block of rows is stored, although the statement has one token.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn many_rows_through_a_distributed_table() {
    let scene = Scene::wide("blocks").await;
    scene.file("0001_t.sql", &format!("{TABLE}CREATE TABLE d AS t ENGINE = Distributed(wide, currentDatabase(), t, id);\nINSERT INTO d SELECT number, '' FROM numbers(3000000);"));
    scene.apply().await.unwrap();
    // They are there when the step is done, not some time later.
    assert_eq!(scene.ask("SELECT count() FROM d").await[0], json!(3_000_000));
}

struct Quiet;

impl EventSink for Quiet {
    fn emit(&self, _: CoreEvent) {}
}

/// Both plans are made before either has the lock.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn two_operations_that_begin_together() {
    let scene = with_table(Scene::new("together").await).await;
    scene.file("0002_i.sql", "INSERT INTO t VALUES (1, 'a');\nALTER TABLE t UPDATE s = concat(s, 'x') WHERE 1;");
    let ready = tokio::sync::Barrier::new(2);
    let one = async || {
        let engine = Arc::new(scene.engine().await);
        let (set, request) = (Arc::new(scene.set()), Request::default());
        let plan = engine.plan(&set, &request).await.unwrap();
        assert_eq!(plan.migrations.len(), 1);
        let operation = engine.clone().operation(set, &request, &plan).unwrap();
        let sim = SimCluster::shape(1, 1).build();
        let cx = OpCx { lease: operation.lease.clone(), events: Arc::new(Quiet), ..sim.op_cx() };
        ready.wait().await;
        let done = operation.plan.execute(&cx).await;
        operation.lease.release().await.unwrap();
        done
    };
    let (first, second) = tokio::join!(one(), one());
    first.unwrap();
    second.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toString(groupArray((id, s))) FROM t").await, vec![json!("[(1,'ax')]"); 2]);
    assert_eq!(scene.ran("INSERT INTO t").await, 1);
}

/// A part of it was there before, so that shows nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn an_alter_that_was_never_sent_is_sent() {
    let scene = with_table(Scene::new("never_sent").await).await;
    scene
        .file("0002_c.sql", "ALTER TABLE t ADD COLUMN IF NOT EXISTS s String, MODIFY COLUMN s LowCardinality(String);");
    scene.die_at(When::Before, "ALTER TABLE t").await;
    assert_eq!(scene.apply().await.unwrap(), ["0002_c"]);
    let kind = "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 's'";
    assert_eq!(scene.ask(kind).await, vec![json!("LowCardinality(String)"); 2]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn an_insert_that_fails_half_way_is_not_done() {
    let scene = with_table(Scene::new("half_way").await).await;
    // Old documentation had such a probe. The first rows make it say yes.
    let probe = "-- probe: SELECT count() > 0 FROM {database:Identifier}.t\n";
    scene.file("0002_i.sql", &format!("{probe}INSERT INTO t SELECT number, toString(throwIf(number = 2900000, 'bad row')) FROM numbers(3000000) SETTINGS max_threads = 1;"));
    assert_eq!(scene.stopped_by().await, ["outcome-unknown"]);
    scene.sync("t").await;
    let rows = scene.ask("SELECT count() FROM t").await[0].as_u64().unwrap();
    assert!(rows > 0 && rows < 3_000_000, "{rows}");
    scene.engine().await.settle(&scene.set(), "0002_i", None, Ruling::NotRun).await.unwrap();
    // Now it says yes before the statement ran.
    assert_eq!(scene.refusals().await, ["probe-already-true"]);
    assert_eq!(scene.stopped_by().await, ["probe-already-true"]);
    scene.file(
        "0002_i.sql",
        "-- probe: SELECT count() > 0 FROM {database:Identifier}.nope\nINSERT INTO t VALUES (1, 'a');",
    );
    assert_eq!(scene.refusals().await, ["probe-fails"]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn what_a_host_that_is_left_behind_ran() {
    let scene = with_table(Scene::alone("left_behind").await).await;
    scene.file("0002_i.sql", "INSERT INTO t VALUES (1, 'a'), (2, 'b');");
    scene.die_at(When::After, "INSERT INTO t").await;
    scene.sync("t").await;
    // Both, because the INSERT may have gone to either.
    let mut stopped = Vec::new();
    // A server that is killed takes along what it has not written to its log yet.
    for host in [1, 2] {
        scene.run(host, "SYSTEM FLUSH LOGS query_log").await;
    }
    for host in [1, 2] {
        scene.servers().kill(host);
        let engine = scene.engine_without(&format!("ch{host}")).await;
        stopped.push(engine.apply(&scene.set(), &Request::default(), None).await);
        scene.servers().revive(host);
        // What this run wrote down is only on the other host until then, and that one is killed next.
        scene.root(host, "SYSTEM SYNC REPLICA keephouse.migrations LIGHTWEIGHT").await;
    }
    let unknown = stopped.into_iter().filter_map(|r| r.err()).map(rules).collect::<Vec<_>>();
    assert!(unknown.contains(&vec!["outcome-unknown".to_owned()]), "{unknown:?}");
    // With every host there, the log says that it ran.
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toString(arraySort(groupArray(id))) FROM t").await, vec![json!("[1,2]"); 2]);
}

/// An adapter takes turns with the migrations of an SQL database: several runs and other work under one lock.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn one_lock_for_several_runs() {
    let scene = with_table(Scene::new("one_lock").await).await;
    scene.file("0002_a.sql", "ALTER TABLE t ADD COLUMN a UInt8;");
    let first = scene.set();
    scene.file("0003_b.sql", "ALTER TABLE t ADD COLUMN b UInt8;");
    let both = scene.set();
    let options = Options { lease: Duration::from_secs(8), ..scene.options() };
    let held =
        scene.engine_with(scene.target(Arc::new(scene.wire())), options).await.hold(Some(Direction::Up)).await.unwrap();
    let work = held
        .during(async {
            let mut done = held.apply(&first, &Request::default(), None).await?;
            // Longer than the lock lasts by itself.
            tokio::time::sleep(Duration::from_secs(12)).await;
            let hasty = Options { wait_for_lock: Duration::ZERO, ..scene.options() };
            let other = scene.engine_with(scene.target(Arc::new(scene.wire())), hasty).await;
            let refused = other.apply(&both, &Request::default(), None).await;
            assert!(matches!(refused, Err(Error::Locked(_))), "{refused:?}");
            done.extend(held.apply(&both, &Request::default(), None).await?);
            Ok(done)
        })
        .await;
    held.release(&work).await;
    assert_eq!(work.unwrap(), ["0002_a", "0003_b"]);
    // It was given back: the next run need not wait until it expires.
    let start = std::time::Instant::now();
    assert!(scene.apply().await.unwrap().is_empty());
    assert!(start.elapsed() < Duration::from_secs(8), "{:?}", start.elapsed());
}

/// `kh migrate settle` cannot say "it did not run" about something that runs.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_ruling_waits_for_the_statement() {
    let scene = with_table(Scene::new("ruling").await).await;
    scene.file("0002_i.sql", "INSERT INTO t SELECT number, toString(sleepEachRow(1)) FROM numbers(25) SETTINGS max_block_size = 1, function_sleep_max_microseconds_per_block = 0;");
    scene.die_at(When::During, "INSERT INTO t").await;
    let engine = scene.engine().await;
    for ruling in [Ruling::NotRun, Ruling::Done] {
        let refused = engine.settle(&scene.set(), "0002_i", Some(1), ruling).await;
        assert_eq!(rules(refused.unwrap_err()), ["still-at-work"]);
    }
    assert_eq!(scene.apply().await.unwrap(), ["0002_i"]);
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT count() FROM t").await, [25, 25]);
}

/// Without the query log, nobody could tell that the statement ran.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_profile_cannot_hide_a_statement() {
    let settings = [
        "log_queries = 0",
        "log_queries_min_query_duration_ms = 100000",
        "log_queries_min_type = 'EXCEPTION_WHILE_PROCESSING'",
        "log_queries_probability = 0",
    ];
    futures_util::future::join_all(settings.iter().enumerate().map(|(n, setting)| async move {
        let scene = with_table(Scene::new(&format!("hidden_{n}")).await).await;
        for host in [1, 2] {
            scene.root(host, &format!("ALTER USER {} SETTINGS {setting}", scene.name)).await;
        }
        scene.file("0002_i.sql", "INSERT INTO t VALUES (1, 'a');");
        scene.die_at(When::After, "INSERT INTO t").await;
        assert_eq!(scene.apply().await.unwrap(), ["0002_i"]);
        scene.sync("t").await;
        assert_eq!(scene.ask("SELECT count() FROM t").await, [1, 1], "{setting}");
    }))
    .await;
    let scene = with_table(Scene::new("forbidden").await).await;
    for host in [1, 2] {
        scene.root(host, "ALTER USER forbidden SETTINGS log_queries = 0 CONST").await;
    }
    scene.file("0002_i.sql", "INSERT INTO t VALUES (1, 'a');");
    let error = scene.apply().await.unwrap_err();
    assert!(error.to_string().contains("The user's profile forbids a setting"), "{error}");
}

/// Nobody else has the lock then, and running the same command again continues.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_connection_that_stays_lost() {
    let scene = with_table(Scene::new("cut_off").await).await;
    scene.file("0002_i.sql", "INSERT INTO t VALUES (1, 'a');");
    let wire = Arc::new(Wire { cut_at: Some("INSERT INTO t".into()), ..scene.wire() });
    let options = Options { lease: Duration::from_secs(6), ..scene.options() };
    let engine = scene.engine_with(scene.target(wire), options).await;
    let start = Instant::now();
    let error = engine.apply(&scene.set(), &Request::default(), None).await.unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(20), "{:?}", start.elapsed());
    assert_eq!(ExitCode::from(&error), ExitCode::Resumable, "{error}");
    let told = error.to_string();
    assert!(
        told.contains("0002_i") && told.contains("Run the same command again") && !told.contains("another"),
        "{told}"
    );
    assert!(
        matches!(&scene.events.lock().unwrap()[..], [.., Event::Failed { id: Some(id), exit_code: 75, .. }] if id.step == 1)
    );

    assert_eq!(scene.apply().await.unwrap(), ["0002_i"]);
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT count() FROM t").await, [1, 1]);
}

/// Everything ran, and the server cannot write that down.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_last_record_is_refused() {
    let scene = Scene::new("last_record").await;
    scene.file("0001_t.sql", TABLE);
    let wire = Arc::new(Wire { refused_event: Some("applied"), ..scene.wire() });
    let error = scene
        .engine_with(scene.target(wire), scene.options())
        .await
        .apply(&scene.set(), &Request::default(), None)
        .await
        .unwrap_err();
    assert_eq!(ExitCode::from(&error), ExitCode::Resumable, "{error}");
    assert!(matches!(&scene.events.lock().unwrap()[..], [.., Event::Failed { id: Some(_), exit_code: 75, .. }]));
    assert_eq!(scene.apply().await.unwrap(), ["0001_t"]);
    assert_eq!(scene.ran("CREATE TABLE t ").await, 1);
}

/// An UPDATE goes to one host of each shard, and the one for the second shard is lost.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_statement_that_is_lost_for_one_shard() {
    let scene = with_table(Scene::wide("one_shard").await).await;
    for host in [1, 3] {
        scene.run(host, "INSERT INTO t VALUES (1, 'a')").await;
    }
    scene.sync("t").await;
    let update = "ALTER TABLE t UPDATE s = concat(s, 'x') WHERE 1;";
    scene.file("0002_u.sql", update);
    let lost = || {
        let request = ("ch3".to_owned(), "ALTER TABLE t UPDATE".to_owned());
        Arc::new(Wire { drop_request: Some(request).into(), ..scene.wire() })
    };
    let wire = lost();
    let engine = scene.engine_with(scene.target(wire.clone()), scene.options()).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    assert!(wire.drop_request.lock().unwrap().is_none(), "the fault did not happen");
    scene.sync("t").await;
    let rows = "SELECT toString(groupArray(s)) FROM t";
    assert_eq!(scene.ask(rows).await, vec![json!("['ax']"); 4]);

    // The program ends in between. The step is to be the same one when it goes on.
    scene.file("0003_u.sql", update);
    let engine = scene.engine_with(scene.target(lost()), scene.options()).await;
    let (set, request) = (scene.set(), Request::default());
    let ended = tokio::time::timeout(Duration::from_secs(6), engine.apply(&set, &request, None)).await;
    assert!(ended.is_err(), "it did not wait for a statement that may still arrive: {ended:?}");
    scene.file("0003_u.sql", "ALTER TABLE t UPDATE s = '' WHERE 1;");
    assert_eq!(scene.stopped_by().await, ["changed-step"]);
    scene.file("0003_u.sql", update);
    assert_eq!(scene.apply().await.unwrap(), ["0003_u"]);
    scene.sync("t").await;
    assert_eq!(scene.ask(rows).await, vec![json!("['axx']"); 4]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_step_that_took_effect_is_not_another_one_now() {
    let scene = with_table(Scene::new("edited").await).await;
    scene.file("0002_i.sql", "INSERT INTO t VALUES (1, 'a');");
    scene.die_at(When::After, "INSERT INTO t").await;
    scene.file("0002_i.sql", "INSERT INTO t VALUES (2, 'b');");
    assert_eq!(scene.stopped_by().await, ["changed-step"]);
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toString(groupArray(id)) FROM t").await, vec![json!("[1]"); 2]);
    let status = scene.engine().await.status(&scene.set()).await.unwrap();
    assert_eq!(status.migrations[1].state, State::Partly);
}

/// The second INSERT reads what the first wrote, on a replica that lags.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_replica_that_lags_is_not_read() {
    let scene = Scene::new("lagging").await;
    scene.file("0001_t.sql", "CREATE TABLE a (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\nCREATE TABLE b (n UInt64) ENGINE = ReplicatedMergeTree ORDER BY n;\nCREATE VIEW seen AS SELECT id FROM a;");
    scene.apply().await.unwrap();
    for host in [1, 2] {
        scene.run(host, "SYSTEM STOP FETCHES a").await;
    }
    scene.file(
        "0002_t.sql",
        "INSERT INTO a SELECT number, 'x' FROM numbers(1000);\nINSERT INTO b SELECT count() FROM seen;",
    );
    let engine = scene.engine_with(scene.balanced(Arc::new(scene.wire())), scene.options()).await;
    let stopped = engine.apply(&scene.set(), &Request::default(), None).await;
    assert_eq!(rules(stopped.unwrap_err()), ["replica-behind"]);
    let waiting = |e: &Event| matches!(e, Event::StepWaiting { reason, .. } if reason.contains("has not fetched all of lagging.a"));
    assert!(scene.events.lock().unwrap().iter().any(waiting));
    for host in [1, 2] {
        scene.run(host, "SYSTEM START FETCHES a").await;
    }
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    scene.sync("b").await;
    assert_eq!(scene.ask("SELECT toString(groupArray(n)) FROM b").await, vec![json!("[1000]"); 2]);
}

/// The statement does not name the table that lags, but something that leads to it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_replica_that_lags_is_not_read_by_another_name() {
    let scene = Scene::new("indirect").await;
    scene.file(
        "0001_t.sql",
        "CREATE TABLE a (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE TABLE b (n UInt64) ENGINE = ReplicatedMergeTree ORDER BY n;
CREATE TABLE c (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE MATERIALIZED VIEW copied ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM c;
CREATE DICTIONARY d (id UInt64, s String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'a')) LAYOUT(DIRECT());",
    );
    scene.apply().await.unwrap();
    let inner = "SELECT name FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '.inner')";
    let inner = scene.ask(inner).await[0].as_str().unwrap().to_owned();
    // Each of them has a row that the other one lacks.
    for host in [1, 2] {
        scene.run(host, "SYSTEM STOP FETCHES a").await;
        scene.run(host, &format!("SYSTEM STOP FETCHES `{inner}`")).await;
        scene.run(host, &format!("INSERT INTO a VALUES ({host}, 'x')")).await;
        scene.run(host, &format!("INSERT INTO c VALUES ({host})")).await;
    }
    let reads = [
        ("SELECT count() FROM merge('^a$')", "indirect.a"),
        ("SELECT count() FROM copied", inner.as_str()),
        ("SELECT countIf(dictGet('indirect.d', 's', number) = 'x') FROM numbers(9)", "indirect.a"),
    ];
    for (read, table) in reads {
        scene.file("0002_t.sql", &format!("INSERT INTO b {read};"));
        let stopped = scene.apply().await.map_err(rules);
        assert_eq!(stopped, Err(vec!["replica-behind".to_owned()]), "{read}");
        let events = scene.events.lock().unwrap();
        let waiting = |e: &Event| matches!(e, Event::StepWaiting { reason, .. } if reason.contains(table));
        assert!(events.iter().any(waiting), "{read}: {events:?}");
    }
    for host in [1, 2] {
        scene.run(host, "SYSTEM START FETCHES a").await;
        scene.run(host, &format!("SYSTEM START FETCHES `{inner}`")).await;
    }
    scene.file("0002_t.sql", &reads.map(|(read, _)| format!("INSERT INTO b {read};")).join("\n"));
    scene.apply().await.unwrap();
    scene.sync("b").await;
    assert_eq!(scene.ask("SELECT toString(groupArray(n)) FROM b").await, vec![json!("[2,2,2]"); 2]);
}

/// Three of four hosts have to have a record before anything is sent.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_record_needs_most_of_four_hosts() {
    let scene = with_table(Scene::wide("most").await).await;
    scene.file("0002_c.sql", "ALTER TABLE t ADD COLUMN x UInt8;");
    let fetches = async |word: &str| {
        for host in [2, 3, 4] {
            scene.run(host, &format!("SYSTEM {word} FETCHES keephouse.migrations")).await;
        }
    };
    let columns = "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 't'";
    fetches("STOP").await;
    scene.run(2, "SYSTEM START FETCHES keephouse.migrations").await;
    let stopped = scene.apply().await;
    let sent: Vec<Value> = scene.ask(columns).await;
    fetches("START").await;
    assert!(stopped.is_err(), "{stopped:?}");
    assert_eq!(sent, [2, 2, 2, 2], "it was sent with a record on two hosts");
    assert_eq!(scene.apply().await.unwrap(), ["0002_c"]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn addresses_that_do_not_fit_the_cluster_are_refused() {
    let scene = Scene::new("addresses").await;
    let refused = async |target| {
        let engine = Engine::connect(target, scene.options(), scene.listener()).await;
        engine.err().unwrap().to_string()
    };
    let mut target = scene.target(Arc::new(scene.wire()));
    target.nodes = vec![common::node("ch1"), common::node("ch1")];
    let why = refused(target).await;
    assert!(why.contains("ch1 and ch1 lead to the same server"), "{why}");

    // Any address will do, because the servers say who they are.
    let mut target = scene.target(Arc::new(scene.wire()));
    target.nodes.reverse();
    target.nodes.iter_mut().for_each(|node| node.host = "10.0.0.1".into());
    let engine = Engine::connect(target, scene.options(), scene.listener()).await.unwrap();
    let hosts: Vec<_> = engine.cluster().hosts().iter().map(|h| (h.name.clone(), h.direct)).collect();
    assert_eq!(hosts, [("ch1".to_owned(), true), ("ch2".to_owned(), true)]);

    // ch2 has the replicas the other way round, so the numbers in an answer mean other hosts.
    for (host, order) in [(1, ["ch1", "ch2"]), (2, ["ch2", "ch1"])] {
        let replicas = order.map(|h| format!("<replica><host>{h}</host><port>9000</port></replica>")).concat();
        let text = format!(
            "<clickhouse><remote_servers><crooked><shard>{replicas}</shard></crooked></remote_servers></clickhouse>"
        );
        common::put_file(&scene.servers().container(host), "/etc/clickhouse-server/config.d/crooked.xml", &text);
        scene.root(host, "SYSTEM RELOAD CONFIG").await;
    }
    let mut target = scene.balanced(Arc::new(scene.wire()));
    target.cluster = Some("crooked".into());
    let why = refused(target).await;
    assert!(why.contains("`remote_servers` differs between the hosts"), "{why}");
}
