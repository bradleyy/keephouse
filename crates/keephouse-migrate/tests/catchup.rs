//! Hosts that missed migrations, on two shards of two replicas.
#![allow(clippy::unwrap_used)]

mod common;
#[path = "catchup/tools.rs"]
mod tools;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{Crash, Scene, When, Wire, node};
use futures_util::future::join_all;
use keephouse_core::event::EventSink;
use keephouse_core::plan::{Danger, OpCx};
use keephouse_core::sql::{Query, Sql};
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::catchup::report::{Cause, Remedy, What};
use keephouse_migrate::{Options, Request, Ruling};
use keephouse_testkit::SimCluster;
use serde_json::json;
use tools::{
    At, Away, Gate, START, assert_same, catch_up, compare, connect, done_on, expire_queue, gaps, gaps_of, replace, user,
};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_that_was_away_gets_what_it_missed() {
    let scene = Scene::wide("away").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    for (host, rows) in [(1, "(1, 'a')"), (3, "(3, 'c')")] {
        scene.run(host, &format!("INSERT INTO t VALUES {rows}")).await;
    }
    let found = catch_up(&scene).await.compare(&scene.set()).await.unwrap();
    assert!(found.is_level(), "{found}");

    let away = Away::kill(&scene, &[4]);
    scene.file(
        "0002_more.sql",
        "CREATE TABLE u (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
         ALTER TABLE t ADD COLUMN n UInt8;
         ALTER TABLE t MODIFY SETTING old_parts_lifetime = 100;
         ALTER TABLE t MODIFY COMMENT 'rows';
         ALTER TABLE t COMMENT COLUMN s 'it''s text';
         ALTER TABLE plain ADD COLUMN n UInt8;
         ALTER TABLE plain ADD COLUMN m UInt8;
         CREATE OR REPLACE VIEW v AS SELECT id, s FROM t;
         DROP TABLE old;
         RENAME TABLE stage TO final;
         ALTER TABLE t UPDATE s = concat(s, '!') WHERE 1;
         CREATE FUNCTION away_f AS (x) -> x + 1;",
    );
    let options = Options { leave_behind: vec!["ch4".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    expire_queue(&scene);

    // While it is away it is outstanding, and that is written down once.
    let outcome = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert_eq!((outcome.done.len(), outcome.now.gaps.len()), (0, 0), "{}", outcome.now);
    assert_eq!(outcome.now.outstanding.iter().map(|o| o.host.as_str()).collect::<Vec<_>>(), ["ch4:9000"]);
    let again = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(again.now.outstanding[0].since.is_some());
    let notes = "SELECT count() FROM keephouse.migrations WHERE scope = 'away' AND event = 'progress'";
    away.back();
    assert_eq!(scene.ask(notes).await[..3], [json!(1), json!(1), json!(1)]);

    // An earlier repair died after the first of two steps.
    let first = Query::new("ALTER TABLE plain ADD COLUMN n UInt8").setting("log_comment", "keephouse:repair:1.");
    scene.wire().execute(&node("ch4"), &first).await.unwrap();

    let found = compare(&scene).await;
    let expected = [
        ("u", What::Missing),
        ("t", What::Differs),
        ("plain", What::Differs),
        ("v", What::Differs),
        ("old", What::LeftOver),
        ("final", What::Moved),
        ("away_f", What::Missing),
    ];
    let expected: BTreeMap<_, _> = expected.map(|(name, what)| (name.to_owned(), (what, true))).into();
    assert_eq!(gaps(&found, "ch4:9000"), expected);
    assert_eq!(found.gaps.len(), expected.len(), "only ch4 is behind");
    assert!(found.gaps.iter().all(|gap| matches!(&gap.cause, Cause::Missed { steps, .. } if !steps.is_empty())));

    let outcome = catch_up(&scene).await.repair(&scene.set(), Some(&found)).await.unwrap();
    assert!(outcome.now.is_level(), "{}", outcome.now);
    assert_eq!(done_on(&outcome), ["ch4:9000"]);
    assert_same(&scene).await;
    scene.sync("t").await;
    // The mutation came from the other replica, and ran once.
    assert_eq!(scene.ask("SELECT any(s) FROM t").await, ["a!", "a!", "c!", "c!"]);
    assert_eq!(scene.ask("SELECT count() FROM system.mutations WHERE database = 'away' AND table = 't' AND command LIKE '%UPDATE%'").await, [1, 1, 1, 1]);
    assert_eq!(scene.ask("SELECT away_f(1)").await, [2, 2, 2, 2]);
    // Rows written now reach it.
    scene.run(3, "INSERT INTO final VALUES (7)").await;
    scene.sync("final").await;
    assert_eq!(scene.ask("SELECT count() FROM final").await, [0, 0, 1, 1]);

    let again = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(again.done.is_empty() && again.now.is_level());
    let last = "SELECT JSONExtractRaw(argMax(detail, seq), 'note', 'outstanding') FROM keephouse.migrations \
                WHERE scope = 'away' AND event = 'progress'";
    assert_eq!(scene.ask(last).await[0], "[]", "it is struck off the list");
    scene.file("0003_go_on.sql", "ALTER TABLE t DROP COLUMN n;");
    assert_eq!(scene.apply().await.unwrap(), ["0003_go_on"]);
    scene.end().await;
}

/// A replica that finds its old session still alive in Keeper tries again after a minute.
async fn patient(scene: &Scene) -> CatchUp {
    let options = Options { patience: Duration::from_secs(120), ..scene.options() };
    connect(scene, Arc::new(scene.wire()), options).await
}

/// A server of these tests works on eight statements of the queue at a time. These take twelve seconds, and what
/// comes after them has to wait.
async fn fill_queue(scene: &Scene) {
    for n in 1..=8 {
        let slow = format!(
            "CREATE TABLE slow{n} ON CLUSTER main ENGINE = Memory AS SELECT sleepEachRow(1) AS s FROM numbers(12) \
             SETTINGS max_block_size = 1, distributed_ddl_task_timeout = 0"
        );
        scene.run(1, &slow).await;
    }
}

/// What waits in the queue comes by itself. If a repair did it too, the queue would run into that, or
/// undo what came later.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_repair_waits_for_the_queue() {
    let scene = Scene::alone("queue").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    let away = Away::kill(&scene, &[2]);
    let views: String = (1..=20).map(|n| format!("CREATE VIEW v{n} AS SELECT id FROM t;\n")).collect();
    scene.file("0002_more.sql", &format!("{views}ALTER TABLE plain ADD COLUMN n UInt8;"));
    fill_queue(&scene).await;
    let options = Options { leave_behind: vec!["ch2".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    away.back();
    let outcome = patient(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.done.is_empty() && outcome.now.is_level(), "{outcome:#?}");
    assert_same(&scene).await;
    scene.end().await;
}

/// The host runs its last statement while somebody looks. What it has then belongs to that.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_queue_ends_during_a_look() {
    let scene = Scene::alone("meanwhile").await;
    scene.file("0001_start.sql", "CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    let away = Away::kill(&scene, &[2]);
    scene.file("0002_more.sql", "ALTER TABLE plain ADD COLUMN n UInt8;");
    fill_queue(&scene).await;
    let options = Options { leave_behind: vec!["ch2".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    away.back();
    let gate = Gate::new(&scene, At::Question("distributed_ddl.path"));
    let catch_up = CatchUp::connect(gate.target(&scene), scene.options(), scene.listener()).await.unwrap();
    let set = scene.set();
    let look = tokio::spawn(async move { catch_up.compare(&set).await.unwrap() });
    gate.reached().await;
    let start = Instant::now();
    let has = "SELECT count() FROM system.columns WHERE database = 'meanwhile' AND table = 'plain' AND name = 'n'";
    while scene.ask(has).await[1] != 1 {
        assert!(start.elapsed() < Duration::from_secs(120), "the queue does not go on");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // The statement is over a moment before the queue says so.
    tokio::time::sleep(Duration::from_secs(1)).await;
    gate.open();
    let found = look.await.unwrap();
    assert!(found.is_level(), "{found}");
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_dies_right_before_an_exchange() {
    let scene = Scene::wide("swap").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    // The same definition, so that only the UUIDs tell the two apart.
    scene.file("0002_new.sql", "CREATE TABLE new (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    for host in [1, 3] {
        scene.run(host, "INSERT INTO t VALUES (1, 'old')").await;
        scene.run(host, "INSERT INTO new VALUES (1, 'new')").await;
    }
    scene.sync("t").await;
    scene.sync("new").await;
    scene.file("0003_swap.sql", "EXCHANGE TABLES t AND new;");
    let gate = Gate::new(&scene, At::To("ch4", "EXCHANGE TABLES"));
    let options = Options { patience: Duration::from_secs(8), ..scene.options() };
    let engine = scene.engine_with(gate.target(&scene), options).await;
    let set = scene.set();
    let run = tokio::spawn(async move { engine.apply(&set, &Request::default(), None).await });
    gate.reached().await;
    let away = Away::kill(&scene, &[4]);
    gate.open();
    run.await.unwrap().unwrap_err();
    away.back();
    assert_eq!(scene.ask("SELECT s FROM t").await, ["new", "new", "new", "old"], "the test does what it should");

    let found = compare(&scene).await;
    assert_eq!(gaps(&found, "ch4:9000").into_values().collect::<Vec<_>>(), [(What::Moved, true)]);
    assert_eq!(found.gaps.len(), 1);
    let outcome = catch_up(&scene).await.repair(&scene.set(), Some(&found)).await.unwrap();
    assert!(outcome.now.is_level(), "{}", outcome.now);
    assert_eq!(outcome.done.len(), 1, "{outcome:?}");
    assert_eq!(scene.ask("SELECT s FROM t").await, ["new", "new", "new", "new"]);
    assert_eq!(scene.ask("SELECT s FROM new").await, ["old", "old", "old", "old"]);
    // The run that stopped finds its work done.
    assert_eq!(scene.apply().await.unwrap(), ["0003_swap"]);
    assert_eq!(scene.ask("SELECT s FROM t").await, ["new", "new", "new", "new"]);
    assert_eq!(scene.ran("EXCHANGE TABLES").await, 4);
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_new_machine_under_the_old_name_gets_everything() {
    let scene = Scene::wide("anew").await;
    scene.file("0001_start.sql", START);
    scene.file("0002_more.sql", "CREATE FUNCTION anew_f AS (x) -> x + 1;\nSYSTEM RELOAD DICTIONARIES;");
    scene.apply().await.unwrap();
    for host in 1..=4 {
        scene.run(host, "INSERT INTO plain VALUES (5)").await;
    }
    scene.run(3, "INSERT INTO t VALUES (3, 'c')").await;
    scene.sync("t").await;
    replace(&scene, 4, "ch4");
    user(&scene, 4).await;

    // Its user cannot even ask it anything: the database of the user is not there.
    let found = compare(&scene).await;
    assert!(found.repairs().count() >= 8);
    assert!(found.gaps.iter().all(|gap| gap.host == "ch4:9000" && gap.cause == Cause::Replaced), "{found:#?}");

    let outcome = catch_up(&scene).await.repair(&scene.set(), Some(&found)).await.unwrap();
    assert_eq!(done_on(&outcome), ["ch4:9000"]);
    assert!(outcome.now.outstanding.is_empty(), "{}", outcome.now);
    let left = gaps(&outcome.now, "ch4:9000");
    assert_eq!(left["plain"], (What::Rows, false), "its rows are gone, and that is said");
    assert!(left.values().all(|(what, repairs)| !repairs && [What::Rows, What::Unseen].contains(what)), "{left:?}");
    assert_same(&scene).await;
    scene.sync("t").await;
    scene.sync("mv").await;
    assert_eq!(scene.ask("SELECT count() FROM t").await, [0, 0, 1, 1]);
    assert_eq!(scene.ask("SELECT count() FROM mv").await, [0, 0, 1, 1]);
    assert_eq!(scene.ask("SELECT anew_f(1)").await, [2, 2, 2, 2]);
    // Two replicas, and no trace of a third.
    assert_eq!(
        scene.ask("SELECT toUInt32(total_replicas) FROM system.replicas WHERE database = 'anew' AND table = 't'").await,
        [2, 2, 2, 2]
    );
    // It has the ledger again, so migrations go on.
    scene.file("0003_go_on.sql", "ALTER TABLE t ADD COLUMN n UInt8;");
    assert_eq!(scene.apply().await.unwrap(), ["0003_go_on"]);
    // The last record has reached two hosts by now, and may still be on its way to the others. Merges do not
    // matter, and 26.12 holds them back for a minute on a host that was started again.
    for host in 1..=4 {
        scene.run(host, "SYSTEM SYNC REPLICA keephouse.migrations LIGHTWEIGHT").await;
    }
    let records = "SELECT count() FROM keephouse.migrations WHERE scope = 'anew'";
    let records = scene.ask(records).await;
    assert!(records.iter().all(|n| *n == records[0]), "{records:?}");
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn what_people_changed_is_explained_and_left_alone() {
    let scene = Scene::wide("hands").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    scene.run(1, "ALTER TABLE t MODIFY SETTING old_parts_lifetime = 7").await;
    scene.run(1, "CREATE TABLE extra (id UInt8) ENGINE = Memory").await;
    scene.run(2, "CREATE OR REPLACE VIEW v AS SELECT id, s FROM t").await;
    scene.run(3, "DROP TABLE plain SYNC").await;
    scene.run(3, "CREATE TABLE plain (id UInt64, mine String) ENGINE = MergeTree ORDER BY id").await;
    scene.run(3, "ALTER TABLE old ADD COLUMN mine String").await;
    scene.run(4, "RENAME TABLE stage TO my_stage").await;
    scene.run(4, "DROP VIEW v").await;
    for host in 1..=4 {
        scene.run(host, "SYSTEM FLUSH LOGS query_log").await;
    }
    scene.sync("old").await;
    let schema = "SELECT toString(arraySort(groupArray((name, uuid, create_table_query)))) FROM system.tables \
                  WHERE database = currentDatabase()";
    let before = scene.ask(schema).await;

    let found = compare(&scene).await;
    let expect = |list: &[(&str, What, bool)]| -> BTreeMap<String, (What, bool)> {
        list.iter().map(|(name, what, repairs)| ((*name).to_owned(), (*what, *repairs))).collect()
    };
    assert_eq!(gaps(&found, "ch1:9000"), expect(&[("t", What::Differs, false), ("extra", What::Unmanaged, false)]));
    assert_eq!(gaps(&found, "ch2:9000"), expect(&[("v", What::Differs, false)]));
    // An ALTER on one replica changes the other.
    assert_eq!(gaps(&found, "ch3:9000"), expect(&[("plain", What::Differs, false), ("old", What::Differs, false)]));
    assert_eq!(
        gaps(&found, "ch4:9000"),
        expect(&[
            ("old", What::Differs, false),
            ("stage", What::Moved, false),
            ("my_stage", What::Unmanaged, false),
            ("v", What::Missing, true)
        ])
    );
    for gap in &found.gaps {
        let source = if gap.object == "hands.old" { "ch3:9000" } else { &gap.host };
        assert!(
            matches!(&gap.cause, Cause::ByHand { host, user, .. } if host == source && user == "hands"),
            "{gap:#?}"
        );
    }

    let outcome = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert_eq!(outcome.done.len(), 1, "{outcome:#?}");
    assert_eq!(done_on(&outcome), ["ch4:9000"]);
    assert_eq!(scene.ask(schema).await[..3], before[..3], "hosts that are ahead stay as they are");
    assert_eq!(
        scene.ask("SELECT count() FROM system.tables WHERE database = 'hands' AND name = 'my_stage'").await[3],
        1
    );
    // And the other way round, with the statement from the comparison.
    let advice_for = |object: &str| {
        let gap = found.gaps.iter().find(|gap| gap.object == object).unwrap();
        let Remedy::Person { advice } = &gap.remedy else { panic!("{gap:?}") };
        advice.clone()
    };
    for (object, statement) in [
        ("hands.t", "ALTER TABLE `hands`.`t` RESET SETTING old_parts_lifetime"),
        ("hands.v", "CREATE OR REPLACE VIEW hands.v"),
        ("hands.stage", "RENAME TABLE `hands`.`my_stage` TO `hands`.`stage`"),
    ] {
        assert!(advice_for(object).contains(statement), "{}", advice_for(object));
    }
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_shard_that_was_away_as_a_whole() {
    let scene = Scene::wide("shard").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    scene.run(3, "INSERT INTO t VALUES (3, 'c')").await;
    scene.sync("t").await;
    let away = Away::kill(&scene, &[3, 4]);
    scene.file(
        "0002_more.sql",
        "ALTER TABLE t ADD COLUMN n UInt8 DEFAULT 7;
         ALTER TABLE t DROP COLUMN s;
         CREATE TABLE u (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;",
    );
    let options = Options { leave_behind: vec!["ch3".into(), "ch4".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    expire_queue(&scene);
    away.back();

    let found = compare(&scene).await;
    assert_eq!(gaps(&found, "ch3:9000"), gaps_of(&[("t", What::Differs, true), ("u", What::Missing, true)]));
    // It gets the column from ch3.
    assert_eq!(gaps(&found, "ch4:9000"), gaps_of(&[("t", What::Differs, false), ("u", What::Missing, true)]));
    let outcome = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.now.is_level(), "{}", outcome.now);
    assert_same(&scene).await;
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT toString((count(), sum(n))) FROM t").await, ["(0,0)", "(0,0)", "(1,7)", "(1,7)"]);
    // The shards still have rows of their own.
    scene.run(1, "INSERT INTO u VALUES (1)").await;
    scene.sync("u").await;
    assert_eq!(scene.ask("SELECT count() FROM u").await, [1, 1, 0, 0]);
    scene.end().await;
}

/// A repair that dies at any of its statements is finished by the next one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_repair_may_die_anywhere() {
    let scenes = [("dies_before", When::Before), ("dies_during", When::During), ("dies_after", When::After)];
    let died: usize = join_all(scenes.map(|(name, when)| die_in(name, when))).await.into_iter().sum();
    assert!(died >= 15, "{died}");
}

async fn die_in(name: &str, when: When) -> usize {
    let scene = Scene::new(name).await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    scene.run(1, "INSERT INTO t VALUES (1, 'a')").await;
    let mut died = 0;
    for at in 1.. {
        for table in ["v", "mv", "t", "stage"] {
            scene.run(2, &format!("DROP TABLE IF EXISTS {table} SYNC")).await;
        }
        let wire = Arc::new(Wire { crash: Some(Crash::At(when, at)), ..scene.wire() });
        let first = connect(&scene, wire.clone(), scene.options()).await;
        let set = scene.set();
        let ended = tokio::select! {
            done = first.repair(&set, None) => { assert!(done.unwrap().now.is_level()); true }
            () = wire.crashed.notified() => false,
        };
        let outcome = catch_up(&scene).await.repair(&set, None).await.unwrap();
        assert!(outcome.now.is_level(), "{when:?} {at}: {}", outcome.now);
        assert_same(&scene).await;
        scene.sync("t").await;
        assert_eq!(scene.ask("SELECT count() FROM t").await, [1, 1], "{when:?} {at}");
        if ended {
            break;
        }
        died += 1;
    }
    scene.end().await;
    died
}

struct Quiet;

impl EventSink for Quiet {
    fn emit(&self, _event: keephouse_core::event::Event) {}
}

/// `kh` repairs through the executor that all its operations share.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn as_an_operation_of_kh() {
    let scene = Scene::new("kh_repair").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    scene.run(1, "DROP VIEW v").await;
    scene.run(2, "DROP TABLE mv SYNC").await;
    let set = Arc::new(scene.set());
    let catch_up = Arc::new(catch_up(&scene).await);
    let shown = catch_up.compare(&set).await.unwrap();
    // This was not shown, so nobody agreed to it.
    scene.run(2, "DROP TABLE stage SYNC").await;
    let operation = catch_up.clone().operation(set.clone(), &shown);
    let ids: Vec<&str> = operation.plan.steps.iter().map(|step| step.id()).collect();
    assert_eq!(ids, ["catch-up:ch1:9000", "catch-up:ch2:9000", "outstanding"]);
    assert_eq!(operation.plan.steps[0].danger(), Danger::Reversible);
    assert_eq!(operation.plan.steps[1].title(), "bring ch2:9000 up to date: kh_repair.mv");
    let sim = SimCluster::shape(1, 1).build();
    let cx = OpCx { lease: operation.lease.clone(), events: Arc::new(Quiet), ..sim.op_cx() };
    operation.plan.execute(&cx).await.unwrap();
    operation.lease.release().await.unwrap();
    let now = catch_up.compare(&set).await.unwrap();
    assert_eq!(now.gaps.iter().map(|gap| gap.object.as_str()).collect::<Vec<_>>(), ["kh_repair.stage"], "{now}");
    let status = scene.engine().await.status(&set).await.unwrap();
    assert_eq!(status.holder, None);
    let again = catch_up.clone().operation(set.clone(), &now);
    let cx = OpCx { lease: again.lease.clone(), events: Arc::new(Quiet), ..sim.op_cx() };
    again.plan.execute(&cx).await.unwrap();
    again.lease.release().await.unwrap();
    let found = catch_up.compare(&set).await.unwrap();
    assert!(found.is_level(), "{found}");
    scene.end().await;
}

/// The host that a shard's change of rows goes to dies before it gets it. Its replica cannot have it
/// either, and nobody may run it twice.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_dies_right_before_a_mutation() {
    let scene = Scene::wide("mutation").await;
    scene.file("0001_start.sql", "CREATE TABLE t (id UInt64, n UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;");
    scene.apply().await.unwrap();
    for host in [1, 3] {
        scene.run(host, "INSERT INTO t VALUES (1, 1)").await;
    }
    scene.sync("t").await;
    scene.file("0002_change.sql", "ALTER TABLE t UPDATE n = n + 1 WHERE 1;\nCREATE VIEW v AS SELECT n FROM t;");
    let gate = Gate::new(&scene, At::To("ch3", "UPDATE n = n + 1"));
    let options = Options { patience: Duration::from_secs(8), ..scene.options() };
    let engine = scene.engine_with(gate.target(&scene), options).await;
    let set = scene.set();
    let run = tokio::spawn(async move { engine.apply(&set, &Request::default(), None).await });
    gate.reached().await;
    let away = Away::kill(&scene, &[3]);
    gate.open();
    run.await.unwrap().unwrap_err();
    away.back();

    // The migration is not over, so this is not for a repair.
    let outcome = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.done.is_empty(), "{outcome:?}");
    assert_eq!(scene.ask("SELECT n FROM t").await, [2, 2, 1, 1]);
    // Nobody knows whether ch3 got it, so nobody sends it again. A person can see that it did not.
    let error = scene.apply().await.unwrap_err();
    assert!(error.to_string().contains("outcome-unknown"), "{error}");
    scene.run(3, "ALTER TABLE t UPDATE n = n + 1 WHERE 1").await;
    scene.sync("t").await;
    scene.engine().await.settle(&scene.set(), "0002_change", Some(1), Ruling::Done).await.unwrap();
    assert_eq!(scene.apply().await.unwrap(), ["0002_change"]);
    assert_eq!(scene.ask("SELECT n FROM t").await, [2, 2, 2, 2]);
    assert!(compare(&scene).await.is_level());
    let outcome = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.done.is_empty() && outcome.now.is_level(), "{outcome:?}");
    assert_eq!(scene.ask("SELECT n FROM t").await, [2, 2, 2, 2]);
    scene.end().await;
}

/// The database itself brings a host up to date. A repair waits for that.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn in_a_replicated_database() {
    let scene = Scene::replicated("replica_db", &[1, 2]).await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    scene.run(1, "INSERT INTO t VALUES (1, 'a')").await;
    let away = Away::kill(&scene, &[2]);
    let views: String = (1..=20).map(|n| format!("CREATE VIEW v{n} AS SELECT id FROM t;\n")).collect();
    scene.file("0002_more.sql", &format!("{views}ALTER TABLE t ADD COLUMN n UInt8;\nDROP TABLE old;"));
    let options = Options { leave_behind: vec!["ch2".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    away.back();
    let outcome = patient(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.done.is_empty() && outcome.now.is_level(), "{outcome:#?}");
    assert_same(&scene).await;

    replace(&scene, 2, "ch2");
    user(&scene, 2).await;
    let outcome = catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.done.is_empty(), "{outcome:?}");
    let gap = outcome.now.gaps.iter().find(|gap| gap.object == "replica_db").unwrap();
    let Remedy::Person { advice } = &gap.remedy else { panic!("{gap:?}") };
    // What it says is what works. The old session has to end before.
    tokio::time::sleep(Duration::from_secs(15)).await;
    let advice = advice.replace("<shard>", "01").replace("<replica>", "r2");
    let (_, advice) = advice.split_once("with the macros of ch2:9000: ").unwrap();
    let (on_1, on_2) = advice.split_once(". Then on ch2:9000: ").unwrap();
    for statement in on_1.split("; ") {
        scene.root(1, statement).await;
    }
    scene.root(2, on_2).await;
    let outcome = patient(&scene).await.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.now.outstanding.is_empty() && outcome.now.repairs().count() == 0, "{}", outcome.now);
    assert_same(&scene).await;
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT count() FROM t").await, [1, 1]);
    scene.file("0003_go_on.sql", "ALTER TABLE t DROP COLUMN n;");
    assert_eq!(scene.apply().await.unwrap(), ["0003_go_on"]);
    scene.end().await;
}
