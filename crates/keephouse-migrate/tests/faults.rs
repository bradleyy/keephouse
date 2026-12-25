//! Hosts that are down, replies that are lost, mutations that fail, shards, and `Replicated` databases.
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use common::{Scene, Wire, rules};
use keephouse_core::Error;
use keephouse_migrate::cluster::Target;
use keephouse_migrate::report::{Event, How, State, Unchecked};
use keephouse_migrate::{Direction, Goal, Options, Request, Route, Ruling, at_work};
use serde_json::json;

const TABLE: &str = "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\n";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_that_is_down_before() {
    let scene = Scene::alone("down_before").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    scene.file("0002_more.sql", "ALTER TABLE t ADD COLUMN more String;\nCREATE VIEW v AS SELECT more FROM t;");
    scene.servers().kill(2);
    let refused = scene.apply().await;
    let options = Options { leave_behind: vec!["ch2".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    let done = engine.apply(&scene.set(), &Request::default(), None).await;
    let check = engine.check(&scene.set()).await;
    scene.file(
        "0003_swap.sql",
        "CREATE TABLE u AS t ENGINE = ReplicatedMergeTree ORDER BY id;\nEXCHANGE TABLES t AND u;",
    );
    let swap = engine.apply(&scene.set(), &Request::default(), None).await;
    scene.servers().revive(2);

    assert_eq!(rules(refused.unwrap_err()), ["host-down"]);
    assert_eq!(done.unwrap(), ["0002_more"]);
    let unchecked = scene.events.lock().unwrap().iter().any(|event| {
        matches!(event, Event::StepFinished { id, unchecked, .. } if id.step == 2 && *unchecked == ["ch2:9000"])
    });
    assert!(unchecked, "{:#?}", scene.events.lock().unwrap());
    let check = check.unwrap();
    assert_eq!((check.findings.len(), check.unchecked.len()), (0, 1), "{check:#?}");
    // An EXCHANGE on some hosts would leave them with different tables.
    assert!(rules(swap.unwrap_err()).contains(&"host-down".to_owned()));
    std::fs::remove_file(scene.folder.path().join("0003_swap.sql")).unwrap();
    // Later runs go on saying who is not up to date, whatever the queue did meanwhile.
    let engine = scene.engine().await;
    let plan = engine.plan(&scene.set(), &Request::default()).await.unwrap();
    assert!(plan.warnings.iter().any(|w| w.starts_with("ch2:9000: not up to date since")), "{:?}", plan.warnings);
    scene.events.lock().unwrap().clear();
    engine
        .apply(&scene.set(), &Request { goal: Goal::Through("0002_more".into()), ..Request::default() }, None)
        .await
        .unwrap();
    let warned = |event: &Event| matches!(event, Event::Warning { message } if message.starts_with("ch2:9000"));
    assert!(scene.events.lock().unwrap().iter().any(warned));
    let subjects = |unchecked: Vec<Unchecked>| unchecked.into_iter().map(|u| u.subject).collect::<Vec<_>>();
    assert_eq!(subjects(engine.status(&scene.set()).await.unwrap().unchecked), ["ch2:9000"]);
    let catch_up = scene.catch_up().await;
    let outcome = catch_up.repair(&scene.set(), None).await.unwrap();
    assert!(outcome.now.is_level(), "{}", outcome.now);
    scene.same_everywhere("t").await;
    assert_eq!(scene.ask("SELECT count() FROM v").await, [0, 0]);
    let check = engine.check(&scene.set()).await.unwrap();
    assert_eq!((check.findings, check.unchecked), (vec![], vec![]));
    assert_eq!(engine.plan(&scene.set(), &Request::default()).await.unwrap().warnings, [""; 0]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_that_dies_meanwhile() {
    let scene = Scene::alone("down_during").await;
    scene.file("0001_t.sql", &format!("{TABLE}INSERT INTO t SELECT number, '' FROM numbers(1000);"));
    scene.apply().await.unwrap();
    // Slow enough to be cut off: each row sleeps.
    scene.file("0002_slow.sql", "ALTER TABLE t UPDATE s = concat(s, 'x', toString(sleepEachRow(0.003))) WHERE 1;\nINSERT INTO t VALUES (5000, 'y');");
    let set = scene.set();
    let engine = scene.engine().await;
    let request = Request::default();
    let (stopped, ()) = tokio::join!(engine.apply(&set, &request, None), async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        scene.servers().kill(2);
    });
    let again = scene.engine().await.apply(&set, &request, None).await;
    let status = scene.engine().await.status(&set).await;
    scene.servers().revive(2);

    assert_eq!(rules(stopped.unwrap_err()), ["outcome-unknown"]);
    // The step was sent and ch2 is still away, so nothing new may start.
    assert_eq!(rules(again.unwrap_err()), ["host-down"]);
    let status = status.unwrap();
    assert_eq!((status.migrations[1].state, status.unchecked.len()), (State::Partly, 1));
    assert_eq!(scene.apply().await.unwrap(), ["0002_slow"]);
    scene.sync("t").await;
    let sum = "SELECT toString((count(), countIf(s = 'x0'), countIf(s = 'y'))) FROM t";
    assert_eq!(scene.ask(sum).await, vec![json!("(1001,1000,1)"); 2], "{:#?}", scene.events.lock().unwrap());
    assert_eq!(scene.engine().await.check(&set).await.unwrap().findings, []);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_host_that_dies_after() {
    let scene = Scene::alone("down_after").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    // The record of it must not be lost with the host that wrote it.
    for host in [1, 2] {
        scene.servers().kill(host);
        let engine = scene.engine().await;
        let (status, check) = (engine.status(&scene.set()).await, engine.check(&scene.set()).await);
        scene.servers().revive(host);
        assert_eq!(status.unwrap().migrations[0].state, State::Applied);
        let check = check.unwrap();
        assert_eq!((check.findings.len(), check.unchecked[0].subject.clone()), (0, format!("ch{host}:9000")));
    }
}

/// ch1 has a record that never reached ch2, and dies with it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_record_counts_only_when_two_hosts_have_it() {
    let scene = Scene::alone("one_copy").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    scene.file("0002_more.sql", "ALTER TABLE t ADD COLUMN more String;");
    scene.run(2, "SYSTEM STOP FETCHES keephouse.migrations").await;
    let alone = scene.apply().await;
    let columns = "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 't'";
    assert!(matches!(alone, Err(Error::Timeout { .. })), "{alone:?}");
    assert_eq!(scene.ask(columns).await, [2, 2], "it was sent without a safe record");

    scene.servers().kill(1);
    scene.run(2, "SYSTEM START FETCHES keephouse.migrations").await;
    let options = Options { leave_behind: vec!["ch1".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    let done = engine.apply(&scene.set(), &Request::default(), None).await;
    scene.servers().revive(1);
    assert_eq!(done.unwrap(), ["0002_more"]);
    // The lost record is back, and must not count.
    scene.file("0003_v.sql", "CREATE VIEW v AS SELECT more FROM t;");
    assert_eq!(scene.apply().await.unwrap(), ["0003_v"]);
    let status = scene.engine().await.status(&scene.set()).await.unwrap();
    assert!(status.migrations.iter().all(|m| m.state == State::Applied) && status.holder.is_none(), "{status:#?}");
}

/// Each reply is lost once. Whatever has an effect must have it exactly once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn lost_replies() {
    for (name, text) in [
        ("insert", "INSERT INTO t"),
        ("update", "ALTER TABLE t UPDATE"),
        ("exchange", "EXCHANGE"),
        ("record", "INSERT INTO keephouse"),
        ("create", "CREATE TABLE u"),
    ] {
        let scene = Scene::new(&format!("lost_{name}")).await;
        scene.file("0001_all.sql", &format!("{TABLE}INSERT INTO t VALUES (1, 'a');\nALTER TABLE t UPDATE s = concat(s, 'b') WHERE id = 1;\nCREATE TABLE u AS t ENGINE = ReplicatedMergeTree ORDER BY id;\nEXCHANGE TABLES t AND u;"));
        let wire = Wire { lose_reply_of: Some(text.to_owned()).into(), ..scene.wire() };
        let wire = Arc::new(wire);
        let engine = scene.engine_with(scene.target(wire.clone()), scene.options()).await;
        engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
        assert_eq!(*wire.lose_reply_of.lock().unwrap(), None, "the fault did not happen");
        scene.sync("u").await;
        assert_eq!(scene.ask("SELECT toString(groupArray(s)) FROM u").await, vec![json!("['ab']"); 2], "{name}");
        assert_eq!(scene.ask("SELECT count() FROM t").await, [0, 0], "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_failed_mutation_is_explained_and_can_be_settled() {
    let scene = Scene::new("failing").await;
    scene.file("0001_t.sql", &format!("{TABLE}INSERT INTO t VALUES (1, '12'), (2, 'twelve');"));
    scene.apply().await.unwrap();
    scene.file(
        "0002_type.sql",
        "ALTER TABLE t UPDATE s = toString(toUInt64(s) + 1) WHERE 1;\nALTER TABLE t ADD COLUMN n UInt8;",
    );
    let error = scene.apply().await.unwrap_err();
    let text = error.to_string();
    assert_eq!(rules(error), ["mutation-failing"]);
    for part in [
        "mutation 0000000000 of failing.t",
        // Not which value it was: that is a row of the user.
        "all_0_0_0: the server fails on a value with error 6 (CANNOT_PARSE_TEXT)",
        "KILL MUTATION WHERE database = 'failing' AND table = 't' AND mutation_id = '0000000000'",
    ] {
        assert!(text.contains(part), "{text}");
    }
    assert!(!text.contains("twelve"), "{text}");
    assert_eq!(text.matches("CANNOT_PARSE_TEXT").count(), 1, "{text}");
    let status = scene.engine().await.status(&scene.set()).await.unwrap();
    assert!(status.migrations[1].stopped.as_ref().unwrap().unsettled);
    let check = scene.engine().await.check(&scene.set()).await.unwrap();
    let failing = check.findings.iter().find(|f| f.check == "migrations/mutation-failing").unwrap();
    assert!(failing.evidence[0].starts_with("mutation 0000000000: "), "{failing:?}");
    assert!(!format!("{check:?}").contains("twelve"), "{check:?}");
    // Nothing is sent again while it is there.
    assert_eq!(rules(scene.apply().await.unwrap_err()), ["mutation-failing"]);
    assert_eq!(scene.ran("ALTER TABLE t UPDATE").await, 1);

    scene.run(1, "KILL MUTATION WHERE database = 'failing' AND table = 't' AND mutation_id = '0000000000'").await;
    // It ran and is gone. Only a person can say whether that is all right.
    assert_eq!(rules(scene.apply().await.unwrap_err()), ["outcome-unknown"]);
    scene.engine().await.settle(&scene.set(), "0002_type", Some(1), Ruling::NotRun).await.unwrap();
    scene.file(
        "0002_type.sql",
        "ALTER TABLE t UPDATE s = toString(toUInt64OrZero(s) + 1) WHERE 1;\nALTER TABLE t ADD COLUMN n UInt8;",
    );
    assert_eq!(scene.apply().await.unwrap(), ["0002_type"]);
    scene.sync("t").await;
    assert_eq!(
        scene.ask("SELECT toString(groupArray(s)) FROM (SELECT s FROM t ORDER BY id)").await,
        vec![json!("['13','1']"); 2]
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_statement_that_fails_can_be_corrected() {
    let scene = Scene::new("wrong").await;
    scene.file("0001_t.sql", &format!("{TABLE}ALTER TABLE t MODIFY COLUMN nope UInt8;"));
    let error = scene.apply().await.unwrap_err();
    assert!(error.to_string().contains("nope"), "{error}");
    assert_eq!(rules(error), ["statement-failed"]);
    // What is done may not change, and what failed may.
    scene.file(
        "0001_t.sql",
        &format!(
            "{}ALTER TABLE t MODIFY COLUMN s LowCardinality(String);",
            TABLE.replace("s String", "s String, x UInt8")
        ),
    );
    assert_eq!(scene.refusals().await, ["changed-step"]);
    scene.file("0001_t.sql", &format!("-- better\n{TABLE}ALTER TABLE t MODIFY COLUMN s LowCardinality(String);"));
    scene.apply().await.unwrap();
    scene.file("0001_t.sql", &format!("{TABLE}ALTER TABLE t MODIFY COLUMN s String;"));
    assert_eq!(scene.refusals().await, ["changed-file"]);
    scene.engine().await.settle(&scene.set(), "0001_t", None, Ruling::Done).await.unwrap();
    assert_eq!(scene.refusals().await, [""; 0]);
    scene.file("0002_syntax.sql", "CREATE TABLE u (\n  a UInt8,\n  b UInt8 'hunter2' x\n) ENGINE = Memory;\nCREATE TABLE t (a UInt8) ENGINE = Memory;");
    let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
    let text = plan.refusals.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n");
    assert!(
        text.contains("from line 3 on") && text.contains("wrong.t exists already") && !text.contains("hunter2"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn two_shards() {
    let scene = Scene::wide("shards").await;
    scene.file("0001_t.sql", &format!("{TABLE}CREATE TABLE d AS t ENGINE = Distributed(wide, currentDatabase(), t, id);\nINSERT INTO d SELECT number, '' FROM numbers(100) SETTINGS distributed_foreground_insert = 1;\nALTER TABLE t UPDATE s = concat(s, 'x') WHERE 1;"));
    scene.file("0002_t.sql", "TRUNCATE TABLE t;\n-- down\nALTER TABLE t ADD COLUMN x UInt8;");
    let engine = scene.engine().await;
    let plan = engine.plan(&scene.set(), &Request::default()).await.unwrap();
    let hosts = |names: [&str; 2]| Some(Route::Hosts { hosts: names.map(str::to_owned).into() });
    assert_eq!(plan.migrations[0].steps[3].route, hosts(["ch1:9000", "ch3:9000"]));
    let first = Request { goal: Goal::Through("0001_t".into()), ..Request::default() };
    engine.apply(&scene.set(), &first, None).await.unwrap();
    scene.sync("t").await;
    let counts = scene.ask("SELECT count() FROM t WHERE s = 'x'").await;
    assert_eq!((counts[0].clone(), counts[2].clone()), (counts[1].clone(), counts[3].clone()));
    assert_eq!(counts[0].as_u64().unwrap() + counts[2].as_u64().unwrap(), 100);
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT count() FROM t").await, [0, 0, 0, 0]);
    scene.file("0003_one.sql", "INSERT INTO t VALUES (1, 'only on one shard');");
    assert_eq!(scene.refusals().await, ["one-host-only"]);
    let balanced = scene.engine_with(scene.balanced(Arc::new(scene.wire())), scene.options()).await;
    scene.file("0003_one.sql", "ALTER TABLE t UPDATE s = '' WHERE 1;");
    let plan = balanced.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals[0].rule, "needs-every-host");
}

async fn in_a_replicated_database(scene: Scene, hosts: usize) {
    scene.file("0001_t.sql", "CREATE TABLE w (id UInt64) ENGINE = MergeTree ORDER BY nope;");
    assert_eq!(rules(scene.apply().await.unwrap_err()), ["statement-failed"]);
    scene.file("0001_t.sql", "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\nCREATE TABLE u (id UInt64, other String) ENGINE = ReplicatedMergeTree ORDER BY id;\nALTER TABLE t ADD COLUMN n UInt64;\nEXCHANGE TABLES t AND u;\nALTER TABLE u MODIFY COLUMN n UInt32;\nALTER TABLE u MODIFY COMMENT 'x';\nCREATE VIEW v AS SELECT n FROM u;\n-- down\nDROP VIEW v;\nEXCHANGE TABLES t AND u;\nDROP TABLE t SYNC;\nDROP TABLE u SYNC;");
    let engine = scene.engine().await;
    assert_eq!(engine.cluster().hosts().len(), hosts);
    for _ in 0..2 {
        engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
        let columns =
            "SELECT toString(groupArray(name)) FROM system.columns WHERE database = currentDatabase() AND table = 'u'";
        assert_eq!(scene.ask(columns).await, vec![json!("['id','s','n']"); hosts]);
        assert_eq!(
            scene.ask("SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'u'").await,
            vec![json!("x"); hosts]
        );
        engine
            .apply(&scene.set(), &Request { goal: Goal::Revert("0001_t".into()), ..Request::default() }, None)
            .await
            .unwrap();
    }
    scene.file("0002_rows.sql", "ALTER TABLE u UPDATE s = concat(s, 'x') WHERE 1;\nDELETE FROM u WHERE id = 2;");
    let first = Request { goal: Goal::Through("0001_t".into()), ..Request::default() };
    engine.apply(&scene.set(), &first, None).await.unwrap();
    // One host of each shard.
    for host in (1..=hosts).step_by(2) {
        scene.run(host, "INSERT INTO u (id, s) VALUES (1, 'a'), (2, 'b')").await;
    }
    scene.sync("u").await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    scene.sync("u").await;
    assert_eq!(scene.ask("SELECT toString(groupArray(s)) FROM u").await, vec![json!("['ax']"); hosts]);
    // The database leaves the first to us and brings the second to all shards.
    for (name, text) in
        [("0003_part.sql", "ALTER TABLE u DROP PARTITION tuple();"), ("0004_empty.sql", "TRUNCATE TABLE u;")]
    {
        for host in (1..=hosts).step_by(2) {
            scene.run(host, "INSERT INTO u (id, s) VALUES (3, 'c')").await;
        }
        scene.sync("u").await;
        scene.file(name, text);
        engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
        scene.sync("u").await;
        assert_eq!(scene.ask("SELECT count() FROM u").await, vec![json!(0); hosts], "{text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_replicated_database() {
    in_a_replicated_database(Scene::replicated("replicated_one", &[1, 2]).await, 2).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_replicated_database_with_shards() {
    in_a_replicated_database(Scene::replicated("replicated_two", &[1, 2, 3, 4]).await, 4).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_node_operation_goes_first() {
    let scene = Scene::alone("node_lock").await;
    scene.file("0001_t.sql", TABLE);
    scene.lock_nodes(0);
    let engine = scene.engine().await;
    let set = scene.set();
    let request = Request::default();
    let beats = async {
        for beat in 1.. {
            tokio::time::sleep(Duration::from_secs(3)).await;
            tokio::task::block_in_place(|| scene.lock_nodes(beat));
        }
    };
    let refused = tokio::select! {
        refused = engine.apply(&set, &request, None) => refused,
        () = beats => unreachable!(),
    };
    // Nobody beats any more, so after a minute it counts as dead.
    let done = engine.apply(&set, &request, None).await;
    scene.free_nodes();
    let Err(Error::Locked(why)) = refused else { panic!("{refused:?}") };
    assert!(why.contains("replace-node ch2 from ops-1"), "{why}");
    assert_eq!(done.unwrap(), ["0001_t"]);
    assert!(
        scene
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Event::Warning { message } if message.contains("no sign of life")))
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn others_can_see_a_migration_at_work() {
    let scene = Scene::alone("at_work").await;
    let target = scene.target(Arc::new(scene.wire()));
    let ask = async || at_work(target.sql.as_ref(), &target.nodes).await.unwrap();
    let holder = async || {
        let holder = scene.engine().await.status(&scene.set()).await.unwrap().holder;
        holder.map(|holder| (holder.direction, holder.is_alive))
    };
    assert_eq!(ask().await, None);
    scene.file("0001_t.sql", &format!("{TABLE}INSERT INTO t SELECT number, toString(sleepEachRow(1)) FROM numbers(12) SETTINGS max_block_size = 1, function_sleep_max_microseconds_per_block = 0;"));
    // From here on the run has the lock, however long it took to get there.
    let inserts = |e: &Event| matches!(e, Event::StepStarted { id, .. } if id.step == 2);
    let (done, (seen, holds)) = tokio::join!(scene.apply(), async {
        scene.until(inserts).await;
        (ask().await, holder().await)
    });
    done.unwrap();
    assert_eq!((holds, holder().await), (Some((Some(Direction::Up), true)), None));
    assert!(seen.unwrap().contains(", in the database `at_work`"));
    assert_eq!(ask().await, None);
    // One that died looks alive only until its lease runs out.
    scene.file("0002_t.sql", "ALTER TABLE t ADD COLUMN x UInt8;");
    scene.die_at(common::When::After, "ALTER TABLE").await;
    assert_eq!(ask().await, None);
    assert_eq!(holder().await, Some((Some(Direction::Up), false)));
    // What it left half way does not look better without its file.
    std::fs::remove_file(scene.folder.path().join("0002_t.sql")).unwrap();
    let status = scene.engine().await.status(&scene.set()).await.unwrap();
    let states: Vec<_> = status.migrations.iter().map(|m| (m.id.as_str(), m.state)).collect();
    assert_eq!(states, [("0001_t", State::Applied), ("0002_t", State::Partly)]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn probes_and_marks_decide_about_raw_statements() {
    let scene = Scene::new("probes").await;
    scene.file("0001_t.sql", &format!("{TABLE}-- probe: SELECT count() = 2 FROM {{database:Identifier}}.t\nINSERT INTO t VALUES (1, 'a'), (2, 'b');"));
    let wire = Arc::new(Wire { lose_reply_of: Some("INSERT INTO t".to_owned()).into(), ..scene.wire() });
    for target in [scene.target(wire.clone()), scene.balanced(wire.clone())] {
        *wire.lose_reply_of.lock().unwrap() = Some("INSERT INTO t".into());
        let engine = scene.engine_with(target, scene.options()).await;
        engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
        assert!(scene.events.lock().unwrap().iter().any(|e| matches!(e, Event::StepFinished { how: How::Probe, .. })));
        scene.events.lock().unwrap().clear();
        scene.run(1, "DROP TABLE t ON CLUSTER main SYNC").await;
        engine.forget().await.unwrap();
    }
    // The server says yes and the probe says no: that is not done.
    scene.file(
        "0001_t.sql",
        &format!("{TABLE}-- probe: SELECT count() = 3 FROM t\nINSERT INTO t VALUES (1, 'a'), (2, 'b');"),
    );
    assert_eq!(rules(scene.apply().await.unwrap_err()), ["outcome-unknown"]);
    scene.engine().await.settle(&scene.set(), "0001_t", Some(2), Ruling::Done).await.unwrap();
    assert_eq!(scene.apply().await.unwrap(), ["0001_t"]);
    assert_eq!(scene.ran("INSERT INTO t").await, 3);
}

/// What `kh migrate check` is for: somebody changed a server behind the ledger's back.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn check_finds_what_differs() {
    // Alone, because a host is not compared while the queue holds a statement for it, also one of another test.
    let scene = Scene::alone("differs").await;
    scene.file("0001_t.sql", &format!("{TABLE}CREATE VIEW v AS SELECT id FROM t;\nCREATE VIEW w AS SELECT id FROM t;"));
    scene.apply().await.unwrap();
    let engine = scene.engine().await;
    assert_eq!(engine.check(&scene.set()).await.unwrap().findings, []);
    scene.run(2, "DROP VIEW v").await;
    scene.run(1, "CREATE OR REPLACE VIEW w AS SELECT 1 AS id").await;
    scene.run(2, "DROP TABLE t SYNC").await;
    scene
        .run(
            2,
            "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree('/elsewhere', '{replica}') ORDER BY id",
        )
        .await;
    // The query log says who changed what by hand. Without its last seconds nobody could tell which of the two is wrong.
    for host in [1, 2] {
        scene.run(host, "SYSTEM FLUSH LOGS").await;
    }
    let checks = async |engine: &keephouse_migrate::Engine| {
        let report = engine.check(&scene.set()).await.unwrap();
        assert_eq!(report.unchecked, []);
        let mut checks: Vec<String> =
            report.findings.into_iter().map(|f| format!("{} {}", f.check, f.subject)).collect();
        checks.sort();
        checks
    };
    assert_eq!(
        checks(&engine).await,
        [
            "migrations/host-differs differs.w on ch1:9000",
            "migrations/host-lacks-object differs.v on ch2:9000",
            // Without the path, both have the same definition of t.
            "migrations/split-replica differs.t on ch2:9000"
        ]
    );
    // With one address for both hosts nobody can ask each of them why.
    let balanced = scene.engine_with(scene.balanced(Arc::new(scene.wire())), scene.options()).await;
    assert_eq!(
        checks(&balanced).await,
        [
            "migrations/definition-differs differs.t",
            "migrations/definition-differs differs.w",
            "migrations/object-missing differs.v",
            "migrations/split-replica differs.t"
        ]
    );
    scene.file("0002_v.sql", "CREATE VIEW v AS SELECT 1;");
    assert_eq!(scene.refusals().await, ["hosts-differ"]);
}

/// Runs with a user that has nothing but the grants in the documentation and its own database.
/// The hosts differ, and nobody may look. That is not the same as being alike.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn check_names_the_hosts_that_it_could_not_look_at() {
    let scene = Scene::new("no_right").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    scene.root(2, "DROP TABLE no_right.t SYNC").await;
    let ask = async |target: Target| {
        scene.events.lock().unwrap().clear();
        let check = scene.engine_with(target, scene.options()).await.check(&scene.set()).await.unwrap();
        let hosts: BTreeSet<String> = check.unchecked.into_iter().map(|u| u.subject).collect();
        let warned =
            |e: &Event| matches!(e, Event::Warning { message } if message.contains("an address for every host"));
        (check.findings.len(), hosts, scene.events.lock().unwrap().iter().any(warned))
    };
    let (all, one) = (|| scene.target(Arc::new(scene.wire())), || scene.balanced(Arc::new(scene.wire())));
    assert_eq!(ask(all()).await, (1, BTreeSet::new(), false));
    // It says that it looks for less.
    assert_eq!(ask(one()).await, (1, BTreeSet::new(), true));
    for host in [1, 2] {
        scene.root(host, "REVOKE SELECT ON system.mutations FROM no_right").await;
    }
    for target in [all(), one()] {
        let (_, hosts, _) = ask(target).await;
        assert!(hosts.contains("ch1:9000") && hosts.contains("ch2:9000"), "{hosts:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_documented_grants_are_enough() {
    let grants = common::docs::documented_grants("### Rights", "granted");
    let scene = Scene::new("granted").await;
    for host in [1, 2] {
        scene.root(host, "REVOKE ALL ON *.* FROM granted").await;
        scene.root(host, "GRANT CREATE, DROP, ALTER, SELECT, INSERT, TRUNCATE, OPTIMIZE ON granted.* TO granted").await;
        for grant in &grants {
            scene.root(host, grant).await;
        }
    }
    scene.file(
        "0001_t.sql",
        &format!(
            "{TABLE}INSERT INTO t VALUES (1, 'a');\nALTER TABLE t UPDATE s = 'b' WHERE 1;\n-- down\nDROP TABLE t SYNC;"
        ),
    );
    let back = Request { goal: Goal::Revert("0001_t".into()), ..Request::default() };
    let wire = Arc::new(scene.wire());
    for target in [scene.target(wire.clone()), scene.balanced(wire.clone())] {
        // The query log is read when a reply is lost.
        *wire.lose_reply_of.lock().unwrap() = Some("INSERT INTO t".into());
        let engine = scene.engine_with(target, scene.options()).await;
        engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
        assert!(scene.events.lock().unwrap().iter().any(|e| matches!(e, Event::StepFinished { how: How::Log, .. })));
        assert_eq!(engine.check(&scene.set()).await.unwrap().findings, []);
        engine.apply(&scene.set(), &back, None).await.unwrap();
        scene.events.lock().unwrap().clear();
    }
}
