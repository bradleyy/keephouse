//! A program that dies at any point, or sleeps through its lease, does no harm.
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{Crash, Deaths, Nap, Scene, When, Wire};
use futures_util::future::join_all;
use keephouse_core::{Error, Result};
use keephouse_migrate::{Direction, Engine, Goal, Options, Request};
use serde_json::json;

const UP: &str = "\
CREATE TABLE a (id UInt64, n UInt64, gone UInt8) ENGINE = ReplicatedMergeTree ORDER BY id;
INSERT INTO a SELECT number, number, 0 FROM numbers(10);
ALTER TABLE a UPDATE n = n + 1 WHERE id < 5;
CREATE TABLE b (id UInt64, extra String) ENGINE = ReplicatedMergeTree ORDER BY id;
EXCHANGE TABLES a AND b;
RENAME TABLE b TO c;
ALTER TABLE c ADD COLUMN extra String DEFAULT 'x', DROP COLUMN gone;
ALTER TABLE c MODIFY COLUMN n Int64;
DELETE FROM c WHERE id = 9;
CREATE OR REPLACE VIEW v AS SELECT sum(n) AS s FROM c;
ALTER TABLE c MODIFY SETTING merge_with_ttl_timeout = 1000;
";
const DOWN: &str = "\
-- down
DROP VIEW v;
EXCHANGE TABLES a AND c;
ALTER TABLE a UPDATE n = n + 1 WHERE 1;
RENAME TABLE a TO z;
DROP TABLE c SYNC;
";

async fn is_up(scene: &Scene) {
    scene.same_everywhere("c").await;
    scene.sync("c").await;
    // 1 to 5, and 5 to 8 unchanged.
    let rows = scene.ask("SELECT toString((count(), sum(n), any(toTypeName(n)), any(extra))) FROM c").await;
    assert_eq!(rows, vec![json!("(9,41,'Int64','x')"); 2]);
    assert_eq!(
        scene
            .ask("SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'a' AND position = 2")
            .await,
        vec![json!("extra"); 2]
    );
}

async fn is_down(scene: &Scene) {
    scene.sync("z").await;
    assert_eq!(scene.ask("SELECT toString((count(), sum(n))) FROM z").await, vec![json!("(9,50)"); 2]);
    let names = "SELECT toString(groupArray(name)) FROM (SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name)";
    assert_eq!(scene.ask(names).await, vec![json!("['z']"); 2]);
}

/// Die once at every change on the way up, and then on the way down. Each time another run goes on.
async fn die_everywhere(when: When, replicated: bool) {
    const PARTS: u64 = 6;
    let scenes = (0..PARTS).map(|part| async move {
        let name = format!("crash_{when:?}_{part}_{replicated}");
        let scene = match part % 2 {
            _ if replicated => Scene::replicated_in_main(&name).await,
            0 => Scene::new(&name).await,
            _ => Scene::other(&name).await,
        };
        scene.file("0001_all.sql", &format!("{UP}{DOWN}"));
        let mut died_at = BTreeSet::new();
        for goal in [Goal::Latest, Goal::Revert("0001_all".into())] {
            let way = goal.direction();
            let deaths = Arc::new(Deaths { when, parts: PARTS, part, way, died_at: Mutex::default() });
            let request = Request { goal, ..Request::default() };
            while scene.crash(&request, Crash::Each(deaths.clone())).await.is_some() {}
            match way {
                Direction::Up => is_up(&scene).await,
                Direction::Down => is_down(&scene).await,
            }
            died_at.append(&mut deaths.died_at.lock().unwrap());
        }
        scene.end().await;
        died_at
    });
    let died_at: BTreeSet<String> = join_all(scenes).await.into_iter().flatten().collect();
    for way in ["Up", "Down"] {
        let steps = if way == "Up" { 11 } else { 5 };
        let count = |what: &str| died_at.iter().filter(|d| d.starts_with(&format!("{way}: {what}"))).count();
        let records = ["locked", "intent", "done", "released"].map(count);
        assert_eq!(records, [1, steps, steps, 1], "{died_at:#?}");
        // The first run also makes the ledger.
        let is_of_a_step = |d: &&String| !["SYSTEM FLUSH LOGS", "IF NOT EXISTS"].iter().any(|text| d.contains(text));
        let of_this_way = died_at.iter().filter(|d| d.starts_with(way)).filter(is_of_a_step);
        let statements: BTreeSet<&str> = of_this_way.filter_map(|d| Some(d.rsplit_once(" on ch")?.0)).collect();
        assert_eq!(statements.len(), steps, "one for each step: {died_at:#?}");
        assert_eq!(count(if way == "Up" { "applied" } else { "reverted" }), 1, "{died_at:#?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn dying_before_a_change() {
    die_everywhere(When::Before, false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn dying_during_a_change() {
    die_everywhere(When::During, false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn dying_after_a_change() {
    die_everywhere(When::After, false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn dying_in_a_replicated_database() {
    let all = [When::Before, When::During, When::After].map(|when| die_everywhere(when, true));
    join_all(all).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn two_runners_at_once() {
    let scene = Scene::new("two").await;
    scene.file("0001_all.sql", UP);
    let set = scene.set();
    let (one, two) = (scene.engine().await, scene.engine().await);
    let latest = Request::default();
    let (one, two) = tokio::join!(one.apply(&set, &latest, None), two.apply(&set, &latest, None));
    let mut done = [one.unwrap().len(), two.unwrap().len()];
    done.sort_unstable();
    assert_eq!(done, [0, 1]);
    is_up(&scene).await;

    // One that does not want to wait gives up instead.
    scene.file("0002_slow.sql", "INSERT INTO c (id, n) SELECT number, sleepEachRow(1) FROM numbers(6) SETTINGS max_block_size = 1, function_sleep_max_microseconds_per_block = 0;");
    let set = scene.set();
    let (slow, hasty) = (scene.engine().await, Options { wait_for_lock: Duration::ZERO, ..scene.options() });
    let hasty = scene.engine_with(scene.target(Arc::new(scene.wire())), hasty).await;
    let (slow, hasty) = tokio::join!(slow.apply(&set, &latest, None), async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        hasty.apply(&set, &latest, None).await
    });
    assert_eq!(slow.unwrap(), ["0002_slow"]);
    assert!(matches!(hasty, Err(Error::Locked(_))), "{hasty:?}");
}

/// Freezes one run at this point, lets another do all the work, and returns what the first one says.
async fn oversleep(scene: &Scene, nap: Nap) -> Result<Vec<String>> {
    let set = scene.set();
    let wire = Arc::new(Wire { freeze: Some((nap, Duration::from_secs(50))), ..scene.wire() });
    let (target, options, listener) = (scene.target(wire.clone()), scene.options(), scene.listener());
    let sleeper = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let engine = Engine::connect(target, options, listener).await.unwrap();
            engine.apply(&set, &Request::default(), None).await
        })
    });
    while !wire.frozen.load(Ordering::SeqCst) {
        assert!(!sleeper.is_finished(), "{nap:?}: it never slept");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(scene.apply().await.unwrap(), ["0001_all"]);
    tokio::task::spawn_blocking(|| sleeper.join().unwrap()).await.unwrap()
}

/// A run that slept through its lease finds that another one took over, and changes nothing more.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_sleeper_does_nothing_when_it_wakes() {
    let runs = [2, 20, 45, 47, 49, 51, 53, 70].map(|at| async move {
        let scene = Scene::new(&format!("sleeper_{at}")).await;
        scene.file("0001_all.sql", UP);
        let slept = oversleep(&scene, Nap::Question(at)).await;
        let harmless = match &slept {
            // It does not wait for long to hear that somebody else has the lock.
            Err(Error::Locked(_) | Error::Halted { .. }) => true,
            // It slept while it was asking a host, before its first step.
            Err(Error::Refused(refusals)) => refusals.iter().all(|r| r.rule == "host-down"),
            // It slept while it took the lock, and found nothing left to do.
            Ok(applied) => applied.is_empty(),
            Err(_) => false,
        };
        assert!(harmless, "{at}: {slept:?}");
        is_up(&scene).await;
        assert_eq!(scene.ran("EXCHANGE").await, 2, "one on each host");
    });
    let announced = async {
        let scene = Scene::other("sleeper_step").await;
        scene.file(
            "0001_all.sql",
            "CREATE TABLE t (n UInt64) ENGINE = ReplicatedMergeTree ORDER BY ();
             INSERT INTO t VALUES (0);
             ALTER TABLE t UPDATE n = n + 1 WHERE 1;",
        );
        let slept = oversleep(&scene, Nap::Step(3)).await;
        assert!(matches!(slept, Err(Error::Locked(_) | Error::Halted { .. })), "{slept:?}");
        scene.sync("t").await;
        assert_eq!(scene.ran("ALTER TABLE t UPDATE").await, 1);
        assert_eq!(scene.ask("SELECT n FROM t").await, [1, 1]);
    };
    tokio::join!(join_all(runs), announced);
}
