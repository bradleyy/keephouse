//! The lock while servers hang or are down, and next to an operation on the nodes.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use common::{Nap, Scene, Wire, docker, node};
use keephouse_core::Error;
use keephouse_migrate::report::Event;
use keephouse_migrate::{Direction, Options, Request, at_work};

const TABLE: &str = "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\n";

/// The server that took the last statement accepts connections and says nothing. The others are well.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn one_server_that_hangs_does_not_cost_the_lock() {
    let scene = Scene::alone("hangs").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    for number in [2, 1] {
        let options = Options { lease: Duration::from_secs(24), ..scene.options() };
        let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
        let held = engine.hold(Some(Direction::Up)).await.unwrap();
        let container = scene.servers().container(number);
        docker(&["pause", &container]);
        let work = async {
            // Whoever wants to work on the nodes hears of it from the other server.
            let (wire, nodes) = (scene.wire(), [node("ch1"), node("ch2")]);
            let (who, ()) = tokio::join!(at_work(&wire, &nodes), tokio::time::sleep(Duration::from_secs(60)));
            Ok(who)
        };
        let ended = held.during(work).await;
        docker(&["unpause", &container]);
        held.release(&ended).await;
        let Ok(Ok(Some(who))) = &ended else { panic!("ch{number} hangs: {ended:?}") };
        assert!(who.contains("in the database `hangs`"), "{who}");
    }
}

/// The work of an adapter is dropped with the lock. Programs that read the events still hear which step it was.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_step_is_told_when_every_server_hangs() {
    let scene = Scene::alone("all_hang").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    scene.file(
        "0002_slow.sql",
        "INSERT INTO t SELECT number, toString(sleep(2)) FROM numbers(20) SETTINGS max_block_size = 1;",
    );
    let options = Options { lease: Duration::from_secs(12), ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    let held = engine.hold(Some(Direction::Up)).await.unwrap();
    let is_at_it = |event: &Event| matches!(event, Event::StepStarted { id, .. } if id.migration == "0002_slow");
    let containers = [1, 2].map(|number| scene.servers().container(number));
    let (set, latest) = (scene.set(), Request::default());
    let (ended, ()) = tokio::join!(held.during(held.apply(&set, &latest, None)), async {
        scene.until(is_at_it).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        docker(&["pause", &containers[0], &containers[1]]);
    });
    docker(&["unpause", &containers[0], &containers[1]]);
    let Err(error @ Error::Halted { .. }) = ended else { panic!("{ended:?}") };
    assert!(error.to_string().contains("0002_slow"), "{error}");
    let last = scene.events.lock().unwrap().last().cloned();
    let Some(Event::Failed { id: Some(id), exit_code: 75, .. }) = last else { panic!("{last:?}") };
    assert_eq!((id.migration.as_str(), id.step), ("0002_slow", 1));
    // The insert may still have gone on. Whatever became of it, the next run knows what to do.
    scene.apply().await.unwrap();
    scene.sync("t").await;
    assert_eq!(
        scene.ask("SELECT toString((count(), uniqExact(id))) FROM t").await,
        vec![serde_json::json!("(20,20)"); 2]
    );
}

/// Nodes are worked on when some are down, so a server that knows everything has to be enough.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn others_hear_the_truth_while_a_server_is_down() {
    let scene = Scene::alone("half_down").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    let nodes = [node("ch1"), node("ch2")];
    let wire = scene.wire();
    let ask = || at_work(&wire, &nodes);
    for number in [1, 2] {
        scene.servers().kill(number);
        let nobody = ask().await;
        let engine = scene.engine_with(
            scene.target(Arc::new(scene.wire())),
            Options { leave_behind: vec![format!("ch{number}")], ..scene.options() },
        );
        let held = engine.await.hold(None).await.unwrap();
        let work = async {
            let who = ask().await;
            Ok(who)
        };
        let who = held.during(work).await;
        held.release(&Ok(())).await;
        scene.servers().revive(number);
        assert_eq!(nobody.unwrap(), None, "without ch{number}");
        let who = who.unwrap().unwrap();
        assert!(who.as_ref().is_some_and(|who| who.contains("in the database `half_down`")), "{who:?}");
    }
    // Nobody can say it when none has the ledger that Keeper knows of.
    scene.servers().kill(1);
    let gone = at_work(&scene.wire(), &[node("ch1")]).await;
    scene.servers().revive(1);
    assert!(gone.is_err(), "{gone:?}");
}

/// A laptop sleeps for longer than its lock lasts. A node operation asks meanwhile, hears of nobody and begins. Nothing
/// in the ledger says so.
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs Docker"]
async fn a_run_that_slept_gives_way_to_a_node_operation() {
    let scene = Scene::alone("napping").await;
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    scene.file("0002_t.sql", "ALTER TABLE t ADD COLUMN a UInt8;\nALTER TABLE t ADD COLUMN b UInt8;");
    // The freeze is as long as the other side takes to find out, and longer.
    let freeze = Some((Nap::Question(12), Duration::from_secs(30)));
    let wire = Arc::new(Wire { freeze, ..scene.wire() });
    let (sleeper, asks, scene) = (wire.clone(), scene.wire(), Arc::new(scene));
    let operation = {
        let scene = scene.clone();
        std::thread::spawn(move || {
            let start = Instant::now();
            while !sleeper.frozen.load(Ordering::SeqCst) {
                assert!(start.elapsed() < Duration::from_secs(120), "it never slept");
                std::thread::sleep(Duration::from_millis(20));
            }
            let start = Instant::now();
            scene.lock_nodes(1);
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let who = runtime.block_on(at_work(&asks, &[node("ch1"), node("ch2")]));
            (who, start.elapsed())
        })
    };
    let options = Options { lease: Duration::from_secs(8), ..scene.options() };
    let engine = scene.engine_with(scene.target(wire.clone()), options).await;
    let ended = engine.apply(&scene.set(), &Request::default(), None).await;
    let (who, took) = operation.join().unwrap();
    scene.free_nodes();
    assert_eq!(who.unwrap(), None, "it was asked for {took:?}");
    assert!(took < Duration::from_secs(28), "the program woke up before: {took:?}");
    let Err(Error::Locked(why)) = ended else { panic!("{ended:?}") };
    assert!(why.contains("replace-node ch2 from ops-1 began to work on the nodes"), "{why}");
    let sent = wire.sent.lock().unwrap().iter().filter(|(_, sql)| sql.starts_with("ALTER")).count();
    assert_eq!(sent, 0);
    // The operation is over, and the same command does the rest.
    assert_eq!(scene.apply().await.unwrap(), ["0002_t"]);
}
