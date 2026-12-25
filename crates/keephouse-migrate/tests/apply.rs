//! Migrations on a real cluster.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::Scene;
use keephouse_core::Error;
use keephouse_core::event::EventSink;
use keephouse_core::plan::{Danger, OpCx};
use keephouse_migrate::operation::forward;
use keephouse_migrate::report::State;
use keephouse_migrate::{Engine, Goal, Request, Route};
use keephouse_testkit::SimCluster;
use serde_json::json;

const EVENTS: &str = "CREATE TABLE events (id UInt64, host String) ENGINE = ReplicatedMergeTree ORDER BY id;\n";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn up_down_and_up_again() {
    let scene = Scene::new("updown").await;
    scene.file(
        "0001_events.sql",
        &format!("{EVENTS}\nINSERT INTO events VALUES (1, 'a'), (2, 'b');\n-- down\nDROP TABLE events SYNC;\n"),
    );
    scene.file(
        "0002_total.sql",
        "ALTER TABLE events ADD COLUMN size UInt64 DEFAULT 5, ADD INDEX by_host host TYPE minmax;
         ALTER TABLE events UPDATE host = 'c' WHERE id = 1;
         ALTER TABLE events MODIFY COMMENT 'what happened';
         -- down
         ALTER TABLE events DROP INDEX by_host, DROP COLUMN size;",
    );
    let again = Request { goal: Goal::Revert("0003_row".into()), ..Request::default() };
    scene.file("0003_row.sql", "INSERT INTO events VALUES (3, 'd', 5);\n-- down\nDELETE FROM events WHERE id = 3;");
    let engine = scene.engine().await;
    let set = scene.set();
    let all = Request::default();
    let plan = engine.plan(&set, &all).await.unwrap();
    assert_eq!(plan.refusals, []);
    assert_eq!(plan.migrations[0].steps[0].route, Some(Route::Queue));
    let back = Request { goal: Goal::Revert("0001_events".into()), ..Request::default() };
    for _ in 0..2 {
        assert_eq!(engine.apply(&set, &all, Some(&plan)).await.unwrap(), ["0001_events", "0002_total", "0003_row"]);
        // The server has seen the same rows for the same table before.
        engine.apply(&set, &again, None).await.unwrap();
        engine.apply(&set, &all, None).await.unwrap();
        scene.same_everywhere("events").await;
        scene.sync("events").await;
        let rows =
            scene.ask("SELECT toString(groupArray((id, host, size))) FROM (SELECT * FROM events ORDER BY id)").await;
        assert_eq!(rows, vec![json!("[(1,'c',5),(2,'b',5),(3,'d',5)]"); 2]);
        assert!(engine.apply(&set, &all, None).await.unwrap().is_empty());
        assert_eq!(engine.apply(&set, &back, None).await.unwrap(), ["0003_row", "0002_total", "0001_events"]);
        assert_eq!(
            scene.ask("SELECT count() FROM system.tables WHERE name = 'events' AND database = 'updown'").await,
            [0, 0]
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn through_a_load_balancer() {
    let scene = Scene::new("balanced").await;
    scene.file("0001_events.sql", EVENTS);
    scene.file("0002_rows.sql", "INSERT INTO events VALUES (1, 'a');\nALTER TABLE events DELETE WHERE id = 7;\nALTER TABLE events MODIFY COLUMN host LowCardinality(String);");
    let engine = scene.engine_with(scene.balanced(Arc::new(scene.wire())), scene.options()).await;
    assert_eq!(engine.apply(&scene.set(), &Request::default(), None).await.unwrap().len(), 2);
    scene.same_everywhere("events").await;
    scene.file(
        "0003_swap.sql",
        "CREATE TABLE other AS events ENGINE = ReplicatedMergeTree ORDER BY id;\nEXCHANGE TABLES events AND other;",
    );
    let plan = engine.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals[0].rule, "needs-every-host", "{plan:#?}");
}

/// Remembers what `kh` would print.
#[derive(Default)]
struct Screen(std::sync::Mutex<Vec<String>>);

impl EventSink for Screen {
    fn emit(&self, event: keephouse_core::event::Event) {
        self.0.lock().unwrap().push(serde_json::to_string(&event).unwrap());
    }
}

/// `kh` runs migrations through the executor that all its operations share.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn as_an_operation_of_kh() {
    let scene = Scene::new("operation").await;
    scene.file("0001_events.sql", EVENTS);
    scene.file("0002_rows.sql", "INSERT INTO events VALUES (1, 'a');\nTRUNCATE TABLE events;");
    scene.file("0003_wrong.sql", "ALTER TABLE events MODIFY COLUMN nope UInt8;");
    let screen = Arc::new(Screen::default());
    let target = scene.target(Arc::new(scene.wire()));
    let engine = Arc::new(Engine::connect(target, scene.options(), forward(screen.clone())).await.unwrap());
    let (set, request) = (Arc::new(scene.set()), Request::default());
    let plan = engine.plan(&set, &request).await.unwrap();
    let operation = engine.clone().operation(set.clone(), &request, &plan).unwrap();
    assert_eq!(operation.plan.steps[1].danger(), Danger::Destructive);
    let sim = SimCluster::shape(1, 1).build();
    let cx = OpCx { lease: operation.lease.clone(), events: screen.clone(), ..sim.op_cx() };
    let error = operation.plan.execute(&cx).await.unwrap_err();
    operation.lease.release().await.unwrap();
    assert!(matches!(&error, Error::Halted { next, .. } if next == "0003_wrong, step 1"), "{error}");
    let status = engine.status(&set).await.unwrap();
    let states: Vec<State> = status.migrations.iter().map(|m| m.state).collect();
    assert_eq!((states, status.holder), (vec![State::Applied, State::Applied, State::Partly], None));
    let said = screen.0.lock().unwrap().join("\n");
    assert!(said.contains(r#""message":"2: truncate table events""#), "{said}");
}
