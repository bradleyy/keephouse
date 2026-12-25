//! What `migrate make` writes, on two shards of two replicas.
#![allow(clippy::unwrap_used)]

mod common;
#[path = "generate/place.rs"]
mod place;

use common::Scene;
use keephouse_migrate::generate::{Answers, Schema};
use keephouse_migrate::{Goal, Request};
use place::{none, schema, table};
use serde_json::{Value, json};

/// Make the file, and make sure that nothing is missing after it.
async fn step(scene: &Scene, schema: &Schema, answers: &Answers) -> String {
    let engine = scene.engine().await;
    let draft = engine.make(&scene.set(), None, schema, answers).await.unwrap();
    assert_eq!(draft.questions, []);
    draft.write(scene.folder.path(), None).unwrap().unwrap();
    engine.make(&scene.set(), None, schema, &none()).await.unwrap().check().unwrap();
    draft.contents
}

fn declared(sharding: &str, order: &[&str], columns: Value) -> Schema {
    let engine = format!("Distributed('wide', currentDatabase(), 'events_local', {sharding})");
    let local = json!({"name": "events_local", "engine": "ReplicatedMergeTree", "order_by": order, "columns": columns});
    let events = json!({"name": "events", "engine": engine, "columns": columns});
    let days = json!([{"name": "day", "type": "Date"}, {"name": "rows", "type": "UInt64"}]);
    let days = json!({"name": "days", "engine": "ReplicatedSummingMergeTree", "order_by": ["day"], "columns": days});
    let query = "SELECT day, count() AS rows FROM events_local GROUP BY day";
    schema(&json!([events, local, days]), &json!([{"name": "days_mv", "to": "days", "query": query}]))
}

async fn all_equal(scene: &Scene, sql: &str, expected: &str) {
    let found = scene.ask(sql).await;
    assert!(found.iter().all(|value| value.as_str() == Some(expected)), "{sql}: {found:?} and not {expected}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn every_host_gets_the_change_and_no_row_is_lost() {
    let scene = Scene::wide("drafted").await;
    let old = json!([
        {"name": "id", "type": "UInt64"},
        {"name": "day", "type": "Date"},
        {"name": "n", "type": "UInt32"},
        {"name": "note", "type": "Nullable(String)"},
        {"name": "gone", "type": "String"}
    ]);
    step(&scene, &declared("rand()", &["id"], old), &none()).await;
    scene.apply().await.unwrap();
    let insert = |from: usize, note: &str| {
        format!("INSERT INTO events SELECT number, '2026-01-01', 1, {note}, 'g' FROM numbers({from}, 100)")
    };
    scene.run(1, &format!("{} SETTINGS distributed_foreground_insert = 1", insert(0, "NULL"))).await;
    // Two hosts have rows that have not reached a shard.
    for (host, from) in [(1, 100), (3, 200)] {
        scene.run(host, "SYSTEM STOP DISTRIBUTED SENDS events").await;
        let settings = "SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0";
        scene.run(host, &format!("{} {settings}", insert(from, "'x'"))).await;
    }
    let waiting = "SELECT toString(sum(data_files) > 0) FROM system.distribution_queue WHERE database = 'drafted'";
    let waiting = scene.ask(waiting).await;
    assert_eq!(waiting.iter().map(|v| v.as_str().unwrap()).collect::<Vec<_>>(), ["1", "0", "1", "0"]);

    let new = json!([
        {"name": "id", "type": "UInt64"},
        {"name": "day", "type": "Date"},
        {"name": "n", "type": "UInt64"},
        {"name": "note", "type": "String"},
        {"name": "seen", "type": "DateTime64(6)", "default": "now64(6)"}
    ]);
    let goal = declared("id", &["day", "id"], new);
    let gone = place::dropped(&["events.gone", "events_local.gone"]);
    let text = step(&scene, &goal, &gone).await;
    for part in
        ["-- rebuild\nCREATE TABLE `events_local`", "--     SYSTEM FLUSH DISTRIBUTED `events`;\nCREATE OR REPLACE"]
    {
        assert!(text.contains(part), "{part} is not in\n{text}");
    }
    // One host sends them because the file asks for it, the other one because its table goes.
    scene.run(1, "SYSTEM FLUSH DISTRIBUTED events").await;
    scene.apply().await.unwrap();

    let totals = "SELECT toString((count(), uniqExact(id), countIf(note = 'x'), sum(n))) FROM events";
    for table in ["events_local", "days"] {
        scene.sync(table).await;
        scene.same_everywhere(table).await;
    }
    all_equal(&scene, totals, "(300,300,200,300)").await;
    all_equal(&scene, "SELECT toString(sum(rows)) FROM clusterAllReplicas('wide', drafted.days)", "600").await;
    // Both replicas of a shard store the same moment for each row.
    let seen = scene.ask("SELECT toString(sum(cityHash64(id, seen))) FROM events_local").await;
    assert!(seen[0] == seen[1] && seen[2] == seen[3] && seen[0] != seen[2], "{seen:?}");
    assert_eq!(scene.engine().await.check(&scene.set()).await.unwrap().findings, []);

    let back = Request { goal: Goal::Revert(scene.set().migrations[1].id.clone()), ..Request::default() };
    scene.engine().await.apply(&scene.set(), &back, None).await.unwrap();
    scene.sync("events_local").await;
    scene.same_everywhere("events_local").await;
    all_equal(&scene, "SELECT toString((count(), uniqExact(id), sum(n))) FROM events", "(300,300,300)").await;
    all_equal(
        &scene,
        "SELECT sorting_key FROM system.tables WHERE database = 'drafted' AND name = 'events_local'",
        "id",
    )
    .await;

    // From here everything goes another way.
    std::fs::remove_file(&scene.set().migrations[1].file).unwrap();
    let last = schema(&json!([table("other", &[], json!({"engine": "ReplicatedMergeTree"}))]), &json!([]));
    step(&scene, &last, &place::dropped(&["events", "events_local", "days"])).await;
    scene.apply().await.unwrap();
    let left = "SELECT toString(groupArray(name)) FROM system.tables WHERE database = 'drafted' AND name NOT LIKE '%\\_\\_before\\_%'";
    all_equal(&scene, left, "['other']").await;
    scene.end().await;
}
