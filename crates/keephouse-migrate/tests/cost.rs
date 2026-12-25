//! What a plan says about the cost of its steps, on a cluster.
#![allow(clippy::unwrap_used)]

mod common;

use common::Scene;
use keephouse_migrate::Request;
use keephouse_migrate::report::Cost;

async fn costs(scene: &Scene) -> Vec<Option<Cost>> {
    let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
    assert_eq!(plan.refusals, []);
    plan.migrations.into_iter().flat_map(|migration| migration.steps).map(|step| step.cost).collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_plan_says_what_each_step_costs() {
    let scene = Scene::wide("cost_plan").await;
    scene.file(
        "0001_t.sql",
        "CREATE TABLE t (id UInt64, s String, n Int32) ENGINE = ReplicatedMergeTree ORDER BY id \
         SETTINGS min_bytes_for_wide_part = 0;
         CREATE TABLE u AS t;",
    );
    // Nothing is there yet that could cost anything.
    assert_eq!(costs(&scene).await, [None, None]);
    scene.apply().await.unwrap();
    for (host, rows) in [(1, 20_000), (3, 10_000)] {
        for table in ["t", "u"] {
            scene
                .run(host, &format!("INSERT INTO {table} SELECT number, randomString(100), 1 FROM numbers({rows})"))
                .await;
        }
    }
    for table in ["t", "u"] {
        scene.sync(table).await;
    }
    scene.file(
        "0002_more.sql",
        "ALTER TABLE t ADD COLUMN more UInt8;
         ALTER TABLE t MODIFY COLUMN n Int64;
         ALTER TABLE u MODIFY COLUMN n Int64;",
    );
    scene.file(
        "0003_u.sql",
        "-- rebuild
         CREATE TABLE u (id UInt64, s String, n Int64) ENGINE = ReplicatedMergeTree ORDER BY (s, id);",
    );
    let before = scene
        .ask(
            "SELECT toString(sum(sipHash64(create_table_query))) FROM system.tables WHERE database = currentDatabase()",
        )
        .await;
    let [first, second, third, fourth]: [_; 4] = costs(&scene).await.try_into().unwrap();
    // The rows of both shards. Bytes and room are those of the fullest host.
    let first = first.unwrap();
    assert_eq!((first.rows, first.bytes, first.needs_free), (Some(30_000), Some(0), Some(0)));
    assert!(first.free.unwrap() > 0);
    // An earlier step changes the table.
    assert_eq!(second, None);
    let third = third.unwrap();
    let whole = 20_000 * 100;
    assert!(third.bytes.unwrap() > 0 && third.bytes.unwrap() < whole / 10, "{third:?}");
    assert!(third.needs_free.unwrap() > whole, "{third:?}");
    assert_eq!(fourth, None);

    scene.file("0002_more.sql", "ALTER TABLE t ADD COLUMN more UInt8;");
    let last = costs(&scene).await.pop().unwrap().unwrap();
    assert_eq!(last.rows, Some(30_000));
    assert!(last.bytes.unwrap() > whole && last.needs_free.unwrap() > last.bytes.unwrap(), "{last:?}");
    let after = scene
        .ask(
            "SELECT toString(sum(sipHash64(create_table_query))) FROM system.tables WHERE database = currentDatabase()",
        )
        .await;
    assert_eq!(before, after, "a plan changes nothing");
    scene.end().await;
}
