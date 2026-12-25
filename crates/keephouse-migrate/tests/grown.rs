//! One server becomes a cluster. This has servers of its own, because it begins without a ledger.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::{Scene, node};
use keephouse_core::Error;
use keephouse_migrate::Request;
use keephouse_migrate::cluster::Target;

/// Runs the statements in the documentation.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn the_documented_way_to_a_cluster_keeps_the_ledger() {
    let scene = Scene::new("grown").await;
    scene.file("0001_t.sql", "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;");
    let one = Target { nodes: vec![node("ch1")], cluster: None, sql: Arc::new(scene.wire()) };
    let engine = scene.engine_with(one, scene.options()).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();

    let split = scene.apply().await.unwrap_err();
    assert!(matches!(&split, Error::Refused(refusals) if refusals[0].rule == "ledger-split"), "{split}");
    let text = include_str!("../../../docs/migrations.md").split("### One server becomes a cluster").nth(1).unwrap();
    let block = text.split("```sql").nth(1).unwrap().split("```").next().unwrap();
    for statement in block.split(";\n").filter(|s| !s.trim().is_empty()) {
        scene.run(1, statement).await;
    }
    assert!(scene.apply().await.unwrap().is_empty());
    scene.file("0002_v.sql", "CREATE VIEW v AS SELECT 1 AS one;");
    assert_eq!(scene.apply().await.unwrap(), ["0002_v"]);
    assert_eq!(scene.ask("SELECT one FROM v").await, [1, 1]);
}
