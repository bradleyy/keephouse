//! A machine under a new name. This has servers of its own, because it changes their configuration.
#![allow(clippy::unwrap_used)]

mod common;
#[path = "catchup/tools.rs"]
mod tools;

use std::sync::Arc;
use std::time::Duration;

use common::{Scene, docker, node};
use keephouse_core::Node;
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::catchup::report::Cause;
use keephouse_migrate::{Options, Request};
use tools::{CONFIG, START, assert_same, compare_with, done_on, replace, user};

/// Another machine for the shard of ch4, with a name of its own. The macros stay, as they do when the
/// replica takes over the place of the old one.
async fn replace_under_new_name(scene: &Scene) {
    replace(scene, 4, "ch9");
    for host in 1..=4 {
        let file = format!("{}:{CONFIG}", scene.servers().container(host));
        let folder = tempfile::tempdir().unwrap();
        let copy = folder.path().join("zz.xml");
        docker(&["cp", "-q", &file, copy.to_str().unwrap()]);
        let text = std::fs::read_to_string(&copy).unwrap();
        std::fs::write(&copy, text.replace("<host>ch4<", "<host>ch9<")).unwrap();
        docker(&["cp", "-q", copy.to_str().unwrap(), &file]);
        scene.root(host, "SYSTEM RELOAD CONFIG").await;
    }
    user(scene, 4).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_new_machine_under_a_new_name_gets_everything() {
    let scene = Scene::wide("other_name").await;
    scene.file("0001_start.sql", START);
    scene.apply().await.unwrap();
    scene.run(3, "INSERT INTO t VALUES (3, 'c')").await;
    scene.sync("t").await;
    // It was away already when this ran, so the ledger has the old name as one that was not reached.
    scene.servers().kill(4);
    scene.file("0002_more.sql", "ALTER TABLE t ADD COLUMN n UInt8;\nALTER TABLE t UPDATE s = concat(s, '!') WHERE 1;");
    let options = Options { leave_behind: vec!["ch4".into()], ..scene.options() };
    let engine = scene.engine_with(scene.target(Arc::new(scene.wire())), options).await;
    engine.apply(&scene.set(), &Request::default(), None).await.unwrap();
    tools::catch_up(&scene).await.repair(&scene.set(), None).await.unwrap();
    replace_under_new_name(&scene).await;

    // The address of the fourth is its new name now.
    let mut target = scene.target(Arc::new(scene.wire()));
    target.nodes[3] = Node { host: "ch9".into(), ..node("any:4") };
    let options = Options { patience: Duration::from_secs(120), ..scene.options() };
    let catch_up = CatchUp::connect(target.clone(), options, scene.listener()).await.unwrap();
    let found = compare_with(&scene, &catch_up).await;
    assert!(found.gaps.iter().all(|gap| gap.host == "ch9:9000" && gap.cause == Cause::Joined), "{found:#?}");
    // As an operation on the nodes calls it.
    let outcome = catch_up.repair_host(&scene.set(), "ch9").await.unwrap();
    assert!(outcome.now.is_level(), "{}", outcome.now);
    assert_eq!(done_on(&outcome), ["ch9:9000"]);
    assert_same(&scene).await;
    scene.sync("t").await;
    assert_eq!(scene.ask("SELECT any(s) FROM t").await, ["", "", "c!", "c!"]);
    assert_eq!(
        scene
            .ask("SELECT toUInt32(active_replicas) FROM system.replicas WHERE database = 'other_name' AND table = 't'")
            .await,
        [2, 2, 2, 2]
    );
    let nobody = catch_up.repair_host(&scene.set(), "ch4").await.unwrap_err();
    assert!(nobody.to_string().contains("the host ch4 in the cluster"), "{nobody}");
    scene.file("0003_go_on.sql", "ALTER TABLE t DROP COLUMN n;");
    let engine = scene.engine_with(target, scene.options()).await;
    assert_eq!(engine.apply(&scene.set(), &Request::default(), None).await.unwrap(), ["0003_go_on"]);
    // The old name is off the list.
    let last = "SELECT JSONExtractRaw(argMax(detail, seq), 'note', 'outstanding') FROM keephouse.migrations \
                WHERE scope = 'other_name' AND event = 'progress'";
    assert_eq!(scene.ask(last).await[3], "[]");
}
