//! What a plan, a step and a check say is so.
#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use common::{Scene, docker, put_file, rules};
use keephouse_migrate::report::{PlannedStep, State, Unchecked, Undo};
use keephouse_migrate::{Goal, Request, Route, Ruling};
use serde_json::json;

const TABLE: &str = "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\n";

async fn with_table(scene: Scene) -> Scene {
    scene.file("0001_t.sql", TABLE);
    scene.apply().await.unwrap();
    scene
}

fn back(id: &str) -> Request {
    Request { goal: Goal::Revert(id.into()), ..Request::default() }
}

async fn states(scene: &Scene) -> Vec<State> {
    scene.engine().await.status(&scene.set()).await.unwrap().migrations.iter().map(|m| m.state).collect()
}

/// One of the two changes is there already, and the server refuses the other.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_refused_alter_is_not_done() {
    let scene = with_table(Scene::new("refused").await).await;
    scene.file("0002_c.sql", "ALTER TABLE t ADD COLUMN IF NOT EXISTS s String, MODIFY COLUMN id String;");
    let refused = [scene.refusals().await, scene.apply().await.err().map(rules).unwrap_or_default()].concat();
    assert!(!refused.is_empty());
    assert_eq!(states(&scene).await[0], State::Applied);
    assert_ne!(states(&scene).await[1], State::Applied);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_type_change_that_was_stopped_is_not_done() {
    let scene = Scene::new("stopped").await;
    scene.file(
        "0001_t.sql",
        "CREATE TABLE t (id UInt64, s String) ENGINE = ReplicatedMergeTree ORDER BY id PARTITION BY id;",
    );
    scene.apply().await.unwrap();
    // The plan looks for values that do not fit, but these come after it.
    scene.file("0002_m.sql", "INSERT INTO t VALUES (1, '12'), (2, 'twelve');\nALTER TABLE t MODIFY COLUMN s UInt64;");
    assert_eq!(scene.stopped_by().await, ["mutation-failing"]);
    let id = "SELECT mutation_id FROM system.mutations WHERE database = currentDatabase() AND NOT is_done";
    let id = scene.ask(id).await[0].as_str().unwrap().to_owned();
    scene.run(1, &format!("KILL MUTATION WHERE database = 'stopped' AND table = 't' AND mutation_id = '{id}'")).await;
    let left = "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done";
    for _ in 0..50 {
        if scene.ask(left).await == [0, 0] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let error = scene.apply().await.unwrap_err();
    assert!(error.to_string().contains("parts with the old column s"), "{error}");
    assert_eq!(rules(error), ["outcome-unknown"]);
    assert_eq!(states(&scene).await, [State::Applied, State::Partly]);
}

/// It is done only when the parts have the new type.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_type_change_is_waited_for() {
    let scene = Scene::new("slow_type").await;
    scene.file("0001_t.sql", &format!("{TABLE}INSERT INTO t SELECT number, toString(number) FROM numbers(1000);"));
    scene.apply().await.unwrap();
    for host in [1, 2] {
        scene.run(host, "SYSTEM STOP MERGES t").await;
    }
    scene.file("0002_m.sql", "ALTER TABLE t MODIFY COLUMN s UInt64;");
    let (engine, set, request) = (scene.engine().await, scene.set(), Request::default());
    let (done, ()) = tokio::join!(engine.apply(&set, &request, None), async {
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(states(&scene).await[1], State::Partly);
        for host in [1, 2] {
            scene.run(host, "SYSTEM START MERGES t").await;
        }
    });
    done.unwrap();
    let old = "SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND active AND column = 's' AND type = 'String'";
    assert_eq!(scene.ask(old).await, [0, 0]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn nested_columns_and_names_used_twice() {
    let scene = with_table(Scene::new("nested").await).await;
    scene.file("0002_n.sql", "ALTER TABLE t ADD COLUMN n Nested(a UInt8, b String);\nALTER TABLE t DROP COLUMN n;\nALTER TABLE t ADD COLUMN n Nested(a UInt8, b String);\n-- down\nALTER TABLE t DROP COLUMN n;");
    // Each frees a name and takes it again.
    scene.file("0003_c.sql", "ALTER TABLE t ADD COLUMN a UInt8, ADD COLUMN b UInt8;\nALTER TABLE t RENAME COLUMN a TO c, ADD COLUMN a String;\nALTER TABLE t DROP COLUMN b, ADD COLUMN b String;");
    assert_eq!(scene.apply().await.unwrap(), ["0002_n", "0003_c"]);
    let columns = "SELECT toString(groupArray((name, type))) FROM (SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name NOT IN ('id', 's') ORDER BY name)";
    let all = "[('a','String'),('b','String'),('c','UInt8'),('n.a','Array(UInt8)'),('n.b','Array(String)')]";
    assert_eq!(scene.ask(columns).await, vec![json!(all); 2]);
    scene.engine().await.settle(&scene.set(), "0003_c", None, Ruling::NotRun).await.unwrap();
    scene.engine().await.apply(&scene.set(), &back("0002_n"), None).await.unwrap();
    let all = "[('a','String'),('b','String'),('c','UInt8')]";
    assert_eq!(scene.ask(columns).await, vec![json!(all); 2]);
}

/// Nothing that these take away comes back with the down part.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_plan_says_what_cannot_be_undone() {
    let scene = Scene::new("undo").await;
    scene.file("0001_t.sql", "CREATE TABLE t (id UInt64, n UInt64, d Date, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\nCREATE MATERIALIZED VIEW mv ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id FROM t;\nINSERT INTO t VALUES (1, 300, '2020-01-01', '007'), (2, 5, '2100-01-01', '8');\nCREATE TABLE q (id UInt64, n UInt64, d Date, s String) ENGINE = ReplicatedMergeTree ORDER BY id;\nCREATE VIEW plain AS SELECT id FROM t;");
    scene.apply().await.unwrap();
    let down = "ALTER TABLE t MODIFY COMMENT 'x';";
    for (up, never) in [
        // The server would store 300 as 44, so this is refused as well.
        ("ALTER TABLE t MODIFY COLUMN n UInt8;", true),
        ("ALTER TABLE t MODIFY COLUMN n Float32;", false),
        ("ALTER TABLE t MODIFY COLUMN s UInt64;", true),
        ("ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY;", true),
        ("ALTER TABLE t REPLACE PARTITION tuple() FROM q;", true),
        ("ALTER TABLE t MATERIALIZE TTL;", true),
        ("OPTIMIZE TABLE t FINAL DEDUPLICATE;", true),
        ("DROP VIEW mv SYNC;", true),
        ("DROP VIEW plain;", false),
        ("ALTER TABLE t MODIFY COLUMN n UInt128;", false),
        ("ALTER TABLE t ADD COLUMN x UInt8;", false),
    ] {
        scene.file("0002_x.sql", &format!("{up}\n-- down\n{down}"));
        let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
        let step: &PlannedStep = &plan.migrations[0].steps[0];
        let expected = if never { (Undo::Never, true) } else { (Undo::Down, false) };
        assert_eq!((step.undo, step.destroys), expected, "{up} {step:#?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_run_does_not_do_more_than_was_shown() {
    let scene = with_table(Scene::new("shown").await).await;
    scene.file("0002_c.sql", "ALTER TABLE t ADD COLUMN x UInt8;");
    let engine = scene.engine().await;
    let shown = engine.plan(&scene.set(), &Request::default()).await.unwrap();
    let agreed = async || engine.apply(&scene.set(), &Request::default(), Some(&shown)).await;
    scene.file("0002_c.sql", "ALTER TABLE t ADD COLUMN x UInt8;\nDROP TABLE t SYNC;");
    assert_eq!(rules(agreed().await.unwrap_err()), ["plan-changed"]);
    scene.file("0002_c.sql", "ALTER TABLE t ADD COLUMN y UInt8;");
    assert_eq!(rules(agreed().await.unwrap_err()), ["plan-changed"]);
    let columns = "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 't'";
    assert_eq!(scene.ask(columns).await, [2, 2]);
    scene.file("0002_c.sql", "-- a comment changes nothing\nALTER TABLE t ADD COLUMN x UInt8;");
    assert_eq!(agreed().await.unwrap(), ["0002_c"]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn an_insert_into_a_table_of_one_host_is_refused() {
    let scene = Scene::new("one_host").await;
    for (n, engine) in ["Join(ANY, LEFT, k)", "EmbeddedRocksDB PRIMARY KEY k", "Set", "Memory", "MergeTree ORDER BY k"]
        .iter()
        .enumerate()
    {
        let columns = if *engine == "Set" { "k UInt64" } else { "k UInt64, v String" };
        scene.file(&format!("000{}_t.sql", n + 1), &format!("CREATE TABLE e{n} ({columns}) ENGINE = {engine};"));
        scene.apply().await.unwrap();
        let insert = format!("INSERT INTO e{n} SELECT * FROM (SELECT 1 AS k, 'a' AS v)");
        let insert = if *engine == "Set" { format!("INSERT INTO e{n} VALUES (1)") } else { insert };
        scene.file("0009_i.sql", &format!("{insert};"));
        assert_eq!(scene.refusals().await, ["one-host-only"], "{engine}");
        std::fs::remove_file(scene.folder.path().join("0009_i.sql")).unwrap();
    }
}

/// A user who sees less is told so, and never hears that all is well.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn a_missing_right_is_named() {
    let scene = Scene::alone("rights").await;
    scene.file("0001_t.sql", &format!("{TABLE}CREATE VIEW w AS SELECT id FROM t;"));
    scene.apply().await.unwrap();
    scene.run(1, "CREATE OR REPLACE VIEW w AS SELECT 1 AS id").await;
    let keeper = |command: &str| {
        let ch1 = scene.servers().container(1);
        docker(&["exec", &ch1, "clickhouse", "keeper-client", "-h", "k", "-p", "9181", "-q", command])
    };
    for command in [
        "create '/keephouse' '-'",
        "create '/keephouse/main' '-'",
        r#"create '/keephouse/main/lock' '{"run":"r","operation":"replace-node ch2","place":"ops-1","step":"s","beat":0}'"#,
    ] {
        keeper(command);
    }
    for host in [1, 2] {
        scene.root(host, "REVOKE SELECT ON system.zookeeper FROM rights").await;
    }
    scene.file("0002_c.sql", "ALTER TABLE t ADD COLUMN x UInt8;");
    let refused = scene.apply().await.unwrap_err();
    keeper("rm '/keephouse/main/lock'");
    assert!(refused.to_string().contains("system.zookeeper"), "{refused}");
    assert_eq!(rules(refused), ["missing-right", "missing-right"]);

    for host in [1, 2] {
        scene.root(host, "REVOKE ALL ON *.* FROM rights").await;
        for grant in ["SHOW TABLES ON rights.*", "SELECT, INSERT ON keephouse.*", "SELECT ON system.*", "REMOTE ON *.*"]
        {
            scene.root(host, &format!("GRANT {grant} TO rights")).await;
        }
    }
    let hidden = "SELECT create_table_query = '' FROM system.tables WHERE database = 'rights' AND name = 'w'";
    if scene.ask(hidden).await == [1, 1] {
        let check = scene.engine().await.check(&scene.set()).await.unwrap();
        let unchecked: Vec<&str> = check.unchecked.iter().map(|u| u.subject.as_str()).collect();
        assert_eq!(
            unchecked,
            [
                "rights.t on ch1:9000",
                "rights.t on ch2:9000",
                "rights.w on ch1:9000",
                "rights.w on ch2:9000",
                "differences between the hosts"
            ]
        );
        let refused = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap().refusals;
        assert_eq!(refused[0].rule, "cannot-see-definition", "{refused:?}");
    }
}

/// Functions and roles that the servers keep in Keeper, so ON CLUSTER is refused or runs twice.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn what_is_kept_in_keeper_is_made_once() {
    let scene = Scene::alone("in_keeper").await;
    let path = "/etc/clickhouse-server/config.d/zzz.xml";
    let restart = |text: &str| {
        for host in [1, 2] {
            put_file(&scene.servers().container(host), path, text);
            scene.servers().kill(host);
            scene.servers().revive(host);
        }
    };
    restart(
        "<clickhouse><user_defined_zookeeper_path>/clickhouse/udf</user_defined_zookeeper_path><user_directories replace=\"replace\"><users_xml><path>users.xml</path></users_xml><replicated><zookeeper_path>/clickhouse/access/</zookeeper_path></replicated><local_directory><path>/var/lib/clickhouse/access/</path></local_directory></user_directories></clickhouse>",
    );
    scene.file("0001_f.sql", "CREATE FUNCTION in_keeper_f AS (x) -> x + 1;\nCREATE ROLE in_keeper_r;\nCREATE ROW POLICY in_keeper_p ON in_keeper.* USING 1 TO ALL;\n-- down\nDROP ROW POLICY in_keeper_p ON in_keeper.*;\nDROP ROLE in_keeper_r;\nDROP FUNCTION in_keeper_f;");
    let plan = scene.engine().await.plan(&scene.set(), &Request::default()).await.unwrap();
    let up = scene.apply().await;
    let function = "SELECT count() FROM system.functions WHERE name = 'in_keeper_f'";
    let there = scene.ask(function).await;
    let check = scene.engine().await.check(&scene.set()).await;
    let down = scene.engine().await.apply(&scene.set(), &back("0001_f"), None).await;
    let gone = scene.ask(function).await;
    restart("<clickhouse></clickhouse>");

    assert!(plan.migrations[0].steps.iter().all(|s| s.route == Some(Route::Once)), "{plan:#?}");
    assert_eq!(up.unwrap(), ["0001_f"]);
    assert_eq!((there, gone), (vec![json!(1); 2], vec![json!(0); 2]));
    assert_eq!(check.unwrap().findings, []);
    assert_eq!(down.unwrap(), ["0001_f"]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn check_looks_at_functions_and_databases() {
    // Alone, because the ON CLUSTER queue is that of the whole cluster, and nothing is compared while it is at work.
    let scene = Scene::alone("others").await;
    scene.file(
        "0001_t.sql",
        &format!("{TABLE}CREATE FUNCTION others_f AS (x) -> x + 1;\nCREATE DATABASE others_db;\nCREATE ROLE others_r;"),
    );
    scene.apply().await.unwrap();
    // They are not compared, and it says so.
    let roles = "roles, policies, quotas, profiles and grants";
    let check = async || {
        let check = scene.engine().await.check(&scene.set()).await.unwrap();
        let found: Vec<String> = check.findings.into_iter().map(|f| f.message).collect();
        // The reason is of interest for what should not be there.
        let name = |u: Unchecked| if u.subject == roles { u.subject } else { format!("{}: {}", u.subject, u.reason) };
        (found, check.unchecked.into_iter().map(name).collect::<Vec<_>>())
    };
    assert_eq!(check().await, (vec![], vec![roles.to_owned()]));
    scene.run(2, "DROP FUNCTION others_f").await;
    scene.run(2, "DROP DATABASE others_db").await;
    // Who did it is in the query log, which the server writes every few seconds.
    scene.run(2, "SYSTEM FLUSH LOGS").await;
    let (mut found, unchecked) = check().await;
    found.sort();
    assert_eq!(unchecked, [roles]);
    assert_eq!(found.len(), 2, "{found:?}");
    for (said, what) in found.iter().zip(["others_db", "others_f"]) {
        let start = format!("{what} is missing on ch2:9000: others changed it on ch2:9000 at ");
        assert!(said.starts_with(&start), "{said}");
    }
    scene.run(2, "CREATE DATABASE others_db").await;
    scene.run(2, "CREATE FUNCTION others_f AS (x) -> x + 2").await;
    scene.run(2, "SYSTEM FLUSH LOGS").await;
    let (found, _) = check().await;
    let start = "others_f on ch2:9000 is not defined as on the other hosts: others changed it on ch2:9000 at ";
    assert!(found.len() == 1 && found[0].starts_with(start), "{found:?}");
}
