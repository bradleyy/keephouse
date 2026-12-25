//! The simulator's own behaviour: time, replication, Keeper, faults and the journal.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use common::{Fits, VALUES};
use futures_util::FutureExt;
use keephouse_core::cloud::{Cloud, LaunchRequest, Traffic};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::keeper::Keeper;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, Error, NodeState, Role, tags};
use keephouse_server::system;
use keephouse_testkit::state::Timing;
use keephouse_testkit::{CrashPoint, Fault, Kind, On, Outcome, SimCluster, permit};
use serde_json::{Value, json};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

async fn ask(sim: &SimCluster, node: &str, sql: &str) -> Vec<Vec<Value>> {
    sim.query(&sim.node(node), &Query::new(sql)).await.unwrap_or_else(|e| panic!("{e}")).rows
}

async fn sync(sim: &SimCluster, node: &str, timeout: Duration) -> Result<(), Error> {
    sim.execute(&sim.node(node), &Query::new("SYSTEM SYNC REPLICA app.events").with_timeout(timeout)).await
}

/// The error code of a statement that must fail on the server.
fn code<T: std::fmt::Debug>(result: Result<T, Error>) -> Option<i32> {
    match result {
        Err(Error::Sql { code, .. }) => code,
        other => panic!("not a server error: {other:?}"),
    }
}

/// Run `call`, and `change` the cluster 10 seconds later. Returns the answer and when it came.
async fn meanwhile<T>(sim: &SimCluster, call: impl Future<Output = T>, change: impl FnOnce(&SimCluster)) -> (T, u64) {
    let started = Instant::now();
    let timed = async {
        let answer = call.await;
        (answer, started.elapsed().as_secs())
    };
    let later = async {
        tokio::time::sleep(10 * SECOND).await;
        change(sim);
    };
    tokio::join!(timed, later).0
}

fn stop(sim: &SimCluster, node: &str, unit: &str) {
    sim.with(|s| s.machine_mut(node).services.insert(unit.into(), false));
}

fn like(sim: &SimCluster, node: &str, name: &str) -> LaunchRequest {
    LaunchRequest {
        like: sim.node(node).id,
        name: name.into(),
        tags: BTreeMap::from([
            (tags::REPLICA.into(), name.into()),
            (tags::HOST.into(), format!("{name}.sim")),
            (tags::ROLES.into(), "server".into()),
        ]),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: format!("token-{name}"),
    }
}

/// Create on `to` what `from` has, with the statements that `from` shows.
async fn copy_schema(sim: &SimCluster, from: &str, to: &str, with_uuid: bool) {
    let show = Query::new("SELECT create_table_query FROM system.tables WHERE database = 'app'")
        .setting("show_table_uuid_in_table_create_query_if_not_nil", u8::from(with_uuid));
    let create = sim.query(&sim.node(from), &show).await.unwrap().rows[0][0].as_str().unwrap().to_owned();
    for sql in ["CREATE DATABASE app", &create] {
        sim.execute(&sim.node(to), &Query::new(sql)).await.unwrap();
    }
}

#[tokio::test]
async fn shapes_are_healthy() {
    let sim = SimCluster::shape(2, 2).table("app.events", 3).build();
    let topology = sim.check_cx().topology;
    let roles: Vec<_> =
        topology.nodes.iter().map(|n| (n.name.as_str(), n.has_role(Role::Keeper), n.keeper_id)).collect();
    assert_eq!(
        roles,
        [("s1r1", true, Some(1)), ("s1r2", true, Some(2)), ("s2r1", true, Some(3)), ("s2r2", false, None)]
    );
    assert_eq!(topology.shards().keys().copied().collect::<Vec<_>>(), ["1", "2"]);
    assert_eq!(sim.with(|s| s.leader()), Some(1));
    for node in ["s1r1", "s1r2", "s2r1", "s2r2"] {
        assert_eq!(
            ask(
                &sim,
                node,
                "SELECT is_readonly, absolute_delay, queue_size, total_replicas, active_replicas FROM system.replicas"
            )
            .await,
            [[0, 0, 0, 2, 2].map(|n| json!(n))]
        );
        assert_eq!(ask(&sim, node, "SELECT sum(rows) FROM system.parts WHERE database = 'app'").await, [[json!(3000)]]);
    }

    let separate = SimCluster::shape(1, 2).build();
    let names: Vec<_> = separate.check_cx().topology.with_role(Role::Keeper).map(|n| n.name.clone()).collect();
    assert_eq!(names, ["k1", "k2", "k3"], "two servers are too few for a majority");
    let error = separate.query(&separate.node("k1"), &Query::new("SELECT version()")).await.unwrap_err();
    assert!(matches!(error, Error::NotSent { .. }), "a Keeper node runs no ClickHouse: {error}");
}

#[tokio::test(start_paused = true)]
async fn the_typed_queries_of_the_project_are_answered() {
    let sim = SimCluster::shape(1, 2).table("app.events", 4).build();
    sim.with(|s| s.lag("s1r2", 300 * SECOND, Some(60 * SECOND)));
    tokio::time::advance(30 * SECOND).await;
    let node = sim.node("s1r2");
    let replica = system::replicas(&sim, &node).await.unwrap().remove(0);
    assert_eq!((replica.delay_secs, replica.queue_size, replica.queue_oldest_secs), (Some(150), 1, Some(30)));
    assert_eq!(replica.replica_is_active, BTreeMap::from([("s1r1".into(), true), ("s1r2".into(), true)]));
    let queue = system::replication_queue(&sim, &node).await.unwrap().remove(0);
    assert_eq!((queue.kind.as_str(), queue.entries, queue.oldest_secs), ("GET_PART", 1, 30));
    let table = system::tables(&sim, &node).await.unwrap().remove(0);
    assert_eq!((table.name.as_str(), table.rows, table.is_replicated()), ("events", Some(3000), true));
    let parts = system::parts(&sim, &node).await.unwrap();
    assert_eq!((parts[0].table.as_str(), parts[0].parts, parts[1].table.as_str()), ("events", 3, "query_log"));
    assert!(system::sees_every_table(&sim, &node).await.unwrap());
    let loading = system::loading(&sim, &node).await.unwrap();
    assert_eq!((loading.waiting, loading.failed), (0, 0));
    assert_eq!(system::keeper_connections(&sim, &node).await.unwrap()[0].host, sim.node("k1").host);

    let (one, two) =
        (system::server(&sim, &sim.node("s1r1")).await.unwrap(), system::server(&sim, &node).await.unwrap());
    assert_ne!(one.uuid, two.uuid);
    assert_eq!(two.uptime_secs, 30);
    sim.run(&node, &Script::new("restart", "systemctl restart clickhouse-server")).await.unwrap();
    assert_eq!(system::server(&sim, &node).await.unwrap().uptime_secs, 0);
    tokio::time::advance(5 * SECOND).await;
    sim.run(&node, &Script::new("start", "systemctl start clickhouse-server")).await.unwrap();
    assert_eq!(system::server(&sim, &node).await.unwrap().uptime_secs, 5, "it was running already");

    sim.run(&sim.node("s1r1"), &Script::new("stop", "systemctl stop clickhouse-server")).await.unwrap();
    let replica = system::replicas(&sim, &node).await.unwrap().remove(0);
    assert_eq!((replica.total_replicas, replica.active_replicas), (2, 1));

    assert!(system::disks(&sim, &node).await.is_err(), "the model has no disks");
}

#[tokio::test]
async fn operations_and_checks_get_a_ready_context() {
    let sim = SimCluster::shape(1, 1).build();
    let (op, check) = (sim.op_cx(), sim.check_cx());
    let topology = op.cloud.topology(&op.cluster).await.unwrap();
    assert_eq!(topology, check.topology);
    let node = &topology.nodes[0];
    op.exec.run(node, &Script::new("stop", "systemctl stop clickhouse-server")).await.unwrap();
    assert!(op.sql.query(node, &Query::new("SELECT version()")).await.is_err());
    assert!(check.sql.query(node, &Query::new("SELECT version()")).await.is_err(), "both act on one cluster");
    sim.journal().assert_order(&["topology sim", "s1r1 run stop", "s1r1 query SELECT version()"]);
}

#[tokio::test]
async fn an_unknown_statement_is_a_loud_error() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let query = Query::new("SELECT elapsed\nFROM system.processes");
    let error = sim.query(&node, &query).await.unwrap_err().to_string();
    assert!(error.contains("SELECT elapsed\nFROM system.processes") && error.contains("system.processes"), "{error}");
    let error = sim.execute(&node, &Query::new("OPTIMIZE TABLE a.b FINAL")).await.unwrap_err().to_string();
    assert!(error.contains("OPTIMIZE TABLE a.b FINAL"), "{error}");
    let script = Script::new("free space", "true\ndf -h | tail -1");
    let error = sim.run(&node, &script).await.unwrap_err().to_string();
    assert!(error.contains("free space") && error.contains("`|` in line 2"), "{error}");

    let journal = sim.journal();
    assert_eq!(journal.0.iter().filter(|c| matches!(c.outcome, Outcome::Unanswered(_))).count(), 3);
    assert!(catch_unwind(AssertUnwindSafe(|| journal.assert_all_answered())).is_err());
}

/// Errors end up in logs and in the output of failed tests.
#[tokio::test]
async fn errors_and_the_journal_do_not_repeat_secrets() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let mut errors = Vec::new();
    for body in
        ["set-password s3cret", "echo \"s3cret\"", "echo 's3cret", "export P=s3cret", "s3cret=1 x", "seq 1 s3cret"]
    {
        errors.push(sim.run(&node, &Script::new("set the password", body)).await.unwrap_err().to_string());
    }
    for sql in [
        "OPTIMIZE TABLE a.b PARTITION {p:String}",
        "SELECT name FROM system.users WHERE {p:String}",
        "SELECT name FROM system.users WHERE name = 1 AND name = {p:String}",
        "SELECT {p:Map(String, String)}",
        "SELECT {p:UInt8}",
        "SELECT {p:UUID}",
    ] {
        errors.push(sim.query(&node, &Query::new(sql).param("p", "s3cret")).await.unwrap_err().to_string());
    }
    errors.push(format!("{0} {0:?}", sim.journal()));
    assert!(errors.iter().all(|error| !error.contains("s3cret")), "{errors:#?}");
    assert!(errors[0].contains("set the password") && errors[0].contains("`set-password`"), "{}", errors[0]);
}

#[tokio::test]
async fn parameter_values_must_fit_their_type() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    for (kind, value, expected) in VALUES {
        let query = Query::new(format!("SELECT {{x:{kind}}} AS x")).param("x", value);
        let seen = match sim.query(&node, &query).await {
            Ok(_) => Fits::Yes,
            Err(Error::Sql { code: Some(code), .. }) => Fits::Refused(code),
            Err(other) if other.to_string().contains("this value of the parameter `x`") => Fits::Unknown,
            // The built-in SELECT has no lists, but the value itself was fine.
            Err(_) if kind.starts_with("Array") => Fits::Yes,
            Err(other) => panic!("{kind} {value:?}: {other}"),
        };
        assert_eq!(seen, *expected, "{kind} {value:?}");
    }
    assert_eq!(code(sim.query(&node, &Query::new("SELECT {x:String}")).await), Some(456));

    // A test can still answer a statement whose values the simulator cannot judge.
    sim.on_sql("SELECT {x:Map(String, String)}", |_, query| {
        Ok(Rows { columns: vec!["x".into()], rows: vec![vec![json!(query.params["x"])]] })
    });
    let map = Query::new("SELECT {x:Map(String, String)}").param("x", "{'a': 'b'}");
    assert_eq!(sim.query(&node, &map).await.unwrap().rows, [[json!("{'a': 'b'}")]]);
}

#[tokio::test]
async fn a_test_can_teach_it_statements_scripts_and_tables() {
    let sim = SimCluster::shape(1, 2).build();
    sim.on_sql("SELECT value FROM system.metrics WHERE ...", |ask, query| {
        assert_eq!(query.params["m"], "Merge");
        Ok(Rows { columns: vec!["value".into()], rows: vec![vec![json!(ask.machine().name())]] })
    });
    let query = Query::new("SELECT value -- now\n FROM system.metrics WHERE metric = {m:String}").param("m", "Merge");
    assert_eq!(sim.query(&sim.node("s1r2"), &query).await.unwrap().rows, [[json!("s1r2")]]);

    sim.on_table("system.mutations", |state, node| Rows {
        columns: vec!["table".into(), "is_done".into()],
        rows: vec![vec![json!(node.name()), json!(0)], vec![json!(state.cluster.as_str()), json!(1)]],
    });
    assert_eq!(ask(&sim, "s1r1", "SELECT table FROM system.mutations WHERE NOT is_done").await, [[json!("s1r1")]]);

    // The newest wins, also over what is built in.
    for name in ["old", "new"] {
        sim.on_sql("SELECT version()", move |_, _| {
            Ok(Rows { columns: vec!["version()".into()], rows: vec![vec![json!(name)]] })
        });
    }
    assert_eq!(ask(&sim, "s1r1", "SELECT version()").await, [[json!("new")]]);

    // By label or by body.
    let says = |text: &'static str| {
        move |_: &mut keephouse_testkit::Ask, _: &Script| {
            Ok(Output { status: 0, stdout: text.into(), stderr: String::new(), truncated: false })
        }
    };
    sim.on_script("free space", says("by label"));
    sim.on_script("df ...", says("by body"));
    let run =
        async |label: &str, body: &str| sim.run(&sim.node("s1r1"), &Script::new(label, body)).await.unwrap().stdout;
    assert_eq!(run("free space", "whatever | it takes").await, "by label");
    assert_eq!(run("free space", "df -h").await, "by body");
}

/// The typed queries read the model. A table given by the test would be ignored without a word.
#[tokio::test]
async fn a_typed_query_does_not_ignore_a_table_of_the_test() {
    let sim = SimCluster::shape(1, 1).table("app.events", 1).build();
    let node = sim.node("s1r1");
    sim.on_table("system.replicas", |_, _| Rows {
        columns: vec!["database".into(), "is_readonly".into()],
        rows: vec![vec![json!("mine"), json!(1)]],
    });
    assert_eq!(ask(&sim, "s1r1", "SELECT database FROM system.replicas").await, [[json!("mine")]]);
    let error = system::replicas(&sim, &node).await.unwrap_err().to_string();
    assert!(error.contains("system.replicas") && error.contains("on_sql"), "{error}");
    assert_eq!(system::tables(&sim, &node).await.unwrap().len(), 1, "the others still work");
}

/// Column names say that the query ran, also when there is nothing to list.
#[tokio::test]
async fn typed_queries_name_their_columns_without_rows() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    sim.with(|s| s.machine_mut("s1r1").clickhouse.remote_servers.clear());
    assert!(system::replicas(&sim, &node).await.unwrap().is_empty());
    assert!(system::replication_queue(&sim, &node).await.unwrap().is_empty());
    assert!(system::tables(&sim, &node).await.unwrap().is_empty());
    assert!(system::clusters(&sim, &node).await.unwrap().is_empty());
    for call in sim.journal().0 {
        let columns = sim.query(&node, &Query::new(&call.text)).await.unwrap().columns;
        assert!(columns.len() >= 7, "{}: {columns:?}", call.text);
    }
}

#[tokio::test(start_paused = true)]
async fn a_responder_can_take_time_and_then_fail() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    sim.on_sql("OPTIMIZE ...", |ask, _| {
        ask.takes = 30 * SECOND;
        Err(Error::Sql { node: "s1r1".into(), code: Some(341), message: "it did not work".into() })
    });
    sim.on_script("backup", |ask, _| {
        ask.takes = 30 * SECOND;
        Err(Error::Exec { node: "s1r1".into(), status: "lost".into(), stderr: String::new() })
    });
    let optimize = |timeout| Query::new("OPTIMIZE TABLE a.b").with_timeout(timeout);
    let started = Instant::now();
    assert_eq!(code(sim.execute(&node, &optimize(60 * SECOND)).await), Some(341));
    assert_eq!(started.elapsed(), 30 * SECOND);
    let short = sim.execute(&node, &optimize(10 * SECOND)).await;
    assert!(matches!(short, Err(Error::Timeout { .. })), "{short:?}");
    assert_eq!(started.elapsed(), 40 * SECOND);

    let backup = |timeout| Script::new("backup", "x").with_timeout(timeout);
    assert!(matches!(sim.run(&node, &backup(60 * SECOND)).await, Err(Error::Exec { .. })));
    assert_eq!(started.elapsed(), 70 * SECOND);
    assert!(matches!(sim.run(&node, &backup(10 * SECOND)).await, Err(Error::Timeout { .. })));
    assert_eq!(started.elapsed(), 80 * SECOND);
}

#[tokio::test]
async fn a_responder_that_uses_the_cluster_is_told_so() {
    let sim = SimCluster::shape(1, 1).build();
    let inside = sim.clone();
    sim.on_sql("SELECT uptime()", move |_, _| {
        inside.with(|s| s.leader());
        Ok(Rows::default())
    });
    let (node, uptime) = (sim.node("s1r1"), Query::new("SELECT uptime()"));
    // Without the check this waits for ever, and so would this test.
    let panic = AssertUnwindSafe(sim.query(&node, &uptime)).catch_unwind().await.unwrap_err();
    let message = panic.downcast_ref::<&str>().copied().unwrap_or_default();
    assert!(message.contains("use the state that it was given"), "{message}");
    assert_eq!(sim.with(|s| s.leader()), Some(1), "the cluster still works");
}

/// A call that takes a while must see what happens to the node in that time.
#[tokio::test(start_paused = true)]
async fn a_slow_call_notices_that_the_node_goes_away() {
    let build = || {
        let sim = SimCluster::shape(1, 1).timing(Timing { traffic: 30 * SECOND, ..Timing::default() }).build();
        sim.on_sql("OPTIMIZE ...", |ask, _| {
            ask.takes = 30 * SECOND;
            Ok(Rows::default())
        });
        sim
    };
    let destroy = |sim: &SimCluster| sim.terminate(permit(&sim.node("s1r1"))).now_or_never().unwrap().unwrap();
    let change = |what: &str, sim: &SimCluster| match what {
        "destroyed" => destroy(sim),
        "cut off" => sim.with(|s| s.machine_mut("s1r1").reachable = false),
        _ => {
            let script = Script::new("restart", "systemctl restart clickhouse-server");
            assert!(sim.run(&sim.node("s1r1"), &script).now_or_never().unwrap().unwrap().success());
        }
    };
    for what in ["destroyed", "cut off", "restarted"] {
        let sim = build();
        let (node, optimize) = (sim.node("s1r1"), Query::new("OPTIMIZE TABLE a.b"));
        let (result, _) = meanwhile(&sim, sim.execute(&node, &optimize), |sim| change(what, sim)).await;
        assert!(matches!(result, Err(Error::Sql { code: None, .. })), "SQL while the node is {what}: {result:?}");
        let sim = build();
        let sleep = Script::new("wait", "sleep 30");
        let (result, _) = meanwhile(&sim, sim.run(&node, &sleep), |sim| change(what, sim)).await;
        // A script does not mind that ClickHouse restarts.
        assert_eq!(result.is_ok(), what == "restarted", "a script while the node is {what}: {result:?}");
    }

    let sim = build();
    let id = sim.node("s1r1").id;
    sim.detach_traffic(&id, 60 * SECOND).await.unwrap();
    let (result, at) = meanwhile(&sim, sim.attach_traffic(&id, 60 * SECOND), destroy).await;
    assert!(matches!(result, Err(Error::NotFound(_))) && at == 30, "{result:?} after {at} s");

    let sim = build();
    let id = sim.node("k1").id;
    let destroy = |sim: &SimCluster| sim.terminate(permit(&sim.node("k1"))).now_or_never().unwrap().unwrap();
    let (result, _) = meanwhile(&sim, sim.attach_traffic(&id, 60 * SECOND), destroy).await;
    assert!(result.is_err() && !sim.with(|s| s.machine("k1").in_traffic), "a machine that is gone gets no traffic");
}

#[tokio::test(start_paused = true)]
async fn a_machine_is_ready_when_it_can_be_reached() {
    let sim = SimCluster::shape(1, 1).timing(Timing { boot: 45 * SECOND, ..Timing::default() }).build();
    let launch = async |name: &str| sim.launch(&like(&sim, "s1r1", name)).await.unwrap().id;

    let id = launch("s1r2").await;
    let (result, _) = meanwhile(&sim, sim.wait_ready(&id, 300 * SECOND), |sim| {
        sim.terminate(permit(&sim.node("s1r2"))).now_or_never().unwrap().unwrap();
    })
    .await;
    assert!(matches!(result, Err(Error::NotFound(_))), "{result:?}");

    let id = launch("s1r3").await;
    sim.with(|s| s.machine_mut("s1r3").reachable = false);
    let result = sim.wait_ready(&id, 100 * SECOND).await;
    assert!(matches!(result, Err(Error::Timeout { .. })), "{result:?}");
    let (result, at) = meanwhile(&sim, sim.wait_ready(&id, 100 * SECOND), |sim| {
        sim.with(|s| s.machine_mut("s1r3").reachable = true);
    })
    .await;
    assert!(result.is_ok() && (10..=11).contains(&at), "{result:?} after {at} s");
}

/// A run that timed out or crashed leaves the switch under way. The next one waits for the rest.
#[tokio::test(start_paused = true)]
async fn traffic_switches_with_the_clock() {
    let sim = SimCluster::shape(1, 1).timing(Timing { traffic: 30 * SECOND, ..Timing::default() }).build();
    let id = sim.node("s1r1").id;
    let in_traffic = || sim.with(|s| s.machine("s1r1").in_traffic);
    let switch = async |on: bool, timeout: u32| {
        let started = Instant::now();
        let timeout = timeout * SECOND;
        let result = if on { sim.attach_traffic(&id, timeout).await } else { sim.detach_traffic(&id, timeout).await };
        (result.is_ok(), started.elapsed().as_secs())
    };
    for on in [false, true] {
        assert_eq!(switch(on, 10).await, (false, 10));
        assert_eq!(in_traffic(), !on, "it is not done yet");
        assert_eq!(switch(on, 60).await, (true, 20), "the rest of the 30 seconds");
        assert_eq!(in_traffic(), on);
        assert_eq!(switch(on, 60).await, (true, 0), "nothing left to do");
    }

    // The provider goes on with what a dead run has asked for.
    let node = id.clone();
    let dead = sim.run_until(CrashPoint::After(1), |sim| async move { sim.detach_traffic(&node, 60 * SECOND).await });
    assert!(dead.await.is_none() && in_traffic());
    tokio::time::advance(12 * SECOND).await;
    assert_eq!(switch(false, 60).await, (true, 18));

    // Someone else puts it back in the meantime.
    let (result, _) = meanwhile(&sim, switch(true, 100), |sim| {
        drop(sim.detach_traffic(&sim.node("s1r1").id, SECOND).now_or_never());
    })
    .await;
    assert!(!result.0 && !in_traffic(), "a switch that was undone is not a success");

    // The health check asks ClickHouse.
    stop(&sim, "s1r1", "clickhouse-server");
    assert_eq!(switch(true, 100).await, (false, 100));
    assert!(!in_traffic());
    sim.with(|s| s.machine_mut("s1r1").services.insert("clickhouse-server".into(), true));
    assert_eq!(switch(true, 100).await, (true, 0));
}

#[tokio::test]
async fn a_node_that_is_down_answers_nothing() {
    let sim = SimCluster::shape(1, 3).table("app.events", 1).build();
    let (node, version, script) = (sim.node("s1r1"), Query::new("SELECT version()"), Script::new("x", "true"));

    let systemctl = async |verb: &str| {
        let output = sim.run(&node, &Script::new("unit", format!("systemctl {verb} clickhouse-server"))).await.unwrap();
        (output.status, output.stdout.trim_end().to_owned())
    };
    assert_eq!(systemctl("stop").await, (0, String::new()));
    assert_eq!(systemctl("is-active").await, (3, "inactive".into()));
    assert!(sim.query(&node, &version).await.is_err(), "ClickHouse is stopped");
    systemctl("start").await;
    assert!(sim.query(&node, &version).await.is_ok());
    for (body, printed, status) in [("false\necho on", "on\n", 0), ("set -e\nfalse\necho on", "", 1)] {
        let output = sim.run(&node, &Script::new("x", body)).await.unwrap();
        assert_eq!((output.stdout.as_str(), output.status), (printed, status), "{body}");
    }

    sim.with(|s| s.machine_mut("s1r1").reachable = false);
    assert!(sim.query(&node, &version).await.is_err());
    assert!(sim.run(&node, &script).await.is_err());
    assert!(sim.put_file(&node, "/x", b"", 0o600, "root:root").await.is_err());
    assert_eq!(sim.check_cx().topology.nodes[0].state, NodeState::Running, "the provider cannot tell");
    assert_eq!(ask(&sim, "s1r2", "SELECT active_replicas FROM system.replicas").await, [[json!(2)]]);
}

#[tokio::test(start_paused = true)]
async fn lag_drains_with_the_clock() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    let see = async || {
        let replica = ask(&sim, "s1r2", "SELECT absolute_delay, queue_size FROM system.replicas").await.remove(0);
        (
            replica[0].as_u64().unwrap(),
            replica[1].as_u64().unwrap(),
            sim.with(|s| s.machine("s1r2").table("app.events").unwrap().rows()),
        )
    };
    sim.with(|s| s.lag("s1r2", 300 * SECOND, Some(60 * SECOND)));
    assert_eq!(see().await, (300, 1, 1000));
    tokio::time::advance(30 * SECOND).await;
    assert_eq!(see().await, (150, 1, 1000));

    assert!(matches!(sync(&sim, "s1r2", 10 * SECOND).await, Err(Error::Timeout { .. })));
    let started = Instant::now();
    sync(&sim, "s1r2", 60 * SECOND).await.unwrap();
    assert_eq!(started.elapsed(), 20 * SECOND, "10 of the last 30 seconds went to the first try");
    assert_eq!(see().await, (0, 0, 2000));

    sim.with(|s| s.lag("s1r2", 300 * SECOND, None));
    tokio::time::advance(3600 * SECOND).await;
    assert_eq!(see().await, (300, 1, 1000));
    assert!(sync(&sim, "s1r2", 60 * SECOND).await.is_err());
}

/// `SYSTEM SYNC REPLICA` guards the removal of a node, so a success must mean that the parts are here.
#[tokio::test(start_paused = true)]
async fn a_sync_never_succeeds_without_the_parts() {
    let rows = |sim: &SimCluster, node: &str| sim.with(|s| s.machine(node).table("app.events").unwrap().rows());
    let destroy = |sim: &SimCluster, node: &str| {
        sim.terminate(permit(&sim.node(node))).now_or_never().unwrap().unwrap();
    };

    // The only peers go away while a new replica fetches.
    let timing = Timing { fetch: 100 * SECOND, ..Timing::default() };
    let sim = SimCluster::shape(1, 2).table("app.events", 4).timing(timing).build();
    sim.launch(&like(&sim, "s1r2", "s1r3")).await.unwrap();
    copy_schema(&sim, "s1r1", "s1r3", true).await;
    let (result, at) = meanwhile(&sim, sync(&sim, "s1r3", 600 * SECOND), |sim| {
        ["s1r1", "s1r2"].iter().for_each(|node| destroy(sim, node));
    })
    .await;
    assert_eq!((code(result), at, rows(&sim, "s1r3")), (Some(159), 300, 0));

    // The same for a replica that lags.
    let lagging = || {
        let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
        sim.with(|s| s.lag("s1r2", 300 * SECOND, Some(60 * SECOND)));
        sim
    };
    let sim = lagging();
    let (result, at) = meanwhile(&sim, sync(&sim, "s1r2", 600 * SECOND), |sim| destroy(sim, "s1r1")).await;
    assert_eq!((code(result), at, rows(&sim, "s1r2")), (Some(159), 300, 1000));

    // Keeper loses its majority half way, and before.
    let sim = lagging();
    let lose_keeper = |sim: &SimCluster| ["k1", "k2"].iter().for_each(|node| stop(sim, node, "clickhouse-keeper"));
    let (result, at) = meanwhile(&sim, sync(&sim, "s1r2", 600 * SECOND), lose_keeper).await;
    assert_eq!((code(result), at <= 11), (Some(236), true));
    assert_eq!(code(sync(&sim, "s1r2", 600 * SECOND).await), Some(242));

    // The server gives up by itself. PULL does not wait at all.
    let sim = lagging();
    let events = |rest: &str| Query::new(format!("SYSTEM SYNC REPLICA app.events{rest}")).with_timeout(600 * SECOND);
    let started = Instant::now();
    let impatient = events("").setting("receive_timeout", 5);
    assert_eq!(code(sim.execute(&sim.node("s1r2"), &impatient).await), Some(159));
    assert_eq!(started.elapsed(), 5 * SECOND);
    sim.execute(&sim.node("s1r2"), &events(" PULL")).await.unwrap();
    assert_eq!((started.elapsed(), rows(&sim, "s1r2")), (5 * SECOND, 1000));
    sim.execute(&sim.node("s1r2"), &events(" LIGHTWEIGHT")).await.unwrap();
    assert_eq!((started.elapsed(), rows(&sim, "s1r2")), (60 * SECOND, 2000));
}

#[tokio::test]
async fn nothing_is_fetched_without_a_quorum() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    let rows = || sim.with(|s| s.machine("s1r2").table("app.events").unwrap().rows());
    ["k1", "k2"].iter().for_each(|node| stop(&sim, node, "clickhouse-keeper"));
    sim.with(|s| s.insert("s1r1", "app.events", 7));
    assert_eq!(rows(), 1000);
    sim.with(|s| s.machine_mut("k1").services.insert("clickhouse-keeper".into(), true));
    assert_eq!(rows(), 1007);
}

#[tokio::test(start_paused = true)]
async fn lag_never_loses_the_last_copy() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    for node in ["s1r1", "s1r2"] {
        sim.with(|s| s.lag(node, 300 * SECOND, Some(60 * SECOND)));
    }
    assert_eq!(
        ask(&sim, "s1r2", "SELECT absolute_delay, queue_size FROM system.replicas").await,
        [[json!(300), json!(1)]]
    );
    tokio::time::advance(60 * SECOND).await;
    for node in ["s1r1", "s1r2"] {
        assert_eq!(sim.with(|s| s.machine(node).table("app.events").unwrap().rows()), 2000, "{node}");
    }
}

#[tokio::test]
async fn a_read_only_replica_fetches_nothing() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).table("app.more", 1).build();
    let rows = || sim.with(|s| s.machine("s1r2").table("app.events").unwrap().rows());
    let readonly = "SELECT is_readonly FROM system.replicas WHERE table = 'events'";
    let set = |readonly: bool| {
        sim.with(|s| {
            let table = s.machine_mut("s1r2").clickhouse.table_mut("app.events").unwrap();
            table.replica.as_mut().unwrap().readonly = readonly;
        });
    };
    set(true);
    sim.with(|s| s.insert("s1r1", "app.events", 7));
    assert_eq!(rows(), 1000);
    assert_eq!(ask(&sim, "s1r2", readonly).await, [[json!(1)]]);
    assert_eq!(code(sync(&sim, "s1r2", SECOND).await), Some(242));
    set(false);
    assert_eq!(rows(), 1007);
    assert_eq!(ask(&sim, "s1r2", readonly).await, [[json!(0)]]);
    let more = "SELECT queue_size FROM system.replicas WHERE table = 'more'";
    assert_eq!(ask(&sim, "s1r2", more).await, [[json!(0)]], "nothing was written to the other table");
    // The same when its registration in Keeper is gone, but then it does not say so.
    sim.with(|s| {
        s.keeper.replicas.values_mut().for_each(|names| names.retain(|name| name != "s1r2"));
        s.insert("s1r1", "app.events", 7);
    });
    assert_eq!(rows(), 1007);
    assert_eq!(ask(&sim, "s1r2", readonly).await, [[json!(0)]]);
    assert_eq!(code(sync(&sim, "s1r2", SECOND).await), Some(999));
}

#[tokio::test(start_paused = true)]
async fn a_new_replica_fetches_from_its_peers() {
    let fetch = 100 * SECOND;
    let sim = SimCluster::shape(1, 2).table("app.events", 4).timing(Timing { fetch, ..Timing::default() }).build();
    sim.launch(&like(&sim, "s1r2", "s1r3")).await.unwrap();
    copy_schema(&sim, "s1r1", "s1r3", true).await;
    let rows = |node: &str| sim.with(|s| s.machine(node).table("app.events").unwrap().rows());
    assert_eq!(rows("s1r3"), 0);
    tokio::time::advance(50 * SECOND).await;
    assert_eq!(rows("s1r3"), 2000);
    sim.with(|s| s.insert("s1r1", "app.events", 7));
    assert_eq!((rows("s1r1"), rows("s1r2")), (4007, 4007), "a replica without a backlog gets it at once");
    sync(&sim, "s1r3", fetch).await.unwrap();
    assert_eq!(rows("s1r3"), 4007);
    assert_eq!(ask(&sim, "s1r3", "SELECT total_replicas FROM system.replicas").await, [[json!(3)]]);
}

#[tokio::test(start_paused = true)]
async fn parts_that_no_running_peer_has_never_arrive() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    // Written on s1r1 while s1r2 was away, and then s1r1 is lost.
    sim.with(|s| {
        s.machine_mut("s1r2").reachable = false;
        s.insert("s1r1", "app.events", 7);
    });
    sim.put_file(&sim.node("s1r1"), "/etc/x", b"x", 0o600, "root:root").await.unwrap();
    sim.terminate(permit(&sim.node("s1r1"))).await.unwrap();
    sim.with(|s| {
        let gone = s.machine("s1r1");
        assert!(gone.clickhouse.databases.is_empty() && gone.files.is_empty(), "the data goes with the machine");
        assert!(gone.services.is_empty() && !gone.in_traffic);
        s.machine_mut("s1r2").reachable = true;
    });
    tokio::time::advance(90 * SECOND).await;
    assert_eq!(sim.with(|s| s.machine("s1r2").table("app.events").unwrap().rows()), 1000);
    let queue = "SELECT queue_size, absolute_delay FROM system.replicas";
    assert_eq!(ask(&sim, "s1r2", queue).await, [[json!(1), json!(90)]]);
    assert!(sync(&sim, "s1r2", 60 * SECOND).await.is_err(), "it must not look like a success");
}

/// The path of a table holds its UUID, so a copied statement is refused without it.
#[tokio::test]
async fn a_copied_statement_needs_the_uuid() {
    let sim = SimCluster::shape(1, 2).table("app.events", 4).build();
    let show = "SELECT create_table_query FROM system.tables WHERE database = 'app'";
    let create = ask(&sim, "s1r1", show).await[0][0].as_str().unwrap().to_owned();
    sim.launch(&like(&sim, "s1r2", "s1r3")).await.unwrap();
    let new = sim.node("s1r3");
    sim.execute(&new, &Query::new("CREATE DATABASE app")).await.unwrap();
    assert_eq!(code(sim.execute(&new, &Query::new(create)).await), Some(36));
    let one_argument = "CREATE TABLE app.x UUID '11111111-1111-4111-8111-111111111111' (id UInt8) \
                        ENGINE = ReplicatedMergeTree('/x') ORDER BY id";
    assert_eq!(code(sim.execute(&new, &Query::new(one_argument)).await), Some(36));
    sim.execute(&new, &Query::new("DROP DATABASE app")).await.unwrap();
    copy_schema(&sim, "s1r1", "s1r3", true).await;
    assert_eq!(sim.with(|s| s.machine("s1r3").table("app.events").unwrap().rows()), 4000);
}

/// A new replica also learns of a part that its peers know of and never got. It must not look complete.
#[tokio::test(start_paused = true)]
async fn a_new_replica_knows_what_its_peers_wait_for() {
    let sim = SimCluster::shape(1, 2).table("app.events", 2).build();
    sim.with(|s| {
        s.machine_mut("s1r2").reachable = false;
        s.insert("s1r1", "app.events", 7);
    });
    sim.terminate(permit(&sim.node("s1r1"))).await.unwrap();
    sim.with(|s| s.machine_mut("s1r2").reachable = true);
    sim.launch(&like(&sim, "s1r2", "s1r3")).await.unwrap();
    copy_schema(&sim, "s1r2", "s1r3", true).await;
    assert!(sync(&sim, "s1r3", 60 * SECOND).await.is_err());
    let have = "SELECT queue_size FROM system.replicas";
    assert_eq!(ask(&sim, "s1r3", have).await, [[json!(1)]]);
    assert_eq!(sim.with(|s| s.machine("s1r3").table("app.events").unwrap().rows()), 2000);
}

/// What the simulator does not understand it must not pretend to have done.
#[tokio::test]
async fn a_statement_with_an_unknown_clause_is_not_answered() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let before = sim.with(|s| s.machine("s1r1").clickhouse.clone());
    for sql in [
        "CREATE USER x IDENTIFIED WITH bcrypt_password BY 'a'",
        "CREATE USER x IDENTIFIED WITH sha256_hash BY 'aa' SALT",
        "CREATE USER x HOST LOCAL",
        "CREATE USER x IDENTIFIED BY 'a' HOST LOCAL",
        "CREATE USER x DEFAULT ROLE reader",
        "CREATE USER x SETTINGS max_threads = 1",
        "CREATE USER x ON CLUSTER sim",
        "CREATE USER OR REPLACE x",
        "CREATE USER x, y",
        "CREATE ROLE x SETTINGS max_threads = 1",
        "CREATE ROLE x, y",
        "DROP USER x, y",
        "DROP ROLE x ON CLUSTER sim",
        "CREATE DATABASE x ENGINE = Replicated('/x', 's', 'r')",
        "CREATE DATABASE x UUID",
        "CREATE TABLE default.x (id UInt8) ENGINE = Memory",
        "CREATE TABLE default.x (id UInt8) ENGINE = MergeTreeish ORDER BY id",
        "CREATE TABLE default.x (id UInt8) ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 1 DAY",
        "CREATE TABLE default.x (id UInt8) ENGINE = MergeTree ORDER BY id AS SELECT 1",
        "CREATE TABLE default.x (id UInt8) ENGINE = MergeTree ORDER BY id ORDER BY id",
        "CREATE TABLE default.x (id UInt8) ENGINE = MergeTree ORDER BY id oops",
        "CREATE TABLE default.x (id UInt8) ENGINE = MergeTree ORDER BY id SETTINGS",
        "CREATE TABLE default.x (id UInt8) ENGINE = MergeTree ORDER BY id COMMENT nothing",
        "CREATE TABLE default.x UUID (id UInt8) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE default.x ON CLUSTER sim (id UInt8) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE default.x AS default.y",
        "SYSTEM SYNC REPLICA default.x FROM 'y'",
        "SYSTEM DROP REPLICA 'x' FROM SHARD 'y'",
        "EXPLAIN PLAN json = 1, optimize = 0, description = 0 SELECT 1 FROM system.tables WHERE 0",
        "EXPLAIN PLAN json = 1, optimize = 0, description = 0 SELECT 1 FROM system.tables UNION ALL SELECT 1 FROM app.x",
    ] {
        let result = sim.execute(&node, &Query::new(sql)).await;
        assert!(matches!(&result, Err(Error::Other(_))), "{sql}: {result:?}");
    }
    assert!(sim.with(|s| s.machine("s1r1").clickhouse == before), "one of them changed something");
}

/// A dropped table says goodbye in Keeper, and only for itself.
#[tokio::test]
async fn dropping_a_table_unregisters_its_replica() {
    let build = || SimCluster::shape(1, 2).table("app.events", 1).table("app.more", 1).table("web.hits", 1).build();
    let left = |sim: &SimCluster| {
        sim.with(|s| {
            let tables = s.machine("s1r1").clickhouse.tables();
            let paths = tables.filter_map(|(_, name, t)| Some((name.to_owned(), t.replica.as_ref()?.path.clone())));
            let both = paths.filter(|(_, path)| s.replicas_of(path).len() == 2);
            both.map(|(name, _)| name).collect::<Vec<_>>()
        })
    };
    let run = async |sim: &SimCluster, node: &str, sql: &str| {
        sim.execute(&sim.node(node), &Query::new(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    let sim = build();
    assert_eq!(left(&sim), ["events", "more", "hits"]);
    run(&sim, "s1r2", "DROP TABLE app.events SYNC").await;
    assert_eq!(left(&sim), ["more", "hits"]);
    run(&sim, "s1r2", "DROP DATABASE app SYNC").await;
    assert_eq!(left(&sim), ["hits"]);

    let active = sim.execute(&sim.node("s1r1"), &Query::new("SYSTEM DROP REPLICA 's1r2'")).await;
    assert_eq!(code(active), Some(305), "its machine still runs");

    // For a replica whose machine is gone, a peer does it.
    for (scope, expected) in
        [(" FROM TABLE app.events", &["more", "hits"][..]), (" FROM DATABASE app", &["hits"]), ("", &[])]
    {
        let sim = build();
        sim.terminate(permit(&sim.node("s1r2"))).await.unwrap();
        run(&sim, "s1r1", &format!("SYSTEM DROP REPLICA 's1r2'{scope}")).await;
        assert_eq!(left(&sim), expected, "{scope}");
    }
}

/// The parts of the cluster that a test about `DROP` looks at.
fn replicas(sim: &SimCluster, path: &str) -> BTreeMap<String, bool> {
    sim.with(|s| s.replicas_of(path))
}

fn path(sim: &SimCluster, table: &str) -> String {
    sim.with(|s| s.machine("s1r1").table(table).unwrap().replica.as_ref().unwrap().path.clone())
}

/// Without `SYNC` the server keeps the table for eight minutes, and only hides it.
#[tokio::test(start_paused = true)]
async fn a_plain_drop_keeps_the_place_of_the_replica() {
    // Until its session is over, a server that is lost would count as active. This one says goodbye.
    let timing = Timing { keeper_session: 30 * SECOND, ..Timing::default() };
    for drop in ["DROP TABLE app.events", "DROP DATABASE app"] {
        let sim = SimCluster::shape(1, 2).table("app.events", 1).timing(timing).build();
        let (path, node) = (path(&sim, "app.events"), sim.node("s1r2"));
        let uuid = sim.with(|s| s.machine("s1r2").table("app.events").unwrap().uuid.clone());
        let run = async |sql: &str| sim.execute(&node, &Query::new(sql)).await;
        let create = |uuid: &str| {
            format!(
                "CREATE TABLE app.events{uuid} (id UInt8) ENGINE = ReplicatedMergeTree('{path}', 's1r2') ORDER BY id"
            )
        };
        let same = format!(" UUID '{uuid}'");
        run(drop).await.unwrap();
        assert_eq!(ask(&sim, "s1r2", "SELECT name FROM system.tables WHERE database = 'app'").await, [[""; 0]; 0]);
        let dropped = ask(&sim, "s1r2", "SELECT database, table, uuid, engine FROM system.dropped_tables").await;
        assert_eq!(dropped, [["app", "events", &uuid, "ReplicatedMergeTree"]]);
        run("CREATE DATABASE IF NOT EXISTS app").await.unwrap();
        // It is not a table any more, so this neither finds it nor waits for it.
        run("DROP TABLE IF EXISTS app.events SYNC").await.unwrap();
        for wait in [479, 1] {
            assert_eq!(replicas(&sim, &path), BTreeMap::from([("s1r1".into(), true), ("s1r2".into(), false)]));
            assert_eq!(code(run(&create("")).await), Some(253), "{drop}");
            assert_eq!(code(run(&create(&same)).await), Some(57), "{drop}");
            // A restart changes nothing about that.
            sim.run(&node, &Script::new("restart", "systemctl restart clickhouse-server")).await.unwrap();
            tokio::time::advance(wait * SECOND).await;
        }
        assert_eq!(replicas(&sim, &path), BTreeMap::from([("s1r1".into(), true)]));
        run(&create(&same)).await.unwrap();
        assert_eq!(replicas(&sim, &path).len(), 2);
    }
}

/// `SYSTEM DROP REPLICA` makes room for a new table at once. Then the old one goes, and takes the keys of the new one.
#[tokio::test(start_paused = true)]
async fn a_late_drop_takes_the_keys_of_the_next_replica() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    let (path, node) = (path(&sim, "app.events"), sim.node("s1r2"));
    let create =
        format!("CREATE TABLE app.events (id UInt8) ENGINE = ReplicatedMergeTree('{path}', 's1r2') ORDER BY id");
    let forget = format!("SYSTEM DROP REPLICA 's1r2' FROM ZKPATH '{path}'");
    for sql in ["DROP TABLE app.events", &forget, &create] {
        sim.execute(&node, &Query::new(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    tokio::time::advance(479 * SECOND).await;
    assert_eq!(replicas(&sim, &path), BTreeMap::from([("s1r1".into(), true), ("s1r2".into(), true)]));
    tokio::time::advance(SECOND).await;
    assert_eq!(replicas(&sim, &path), BTreeMap::from([("s1r1".into(), true)]));
    let replica = system::replicas(&sim, &node).await.unwrap().remove(0);
    assert!(replica.zookeeper_exception.contains("No node"), "{replica:?}");
}

/// The table is hidden at once, and the answer comes when Keeper is back. Nothing leaves a Keeper that cannot be asked.
#[tokio::test(start_paused = true)]
async fn a_drop_with_sync_waits_for_keeper() {
    let keepers = |sim: &SimCluster, on: bool| {
        sim.with(|s| ["k1", "k2"].map(|k| s.machine_mut(k).services.insert("clickhouse-keeper".into(), on)));
    };
    for (drop, session) in [("DROP TABLE app.events", 0), ("DROP TABLE app.events", 30), ("DROP DATABASE app", 0)] {
        let timing = Timing { keeper_session: session * SECOND, ..Timing::default() };
        let sim = SimCluster::shape(1, 2).table("app.events", 1).timing(timing).build();
        sim.with(|s| s.add_local_table("s1r2", "web.local", 5));
        let (path, node) = (path(&sim, "app.events"), sim.node("s1r2"));
        let registered = |sim: &SimCluster| sim.with(|s| s.keeper.replicas[&path].contains("s1r2"));
        let run = async |sql: String| sim.execute(&node, &Query::new(sql).with_timeout(60 * SECOND)).await;
        keepers(&sim, false);
        run("DROP TABLE web.local SYNC".into()).await.unwrap();
        let started = Instant::now();
        let error = run(format!("{drop} SYNC")).await.unwrap_err();
        assert!(matches!(error, Error::Timeout { .. }) && started.elapsed() == 60 * SECOND, "{drop}: {error}");
        assert_eq!(ask(&sim, "s1r2", "SELECT name FROM system.tables WHERE database = 'app'").await, [[""; 0]; 0]);
        assert!(registered(&sim), "{drop}: a Keeper without a majority changed");
        // The server goes on without the caller.
        keepers(&sim, true);
        assert!(!registered(&sim), "{drop}");

        let sim = SimCluster::shape(1, 2).table("app.events", 1).timing(timing).build();
        keepers(&sim, false);
        let query = Query::new(format!("{drop} SYNC")).with_timeout(60 * SECOND);
        let (result, at) = meanwhile(&sim, sim.execute(&sim.node("s1r2"), &query), |sim| keepers(sim, true)).await;
        result.unwrap_or_else(|e| panic!("{drop}: {e}"));
        assert!((10..=11).contains(&at), "{drop}: after {at} s");
    }
    // Without `SYNC` nobody waits.
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    let path = path(&sim, "app.events");
    keepers(&sim, false);
    sim.execute(&sim.node("s1r2"), &Query::new("DROP TABLE app.events")).await.unwrap();
    tokio::time::advance(1000 * SECOND).await;
    assert!(sim.with(|s| s.keeper.replicas[&path].contains("s1r2")), "its time is over, but Keeper is away");
    keepers(&sim, true);
    assert_eq!(replicas(&sim, &path), BTreeMap::from([("s1r1".into(), true)]));
}

#[tokio::test]
async fn users_and_roles_do_not_mix() {
    const HASH: &str = "53336A676C64C1396553B2B7C92F38126768827C93B64D9142069C10EDA7A721";
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let run = async |sql: &str| sim.execute(&node, &Query::new(sql)).await;
    let show = async |secrets: bool| {
        let query = Query::new("SHOW ACCESS").setting("format_display_secrets_in_show_and_select", u8::from(secrets));
        let rows = sim.query(&node, &query).await.unwrap().rows;
        rows.iter().map(|row| row[0].as_str().unwrap().to_owned()).collect::<Vec<_>>()
    };
    for sql in [
        "CREATE USER ops IDENTIFIED BY 'topsecret'",
        "CREATE USER `a-b` NOT IDENTIFIED",
        "CREATE USER c",
        "CREATE ROLE ops",
        "CREATE USER IF NOT EXISTS ops",
        "CREATE ROLE IF NOT EXISTS ops",
    ] {
        run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (sql, expected) in [
        ("CREATE USER ops", 493),
        ("CREATE ROLE ops", 493),
        ("CREATE USER default", 495),
        ("CREATE USER IF NOT EXISTS default", 495),
        ("DROP USER default", 495),
        ("DROP USER IF EXISTS default", 495),
        ("DROP USER reader", 192),
        ("DROP ROLE c", 511),
        ("CREATE USER x IDENTIFIED WITH sha256_hash BY 'zz'", 36),
        ("CREATE USER x IDENTIFIED WITH sha256_hash BY 'ab'", 36),
    ] {
        assert_eq!(code(run(sql).await), Some(expected), "{sql}");
    }
    let hidden = [
        "CREATE USER `a-b` IDENTIFIED WITH no_password",
        "CREATE USER c IDENTIFIED WITH no_password",
        "CREATE USER default IDENTIFIED WITH plaintext_password SETTINGS PROFILE `default`",
        "CREATE USER ops IDENTIFIED WITH sha256_password",
        "CREATE ROLE ops",
    ];
    assert_eq!(show(false).await, hidden);
    assert_eq!(show(true).await, hidden, "the server does not allow it");
    sim.with(|s| s.machine_mut("s1r1").clickhouse.display_secrets = true);
    assert_eq!(show(false).await, hidden, "the query does not ask for it");
    let line = format!("CREATE USER ops IDENTIFIED WITH sha256_hash BY '{HASH}'");
    assert_eq!(show(true).await[3], line);

    // The statement that shows the hash makes the same user again, in upper case.
    run("DROP USER ops").await.unwrap();
    assert_eq!(ask(&sim, "s1r1", "SELECT name FROM system.roles").await, [[json!("ops")]], "the role stays");
    run(&line.replace(HASH, &HASH.to_lowercase())).await.unwrap();
    assert_eq!(show(true).await[3], line);
    run("DROP USER ops").await.unwrap();
    run("CREATE USER ops IDENTIFIED WITH sha256_password BY 'topsecret'").await.unwrap();
    let salted = show(true).await.remove(3);
    assert!(salted.contains("SALT '") && !salted.contains(HASH), "{salted}");
    run("DROP USER ops").await.unwrap();
    run(&salted).await.unwrap();
    assert_eq!(show(true).await[3], salted, "with its salt");
    run("DROP ROLE ops").await.unwrap();
    assert_eq!(ask(&sim, "s1r1", "SELECT name FROM system.users").await.len(), 4);
}

/// `remote_servers` is a file on each node. Nothing changes it when a machine comes or goes.
#[tokio::test]
async fn the_cluster_definition_is_a_file_on_each_node() {
    let sim = SimCluster::shape(2, 2).build();
    let members = async |node: &str| {
        let members = system::clusters(&sim, &sim.node(node)).await.unwrap();
        assert!(members.iter().all(|m| m.cluster == "sim" && m.port == 9000 && m.internal_replication));
        members.iter().map(|m| (m.shard_num, m.replica_num, m.is_local)).collect::<Vec<_>>()
    };
    assert_eq!(members("s2r1").await, [(1, 1, false), (1, 2, false), (2, 1, true), (2, 2, false)]);
    let host = "SELECT host_name, replica_num FROM system.clusters WHERE is_local";
    assert_eq!(ask(&sim, "s2r2", host).await, [[json!(sim.node("s2r2").host), json!(2)]]);

    sim.terminate(permit(&sim.node("s2r2"))).await.unwrap();
    sim.launch(&like(&sim, "s2r1", "s2r3")).await.unwrap();
    let expected = [(1, 1, false), (1, 2, false), (2, 1, false), (2, 2, false)];
    assert_eq!(members("s2r3").await, expected, "it copies the list and is not in it");
    sim.with(|s| {
        let host = s.machine("s2r3").host().to_owned();
        s.machine_mut("s2r3").clickhouse.remote_servers[1][1] = host;
    });
    assert_eq!(members("s2r3").await[3], (2, 2, false), "its name leads nowhere yet");
    let address = async || system::clusters(&sim, &sim.node("s2r3")).await.unwrap()[3].host_address.clone();
    assert_eq!(address().await, "");
    sim.point_name("s2r3.sim", &sim.node("s2r3").id).await.unwrap();
    assert_eq!(members("s2r3").await[3], (2, 2, true));
    assert_eq!(Some(address().await), sim.node("s2r3").address);
    assert_eq!(members("s2r1").await[2..], [(2, 1, true), (2, 2, false)]);
}

#[tokio::test]
async fn a_replica_name_must_be_free() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    sim.terminate(permit(&sim.node("s1r2"))).await.unwrap();
    sim.launch(&like(&sim, "s1r1", "s1r2")).await.unwrap();
    let show = Query::new("SELECT create_table_query FROM system.tables WHERE database = 'app'")
        .setting("show_table_uuid_in_table_create_query_if_not_nil", 1);
    let create = Query::new(sim.query(&sim.node("s1r1"), &show).await.unwrap().rows[0][0].as_str().unwrap());
    let new = sim.node("s1r2");
    sim.execute(&new, &Query::new("CREATE DATABASE app")).await.unwrap();
    let taken = sim.execute(&new, &create).await;
    assert!(matches!(taken, Err(Error::Sql { code: Some(253), .. })), "{taken:?}");
    sim.execute(&sim.node("s1r1"), &Query::new("SYSTEM DROP REPLICA 's1r2'")).await.unwrap();
    sim.execute(&new, &create).await.unwrap();
}

#[tokio::test]
async fn keeper_needs_a_majority() {
    let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
    let stop = |name: &str| sim.with(|s| s.machine_mut(name).services.insert("clickhouse-keeper".into(), false));
    let readonly = "SELECT is_readonly, is_session_expired FROM system.replicas";
    sim.with(|s| s.set_leader(3));
    stop("k3");
    assert_eq!(sim.with(|s| s.leader()), Some(1), "another member takes over");
    sim.with(|s| s.machine_mut("k3").services.insert("clickhouse-keeper".into(), true));
    assert_eq!(sim.with(|s| s.leader()), Some(1), "and stays when the old one is back");
    stop("k3");
    assert_eq!(ask(&sim, "s1r1", readonly).await, [[json!(0), json!(0)]]);
    stop("k2");
    assert_eq!(sim.with(|s| s.leader()), None);
    assert_eq!(ask(&sim, "s1r1", readonly).await, [[json!(1), json!(1)]]);
    let replica = system::replicas(&sim, &sim.node("s1r1")).await.unwrap().remove(0);
    assert_eq!((replica.is_readonly, replica.delay_secs, replica.active_replicas), (true, None, 0), "it cannot know");
    let active =
        sim.with(|s| s.replicas_of(&s.machine("s1r1").table("app.events").unwrap().replica.as_ref().unwrap().path));
    assert_eq!(active, BTreeMap::from([("s1r1".into(), false), ("s1r2".into(), false)]));
    // A voter that is gone still counts until it is removed.
    sim.with(|s| s.keeper.members.retain(|id, _| *id == 1));
    assert_eq!(sim.with(|s| s.leader()), Some(1));
}

/// `leader` looks at who is up at that moment, also in the middle of a change.
#[tokio::test]
async fn the_leader_is_one_that_is_up() {
    let sim = SimCluster::shape(1, 3).build();
    sim.with(|s| {
        s.set_leader(2);
        assert_eq!(s.leader(), Some(2));
        s.machine_mut("s1r2").reachable = false;
        assert_eq!(s.leader(), Some(1));
        s.machine_mut("s1r1").reachable = false;
        assert_eq!(s.leader(), None);
        s.machine_mut("s1r2").reachable = true;
        s.machine_mut("s1r1").reachable = true;
        assert_eq!(s.leader(), Some(2), "nobody has looked in between");
    });
}

#[tokio::test(start_paused = true)]
async fn the_provider_shows_changes_late() {
    let timing = Timing { topology_lag: 5 * SECOND, boot: 45 * SECOND, ..Timing::default() };
    let sim = SimCluster::shape(1, 1).colocated_keepers(1).timing(timing).build();
    let names = async || {
        let topology = sim.topology(&ClusterName::new("sim")).await.unwrap();
        topology.nodes.iter().map(|n| (n.name.clone(), n.shard.clone().unwrap(), n.state)).collect::<Vec<_>>()
    };
    let old = ("s1r1".to_owned(), "1".to_owned(), NodeState::Running);
    let new = ("s1r2".to_owned(), "1".to_owned(), NodeState::Pending);
    let launched = sim.launch(&like(&sim, "s1r1", "s1r2")).await.unwrap();
    assert_eq!(names().await, std::slice::from_ref(&old));
    tokio::time::advance(3 * SECOND).await;
    sim.set_tags(&launched.id, &BTreeMap::from([(tags::SHARD.into(), "2".into())])).await.unwrap();
    tokio::time::advance(3 * SECOND).await;
    assert_eq!(names().await, [old.clone(), new.clone()], "the new machine shows, with its first tags");
    tokio::time::advance(3 * SECOND).await;
    assert_eq!(names().await[1].1, "2");
    let ages = sim.with(|s| [s.machine("s1r1").launched_at, s.machine("s1r2").launched_at]);
    assert_eq!(ages[1].duration_since(ages[0]).as_secs(), 0);

    let too_soon = sim.wait_ready(&launched.id, 10 * SECOND).await;
    assert!(matches!(too_soon, Err(Error::Timeout { .. })), "{too_soon:?}");
    assert!(sim.query(&launched, &Query::new("SELECT version()")).await.is_err(), "it still boots");
    assert!(sim.run(&launched, &Script::new("x", "true")).await.is_err(), "it takes no commands yet");
    let started = Instant::now();
    sim.wait_ready(&launched.id, 60 * SECOND).await.unwrap();
    assert_eq!(started.elapsed(), (45 - 9 - 10) * SECOND);
    assert!(sim.query(&launched, &Query::new("SELECT version()")).await.is_ok());

    // It was launched 45 seconds before this one.
    let next = sim.launch(&like(&sim, "s1r1", "s1r3")).await.unwrap();
    assert_eq!(next.launched_at.unwrap().duration_since(ages[1]).as_secs(), 45);
    tokio::time::advance(6 * SECOND).await;
    sim.terminate(permit(&launched)).await.unwrap();
    assert_eq!(names().await[1].2, NodeState::Running, "a machine that is gone still shows for a while");
    tokio::time::advance(6 * SECOND).await;
    assert_eq!(names().await[1].2, NodeState::Terminated);
}

#[tokio::test]
async fn a_new_machine_is_like_the_one_it_copies() {
    let sim = SimCluster::shape(1, 1).build();
    sim.with(|s| {
        let model = s.machine_mut("s1r1");
        model.image = "ami-old".into();
        model.clickhouse.version = "25.3.1.1".into();
        model.tags.insert("team".into(), "data".into());
    });
    let launched = sim.launch(&like(&sim, "s1r1", "s1r2")).await.unwrap();
    assert_eq!((launched.name.as_str(), launched.image.as_deref()), ("s1r2", Some("ami-old")));
    assert_eq!((launched.tags["team"].as_str(), launched.replica.as_deref()), ("data", Some("s1r2")));
    assert_eq!(ask(&sim, "s1r2", "SELECT version()").await, [[json!("25.3.1.1")]]);
    assert!(!sim.with(|s| s.machine("s1r2").in_traffic), "nobody has attached it");
    let other = LaunchRequest { image: Some("ami-new".into()), ..like(&sim, "s1r1", "s1r3") };
    assert_eq!(sim.launch(&other).await.unwrap().image.as_deref(), Some("ami-new"));
}

#[tokio::test]
async fn a_used_token_gives_the_first_machine_even_when_it_is_gone() {
    let sim = SimCluster::shape(1, 1).build();
    let request = like(&sim, "s1r1", "s1r2");
    let first = sim.launch(&request).await.unwrap();
    sim.terminate(permit(&first)).await.unwrap();
    let again = sim.launch(&request).await.unwrap();
    assert_eq!((again.id, again.state), (first.id, NodeState::Terminated));
    let other = LaunchRequest { user_data: "made at 12:01".into(), ..request };
    assert!(sim.launch(&other).await.unwrap_err().to_string().contains("IdempotentParameterMismatch"));
    assert_eq!(sim.with(|s| s.machines.len()), 5, "s1r1, three Keepers and the first s1r2");
}

#[tokio::test(start_paused = true)]
async fn faults_hit_the_calls_they_name() {
    let sim = SimCluster::shape(1, 2).build();
    let (a, b) = (sim.node("s1r1"), sim.node("s1r2"));
    let create = |name: &str| Query::new(format!("CREATE DATABASE {name}"));
    let exists = |node: &str, name: &str| sim.with(|s| s.machine(node).clickhouse.databases.contains_key(name));

    sim.inject(On::next(Kind::Execute).matching("s1r2"), Fault::Fails("too many parts".into()));
    sim.execute(&a, &create("one")).await.unwrap();
    let error = sim.execute(&b, &create("one")).await.unwrap_err();
    assert!(error.to_string().contains("too many parts") && !exists("s1r2", "one"), "{error}");
    sim.execute(&b, &create("one")).await.unwrap();

    sim.inject(On::next(Kind::Execute).matching("DATABASE two"), Fault::ReplyLost);
    assert!(sim.execute(&a, &create("two")).await.is_err() && exists("s1r1", "two"), "it took effect");

    sim.inject(On::next(Kind::Execute).after(1).times(2), Fault::Hangs);
    let started = Instant::now();
    sim.execute(&a, &create("three")).await.unwrap();
    for name in ["four", "five"] {
        let hung = sim.execute(&a, &create(name).with_timeout(20 * SECOND)).await;
        assert!(matches!(hung, Err(Error::Timeout { .. })) && !exists("s1r1", name), "{hung:?}");
    }
    assert_eq!(started.elapsed(), 40 * SECOND);
    sim.execute(&a, &create("six")).await.unwrap();

    sim.inject(On::next(Kind::Run).matching("restart").always(), Fault::Exits(1, "Job failed".into()));
    for _ in 0..3 {
        let output = sim.run(&a, &Script::new("restart ClickHouse", "systemctl stop clickhouse-server")).await.unwrap();
        assert_eq!((output.status, output.stderr.as_str()), (1, "Job failed"));
    }
    assert!(sim.query(&a, &Query::new("SELECT version()")).await.is_ok(), "the script did not run");
    sim.assert_faults_used();

    // A call without a timeout of its own hangs until the caller gives up.
    sim.inject(On::next(Kind::Topology), Fault::Hangs);
    let cluster = ClusterName::new("sim");
    assert!(tokio::time::timeout(3600 * SECOND, sim.topology(&cluster)).await.is_err());
    assert_eq!(sim.journal().0.last().unwrap().outcome, Outcome::NoReply);

    sim.inject(On::next(Kind::Launch), Fault::Hangs);
    assert!(catch_unwind(AssertUnwindSafe(|| sim.assert_faults_used())).is_err(), "nothing was launched");
}

#[tokio::test]
async fn the_journal_tells_who_did_what() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let query = Query::new("SELECT name FROM system.databases\nWHERE name = {db:String}").param("db", "app");
    sim.query(&node, &query).await.unwrap();
    sim.put_file(&node, "/etc/x", b"s3cret", 0o600, "root:root").await.unwrap();
    sim.run(&node, &Script::new("start it", "systemctl start clickhouse-server")).await.unwrap();
    sim.detach_traffic(&node.id, SECOND).await.unwrap();
    let journal = sim.journal();
    journal.assert_order(&[
        "s1r1 query SELECT name",
        "s1r1 put_file /etc/x",
        "s1r1 run start it",
        "s1r1 detach_traffic",
    ]);
    assert_eq!(journal.count("name = 'app'"), 1, "a pattern may use the filled-in statement");
    assert_eq!(journal.count("name = {db:String}"), 1, "or the one that was sent");
    assert_eq!(journal.count("run systemctl start"), 1, "or the body of a script");
    journal.assert_nothing_destructive();
    let printed = journal.to_string();
    for text in [printed, format!("{journal:?}")] {
        assert!(!text.contains("s3cret") && !text.contains("'app'") && !text.contains("systemctl"), "{text}");
    }

    sim.clear_journal();
    sim.terminate(permit(&node)).await.unwrap();
    let journal = sim.journal();
    assert_eq!(journal.0.len(), 1);
    assert!(catch_unwind(AssertUnwindSafe(|| journal.assert_nothing_destructive())).is_err());
}

/// Migrations read the lock of the node operations with SQL.
#[tokio::test(start_paused = true)]
async fn sql_shows_the_keys_that_keephouse_keeps_in_keeper() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    sim.create(&sim.node("k1"), "/keephouse/sim/lock", "held").await.unwrap();
    let read = async |filter: &str| {
        let sql = format!("SELECT value, version FROM system.zookeeper WHERE {filter}");
        sim.query(&node, &Query::new(sql)).await.map(|rows| rows.rows)
    };
    assert_eq!(read("path = '/keephouse/sim' AND name = 'lock'").await.unwrap(), [[json!("held"), json!(0)]]);
    assert!(read("path = '/keephouse/other'").await.unwrap().is_empty());
    let code = |result: Result<_, Error>| match result {
        Err(Error::Sql { code, .. }) => code,
        other => panic!("{other:?}"),
    };
    assert_eq!(code(read("name = 'lock'").await), Some(36), "ClickHouse demands a path");
    sim.with(|s| ["k1", "k2"].map(|keeper| s.stop_machine(keeper)));
    let hangs = read("path = '/keephouse/sim'").await;
    assert!(matches!(hangs, Err(Error::Timeout { .. })), "{hangs:?}");
    let patient =
        Query::new("SELECT name FROM system.zookeeper WHERE path = '/'").with_timeout(Duration::from_secs(300));
    assert_eq!(code(sim.query(&node, &patient).await.map(|rows| rows.rows)), Some(999));
}

/// `assert_order` is about what the cluster did, not about what the caller heard.
#[tokio::test(start_paused = true)]
async fn order_is_what_the_cluster_did() {
    let build = || SimCluster::shape(1, 2).timing(Timing { traffic: 30 * SECOND, ..Timing::default() }).build();
    let ordered = |sim: &SimCluster| {
        let journal = sim.journal();
        catch_unwind(AssertUnwindSafe(|| journal.assert_order(&["s1r1 detach_traffic", "terminate"]))).is_ok()
    };
    let detach = async |sim: &SimCluster, timeout: u32| {
        let result = sim.detach_traffic(&sim.node("s1r1").id, timeout * SECOND).await;
        result.is_ok()
    };
    let terminate = async |sim: &SimCluster, node: &str| sim.terminate(permit(&sim.node(node))).await.unwrap();

    let sim = build();
    assert!(detach(&sim, 60).await);
    terminate(&sim, "s1r1").await;
    assert!(ordered(&sim));

    let sim = build();
    sim.inject(On::next(Kind::DetachTraffic), Fault::ReplyLost);
    assert!(!detach(&sim, 60).await);
    terminate(&sim, "s1r1").await;
    assert!(ordered(&sim), "it was done, only the reply was lost");

    let sim = build();
    sim.inject(On::next(Kind::DetachTraffic), Fault::Fails("throttled".into()));
    assert!(!detach(&sim, 60).await);
    terminate(&sim, "s1r1").await;
    assert!(!ordered(&sim), "nothing was detached");

    let sim = build();
    assert!(!detach(&sim, 10).await);
    terminate(&sim, "s1r1").await;
    assert!(!ordered(&sim), "connections were still open");

    let sim = build();
    tokio::join!(detach(&sim, 60), async {
        tokio::time::sleep(10 * SECOND).await;
        terminate(&sim, "s1r2").await;
    });
    assert!(!ordered(&sim), "it began first but was not done");

    // The caller dies right after the call and hears nothing.
    let sim = build();
    let node = sim.node("s1r1");
    let create = |sim: SimCluster| async move { sim.execute(&node, &Query::new("CREATE DATABASE one")).await };
    assert!(sim.run_until(CrashPoint::After(1), create).await.is_none());
    terminate(&sim, "s1r2").await;
    sim.journal().assert_order(&["CREATE DATABASE one", "terminate"]);

    // The provider goes on with the switch of a dead run, and the next run finds it done.
    for (later, expected) in [(10, false), (30, true)] {
        let sim = build();
        let id = sim.node("s1r1").id;
        let detach = |sim: SimCluster| async move { sim.detach_traffic(&id, 60 * SECOND).await };
        assert!(sim.run_until(CrashPoint::After(1), detach).await.is_none());
        tokio::time::advance(later * SECOND).await;
        assert_eq!(sim.traffic(&sim.node("s1r1").id).await.unwrap().left(), expected);
        terminate(&sim, "s1r1").await;
        assert_eq!(ordered(&sim), expected, "{later} seconds after it died");
    }
    // The same with a stop and a disk that nobody waited for.
    let timing = Timing { stop: 40 * SECOND, disk: 8 * SECOND, ..Timing::default() };
    let sim = SimCluster::shape(1, 1).timing(timing).build();
    let (node, name) = (sim.node("s1r1"), ClusterName::new("sim"));
    let disk = &node.data_disks.as_ref().unwrap()[0].id;
    assert!(sim.stop(&node.id, SECOND).await.is_err());
    sim.topology(&name).await.unwrap();
    tokio::time::advance(40 * SECOND).await;
    assert!(sim.detach_disk(&node.id, disk, SECOND).await.is_err());
    sim.set_tags(&node.id, &BTreeMap::new()).await.unwrap();
    tokio::time::advance(8 * SECOND).await;
    sim.attach_disk(&node.id, disk, 60 * SECOND).await.unwrap();
    let journal = sim.journal();
    journal.assert_order(&["s1r1 stop", "detach_disk", "attach_disk"]);
    for (earlier, later) in [("s1r1 stop", "topology"), ("detach_disk", "set_tags")] {
        let early = catch_unwind(AssertUnwindSafe(|| journal.assert_order(&[earlier, later])));
        assert!(early.is_err(), "`{earlier}` was still under way");
    }

    // A script that exits with an error has not done its work, whether it ran or was made to fail.
    let sim = build();
    sim.inject(On::next(Kind::Run).matching("backup"), Fault::Exits(1, "disk full".into()));
    for script in [Script::new("check", "exit 1"), Script::new("backup", "true")] {
        assert_eq!(sim.run(&sim.node("s1r1"), &script).await.unwrap().status, 1);
    }
    terminate(&sim, "s1r2").await;
    let journal = sim.journal();
    for earlier in ["run check", "run backup"] {
        assert!(catch_unwind(AssertUnwindSafe(|| journal.assert_order(&[earlier, "terminate"]))).is_err(), "{earlier}");
    }
}

#[tokio::test(start_paused = true)]
async fn traffic_has_every_state() {
    let sim = SimCluster::shape(1, 2).timing(Timing { traffic: 30 * SECOND, ..Timing::default() }).build();
    let id = sim.node("s1r1").id;
    let seen = async || sim.traffic(&id).await.unwrap();
    let registered = |traffic: Traffic, why: &str| match traffic {
        Traffic::Registered(text) => assert!(text.contains(why), "{text}"),
        other => panic!("{other:?}"),
    };
    assert_eq!(seen().await, Traffic::Serving);
    assert!(sim.detach_traffic(&id, SECOND).await.is_err());
    assert_eq!(seen().await, Traffic::Draining);
    sim.detach_traffic(&id, 60 * SECOND).await.unwrap();
    assert_eq!(seen().await, Traffic::Out);
    assert!(sim.attach_traffic(&id, SECOND).await.is_err());
    registered(seen().await, "health check has not passed yet");
    sim.attach_traffic(&id, 60 * SECOND).await.unwrap();
    assert_eq!(seen().await, Traffic::Serving);

    sim.with(|s| s.machine_mut("s1r1").traffic_problem = Some("not in the group for HTTPS".into()));
    registered(seen().await, "HTTPS");
    sim.with(|s| s.machine_mut("s1r1").traffic_problem = None);
    stop(&sim, "s1r1", "clickhouse-server");
    registered(seen().await, "unhealthy");
    assert_eq!(sim.traffic(&sim.node("s1r2").id).await.unwrap(), Traffic::Serving);

    sim.with(|s| s.has_load_balancer = false);
    assert_eq!(seen().await, Traffic::NoLoadBalancer);
    sim.terminate(permit(&sim.node("s1r1"))).await.unwrap();
    assert!(matches!(sim.traffic(&id).await, Err(Error::NotFound(_))));
}

/// A caller sends the same again after `NotSent`, and never after another error.
#[tokio::test(start_paused = true)]
async fn not_sent_means_that_nothing_ran() {
    let sim = SimCluster::shape(1, 2).build();
    let (up, down) = (sim.node("s1r1"), sim.node("s1r2"));
    sim.with(|s| s.machine_mut("s1r2").reachable = false);
    let create = Query::new("CREATE DATABASE one");
    let write = Script::new("write", "echo ran >> /tmp/ran");
    let not_sent = |what: &str, result: Result<(), Error>| match result {
        Err(Error::NotSent { node, .. }) => assert_eq!(node, "s1r2", "{what}"),
        other => panic!("{what}: {other:?}"),
    };
    not_sent("a query", sim.query(&down, &Query::new("SELECT version()")).await.map(drop));
    not_sent("a change", sim.execute(&down, &create).await);
    not_sent("a script", sim.run(&down, &write).await.map(drop));
    not_sent("a file", sim.put_file(&down, "/tmp/file", b"x", 0o600, "root:root").await);
    sim.with(|s| {
        let machine = s.machine("s1r2");
        assert!(machine.files.is_empty() && !machine.clickhouse.databases.contains_key("one"));
    });

    // The same as a fault, on a node that works.
    let ran = |sim: &SimCluster| {
        sim.with(|s| {
            let machine = s.machine("s1r1");
            (machine.files.contains_key("/tmp/ran"), machine.clickhouse.databases.contains_key("one"))
        })
    };
    for kind in [Kind::Execute, Kind::Run] {
        sim.inject(On::next(kind), Fault::NotSent("no route to host".into()));
    }
    assert!(matches!(sim.execute(&up, &create).await, Err(Error::NotSent { .. })));
    assert!(matches!(sim.run(&up, &write).await, Err(Error::NotSent { .. })));
    sim.assert_faults_used();
    assert_eq!(ran(&sim), (false, false));
    for kind in [Kind::Execute, Kind::Run] {
        sim.inject(On::next(kind), Fault::ReplyLost);
    }
    assert!(!matches!(sim.execute(&up, &create).await, Ok(()) | Err(Error::NotSent { .. })));
    assert!(!matches!(sim.run(&up, &write).await, Ok(_) | Err(Error::NotSent { .. })));
    assert_eq!(ran(&sim), (true, true));

    // It was there when the call began.
    let sleep = Script::new("wait", "sleep 30");
    let leaves = |sim: &SimCluster| sim.with(|s| s.machine_mut("s1r1").reachable = false);
    let (result, _) = meanwhile(&sim, sim.run(&up, &sleep), leaves).await;
    assert!(matches!(result, Err(Error::Exec { .. })), "{result:?}");
}

#[tokio::test(start_paused = true)]
async fn a_secret_statement_leaves_no_trace() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let secret = |sql: &str| Query::new(sql).secret();
    let create = secret("CREATE USER app IDENTIFIED BY 'hunter2'");
    sim.execute(&node, &create).await.unwrap();
    assert!(sim.with(|s| s.machine("s1r1").clickhouse.users.contains_key("app")));
    let mut errors = vec![sim.execute(&node, &create).await.unwrap_err()];
    assert!(matches!(errors[0], Error::Sql { code: Some(493), .. }), "{:?}", errors[0]);
    let slow = secret("SELECT sleep(3), 'hunter2'").with_timeout(SECOND);
    errors.push(sim.query(&node, &slow).await.unwrap_err());
    let parameter = secret("SELECT {v:String} FROM default.missing").param("v", "hunter2");
    errors.push(sim.query(&node, &parameter).await.unwrap_err());
    // The simulator does not know this one, and says which statement it was without the secret.
    let unknown = sim.query(&node, &secret("SELECT encrypt('aes', 'hunter2')")).await.unwrap_err();
    assert!(unknown.to_string().contains("SELECT encrypt("), "{unknown}");
    errors.push(unknown);
    for error in &errors {
        assert!(!format!("{error} {error:?}").contains("hunter2"), "{error:?}");
    }
    let journal = sim.journal();
    assert!(!format!("{journal} {journal:?}").contains("hunter2"), "{journal}");
    journal.assert_order(&["CREATE USER app"]);
}
