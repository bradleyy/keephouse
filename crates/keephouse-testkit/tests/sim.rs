//! What a call to the simulator does: answers, time, faults and the journal.

#![allow(clippy::unwrap_used)]

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use futures_util::FutureExt;
use keephouse_core::cloud::{Cloud, LaunchRequest};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, Error, NodeState, Role, tags};
use keephouse_testkit::state::Timing;
use keephouse_testkit::{Ask, CrashPoint, Fault, Kind, On, SimCluster, permit};
use serde_json::json;
use tokio::time::{Instant, advance};

const SECOND: Duration = Duration::from_secs(1);

fn version() -> Query {
    Query::new("SELECT version()")
}

fn create(name: &str) -> Query {
    Query::new(format!("CREATE DATABASE {name} UUID '11111111-1111-4111-8111-111111111111' ENGINE = Atomic"))
}

fn has(sim: &SimCluster, node: &str, database: &str) -> bool {
    sim.with(|s| s.machine(node).clickhouse.databases.contains_key(database))
}

fn one(value: &str) -> Rows {
    Rows { columns: vec!["x".into()], rows: vec![vec![json!(value)]] }
}

/// Answer `OPTIMIZE` after 30 seconds.
fn slow_optimize(sim: &SimCluster) {
    sim.on_sql("OPTIMIZE ...", |ask, _| {
        ask.takes = 30 * SECOND;
        Err(ask.sql_error(341, "it did not work"))
    });
}

#[tokio::test]
async fn shapes_are_healthy() {
    let keepers = |sim: &SimCluster| {
        let topology = sim.check_cx().topology;
        topology.with_role(Role::Keeper).map(|n| (n.name.clone(), n.keeper_id.unwrap())).collect::<Vec<_>>()
    };
    let named = |names: [&str; 3]| [(names[0].into(), 1), (names[1].into(), 2), (names[2].into(), 3)];
    let sim = SimCluster::shape(2, 2).table("app.events", 3).build();
    assert_eq!(keepers(&sim), named(["s1r1", "s1r2", "s2r1"]));
    sim.with(|s| {
        assert_eq!(s.leader(), Some(1));
        for node in ["s1r1", "s1r2", "s2r1", "s2r2"] {
            assert_eq!(s.machine(node).table("app.events").unwrap().rows(), 3000);
        }
    });
    assert_eq!(keepers(&SimCluster::shape(1, 2).build()), named(["k1", "k2", "k3"]));
}

/// What the simulator does not understand it must not pretend to have done.
#[tokio::test]
async fn an_unknown_statement_is_a_loud_error() {
    let sim = SimCluster::shape(1, 1).table("app.events", 1).build();
    let node = sim.node("s1r1");
    let before = sim.with(|s| s.machine("s1r1").clickhouse.clone());
    let unknown = [
        "SELECT elapsed\nFROM system.processes",
        "OPTIMIZE TABLE a.b FINAL",
        "CREATE DATABASE x ENGINE = Replicated('/x', 's', 'r')",
        "CREATE TABLE app.x UUID 'u' (`id` UInt8) ENGINE = MergeTree ORDER BY id AS SELECT 1",
        "SYSTEM DROP REPLICA 'x'",
        "SYSTEM SYNC REPLICA app.events",
    ];
    for sql in unknown {
        let error = sim.execute(&node, &Query::new(sql)).await.unwrap_err();
        assert!(matches!(error, Error::Other(_)) && error.to_string().contains(sql), "{error}");
    }
    let script = Script::new("free space", "true\ndf -h | tail -1");
    let error = sim.run(&node, &script).await.unwrap_err();
    assert!(error.to_string().contains("free space"), "{error}");
    assert!(sim.with(|s| s.machine("s1r1").clickhouse == before));

    let journal = sim.journal();
    let panic = catch_unwind(AssertUnwindSafe(|| journal.assert_all_answered())).unwrap_err();
    let message = panic.downcast_ref::<String>().unwrap();
    assert_eq!(message.matches("has no responder").count(), unknown.len() + 1, "{message}");
}

/// Errors end up in logs and in the output of failed tests.
#[tokio::test]
async fn errors_and_the_journal_repeat_no_secret() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    sim.on_sql("CREATE USER ...", |ask, query| Err(ask.sql_error(62, query.sql.clone())));
    let mut errors = vec![format!("{:?}", sim.run(&node, &Script::new("password", "set-password s3cret")).await)];
    for query in [
        Query::new("SELECT 1 WHERE {p:String}").param("p", "s3cret"),
        Query::new("CREATE USER app IDENTIFIED BY 's3cret'").secret(),
        Query::new("ALTER USER app IDENTIFIED BY 's3cret'").secret(),
    ] {
        errors.push(sim.execute(&node, &query).await.unwrap_err().to_string());
    }
    let journal = sim.journal();
    errors.push(format!("{journal} {journal:?}"));
    assert!(errors.iter().all(|error| !error.contains("s3cret")), "{errors:#?}");
    // A pattern may use what is not printed: the filled-in statement, and the body of a script.
    assert_eq!((journal.count("WHERE 's3cret'"), journal.count("run set-password")), (1, 1));
}

#[tokio::test]
async fn a_test_can_teach_it_statements_and_scripts() {
    let sim = SimCluster::shape(1, 2).build();
    let node = sim.node("s1r2");
    sim.on_sql("SELECT value FROM system.metrics WHERE ...", |ask, query| {
        Ok(one(&format!("{} of {}", query.params["m"], ask.machine().name())))
    });
    let query = Query::new("SELECT value -- now\n FROM system.metrics WHERE metric = {m:String}").param("m", "Merge");
    assert_eq!(sim.query(&node, &query).await.unwrap(), one("Merge of s1r2"));

    // The newest wins, also over what is built in.
    for name in ["old", "new"] {
        sim.on_sql("SELECT version()", move |_, _| Ok(one(name)));
    }
    assert_eq!(sim.query(&node, &version()).await.unwrap(), one("new"));

    let says = |text: &'static str| {
        move |_: &mut Ask, _: &Script| {
            Ok(Output { status: 0, stdout: text.into(), stderr: String::new(), truncated: false })
        }
    };
    sim.on_script("free space", says("by label"));
    sim.on_script("df ...", says("by body"));
    for (label, body, expected) in [("free space", "a | b", "by label"), ("free space", "df -h", "by body")] {
        assert_eq!(sim.run(&node, &Script::new(label, body)).await.unwrap().stdout, expected);
    }
}

#[tokio::test]
async fn a_responder_that_uses_the_cluster_is_told_so() {
    let sim = SimCluster::shape(1, 1).build();
    let inside = sim.clone();
    sim.on_sql("SELECT uptime()", move |_, _| Ok(one(&inside.node("s1r1").name)));
    let uptime = Query::new("SELECT uptime()");
    // Without the check this waits for ever, and so would this test.
    let panic = AssertUnwindSafe(sim.query(&sim.node("s1r1"), &uptime)).catch_unwind().await.unwrap_err();
    let message = panic.downcast_ref::<&str>().copied().unwrap_or_default();
    assert!(message.contains("use the state that it was given"), "{message}");
    assert_eq!(sim.with(|s| s.leader()), Some(1));
}

#[tokio::test]
async fn a_script_runs_line_by_line() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    sim.put_file(&node, "/x", b"text\n", 0o600, "root:root").await.unwrap();
    for (body, stdout, status) in [
        ("cat /x\ncat /missing\necho on", "text\non\n", 0),
        ("set -e\ncat /missing\necho on", "", 1),
        ("cat /missing\nexit 0\necho on", "", 0),
        ("rm -f /x\ncat /x", "", 1),
        ("systemctl stop nothing", "", 5),
    ] {
        let output = sim.run(&node, &Script::new("x", body)).await.unwrap();
        assert_eq!((output.stdout.as_str(), output.status), (stdout, status), "{body}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_responder_can_take_time_and_then_fail() {
    let sim = SimCluster::shape(1, 1).build();
    slow_optimize(&sim);
    let optimize = Query::new("OPTIMIZE TABLE a.b");
    let started = Instant::now();
    for (timeout, elapsed) in [(60, 30), (10, 40)] {
        let result = sim.execute(&sim.node("s1r1"), &optimize.clone().with_timeout(timeout * SECOND)).await;
        assert_eq!(matches!(result, Err(Error::Sql { code: Some(341), .. })), timeout == 60, "{result:?}");
        assert_eq!(matches!(result, Err(Error::Timeout { .. })), timeout == 10, "{result:?}");
        assert_eq!(started.elapsed(), elapsed * SECOND);
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_call_notices_that_the_node_goes_away() {
    for what in ["destroyed", "cut off", "restarted"] {
        let sim = SimCluster::shape(1, 1).build();
        slow_optimize(&sim);
        let (node, optimize) = (sim.node("s1r1"), Query::new("OPTIMIZE TABLE a.b"));
        let script = Script::new("wait", "sleep 30");
        let restart = Script::new("restart", "systemctl stop clickhouse-server\nsystemctl start clickhouse-server");
        let (sql, script, ()) = tokio::join!(sim.execute(&node, &optimize), sim.run(&node, &script), async {
            tokio::time::sleep(10 * SECOND).await;
            match what {
                "destroyed" => sim.with(|s| s.terminate_machine("s1r1")),
                "cut off" => sim.with(|s| s.machine_mut("s1r1").reachable = false),
                _ => assert!(sim.run(&node, &restart).await.unwrap().success()),
            }
        });
        assert!(matches!(sql, Err(Error::Sql { code: None, .. })), "{what}: {sql:?}");
        // A script does not mind that ClickHouse restarts.
        assert_eq!(script.is_ok(), what == "restarted", "{what}: {script:?}");
    }
}

/// A caller sends the same again after `NotSent`, and after no other error.
#[tokio::test]
async fn a_node_that_is_cut_off_gets_nothing() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    sim.with(|s| s.machine_mut("s1r1").reachable = false);
    for result in [
        sim.query(&node, &version()).await.map(drop),
        sim.execute(&node, &create("one")).await,
        sim.run(&node, &Script::new("x", "true")).await.map(drop),
        sim.put_file(&node, "/x", b"", 0o600, "root:root").await,
    ] {
        assert!(matches!(result, Err(Error::NotSent { .. })), "{result:?}");
    }
    assert!(!has(&sim, "s1r1", "one") && sim.with(|s| s.machine("s1r1").files.is_empty()));
    assert_eq!(sim.node("s1r1").state, NodeState::Running, "the provider cannot tell");
}

#[tokio::test]
async fn faults_hit_the_calls_they_name() {
    let sim = SimCluster::shape(1, 2).build();
    let (a, b) = (sim.node("s1r1"), sim.node("s1r2"));
    sim.inject(On::next(Kind::Execute).matching("s1r2"), Fault::Fails("too many parts".into()));
    sim.execute(&a, &create("one")).await.unwrap();
    let error = sim.execute(&b, &create("one")).await.unwrap_err();
    assert!(error.to_string().contains("too many parts") && !has(&sim, "s1r2", "one"), "{error}");
    sim.execute(&b, &create("one")).await.unwrap();

    sim.inject(On::next(Kind::Run).matching("stop").always(), Fault::Exits(1, "Job failed".into()));
    for _ in 0..2 {
        let output = sim.run(&a, &Script::new("stop it", "systemctl stop clickhouse-server")).await.unwrap();
        assert_eq!((output.status, output.stderr.as_str()), (1, "Job failed"));
    }
    sim.query(&a, &version()).await.unwrap();
    sim.assert_faults_used();
    sim.inject(On::next(Kind::Launch), Fault::Hangs);
    assert!(catch_unwind(AssertUnwindSafe(|| sim.assert_faults_used())).is_err());
}

#[tokio::test]
async fn a_lost_reply_keeps_the_effect() {
    let sim = SimCluster::shape(1, 1).build();
    sim.inject(On::next(Kind::Execute), Fault::ReplyLost);
    let error = sim.execute(&sim.node("s1r1"), &create("one")).await.unwrap_err();
    assert!(!matches!(error, Error::NotSent { .. }) && has(&sim, "s1r1", "one"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_call_that_hangs_changes_nothing() {
    let sim = SimCluster::shape(1, 1).build();
    sim.inject(On::next(Kind::Execute).after(1).times(2), Fault::Hangs);
    let started = Instant::now();
    for (at, name) in ["one", "two", "three", "four"].into_iter().enumerate() {
        let result = sim.execute(&sim.node("s1r1"), &create(name).with_timeout(20 * SECOND)).await;
        let hangs = [1, 2].contains(&at);
        assert_eq!(matches!(result, Err(Error::Timeout { .. })), hangs, "{result:?}");
        sim.with(|s| assert_eq!(s.machine_mut("s1r1").clickhouse.databases.remove(name).is_none(), hangs));
    }
    assert_eq!(started.elapsed(), 40 * SECOND);

    // Without a timeout of its own it hangs until the caller gives up.
    sim.inject(On::next(Kind::Topology), Fault::Hangs);
    let cluster = ClusterName::new("sim");
    assert!(tokio::time::timeout(3600 * SECOND, sim.topology(&cluster)).await.is_err());
}

/// Traffic takes 30 seconds to leave a node.
fn busy() -> SimCluster {
    SimCluster::shape(1, 2).timing(Timing { traffic: 30 * SECOND, ..Timing::default() }).build()
}

async fn detach(sim: &SimCluster, timeout: u32) -> bool {
    sim.detach_traffic(&sim.node("s1r1").id, timeout * SECOND).await.is_ok()
}

/// Whether the detach was done before the machine is destroyed now.
async fn in_order(sim: &SimCluster) -> bool {
    sim.terminate(permit(&sim.node("s1r2"))).await.unwrap();
    let journal = sim.journal();
    catch_unwind(AssertUnwindSafe(|| journal.assert_order(&["s1r1 detach_traffic", "terminate"]))).is_ok()
}

#[tokio::test(start_paused = true)]
async fn order_is_what_the_cluster_did() {
    let sim = busy();
    assert!(detach(&sim, 60).await && in_order(&sim).await);

    for (fault, expected) in [(Fault::ReplyLost, true), (Fault::Fails("throttled".into()), false)] {
        let sim = busy();
        sim.inject(On::next(Kind::DetachTraffic), fault);
        assert!(!detach(&sim, 60).await);
        assert_eq!(in_order(&sim).await, expected);
    }
    // It began first but was not done.
    let sim = busy();
    assert!(!detach(&sim, 10).await && !in_order(&sim).await);
}

#[tokio::test(start_paused = true)]
async fn the_provider_finishes_what_a_dead_run_began() {
    for (later, expected) in [(10, false), (30, true)] {
        let sim = busy();
        assert!(sim.run_until(CrashPoint::After(1), async |sim| detach(&sim, 60).await).await.is_none());
        advance(later * SECOND).await;
        assert_eq!(in_order(&sim).await, expected, "{later} s");
    }

    let timing = Timing { stop: 40 * SECOND, disk: 8 * SECOND, ..Timing::default() };
    let sim = SimCluster::shape(1, 1).timing(timing).build();
    let node = sim.node("s1r1");
    let disk = &node.data_disks.as_ref().unwrap()[0].id;
    assert!(sim.stop(&node.id, SECOND).await.is_err());
    advance(40 * SECOND).await;
    assert!(sim.detach_disk(&node.id, disk, SECOND).await.is_err());
    advance(8 * SECOND).await;
    sim.attach_disk(&node.id, disk, 60 * SECOND).await.unwrap();
    sim.journal().assert_order(&["s1r1 stop", "detach_disk", "attach_disk"]);
}

#[tokio::test]
async fn a_script_that_fails_has_not_done_its_work() {
    let sim = SimCluster::shape(1, 2).build();
    sim.inject(On::next(Kind::Run).matching("backup"), Fault::Exits(1, "disk full".into()));
    for script in [Script::new("check", "exit 1"), Script::new("backup", "true")] {
        assert_eq!(sim.run(&sim.node("s1r1"), &script).await.unwrap().status, 1);
    }
    sim.terminate(permit(&sim.node("s1r2"))).await.unwrap();
    let journal = sim.journal();
    for earlier in ["run check", "run backup"] {
        assert!(catch_unwind(AssertUnwindSafe(|| journal.assert_order(&[earlier, "terminate"]))).is_err(), "{earlier}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_provider_shows_changes_late() {
    let sim = SimCluster::shape(1, 1).colocated_keepers(1).build();
    sim.with(|s| s.timing.topology_lag = 5 * SECOND);
    let seen = async || {
        let topology = sim.topology(&ClusterName::new("sim")).await.unwrap();
        topology.nodes.into_iter().map(|n| (n.name, n.shard.unwrap(), n.state)).collect::<Vec<_>>()
    };
    let new = |shard: &str, state| ("s1r2".to_owned(), shard.to_owned(), state);
    let request = LaunchRequest {
        like: sim.node("s1r1").id,
        name: "s1r2".into(),
        tags: [(tags::ROLES.into(), "server".into())].into(),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: "one".into(),
    };
    let launched = sim.launch(&request).await.unwrap();
    assert_eq!(seen().await.len(), 1);
    advance(3 * SECOND).await;
    sim.set_tags(&launched.id, &[(tags::SHARD.into(), "2".into())].into()).await.unwrap();
    advance(3 * SECOND).await;
    assert_eq!(seen().await[1], new("1", NodeState::Running), "the new machine shows, with its first tags");
    advance(3 * SECOND).await;
    sim.terminate(permit(&launched)).await.unwrap();
    assert_eq!(seen().await[1], new("2", NodeState::Running));
    advance(6 * SECOND).await;
    assert_eq!(seen().await[1], new("2", NodeState::Terminated));
}
