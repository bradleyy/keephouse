//! Keeper sessions of the simulated servers: how long a loss takes to show, and what never shows.
//!
//! `tests/docker.rs` compares the same moments with real servers.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use keephouse_core::Error;
use keephouse_core::cloud::Cloud;
use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::sql::{Query, Sql};
use keephouse_server::system;
use keephouse_testkit::state::{KEEPER_UNIT, SERVER_UNIT, State, Timing};
use keephouse_testkit::{SimCluster, permit};
use tokio::time::{Instant, advance};

const SECOND: Duration = Duration::from_secs(1);

fn sim() -> SimCluster {
    let timing = Timing { keeper_session: 30 * SECOND, ..Timing::default() };
    SimCluster::shape(1, 2).table("app.events", 2).timing(timing).build()
}

async fn seen(sim: &SimCluster, node: &str) -> system::Replica {
    system::replicas(sim, &sim.node(node)).await.unwrap().remove(0)
}

/// Whether `s1r1` takes `s1r2` for active.
async fn peer_is_active(sim: &SimCluster) -> bool {
    seen(sim, "s1r1").await.replica_is_active["s1r2"]
}

const FORGET: &str = "SYSTEM DROP REPLICA 's1r2' FROM TABLE app.events";
const SYNC: &str = "SYSTEM SYNC REPLICA app.events";

/// The error code that `s1r1` gives, or 0, and after how many seconds.
async fn answer(sim: &SimCluster, sql: &str) -> (i32, u64) {
    let started = Instant::now();
    let code = match sim.execute(&sim.node("s1r1"), &Query::new(sql)).await {
        Ok(()) => 0,
        Err(Error::Sql { code: Some(code), .. }) => code,
        Err(other) => panic!("{sql}: {other}"),
    };
    (code, started.elapsed().as_secs())
}

async fn systemctl(sim: &SimCluster, node: &str, command: &str) {
    let script = Script::new("unit", format!("systemctl {command}"));
    assert!(sim.run(&sim.node(node), &script).await.unwrap().success());
}

fn switch(state: &mut State, node: &str, unit: &str, on: bool) {
    state.machine_mut(node).services.insert(unit.into(), on);
}

type Death = fn(&mut State);

#[tokio::test(start_paused = true)]
async fn a_dead_server_looks_active_until_its_session_is_over() {
    let deaths: [(&str, Death); 4] = [
        ("terminated", |s| s.terminate_machine("s1r2")),
        ("stopped", |s| s.stop_machine("s1r2")),
        ("killed", |s| switch(s, "s1r2", SERVER_UNIT, false)),
        ("cut off", |s| s.machine_mut("s1r2").reachable = false),
    ];
    for (what, dies) in deaths {
        let sim = sim();
        // The time counts from the loss, not from the last look.
        advance(100 * SECOND).await;
        sim.with(dies);
        for wait in [29, 1] {
            assert!(peer_is_active(&sim).await, "{what}");
            assert_eq!(answer(&sim, FORGET).await, (305, 0), "{what}");
            advance(wait * SECOND).await;
        }
        assert!(!peer_is_active(&sim).await, "{what}");
        assert_eq!(answer(&sim, FORGET).await, (0, 0), "{what}");
    }

    let terminated = sim();
    terminated.terminate(permit(&terminated.node("s1r2"))).await.unwrap();
    assert!(peer_is_active(&terminated).await);

    for command in ["stop clickhouse-server", "restart clickhouse-server"] {
        let sim = sim();
        sim.with(|s| s.timing.start = 10 * SECOND);
        let _ = tokio::time::timeout(SECOND, systemctl(&sim, "s1r2", command)).await;
        assert!(!peer_is_active(&sim).await, "{command}: a server that shuts down says goodbye");
    }
}

#[tokio::test(start_paused = true)]
async fn a_server_that_is_back_in_time_was_never_missed() {
    let sim = sim();
    for on in [false, true, false] {
        sim.with(|s| switch(s, "s1r2", SERVER_UNIT, on));
        advance(20 * SECOND).await;
        assert!(peer_is_active(&sim).await);
    }
    advance(10 * SECOND).await;
    assert!(!peer_is_active(&sim).await, "the second death counts from its own beginning");
}

#[tokio::test(start_paused = true)]
async fn without_a_leader_nobody_counts_the_time() {
    let sim = sim();
    sim.with(|s| s.terminate_machine("s1r2"));
    let keepers = |on: bool| sim.with(|s| ["k2", "k3"].map(|node| switch(s, node, KEEPER_UNIT, on)));
    keepers(false);
    advance(100 * SECOND).await;
    keepers(true);
    assert!(peer_is_active(&sim).await, "the new leader gives it the whole time once more");
    advance(30 * SECOND).await;
    assert!(!peer_is_active(&sim).await);
}

#[tokio::test(start_paused = true)]
async fn a_server_without_keeper_takes_a_while_to_say_so() {
    let sim = sim();
    let keepers = |on: bool| sim.with(|s| ["k2", "k3"].map(|node| switch(s, node, KEEPER_UNIT, on)));
    advance(100 * SECOND).await;
    keepers(false);
    let looks_fine = async || {
        let replica = seen(&sim, "s1r1").await;
        assert_eq!((replica.is_readonly, replica.is_session_expired), (false, false));
        assert_eq!((replica.total_replicas, replica.delay_secs), (0, None), "but it knows nothing");
        assert!(replica.zookeeper_exception.contains("Connection loss"), "{replica:?}");
    };
    looks_fine().await;
    let create = "CREATE TABLE app.more (`id` UInt64) ENGINE = ReplicatedMergeTree('/more', 'x') ORDER BY id";
    for (sql, code) in [(FORGET, 999), (SYNC, 999), (create, 999)] {
        keepers(true);
        keepers(false);
        advance(10 * SECOND).await;
        looks_fine().await;
        assert_eq!(answer(&sim, sql).await, (code, 20), "{sql}");
    }
    let replica = seen(&sim, "s1r1").await;
    assert_eq!((replica.is_readonly, replica.is_session_expired), (true, true));
    assert_eq!((replica.total_replicas, replica.delay_secs), (0, None));
    assert_eq!(replica.zookeeper_exception, "");
    assert_eq!([answer(&sim, FORGET).await, answer(&sim, SYNC).await], [(999, 0), (242, 0)]);

    keepers(true);
    let replica = seen(&sim, "s1r1").await;
    assert_eq!((replica.is_readonly, replica.total_replicas, replica.delay_secs), (false, 2, Some(0)));

    // One that starts now never had a session.
    keepers(false);
    systemctl(&sim, "s1r1", "restart clickhouse-server").await;
    assert!(seen(&sim, "s1r1").await.is_readonly);
}

/// Somebody removed them, or restored Keeper from an old copy.
#[tokio::test(start_paused = true)]
async fn keys_that_go_under_a_running_server_go_unnoticed() {
    let build = || SimCluster::shape(1, 2).table("app.events", 2).build();
    let lost = |sim: &SimCluster| sim.with(|s| std::mem::take(&mut s.keeper.replicas));
    let delay = async |sim: &SimCluster| {
        let sql = "SELECT absolute_delay FROM system.replicas";
        sim.query(&sim.node("s1r1"), &Query::new(sql)).await.unwrap().rows[0][0].as_u64().unwrap()
    };
    let sim = build();
    let keys = lost(&sim);
    advance(7 * SECOND).await;
    let replica = seen(&sim, "s1r1").await;
    assert_eq!((replica.is_readonly, replica.is_session_expired), (false, false));
    assert_eq!((replica.total_replicas, replica.delay_secs, replica.log_entries_behind), (0, None, None));
    assert!(replica.zookeeper_exception.contains("No node"), "{replica:?}");
    assert_eq!(answer(&sim, SYNC).await, (999, 0));
    assert_eq!(delay(&sim).await, 7);

    // It looks for them again when it has a new session, and when it starts.
    sim.with(|s| ["k1", "k2"].map(|node| switch(s, node, KEEPER_UNIT, false)));
    sim.with(|s| ["k1", "k2"].map(|node| switch(s, node, KEEPER_UNIT, true)));
    assert!(seen(&sim, "s1r1").await.is_readonly);
    assert_eq!(delay(&sim).await, 7);
    systemctl(&sim, "s1r1", "restart clickhouse-server").await;
    let replica = seen(&sim, "s1r1").await;
    assert!(replica.is_readonly && replica.zookeeper_exception.contains("No node"), "{replica:?}");
    assert!(delay(&sim).await > 1_700_000_000, "it was never in sync");

    sim.with(|s| s.keeper.replicas = keys);
    let replica = seen(&sim, "s1r1").await;
    assert_eq!((replica.is_readonly, replica.total_replicas, replica.delay_secs), (false, 2, Some(0)));
}
