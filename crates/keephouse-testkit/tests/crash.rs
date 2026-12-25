//! `crash_everywhere` passes a sound operation and catches each unsound one.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use keephouse_core::cloud::{Cloud, LaunchRequest};
use keephouse_core::error::Result;
use keephouse_core::lease::LEASE_TTL;
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState};
use keephouse_core::sql::{Query, Sql, literal};
use keephouse_core::{ClusterName, Error, Node, NodeState, Topology, tags};
use keephouse_server::system;
use keephouse_testkit::{CrashPoint, SimCluster, crash_everywhere, permit};

const LONG: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Copy, PartialEq)]
enum Flaw {
    None,
    /// A new token for every run.
    FreshToken,
    /// `CREATE TABLE` without looking whether the table is there.
    CreatesTwice,
    /// Takes "the old node is gone" to mean that everything is done.
    StopsAtOldNodeGone,
    /// Takes the list of machines for the truth. Only a second run that starts at once sees an old one.
    TrustsTheList,
    /// Forgets the old replica without waiting until Keeper has noticed that it is gone.
    ForgetsAtOnce,
    /// Sends one statement to a node that the simulator does not know, and ignores the error.
    IgnoresUnknown,
    /// Waits, call after call, for a machine that its own second run has made impossible to find.
    PollsForEver,
    /// Waits without any call.
    HangsForEver,
}

fn cluster() -> SimCluster {
    SimCluster::shape(1, 3).table("app.events", 4).slow().build()
}

/// Replace `s1r3`, which runs Keeper as well, by `s1r4`. A short stand-in for the real operation.
async fn replace(sim: SimCluster, flaw: Flaw) -> Result<()> {
    let name = ClusterName::new("sim");
    let topology = sim.topology(&name).await?;
    let old = topology.nodes.iter().find(|n| n.name == "s1r3").cloned().unwrap();
    if old.state == NodeState::Terminated {
        match flaw {
            Flaw::StopsAtOldNodeGone => return Ok(()),
            Flaw::PollsForEver => loop {
                let topology = sim.topology(&name).await?;
                if topology.live().any(|n| n.name == "s1r3") {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            },
            Flaw::HangsForEver => std::future::pending().await,
            _ => {}
        }
    }
    let peer = topology.find("s1r1").cloned().unwrap();
    let token = if flaw == Flaw::FreshToken { format!("{:?}", std::time::Instant::now()) } else { "s1r4".into() };
    let request = LaunchRequest {
        like: peer.id.clone(),
        name: "s1r4".into(),
        tags: BTreeMap::from([
            (tags::REPLICA.into(), "s1r4".into()),
            (tags::HOST.into(), "s1r4.sim".into()),
            (tags::ROLES.into(), "server".into()),
        ]),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: token,
    };
    let new = sim.launch(&request).await?;
    let new = sim.wait_ready(&new.id, LONG).await?;
    answers(&sim, &new).await?;

    sim.execute(&new, &Query::new("CREATE DATABASE IF NOT EXISTS app")).await?;
    let show = Query::new("SELECT create_table_query FROM system.tables WHERE database = 'app'")
        .setting("show_table_uuid_in_table_create_query_if_not_nil", 1);
    let create = sim.query(&peer, &show).await?.rows[0][0].as_str().unwrap().to_owned();
    let there = "SELECT count() FROM system.tables WHERE database = 'app' AND name = 'events'";
    if flaw == Flaw::CreatesTwice || sim.query(&new, &Query::new(there)).await?.rows[0][0] == 0 {
        sim.execute(&new, &Query::new(create)).await?;
    }
    sim.execute(&new, &Query::new("SYSTEM SYNC REPLICA app.events").with_timeout(LONG)).await?;
    sim.attach_traffic(&new.id, LONG).await?;
    if flaw == Flaw::IgnoresUnknown {
        let _ = sim.execute(&new, &Query::new("SYSTEM RELOAD DICTIONARIES")).await;
    }

    if old.state != NodeState::Terminated {
        // The list trails the truth, so a machine that it shows may be gone already.
        let trusts = flaw == Flaw::TrustsTheList;
        let gone_is_fine = |result| if !trusts && matches!(result, Err(Error::NotFound(_))) { Ok(()) } else { result };
        gone_is_fine(sim.detach_traffic(&old.id, LONG).await)?;
        gone_is_fine(sim.terminate(permit(&old)).await)?;
    }
    let active = async || {
        let replicas = system::replicas(&sim, &peer).await?;
        Ok::<_, Error>(replicas.iter().any(|r| r.replica_is_active.get("s1r3") == Some(&true)))
    };
    while flaw != Flaw::ForgetsAtOnce && active().await? {
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    sim.execute(&peer, &Query::new(format!("SYSTEM DROP REPLICA {}", literal("s1r3")))).await
}

/// A machine takes commands before its ClickHouse takes queries.
async fn answers(sim: &SimCluster, node: &Node) -> Result<()> {
    let wait = async {
        while sim.query(node, &Query::new("SELECT version()")).await.is_err() {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    };
    let what = format!("ClickHouse on {}", node.name);
    tokio::time::timeout(LONG, wait).await.map_err(|_| Error::Timeout { what, after: LONG })
}

fn replaced(sim: &SimCluster) {
    sim.with(|s| {
        let live: Vec<_> = s.machines.iter().filter(|m| m.is_live()).map(|m| m.name()).collect();
        assert_eq!(live, ["s1r1", "s1r2", "s1r4"]);
        for node in live {
            let machine = s.machine(node);
            assert!(machine.in_traffic, "{node} gets no traffic");
            let table = machine.table("app.events").unwrap();
            assert_eq!(table.rows(), 4000, "{node}");
            let replicas = s.replicas_of(&table.replica.as_ref().unwrap().path);
            assert_eq!(replicas.keys().collect::<Vec<_>>(), ["s1r1", "s1r2", "s1r4"]);
        }
    });
    sim.journal().assert_order(&["s1r4 attach_traffic", "s1r3 detach_traffic", "s1r3 terminate", "DROP REPLICA"]);
}

#[tokio::test(start_paused = true)]
async fn a_sound_operation_survives_every_crash() {
    let crashes = crash_everywhere(cluster, |sim| replace(sim, Flaw::None), replaced).await;
    // 20 calls, four of them to ask whether ClickHouse is up yet and four whether the old replica is still active. Each
    // is killed before and after, and run again at once and later.
    assert_eq!(crashes, 80);
}

#[tokio::test(start_paused = true)]
async fn each_flaw_is_caught() {
    let mut found = Vec::new();
    for flaw in [
        Flaw::FreshToken,
        Flaw::CreatesTwice,
        Flaw::StopsAtOldNodeGone,
        Flaw::TrustsTheList,
        Flaw::ForgetsAtOnce,
        Flaw::IgnoresUnknown,
        Flaw::PollsForEver,
        Flaw::HangsForEver,
    ] {
        let run = crash_everywhere(cluster, |sim| replace(sim, flaw), replaced);
        let message = match AssertUnwindSafe(run).catch_unwind().await {
            Ok(_) => "not caught".to_owned(),
            Err(panic) => panic.downcast_ref::<String>().cloned().unwrap_or_default(),
        };
        found.push((flaw, message));
    }
    for ((flaw, message), expected) in found.iter().zip([
        r#"left: ["s1r1", "s1r2", "s1r4", "s1r4"]"#,
        "the second run failed: ClickHouse on s1r4: Table app.events already exists",
        r#"left: ["s1r1", "s1r2", "s1r3", "s1r4"]"#,
        "the second run failed: machine i-0003 not found",
        "Can't drop replica: s1r3, because it's active",
        "calls without a responder:\ns1r4 (i-0004) execute SYSTEM RELOAD DICTIONARIES",
        "one run made 10000 calls and did not end; the next is topology",
        "a run did not end within 86400s",
    ]) {
        assert!(message.contains(expected), "{flaw:?}: {message}");
    }
}

/// Take `k3` out of the ensemble.
struct Leave;

/// Destroy `k3` once it has left.
struct Destroy;

fn k3(topology: &Topology) -> Option<&Node> {
    topology.live().find(|n| n.name == "k3")
}

#[async_trait]
impl Step for Leave {
    fn id(&self) -> &'static str {
        "leave"
    }
    fn title(&self) -> String {
        "Take k3 out of the Keeper ensemble".into()
    }
    fn danger(&self) -> Danger {
        Danger::Reversible
    }
    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let members = cx.keeper.members(topology.find("k1").unwrap()).await?;
        Ok(if members.iter().any(|m| m.id == 3) { StepState::Ready } else { StepState::Done })
    }
    async fn run(&self, cx: &OpCx) -> Result<()> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        cx.keeper.request_remove(topology.find("k1").unwrap(), 3).await?;
        // An accepted change takes a moment to show.
        while self.state(cx).await? == StepState::Ready {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        Ok(())
    }
}

#[async_trait]
impl Step for Destroy {
    fn id(&self) -> &'static str {
        "destroy"
    }
    fn title(&self) -> String {
        "Destroy k3".into()
    }
    fn danger(&self) -> Danger {
        Danger::Destructive
    }
    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        Ok(if k3(&topology).is_some() { StepState::Ready } else { StepState::Done })
    }
    async fn run(&self, cx: &OpCx) -> Result<()> {
        if let Some(node) = k3(&cx.cloud.topology(&cx.cluster).await?) {
            match cx.cloud.terminate(permit(node)).await {
                Ok(()) | Err(Error::NotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        while self.state(cx).await? == StepState::Ready {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        Ok(())
    }
}

/// A plan as `kh` runs it: under the lock, renewed at every step and while a step waits.
async fn remove_keeper(sim: SimCluster) -> Result<()> {
    let cx = sim.locked_cx("remove k3").await?;
    let plan =
        Plan { operation: "remove k3".into(), steps: vec![Box::new(Leave), Box::new(Destroy)], will_not: vec![] };
    let done = plan.execute(&cx).await;
    cx.lease.release().await?;
    done
}

fn keeper_removed(sim: &SimCluster) {
    sim.with(|s| {
        assert_eq!(s.keeper.members.keys().collect::<Vec<_>>(), [&1, &2]);
        assert!(s.has_quorum() && !s.keeper.lost_writes);
        assert!(!s.machine("k3").is_live());
    });
    sim.journal().assert_order(&["keeper_create /keephouse/sim/lock", "keeper_remove 3", "k3 terminate"]);
}

#[tokio::test(start_paused = true)]
async fn an_operation_under_the_lock_survives_every_crash() {
    let build = || SimCluster::shape(1, 1).slow().build();
    let started = tokio::time::Instant::now();
    let crashes = crash_everywhere(build, remove_keeper, keeper_removed).await;
    assert!(crashes > 80, "{crashes}");
    // A run that died left its key, so the next one had to wait.
    assert!(started.elapsed() > LEASE_TTL * 60, "{:?}", started.elapsed());

    // A plan marks its own end. Without one, the lock is held until somebody gives it back.
    let look = |sim: SimCluster| async move { sim.locked_cx("look around").await.map(drop) };
    let keeps_it = crash_everywhere(build, look, |_| {});
    let panic = AssertUnwindSafe(keeps_it).catch_unwind().await.unwrap_err();
    let message = panic.downcast_ref::<String>().unwrap();
    assert!(message.contains("the last run ended and kept the lock"), "{message}");
}

/// A run that is never killed can be wrong as well.
#[tokio::test(start_paused = true)]
async fn the_invariant_sees_the_run_that_was_never_killed() {
    let began = std::cell::Cell::new(tokio::time::Instant::now());
    let build = || {
        began.set(tokio::time::Instant::now());
        SimCluster::shape(1, 1).build()
    };
    let operation = |sim: SimCluster| async move {
        let node = sim.node("s1r1");
        sim.execute(&node, &Query::new("CREATE DATABASE IF NOT EXISTS one")).await
    };
    let seen = std::cell::RefCell::new(Vec::new());
    let look = |sim: &SimCluster| {
        let hours = began.get().elapsed().as_secs() / 3600;
        seen.borrow_mut().push((sim.journal().0.len(), hours));
    };
    crash_everywhere(build, operation, look).await;
    // Killed before the call: only the second run made one. Killed after it: both did. Each time once with the second
    // run at once, and once an hour later.
    assert_eq!(*seen.borrow(), [(1, 0), (1, 0), (1, 1), (1, 0), (2, 0), (1, 0), (2, 1), (1, 0)]);
}

#[tokio::test(start_paused = true)]
async fn a_dead_caller_leaves_nothing_running() {
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let databases = || sim.with(|s| s.machine("s1r1").clickhouse.databases.len());
    let before = databases();
    let work = |sim: SimCluster| {
        let node = node.clone();
        async move {
            let (other, there) = (sim.clone(), node.clone());
            // A task that lives on after its parent is dropped.
            tokio::spawn(async move {
                tokio::time::sleep(LONG).await;
                let _ = other.execute(&there, &Query::new("CREATE DATABASE late")).await;
            });
            sim.execute(&node, &Query::new("CREATE DATABASE one")).await?;
            sim.execute(&node, &Query::new("CREATE DATABASE two")).await
        }
    };
    assert!(sim.run_until(CrashPoint::Before(2), work).await.is_none());
    assert_eq!(databases(), before + 1);
    tokio::time::sleep(LONG * 2).await;
    assert_eq!(databases(), before + 1, "the spawned task acted after the crash");
    assert!(
        sim.run_until(CrashPoint::After(1), |sim| {
            let node = node.clone();
            async move { sim.execute(&node, &Query::new("CREATE DATABASE two")).await }
        })
        .await
        .is_none()
    );
    assert_eq!(databases(), before + 2, "a crash after the call keeps its effect");
}
