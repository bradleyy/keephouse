//! `crash_everywhere` passes a sound operation and catches unsound ones.

#![allow(clippy::unwrap_used)]

use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures_util::FutureExt;
use keephouse_core::Error;
use keephouse_core::cloud::Cloud;
use keephouse_core::error::Result;
use keephouse_core::exec::NodeExec;
use keephouse_core::keeper::Keeper;
use keephouse_testkit::{CrashPoint, SimCluster, crash_everywhere, permit};

#[derive(Clone, Copy, PartialEq)]
enum Flaw {
    None,
    /// Asks for a change without looking whether an earlier run got it, whose reply was lost.
    AsksTwice,
    KeepsTheLock,
}

fn cluster() -> SimCluster {
    SimCluster::shape(1, 1).slow().build()
}

/// Take `k3` out of the ensemble and destroy it.
async fn remove_k3(sim: SimCluster, flaw: Flaw) -> Result<()> {
    let cx = sim.locked_cx("remove k3").await?;
    let topology = sim.topology(&cx.cluster).await?;
    let node = |name: &str| topology.nodes.iter().find(|n| n.name == name).unwrap();
    let is_member = async || Ok::<_, Error>(sim.members(node("k1")).await?.iter().any(|m| m.id == 3));
    if flaw == Flaw::AsksTwice || is_member().await? {
        sim.request_remove(node("k1"), 3).await?;
    }
    while is_member().await? {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    match sim.terminate(permit(node("k3"))).await {
        Ok(()) | Err(Error::NotFound(_)) => {}
        Err(error) => return Err(error),
    }
    if flaw != Flaw::KeepsTheLock {
        cx.lease.release().await?;
    }
    Ok(())
}

fn is_removed(sim: &SimCluster) {
    sim.with(|s| {
        assert_eq!(s.keeper.members.keys().collect::<Vec<_>>(), [&1, &2]);
        assert!(!s.machine("k3").is_live());
    });
    sim.journal().assert_order(&["keeper_create /keephouse/sim/lock", "keeper_remove 3", "k3 terminate"]);
}

#[tokio::test(start_paused = true)]
async fn a_sound_operation_survives_every_crash() {
    let sim = cluster();
    remove_k3(sim.clone(), Flaw::None).await.unwrap();
    let calls = sim.journal().0.len();
    let crashes = crash_everywhere(cluster, |sim| remove_k3(sim, Flaw::None), is_removed).await;
    // Before and after each call, and run again at once and an hour later.
    assert_eq!(crashes, 4 * calls);
}

#[tokio::test(start_paused = true)]
async fn each_flaw_is_caught() {
    for (flaw, expected) in
        [(Flaw::AsksTwice, "Bad arguments"), (Flaw::KeepsTheLock, "the last run ended and kept the lock")]
    {
        let run = crash_everywhere(cluster, |sim| remove_k3(sim, flaw), is_removed);
        let panic = AssertUnwindSafe(run).catch_unwind().await.unwrap_err();
        let message = panic.downcast_ref::<String>().unwrap();
        assert!(message.contains(expected), "{message}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_dead_caller_leaves_nothing_running() {
    const HOUR: Duration = Duration::from_secs(3600);
    let sim = SimCluster::shape(1, 1).build();
    let node = sim.node("s1r1");
    let files = || sim.with(|s| s.machine("s1r1").files.keys().cloned().collect::<Vec<_>>());
    let write = async |sim: &SimCluster, path: &str| sim.put_file(&node, path, b"", 0o600, "root:root").await;
    let work = |sim: SimCluster| {
        let (other, there) = (sim.clone(), node.clone());
        async move {
            // A task that lives on after its parent is dropped.
            tokio::spawn(async move {
                tokio::time::sleep(HOUR).await;
                let _ = other.put_file(&there, "/late", b"", 0o600, "root:root").await;
            });
            write(&sim, "/one").await?;
            write(&sim, "/two").await
        }
    };
    assert!(sim.run_until(CrashPoint::Before(2), work).await.is_none());
    tokio::time::sleep(2 * HOUR).await;
    assert_eq!(files(), ["/one"]);
    // A crash after the call keeps its effect.
    assert!(sim.run_until(CrashPoint::After(1), async |sim| write(&sim, "/two").await).await.is_none());
    assert_eq!(files(), ["/one", "/two"]);
}
