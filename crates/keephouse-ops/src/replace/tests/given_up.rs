//! A replacement that nobody wants to finish, and what `abandon` advises then.

use super::*;
use crate::begin::{abandon, begin_abandon};
use crate::scale::{begin_removal, remove};

async fn give_up(sim: SimCluster) -> Result<Vec<String>> {
    let begun = begin_abandon(sim.op_cx(), "test").await?;
    match abandon(&begun.cx, &begun.topology, &begun.operation).await {
        Ok(plan) => begun.execute(&plan).await.map(|()| plan.will_not),
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

async fn removed(sim: SimCluster, node: &str) -> Result<Vec<String>> {
    let begun = begin_removal(sim.op_cx(), node, "test", &Idle).await?;
    let policy = RemovalPolicy::default();
    match remove(&begun.cx, &begun.topology, &begun.operation, node, policy).await.map(|removal| removal.plan) {
        Ok(plan) => begun.execute(&plan).await.map(|()| plan.will_not),
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// With what a removal asks besides. Nothing waits for the new machine, and nobody else lists it.
fn local_disks() -> SimCluster {
    let sim = super::local_disks();
    sim.on_sql(crate::scale::QUEUES, |_, _| Ok(Rows::default()));
    sim.on_sql(crate::scale::LISTS, |_, _| Ok(Rows::default()));
    sim
}

/// How many calls the whole command makes, and the first one after the launch.
async fn calls(build: Build) -> (usize, usize) {
    let sim = build();
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    let calls = sim.journal().0;
    (calls.iter().position(|call| call.kind == Kind::Launch).unwrap() + 2, calls.len())
}

/// The old replica serves until the new one does. Up to there the new one can go again, whatever it has.
#[tokio::test(start_paused = true)]
async fn the_new_machine_can_go_as_long_as_it_has_no_clients() {
    let (first, last) = calls(local_disks).await;
    let (mut went, mut serves, mut was_leaving) = (0, 0, 0);
    for call in (first..last).step_by(11) {
        let sim = local_disks();
        let command = |sim| replaced(sim, "s1r1", RemovalPolicy::default());
        assert!(sim.run_until(CrashPoint::Before(call), command).await.is_none());
        tokio::time::advance(Duration::from_secs(3600)).await;
        let _story = Story(&sim, format!("killed before call {call}"));
        if live(&sim).len() < 4 {
            continue;
        }
        let new = sim.node("s1r4");
        if new.tags.get(SERVES).is_some_and(|id| !id.is_empty()) {
            // The old one may have been emptied by now.
            serves += 1;
            let refused = rules(removed(sim.clone(), "s1r4").await.map(drop));
            assert!(refused.iter().all(|rule| rule == "operation-in-progress"), "{refused:?}");
            assert_eq!(sim.journal().count("terminate"), 0);
            continue;
        }
        let refused = give_up(sim.clone()).await;
        let error = refused.unwrap_err().to_string();
        assert!(error.contains("remove it with `kh node remove s1r4`"), "{error}");

        // The removal may die too. Until it is over, nobody goes on with the replacement.
        let mut is_over = false;
        if went % 2 == 0 {
            let ended = sim.run_until(CrashPoint::Before(60 + 10 * went), |sim| removed(sim, "s1r4")).await;
            is_over = ended.is_some_and(|ended| ended.is_ok());
            tokio::time::advance(Duration::from_secs(3600)).await;
            if live(&sim).len() == 4 && sim.node("s1r4").phase == Phase::Retiring {
                assert_eq!(rules(command(sim.clone()).await), ["being-removed"]);
                assert_eq!(rules(give_up(sim.clone()).await.map(drop)), ["half-made"]);
                was_leaving += 1;
            }
        }
        // The machine may be gone, and Keeper still know its replica.
        if !is_over {
            removed(sim.clone(), "s1r4").await.unwrap();
        }
        match give_up(sim.clone()).await {
            Ok(_) => {}
            Err(error) => assert_eq!(rules(Err(error)), ["nothing-to-abandon"]),
        }
        assert_whole(&sim, &["s1r1", "s1r2", "s1r3"], 5);
        assert_eq!(members(&sim), [1, 2, 3]);
        assert!(sim.with(|s| s.keeper.replicas.values().all(|names| !names.contains("s1r4"))));
        went += 1;
    }
    assert!(went > 10 && serves > 3 && was_leaving > 3, "{went}, {serves} and {was_leaving}");
}

/// It has the name of the old one, and gets its data. So it is no node that can be removed.
#[tokio::test(start_paused = true)]
async fn a_machine_that_a_disk_moves_to_is_not_removed() {
    let (first, last) = calls(network_disks).await;
    let mut advice = [0, 0];
    for call in (first..last).step_by(17) {
        let sim = network_disks();
        let command = |sim| replaced(sim, "s1r1", RemovalPolicy::default());
        assert!(sim.run_until(CrashPoint::Before(call), command).await.is_none());
        tokio::time::advance(Duration::from_secs(3600)).await;
        let _story = Story(&sim, format!("killed before call {call}"));
        let topology = sim.op_cx().cloud.topology(&sim.op_cx().cluster).await.unwrap();
        let Some(new) = topology.live().find(|n| n.id.as_str() != "i-0001" && n.name == "s1r1").cloned() else {
            continue;
        };
        let refused = rules(removed(sim.clone(), new.id.as_str()).await.map(drop));
        assert!(refused.iter().all(|rule| rule == "operation-in-progress"), "{refused:?}");
        let has_disk = sim.with(|state| !state.machine(new.id.as_str()).disks.is_empty());
        if new.phase == Phase::Active {
            continue;
        }
        let said = match give_up(sim.clone()).await {
            Ok(will_not) => will_not.join("\n"),
            Err(error) => error.to_string(),
        };
        if has_disk {
            assert!(said.contains("Do not destroy it") && !said.contains("terminate"), "{said}");
        } else {
            assert!(said.contains(&format!("terminate {} at the provider", new.id)), "{said}");
        }
        assert!(!said.contains("kh node remove"), "{said}");
        advice[usize::from(has_disk)] += 1;
        assert!(sim.with(|state| state.machine(new.id.as_str()).is_live()));
        command(sim.clone()).await.unwrap();
        assert_whole(&sim, &["s1r1", "s1r2", "s1r3"], 5);
    }
    assert!(advice.iter().all(|times| *times > 2), "{advice:?}");
}
