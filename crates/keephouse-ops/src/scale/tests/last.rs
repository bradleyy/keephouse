//! The last calls of an addition.

use super::*;

/// The node is in service, but the run did not hear of it. When it ended with an error, the operator would
/// run the command again, and that is a new operation.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_in_service_is_never_reported_as_failed() {
    let roles = NewRoles::Keeper;
    let build = || shard_of(1);
    let trial = build();
    added_with_lock(trial.clone(), roles.clone()).await.unwrap();
    let calls = trial.journal().0;
    let marks = calls.iter().rposition(|c| c.kind == Kind::SetTags).unwrap();
    let mut before: BTreeMap<&str, u32> = BTreeMap::new();
    let mut tried = 0;
    for (at, call) in calls.iter().enumerate() {
        let skip = before.entry(call.kind.as_str()).or_default();
        let nth = *skip;
        *skip += 1;
        if at + 12 < marks {
            continue;
        }
        for fault in [Fault::ReplyLost, Fault::Fails("not now".into()), Fault::Hangs] {
            let what = format!("{fault:?} at call {at}, `{call}`");
            let sim = build();
            sim.inject(On::next(call.kind).after(nth), fault);
            // Not every question has a limit of its own. The operator then kills the command.
            let limit = Duration::from_secs(24 * 3600);
            let first = tokio::time::timeout(limit, added_with_lock(sim.clone(), roles.clone())).await;
            let is_done =
                sim.with(|state| state.machines.iter().any(|m| m.name() == "k4" && m.tags[tags::OP_PHASE] == "active"));
            if let Ok(Err(error)) = &first {
                assert!(!is_done, "{what}: {error}\n{}", sim.journal());
            }
            if !matches!(first, Ok(Ok(()))) {
                tokio::time::advance(Duration::from_secs(300)).await;
                added_with_lock(sim.clone(), roles.clone()).await.unwrap_or_else(|error| panic!("{what}: {error}"));
            }
            assert_eq!(live(&sim), ["k1", "k2", "k3", "k4", "s1r1"], "{what}\n{}", sim.journal());
            is_in_service(&sim, "k4");
            tried += 1;
        }
    }
    assert!(tried > 36, "only {tried}");
}

/// Then nobody can say whether the node is in service, and the operator must not add another one blindly.
#[tokio::test(start_paused = true)]
async fn when_the_provider_goes_silent_the_operator_is_told_to_look() {
    let sim = shard_of(1);
    let world = sim.clone();
    let silence = async move {
        while world.journal().count("k4 set_tags") == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        world.inject(On::next(Kind::Topology).always(), Fault::Fails("not now".into()));
    };
    let (result, ()) = tokio::join!(added(sim.clone(), NewRoles::Keeper), silence);
    let error = result.unwrap_err().to_string();
    assert!(error.contains("whether k4 is marked") && error.contains("would begin another one"), "{error}");
}
