//! Something starts the server again after the command has stopped it: a reboot, a package update, or a person.

use super::*;
use crate::testing::After;

fn starts_again(sim: &SimCluster) {
    sim.with(|state| {
        state.machine_mut("s1r1").services.insert("clickhouse-server".into(), true);
        // A client that knows its address.
        state.insert("s1r1", "app.events", 1000);
    });
}

async fn removed_while(sim: &SimCluster, step: &'static str) -> Result<()> {
    let begun = begin_removal(sim.op_cx(), "s1r1", "test", &Idle).await?;
    let events = After::new(step, sim, starts_again);
    let begun = Begun { cx: OpCx { events: events.clone(), ..begun.cx }, ..begun };
    let plan = remove(&begun.cx, &begun.topology, &begun.operation, "s1r1", RemovalPolicy::default()).await?.plan;
    let result = begun.execute(&plan).await;
    events.started();
    result
}

#[tokio::test(start_paused = true)]
async fn a_server_that_runs_again_is_not_destroyed() {
    let both = || {
        let sim = ready(SimCluster::shape(1, 4).colocated_keepers(4));
        sim.with(|state| state.set_leader(2));
        sim
    };
    let server = || shard_of(3);
    let cases: [(fn() -> SimCluster, _); 3] =
        [(both, "stop-clickhouse-server:s1r1"), (both, "remove-keeper:1"), (server, "stop-clickhouse-server:s1r1")];
    for (build, step) in cases {
        let sim = build();
        let refused = removed_while(&sim, step).await;
        let Err(Error::Halted { next, refusals }) = &refused else { panic!("after {step}: {refused:?}") };
        assert_eq!(next, "terminate:s1r1");
        assert_eq!(refusals[0].rule, "runs-again", "{}", refusals[0]);
        assert_eq!(sim.journal().count("terminate"), 0);
        assert!(sim.with(|state| state.machine("s1r1").runs("clickhouse-server")));

        // As the refusal says.
        removed(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        sim.with(|state| {
            for peer in ["s1r2", "s1r3"] {
                let table = state.machine(peer).table("app.events").unwrap();
                assert_eq!(table.parts.len(), 6, "{peer} lost what the server took at the end");
            }
        });
    }
}

/// A view that refreshes for hours can keep it busy.
#[tokio::test(start_paused = true)]
async fn a_new_server_that_is_too_busy_to_go_gets_no_clients() {
    let sim = shard_of(3);
    let id = crate::begin::OperationId::new(ADD, "shard 1").unwrap();
    sim.with(|state| {
        let machine = state.machine_mut("s1r3");
        machine.tags.insert(tags::OP_ID.into(), id.to_string());
        machine.tags.insert(tags::OP_LAUNCHED_BY.into(), id.to_string());
        machine.tags.insert(tags::OP_PHASE.into(), "joining".into());
        machine.in_traffic = false;
    });
    set(&sim, "s1r3", "queries", "1");
    let refused = removed(sim.clone(), "s1r3", RemovalPolicy::default()).await;
    let Err(Error::Halted { refusals, .. }) = &refused else { panic!("{refused:?}") };
    assert_eq!(refusals[0].rule, "still-busy");
    assert!(!sim.with(|state| state.machine("s1r3").in_traffic), "nobody has looked whether it has its data");
    assert!(!refusals[0].to_string().contains("got its clients back"), "{}", refusals[0]);
}
