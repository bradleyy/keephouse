//! Machines that are gone, and additions that never end.

use super::*;
use crate::testing::After;

/// The operator has given up what only the dead node had.
fn agreed() -> RemovalPolicy {
    RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() }
}

fn forget_the_dead(sim: &SimCluster) {
    sim.with(|state| state.machines.retain(|m| m.is_live()));
}

fn replica_is_forgotten(sim: &SimCluster, replica: &str) {
    assert!(sim.with(|state| state.keeper.replicas.values().all(|names| !names.contains(replica))), "{replica}");
}

/// Kill the command right before a call of this kind to this node.
async fn killed_before(build: impl Fn() -> SimCluster, roles: &NewRoles, node: &str, kind: Kind) -> SimCluster {
    let trial = build();
    added_with_lock(trial.clone(), roles.clone()).await.unwrap();
    let at = trial.journal().0.iter().position(|c| c.node == node && c.kind == kind).unwrap();
    let sim = build();
    let killed = sim.run_until(CrashPoint::Before(at + 1), |sim| added_with_lock(sim, roles.clone())).await;
    assert!(killed.is_none());
    sim
}

async fn an_hour_later() {
    tokio::time::advance(Duration::from_secs(3600)).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_goes_when_its_machine_was_destroyed_by_hand() {
    for is_forgotten in [false, true] {
        for both in [false, true] {
            let what = format!("forgotten: {is_forgotten}, both roles: {both}");
            let sim = if both { ready(SimCluster::shape(1, 3)) } else { shard_of(2) };
            let node = if both { "s1r3" } else { "k3" };
            sim.with(|state| state.terminate_machine(node));
            if is_forgotten {
                forget_the_dead(&sim);
            }
            an_hour_later().await;
            removed(sim.clone(), node, agreed()).await.unwrap_or_else(|error| panic!("{what}: {error}"));
            assert_eq!(members(&sim), [1, 2], "{what}");
            assert!(!live(&sim).contains(&node.to_owned()), "{what}");
            replica_is_forgotten(&sim, node);
            for server in ["s1r1", "s1r2"] {
                let (servers, keepers) = lists(&sim, server);
                assert!(!servers.iter().chain(&keepers).any(|host| host.starts_with(node)), "{what}: {server}");
            }

            // And it was the way to get a healthy cluster again.
            let roles = if both { NewRoles::Both { shard: "1".into() } } else { NewRoles::Keeper };
            added_with_lock(sim.clone(), roles).await.unwrap_or_else(|error| panic!("{what}: {error}"));
            assert_eq!(members(&sim).len(), 3, "{what}");
        }
    }
}

/// A member is named by its id in the messages about it, and its host may have nothing to do with its name.
#[tokio::test(start_paused = true)]
async fn a_forgotten_keeper_member_is_found_by_its_number() {
    let sim = shard_of(2);
    sim.with(|state| state.terminate_machine("k3"));
    forget_the_dead(&sim);
    let Err(Error::NotFound(what)) = planned_removal(&sim, "keeper-c").await.map(|_| ()) else {
        panic!("no such name")
    };
    assert!(what.contains("Keeper member 3 (k3.sim)"), "{what}");
    removed(sim.clone(), "3", RemovalPolicy::default()).await.unwrap();
    assert_eq!(members(&sim), [1, 2]);
}

/// Each of them would keep the other one there.
#[tokio::test(start_paused = true)]
async fn two_dead_nodes_can_go_one_after_the_other() {
    let sim = ready(SimCluster::shape(1, 4).separate_keepers(5));
    sim.with(|state| ["s1r4", "k5"].map(|node| state.terminate_machine(node)));
    sim.with(|state| state.stop_machine("s1r3"));
    // Nobody can ask s1r3 which replica it is, so it goes before the other one of its shard.
    for node in ["k5", "s1r3", "s1r4"] {
        an_hour_later().await;
        removed(sim.clone(), node, agreed()).await.unwrap_or_else(|error| panic!("{node}: {error}"));
    }
    assert_eq!(live(&sim), ["k1", "k2", "k3", "k4", "s1r1", "s1r2"]);
    assert_eq!(members(&sim), [1, 2, 3, 4]);

    // A healthy one has to stay while another one is dead.
    let sim = ready(SimCluster::shape(1, 3).separate_keepers(5));
    sim.with(|state| state.terminate_machine("k5"));
    an_hour_later().await;
    assert_eq!(rules(removed(sim.clone(), "s1r3", RemovalPolicy::default()).await), ["keeper-member-down"]);
    sim.with(|state| state.stop_machine("s1r2"));
    assert_eq!(
        rules(removed(sim.clone(), "s1r3", RemovalPolicy::default()).await),
        ["node-not-running", "keeper-member-down"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_died_while_it_was_added_is_replaced_by_one_with_new_names() {
    for both in [false, true] {
        let build = || if both { ready(SimCluster::shape(1, 3)) } else { shard_of(3) };
        let shard = "1".to_owned();
        let roles = if both { NewRoles::Both { shard } } else { NewRoles::Server { shard } };
        let sim = killed_before(build, &roles, "s1r4", Kind::AttachTraffic).await;
        let first = sim.node("s1r4");
        sim.with(|state| state.terminate_machine("s1r4"));

        an_hour_later().await;
        added_with_lock(sim.clone(), roles).await.unwrap_or_else(|error| panic!("{both}: {error}"));
        is_in_service(&sim, "s1r5");
        let second = sim.node("s1r5");
        assert_eq!(second.replica.as_deref(), Some("s1r5"));
        replica_is_forgotten(&sim, "s1r4");
        if both {
            assert_ne!(second.keeper_id, first.keeper_id);
            assert_eq!(members(&sim), [1, 2, 3, second.keeper_id.unwrap()], "the first one is a member no more");
        }
        let hosts: Vec<_> = ["s1r1", "s1r2", "s1r3", "s1r5"].map(|name| format!("{name}.sim")).into();
        assert_eq!(lists(&sim, "s1r1").0, hosts);
    }
}

/// After an hour the provider has no trace of it.
#[tokio::test(start_paused = true)]
async fn a_forgotten_half_made_machine_can_be_removed_and_replaced() {
    let roles = NewRoles::Both { shard: "1".into() };
    let sim = killed_before(|| ready(SimCluster::shape(1, 3)), &roles, "s1r4", Kind::AttachTraffic).await;
    let first = sim.node("s1r4").keeper_id;
    sim.with(|state| state.terminate_machine("s1r4"));
    forget_the_dead(&sim);
    an_hour_later().await;
    assert_eq!(rules(added_with_lock(sim.clone(), roles.clone()).await), ["keeper-member-down"]);
    removed(sim.clone(), "s1r4", agreed()).await.unwrap();
    assert_eq!(members(&sim), [1, 2, 3]);
    // The Keeper id is made from the real clock, for which no hour has passed.
    std::thread::sleep(Duration::from_millis(1100));
    added_with_lock(sim.clone(), roles).await.unwrap();
    assert_eq!(live(&sim).len(), 4);
    let second = sim.with(|state| state.machines.iter().map(|m| m.node().keeper_id).max().unwrap());
    assert_ne!(second, first);
}

/// Its bootstrap fails for good. It holds the operation's id, so nothing else can be done until it is gone.
#[tokio::test(start_paused = true)]
async fn an_addition_that_cannot_be_finished_can_be_given_up() {
    let roles = NewRoles::Both { shard: "1".into() };
    let build = async || {
        let sim = killed_before(|| ready(SimCluster::shape(1, 3)), &roles, "s1r4", Kind::Run).await;
        set(&sim, "s1r4", "boot-failure", "for good");
        sim.with(|state| state.machine_mut("s1r4").services.values_mut().for_each(|runs| *runs = false));
        an_hour_later().await;
        sim
    };
    let sim = build().await;
    added_with_lock(sim.clone(), roles.clone()).await.unwrap_err();
    let other = removed(sim.clone(), "s1r1", RemovalPolicy::default()).await;
    assert_eq!(rules(other), ["operation-in-progress"], "another node is none of its business");

    // Killed anywhere, and run again.
    for call in 1.. {
        let sim = build().await;
        let give_up = |sim| removed(sim, "s1r4", RemovalPolicy::default());
        let ended = sim.run_until(CrashPoint::Before(call), give_up).await;
        if ended.is_none() {
            tokio::time::advance(Duration::from_secs(120)).await;
            // It may have been at its end.
            match give_up(sim.clone()).await {
                Ok(()) => {}
                Err(Error::NotFound(_)) if !live(&sim).contains(&"s1r4".to_owned()) => {}
                Err(error) => panic!("killed before call {call}: {error}\n{}", sim.journal()),
            }
        }
        assert_eq!(live(&sim), ["s1r1", "s1r2", "s1r3"], "killed before call {call}");
        assert_eq!(members(&sim), [1, 2, 3]);
        if let Some(ended) = ended {
            ended.unwrap();
            assert!(call > 20, "it did next to nothing");
            break;
        }
    }

    // The next one starts afresh.
    removed(sim.clone(), "s1r4", RemovalPolicy::default()).await.unwrap();
    added_with_lock(sim.clone(), roles.clone()).await.unwrap();
    assert_eq!(live(&sim).len(), 4);
}

/// The first machine ends before the run has heard of it. Then the same run launches another one of that name.
#[tokio::test(start_paused = true)]
async fn the_leftovers_of_a_machine_are_not_those_of_its_successor() {
    let roles = NewRoles::Both { shard: "1".into() };
    let build = || {
        let sim = ready(SimCluster::shape(1, 3));
        sim.inject(On::next(Kind::Launch), Fault::ReplyLost);
        sim
    };
    let run = |sim: SimCluster| {
        let (world, roles) = (sim.clone(), roles.clone());
        let ends_at_once = async move {
            while world.journal().count("launch") == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            world.with(|state| state.terminate_machine("s1r4"));
        };
        async move { tokio::join!(added_with_lock(sim, roles), ends_at_once).0 }
    };
    let trial = build();
    run(trial.clone()).await.unwrap();
    let at = trial.journal().0.iter().position(|c| c.kind == Kind::AttachTraffic).unwrap();
    let sim = build();
    assert!(sim.run_until(CrashPoint::Before(at + 1), run).await.is_none());
    assert_eq!(sim.with(|state| state.machines.iter().filter(|m| m.name() == "s1r4").count()), 2);
    assert!(sim.with(|state| state.keeper.replicas.values().any(|names| names.contains("s1r4"))));
    an_hour_later().await;
    let topology = sim.op_cx().cloud.topology(&ClusterName::new("sim")).await.unwrap();
    assert!(half_made(&topology).is_empty(), "nothing is left of it that is not in use");
    added_with_lock(sim.clone(), roles.clone()).await.unwrap();
    assert_eq!(live(&sim), ["s1r1", "s1r2", "s1r3", "s1r4"]);
    is_in_service(&sim, "s1r4");
    assert_eq!(members(&sim).len(), 4);
    destroyed_nothing(&sim);
}

/// It has all data and a place in every list, and then the operator thinks again.
#[tokio::test(start_paused = true)]
async fn an_addition_that_is_nearly_finished_can_be_given_up_too() {
    let roles = NewRoles::Both { shard: "1".into() };
    let mut was_leaving = 0;
    for call in (1..).step_by(9) {
        let sim = killed_before(|| ready(SimCluster::shape(1, 3)), &roles, "s1r4", Kind::AttachTraffic).await;
        an_hour_later().await;
        let give_up = |sim| removed(sim, "s1r4", RemovalPolicy::default());
        let ended = sim.run_until(CrashPoint::Before(call), give_up).await;
        if ended.is_none() {
            tokio::time::advance(Duration::from_secs(120)).await;
            let is_there = live(&sim).contains(&"s1r4".to_owned());
            if is_there && sim.node("s1r4").phase == Phase::Retiring {
                was_leaving += 1;
                assert_eq!(rules(added_with_lock(sim.clone(), roles.clone()).await), ["being-removed"]);
            }
            match give_up(sim.clone()).await {
                Ok(()) => {}
                Err(Error::NotFound(_)) if !is_there => {}
                Err(error) => panic!("killed before call {call}: {error}\n{}", sim.journal()),
            }
        }
        assert_eq!(live(&sim), ["s1r1", "s1r2", "s1r3"], "killed before call {call}");
        assert_eq!(members(&sim), [1, 2, 3], "killed before call {call}");
        replica_is_forgotten(&sim, "s1r4");
        assert!(!lists(&sim, "s1r1").0.contains(&"s1r4.sim".to_owned()), "killed before call {call}");
        if let Some(ended) = ended {
            ended.unwrap();
            break;
        }
    }
    assert!(was_leaving > 5, "only {was_leaving} runs died in the middle");
}

/// The node is called otherwise than its replica, and Keeper has only the replica's name.
#[tokio::test(start_paused = true)]
async fn a_forgotten_node_with_another_name_is_found_by_its_replica() {
    let sim = shard_of(3);
    sim.with(|state| {
        state.machine_mut("s1r1").tags.insert(tags::NAME.into(), "prod-1".into());
        state.terminate_machine("prod-1");
    });
    forget_the_dead(&sim);
    let Err(Error::NotFound(what)) = removed(sim.clone(), "prod-1", RemovalPolicy::default()).await else {
        panic!("nobody knows that name")
    };
    assert!(what.contains("replica s1r1 of shard 1") && what.contains("with that name"), "{what}");
    removed(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    replica_is_forgotten(&sim, "s1r1");

    // Keeper also knows the host of each replica.
    let sim = shard_of(3);
    sim.with(|state| state.terminate_machine("s1r1"));
    forget_the_dead(&sim);
    set(&sim, "s1r2", "host-of-s1r1", "prod-1.example.com");
    removed(sim.clone(), "prod-1", RemovalPolicy::default()).await.unwrap();
    replica_is_forgotten(&sim, "s1r1");
}

/// What the command would do with a node is shown before anybody takes the lock.
#[tokio::test(start_paused = true)]
async fn a_look_at_a_removal_knows_a_half_made_machine() {
    let roles = NewRoles::Server { shard: "1".into() };
    let sim = killed_before(|| shard_of(2), &roles, "s1r3", Kind::Execute).await;
    let addition = sim.node("s1r3").operation.unwrap();
    let id = sim.node("s1r3").id;
    for node in ["s1r3", id.as_str()] {
        let look = preview_removal(&sim.op_cx(), node).await.unwrap();
        assert_eq!((look.resumed, look.operation.as_str()), (true, addition.as_str()), "{node}");
    }

    let sim = shard_of(3);
    let id = sim.node("s1r3").id;
    let look = preview_removal(&sim.op_cx(), id.as_str()).await.unwrap();
    assert_eq!((look.resumed, look.operation.kind(), look.operation.subject()), (false, REMOVE, "s1r3"));
    assert!(sim.with(|state| state.keeper.keys.is_empty()), "a look takes no lock");
}

/// Nobody has to stop the server of a half-made machine, as long as no other server knows of it.
#[tokio::test(start_paused = true)]
async fn a_half_made_server_that_somebody_uses_by_now_is_not_destroyed() {
    let roles = NewRoles::Server { shard: "1".into() };
    for is_used in [false, true] {
        let sim = killed_before(|| shard_of(3), &roles, "s1r4", Kind::Run).await;
        an_hour_later().await;
        let begun = begin_removal(sim.op_cx(), "s1r4", "test", &Idle).await.unwrap();
        let used: fn(&SimCluster) = |sim| {
            sim.with(|state| {
                state.machine_mut("s1r4").services.insert("clickhouse-server".into(), true);
                // It has made a table that replicates.
                for names in state.keeper.replicas.values_mut() {
                    names.insert("s1r4".into());
                }
            });
        };
        let events = After::new("mark-retiring:s1r4", &sim, if is_used { used } else { |_| {} });
        let begun = Begun { cx: OpCx { events: events.clone(), ..begun.cx }, ..begun };
        let policy = RemovalPolicy::default();
        let removal = remove(&begun.cx, &begun.topology, &begun.operation, "s1r4", policy).await.unwrap();
        let ended = begun.execute(&removal.plan).await;
        events.started();
        if is_used {
            let Err(Error::Halted { refusals, .. }) = &ended else { panic!("{ended:?}") };
            assert_eq!(refusals[0].rule, "runs-again", "{}", refusals[0]);
        } else {
            ended.unwrap();
        }
        assert_eq!(live(&sim).contains(&"s1r4".to_owned()), is_used);
    }
}
