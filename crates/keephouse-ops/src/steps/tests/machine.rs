use std::time::Duration;

use keephouse_core::cloud::LaunchRequest;
use keephouse_core::guard::{RemovalPolicy, permit_removal};
use keephouse_core::plan::{Step, StepState};
use keephouse_core::{DiskKind, tags};
use keephouse_testkit::state::Machine;
use keephouse_testkit::{Fault, Kind, On, SimCluster};

use super::{blocked, state};
use crate::observe::{Service, observe_removal};
use crate::steps::*;
use crate::testing::{cluster, cluster_with_keepers, get, op, rules, run, says, set};

fn request(sim: &SimCluster, name: &str, disk: bool) -> LaunchRequest {
    let tags = [(tags::REPLICA, name.to_owned()), (tags::HOST, format!("{name}.sim")), (tags::ROLES, "server".into())];
    LaunchRequest {
        like: sim.node("s2r2").id,
        name: name.into(),
        tags: tags.map(|(k, v)| (k.to_owned(), v)).into(),
        user_data: String::new(),
        new_data_disk: disk,
        image: None,
        idempotency_token: String::new(),
    }
}

fn launch(sim: &SimCluster, name: &str) -> (Launch, Target) {
    let launch = Launch::new(request(sim, name, true), None, &op());
    let target = launch.target();
    (launch, target)
}

#[tokio::test(start_paused = true)]
async fn a_mark_waits_until_the_provider_shows_it() {
    let sim = cluster();
    sim.with(|state| state.timing.topology_lag = Duration::from_secs(30));
    let target = Target::of(&sim.node("s1r1"));
    let mark = Mark::retiring(target.clone(), &op());
    mark.run(&sim.op_cx()).await.unwrap();
    assert_eq!(state(&sim, &mark).await, StepState::Done);
    assert_eq!(state(&sim, &Mark::working(target.clone(), &op())).await, StepState::Ready);
    run(&sim, vec![Box::new(Mark::finished(target))]).await.unwrap();
    assert_eq!(sim.node("s1r1").operation.unwrap_or_default(), "");
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_died_is_launched_anew_and_a_name_is_used_once() {
    let sim = cluster();
    let (step, _) = launch(&sim, "s2r3");
    run(&sim, vec![Box::new(step)]).await.unwrap();
    sim.with(|state| state.terminate_machine("s2r3"));
    let (step, _) = launch(&sim, "s2r3");
    run(&sim, vec![Box::new(step)]).await.unwrap();
    let live = sim.with(|state| state.machines.iter().filter(|m| m.name() == "s2r3" && m.is_live()).count());
    assert_eq!(live, 1);

    let mut other = request(&sim, "s2r1", true);
    other.tags.insert(tags::REPLICA.into(), "another".into());
    assert_eq!(blocked(&sim, &Launch::new(other, None, &op())).await, ["name-taken"]);
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_cannot_be_copied_is_not() {
    let sim = cluster();
    let refusal = keephouse_core::Refusal::new("elastic-ip", "it has an address of its own");
    sim.with(|state| state.machine_mut("s2r2").mirror_blockers.push(refusal));
    assert_eq!(blocked(&sim, &launch(&sim, "s2r3").0).await, ["elastic-ip"]);
}

#[tokio::test(start_paused = true)]
async fn a_disk_is_formatted_only_when_it_is_new() {
    let sim = cluster();
    let (step, target) = launch(&sim, "s2r3");
    run(&sim, vec![Box::new(step), Box::new(WaitBoot::with_new_disk(target, &op()))]).await.unwrap();
    let permits = |sim: &SimCluster| sim.journal().count("put_file /var/lib/keephouse/format-permit");
    assert_eq!(permits(&sim), 1);

    // Nobody says that the disk is new, so nothing touches it and the installation goes on waiting.
    let sim = cluster();
    let (step, target) = launch(&sim, "s2r3");
    let boot = WaitBoot::new(target.clone());
    assert!(run(&sim, vec![Box::new(step), Box::new(boot)]).await.is_err());
    // It has come far enough to get the disk of another machine.
    assert_eq!(state(&sim, &WaitBoot::before_disk(target.clone())).await, StepState::Done);
    assert_eq!(state(&sim, &WaitBoot::new(target)).await, StepState::Ready);
    assert_eq!(permits(&sim), 0);

    // It is older than the operation, or a copy of another one.
    type Change = fn(&mut keephouse_testkit::state::Disk);
    let changes: [Change; 2] = [|disk| disk.created_at = Some(op().began()), |disk| disk.from_snapshot = Some(true)];
    for change in changes {
        let sim = cluster();
        let (step, target) = launch(&sim, "s2r3");
        run(&sim, vec![Box::new(step)]).await.unwrap();
        sim.with(|state| change(&mut state.machine_mut("s2r3").disks[0]));
        let boot = WaitBoot::with_new_disk(target, &op());
        assert_eq!(rules(run(&sim, vec![Box::new(boot)]).await), ["not-a-new-disk"]);
        assert_eq!(permits(&sim), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn an_installation_that_failed_is_tried_once_more() {
    let sim = cluster();
    let target = Target::of(&sim.node("s1r1"));
    set(&sim, "s1r1", "boot-failure", "no network");
    run(&sim, vec![Box::new(WaitBoot::new(target.clone()))]).await.unwrap();
    assert_eq!(get(&sim, "s1r1", "boot-tries").as_deref(), Some("1"));

    set(&sim, "s1r1", "boot-failure", "for good");
    let result = run(&sim, vec![Box::new(WaitBoot::new(target))]).await;
    assert_eq!(rules(result), ["installation-failed"]);
    assert_eq!(get(&sim, "s1r1", "boot-tries").as_deref(), Some("2"));
}

#[tokio::test(start_paused = true)]
async fn a_machine_in_use_is_not_switched_off() {
    let sim = cluster();
    let target = Target::of(&sim.node("s1r1"));
    assert_eq!(blocked(&sim, &PowerOff::new(target.clone())).await, ["server-running"]);

    // Its Keeper is needed, although its server is down.
    sim.with(|state| {
        state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false);
        state.machine_mut("s1r2").reachable = false;
    });
    let rules = blocked(&sim, &PowerOff::new(target)).await;
    assert!(rules.contains(&"keeper-quorum".to_owned()), "{rules:?}");
    assert!(rules.contains(&"identity-unknown".to_owned()), "s1r2 is silent too: {rules:?}");
}

#[tokio::test(start_paused = true)]
async fn a_disk_moves_only_from_a_machine_that_is_off_and_in_the_same_zone() {
    let sim = cluster();
    let from = sim.node("s1r1");
    let disk = from.data_disks.clone().unwrap().remove(0).id;
    let (step, to) = launch(&sim, "s2r3");
    run(&sim, vec![Box::new(step)]).await.unwrap();
    let step = MoveDisk::new(&disk, Target::of(&from), to);
    assert_eq!(blocked(&sim, &step).await, ["disk-in-use", "other-zone"]);
    sim.with(|state| {
        state.stop_machine("s1r1");
        let zone = state.machine("s1r1").zone.clone();
        state.machine_mut("s2r3").zone = zone;
    });
    assert_eq!(state(&sim, &step).await, StepState::Ready);
    run(&sim, vec![Box::new(step)]).await.unwrap();

    let sim = cluster();
    let from = sim.node("s1r1");
    let disk = from.data_disks.clone().unwrap().remove(0).id;
    sim.with(|state| state.machine_mut("s1r1").disks_unknown = true);
    let step = MoveDisk::new(disk, Target::of(&from), Target::of(&sim.node("s1r2")));
    assert!(blocked(&sim, &step).await.contains(&"disk-in-use".to_owned()), "nobody says that it is free");

    let sim = crate::testing::teach(SimCluster::shape(2, 2).local_disks());
    let from = sim.node("s1r1");
    let disk = from.data_disks.clone().unwrap().remove(0).id;
    let step = MoveDisk::new(disk, Target::of(&from), Target::of(&sim.node("s1r2")));
    assert!(blocked(&sim, &step).await.contains(&"local-disk".to_owned()));
}

#[tokio::test(start_paused = true)]
async fn a_name_that_the_provider_does_not_manage_is_for_the_operator() {
    let sim = cluster();
    let to = Target::of(&sim.node("s1r2"));
    sim.with(|state| state.manages_names = false);
    let result = run(&sim, vec![Box::new(MoveName::new("s1r1.sim", to.clone()))]).await;
    assert_eq!(rules(result), ["name-not-managed"]);
    // Once it has been moved by hand, the step is done.
    let id = sim.node("s1r2").id;
    sim.with(|state| state.names.insert("s1r1.sim".into(), id));
    run(&sim, vec![Box::new(MoveName::new("s1r1.sim", to.clone()))]).await.unwrap();
    assert!(MoveName::new("a'; reboot; '", to.clone()).state(&sim.op_cx()).await.is_err());
}

/// The resolver of a network remembers for a while that there was no such name.
#[tokio::test(start_paused = true)]
async fn nobody_asks_for_a_name_that_is_not_set_yet() {
    let sim = cluster();
    let to = Target::of(&sim.node("s1r2"));
    sim.on_script(RESOLVE_LABEL, |ask, script| {
        let is_set = ask.state.names.contains_key("s1r9.sim");
        assert!(is_set, "asked too early: {}", script.body);
        Ok(says(&format!("{} STREAM s1r9.sim\n", ask.state.machine("s1r2").address)))
    });
    run(&sim, vec![Box::new(MoveName::new("s1r9.sim", to))]).await.unwrap();
}

/// In Docker a machine has no address when a run was killed that had just taken it out of its network to give it the name.
#[tokio::test(start_paused = true)]
async fn a_name_moves_to_a_machine_that_has_no_address_at_the_moment() {
    let sim = cluster();
    let to = Target::of(&sim.node("s1r2"));
    sim.with(|state| state.machine_mut("s1r2").address.clear());
    run(&sim, vec![Box::new(MoveName::new("s1r1.sim", to))]).await.unwrap();
    assert!(sim.node("s1r2").address.is_some());
}

/// ClickHouse remembers addresses, and would go on talking to the old machine.
#[tokio::test(start_paused = true)]
async fn every_server_forgets_the_old_address_of_a_name() {
    let sim = cluster();
    let to = Target::of(&sim.node("s1r2"));
    run(&sim, vec![Box::new(MoveName::new("s1r1.sim", to))]).await.unwrap();
    for node in ["s1r1", "s1r2", "s2r1", "s2r2"] {
        assert_eq!(sim.journal().count(&format!("{node} execute SYSTEM DROP DNS CACHE")), 1, "{node}");
    }
}

#[tokio::test(start_paused = true)]
async fn terminate_needs_the_mark_of_this_operation() {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    let step = Terminate::new(&node, &op(), RemovalPolicy::default());
    assert_eq!(blocked(&sim, &step).await, ["not-retiring"]);
    let other = crate::begin::OperationId::new("remove", "s1r1").unwrap();
    run(&sim, vec![Box::new(Mark::retiring(Target::of(&node), &other))]).await.unwrap();
    assert_eq!(blocked(&sim, &step).await, ["not-retiring"], "somebody else retires it");
    run(&sim, vec![Box::new(Mark::retiring(Target::of(&node), &op()))]).await.unwrap();
    assert_eq!(blocked(&sim, &step).await, ["runs-again"], "nobody has stopped it");
    run(&sim, vec![Box::new(StopService::new(Target::of(&node), Service::Server, &op()))]).await.unwrap();
    assert_eq!(state(&sim, &step).await, StepState::Ready);
    assert_eq!(sim.journal().count("terminate"), 0);
}

/// A node marked for removal whose removal must be refused, and why.
async fn terminate_after(change: impl FnOnce(&SimCluster)) -> Vec<String> {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    run(&sim, vec![Box::new(Mark::retiring(Target::of(&node), &op()))]).await.unwrap();
    change(&sim);
    let step = Terminate::new(&node, &op(), RemovalPolicy::default());
    let rules = blocked(&sim, &step).await;
    assert!(run(&sim, vec![Box::new(step)]).await.is_err());
    assert_eq!(sim.journal().count("terminate"), 0);
    if rules != ["runs-again"] {
        return rules;
    }
    // Everything here counts too, but one that runs is refused for that alone.
    let cx = sim.op_cx();
    let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
    let seen = observe_removal(&cx, &topology, topology.find("s1r1").unwrap(), &op(), None).await.unwrap();
    permit_removal(&seen, &RemovalPolicy::default()).unwrap_err().into_iter().map(|refusal| refusal.rule).collect()
}

#[tokio::test(start_paused = true)]
async fn terminate_refuses_whatever_would_lose_data() {
    let rules = terminate_after(|sim| sim.with(|state| state.add_local_table("s1r1", "app.notes", 7))).await;
    assert_eq!(rules, ["unreplicated-data"]);
    let rules = terminate_after(|sim| set(sim, "s1r1", "pending", "buffer app.b")).await;
    assert_eq!(rules, ["rows-waiting"]);
    let rules = terminate_after(|sim| set(sim, "s1r1", "detached", "all_9_9_0")).await;
    assert_eq!(rules, ["unreplicated-data"], "a part that only this node has detached");
    for part in ["clone_all_9_9_0", "ignored_all_9_9_0"] {
        let rules = terminate_after(|sim| set(sim, "s1r1", "detached", part)).await;
        assert_eq!(rules, ["unreplicated-data"], "{part}: ClickHouse set it aside, and no peer has its rows");
    }
    let rules = terminate_after(|sim| {
        sim.with(|state| {
            state.lag("s1r2", Duration::from_secs(5), None);
            state.insert("s1r1", "app.events", 10);
        });
    });
    assert!(rules.await.contains(&"parts-only-here".to_owned()));
    let rules = terminate_after(|sim| sim.with(|state| state.machine_mut("s1r2").reachable = false)).await;
    assert!(!rules.is_empty(), "the only peer is dead");
    let rules = terminate_after(|sim| sim.with(|state| state.machine_mut("s1r1").reachable = false)).await;
    assert_eq!(rules, ["unknown-parts"], "nobody can ask it what it has");
    let rules = terminate_after(|sim| {
        sim.with(|state| {
            state.add_local_table("s1r1", "app.notes", 7);
            state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false);
        });
    });
    assert_eq!(rules.await, ["unknown-parts"], "it crashed, and its peers do not know the table");
}

#[tokio::test(start_paused = true)]
async fn terminate_never_hits_another_machine() {
    // Commands for it reach some other machine.
    let rules = terminate_after(|sim| {
        let id = sim.node("s2r2").id;
        set(sim, "s1r1", "own-id", id.as_str());
    });
    assert_eq!(rules.await, ["wrong-machine"]);
    // Two machines have their tags swapped.
    let rules = terminate_after(|sim| {
        sim.with(|state| {
            for (node, replica) in [("s1r1", "s1r2"), ("s1r2", "s1r1")] {
                let id = state.machines.iter().find(|m| m.host() == format!("{node}.sim")).unwrap().id.clone();
                state.machine_mut(id.as_str()).tags.insert(tags::REPLICA.into(), replica.into());
            }
        });
    });
    assert_eq!(rules.await, ["wrong-machine"]);
}

#[tokio::test(start_paused = true)]
async fn terminate_after_a_move_needs_the_disk_to_be_in_use() {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    let disk = node.data_disks.clone().unwrap().remove(0).id;
    let mark = Mark::retiring(Target::of(&node), &op());
    run(&sim, vec![Box::new(mark)]).await.unwrap();
    sim.with(|state| state.stop_machine("s1r1"));
    let step = Terminate::new(&node, &op(), RemovalPolicy::default()).after_moving(disk);
    assert!(!blocked(&sim, &step).await.is_empty(), "the disk is still on it");
}

/// s1r1 is off and its disk is on s2r1. What it has besides that is up to `change`.
async fn terminate_after_moving(change: impl FnOnce(&mut Machine)) -> StepState {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    let disk = node.data_disks.clone().unwrap().remove(0).id;
    run(&sim, vec![Box::new(Mark::retiring(Target::of(&node), &op()))]).await.unwrap();
    sim.with(|state| {
        state.stop_machine("s1r1");
        change(state.machine_mut("s1r1"));
        let moved = state.machine_mut("s1r1").disks.remove(0);
        state.machine_mut("s2r1").disks.push(moved);
    });
    state(&sim, &Terminate::new(&node, &op(), RemovalPolicy::default()).after_moving(disk)).await
}

#[tokio::test(start_paused = true)]
async fn a_second_disk_does_not_go_with_the_machine() {
    let disk = |machine: &mut Machine, kind| {
        let mut more = machine.disks[0].clone();
        (more.id, more.kind) = ("vol-more".into(), kind);
        machine.disks.push(more);
    };
    assert_eq!(terminate_after_moving(|_| ()).await, StepState::Ready);
    let more = terminate_after_moving(|machine| disk(machine, DiskKind::Network)).await;
    let StepState::Blocked(refusals) = more else { panic!("it is {more:?}") };
    assert_eq!(refusals[0].rule, "disk-left");
    assert!(refusals[0].reason.contains("vol-more"), "{refusals:?}");
    // The machine has been off, so this one is empty.
    let local = terminate_after_moving(|machine| disk(machine, DiskKind::Local)).await;
    assert_eq!(local, StepState::Ready);
    let unknown = terminate_after_moving(|machine| machine.disks_unknown = true).await;
    assert!(matches!(&unknown, StepState::Blocked(r) if r[0].rule == "disk-left"), "{unknown:?}");
}

#[tokio::test(start_paused = true)]
async fn an_installation_with_two_empty_disks_gets_no_permit() {
    let sim = cluster();
    let (step, target) = launch(&sim, "s2r3");
    run(&sim, vec![Box::new(step)]).await.unwrap();
    sim.with(|state| {
        let machine = state.machine_mut("s2r3");
        let mut more = machine.disks[0].clone();
        more.id = "vol-more".into();
        machine.disks.push(more);
    });
    let result = run(&sim, vec![Box::new(WaitBoot::with_new_disk(target, &op()))]).await;
    assert_eq!(rules(result), ["unclear-disk"]);
    assert_eq!(sim.journal().count("put_file /var/lib/keephouse/format-permit"), 0);
}

#[tokio::test(start_paused = true)]
async fn no_machine_starts_under_the_id_of_a_keeper_member() {
    let sim = cluster();
    let mut request = LaunchRequest { like: sim.node("s1r1").id, ..request(&sim, "s1r3", true) };
    let step = |request: &LaunchRequest| Launch::new(request.clone(), None, &op());
    assert_eq!(state(&sim, &step(&request)).await, StepState::Ready, "a server without Keeper");
    // The id comes along from the machine that it is a copy of.
    request.tags.insert(tags::ROLES.into(), "server+keeper".into());
    assert_eq!(blocked(&sim, &step(&request)).await, ["keeper-id-taken"]);
    request.tags.insert(tags::KEEPER_ID.into(), "4".into());
    assert_eq!(state(&sim, &step(&request)).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn a_launch_is_asked_for_again_until_the_answer_is_clear() {
    let sim = cluster();
    sim.with(|state| state.timing.topology_lag = Duration::from_secs(60));
    sim.inject(On::next(Kind::Launch), Fault::ReplyLost);
    run(&sim, vec![Box::new(launch(&sim, "s2r3").0)]).await.unwrap();
    assert_eq!(sim.with(|state| state.machines.iter().filter(|m| m.name() == "s2r3").count()), 1);
    assert_eq!(sim.journal().count("launch"), 2);

    // A clear no is one: the provider does not take the same token for another machine.
    let sim = cluster();
    sim.with(|state| state.timing.topology_lag = Duration::from_secs(600));
    sim.inject(On::next(Kind::Launch), Fault::ReplyLost);
    let first = run(&sim, vec![Box::new(launch(&sim, "s2r3").0)]);
    assert!(tokio::time::timeout(Duration::from_secs(1), first).await.is_err());
    let mut other = request(&sim, "s2r3", true);
    other.tags.insert("team".into(), "data".into());
    let started = tokio::time::Instant::now();
    let error = run(&sim, vec![Box::new(Launch::new(other, None, &op()))]).await.unwrap_err().to_string();
    assert!(error.contains("IdempotentParameterMismatch"), "{error}");
    assert!(started.elapsed() < Duration::from_secs(5), "asked again after {:?}", started.elapsed());

    // It does not go on for ever.
    let sim = cluster();
    sim.inject(On::next(Kind::Launch).always(), Fault::Fails("no capacity".into()));
    let error = run(&sim, vec![Box::new(launch(&sim, "s2r3").0)]).await.unwrap_err().to_string();
    assert!(error.contains("no capacity"), "{error}");
}

/// The machine of a Keeper member dies, and nobody lists it any more. The provider would refuse another request
/// with the token of the first.
#[tokio::test(start_paused = true)]
async fn a_machine_with_another_keeper_id_is_another_launch() {
    let sim = cluster();
    for id in ["1001", "1002"] {
        let mut request = request(&sim, "s2r3", true);
        request.tags.insert(tags::ROLES.into(), "server+keeper".into());
        request.tags.insert(tags::KEEPER_ID.into(), id.into());
        run(&sim, vec![Box::new(Launch::new(request, None, &op()))]).await.unwrap();
        sim.with(|state| {
            let new = state.machines.iter_mut().rfind(|m| m.name() == "s2r3").unwrap();
            assert_eq!(new.tags[tags::KEEPER_ID], id);
            new.tags.insert(tags::CLUSTER.into(), "another".into());
        });
    }
}
