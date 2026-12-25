use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use keephouse_core::keeper::Member;
use keephouse_core::plan::{OpCx, Step, StepState};
use keephouse_core::{Error, tags};
use keephouse_testkit::{Fault, Kind, On, SimCluster};

use super::{blocked, state};
use crate::steps::*;
use crate::testing::{OtherKeeper, REMEMBER_LABEL, cluster, cluster_with_keepers, op, rules, run, says, set};

fn cut_off(sim: &SimCluster, node: &str) {
    sim.with(|state| state.machine_mut(node).reachable = false);
}

/// A machine with the Keeper id 4 that nobody has added yet.
async fn with_joiner() -> (SimCluster, Target) {
    let sim = cluster_with_keepers();
    let node = sim.node("k1");
    let tags = [(tags::ROLES, "keeper"), (tags::KEEPER_ID, "4"), (tags::HOST, "k4.sim")];
    let request = keephouse_core::cloud::LaunchRequest {
        like: node.id,
        name: "k4".into(),
        tags: tags.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: String::new(),
    };
    let launch = Launch::new(request, None, &op());
    let target = launch.target();
    let boot = WaitBoot::with_new_disk(target.clone(), &op());
    let name = MoveName::new("k4.sim", target.clone());
    run(&sim, vec![Box::new(launch), Box::new(name), Box::new(boot)]).await.unwrap();
    (sim, target)
}

#[tokio::test(start_paused = true)]
async fn a_change_that_costs_the_quorum_is_refused() {
    let (sim, joiner) = with_joiner().await;
    assert_eq!(state(&sim, &AddKeeper::new(joiner.clone())).await, StepState::Ready);
    assert_eq!(state(&sim, &RemoveKeeper::new(1)).await, StepState::Ready);
    cut_off(&sim, "k2");
    assert_eq!(blocked(&sim, &AddKeeper::new(joiner)).await, ["keeper-quorum"], "4 members need 3");
    assert_eq!(blocked(&sim, &RemoveKeeper::new(1)).await, ["keeper-quorum"], "k3 would be alone with k2");
    assert_eq!(state(&sim, &RemoveKeeper::new(2)).await, StepState::Ready, "the dead one may go");
}

#[tokio::test(start_paused = true)]
async fn without_a_leader_nothing_changes() {
    let sim = cluster_with_keepers();
    cut_off(&sim, "k2");
    cut_off(&sim, "k3");
    for step in [&RemoveKeeper::new(2) as &dyn Step, &MoveLeadership::new(Target::of(&sim.node("k1")))] {
        assert!(matches!(step.state(&sim.op_cx()).await.unwrap(), StepState::Blocked(_)), "{}", step.id());
    }
}

#[tokio::test(start_paused = true)]
async fn an_add_that_keeper_accepts_and_drops_is_sent_again() {
    let (sim, joiner) = with_joiner().await;
    // Keeper says OK and does nothing when the joiner does not listen at that moment.
    sim.with(|state| state.machine_mut("k4").services.insert("clickhouse-keeper".into(), false));
    let restart = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(90)).await;
        restart.with(|state| state.machine_mut("k4").services.insert("clickhouse-keeper".into(), true));
    });
    run(&sim, vec![Box::new(AddKeeper::new(joiner))]).await.unwrap();
    assert!(sim.journal().count("keeper_add") > 1);
    assert!(sim.with(|state| state.keeper.members.contains_key(&4)));
}

#[tokio::test(start_paused = true)]
async fn a_joiner_with_a_past_stops_the_step_unless_it_is_joining_us() {
    let part_of_something = |sim: &SimCluster| {
        sim.with(|state| state.machine_mut("k4").keeper.as_mut().unwrap().joined = true);
    };
    let (sim, joiner) = with_joiner().await;
    part_of_something(&sim);
    let started = tokio::time::Instant::now();
    assert_eq!(rules(run(&sim, vec![Box::new(AddKeeper::new(joiner))]).await), ["keeper-joiner"]);
    assert!(started.elapsed() < Duration::from_secs(60), "it asked for {:?}", started.elapsed());
    assert!(!sim.with(|state| state.keeper.members.contains_key(&4)));

    // The add of a run that died shows up a moment later.
    let (sim, joiner) = with_joiner().await;
    part_of_something(&sim);
    let ensemble = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(10)).await;
        ensemble.with(|state| {
            let member = Member { id: 4, host: "k4.sim".into(), raft_port: 9234, votes: true };
            state.keeper.members.insert(4, member);
        });
    });
    run(&sim, vec![Box::new(AddKeeper::new(joiner))]).await.unwrap();
    assert_eq!(sim.journal().count("keeper_add"), 1, "it was refused once, and is listed since");
}

#[tokio::test(start_paused = true)]
async fn an_id_or_host_that_is_taken_is_refused() {
    let (sim, joiner) = with_joiner().await;
    sim.with(|state| state.machine_mut("k4").tags.insert(tags::KEEPER_ID.into(), "2".into()));
    assert_eq!(blocked(&sim, &AddKeeper::new(joiner)).await, ["keeper-id-taken"]);

    // Two members on one host would vote twice with one machine.
    let (sim, joiner) = with_joiner().await;
    sim.with(|state| state.machine_mut("k4").tags.insert(tags::HOST.into(), "k2.sim".into()));
    assert_eq!(blocked(&sim, &AddKeeper::new(joiner)).await, ["keeper-id-taken"]);
}

#[tokio::test(start_paused = true)]
async fn the_leader_hands_over_before_it_is_removed() {
    let sim = cluster_with_keepers();
    sim.with(|state| state.set_leader(2));
    run(&sim, vec![Box::new(RemoveKeeper::new(2))]).await.unwrap();
    sim.journal().assert_order(&["keeper_lead", "keeper_remove"]);
    sim.with(|state| {
        assert_eq!(state.keeper.members.keys().copied().collect::<Vec<_>>(), [1, 3]);
        assert!(state.has_quorum());
    });
}

#[tokio::test(start_paused = true)]
async fn a_server_without_keeper_has_no_leadership_to_move() {
    let sim = cluster();
    assert_eq!(state(&sim, &MoveLeadership::new(Target::of(&sim.node("s2r2")))).await, StepState::Done);
}

#[tokio::test(start_paused = true)]
async fn a_member_that_dies_during_the_removal_stops_it() {
    let sim = cluster_with_keepers();
    // The first look allowed it.
    sim.inject(On::next(Kind::KeeperRemove), Fault::Fails("connection lost".into()));
    let other = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        cut_off(&other, "k2");
    });
    let result = run(&sim, vec![Box::new(RemoveKeeper::new(1))]).await;
    assert!(matches!(result, Err(Error::Halted { .. })), "{result:?}");
    assert_eq!(rules(result), ["keeper-quorum"]);
    assert_eq!(sim.with(|state| state.keeper.members.len()), 3);
}

#[tokio::test(start_paused = true)]
async fn a_member_is_gone_when_the_servers_that_used_it_are_back() {
    let sim = cluster();
    let readonly = |sim: &SimCluster, readonly: bool| {
        sim.with(|state| {
            let tables = &mut state.machine_mut("s1r2").clickhouse.databases.get_mut("app").unwrap().tables;
            tables.get_mut("events").unwrap().replica.as_mut().unwrap().readonly = readonly;
        });
    };
    readonly(&sim, true);
    let later = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(30)).await;
        readonly(&later, false);
    });
    let step = || RemoveKeeper::new(1);
    let killed = tokio::time::timeout(Duration::from_secs(15), run(&sim, vec![Box::new(step())])).await;
    assert!(killed.is_err(), "it did not wait for s1r2");
    assert!(sim.with(|state| !state.keeper.members.contains_key(&1)));
    assert_eq!(state(&sim, &step()).await, StepState::Ready, "a rerun waits as well");
    run(&sim, vec![Box::new(step())]).await.unwrap();
    assert_eq!(state(&sim, &step()).await, StepState::Done);
    assert_eq!(sim.journal().count("keeper_remove"), 1);
}

#[tokio::test(start_paused = true)]
async fn a_removed_member_does_not_keep_its_clients() {
    let sim = cluster();
    set(&sim, "s1r2", "uses", "s1r1");
    let step = || RemoveKeeper::new(1);
    run(&sim, vec![Box::new(step())]).await.unwrap();
    sim.journal().assert_order(&["keeper_remove", "s1r1 run stop clickhouse-keeper"]);
    assert_eq!(state(&sim, &step()).await, StepState::Done);
    // Somebody started it again, and a server found it.
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), true));
    assert_eq!(state(&sim, &step()).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn a_member_on_a_machine_that_is_not_proven_goes_without_a_stop() {
    for doubt in ["dead", "another machine"] {
        let sim = cluster();
        set(&sim, "s1r2", "uses", "s1r1");
        match doubt {
            "dead" => cut_off(&sim, "s1r1"),
            _ => set(&sim, "s1r1", "own-id", "i-other"),
        }
        let client = sim.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(45)).await;
            set(&client, "s1r2", "uses", "s2r1");
        });
        let started = tokio::time::Instant::now();
        run(&sim, vec![Box::new(RemoveKeeper::new(1))]).await.unwrap();
        assert!(started.elapsed() >= Duration::from_secs(45), "{doubt}: s1r2 was still connected to it");
        assert_eq!(sim.journal().count("stop clickhouse-keeper"), 0, "{doubt}");
    }
}

/// Keeper reads a changed list while it runs, and nobody can ask it afterwards what it had started with.
#[tokio::test(start_paused = true)]
async fn keeper_remembers_its_settings_before_its_list_changes() {
    let sim = cluster_with_keepers();
    let cx = OpCx { keeper: Arc::new(OtherKeeper::of(&sim)), ..sim.op_cx() };
    let gone = sim.node("k3");
    run(&sim, vec![Box::new(Mark::retiring(Target::of(&gone), &op())), Box::new(RemoveKeeper::new(3))]).await.unwrap();
    sim.clear_journal();
    UpdateClusterLists::new().run(&cx).await.unwrap();
    let journal = sim.journal();
    journal.assert_before_each(REMEMBER_LABEL, "put_file /etc/clickhouse-keeper/");
    assert_eq!(journal.count("put_file /etc/clickhouse-keeper/"), 2, "k3 goes");
    assert_eq!(journal.count(REMEMBER_LABEL), 2, "a server has nothing to remember");
}

/// A machine that is too busy to write the note gets its file later, and not without the note.
#[tokio::test(start_paused = true)]
async fn a_list_waits_until_keeper_has_remembered_its_settings() {
    let sim = cluster_with_keepers();
    let cx = OpCx { keeper: Arc::new(OtherKeeper::of(&sim)), ..sim.op_cx() };
    let gone = sim.node("k3");
    run(&sim, vec![Box::new(Mark::retiring(Target::of(&gone), &op())), Box::new(RemoveKeeper::new(3))]).await.unwrap();
    sim.clear_journal();
    let left = AtomicUsize::new(2);
    sim.on_script(REMEMBER_LABEL, move |_, _| {
        let is_busy = left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok();
        if is_busy { Err(Error::NotFound("an answer".into())) } else { Ok(says("")) }
    });
    UpdateClusterLists::new().run(&cx).await.unwrap();
    let journal = sim.journal();
    assert_eq!(journal.count(REMEMBER_LABEL), 4, "two did not come through");
    assert_eq!(journal.count("put_file /etc/clickhouse-keeper/"), 2);
    journal.assert_before_each(REMEMBER_LABEL, "put_file /etc/clickhouse-keeper/");
}
