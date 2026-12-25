//! What a second run does with the traces of the first.

use super::*;

/// Kill the command right before this call, and only then break something, so that every later run is
/// refused as long as it is broken.
async fn killed_before(sim: &SimCluster, command: &Command, call: usize) {
    let killed = sim.run_until(CrashPoint::Before(call), |sim| plain(command.clone(), sim)).await;
    assert!(killed.is_none(), "it ended before call {call}");
}

/// Whatever the first run has left of s1r1 when it dies: the refused second one ends with s1r1 in service
/// and without a mark, says why it stops, and touches nobody else.
async fn s1r1_comes_back(build: impl Fn() -> SimCluster, command: Command, unit: &str) {
    let break_it = |sim: &SimCluster| {
        // The first is for servers, the second for Keeper.
        sim.with(|state| state.add_local_table("s2r1", "app.local", 10));
        set(sim, "s2r1", "binary", "26.8.80.1");
    };
    let sim = build();
    command.run(&sim).await.unwrap();
    let calls = sim.journal().0;
    let marks = |call: &&Call| call.kind == Kind::SetTags && call.node == "s1r1";
    let numbers: Vec<_> = calls.iter().enumerate().filter(|(_, call)| marks(call)).map(|(i, _)| i + 1).collect();
    let [from, to] = numbers[..] else { panic!("{} marks on s1r1", numbers.len()) };
    let stop = calls.iter().position(|call| call.matches(&format!("s1r1 run stop {unit}"))).unwrap() + 1;
    let (mut drained, mut stopped) = (0, 0);
    for call in (from + 1..=to).filter(|call| changes(&calls[call - 1])) {
        let sim = build();
        killed_before(&sim, &command, call).await;
        // The provider shows a new mark only after a while.
        sleep(MINUTE).await;
        assert!(mark(&sim, "s1r1").is_some());
        break_it(&sim);
        let since = sim.journal().0.len();
        let error = command.run(&sim).await.unwrap_err();
        let (text, journal) = (error.to_string(), sim.journal());
        assert!(matches!(&error, Error::Halted { .. }), "killed before {call}: {text}\n{journal}");
        assert!(text.contains("s2r1") && !text.contains("s1r1"), "{text}");
        sim.with(|state| {
            let s1r1 = state.machine("s1r1");
            assert!(s1r1.runs(unit) && s1r1.in_traffic, "killed before {call}: {text}\n{journal}");
        });
        assert_eq!(mark(&sim, "s1r1"), None, "killed before {call}\n{journal}");
        let stops = journal.0[since..].iter().filter(|call| call.text.starts_with("stop "));
        assert_eq!(stops.count(), 0, "{journal}");
        if call <= stop {
            drained += 1;
        } else {
            stopped += 1;
        }
        // The mark is gone, so nothing holds up another operation, and the next run says it again.
        let error = command.run(&sim).await.unwrap_err();
        assert!(matches!(&error, Error::Refused(_)), "{error}");
    }
    assert!(drained > 0 && stopped > 2, "{drained} and {stopped} points");
}

/// The same with work on s1r1.
fn busy(version: &str) -> SimCluster {
    let sim = with(shared(version), "s1r1", "views", "app.v Scheduled\napp.off Disabled");
    with(sim, "s1r1", "pending", "async .")
}

#[tokio::test(start_paused = true)]
async fn a_server_comes_back_although_the_rest_has_to_wait() {
    s1r1_comes_back(|| busy(NEW), Command::restart(Service::Server, None), "clickhouse-server").await;
}

#[tokio::test(start_paused = true)]
async fn a_server_comes_back_from_an_upgrade_that_cannot_go_on() {
    s1r1_comes_back(|| busy(OLD), Command::upgrade(Service::Server, NEW), "clickhouse-server").await;
}

#[tokio::test(start_paused = true)]
async fn a_keeper_comes_back_although_the_rest_has_to_wait() {
    s1r1_comes_back(|| shared(NEW), Command::restart(Service::Keeper, None), "clickhouse-keeper").await;
}

#[tokio::test(start_paused = true)]
async fn a_plan_that_leaves_nodes_out_says_so_first() {
    let sim = shared(OLD);
    let command = Command::upgrade(Service::Server, NEW);
    let calls = {
        let sim = shared(OLD);
        command.run(&sim).await.unwrap();
        sim.journal().0
    };
    let start = calls.iter().position(|call| call.matches("s1r1 run start clickhouse-server")).unwrap();
    killed_before(&sim, &command, start + 1).await;
    sleep(MINUTE).await;
    sim.with(|state| state.add_local_table("s2r1", "app.local", 10));
    let operation = OperationId::parse(&mark(&sim, "s1r1").unwrap()).unwrap();
    let plan = command.plan(&sim.op_cx(), &operation).await.unwrap();
    let first = &plan.will_not[0];
    assert!(first.starts_with("Go on with s1r2, s2r1, s2r2 before this is solved: 1 tables on s2r1"), "{first}");
    let last = plan.steps.last().unwrap();
    assert_eq!(last.title(), "Go on with s1r2, s2r1, s2r2");
    let others: Vec<_> = plan.steps.iter().map(|s| s.id()).filter(|id| !id.ends_with(":s1r1")).collect();
    assert_eq!(others, ["go-on"], "only s1r1 may be worked on");
    let error = plan.execute(&sim.op_cx()).await.unwrap_err();
    assert!(matches!(&error, Error::Halted { next, .. } if next == "go-on"), "{error}");
    assert_eq!((version(&sim, "s1r1"), version(&sim, "s1r2")), (NEW.into(), OLD.into()));
}

/// Nobody can tell whether the others could be upgraded, and that must not keep s1r1 down.
#[tokio::test(start_paused = true)]
async fn a_look_that_fails_does_not_keep_a_server_down() {
    let command = Command::upgrade(Service::Server, NEW);
    let whole = shared(OLD);
    command.run(&whole).await.unwrap();
    let start = whole.journal().0.iter().position(|call| call.matches("s1r1 run start clickhouse-server")).unwrap();
    for (kind, look) in [
        (Kind::Run, "s2r1 run packages: list"),
        (Kind::Query, "s2r1 query SELECT concat(database, '.', name) AS blocker"),
        (Kind::Query, "s2r1 query SELECT database, name, toString(t.uuid) AS uuid"),
    ] {
        let sim = shared(OLD);
        killed_before(&sim, &command, start + 1).await;
        sleep(MINUTE).await;
        sim.inject(On::next(kind).matching(look).always(), Fault::Fails("no answer".into()));
        assert_eq!(command.refused(&sim).await, ["cluster-unknown"], "{look}");
        sim.assert_faults_used();
        assert_eq!((version(&sim, "s1r1"), mark(&sim, "s1r1")), (NEW.into(), None));
        assert!(sim.with(|state| state.machine("s1r1").in_traffic));
        assert_eq!(version(&sim, "s1r2"), OLD);
    }
}

/// Until the others can go on as well, everything but the way back of one node stays as it is.
#[tokio::test(start_paused = true)]
async fn the_way_back_of_one_node_changes_no_keeper() {
    let keepers = ["s1r1", "s1r2", "s2r1"];
    let call_of = async |sim: SimCluster, command: &Command, pattern: &str| {
        command.run(&sim).await.unwrap();
        sim.journal().0.iter().position(|call| call.matches(pattern)).unwrap() + 1
    };
    let start = call_of(upgraded(), &Command::Finish, "s1r1 run start clickhouse-server").await;
    let sim = upgraded();
    killed_before(&sim, &Command::Finish, start).await;
    sleep(MINUTE).await;
    sim.with(|state| state.add_local_table("s2r1", "app.local", 10));
    assert_eq!(Command::Finish.refused(&sim).await, ["unreplicated-data"]);
    assert!(sim.with(|state| state.machine("s1r1").in_traffic));
    assert!(keepers.iter().all(|node| file(&sim, node, KEEPER_PIN).is_some()));

    // Somebody upgrades k3 by hand, without the pin. It gets one with the others, and a new snapshot.
    let command = Command::upgrade(Service::Keeper, NEW);
    let start = call_of(keepers_left(), &command, "k1 run start clickhouse-keeper").await;
    let sim = keepers_left();
    killed_before(&sim, &command, start).await;
    sleep(MINUTE).await;
    let since = sim.journal().0.len();
    sim.inject(On::next(Kind::Run).matching("k2 run packages: list").always(), Fault::Fails("no answer".into()));
    sim.with(|state| state.machine_mut("k3").clickhouse.version = NEW.into());
    assert_eq!(command.refused(&sim).await, ["cluster-unknown"]);
    assert!(sim.with(|state| state.machine("k1").runs("clickhouse-keeper")));
    let touched = sim.journal().0[since..].iter().filter(|call| call.node == "k3" && changes(call)).count();
    assert_eq!((file(&sim, "k3", KEEPER_PIN), touched), (None, 0));
}

/// The machine of the node that the first run was at is off. `CheckFit` looks only at the others.
#[tokio::test(start_paused = true)]
async fn no_other_server_goes_down_while_the_machine_of_the_first_is_off() {
    for (command, version) in [
        (Command::restart(Service::Server, None), NEW),
        (Command::upgrade(Service::Server, NEW), OLD),
        (Command::restart(Service::Keeper, None), NEW),
    ] {
        let sim = shared(version);
        let whole = shared(version);
        command.run(&whole).await.unwrap();
        let start = whole.journal().0.iter().position(|call| call.matches("s1r1 run start clickhouse")).unwrap();
        killed_before(&sim, &command, start + 1).await;
        sleep(MINUTE).await;
        sim.with(|state| state.stop_machine("s1r1"));
        sleep(10 * MINUTE).await;
        let since = sim.journal().0.len();
        let found = command.refused(&sim).await;
        assert_eq!(found, ["node-not-running"]);
        nothing_changed(&sim, since);
    }
}

/// The lock keeps the id of a run that was killed, also when no node has a mark.
#[tokio::test(start_paused = true)]
async fn a_restart_that_was_killed_leaves_alone_what_it_has_restarted() {
    let restart = Command::restart(Service::Server, None);
    let whole = shared(NEW);
    restart.run(&whole).await.unwrap();
    let calls = whole.journal().0;
    let mark = calls.iter().position(|call| call.kind == Kind::SetTags && call.node == "s2r1").unwrap() + 1;
    for call in [mark, mark + 1] {
        let sim = shared(NEW);
        killed_before(&sim, &restart, call).await;
        sleep(MINUTE).await;
        let since = sim.journal().0.len();
        let will_not = restart.run(&sim).await.unwrap().join("\n");
        assert_eq!(stops(&sim, since), ["s2r1", "s2r2"]);
        assert!(will_not.contains("Restart s1r1 again") && will_not.contains("Restart s1r2 again"), "{will_not}");
        // That one got through, so this is a new restart.
        let since = sim.journal().0.len();
        restart.run(&sim).await.unwrap();
        assert_eq!(stops(&sim, since), SERVERS);
    }
}
