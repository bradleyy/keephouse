//! What a second run does with the traces of the first.

use uuid::{NoContext, Timestamp, Uuid};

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

/// The id of a run that began that many minutes ago.
fn run_from(minutes_ago: u64) -> String {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let began = Timestamp::from_unix(NoContext, now - minutes_ago * 60, 0);
    format!("restart:servers:{}", Uuid::new_v7(began).simple())
}

/// Leave the traces of earlier runs: for each server the run that stopped it, the run that this one went
/// on with, and the minutes since its start.
fn traces(servers: [(&str, Option<&str>, u64); 4]) -> SimCluster {
    let sim = shared(NEW);
    for (node, (run, first, age)) in SERVERS.into_iter().zip(servers) {
        set(&sim, node, "survey", &format!("age {}", age * 60));
        sim.with(|state| {
            let mut write = |name: &str, text: String| {
                let file = File { contents: text.into(), mode: 0o644, owner: "root:root".into() };
                state.machine_mut(node).files.insert(format!("/run/keephouse/clickhouse-server.{name}"), file);
            };
            write("stopped-by", format!("stopped {run}\nstart 1\n"));
            if let Some(first) = first {
                write("goes-on-with", format!("{run}\n{first}\n"));
            }
        });
    }
    sim
}

#[tokio::test(start_paused = true)]
async fn a_restart_goes_on_with_an_unfinished_one_and_never_with_a_finished_one() {
    let restart = Command::restart(Service::Server, None);
    let (first, second, third) = (run_from(180), run_from(60), run_from(20));
    let (first, second, third) = (first.as_str(), second.as_str(), third.as_str());
    let ancient = run_from(50 * 60);
    let yesterday = run_from(30 * 60);
    let (none, new) = (None, Some(first));
    let cases = [
        ("one run", [(first, none, 170), (first, none, 160), (first, none, 150), (first, none, 140)], &SERVERS[..]),
        (
            "half a run",
            [(first, none, 170), (first, none, 160), (&ancient, none, 9000), (&ancient, none, 9000)],
            &SERVERS[2..],
        ),
        // The second run has done what the first had left.
        ("two halves", [(first, none, 170), (first, none, 160), (second, new, 50), (second, new, 40)], &SERVERS[..]),
        (
            "two parts",
            [(first, none, 170), (second, new, 50), (&ancient, none, 9000), (&ancient, none, 9000)],
            &SERVERS[2..],
        ),
        (
            "three parts",
            [(first, none, 170), (second, new, 50), (third, new, 10), (&ancient, none, 9000)],
            &SERVERS[3..],
        ),
        ("three thirds", [(first, none, 170), (second, new, 50), (third, new, 10), (third, new, 5)], &SERVERS[..]),
        // The first run was a whole one, and the second did not go on with anything.
        ("a new one", [(second, none, 50), (first, none, 170), (first, none, 160), (first, none, 150)], &SERVERS[1..]),
        (
            "too old",
            [(&yesterday, none, 1790), (&yesterday, none, 1780), (&ancient, none, 9000), (&ancient, none, 9000)],
            &SERVERS[..],
        ),
    ];
    for (what, servers, left) in cases {
        let sim = traces(servers);
        restart.run(&sim).await.unwrap();
        assert_eq!(stops(&sim, 0), left, "{what}");
    }
    // The note of the second run is about its own stop. After a later stop it says nothing.
    let sim = traces([(second, none, 50), (third, none, 10), (third, none, 5), (third, none, 5)]);
    let old = format!("{second}\n{first}\n");
    let file = File { contents: old.into(), mode: 0o644, owner: "root:root".into() };
    sim.with(|state| {
        state.machine_mut("s1r2").files.insert("/run/keephouse/clickhouse-server.goes-on-with".into(), file);
    });
    restart.run(&sim).await.unwrap();
    assert_eq!(stops(&sim, 0), ["s1r1"]);
}

/// The clock of the computer that the last run was on is ahead of ours, so its id looks younger than the processes that it
/// has started. It has restarted all of them, and this is a new command.
#[tokio::test(start_paused = true)]
async fn a_restart_after_a_finished_one_from_a_computer_with_another_clock_does_its_work() {
    let run = run_from(2);
    let sim = traces([(&run, None, 11), (&run, None, 10), (&run, None, 9), (&run, None, 8)]);
    Command::restart(Service::Server, None).run(&sim).await.unwrap();
    assert_eq!(stops(&sim, 0), SERVERS);
}

/// The whole way. A run that is refused half way gives the lock back, so the next one has another id.
#[tokio::test(start_paused = true)]
async fn the_run_after_an_interrupted_one_leaves_a_note_for_the_next() {
    let restart = Command::restart(Service::Server, None);
    // On the paused clock every process is older than the last run, as when that run was interrupted.
    tokio::time::advance(Duration::from_secs(3600)).await;
    let sim = with(with(shared(NEW), "s2r1", "pending", "async ."), "s2r1", "read-only", "app.gone");
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert!(restart.refused(&sim).await.contains(&"back-in-service".to_owned()));
    set(&sim, "s2r1", "read-only", "");
    let since = sim.journal().0.len();
    let will_not = restart.run(&sim).await.unwrap().join("\n");
    assert_eq!(stops(&sim, since), ["s2r1", "s2r2"]);
    assert!(will_not.contains("Restart s1r1 again") && will_not.contains("Restart s1r2 again"), "{will_not}");
    let run = |node: &str| {
        let note = file(&sim, node, "/run/keephouse/clickhouse-server.stopped-by").unwrap();
        note.lines().next().unwrap().strip_prefix("stopped ").unwrap().to_owned()
    };
    for node in ["s2r1", "s2r2"] {
        let note = file(&sim, node, "/run/keephouse/clickhouse-server.goes-on-with").unwrap();
        assert_eq!(note, format!("{}\n{}\n", run(node), run("s1r1")));
    }
    assert_ne!(run("s2r1"), run("s1r1"));
}

#[tokio::test(start_paused = true)]
async fn a_second_run_restarts_only_what_is_left_or_has_changed() {
    let restart = Command::restart(Service::Server, None);
    let interrupted = || async {
        let sim = shared(NEW);
        restart.run(&sim).await.unwrap();
        sim
    };
    // On the paused clock every process is older than the last run, as when that run was interrupted.
    tokio::time::advance(Duration::from_secs(3600)).await;
    let sim = interrupted().await;
    let since = sim.journal().0.len();
    tokio::time::advance(Duration::from_secs(3600)).await;
    set(&sim, "s1r2", "survey", "changed yes");
    let will_not = restart.run(&sim).await.unwrap().join("\n");
    assert_eq!(stops(&sim, since), ["s1r2"]);
    assert!(will_not.contains("Restart s1r1 again") && !will_not.contains("Restart s1r2 again"), "{will_not}");

    // This run has got through: every process has started since.
    let sim = interrupted().await;
    let since = sim.journal().0.len();
    for node in SERVERS {
        set(&sim, node, "survey", "age 0");
    }
    restart.run(&sim).await.unwrap();
    assert_eq!(stops(&sim, since), SERVERS);
}
