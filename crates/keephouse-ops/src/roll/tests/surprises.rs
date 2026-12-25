//! What changes beside a run: another node dies, somebody works by hand, or an earlier run ended half way.

use super::*;
use crate::begin::{abandon, begin_abandon};

/// Do something once, as soon as this step is over.
fn after(sim: &SimCluster, id: &'static str, strike: impl Fn(&SimCluster) + Send + Sync + 'static) -> OpCx {
    let (there, is_over) = (sim.clone(), Mutex::new(false));
    let events = Watcher(move |event| {
        if let Event::StepSkipped { step, .. } | Event::StepFinished { step } = event
            && step == id
            && !std::mem::replace(&mut *is_over.lock().unwrap(), true)
        {
            strike(&there);
        }
    });
    OpCx { events: Arc::new(events), ..sim.op_cx() }
}

/// These Keeper members die, and not because of `kh`.
fn break_keepers(sim: &SimCluster, nodes: &[&str]) {
    for node in nodes {
        set(sim, node, "broken", "yes");
        sim.with(|state| state.machine_mut(node).services.insert("clickhouse-keeper".into(), false));
    }
}

/// The number of the first call like this in a run that nothing disturbs.
async fn number_of(build: impl Fn() -> SimCluster, command: &Command, call: &str) -> usize {
    let sim = build();
    command.run(&sim).await.unwrap();
    let position = sim.journal().0.iter().position(|c| c.matches(call));
    position.unwrap_or_else(|| panic!("no call `{call}`\n{}", sim.journal())) + 1
}

/// It dies right before this call, and its lock with it.
async fn dies_before(build: impl Fn() -> SimCluster, command: Command, call: &str) -> SimCluster {
    let number = number_of(&build, &command, call).await;
    let sim = build();
    assert!(sim.run_until(CrashPoint::Before(number), |sim| plain(command, sim)).await.is_none());
    sleep(MINUTE).await;
    sim
}

/// The first servers have written what the old version cannot read, and nobody may be told that they can go back.
#[tokio::test(start_paused = true)]
async fn an_upgrade_does_not_pin_again_what_the_second_half_has_released() {
    let sim = dies_before(upgraded, Command::Finish, "s1r2 set_tags").await;
    assert_eq!((file(&sim, "s1r1", PIN), mark(&sim, "s1r1"), mark(&sim, "s1r2")), (None, None, None));
    for version in [NEW, "26.8.80.1"] {
        for node in SERVERS {
            set(&sim, node, "repository", "26.8.80.1");
        }
        let since = sim.journal().0.len();
        assert_eq!(Command::upgrade(Service::Server, version).refused(&sim).await, ["upgrade-not-finished"]);
        nothing_changed(&sim, since);
    }
    halts(&sim, Command::downgrade(OLD), "no-way-back").await;
    Command::Finish.run(&sim).await.unwrap();
    everybody_serves(&sim);
}

/// The last look can wait for queries and send rows on for half an hour, and only then the signal goes out.
#[tokio::test(start_paused = true)]
async fn a_server_stays_up_when_its_peer_dies_before_the_signal() {
    let sim = apart(NEW);
    let cx = after(&sim, "last-look:s1r1", |sim| sim.with(|state| state.stop_machine("s1r2")));
    let found = rules(Command::restart(Service::Server, Some("s1r1")).run_in(cx).await.map(|_| ()));
    assert_eq!(stops(&sim, 0), Vec::<String>::new(), "nobody serves the shard now");
    assert!(found.contains(&"node-not-running".into()) && found.contains(&"back-in-service".into()), "{found:?}");
    assert!(sim.with(|state| state.machine("s1r1").in_traffic));
}

/// The first order gets lost, and another member goes down before the next one.
#[tokio::test(start_paused = true)]
async fn a_keeper_is_not_stopped_at_the_second_try_when_another_member_has_died() {
    let sim = apart(NEW);
    let order = On::next(Kind::Run).matching("k1 run stop clickhouse-keeper");
    sim.inject(order, Fault::Fails("connection reset".into()));
    let there = sim.clone();
    let events = Watcher(move |event| {
        if matches!(&event, Event::StepProgress { step, .. } if step == "stop-clickhouse-keeper:k1") {
            break_keepers(&there, &["k2"]);
        }
    });
    let cx = OpCx { events: Arc::new(events), ..sim.op_cx() };
    let ended = Command::restart(Service::Keeper, Some("k1")).run_in(cx).await.map(|_| ());
    sim.assert_faults_used();
    assert!(sim.with(|state| state.has_quorum()), "{ended:?}\n{}", sim.journal());
    assert!(ended.is_err());
}

/// Somebody has put other packages on the machine. An older server would start on the data of a newer one.
#[tokio::test(start_paused = true)]
async fn a_server_does_not_restart_into_a_version_that_nobody_knows() {
    for binary in ["25.8.1.1", "none"] {
        let build = || with(shared(NEW), "s1r2", "binary", binary);
        refuses(binary, build, Command::restart(Service::Server, None), "version-changed").await;
        refuses(binary, build, Command::restart(Service::Keeper, None), "version-changed").await;
        let build = || with(upgraded(), "s1r2", "binary", binary);
        refuses(binary, build, Command::Finish, "version-changed").await;
    }
    let build = || with(upgraded(), "s1r2", "binary", "26.8.80.1");
    refuses("other packages", build, Command::Finish, "version-changed").await;
}

/// A table reads its settings once for each process, so a pin that goes while the server runs goes on working.
fn with_settings_of_the_start(sim: SimCluster) -> SimCluster {
    let removed = Arc::new(Mutex::new(BTreeMap::new()));
    let times = removed.clone();
    sim.on_script("remove a configuration file", move |ask, script| {
        let path = script.body.split_whitespace().last().unwrap().to_owned();
        if path == PIN {
            times.lock().unwrap().insert(ask.machine().name().to_owned(), ask.now);
        }
        ask.machine_mut().files.remove(&path);
        says("")
    });
    sim.on_sql("WITH changes AS (...", move |ask, _| {
        let machine = ask.machine();
        let removed = removed.lock().unwrap().get(machine.name()).copied();
        let pinned = removed.map_or(machine.files.contains_key(PIN), |removed| machine.server_started_at < removed);
        let loose = if pinned { 0 } else { 9 };
        Ok(Rows { columns: vec!["total".into(), "loose".into()], rows: vec![vec![json!(9), json!(loose)]] })
    });
    sim
}

/// Somebody has started the server by hand after the first run had stopped it and died.
#[tokio::test(start_paused = true)]
async fn the_second_half_ends_when_somebody_has_started_a_server_with_its_pin() {
    let build = || with_settings_of_the_start(upgraded());
    let sim = dies_before(build, Command::Finish, "s1r1 run remove a configuration file").await;
    sim.with(|state| {
        let machine = state.machine_mut("s1r1");
        assert!(!machine.runs("clickhouse-server"));
        machine.services.insert("clickhouse-server".into(), true);
        machine.server_started_at = Instant::now();
    });
    sleep(MINUTE).await;
    assert_eq!(Command::Finish.refused(&sim).await, ["started-again"]);
    Command::Finish.run(&sim).await.unwrap();
    everybody_serves(&sim);
    assert_eq!(SERVERS.map(|node| file(&sim, node, PIN)), [const { None }; 4]);
}

/// Nothing else would start them before the next restart, and that takes them for stopped by the operator.
#[tokio::test(start_paused = true)]
async fn to_give_up_a_restart_starts_the_views_that_it_has_paused() {
    let build = || with(shared(NEW), "s1r1", "views", "app.v Scheduled\napp.off Disabled");
    let restart = Command::restart(Service::Server, Some("s1r1"));
    let sim = dies_before(build, restart, "s1r1 run stop clickhouse-server").await;
    assert_eq!(get(&sim, "s1r1", "views").unwrap(), "app.v Disabled\napp.off Disabled");
    let begun = begin_abandon(sim.op_cx(), "test").await.unwrap();
    let plan = abandon(&begun.cx, &begun.topology, &begun.operation).await.unwrap();
    begun.execute(&plan).await.unwrap();
    assert_eq!(get(&sim, "s1r1", "views").unwrap(), "app.v Scheduled\napp.off Disabled");
    everybody_serves(&sim);

    let restart = Command::restart(Service::Server, Some("s1r1"));
    let sim = dies_before(build, restart, "s1r1 run stop clickhouse-server").await;
    sim.with(|state| {
        let table = state.machine_mut("s1r1").clickhouse.table_mut("app.events").unwrap();
        table.replica.as_mut().unwrap().readonly = true;
    });
    let begun = begin_abandon(sim.op_cx(), "test").await.unwrap();
    let plan = abandon(&begun.cx, &begun.topology, &begun.operation).await.unwrap();
    let will_not = plan.will_not.join("\n");
    assert!(will_not.contains("Start the refreshable views on s1r1"), "{will_not}");
}

/// It crashes when it comes back and needs a snapshot of the others.
#[tokio::test(start_paused = true)]
async fn the_pin_of_keeper_stays_while_the_machine_of_a_member_is_off() {
    let sim = keepers_left();
    sim.with(|state| {
        for node in ["k1", "k3"] {
            let machine = state.machine_mut(node);
            machine.clickhouse.version = NEW.into();
            let file = File { contents: "pin".into(), mode: 0o644, owner: "root:root".into() };
            machine.files.insert(KEEPER_PIN.into(), file);
        }
        state.stop_machine("k2");
    });
    assert_eq!(Command::Finish.refused(&sim).await, ["node-not-running"]);
    assert_eq!(["k1", "k3"].map(|node| file(&sim, node, KEEPER_PIN)), ["pin", "pin"].map(|pin| Some(pin.into())));
}

/// All others are through, so nothing in the plan would look at this one.
#[tokio::test(start_paused = true)]
async fn a_machine_that_is_off_is_not_taken_for_an_upgraded_one() {
    let off = |sim: SimCluster, node: &str| {
        sim.with(|state| state.stop_machine(node));
        sim
    };
    let servers = || {
        let sim = upgraded();
        sim.with(|state| {
            let last = state.machine_mut("s2r2");
            last.clickhouse.version = OLD.into();
        });
        off(sim, "s2r2")
    };
    refuses("a server", servers, Command::upgrade(Service::Server, NEW), "node-not-running").await;
    let keepers = || {
        let sim = keepers_left();
        sim.with(|state| ["k1", "k3"].map(|node| state.machine_mut(node).clickhouse.version = NEW.into()));
        off(sim, "k2")
    };
    refuses("a Keeper member", keepers, Command::upgrade(Service::Keeper, NEW), "node-not-running").await;
    let pinned = || {
        let sim = shared(NEW);
        pin_servers(&sim);
        sim.with(|state| ["s1r1", "s1r2", "s2r1"].map(|node| state.machine_mut(node).files.remove(PIN).unwrap()));
        off(sim, "s2r2")
    };
    refuses("a pin", pinned, Command::Finish, "node-not-running").await;
}

/// Without a leader the lock cannot be renewed. The member that is down by our own hand is what Keeper needs then.
#[tokio::test(start_paused = true)]
async fn a_stopped_keeper_starts_again_although_the_quorum_is_lost_meanwhile() {
    let sim = apart(NEW);
    let restart = Command::restart(Service::Keeper, Some("k1"));
    let cx = after(&sim, "stop-clickhouse-keeper:k1", |sim| break_keepers(sim, &["k2"]));
    let _ = restart.run_in(cx).await;
    assert!(sim.with(|state| state.machine("k1").runs("clickhouse-keeper")), "{}", sim.journal());
    assert!(sim.with(|state| state.has_quorum()));
}

/// The same for the packages between the stop and the start.
#[tokio::test(start_paused = true)]
async fn a_keeper_in_the_middle_of_its_upgrade_starts_again_although_the_quorum_is_lost() {
    let sim = keepers_left();
    let cx = after(&sim, "stop-clickhouse-keeper:k1", |sim| break_keepers(sim, &["k2"]));
    let _ = Command::upgrade(Service::Keeper, NEW).run_in(cx).await;
    assert!(sim.with(|state| state.machine("k1").runs("clickhouse-keeper")), "{}", sim.journal());
    assert_eq!((version(&sim, "k1"), version(&sim, "k3")), (NEW.into(), OLD.into()));
}

/// It can serve what it has, also while Keeper is away.
#[tokio::test(start_paused = true)]
async fn a_stopped_server_starts_again_although_keeper_is_away() {
    let sim = apart(NEW);
    let cx = after(&sim, "stop-clickhouse-server:s1r1", |sim| break_keepers(sim, &["k1", "k2"]));
    let ended = Command::restart(Service::Server, Some("s1r1")).run_in(cx).await;
    assert!(ended.is_err());
    assert!(sim.with(|state| state.machine("s1r1").runs("clickhouse-server")), "{}", sim.journal());
}

/// The same command cannot get the lock then.
#[tokio::test(start_paused = true)]
async fn the_operator_hears_of_a_keeper_that_stays_down() {
    let sim = apart(NEW);
    let start = On::next(Kind::Run).matching("k1 run start clickhouse-keeper");
    sim.inject(start.always(), Fault::Fails("connection reset".into()));
    let told = Arc::new(Mutex::new(Vec::new()));
    let warnings = told.clone();
    let events = Watcher(move |event| {
        if let Event::Warning { message } = event {
            warnings.lock().unwrap().push(message);
        }
    });
    let cx = OpCx { events: Arc::new(events), ..sim.op_cx() };
    assert!(Command::restart(Service::Keeper, Some("k1")).run_in(cx).await.is_err());
    let told = told.lock().unwrap().join("\n");
    assert!(told.contains("clickhouse-keeper on k1 is stopped") && told.contains("systemctl start"), "{told}");
}

/// Somebody has upgraded one server by hand, and it has written as a new one does.
#[tokio::test(start_paused = true)]
async fn nobody_is_told_to_go_back_after_a_server_ran_without_the_pin() {
    let told = async |sim: &SimCluster| {
        let will_not = Command::upgrade(Service::Server, NEW).run(sim).await.unwrap().join("\n");
        (
            will_not.contains("you can go back"),
            will_not.contains("Do not go back to the old version all the same: s1r1 ran"),
        )
    };
    let sim = shared(OLD);
    assert_eq!(told(&sim).await, (true, false));
    let sim = shared(OLD);
    sim.with(|state| state.machine_mut("s1r1").clickhouse.version = NEW.into());
    assert_eq!(told(&sim).await, (false, true));
}

/// The machine starts again and its service does not, as with packages that are half installed.
fn reboot_without(sim: &SimCluster, node: &str, unit: &str) {
    sim.with(|state| {
        let machine = state.machine_mut(node);
        machine.files.retain(|path, _| !path.starts_with("/run/"));
        machine.services.insert(unit.into(), false);
    });
}

/// The notes of the first run are gone, and a server that is down cannot be asked anything.
#[tokio::test(start_paused = true)]
async fn a_node_that_lost_its_notes_in_a_reboot_comes_back() {
    let cases = [
        (OLD, Command::upgrade(Service::Server, NEW), "clickhouse-server", "s1r1 run packages: install"),
        (NEW, Command::restart(Service::Server, None), "clickhouse-server", "s1r1 run start clickhouse-server"),
        (NEW, Command::restart(Service::Keeper, None), "clickhouse-keeper", "s1r1 run start clickhouse-keeper"),
    ];
    for (from, command, unit, call) in cases {
        let sim = dies_before(|| shared(from), command.clone(), call).await;
        reboot_without(&sim, "s1r1", unit);
        command.run(&sim).await.unwrap_or_else(|error| panic!("before `{call}`: {error}"));
        everybody_serves(&sim);
        assert_eq!(version(&sim, "s1r1"), NEW);
    }
}
