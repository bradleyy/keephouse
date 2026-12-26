//! One test for each check that keeps something from going wrong, so that none can get lost.

use keephouse_testkit::state::Table;

use super::*;
use crate::roll::trial::{PinFile, Trial};
use crate::testing::{OtherKeeper, REMEMBER_LABEL, rows};

const EARLY: &str = "26.3.9.8";

fn stop_unit(sim: SimCluster, node: &str, unit: &str) -> SimCluster {
    sim.with(|state| state.machine_mut(node).services.insert(unit.into(), false));
    sim
}

/// The first patches of 26.3 do not know two settings of the pin. `watch` fails when a server gets a pin
/// that it could not start with.
#[tokio::test(start_paused = true)]
async fn each_server_gets_a_pin_that_it_can_start_with() {
    let sim = shared(EARLY);
    for node in SERVERS {
        set(&sim, node, "repository", EARLY);
    }
    let new = |sim: &SimCluster, node: &str| file(sim, node, PIN).unwrap().contains("http_max_request_header_size");
    Command::upgrade(Service::Server, NEW).run(&sim).await.unwrap();
    servers_upgraded(&sim);
    assert_eq!(SERVERS.map(|node| new(&sim, node)), [true; 4], "the new version would lift the limits");

    let sim = shared(NEW);
    pin_servers(&sim);
    for node in SERVERS {
        set(&sim, node, "repository", EARLY);
    }
    let old_keeper =
        OpCx { keeper: Arc::new(OtherKeeper { version: Some(OLD), ..OtherKeeper::of(&sim) }), ..sim.op_cx() };
    Command::downgrade(EARLY).run_in(old_keeper).await.unwrap();
    everybody_serves(&sim);
    assert_eq!(SERVERS.map(|node| (new(&sim, node), version(&sim, node))), [(); 4].map(|()| (false, EARLY.to_owned())));
}

/// An old server can start again until its turn comes, so it has to take the pin too.
#[tokio::test(start_paused = true)]
async fn the_old_version_is_tried_with_its_pin_before_any_pin_is_written() {
    let refused = "refused Code: 452. DB::Exception: Setting compatibility should not be changed\n";
    let sim = with(shared(OLD), "s2r2", &format!("trial-{OLD}"), refused);
    halts(&sim, Command::upgrade(Service::Server, NEW), "configuration-refused").await;
    assert_eq!(SERVERS.map(|node| file(&sim, node, PIN)), [const { None }; 4]);
}

/// Without the pin, a file of the operator's can count again that it has overridden.
#[tokio::test(start_paused = true)]
async fn the_second_half_tries_the_configuration_without_the_pin_first() {
    let sim = with(upgraded(), "s2r2", "trial", "refused Code: 115. DB::Exception: unknown setting\n");
    halts(&sim, Command::Finish, "configuration-refused").await;
    assert_eq!(stops(&sim, 0), Vec::<String>::new());
    let trials: Vec<_> = sim.journal().0.into_iter().filter(|call| call.text == trial::LABEL).collect();
    assert!(trials.iter().all(|call| call.full.contains("\npin='drop'\n")), "{trials:?}");
}

/// Its ports would stay closed.
#[tokio::test(start_paused = true)]
async fn a_server_that_cannot_load_its_files_again_stays_in_service() {
    let sim = with(shared(NEW), "s1r2", "reload", "while parsing setting 'max_connections' value");
    let error = Command::restart(Service::Server, None).run(&sim).await.unwrap_err().to_string();
    assert!(error.contains("[reload-fails]") && error.contains("max_connections"), "{error}");
    assert_eq!(sim.journal().count("s1r2 detach_traffic"), 0);
    assert_eq!(mark(&sim, "s1r2"), None);
    everybody_serves(&sim);
}

/// People paste what kh prints into tickets.
#[tokio::test(start_paused = true)]
async fn what_a_server_quotes_is_not_repeated() {
    let restart = Command::restart(Service::Server, None);
    let quotes = "Code: 6. DB::Exception: Cannot parse 'hunter2' of the setting `max_threads`";
    let refused = with(shared(NEW), "s2r2", "trial", &format!("refused {quotes}\n"));
    let unknown = shared(NEW);
    unknown.on_sql(VIEWS, move |ask, _| Err(ask.sql_error(6, quotes)));
    for sim in [refused, unknown] {
        let told = restart.run(&sim).await.unwrap_err().to_string();
        assert!(told.contains("max_threads") && !told.contains("hunter2"), "{told}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_server_without_a_table_of_its_shard_stays_in_service() {
    let lacking = |sim: SimCluster| {
        sim.with(|state| {
            state.add_replicated_table("app.fresh", 1);
            state.machine_mut("s1r2").clickhouse.databases.get_mut("app").unwrap().tables.remove("fresh");
        });
        sim
    };
    let restart = Command::restart(Service::Server, Some("s1r2"));
    refuses("restart", || lacking(shared(NEW)), restart.clone(), "tables-missing").await;
    refuses("the second half", || lacking(upgraded()), Command::Finish, "tables-missing").await;
    refuses("upgrade", || lacking(shared(OLD)), Command::upgrade(Service::Server, NEW), "tables-missing").await;
    let error = restart.run(&lacking(shared(NEW))).await.unwrap_err().to_string();
    assert!(error.contains("app.fresh is missing; s1r1 has it"), "{error}");

    let hidden = || {
        let sim = shared(NEW);
        sim.on_sql("CHECK GRANT ...", |_, _| Ok(rows(vec![vec![("result", json!(0))]])));
        sim
    };
    refuses("a user that sees less", hidden, restart, "tables-hidden").await;

    // Somebody makes it on one server while the other one is restarted, or while this one is emptied.
    for (at, why) in
        [("join-traffic:s1r1", &["tables-missing"][..]), ("flush:s1r2", &["tables-missing", "back-in-service"])]
    {
        let sim = apart(NEW);
        let mut cx = sim.op_cx();
        let there = sim.clone();
        cx.events = Arc::new(Watcher(move |event| {
            if matches!(&event, Event::StepSkipped { step, .. } | Event::StepFinished { step } if step == at) {
                lacking(there.clone());
            }
        }));
        let found = Command::restart(Service::Server, None).run_in(cx).await.map(|_| ());
        assert_eq!(rules(found), why, "{at}");
        assert_eq!(stops(&sim, 0), ["s1r1"], "{at}");
        everybody_serves(&sim);
    }
}

#[tokio::test(start_paused = true)]
async fn a_keeper_that_does_not_answer_is_not_left_out_in_silence() {
    let upgrade = Command::upgrade(Service::Server, NEW);
    let pinned = || {
        let sim = apart(NEW);
        pin_servers(&sim);
        for node in ["k1", "k2", "k3"] {
            let file = File { contents: "pin".into(), mode: 0o644, owner: "root:root".into() };
            sim.with(|state| state.machine_mut(node).files.insert(KEEPER_PIN.into(), file));
        }
        sim
    };
    let silent = |sim: SimCluster| {
        sim.with(|state| state.machine_mut("k2").reachable = false);
        sim
    };
    refuses("silent", || silent(apart(OLD)), upgrade.clone(), "node-unknown").await;
    refuses("silent at the second half", || silent(pinned()), Command::Finish, "node-unknown").await;
    let down = |sim| stop_unit(sim, "k2", "clickhouse-keeper");
    refuses("down", || down(apart(OLD)), upgrade, "service-down").await;
    refuses("down at the second half", || down(pinned()), Command::Finish, "service-down").await;
    let error = Command::Finish.run(&down(pinned())).await.unwrap_err().to_string();
    assert!(error.contains("clickhouse-keeper on k2 does not run") && !error.contains("old version"), "{error}");
}

/// The Keeper on the node that this operation works on runs, and does not answer.
#[tokio::test(start_paused = true)]
async fn the_pin_of_a_silent_keeper_stays() {
    let whole = upgraded();
    Command::Finish.run(&whole).await.unwrap();
    let stop = whole.journal().0.iter().position(|call| call.matches("s1r1 run stop clickhouse-server")).unwrap();
    let sim = upgraded();
    assert!(sim.run_until(CrashPoint::Before(stop + 1), |sim| plain(Command::Finish, sim)).await.is_none());
    sleep(MINUTE).await;
    let id = sim.with(|state| state.machine("s1r1").tags[tags::OP_ID].clone());
    sim.inject(On::next(Kind::KeeperStatus).matching("s1r1").always(), Fault::Fails("no answer".into()));
    let plan = Command::Finish.plan(&sim.op_cx(), &OperationId::parse(&id).unwrap()).await.unwrap();
    let will_not = plan.will_not.join("\n");
    assert!(will_not.contains("because s1r1 does not say which version it runs"), "{will_not}");
    assert!(plan.steps.iter().all(|step| !step.id().starts_with("remove-Keeper")), "{will_not}");
}

#[tokio::test(start_paused = true)]
async fn a_keeper_with_other_packages_needs_the_upgrade_of_keeper() {
    let sim = with(shared(NEW), "s1r2", "binary", "26.8.80.1");
    let error = Command::restart(Service::Keeper, None).run(&sim).await.unwrap_err().to_string();
    assert!(error.contains("[version-changed]") && error.contains("`kh upgrade 26.8.80.1 --keeper`"), "{error}");
    let error = Command::restart(Service::Server, None).run(&sim).await.unwrap_err().to_string();
    assert!(error.contains("[version-changed]") && error.contains("`kh upgrade 26.8.80.1`"), "{error}");
}

/// The parts of the time before the first pin are still there, and so is the way back to that version.
#[tokio::test(start_paused = true)]
async fn a_pin_that_is_left_stays_as_it_is() {
    let sim = shared(NEW);
    pin_servers(&sim);
    sim.with(|state| state.machine_mut("s2r2").clickhouse.version = "26.5.1.1".into());
    let before = SERVERS.map(|node| file(&sim, node, PIN));
    Command::upgrade(Service::Server, NEW).run(&sim).await.unwrap();
    assert_eq!(stops(&sim, 0), ["s2r2"]);
    assert_eq!(SERVERS.map(|node| file(&sim, node, PIN)), before);
}

#[tokio::test(start_paused = true)]
async fn a_new_server_counts_as_done_only_when_it_follows_the_pin() {
    let half = || {
        let sim = shared(OLD);
        sim.with(|state| state.machine_mut("s1r1").clickhouse.version = NEW.into());
        sim
    };
    // Somebody has upgraded it by hand.
    let sim = half();
    Command::upgrade(Service::Server, NEW).run(&sim).await.unwrap();
    stopped_once(&sim, &SERVERS, "clickhouse-server");
    assert!(file(&sim, "s1r1", PIN).is_some());

    let sim = half();
    let look = On::next(Kind::Query).matching("s1r1 query WITH changes AS");
    sim.inject(look.always(), Fault::Fails("(total) memory limit exceeded".into()));
    assert_eq!(Command::upgrade(Service::Server, NEW).refused(&sim).await, ["cluster-unknown"]);
    nothing_changed(&sim, 0);
}

/// The packages are new, and the process is not.
#[tokio::test(start_paused = true)]
async fn a_server_that_still_runs_the_old_version_gets_no_clients() {
    let sim = with(shared(OLD), "s1r1", "ignores-packages", "yes");
    let command = Command::upgrade(Service::Server, NEW);
    // It waits for an hour, as for a server that loads its tables.
    let ended = tokio::time::timeout(10 * MINUTE, command.run(&sim)).await;
    assert!(ended.is_err(), "{ended:?}");
    assert!(!sim.with(|state| state.machine("s1r1").in_traffic));
    assert_eq!(stops(&sim, 0), ["s1r1"]);
}

#[tokio::test(start_paused = true)]
async fn a_keeper_whose_version_nobody_can_read_is_asked_again() {
    let sim = with(keepers_left(), "k1", "ignores-packages", "yes");
    let mut cx = sim.op_cx();
    let there = sim.clone();
    cx.events = Arc::new(Watcher(move |event| {
        if matches!(&event, Event::StepFinished { step } if step == "start-clickhouse-keeper:k1") {
            there.inject(On::next(Kind::KeeperStatus).matching("k1"), Fault::Fails("no answer".into()));
        }
    }));
    let found = Command::upgrade(Service::Keeper, NEW).run_in(cx).await.map(|_| ());
    sim.assert_faults_used();
    assert_eq!(rules(found), ["wrong-version"]);
}

#[tokio::test(start_paused = true)]
async fn a_keeper_stops_only_in_a_healthy_cluster() {
    let restart = Command::restart(Service::Keeper, Some("k1"));
    let down = || stop_unit(apart(NEW), "k2", "clickhouse-keeper");
    refuses("another member is down", down, restart.clone(), "keeper-member-down").await;
    let sick = || {
        let sim = apart(NEW);
        sim.with(|state| {
            let table = state.machine_mut("s1r2").clickhouse.table_mut("app.events").unwrap();
            table.replica.as_mut().unwrap().readonly = true;
        });
        sim
    };
    refuses("a server is not well", sick, restart, "node-not-ready").await;
}

#[tokio::test(start_paused = true)]
async fn the_stop_of_another_operation_does_not_count() {
    for (command, kind) in [
        (Command::restart(Service::Server, Some("s1r1")), "clickhouse-server"),
        (Command::restart(Service::Keeper, Some("s1r1")), "clickhouse-keeper"),
    ] {
        let sim = shared(NEW);
        sim.with(|state| {
            let other = format!("stopped upgrade:servers to {NEW}:0193e4a0000070008000000000000001\nstart 1\n");
            let file = File { contents: other.into(), mode: 0o644, owner: "root:root".into() };
            state.machine_mut("s1r1").files.insert(format!("/run/keephouse/{kind}.stopped-by"), file);
        });
        command.run(&sim).await.unwrap();
        let journal = sim.journal();
        assert_eq!(journal.count(&format!("s1r1 run stop {kind}")), 1, "{journal}");
        if kind == "clickhouse-server" {
            journal.assert_order(&["s1r1 detach_traffic", "s1r1 run stop"]);
        }
        everybody_serves(&sim);
    }
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_is_cut_short_is_no_answer() {
    for command in [Command::restart(Service::Server, None), Command::upgrade(Service::Server, NEW), Command::Finish] {
        refuses("cut short", || with(shared(NEW), "s1r2", "cut", "yes"), command, "node-unknown").await;
    }
}

#[tokio::test(start_paused = true)]
async fn another_pin_is_another_trial() {
    let sim = shared(NEW);
    let cx = sim.op_cx();
    let target = Target::of(&sim.node("s1r1"));
    let trial = |version: &str, pin| Trial::new(&target, version.parse().unwrap(), "default", pin);
    let first = || trial(NEW, PinFile::Write("<compatibility>26.3</compatibility>\n".into()));
    assert_eq!(first().state(&cx).await.unwrap(), StepState::Ready);
    first().run(&cx).await.unwrap();
    assert_eq!(first().state(&cx).await.unwrap(), StepState::Done);
    let others = [
        trial(NEW, PinFile::Write("<compatibility>26.5</compatibility>\n".into())),
        trial(NEW, PinFile::Keep),
        trial(NEW, PinFile::Drop),
        trial(OLD, PinFile::Write("<compatibility>26.3</compatibility>\n".into())),
        first().proving((26, 3)),
    ];
    for (number, other) in others.iter().enumerate() {
        assert_eq!(other.state(&cx).await.unwrap(), StepState::Ready, "{number}");
    }
    // The pin itself is no change when the trial has brought it along.
    pin_servers(&sim);
    assert_eq!(first().state(&cx).await.unwrap(), StepState::Done);
    sim.with(|state| {
        let file = File { contents: "new".into(), mode: 0o644, owner: "root:root".into() };
        state.machine_mut("s1r1").files.insert("/etc/clickhouse-server/users.d/own.xml".into(), file);
    });
    assert_eq!(first().state(&cx).await.unwrap(), StepState::Ready);
}

/// 26.3 does not start with the pin that keeps the snapshots of 26.8 readable.
#[tokio::test(start_paused = true)]
async fn the_pin_of_keeper_goes_when_the_packages_go_back() {
    let sim = upgraded();
    let cx = OpCx { keeper: Arc::new(OtherKeeper { version: Some(OLD), ..OtherKeeper::of(&sim) }), ..sim.op_cx() };
    Command::downgrade(OLD).run_in(cx).await.unwrap();
    for node in ["s1r1", "s1r2", "s2r1"] {
        assert_eq!((version(&sim, node), file(&sim, node, KEEPER_PIN)), (OLD.into(), None), "{node}");
        let gone = format!("{node} run remove a configuration file");
        sim.journal().assert_order(&[
            &format!("{node} run packages: install"),
            &gone,
            &format!("{node} run start clickhouse-server"),
        ]);
    }
}

/// Their rows are sent on before the stop, so nobody misses them.
#[tokio::test(start_paused = true)]
async fn tables_that_pass_rows_on_are_no_outage() {
    let sim = shared(NEW);
    sim.with(|state| {
        let databases = &mut state.machine_mut("s1r2").clickhouse.databases;
        for engine in ["Buffer", "Distributed"] {
            let uuid = "00000000-0000-0000-0000-000000000000".to_owned();
            let create_query = format!("CREATE TABLE app.{engine} (`id` UInt64) ENGINE = {engine}(...)");
            let table = Table { engine: engine.into(), uuid, create_query, parts: vec![], replica: None };
            databases.get_mut("app").unwrap().tables.insert(engine.into(), table);
        }
    });
    let restart = Command::restart(Service::Server, None);
    restart.run(&sim).await.unwrap();
    everybody_serves(&sim);

    // A real server says that a Distributed table has files of its own, and how many bytes wait in them.
    let list = |engine: &'static str| {
        let sim = shared(NEW);
        sim.on_sql("SELECT database, name, toString(t.uuid) AS uuid...", move |_, _| {
            let columns = ["database", "name", "uuid", "engine", "rows", "bytes", "has_own_data", "storage_policy"];
            let row =
                vec![json!("app"), json!("t"), json!(""), json!(engine), json!(null), json!(9), json!(true), json!("")];
            Ok(Rows { columns: columns.map(Into::into).into(), rows: vec![row] })
        });
        sim
    };
    let operation = OperationId::new(RESTART, "servers").unwrap();
    restart.plan(&list("Distributed").op_cx(), &operation).await.unwrap();
    let refused = restart.plan(&list("Log").op_cx(), &operation).await;
    assert_eq!(rules(refused.map(|_| ()))[0], "unreplicated-data");
}

/// Keeper reads a changed file while it runs, and nobody can ask it afterwards what it had started with.
#[tokio::test(start_paused = true)]
async fn keeper_remembers_its_settings_before_a_file_of_it_goes() {
    let sim = upgraded();
    let cx = OpCx { keeper: Arc::new(OtherKeeper::of(&sim)), ..sim.op_cx() };
    Command::Finish.run_in(cx).await.unwrap();
    let journal = sim.journal();
    journal.assert_before_each(REMEMBER_LABEL, &format!("rm -f {KEEPER_PIN}"));
    assert_eq!(journal.count(&format!("rm -f {KEEPER_PIN}")), 3);
    assert_eq!(journal.count(REMEMBER_LABEL), 3, "it is of no use for the files of a server");

    // Without the note the file stays.
    let sim = upgraded();
    let cx = OpCx { keeper: Arc::new(OtherKeeper::of(&sim)), ..sim.op_cx() };
    sim.on_script(REMEMBER_LABEL, |_, _| Err(Error::NotFound("an answer".into())));
    Command::Finish.run_in(cx).await.unwrap_err();
    assert_eq!(sim.journal().count(&format!("rm -f {KEEPER_PIN}")), 0);
}
