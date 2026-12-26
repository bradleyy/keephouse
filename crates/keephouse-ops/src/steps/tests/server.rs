use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use keephouse_core::exec::Output;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{Step, StepState};
use keephouse_core::sql::Rows;
use keephouse_core::{Error, Result};
use keephouse_testkit::{Fault, Kind, On, SimCluster};

use super::{blocked, state};
use crate::begin::OperationId;
use crate::observe::{Activity, Service, service_state};
use crate::steps::*;
use crate::testing::{cluster, get, op, rules, run, set, teach, warned};

const PATIENCE: Duration = Duration::from_secs(300);

fn target(sim: &SimCluster) -> Target {
    Target::of(&sim.node("s1r1"))
}

fn stop(sim: &SimCluster) -> StopService {
    StopService::new(target(sim), Service::Server, &op())
}

/// Signals that reached the server.
fn signals(sim: &SimCluster) -> usize {
    sim.journal().count("run stop clickhouse-server")
}

#[tokio::test(start_paused = true)]
async fn a_server_that_is_stopping_gets_no_second_signal() {
    let sim = cluster();
    sim.with(|state| state.timing.stop = Duration::from_secs(300));
    // It was told, and is busy with its last query. `systemctl` hung up on us.
    sim.on_script("look at clickhouse-server", |ask, _| {
        let since = ask.machine().files.contains_key("/sim/told");
        let done = ask.machine().files.contains_key("/sim/done");
        let said = if done {
            "inactive\n"
        } else if since {
            "deactivating\n"
        } else {
            "active\n"
        };
        let note = ask.machine().files.get("/run/keephouse/clickhouse-server.stopped-by").map(|f| f.contents.clone());
        let note = String::from_utf8(note.unwrap_or_default()).unwrap();
        Ok(Output { status: 0, stdout: format!("{said}{note}\n"), stderr: String::new(), truncated: false })
    });
    sim.on_script("stop clickhouse-server", |ask, _| {
        let machine = ask.machine_mut();
        let file = keephouse_testkit::state::File { contents: vec![], mode: 0o644, owner: "root:root".into() };
        machine.files.insert("/sim/told".into(), file);
        Err(Error::Exec { node: "s1r1".into(), status: "no status".into(), stderr: "connection lost".into() })
    });
    let other = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(120)).await;
        set(&other, "s1r1", "done", "");
    });
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    assert_eq!(signals(&sim), 1);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_was_started_again_is_left_alone() {
    let sim = cluster();
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    run(&sim, vec![Box::new(StartService::new(target(&sim), Service::Server))]).await.unwrap();
    let before = sim.journal().0.len();
    let drain: Vec<Box<dyn Step>> = vec![
        Box::new(LeaveTraffic::new(target(&sim), &op())),
        Box::new(CloseListeners::new(target(&sim), &op())),
        Box::new(WaitQuiet::new(target(&sim), &op(), PATIENCE)),
        Box::new(Flush::new(target(&sim), &op())),
        Box::new(HandOver::before_restart(target(&sim), &op())),
        Box::new(stop(&sim)),
    ];
    run(&sim, drain).await.unwrap();
    assert_eq!(signals(&sim), 1);
    let after = keephouse_testkit::Journal(sim.journal().0.split_off(before));
    assert_eq!(after.count("detach_traffic") + after.count("STOP LISTEN"), 0);

    // Another operation has every right to stop it.
    let other = crate::begin::OperationId::new("restart", "s1r1").unwrap();
    assert_eq!(state(&sim, &StopService::new(target(&sim), Service::Server, &other)).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_fell_over_by_itself_is_not_taken_for_drained() {
    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    assert_eq!(state(&sim, &Flush::new(target(&sim), &op())).await, StepState::Done, "nothing can be flushed");
    let down = async |step: HandOver| match step.state(&sim.op_cx()).await.unwrap() {
        StepState::Blocked(refusals) => (refusals[0].rule.clone(), refusals[0].fix.clone().unwrap()),
        state => panic!("it is {state:?}"),
    };
    let flag = "--accept-unknown-parts";
    let (rule, fix) = down(HandOver::before_restart(target(&sim), &op())).await;
    assert!(rule == "server-down" && !fix.contains(flag), "{rule}: {fix}");
    let removal = |policy| HandOver::before_removal(target(&sim), &op(), policy);
    let (rule, fix) = down(removal(RemovalPolicy::default())).await;
    assert!(rule == "server-down" && fix.contains(flag), "{rule}: {fix}");
    // Then it is for the check before the machine is destroyed.
    let accepted = RemovalPolicy { accept_unknown_parts: true, ..RemovalPolicy::default() };
    assert_eq!(state(&sim, &removal(accepted)).await, StepState::Done);
}

#[tokio::test(start_paused = true)]
async fn nothing_stops_during_a_backup_or_on_the_wrong_machine() {
    let sim = cluster();
    set(&sim, "s1r1", "backups", "1");
    assert_eq!(blocked(&sim, &stop(&sim)).await, ["backup-running"]);
    set(&sim, "s1r1", "backups", "0");
    set(&sim, "s1r1", "own-id", "i-other");
    assert_eq!(blocked(&sim, &stop(&sim)).await, ["wrong-machine"]);
}

#[tokio::test(start_paused = true)]
async fn keeper_is_not_stopped_when_the_others_cannot_do_without_it() {
    let sim = cluster();
    let step = StopService::new(target(&sim), Service::Keeper, &op());
    assert_eq!(state(&sim, &step).await, StepState::Ready);
    sim.with(|state| state.machine_mut("s2r1").services.insert("clickhouse-keeper".into(), false));
    assert_eq!(blocked(&sim, &step).await, ["keeper-quorum"]);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_does_not_start_is_reported_and_not_started_forever() {
    let sim = cluster();
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    let start = || StartService::new(target(&sim), Service::Server);
    sim.inject(On::next(Kind::Run).matching("start clickhouse-server"), Fault::Exits(1, "bad config".into()));
    let result = run(&sim, vec![Box::new(start())]).await;
    assert!(result.as_ref().is_err_and(|e| e.to_string().contains("bad config")), "{result:?}");
    assert_eq!(rules(result), ["start-failed"]);
    assert_eq!(sim.journal().count("run start clickhouse-server"), 1);
    run(&sim, vec![Box::new(start())]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_ports_close_and_we_still_get_in() {
    // With a port of its own, keephouse closes all of them.
    let sim = cluster();
    run(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await.unwrap();
    assert!(get(&sim, "s1r1", "closed").unwrap().ends_with("|native,http,extra"));

    // Otherwise the port it uses stays open, and only that one.
    for (way, closed) in [("native", "http,extra"), ("http", "native,extra")] {
        let sim = cluster();
        set(&sim, "s1r1", "way", way);
        let step = || CloseListeners::new(target(&sim), &op());
        run(&sim, vec![Box::new(step())]).await.unwrap();
        assert!(get(&sim, "s1r1", "closed").unwrap().ends_with(&format!("|{closed}")), "{way}");
        assert_eq!(state(&sim, &step()).await, StepState::Done);
        // The way in was only granted to this operation.
        let other = crate::begin::OperationId::new("restart", "s1r1").unwrap();
        assert_eq!(state(&sim, &CloseListeners::new(target(&sim), &other)).await, StepState::Ready);
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_that_locked_itself_out_finds_its_way_back() {
    for way in ["native", "http"] {
        let sim = cluster();
        set(&sim, "s1r1", "way", way);
        // Everything is closed, and nobody noted anything.
        let node = sim.node("s1r1");
        let all = keephouse_core::sql::Query::new("SYSTEM STOP LISTEN QUERIES ALL");
        keephouse_core::sql::Sql::execute(&sim, &node, &all).await.unwrap();
        run(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await.unwrap();
        assert!(!get(&sim, "s1r1", "closed").unwrap().contains(way));
    }
}

#[tokio::test(start_paused = true)]
async fn a_port_under_protocols_is_a_port_for_clients() {
    let sim = cluster();
    set(&sim, "s1r1", "extra-port", "9500");
    // What `QUERIES DEFAULT` leaves.
    let started = sim.with(|state| format!("{:?}", state.machine("s1r1").server_started_at));
    set(&sim, "s1r1", "closed", &format!("{started}|native,http"));
    let step = || CloseListeners::new(target(&sim), &op());
    assert_eq!(state(&sim, &step()).await, StepState::Ready);
    sim.on_sql("SYSTEM STOP LISTEN...", |_, _| Ok(keephouse_core::sql::Rows::default()));
    let error = run(&sim, vec![Box::new(step())]).await.unwrap_err().to_string();
    assert!(error.contains("port 9500 (extra) is still open"), "{error}");

    let sim = cluster();
    set(&sim, "s1r1", "extra-port", "9500");
    run(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await.unwrap();
    let closed = get(&sim, "s1r1", "closed").unwrap();
    assert!(closed.contains("extra") && !closed.contains("admin"), "{closed}");
}

#[tokio::test(start_paused = true)]
async fn a_server_that_keephouse_cannot_reach_any_more_gets_its_ports_back() {
    let sim = cluster();
    // Even with its own port left open, nothing gets through.
    sim.inject(On::next(Kind::Query).matching(HOLD_CONNECTION).always(), Fault::Fails("no route".into()));
    let error = run(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await.unwrap_err();
    assert!(error.to_string().contains("no route"), "{error}");
    assert_eq!(rules(Err(error)), ["locked-out"]);
    assert!(get(&sim, "s1r1", "closed").unwrap().ends_with('|'), "the ports are open");
}

#[tokio::test(start_paused = true)]
async fn one_failed_query_does_not_mean_that_keephouse_is_locked_out() {
    let sim = cluster();
    sim.inject(On::next(Kind::Query).matching(HOLD_CONNECTION).times(2), Fault::Fails("no route".into()));
    let (result, warnings) = warned(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await;
    result.unwrap();
    sim.assert_faults_used();
    assert!(warnings.is_empty(), "no port had to stay open: {warnings:?}");
}

#[tokio::test(start_paused = true)]
async fn ports_that_a_late_reload_opens_are_closed_again() {
    let sim = cluster();
    let is_closed = |sim: &SimCluster| get(sim, "s1r1", "closed").is_some_and(|c| !c.ends_with('|'));
    let server = sim.clone();
    let reload = tokio::spawn(async move {
        while !is_closed(&server) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        let open = keephouse_core::exec::Script::new(REOPEN_LABEL, "");
        keephouse_core::exec::NodeExec::run(&server, &server.node("s1r1"), &open).await.unwrap();
        assert!(!is_closed(&server), "the test reopens nothing");
    });
    run(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await.unwrap();
    reload.await.unwrap();
    assert!(is_closed(&sim));
}

#[tokio::test(start_paused = true)]
async fn a_busy_server_gets_its_clients_back() {
    let sim = cluster();
    set(&sim, "s1r1", "queries", "2");
    let steps: Vec<Box<dyn Step>> = vec![
        Box::new(LeaveTraffic::new(target(&sim), &op())),
        Box::new(CloseListeners::new(target(&sim), &op())),
        Box::new(WaitQuiet::new(target(&sim), &op(), PATIENCE)),
        Box::new(stop(&sim)),
    ];
    let result = run(&sim, steps).await;
    let message = result.as_ref().unwrap_err().to_string();
    assert!(message.contains("q1") && message.contains("app"), "it names the queries: {message}");
    assert_eq!(rules(result), ["still-busy"]);
    assert_eq!(signals(&sim), 0);
    assert!(sim.with(|state| state.machine("s1r1").in_traffic));
    assert!(get(&sim, "s1r1", "closed").unwrap().ends_with('|'), "the ports are open");
}

#[tokio::test(start_paused = true)]
async fn a_failed_way_back_does_not_hide_what_is_busy() {
    let sim = cluster();
    set(&sim, "s1r1", "queries", "1");
    sim.inject(On::next(Kind::AttachTraffic).always(), Fault::Fails("no such target group".into()));
    let result = run(&sim, vec![Box::new(WaitQuiet::new(target(&sim), &op(), PATIENCE))]).await;
    let message = result.as_ref().unwrap_err().to_string();
    assert!(message.contains("q1") && message.contains("still out of traffic"), "{message}");
    assert!(message.contains("no such target group"), "{message}");
    assert_eq!(rules(result), ["still-busy"]);
}

#[tokio::test(start_paused = true)]
async fn queries_of_other_servers_count_unless_they_cannot_be_kept_out() {
    let sim = cluster();
    set(&sim, "s1r1", "remote-queries", "1");
    let quiet = || WaitQuiet::new(target(&sim), &op(), PATIENCE);
    assert_eq!(state(&sim, &quiet()).await, StepState::Ready);
    // The native port has to stay open for keephouse, and through it they keep coming.
    set(&sim, "s1r1", "way", "native");
    run(&sim, vec![Box::new(CloseListeners::new(target(&sim), &op()))]).await.unwrap();
    assert_eq!(state(&sim, &quiet()).await, StepState::Done);
    // A read finds another replica when the server stops. A write breaks off in the middle.
    set(&sim, "s1r1", "remote-kind", "Insert");
    assert_eq!(state(&sim, &quiet()).await, StepState::Ready);
    set(&sim, "s1r1", "remote-queries", "0");
    set(&sim, "s1r1", "queries", "1");
    assert_eq!(state(&sim, &quiet()).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn a_pause_between_two_queries_is_not_quiet() {
    let sim = cluster();
    let client = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        set(&client, "s1r1", "queries", "1");
    });
    let quiet = WaitQuiet::new(target(&sim), &op(), PATIENCE);
    assert_eq!(state(&sim, &quiet).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn unknown_is_not_quiet() {
    let sim = cluster();
    sim.inject(On::next(Kind::Query).matching("system.processes").always(), Fault::Fails("timeout".into()));
    let quiet = WaitQuiet::new(target(&sim), &op(), Duration::from_secs(60));
    assert!(quiet.state(&sim.op_cx()).await.is_err());
    assert_eq!(rules(quiet.run(&sim.op_cx()).await), ["still-busy"]);
}

#[tokio::test(start_paused = true)]
async fn the_last_server_stays_in_traffic() {
    let sim = cluster();
    sim.with(|state| state.machines.iter_mut().filter(|m| m.name() != "s1r1").for_each(|m| m.in_traffic = false));
    assert_eq!(blocked(&sim, &LeaveTraffic::new(target(&sim), &op())).await, ["last-in-traffic"]);
}

#[tokio::test(start_paused = true)]
async fn the_last_parts_go_to_a_peer_before_the_stop() {
    let sim = cluster();
    let hand_over = || HandOver::before_removal(target(&sim), &op(), RemovalPolicy::default());
    sim.with(|state| {
        state.lag("s1r2", Duration::from_secs(30), Some(Duration::from_secs(40)));
        state.insert("s1r1", "app.events", 10);
    });
    assert_eq!(state(&sim, &hand_over()).await, StepState::Ready);
    run(&sim, vec![Box::new(hand_over())]).await.unwrap();
    sim.journal().assert_order(&["s1r2 execute SYSTEM SYNC REPLICA `app`.`events` LIGHTWEIGHT FROM 's1r1'"]);
    let parts = |node| sim.with(|state| state.machine(node).table("app.events").unwrap().parts.len());
    assert_eq!((parts("s1r1"), parts("s1r2")), (6, 6));
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_loses_its_keeper_for_a_moment_fetches_all_the_same() {
    let sim = cluster();
    sim.with(|state| {
        state.lag("s1r2", Duration::from_secs(30), Some(Duration::from_secs(40)));
        state.insert("s1r1", "app.events", 10);
    });
    let asked = AtomicU32::new(0);
    sim.on_sql("SYSTEM SYNC REPLICA ... LIGHTWEIGHT FROM ...", move |ask, _| {
        if asked.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err(ask.sql_error(236, "Shutdown is called for table"));
        }
        ask.takes = Duration::from_secs(60);
        Ok(Rows::default())
    });
    let hand_over = HandOver::before_removal(target(&sim), &op(), RemovalPolicy::default());
    run(&sim, vec![Box::new(hand_over)]).await.unwrap();
    assert_eq!(sim.journal().count("s1r2 execute SYSTEM SYNC REPLICA"), 2);
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_never_catches_up_keeps_the_node_alive() {
    let sim = cluster();
    sim.with(|state| {
        state.lag("s1r2", Duration::from_secs(5), None);
        state.insert("s1r1", "app.events", 10);
    });
    let result = run(&sim, vec![Box::new(HandOver::before_restart(target(&sim), &op())), Box::new(stop(&sim))]).await;
    assert!(matches!(result, Err(Error::Timeout { .. })), "{result:?}");
    assert_eq!(signals(&sim), 0);
}

#[tokio::test(start_paused = true)]
async fn a_table_of_its_own_stops_a_removal_and_not_a_restart() {
    let sim = cluster();
    sim.with(|state| state.add_local_table("s1r1", "app.notes", 7));
    assert_eq!(state(&sim, &HandOver::before_restart(target(&sim), &op())).await, StepState::Done);
    let policy = RemovalPolicy::default();
    let removal = |policy| HandOver::before_removal(target(&sim), &op(), policy);
    assert_eq!(blocked(&sim, &removal(policy)).await, ["unreplicated-data"]);
    let accepted = RemovalPolicy { accept_unreplicated_loss: true, ..policy };
    assert_eq!(state(&sim, &removal(accepted)).await, StepState::Done);
}

#[tokio::test(start_paused = true)]
async fn buffers_are_flushed_in_the_order_in_which_rows_move() {
    let sim = cluster();
    set(&sim, "s1r1", "pending", "distributed app.d\nbuffer app.b\nasync .");
    run(&sim, vec![Box::new(Flush::new(target(&sim), &op()))]).await.unwrap();
    let journal = sim.journal();
    let flushes = journal.0.iter().map(|call| call.text.as_str());
    let flushes: Vec<_> =
        flushes.filter(|t| t.contains("FLUSH ASYNC") || t.contains("OPTIMIZE") || t.contains("FLUSH DIST")).collect();
    let first = ["SYSTEM FLUSH ASYNC INSERT QUEUE", "OPTIMIZE TABLE `app`.`b`", "SYSTEM FLUSH DISTRIBUTED `app`.`d`"];
    assert_eq!(flushes[..3], first, "{flushes:?}");
}

#[tokio::test(start_paused = true)]
async fn inserts_that_no_table_took_are_told() {
    for (log, says) in
        [(Some("app.strict (VIOLATED_CONSTRAINT)"), "app.strict (VIOLATED_CONSTRAINT)"), (None, "no log")]
    {
        let sim = cluster();
        set(&sim, "s1r1", "pending", "async .");
        set(&sim, "s1r1", "refused-inserts", "2");
        if let Some(log) = log {
            set(&sim, "s1r1", "flush-errors", log);
        }
        let (result, warnings) = warned(&sim, vec![Box::new(Flush::new(target(&sim), &op()))]).await;
        result.unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("2 asynchronous inserts on s1r1") && warnings[0].contains(says), "{warnings:?}");
    }
    let sim = cluster();
    set(&sim, "s1r1", "pending", "async .");
    let (_, warnings) = warned(&sim, vec![Box::new(Flush::new(target(&sim), &op()))]).await;
    assert_eq!(warnings, [""; 0], "all of them arrived");
}

/// Why a server is not ready for traffic after `change`.
async fn unready_after(change: impl FnOnce(&SimCluster)) -> Result<()> {
    let sim = cluster();
    change(&sim);
    let step = WaitReady::new(target(&sim), Duration::from_secs(30));
    assert_eq!(state(&sim, &step).await, StepState::Ready);
    run(&sim, vec![Box::new(step), Box::new(JoinTraffic::new(target(&sim)))]).await
}

#[tokio::test(start_paused = true)]
async fn a_server_that_is_not_ready_gets_no_traffic() {
    type Change = fn(&SimCluster);
    let changes: [(&str, Change); 7] = [
        ("still loading", |sim| set(sim, "s1r1", "loading", "3")),
        ("failed to load", |sim| set(sim, "s1r1", "failed-to-load", "app.broken")),
        ("app.events is missing", |sim| {
            sim.with(|state| state.machine_mut("s1r1").clickhouse.databases.remove("app"));
        }),
        ("behind", |sim| sim.with(|state| state.lag("s1r1", Duration::from_secs(300), None))),
        ("read-only", |sim| {
            sim.with(|state| {
                let table = state.machine_mut("s1r1").clickhouse.table_mut("app.events").unwrap();
                table.replica.as_mut().unwrap().readonly = true;
            });
        }),
        ("Keeper member 1 does not take part", |sim| {
            sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), false));
        }),
        ("9000", |sim| {
            let started = sim.with(|state| format!("{:?}", state.machine("s1r1").server_started_at));
            set(sim, "s1r1", "closed", &format!("{started}|native"));
        }),
    ];
    for (why, change) in changes {
        let error = unready_after(change).await.expect_err(why).to_string();
        assert!(error.contains(why), "{why}: {error}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_wrong_version_is_not_ready() {
    let sim = cluster();
    let step = |version: &str| WaitReady::new(target(&sim), PATIENCE).with_version(version);
    assert_eq!(state(&sim, &step("26.8.74.6")).await, StepState::Done);
    assert_eq!(state(&sim, &step("26.12.5.12")).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn the_note_of_a_stop_tells_who_did_it() {
    let sim = cluster();
    let node = sim.node("s1r1");
    let look = || service_state(&sim, &node, Service::Server);
    assert!(!look().await.unwrap().was_stopped_by(op().as_str()));
    run(&sim, vec![Box::new(stop(&sim))]).await.unwrap();
    let after = look().await.unwrap();
    assert_eq!(after.activity, Activity::Stopped);
    assert!(after.was_stopped_by(op().as_str()));
    assert!(!after.was_stopped_by("restart:s1r1:x"));
}

/// ClickHouse throws these rows away when it stops, whatever anybody flushes.
#[tokio::test(start_paused = true)]
async fn rows_that_have_nowhere_to_go_are_not_flushed_into_nothing() {
    let sim = cluster();
    let flush = || Flush::new(target(&sim), &op());
    set(&sim, "s1r1", "pending", "async .\ndead-end app.lone");
    assert_eq!(blocked(&sim, &flush()).await, ["rows-cannot-be-flushed"]);
    assert_eq!(sim.journal().count("SYSTEM FLUSH"), 0);

    // The operator gives them up. The others still go on their way.
    let policy = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    let given_up = Flush::before_removal(target(&sim), &op(), &policy);
    run(&sim, vec![Box::new(given_up)]).await.unwrap();
    assert_eq!(sim.journal().count("SYSTEM FLUSH ASYNC INSERT QUEUE"), 1);
    assert_eq!(get(&sim, "s1r1", "pending").unwrap(), "dead-end app.lone");
}

/// A table that is read-only takes no rows. ClickHouse says so for a buffer, and drops asynchronous inserts.
#[tokio::test(start_paused = true)]
async fn nothing_is_flushed_into_a_table_that_is_read_only() {
    let sim = cluster();
    sim.with(|state| {
        let table = state.machine_mut("s1r1").clickhouse.table_mut("app.events").unwrap();
        table.replica.as_mut().unwrap().readonly = true;
    });
    for (pending, is_lost) in [("async .", true), ("buffer app.b", true), ("distributed app.d", false)] {
        set(&sim, "s1r1", "pending", pending);
        let flush = Flush::new(target(&sim), &op());
        if is_lost {
            let refused = flush.state(&sim.op_cx()).await.unwrap();
            let StepState::Blocked(refusals) = refused else { panic!("{pending}: {refused:?}") };
            assert!(refusals[0].reason.contains("app.events is read-only"), "{}", refusals[0]);
        } else {
            assert_eq!(state(&sim, &flush).await, StepState::Ready, "those go to other servers");
        }
    }
}

/// Other servers send rows until this one stops. A second look would find new parts, for ever.
#[tokio::test(start_paused = true)]
async fn a_server_that_comes_back_hands_over_once() {
    let sim = cluster();
    let step = || HandOver::before_restart(target(&sim), &op());
    let new_part = || {
        sim.with(|state| {
            state.lag("s1r2", Duration::from_secs(5), Some(Duration::from_secs(20)));
            state.insert("s1r1", "app.events", 10);
        });
    };
    new_part();
    assert_eq!(state(&sim, &step()).await, StepState::Ready);
    run(&sim, vec![Box::new(step())]).await.unwrap();
    new_part();
    assert_eq!(state(&sim, &step()).await, StepState::Done);
    // Only this operation has seen that.
    let other = OperationId::parse("restart:s1r1:0193e4a0000070008000000000000002").unwrap();
    assert_eq!(state(&sim, &HandOver::before_restart(target(&sim), &other)).await, StepState::Ready);
    // And it says nothing about a node that is destroyed.
    let removal = HandOver::before_removal(target(&sim), &op(), RemovalPolicy::default());
    assert_eq!(state(&sim, &removal).await, StepState::Ready);

    // Nobody is there to take anything.
    let alone = teach(SimCluster::shape(1, 1).table("app.events", 5));
    let step = HandOver::before_restart(target(&alone), &op());
    assert_eq!(state(&alone, &step).await, StepState::Done);
}
