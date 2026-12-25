//! What goes wrong around a replacement, and what the next run makes of it.

use keephouse_core::cloud::Traffic;

use super::*;
use crate::steps::{MINUTE, SECOND};

type Change = fn(&mut State);

/// Whether the first replica has its clients and serves them.
pub(super) fn old_serves(sim: &SimCluster) -> bool {
    sim.with(|state| {
        let old = state.machine("i-0001");
        old.is_live() && old.in_traffic && old.runs("clickhouse-server")
    })
}

fn accept_unknown() -> RemovalPolicy {
    RemovalPolicy { accept_unknown_parts: true, ..RemovalPolicy::default() }
}

/// Everything that anybody was told to be written is on every server.
fn assert_all_have(sim: &SimCluster, parts: usize) {
    sim.with(|state| {
        for machine in state.machines.iter().filter(|m| m.is_live() && m.has_role(Role::Server)) {
            assert_eq!(machine.table("app.events").unwrap().parts.len(), parts, "{}", machine.name());
        }
    });
}

/// Clients write to the first replica whenever they get to it.
fn clients_of_the_old_one(sim: &SimCluster) -> (JoinHandle<()>, Arc<AtomicUsize>) {
    let (sim, answered) = (sim.clone(), Arc::new(AtomicUsize::new(0)));
    let count = answered.clone();
    let clients = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(4)).await;
            sim.with(|state| {
                let old = state.machine("i-0001");
                if old.is_live() && old.reachable && old.in_traffic && old.runs("clickhouse-server") {
                    state.insert("i-0001", "app.events", 10);
                    count.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    (clients, answered)
}

/// The operator has given the server up, and it comes back while the new machine is made. Its clients find it
/// before anybody else does.
#[tokio::test(start_paused = true)]
async fn a_server_that_comes_back_hands_over_what_it_has() {
    // A machine that was cut off, and a server that systemd was just starting.
    let absences: [(Change, Change); 2] = [
        (|state| state.machine_mut("i-0001").reachable = false, |state| state.machine_mut("i-0001").reachable = true),
        (
            |state| {
                state.machine_mut("i-0001").services.insert("clickhouse-server".into(), false);
            },
            |state| {
                state.machine_mut("i-0001").services.insert("clickhouse-server".into(), true);
            },
        ),
    ];
    for (goes, comes) in absences {
        for moment in ["launched", "ready"] {
            let sim = local_disks();
            set(&sim, "s1r2", "uses", "s1r3");
            sim.with(goes);
            let back = strike(&sim, move |state| {
                let is_new = |m: &&keephouse_testkit::state::Machine| m.name() == "s1r4";
                let new = state.machines.iter().find(is_new);
                let now = new.is_some_and(|m| moment == "launched" || m.runs("clickhouse-server"));
                if now {
                    comes(state);
                }
                now
            });
            let (clients, answered) = clients_of_the_old_one(&sim);
            let refused = replaced(sim.clone(), "s1r1", accept_unknown()).await;
            back.await.unwrap();
            assert_eq!(rules(refused), ["server-is-back"], "{moment}");
            assert_eq!(sim.journal().count("terminate"), 0);
            assert!(old_serves(&sim), "{moment}: nobody has taken its place yet");

            replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
            clients.abort();
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert_eq!(live(&sim), ["s1r2", "s1r3", "s1r4"]);
            let answered = answered.load(Ordering::Relaxed);
            assert!(answered > 5, "only {answered} inserts");
            assert_all_have(&sim, 5 + answered);
        }
    }
}

/// Between two looks of the last steps. It was taken out of traffic as a dead one, and gets that back.
#[tokio::test(start_paused = true)]
async fn a_server_that_comes_back_at_the_last_moment_gets_its_clients() {
    let sim = local_disks();
    go_silent(&sim);
    let begun = begin(sim.op_cx(), KIND, "s1r1", "test", &Idle).await.unwrap();
    let comes: fn(&SimCluster) = |sim| sim.with(|state| state.machine_mut("i-0001").reachable = true);
    let step = "leave-traffic:s1r1";
    let events = After::new(step, &sim, comes);
    let begun = Begun { cx: OpCx { events: events.clone(), ..begun.cx }, ..begun };
    let ready = plan(&begun, accept_unknown(), &setup()).await.unwrap();
    let refused = begun.execute(&ready.plan).await;
    events.started();
    let Err(Error::Halted { next, refusals }) = &refused else { panic!("{refused:?}") };
    assert_eq!((next.as_str(), refusals[0].rule.as_str()), ("terminate:s1r1", "server-is-back"));
    assert!(refusals[0].reason.contains("s1r1 is back in service"), "{}", refusals[0]);
    assert!(old_serves(&sim));
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_new_name(&sim);
}

/// Everything is ready for its end but a peer, which needs a minute to catch up. In that minute it comes back.
#[tokio::test(start_paused = true)]
async fn a_server_that_comes_back_while_a_peer_is_waited_for_gets_its_clients() {
    let sim = local_disks();
    go_silent(&sim);
    let begun = begin(sim.op_cx(), KIND, "s1r1", "test", &Idle).await.unwrap();
    let events = After::new("leave-traffic:s1r1", &sim, |sim| {
        sim.with(|state| {
            for peer in ["s1r2", "s1r3"] {
                state.lag(peer, 5 * MINUTE, Some(80 * SECOND));
                // It has every part all the same.
                for table in state.machine_mut(peer).clickhouse.tables_mut() {
                    let backlog = table.replica.as_mut().and_then(|replica| replica.backlog.as_mut());
                    table.parts.extend(backlog.into_iter().flat_map(|backlog| backlog.parts.drain(..)));
                }
            }
        });
        let sim = sim.clone();
        tokio::spawn(async move {
            tokio::time::sleep(45 * SECOND).await;
            sim.with(|state| state.machine_mut("i-0001").reachable = true);
        });
    });
    let begun = Begun { cx: OpCx { events: events.clone(), ..begun.cx }, ..begun };
    let ready = plan(&begun, accept_unknown(), &setup()).await.unwrap();
    let refused = begun.execute(&ready.plan).await;
    events.started();
    let Err(Error::Halted { next, refusals }) = &refused else { panic!("{refused:?}") };
    assert_eq!((next.as_str(), refusals[0].rule.as_str()), ("terminate:s1r1", "server-is-back"));
    assert!(refusals[0].reason.contains("s1r1 is back in service"), "{}", refusals[0]);
    assert_eq!(sim.journal().count("terminate"), 0);
    assert!(old_serves(&sim));
}

/// A run died while the last clients left it, and it comes back before the next run gets to its first step. Without
/// help it would lose them after all, a few minutes later.
#[tokio::test(start_paused = true)]
async fn a_server_that_comes_back_while_it_drains_keeps_its_clients() {
    const DRAINING: Duration = Duration::from_secs(1800);
    let sim = local_disks();
    sim.with(|state| state.timing.traffic = DRAINING);
    go_silent(&sim);
    let drains = strike(&sim, |state| state.machine("i-0001").traffic() == Traffic::Draining);
    tokio::select! {
        drains = drains => drains.unwrap(),
        ended = same_operation(sim.clone(), "s1r1", accept_unknown()) => panic!("nobody left it: {ended:?}"),
    }
    let operation = OperationId::parse(sim.node("s1r1").operation.as_deref().unwrap()).unwrap();
    let ready = build(&sim.op_cx(), &operation, accept_unknown(), &setup()).await.unwrap();
    sim.with(|state| {
        state.machine_mut("i-0001").reachable = true;
        assert_eq!(state.machine("i-0001").traffic(), Traffic::Draining);
        state.timing.traffic = Duration::from_secs(20);
    });
    assert_eq!(rules(ready.plan.execute(&sim.op_cx()).await), ["server-is-back"]);
    tokio::time::sleep(DRAINING).await;
    assert!(old_serves(&sim), "its clients are gone");
}

/// It was down when the plan was made, and ran when the operator had read it. It may still be loading its tables.
#[tokio::test(start_paused = true)]
async fn a_server_that_is_up_again_before_the_first_step_is_not_given_up() {
    for (answers, sign) in [(true, "ClickHouse on it answers"), (false, "ClickHouse on it runs")] {
        let sim = local_disks();
        set(&sim, "s1r1", "pending", "");
        let runs = |runs: bool| {
            sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), runs));
        };
        runs(false);
        let begun = begin(sim.op_cx(), KIND, "s1r1", "test", &Idle).await.unwrap();
        let ready = plan(&begun, accept_unknown(), &setup()).await.unwrap();
        runs(true);
        if !answers {
            sim.inject(On::next(Kind::Query).matching("s1r1 query").always(), Fault::Hangs);
        }
        let refused = begun.execute(&ready.plan).await;
        let Err(Error::Halted { refusals, .. } | Error::Refused(refusals)) = &refused else { panic!("{refused:?}") };
        assert_eq!(refusals[0].rule, "server-is-back");
        assert!(refusals[0].reason.contains(sign), "{}", refusals[0]);
        only_a_look(&sim);
    }
}

/// Nothing gets from here to the machine, and its peers still get its parts.
#[tokio::test(start_paused = true)]
async fn a_server_that_only_its_peers_hear_is_not_destroyed() {
    let sim = local_disks();
    set(&sim, "s1r2", "uses", "s1r3");
    for kind in [Kind::Run, Kind::Query] {
        sim.inject(On::next(kind).matching("s1r1 ").always(), Fault::Fails("no way there".into()));
    }
    let refused = replaced(sim.clone(), "s1r1", accept_unknown()).await;
    let Err(Error::Halted { refusals, .. } | Error::Refused(refusals)) = &refused else { panic!("{refused:?}") };
    assert_eq!(refusals[0].rule, "server-is-back");
    assert!(refusals[0].reason.contains("s1r2 sees in Keeper that it is alive"), "{}", refusals[0]);
    only_a_look(&sim);

    // This is what the refusal asks for.
    sim.with(|state| state.stop_machine("s1r1"));
    replaced(sim.clone(), "s1r1", accept_unknown()).await.unwrap();
    assert_new_name(&sim);
}

/// Tables may call their replicas something else than the tag of the machine does. Then its host tells which are on it.
#[tokio::test(start_paused = true)]
async fn a_server_is_heard_by_whatever_name_its_replicas_have() {
    /// Every way to it is broken from here, and its replicas are called `node-a`.
    fn renamed() -> SimCluster {
        let sim = local_disks();
        set(&sim, "s1r2", "uses", "s1r3");
        sim.with(|state| {
            let mut paths = Vec::new();
            for table in state.machine_mut("s1r1").clickhouse.tables_mut() {
                if let Some(replica) = &mut table.replica {
                    replica.name = "node-a".into();
                    paths.push(replica.path.clone());
                }
            }
            for path in paths {
                let names = state.keeper.replicas.get_mut(&path).unwrap();
                assert!(names.remove("s1r1"));
                names.insert("node-a".into());
            }
        });
        for kind in [Kind::Run, Kind::Query] {
            sim.inject(On::next(kind).matching("s1r1 ").always(), Fault::Fails("no way there".into()));
        }
        sim
    }
    let refused = async |sim: &SimCluster| {
        let refused = replaced(sim.clone(), "s1r1", accept_unknown()).await;
        let Err(Error::Halted { refusals, .. } | Error::Refused(refusals)) = &refused else { panic!("{refused:?}") };
        assert_eq!(refusals[0].rule, "server-is-back");
        only_a_look(sim);
        refusals[0].reason.clone()
    };
    let sim = renamed();
    let why = refused(&sim).await;
    assert!(why.contains("s1r2 sees in Keeper that it is alive"), "{why}");

    // Its host is another one than the tag says, so this may be any machine.
    let sim = renamed();
    for peer in ["s1r2", "s1r3"] {
        set(&sim, peer, "host-of-node-a", "10.0.0.7");
    }
    let why = refused(&sim).await;
    assert!(why.contains("the replica node-a of app.events, on 10.0.0.7, is active and may be the one on it"), "{why}");

    // This is what the refusal asks for.
    sim.with(|state| state.stop_machine("s1r1"));
    replaced(sim.clone(), "s1r1", accept_unknown()).await.unwrap();
    assert_new_name(&sim);
}

/// SQL has a way of its own to the machine, on which the agent is dead.
#[tokio::test(start_paused = true)]
async fn a_server_that_serves_and_takes_no_commands_is_for_the_operator() {
    for build in [local_disks as Build, network_disks] {
        for policy in [RemovalPolicy::default(), accept_unknown()] {
            let sim = build();
            sim.inject(On::next(Kind::Run).matching("s1r1 run").always(), Fault::Fails("the agent is dead".into()));
            assert_eq!(rules(replaced(sim.clone(), "s1r1", policy).await), ["no-commands"]);
            only_a_look(&sim);
        }
    }
}

/// The machine never comes back. Unlike a lost one it is still there, so it leaves traffic and is destroyed.
#[test]
fn a_silent_replica_is_given_up_and_built_again() {
    let build = || {
        let sim = local_disks();
        go_silent(&sim);
        sim
    };
    let command = |sim| same_operation(sim, "s1r1", accept_unknown());
    crate::testing::torture(build, command, |sim| {
        assert_new_name(sim);
        sim.journal().assert_order(&[
            "launch",
            "keeper_remove",
            "keeper_add",
            "s1r1 detach_traffic",
            "s1r1 terminate",
            "SYSTEM DROP REPLICA 's1r1'",
            "CREATE TABLE",
            "s1r4 attach_traffic",
        ]);
    });
}

/// The run that gave a server up dies at some moment, and then the machine is there again. Until the new one
/// has everything, the old one keeps its clients.
#[tokio::test(start_paused = true)]
async fn a_server_that_was_given_up_serves_until_the_new_one_does() {
    let run = |policy| move |sim| same_operation(sim, "s1r1", policy);
    let build = || {
        let sim = local_disks();
        // Long enough to see who serves in the meantime.
        sim.with(|state| state.timing.fetch = Duration::from_secs(300));
        go_silent(&sim);
        sim
    };
    let sim = build();
    run(accept_unknown())(sim.clone()).await.unwrap();
    let calls = sim.journal().0;
    let at = |text: &str| calls.iter().position(|c| c.to_string().contains(text)).unwrap();
    let end = at("terminate");
    let mut were_out = 0;
    // Right before the end the old one is out of traffic as well.
    for number in (at("retiring") + 1..end).step_by(12).chain([end]) {
        let sim = build();
        assert!(sim.run_until(CrashPoint::After(number), run(accept_unknown())).await.is_none());
        sim.with(|state| state.machine_mut("i-0001").reachable = true);
        tokio::time::sleep(Duration::from_secs(60)).await;
        were_out += usize::from(!old_serves(&sim));
        let watched = sim.clone();
        let watcher = tokio::spawn(async move {
            // The command first brings it back.
            tokio::time::sleep(Duration::from_secs(60)).await;
            loop {
                let is_covered = watched.with(|state| {
                    let new = state.machines.iter().find(|m| m.name() == "s1r4" && m.is_live() && m.in_traffic);
                    new.and_then(|m| m.table("app.events")).is_some_and(|table| table.parts.len() == 5)
                });
                assert!(is_covered || old_serves(&watched), "nobody has taken its place yet");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
        run(RemovalPolicy::default())(sim.clone()).await.unwrap_or_else(|error| {
            panic!("killed after call {number} of {}: {error}\n{}", calls.len(), sim.journal())
        });
        assert!(!watcher.is_finished(), "killed after call {number}: {:?}", watcher.await);
        watcher.abort();
        assert_new_name(&sim);
    }
    assert!(were_out > 0 && end - at("retiring") > 100, "{were_out} were out; {} calls", calls.len());
}

/// In a new cluster nothing replicates yet. So nothing shows that the new server lacks its tables, and nobody can tell
/// from Keeper whether the old one is alive.
#[tokio::test(start_paused = true)]
async fn a_new_server_without_tables_does_not_take_over() {
    let build = || {
        let sim = ready(SimCluster::shape(1, 3).local_disks());
        sim.with(|state| {
            for machine in &mut state.machines {
                machine.clickhouse.databases.clear();
            }
            for server in ["s1r1", "s1r2", "s1r3"] {
                state.add_local_table(server, "app.empty", 0);
            }
            state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false);
        });
        sim
    };
    let run = |policy| move |sim| same_operation(sim, "s1r1", policy);
    let sim = build();
    go_silent(&sim);
    assert_eq!(rules(run(accept_unknown())(sim.clone()).await), ["server-is-back"]);
    only_a_look(&sim);
    let sim = build();
    run(accept_unknown())(sim.clone()).await.unwrap();
    let is_mark = |c: &keephouse_testkit::Call| c.to_string().contains("retiring");
    let marked = sim.journal().0.iter().position(is_mark).unwrap();

    let sim = build();
    assert!(sim.run_until(CrashPoint::After(marked + 40), run(accept_unknown())).await.is_none());
    sim.with(|state| state.machine_mut("i-0001").services.insert("clickhouse-server".into(), true));
    tokio::time::sleep(Duration::from_secs(120)).await;
    run(RemovalPolicy::default())(sim.clone()).await.unwrap();
    assert_eq!(live(&sim), ["s1r2", "s1r3", "s1r4"]);
    assert!(sim.with(|state| state.machine("s1r4").table("app.empty").is_some()));
}

/// With such a log nobody could destroy the machine in the end, and it would have been down for nothing.
#[tokio::test(start_paused = true)]
async fn a_log_that_says_too_little_is_noticed_first() {
    let sim = local_disks();
    for level in ["warning", "notice", "none", "error"] {
        set(&sim, "s1r1", "log-level", level);
        assert_eq!(rules(replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await), ["log-too-quiet"], "{level}");
        only_a_look(&sim);
    }
    set(&sim, "s1r1", "log-level", "Information");
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_new_name(&sim);

    // Nobody has to read the log then, and nobody destroys anything on the word of it.
    for (build, policy) in [(local_disks as Build, accept_unknown()), (network_disks, RemovalPolicy::default())] {
        let sim = build();
        set(&sim, "s1r1", "log-level", "warning");
        set(&sim, "s1r1", "ends", "unknown");
        replaced(sim.clone(), "s1r1", policy).await.unwrap();
        assert!(sim.with(|state| !state.machine("i-0001").is_live()));
    }
}

/// systemd kills a server that takes too long to stop. What it had in memory is gone or not, and the machine
/// must stay, so nothing is taken apart.
#[tokio::test(start_paused = true)]
async fn a_server_that_nobody_saw_end_in_order_comes_back() {
    for ends in ["cut", "unknown"] {
        let sim = local_disks();
        set(&sim, "s1r1", "ends", ends);
        for _ in 0..2 {
            let refused = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
            let Err(Error::Halted { next, refusals }) = &refused else { panic!("{refused:?}") };
            assert_eq!((next.as_str(), refusals.len(), refusals[0].rule.as_str()), ("gate", 1, "unseen-end"));
            assert!(refusals[0].reason.contains("s1r1 is back in service"), "{}", refusals[0]);
            assert!(old_serves(&sim));
            assert_eq!(sim.journal().count("keeper_remove"), 0);
        }
        // Either it ends in order the next time, or the operator gives up what may be missing.
        let policy = if ends == "cut" {
            set(&sim, "s1r1", "ends", "orderly");
            RemovalPolicy::default()
        } else {
            accept_unknown()
        };
        replaced(sim.clone(), "s1r1", policy).await.unwrap();
        assert_new_name(&sim);
    }
}

/// The new machine is lost with the disk of the old one, or before it had that. The provider may forget it, or
/// somebody gives the old machine its disk back.
#[tokio::test(start_paused = true)]
async fn a_disk_outlives_the_new_machine() {
    let lose: fn(&SimCluster) = |sim| {
        sim.with(|state| {
            let new = state.machines.last().unwrap().id.to_string();
            assert_ne!(new, "i-0003");
            state.terminate_machine(&new);
        });
    };
    for step in ["remove-keeper:1", "move-disk:vol-0001", "add-keeper:s1r1", "join-traffic:s1r1"] {
        for then in ["nothing", "forgotten", "disk returned", "disk lost"] {
            let what = format!("lost after {step}, {then}");
            let sim = network_disks();
            struck(&sim, step, lose).await.unwrap_err();
            tokio::time::sleep(Duration::from_secs(60)).await;
            let is_loose = sim.with(|state| !state.loose_disks.is_empty());
            match then {
                "forgotten" => sim.with(|state| {
                    let new = state.machines.last().unwrap().id.to_string();
                    forget(state, &new);
                }),
                "disk returned" if is_loose => {
                    let old = keephouse_core::NodeId::new("i-0001");
                    sim.op_cx().cloud.attach_disk(&old, "vol-0001", Duration::from_secs(60)).await.unwrap();
                    sim.with(|state| {
                        // systemd starts it with the machine.
                        state.machine_mut("i-0001").services.insert("clickhouse-server".into(), true);
                        state.start_machine("i-0001");
                    });
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                "disk lost" if is_loose => sim.with(|state| {
                    state.loose_disks.clear();
                    state.terminate_machine("i-0001");
                }),
                "nothing" => {}
                // The disk is on the old machine all the time.
                _ => continue,
            }
            sim.clear_journal();
            replaced(sim.clone(), "s1r1", RemovalPolicy::default())
                .await
                .unwrap_or_else(|error| panic!("{what}: {error}\n{}", sim.journal()));
            if then == "disk returned" {
                // It serves until the next new machine is ready, so the others have to find it.
                sim.journal().assert_order(&["s1r1 point_name", "launch"]);
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
            if then == "disk lost" {
                assert_new_name(&sim);
            } else {
                assert_whole(&sim, &["s1r1", "s1r2", "s1r3"], 5);
                assert_eq!(members(&sim), [2, 3, NEW], "{what}");
            }
        }
    }
}

/// The disk went away with the old machine, after the new one was launched to get it.
#[tokio::test(start_paused = true)]
async fn a_disk_that_is_lost_on_its_way_is_named() {
    let sim = network_disks();
    let fault = strike(&sim, |state| {
        let is_launched = state.machines.len() > 3;
        if is_launched {
            state.machine_mut("i-0001").disks[0].dies_with_node = true;
            state.terminate_machine("i-0001");
        }
        is_launched
    });
    let mut refused = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
    fault.await.unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    if !matches!(&refused, Err(Error::Halted { refusals, .. }) if refusals[0].rule == "disk-lost") {
        refused = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
    }
    let Err(Error::Halted { refusals, .. }) = &refused else { panic!("{refused:?}") };
    let new = sim.with(|state| state.machines.last().unwrap().id.to_string());
    assert_eq!(refusals[0].rule, "disk-lost");
    assert!(refusals[0].to_string().contains(&format!("terminate the new machine {new}")), "{}", refusals[0]);

    // This is what the refusal asks for.
    sim.with(|state| state.terminate_machine(&new));
    tokio::time::sleep(Duration::from_secs(60)).await;
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_new_name(&sim);
}

/// The provider says that the new machine runs, and it answers nobody.
#[tokio::test(start_paused = true)]
async fn a_new_machine_that_never_answers_is_named() {
    for build in [local_disks as Build, network_disks] {
        let sim = build();
        let fault = strike(&sim, |state| {
            let is_launched = state.machines.len() > 3;
            if is_launched {
                state.machines.last_mut().unwrap().reachable = false;
            }
            is_launched
        });
        let refused = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
        fault.await.unwrap();
        let Err(Error::Halted { refusals, .. }) = &refused else { panic!("{refused:?}") };
        let new = sim.with(|state| state.machines.last().unwrap().id.to_string());
        assert_eq!(refusals[0].rule, "new-machine-stuck");
        assert!(refusals[0].to_string().contains(&new), "{}", refusals[0]);
        assert!(old_serves(&sim));

        // This is what the refusal asks for.
        sim.with(|state| state.terminate_machine(&new));
        tokio::time::sleep(Duration::from_secs(60)).await;
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        assert!(sim.with(|state| !state.machine("i-0001").is_live()));
    }
}

/// When all is done and the run says that it failed, the operator runs the command again. That would replace a
/// healthy node.
#[tokio::test(start_paused = true)]
async fn a_node_is_replaced_once() {
    for build in [network_disks as Build, local_disks] {
        let sim = build();
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        let calls = sim.journal().0;
        for (at, call) in calls.iter().enumerate().skip(calls.len() - 40) {
            for fault in [Fault::Fails("no answer".into()), Fault::ReplyLost] {
                let sim = build();
                let earlier = calls[..at].iter().filter(|c| c.kind == call.kind).count();
                sim.inject(On::next(call.kind).after(earlier.try_into().unwrap()), fault.clone());
                if replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.is_err() {
                    tokio::time::sleep(Duration::from_secs(300)).await;
                    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
                }
                let launches = sim.with(|state| state.machines.iter().filter(|m| m.request.is_some()).count());
                assert_eq!(launches, 1, "{fault:?} at `{call}`, {at} of {}", calls.len());
            }
        }
    }
}

/// The provider fails for minutes, right after the node was marked as in service.
#[tokio::test(start_paused = true)]
async fn the_last_look_waits_for_the_provider() {
    let sim = network_disks();
    let watched = sim.clone();
    let cut = strike(&sim, move |state| {
        let new = state.machines.last().unwrap();
        let is_marked = state.machines.len() > 3 && new.tags.get(tags::OP_ID).is_some_and(String::is_empty);
        if is_marked {
            let provider = watched.clone();
            tokio::spawn(async move {
                provider.inject(On::next(Kind::Topology).times(30), Fault::Fails("no answer".into()));
            });
        }
        is_marked
    });
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    cut.await.unwrap();
    assert_whole(&sim, &["s1r1", "s1r2", "s1r3"], 5);
}

/// Draining the connections of the old server fails. It must not stay without clients.
#[tokio::test(start_paused = true)]
async fn a_server_that_cannot_leave_traffic_stays_in_it() {
    for build in [local_disks as Build, network_disks] {
        let sim = build();
        // It has worked, and nobody heard of it.
        sim.inject(On::next(Kind::DetachTraffic).matching("s1r1"), Fault::ReplyLost);
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();

        let sim = build();
        sim.inject(On::next(Kind::DetachTraffic).matching("s1r1").always(), Fault::Fails("it takes too long".into()));
        let refused = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
        let Err(Error::Halted { next, refusals }) = &refused else { panic!("{refused:?}") };
        assert_eq!((next.as_str(), refusals[0].rule.as_str()), ("leave-traffic:s1r1", "not-emptied"));
        assert!(old_serves(&sim), "{}", refusals[0]);
    }
}

fn new_table(state: &mut State) -> &mut keephouse_testkit::state::Replica {
    let table = state.machines.last_mut().unwrap().clickhouse.table_mut("app.events").unwrap();
    table.replica.as_mut().unwrap()
}

fn lag_new(state: &mut State, drains_over: Option<Duration>) {
    let new = state.machines.last().unwrap().id.to_string();
    state.lag(&new, Duration::from_secs(5), drains_over);
}

/// The disk has moved, and its server cannot write or has not caught up. It gets no clients, and the old machine
/// stays.
#[tokio::test(start_paused = true)]
async fn a_moved_node_gets_no_clients_before_it_is_ready() {
    let read_only: (Change, Change) =
        (|state| new_table(state).readonly = true, |state| new_table(state).readonly = false);
    let behind: (Change, Change) =
        (|state| lag_new(state, None), |state| lag_new(state, Some(Duration::from_secs(20))));
    let alone: Build = || ready(SimCluster::shape(1, 1));
    for (build, (breaks, heals)) in [(network_disks as Build, read_only), (network_disks, behind), (alone, read_only)] {
        let sim = build();
        let before = live(&sim);
        let fault = strike(&sim, move |state| {
            let new = state.machines.last().unwrap();
            let has_disk = new.request.is_some() && new.table("app.events").is_some();
            if has_disk {
                breaks(state);
            }
            has_disk
        });
        let command = tokio::spawn(replaced(sim.clone(), "s1r1", RemovalPolicy::default()));
        fault.await.unwrap();
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert!(!command.is_finished(), "{:?}", command.await);
        sim.with(|state| {
            assert!(!state.machines.last().unwrap().in_traffic);
            assert!(state.machine("i-0001").is_live());
            heals(state);
        });
        command.await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_whole(&sim, &before.iter().map(String::as_str).collect::<Vec<_>>(), 5);
    }
}

/// A new server that dies has its tables in Keeper already. The others would keep everything for it for ever.
#[tokio::test(start_paused = true)]
async fn what_a_dead_new_server_left_is_forgotten() {
    let sim = local_disks();
    struck(&sim, "copy-schema:s1r4", |sim| sim.with(|state| state.terminate_machine("s1r4"))).await.unwrap_err();
    let is_known = |name: &str| sim.with(|state| state.keeper.replicas.values().any(|names| names.contains(name)));
    assert!(is_known("s1r4"));
    tokio::time::sleep(Duration::from_secs(60)).await;
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_whole(&sim, &["s1r2", "s1r3", "s1r5"], 5);
    assert!(!is_known("s1r4") && !is_known("s1r1") && is_known("s1r5"));
}

/// Copying takes days, and nobody waits with a new table for that.
#[tokio::test(start_paused = true)]
async fn a_table_that_comes_while_data_is_copied_is_on_the_new_server_too() {
    let sim = local_disks();
    struck(&sim, "copy-schema:s1r4", |sim| {
        sim.with(|state| {
            for server in ["i-0001", "s1r2", "s1r3"] {
                state.add_local_table(server, "app.late", 0);
            }
        });
    })
    .await
    .unwrap();
    assert!(sim.with(|state| state.machine("s1r4").table("app.late").is_some()));
}

/// Rows without a copy arrive in the hours that the new replica takes to fetch everything.
#[tokio::test(start_paused = true)]
async fn what_only_the_old_server_has_is_looked_for_again() {
    let sim = local_disks();
    let refused = struck(&sim, "join-traffic:s1r4", |sim| {
        sim.with(|state| state.add_local_table("i-0001", "app.own", 7));
    })
    .await;
    let Err(Error::Halted { next, .. }) = &refused else { panic!("{refused:?}") };
    assert_eq!(next, "check-loss-again");
    assert!(old_serves(&sim), "it was not even taken out of service");
    assert_eq!(sim.journal().count("terminate"), 0);
}

/// The peers wait for a part that nobody has any more, so their delay grows until the lost replica is forgotten.
/// The operator has given the part up.
#[tokio::test(start_paused = true)]
async fn peers_that_wait_for_a_lost_part_do_not_stop_it() {
    let sim = local_disks();
    sim.with(|state| state.insert("s1r1", "app.events", 7));
    tokio::time::sleep(Duration::from_secs(60)).await;
    let part = sim.with(|state| {
        let part = state.machine("s1r1").table("app.events").unwrap().parts.last().unwrap().name.clone();
        for peer in ["s1r2", "s1r3"] {
            state.lag(peer, Duration::from_secs(24 * 3600), None);
        }
        state.terminate_machine("s1r1");
        part
    });
    set(&sim, "s1r2", "parts-of-s1r1", &part);
    let forgotten = strike(&sim, |state| {
        let is_forgotten = state.keeper.replicas.values().all(|names| !names.contains("s1r1"));
        if is_forgotten {
            for peer in ["s1r2", "s1r3"] {
                let table = state.machine_mut(peer).clickhouse.table_mut("app.events").unwrap();
                table.replica.as_mut().unwrap().backlog = None;
            }
        }
        is_forgotten
    });
    let policy = RemovalPolicy { accept_lost_parts: 1, ..RemovalPolicy::default() };
    replaced(sim.clone(), "s1r1", policy).await.unwrap();
    forgotten.await.unwrap();
    assert_new_name(&sim);
}

/// Once the lost replica is forgotten, the others find out that its part is lost for good, and count it. The
/// operator knows about that one, and about no other.
#[tokio::test(start_paused = true)]
async fn a_new_server_may_lack_what_the_operator_gave_up() {
    for (accepted, finishes) in [(2, true), (1, false)] {
        let sim = lost_replica();
        set(&sim, "s1r2", "parts-of-s1r1", "all_9_9_0");
        // Nobody waits for the first replica any more.
        let since = |state: &State| state.keeper.replicas.values().all(|names| !names.contains("s1r1"));
        let sql = Arc::new(TwoLost { sql: sim.op_cx().sql, sim: sim.clone(), since });
        let begun = begin(OpCx { sql, ..sim.op_cx() }, KIND, "s1r1", "test", &Idle).await.unwrap();
        let policy = RemovalPolicy { accept_lost_parts: accepted, ..RemovalPolicy::default() };
        let ready = plan(&begun, policy, &setup()).await.unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(600), begun.execute(&ready.plan)).await;
        assert_eq!(matches!(ended, Ok(Ok(()))), finishes, "{accepted} accepted: {ended:?}");
        assert_eq!(sim.with(|state| state.machine("s1r4").in_traffic), finishes);
    }
}

/// Without another replica there is nobody to compare the new one with. It counts what it has lost by itself.
#[tokio::test(start_paused = true)]
async fn a_new_server_that_lost_parts_does_not_take_over_from_the_last_replica() {
    let build = || ready(SimCluster::shape(1, 1).local_disks());
    let whole = build();
    replaced(whole.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    for (accepted, finishes) in [(1, false), (2, true)] {
        let sim = build();
        // It finds out when the old one is down already.
        let since = |state: &State| !state.machine("s1r1").runs("clickhouse-server");
        let sql = Arc::new(TwoLost { sql: sim.op_cx().sql, sim: sim.clone(), since });
        let begun = begin(OpCx { sql, ..sim.op_cx() }, KIND, "s1r1", "test", &Idle).await.unwrap();
        let policy = RemovalPolicy { accept_lost_parts: accepted, ..RemovalPolicy::default() };
        let ready = plan(&begun, policy, &setup()).await.unwrap();
        let ended = begun.execute(&ready.plan).await;
        if finishes {
            ended.unwrap();
        } else {
            let error = ended.as_ref().unwrap_err().to_string();
            assert!(error.contains("app.events: 1 of its parts are lost for good"), "{error}");
            assert_eq!(rules(ended), ["new-replica-incomplete"]);
            assert!(old_serves(&sim));
        }
    }
}

/// Every server has two parts of `app.events` that are lost for good, as soon as this is true.
struct TwoLost {
    sql: Arc<dyn Sql>,
    sim: SimCluster,
    since: fn(&State) -> bool,
}

#[async_trait]
impl Sql for TwoLost {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        let mut rows = self.sql.query(node, query).await?;
        let is_so = self.sim.with(|state| (self.since)(state));
        if let Some(count) = rows.columns.iter().position(|name| name == "lost_part_count").filter(|_| is_so) {
            rows.rows.iter_mut().for_each(|row| row[count] = json!(2));
        }
        Ok(rows)
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.sql.execute(node, query).await
    }
}

/// `CREATE OR REPLACE` died half way on the old server and left a table under a name of its own.
#[tokio::test(start_paused = true)]
async fn a_table_that_was_never_finished_is_not_copied() {
    let sim = local_disks();
    sim.with(|state| state.add_local_table("s1r1", "app._tmp_replace_77_88", 0));
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_new_name(&sim);
    assert!(sim.with(|state| state.machine("s1r4").table("app._tmp_replace_77_88").is_none()));
}

/// A statement that was sent before the others listed the new server makes its table late.
#[tokio::test(start_paused = true)]
async fn a_table_of_a_statement_that_passed_the_new_server_by_is_copied() {
    let sim = local_disks();
    let world = sim.clone();
    let asked = AtomicUsize::new(0);
    sim.on_sql(crate::steps::PASSED_BY, move |ask, query| {
        assert_eq!((ask.machine().name(), query.params["host"].as_str()), ("s1r4", "s1r4.sim"));
        let mut rows = vec![];
        if asked.fetch_add(1, Ordering::Relaxed) < 40 {
            rows.push(vec![json!("query-0000000004"), json!(["i-0001.sim", "s1r2.sim"])]);
        } else {
            for server in ["i-0001", "s1r2", "s1r3"] {
                if ask.state.machine(server).table("app.late").is_none() {
                    ask.state.add_local_table(server, "app.late", 0);
                }
            }
        }
        Ok(Rows { columns: vec!["entry".into(), "hosts".into()], rows })
    });
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert!(world.with(|state| state.machine("s1r4").table("app.late").is_some()));
}

/// The operator keeps an own file for the Keeper nodes, and keephouse does not write that.
#[tokio::test(start_paused = true)]
async fn a_list_of_keeper_nodes_that_is_not_ours_has_to_follow() {
    let tell = |sim: &SimCluster, servers: &[&str], hosts: &[&str]| {
        let hosts: Vec<_> = hosts.iter().map(|host| format!("{host}.sim")).collect();
        servers.iter().for_each(|server| set(sim, server, "keepers", &hosts.join("\n")));
    };
    let text = |result: Result<()>| {
        let text = result.as_ref().unwrap_err().to_string();
        assert!(rules(result).iter().all(|rule| rule == "keeper-list"), "{text}");
        text
    };
    let run = |sim: &SimCluster, node| replaced(sim.clone(), node, RemovalPolicy::default());

    let sim = keepers_apart();
    tell(&sim, &["s1r1", "s1r2"], &["k1", "k2", "k3"]);
    let said = text(run(&sim, "k1").await);
    for part in ["does not know the Keeper node k4.sim", "still uses the Keeper node k1.sim"] {
        assert!(said.contains(part), "{part}: {said}");
    }
    tell(&sim, &["s1r1", "s1r2"], &["k2", "k3", "k4"]);
    run(&sim, "k1").await.unwrap();
    assert_new_keeper(&sim);

    // A server that takes over is asked for before the old one goes, and what is left of that one at the end.
    let sim = local_disks();
    tell(&sim, &["s1r2", "s1r3"], &["s1r1", "s1r2", "s1r3"]);
    let said = text(run(&sim, "s1r1").await);
    assert!(said.contains("s1r2, s1r3: the configuration does not know the Keeper node s1r4.sim"), "{said}");
    assert!(old_serves(&sim));
    tell(&sim, &["i-0001", "s1r2", "s1r3", "s1r4"], &["s1r1", "s1r2", "s1r3", "s1r4"]);
    let said = text(run(&sim, "s1r1").await);
    assert!(said.contains("still uses the Keeper node s1r1.sim"), "{said}");
    tell(&sim, &["s1r2", "s1r3", "s1r4"], &["s1r2", "s1r3", "s1r4"]);
    run(&sim, "s1r1").await.unwrap();
    assert_new_name(&sim);
}

/// With its ports closed it could not be brought back.
#[tokio::test(start_paused = true)]
async fn a_server_that_cannot_load_its_files_again_is_not_drained() {
    let took_over = ["s1r2", "s1r3", "s1r4"];
    for (build, after) in [(local_disks as Build, took_over), (network_disks, ["s1r1", "s1r2", "s1r3"])] {
        let sim = build();
        set(&sim, "s1r1", "reload", "while parsing setting 'max_connections' value");
        assert_eq!(rules(replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await), ["reload-fails"]);
        assert_eq!(sim.node("s1r1").phase, Phase::Active, "{}", sim.journal());
        assert_eq!(sim.journal().count("s1r1 detach_traffic"), 0, "{}", sim.journal());
        // Once the file is right, the same command goes on.
        sim.with(|state| state.machine_mut("s1r1").files.remove("/sim/reload"));
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        assert_whole(&sim, &after, 5);
    }
}

/// The old machine came from an earlier operation, and is gone when the new one is lost. It has the tags of a machine that
/// was launched, and the id of the operation that replaces it.
#[tokio::test(start_paused = true)]
async fn an_old_machine_is_not_one_that_was_launched_for_this() {
    let earlier = "replace:s1r1:0193e4a0000070008000000000000001";
    let build = || {
        let sim = local_disks();
        go_silent(&sim);
        let tags =
            [(tags::OP_LAUNCHED_BY, earlier), (tags::OP_REPLACES, "i-9999"), (OLD_REPLICA, "s1r0"), (OLD_KEEPER, "9")];
        sim.with(|state| {
            state.machine_mut("s1r1").tags.extend(tags.map(|(key, value)| (key.to_owned(), value.to_owned())));
        });
        sim
    };
    let run = |sim: SimCluster| replaced(sim, "s1r1", accept_unknown());
    let whole = build();
    run(whole.clone()).await.unwrap();
    let copy = whole.journal().0.iter().position(|call| call.text.starts_with("CREATE TABLE")).unwrap() + 1;
    for is_forgotten in [true, false] {
        let sim = build();
        assert!(sim.run_until(CrashPoint::After(copy), run).await.is_none());
        sim.with(|state| {
            assert!(!state.machine("i-0001").is_live());
            state.terminate_machine("s1r4");
            if is_forgotten {
                forget(state, "s1r4");
            }
            // The provider lists them in any order.
            state.machines.reverse();
        });
        run(sim.clone()).await.unwrap_or_else(|error| panic!("forgotten: {is_forgotten}: {error}"));
        assert_whole(&sim, &["s1r2", "s1r3", "s1r5"], 5);
        assert_eq!(members(&sim), [2, 3, NEW]);
    }
}

/// The last look at the old server can take half an hour, and only then the signal goes out. When all who have its data
/// die in that time, it is all that the shard has, and its clients get it back.
#[tokio::test(start_paused = true)]
async fn the_old_server_serves_on_when_all_others_die_before_the_signal() {
    let sim = busy_shard(SimCluster::shape(1, 2).local_disks().separate_keepers(3));
    let others_die = After::beginning("stop-clickhouse-server:s1r1", &sim, |sim| {
        sim.with(|state| {
            let others: Vec<_> = state.machines.iter().filter(|m| m.is_live() && m.has_role(Role::Server)).collect();
            let others: Vec<_> = others.iter().map(|m| m.name().to_owned()).filter(|name| name != "s1r1").collect();
            others.iter().for_each(|name| state.stop_machine(name));
        });
    });
    let begun = begin(OpCx { events: others_die.clone(), ..sim.op_cx() }, KIND, "s1r1", "test", &Idle).await.unwrap();
    let ready = plan(&begun, RemovalPolicy::default(), &setup()).await.unwrap();
    let ended = begun.execute(&ready.plan).await;
    others_die.started();
    let serves = sim.with(|state| state.machine("s1r1").in_traffic && state.machine("s1r1").runs("clickhouse-server"));
    assert!(serves, "{ended:?}\n{}", sim.journal());
    let calls = sim.journal();
    assert_eq!(calls.count("run stop clickhouse-server"), 0, "it was stopped and started again\n{calls}");
    let error = ended.unwrap_err().to_string();
    assert!(error.contains("only 0 other healthy") && error.contains("s1r1 is back in service"), "{error}");
}
