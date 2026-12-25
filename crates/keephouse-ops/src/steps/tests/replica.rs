use std::time::Duration;

use keephouse_core::cloud::LaunchRequest;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{Step, StepState};
use keephouse_core::{Error, Node, NodeState, tags};
use keephouse_schema::LostParts;
use keephouse_testkit::state::File;
use keephouse_testkit::{Fault, Kind, On, SimCluster};
use serde_json::json;

use super::{blocked, state};
use crate::observe::{Service, observe_removal};
use crate::steps::*;
use crate::testing::{cluster, cluster_with_keepers, op, rules, run, set, teach, warned};

const LISTS: &str = "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml";

fn target(sim: &SimCluster) -> Target {
    Target::of(&sim.node("s1r1"))
}

/// s1r1 as it was, and a cluster without it.
fn gone() -> (SimCluster, Node) {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    sim.with(|state| state.terminate_machine("s1r1"));
    (sim, node)
}

fn forget(node: &Node) -> ForgetReplica {
    ForgetReplica::new(node, &op(), RemovalPolicy::default())
}

#[tokio::test(start_paused = true)]
async fn a_replica_is_forgotten_only_after_its_machine_is_gone() {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    for change in [(|sim| sim.with(|state| state.stop_machine("s1r1"))) as fn(&SimCluster), |sim| {
        sim.with(|state| state.machine_mut("s1r1").reachable = false)
    }] {
        change(&sim);
        assert_eq!(blocked(&sim, &forget(&node)).await, ["machine-exists"]);
    }
    sim.with(|state| state.terminate_machine("s1r1"));
    run(&sim, vec![Box::new(forget(&node))]).await.unwrap();
    let names = |sim: &SimCluster| {
        sim.with(|state| state.keeper.replicas.values().flatten().cloned().collect::<std::collections::BTreeSet<_>>())
    };
    assert_eq!(names(&sim).into_iter().collect::<Vec<_>>(), ["s1r2", "s2r1", "s2r2"]);
    assert_eq!(sim.journal().count("SYSTEM DROP REPLICA"), 1);
    sim.journal().assert_order(&["SYSTEM DROP REPLICA 's1r1' FROM TABLE `app`.`events`"]);
}

#[tokio::test(start_paused = true)]
async fn a_replica_that_took_over_the_name_is_left_alone() {
    let (sim, node) = gone();
    // The replacement has the same disk, and so the same replica.
    sim.with(|state| {
        let machine = state.machine_mut("s1r2");
        machine.tags.insert(tags::OP_REPLACES.into(), node.id.to_string());
        for table in machine.clickhouse.databases.get_mut("app").unwrap().tables.values_mut() {
            table.replica.as_mut().unwrap().name = "s1r1".into();
        }
    });
    assert_eq!(state(&sim, &forget(&node)).await, StepState::Done);
    assert_eq!(sim.journal().count("DROP REPLICA"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_replica_with_the_last_copy_of_a_part_is_not_forgotten() {
    let (sim, node) = gone();
    set(&sim, "s1r2", "parts-of-s1r1", "all_0_0_0\nall_9_9_0");
    assert_eq!(blocked(&sim, &forget(&node)).await, ["parts-peers-need"]);
    assert_eq!(rules(run(&sim, vec![Box::new(forget(&node))]).await), ["parts-peers-need"]);
    assert_eq!(sim.journal().count("DROP REPLICA"), 0);
    let policy = RemovalPolicy { accept_lost_parts: 1, ..RemovalPolicy::default() };
    run(&sim, vec![Box::new(ForgetReplica::new(&node, &op(), policy))]).await.unwrap();
}

/// Once the lost replica is forgotten, nothing counts as lost, and the peers are late until they have settled that. One
/// that stays late is a refusal, however long that was waited for.
#[tokio::test(start_paused = true)]
async fn a_peer_that_is_about_to_catch_up_is_waited_for() {
    let (sim, node) = gone();
    sim.with(|state| state.lag("s1r2", 5 * MINUTE, Some(80 * SECOND)));
    assert_eq!(state(&sim, &forget(&node)).await, StepState::Ready);

    let (sim, node) = gone();
    sim.with(|state| state.lag("s1r2", 5 * MINUTE, None));
    let started = tokio::time::Instant::now();
    assert_eq!(blocked(&sim, &forget(&node)).await, ["last-healthy-replica", "peer-late"]);
    assert!((90..100).contains(&started.elapsed().as_secs()), "{:?}", started.elapsed());
    assert!(run(&sim, vec![Box::new(forget(&node))]).await.is_err());
    assert_eq!(sim.journal().count("DROP REPLICA"), 0);
}

/// Each look begins from nothing. So what happens while a peer catches up counts, wherever it shows.
#[tokio::test(start_paused = true)]
async fn what_changes_while_a_late_peer_is_waited_for_counts() {
    type Change = fn(&SimCluster);
    /// `s1r2` is late, and has every part all the same.
    fn late(sim: &SimCluster, delay: Duration, over: Option<Duration>) {
        sim.with(|state| {
            state.lag("s1r2", delay, over);
            for table in state.machine_mut("s1r2").clickhouse.tables_mut() {
                let backlog = table.replica.as_mut().and_then(|replica| replica.backlog.as_mut());
                table.parts.extend(backlog.into_iter().flat_map(|backlog| backlog.parts.drain(..)));
            }
        });
    }
    let cases: [(Change, &[&str]); 5] = [
        (|_| {}, &[]),
        (
            |sim| {
                sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), true));
            },
            &["runs-again"],
        ),
        (|sim| set(sim, "s1r1", "own-id", sim.node("s2r2").id.as_str()), &["wrong-machine"]),
        (
            |sim| {
                sim.with(|state| state.machine_mut("s1r1").tags.remove(tags::OP_PHASE));
            },
            &["not-retiring"],
        ),
        (|sim| late(sim, 10 * MINUTE, None), &["last-healthy-replica", "peer-late"]),
    ];
    for (change, expected) in cases {
        let sim = cluster_with_keepers();
        let node = sim.node("s1r1");
        let stop = StopService::new(Target::of(&node), Service::Server, &op());
        run(&sim, vec![Box::new(Mark::retiring(Target::of(&node), &op())), Box::new(stop)]).await.unwrap();
        late(&sim, 5 * MINUTE, Some(80 * SECOND));
        let changed = tokio::spawn({
            let sim = sim.clone();
            async move {
                tokio::time::sleep(40 * SECOND).await;
                change(&sim);
            }
        });
        let found = run(&sim, vec![Box::new(Terminate::new(&node, &op(), RemovalPolicy::default()))]).await;
        changed.await.unwrap();
        assert_eq!(found.is_ok(), expected.is_empty(), "{expected:?}: {found:?}");
        if found.is_err() {
            assert_eq!(rules(found), expected);
        }
        assert_eq!(sim.journal().count("terminate"), usize::from(expected.is_empty()), "{expected:?}");
    }
}

/// A silent peer may answer again soon. For a loss somebody has to decide something, and nobody should wait for the
/// end of the half hour that Keeper gets.
#[tokio::test(start_paused = true)]
async fn a_loss_that_shows_at_the_end_is_told_within_minutes() {
    let (sim, node) = gone();
    set(&sim, "s1r2", "parts-of-s1r1", "all_9_9_0");
    let started = tokio::time::Instant::now();
    let result = forget(&node).run(&sim.op_cx()).await;
    assert!(matches!(&result, Err(Error::Halted { next, .. }) if next == "forget-replica:s1r1"), "{result:?}");
    assert_eq!(rules(result), ["parts-peers-need"]);
    let minutes = started.elapsed().as_secs_f64() / 60.0;
    assert!((5.0..6.0).contains(&minutes), "{minutes}");
    assert!(known(&sim).contains(&"s1r1".to_owned()));
}

fn known(sim: &SimCluster) -> Vec<String> {
    sim.with(|state| state.keeper.replicas.values().flatten().cloned().collect())
}

/// Tables that are made with `{shard}-{replica}` have replicas whose names are not in any tag.
#[tokio::test(start_paused = true)]
async fn a_replica_with_another_name_than_the_tag_is_found_by_its_host() {
    let register = |sim: &SimCluster| {
        sim.with(|state| {
            for names in state.keeper.replicas.values_mut() {
                if names.remove("s1r1") {
                    names.extend(["1-s1r1".to_owned(), "1-s1r9".to_owned()]);
                }
            }
        });
        // Keeper has no host for a replica whose nodes are damaged.
        set(sim, "s1r2", "host-of-1-s1r1", "s1r1.sim");
    };
    let (sim, node) = gone();
    register(&sim);
    assert_eq!(state(&sim, &forget(&node)).await, StepState::Ready);
    let (result, warnings) = warned(&sim, vec![Box::new(forget(&node))]).await;
    result.unwrap();
    assert!(!known(&sim).contains(&"1-s1r1".to_owned()), "{:?}", known(&sim));
    // Somebody else's is not touched, and not kept quiet about.
    assert!(known(&sim).contains(&"1-s1r9".to_owned()));
    assert_eq!(sim.journal().count("SYSTEM DROP REPLICA"), 1);
    let told = "SYSTEM DROP REPLICA '1-s1r9' FROM TABLE `app`.`events`";
    assert!(warnings.iter().any(|w| w.contains(told)), "{warnings:?}");
}

/// It is asked right before each statement too, not only when the plan is made.
#[tokio::test(start_paused = true)]
async fn what_was_safe_to_forget_is_looked_at_again() {
    let (sim, node) = gone();
    assert_eq!(state(&sim, &forget(&node)).await, StepState::Ready);
    set(&sim, "s1r2", "parts-of-s1r1", "all_9_9_0");
    assert!(forget(&node).run(&sim.op_cx()).await.is_err());
    assert_eq!(sim.journal().count("DROP REPLICA"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_silent_peer_keeps_the_replica() {
    let (sim, node) = gone();
    sim.with(|state| state.machine_mut("s1r2").services.insert("clickhouse-server".into(), false));
    assert_eq!(blocked(&sim, &forget(&node)).await, ["peer-unknown"]);
}

#[tokio::test(start_paused = true)]
async fn a_replica_that_is_still_online_is_waited_for() {
    let (sim, node) = gone();
    // Its Keeper session lives on for a while after the machine.
    sim.inject(On::next(Kind::Execute).matching("SYSTEM DROP REPLICA"), Fault::Fails("replica is active".into()));
    run(&sim, vec![Box::new(forget(&node))]).await.unwrap();
    assert_eq!(sim.journal().count("SYSTEM DROP REPLICA"), 2);
}

#[tokio::test(start_paused = true)]
async fn a_replica_is_complete_only_with_all_parts_of_its_peers() {
    let sim = cluster();
    let wait = |patience| WaitComplete::new(target(&sim), LostParts::new(), Duration::from_secs(patience));
    assert_eq!(state(&sim, &wait(60)).await, StepState::Done);
    sim.with(|state| state.lag("s1r1", Duration::ZERO, None));
    let error = run(&sim, vec![Box::new(wait(120))]).await.unwrap_err().to_string();
    assert!(error.contains("app.events"), "{error}");
    sim.with(|state| state.lag("s1r1", Duration::ZERO, Some(Duration::from_secs(100))));
    run(&sim, vec![Box::new(wait(300))]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_replica_nobody_can_fetch_from_or_compare_with_is_not_complete() {
    let sim = cluster();
    let wait = || WaitComplete::new(target(&sim), LostParts::new(), Duration::from_secs(60));
    sim.inject(On::next(Kind::Run).matching("s1r2 run connect to").always(), Fault::Exits(1, String::new()));
    let error = run(&sim, vec![Box::new(wait())]).await.unwrap_err().to_string();
    assert!(error.contains("s1r2 cannot connect to s1r1.sim:9009"), "{error}");

    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r2").reachable = false);
    sim.with(|state| state.machine_mut("s1r2").services.insert("clickhouse-server".into(), false));
    let wait = WaitComplete::new(target(&sim), LostParts::new(), Duration::from_secs(60));
    let error = run(&sim, vec![Box::new(wait)]).await.unwrap_err().to_string();
    assert!(error.contains("no other replica"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_schema_that_cannot_be_copied_is_for_the_operator() {
    let sim = cluster();
    let copy = |from: &str| CopySchema::new(&sim.node(from), target(&sim));
    assert_eq!(state(&sim, &copy("s1r2")).await, StepState::Done);
    assert_eq!(blocked(&sim, &copy("s2r1")).await, ["other-shard"]);

    let empty = |sim: &SimCluster| {
        sim.with(|state| state.machine_mut("s1r1").clickhouse.database("app").tables.clear());
    };
    empty(&sim);
    set(&sim, "s1r1", "detached-table", "events");
    assert_eq!(blocked(&sim, &copy("s1r2")).await, ["schema-differs"]);

    let sim = cluster();
    empty(&sim);
    sim.inject(On::next(Kind::Execute).matching("CREATE TABLE").always(), Fault::Fails("no space left".into()));
    let result = run(&sim, vec![Box::new(CopySchema::new(&sim.node("s1r2"), target(&sim)))]).await;
    assert!(result.as_ref().is_err_and(|e| e.to_string().contains("no space left")), "{result:?}");
    assert_eq!(rules(result), ["schema-differs"]);
}

fn list(sim: &SimCluster, node: &str) -> String {
    sim.with(|state| String::from_utf8(state.machine(node).files[LISTS].contents.clone()).unwrap())
}

fn leaves(sim: &SimCluster, node: &str) {
    sim.with(|state| state.machine_mut(node).tags.insert(tags::OP_PHASE.into(), "retiring".into()));
}

#[tokio::test(start_paused = true)]
async fn lists_change_everywhere_but_where_somebody_else_keeps_them() {
    let sim = cluster();
    assert_eq!(state(&sim, &UpdateClusterLists::new()).await, StepState::Done);
    leaves(&sim, "s2r2");
    run(&sim, vec![Box::new(UpdateClusterLists::new())]).await.unwrap();
    for node in ["s1r1", "s1r2", "s2r1"] {
        assert!(!list(&sim, node).contains("s2r2"), "{node}");
    }
    assert!(list(&sim, "s2r2").contains("s2r2"), "a changed file would open the ports of a node that leaves");

    let sim = cluster();
    leaves(&sim, "s2r2");
    sim.with(|state| state.machine_mut("s2r1").files.remove(LISTS));
    assert_eq!(blocked(&sim, &UpdateClusterLists::new()).await, ["unmanaged-lists"]);
}

#[tokio::test(start_paused = true)]
async fn the_files_of_a_node_that_leaves_stay_as_they_are() {
    let sim = cluster();
    let node = sim.node("s2r2");
    run(&sim, vec![Box::new(Mark::retiring(Target::of(&node), &op()))]).await.unwrap();
    let before = list(&sim, "s2r2");
    sim.clear_journal();
    run(&sim, vec![Box::new(UpdateClusterLists::new())]).await.unwrap();
    assert!(!list(&sim, "s1r1").contains("s2r2"));
    assert_eq!(list(&sim, "s2r2"), before, "ClickHouse opens closed ports when a file changes");
    assert_eq!(sim.journal().count("s2r2 put_file"), 0);
}

/// Without it, queries would leave out its whole shard and not say so.
#[tokio::test(start_paused = true)]
async fn a_machine_that_took_the_place_of_another_stays_in_the_lists() {
    let sim = teach(SimCluster::shape(2, 1).table("app.events", 2));
    let node = sim.node("s2r1");
    let launch = |name: &str, replaces: Option<&Node>| {
        let own =
            [(tags::ROLES, "server".to_owned()), (tags::REPLICA, name.to_owned()), (tags::HOST, format!("{name}.sim"))];
        let request = LaunchRequest {
            like: node.id.clone(),
            name: name.into(),
            tags: own.map(|(key, value)| (key.to_owned(), value)).into(),
            user_data: String::new(),
            new_data_disk: true,
            image: None,
            idempotency_token: String::new(),
        };
        Launch::new(request, replaces.map(|n| n.id.clone()), &op())
    };
    let (new, more) = (launch("s2r1", Some(&node)), launch("s2r2", None));
    let boot = |launch: &Launch| WaitBoot::with_new_disk(launch.target(), &op());
    let steps: Vec<Box<dyn Step>> =
        vec![Box::new(Mark::retiring(Target::of(&node), &op())), Box::new(boot(&new)), Box::new(boot(&more))];
    run(&sim, vec![Box::new(new), Box::new(more)]).await.unwrap();
    run(&sim, steps).await.unwrap();
    assert_eq!(state(&sim, &UpdateClusterLists::new()).await, StepState::Done);
    assert!(list(&sim, "s1r1").contains("s2r1.sim") && !list(&sim, "s1r1").contains("s2r2.sim"));
}

#[tokio::test(start_paused = true)]
async fn the_shard_numbers_stay() {
    let without = |name| {
        let sim = teach(SimCluster::shape(3, 1).table("app.events", 2));
        leaves(&sim, name);
        sim
    };
    let lists = UpdateClusterLists::new();
    assert_eq!(blocked(&without("s2r1"), &lists).await, ["shard-numbers"], "shard 3 would become number 2");
    assert_eq!(state(&without("s3r1"), &lists).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn a_list_that_a_server_does_not_load_is_not_done() {
    let sim = cluster();
    // The file is new, and the server goes on with the old one.
    let old = File { contents: list(&sim, "s1r1").into_bytes(), mode: 0o644, owner: "root:root".into() };
    sim.on_sql("SELECT cluster, shard_num, ... FROM system.clusters AS c ...", move |ask, _| {
        assert!(!old.contents.is_empty());
        let row = |(shard, replica): (u32, u32)| {
            let host = format!("s{shard}r{replica}.sim");
            let own = ask.machine().host() == host;
            vec![
                ("cluster", json!("sim")),
                ("shard_num", json!(shard)),
                ("replica_num", json!(replica)),
                ("host_name", json!(host)),
                ("host_address", json!("")),
                ("port", json!(9000)),
                ("is_local", json!(own)),
                ("internal_replication", json!(true)),
                ("of_database", json!(false)),
            ]
        };
        Ok(crate::testing::rows([(1, 1), (1, 2), (2, 1), (2, 2)].map(row).to_vec()))
    });
    leaves(&sim, "s2r2");
    let result = run(&sim, vec![Box::new(UpdateClusterLists::new())]).await;
    assert!(matches!(&result, Err(Error::Timeout { .. })), "{result:?}");
}

/// What `CheckFit` says about a cluster after `change`.
async fn unfit(change: impl FnOnce(&SimCluster)) -> Vec<String> {
    let sim = cluster();
    change(&sim);
    let check = CheckFit::without(&op(), &target(&sim));
    if state(&sim, &check).await == StepState::Done {
        return vec![];
    }
    let mut rules = blocked(&sim, &check).await;
    rules.dedup();
    rules
}

#[tokio::test(start_paused = true)]
async fn a_server_that_is_just_finding_keeper_again_is_waited_for() {
    let sim = cluster();
    let readonly = |sim: &SimCluster, readonly: bool| {
        sim.with(|state| {
            let tables = &mut state.machine_mut("s2r2").clickhouse.databases.get_mut("app").unwrap().tables;
            tables.get_mut("events").unwrap().replica.as_mut().unwrap().readonly = readonly;
        });
    };
    let check = || CheckFit::without(&op(), &target(&sim));
    readonly(&sim, true);
    assert_eq!(blocked(&sim, &check()).await, ["node-not-ready"], "it does not wait for ever");
    let later = sim.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(40)).await;
        readonly(&later, false);
    });
    assert_eq!(state(&sim, &check()).await, StepState::Done);

    // What a minute cannot mend is said at once.
    readonly(&sim, true);
    set(&sim, "s1r2", "own-id", "i-x");
    let started = tokio::time::Instant::now();
    assert!(blocked(&sim, &check()).await.contains(&"wrong-machine".to_owned()));
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_waits_for_the_dead_node_does_not_keep_it() {
    let sim = cluster_with_keepers();
    let node = target(&sim);
    let check = || CheckFit::without(&op(), &node);
    let behind = |node: &str| sim.with(|state| state.lag(node, Duration::from_secs(600), None));
    behind("s1r2");
    assert_eq!(blocked(&sim, &check()).await, ["node-not-ready"], "s1r1 is there, and s1r2 is just slow");
    sim.with(|state| state.machine_mut("s1r1").reachable = false);
    assert_eq!(state(&sim, &check()).await, StepState::Done);
    // Once the machine is gone the operation still has to get past this check, to forget the replica,
    // and once more when it was killed right after that.
    sim.with(|state| state.terminate_machine("s1r1"));
    assert_eq!(state(&sim, &check()).await, StepState::Done);
    sim.with(|state| state.keeper.replicas.values_mut().for_each(|names| names.retain(|name| name != "s1r1")));
    assert_eq!(state(&sim, &check()).await, StepState::Done);
    behind("s2r2");
    assert_eq!(blocked(&sim, &check()).await, ["node-not-ready"], "nothing is wrong with the peer of s2r2");
}

#[tokio::test(start_paused = true)]
async fn an_unfit_cluster_is_not_touched() {
    let sim = cluster();
    assert_eq!(state(&sim, &CheckFit::all(&op())).await, StepState::Done);

    assert_eq!(unfit(|sim| sim.with(|state| state.stop_machine("s2r2"))).await, ["node-not-running"]);
    assert_eq!(unfit(|sim| set(sim, "s2r2", "own-id", "i-x")).await, ["wrong-machine"]);
    assert_eq!(unfit(|sim| set(sim, "s1r2", "loading", "1")).await, ["identity-unknown", "node-not-ready"][1..]);
    assert_eq!(unfit(|sim| set(sim, "s1r2", "ddl", "s2r1.sim")).await, ["ddl-running"]);
    assert_eq!(unfit(|sim| set(sim, "s2r1", "backups", "1")).await, ["backup-running"]);
    let lag = |sim: &SimCluster| sim.with(|state| state.lag("s1r2", Duration::from_secs(90), None));
    assert_eq!(unfit(lag).await, ["node-not-ready"]);
    let old = |sim: &SimCluster| {
        sim.with(|state| state.machine_mut("s2r2").clickhouse.version = "25.8.1.1".into());
    };
    assert_eq!(unfit(old).await, ["old-version"]);
    let old = |sim: &SimCluster| {
        sim.with(|state| state.machine_mut("s1r1").clickhouse.version = "25.3.1.1".into());
    };
    assert_eq!(unfit(old).await, ["old-version"], "the node itself is changed most of all");
    let old_and_down = |sim: &SimCluster| {
        old(sim);
        sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    };
    assert_eq!(unfit(old_and_down).await, [""; 0], "it cannot say it, and may be what is to be repaired");
    let keeper = |sim: &SimCluster| {
        sim.with(|state| state.machine_mut("s2r1").services.insert("clickhouse-keeper".into(), false));
    };
    assert_eq!(unfit(keeper).await, ["keeper-member-down"]);
    let silent = |sim: &SimCluster| sim.with(|state| state.machine_mut("s2r2").reachable = false);
    assert!(unfit(silent).await.contains(&"identity-unknown".to_owned()));
}

#[tokio::test(start_paused = true)]
async fn the_node_that_leaves_may_be_ill_but_not_somebody_else() {
    let sim = cluster();
    set(&sim, "s1r1", "loading", "1");
    assert_eq!(state(&sim, &CheckFit::without(&op(), &target(&sim))).await, StepState::Done);
    assert_eq!(blocked(&sim, &CheckFit::all(&op())).await, ["node-not-ready"]);
    set(&sim, "s1r1", "own-id", "i-x");
    assert_eq!(blocked(&sim, &CheckFit::without(&op(), &target(&sim))).await, ["wrong-machine"]);
}

#[tokio::test(start_paused = true)]
async fn what_can_be_flushed_or_fetched_does_not_stop_a_removal_early() {
    let sim = cluster();
    let check = || CheckRemovable::new(target(&sim), &op(), RemovalPolicy::default());
    set(&sim, "s1r1", "pending", "async .\nbuffer app.b\ndistributed app.d");
    sim.with(|state| {
        state.lag("s1r2", Duration::from_secs(5), Some(Duration::from_secs(600)));
        state.insert("s1r1", "app.events", 10);
    });
    assert_eq!(state(&sim, &check()).await, StepState::Done);
    sim.with(|state| state.add_local_table("s1r1", "app.d2", 7));
    assert_eq!(blocked(&sim, &check()).await, ["unreplicated-data"]);
}

/// Neither the machine nor ClickHouse on it answers, and the provider shows it as running.
fn hang(sim: &SimCluster, node: &str) {
    for kind in [Kind::Query, Kind::Execute, Kind::Run, Kind::KeeperStatus] {
        sim.inject(On::next(kind).matching(format!("{node} {}", kind.as_str())).always(), Fault::Hangs);
    }
}

fn given_up() -> RemovalPolicy {
    RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() }
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_hangs_is_for_the_operator_to_switch_off() {
    let sim = cluster_with_keepers();
    hang(&sim, "s1r1");
    let started = tokio::time::Instant::now();
    let check = CheckRemovable::new(target(&sim), &op(), given_up());
    assert_eq!(blocked(&sim, &check).await, ["node-silent"]);
    // Three deadlines: a busy machine may miss two.
    assert!(started.elapsed() < Duration::from_secs(70), "{:?}", started.elapsed());

    // Off, it cannot come back and take rows, and nobody waits for its answers.
    let node = sim.node("s1r1");
    sim.with(|state| state.stop_machine("s1r1"));
    let started = tokio::time::Instant::now();
    let steps: Vec<Box<dyn Step>> = vec![
        Box::new(CheckFit::without(&op(), &target(&sim))),
        Box::new(CheckRemovable::new(target(&sim), &op(), given_up())),
        Box::new(Mark::retiring(target(&sim), &op())),
        Box::new(LeaveTraffic::new(target(&sim), &op())),
        Box::new(CloseListeners::new(target(&sim), &op())),
        Box::new(WaitQuiet::new(target(&sim), &op(), Duration::from_secs(60))),
        Box::new(Flush::new(target(&sim), &op())),
        Box::new(HandOver::before_removal(target(&sim), &op(), given_up())),
        Box::new(StopService::new(target(&sim), Service::Server, &op())),
        Box::new(Terminate::new(&node, &op(), given_up())),
        Box::new(ForgetReplica::new(&node, &op(), given_up())),
    ];
    run(&sim, steps).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(600), "{:?}", started.elapsed());
    assert!(!known(&sim).contains(&"s1r1".to_owned()));
}

/// Commands work, but ClickHouse takes no queries. Once it is killed the flags are enough.
#[tokio::test(start_paused = true)]
async fn looking_at_a_server_that_hangs_does_not_take_longer_than_the_answers_are_good() {
    let sim = cluster_with_keepers();
    let node = sim.node("s1r1");
    sim.inject(On::next(Kind::Query).matching("s1r1 query").always(), Fault::Hangs);
    assert_eq!(state(&sim, &CheckRemovable::new(target(&sim), &op(), given_up())).await, StepState::Done);
    let careful = CheckRemovable::new(target(&sim), &op(), RemovalPolicy::default());
    assert_eq!(blocked(&sim, &careful).await, ["unknown-parts"]);
    run(&sim, vec![Box::new(Mark::retiring(target(&sim), &op()))]).await.unwrap();
    let terminate = Terminate::new(&node, &op(), given_up());
    assert_eq!(blocked(&sim, &terminate).await, ["runs-again"]);
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    assert_eq!(state(&sim, &terminate).await, StepState::Ready);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_does_not_start_can_be_given_up() {
    let steps = |sim: &SimCluster, policy| -> Vec<Box<dyn Step>> {
        let node = sim.node("s1r1");
        vec![
            Box::new(CheckFit::without(&op(), &target(sim))),
            Box::new(CheckRemovable::new(target(sim), &op(), policy)),
            Box::new(Mark::retiring(target(sim), &op())),
            Box::new(LeaveTraffic::new(target(sim), &op())),
            Box::new(CloseListeners::new(target(sim), &op())),
            Box::new(WaitQuiet::new(target(sim), &op(), Duration::from_secs(60))),
            Box::new(Flush::new(target(sim), &op())),
            Box::new(HandOver::before_removal(target(sim), &op(), policy)),
            Box::new(StopService::new(target(sim), Service::Server, &op())),
            Box::new(Terminate::new(&node, &op(), policy)),
            Box::new(ForgetReplica::new(&node, &op(), policy)),
        ]
    };
    let sim = cluster_with_keepers();
    sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false));
    assert_eq!(rules(run(&sim, steps(&sim, RemovalPolicy::default())).await), ["unknown-parts"]);
    assert_eq!(sim.node("s1r1").operation, None, "nothing was changed yet");
    run(&sim, steps(&sim, given_up())).await.unwrap();
    assert!(!known(&sim).contains(&"s1r1".to_owned()));
}

/// Nobody may take a machine for a mere Keeper that others send rows to.
#[tokio::test(start_paused = true)]
async fn a_server_without_its_role_in_the_tags_is_still_a_server() {
    let sim = cluster_with_keepers();
    sim.with(|state| {
        state.add_local_table("s1r1", "app.notes", 7);
        let tags = &mut state.machine_mut("s1r1").tags;
        tags.retain(|key, _| ![tags::SHARD, tags::REPLICA].contains(&key.as_str()));
        tags.extend([(tags::ROLES.into(), "keeper".into()), (tags::KEEPER_ID.into(), "9".into())]);
    });
    let (node, cx) = (sim.node("s1r1"), sim.op_cx());
    let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
    let seen = observe_removal(&cx, &topology, &node, &op(), None).await.unwrap();
    assert!(seen.is_server, "s1r2 has it in its list");
    let keeper = observe_removal(&cx, &topology, &sim.node("k1"), &op(), None).await.unwrap();
    assert!(!keeper.is_server && keeper.keeper_member);

    // The member lives on with the machine that has its disk now.
    sim.with(|state| {
        let id = state.machine("k1").id.to_string();
        let new = state.machine_mut("k3");
        new.tags.insert(tags::KEEPER_ID.into(), "1".into());
        new.tags.insert(tags::OP_REPLACES.into(), id);
    });
    let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
    let seen = observe_removal(&cx, &topology, &sim.node("k1"), &op(), None).await.unwrap();
    assert!(!seen.keeper_member, "{seen:?}");
}

#[tokio::test(start_paused = true)]
async fn a_dead_node_with_no_healthy_peer_is_not_removable() {
    let sim = cluster();
    sim.with(|state| {
        state.stop_machine("s1r1");
        state.machine_mut("s1r2").services.insert("clickhouse-server".into(), false);
    });
    assert_eq!(sim.node("s1r1").state, NodeState::Stopped);
    let check = CheckRemovable::new(target(&sim), &op(), RemovalPolicy::default());
    let rules = blocked(&sim, &check).await;
    assert!(rules.contains(&"identity-unknown".to_owned()), "{rules:?}");
}
