use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::config::SqlObjects;
use keephouse_core::plan::{Danger, StepState};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{DataDisk, Error, NodeState, tags};
use keephouse_testkit::state::{File, State};
use keephouse_testkit::{Builder, CrashPoint, Fault, Kind, On, SimCluster, crash_everywhere};
use serde_json::json;
use tokio::task::JoinHandle;

use super::*;
use crate::begin::{MigrationLock, begin};
use crate::nodes::{OLD_NAMES, OTHER_LISTS};
use crate::testing::{After, get, rules, set, teach};

mod given_up;
mod trouble;
mod version;

const LISTS_FILE: &str = "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml";

type Build = fn() -> SimCluster;
type Check = fn(&SimCluster);

/// No migration is running.
struct Idle;

#[async_trait]
impl MigrationLock for Idle {
    async fn holder(&self, _: &dyn Sql, _: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

/// The statements of this module, and a cluster so slow that a run can die while something is under way.
fn ready(builder: Builder) -> SimCluster {
    let sim = teach(builder.table("app.events", 5));
    let lines = |ask: &keephouse_testkit::Ask, fact: &str| {
        let file = ask.machine().files.get(&format!("/sim/{fact}"));
        let text = file.map(|f| String::from_utf8(f.contents.clone()).unwrap()).unwrap_or_default();
        text.lines().map(|line| vec![json!(line)]).collect::<Vec<_>>()
    };
    // The facts `old-names` and `other-list`.
    sim.on_sql(OLD_NAMES, move |ask, _| Ok(Rows { columns: vec!["name".into()], rows: lines(ask, "old-names") }));
    sim.on_sql(OTHER_LISTS, move |ask, query| {
        assert!(query.params["host"].ends_with(".sim") && query.params["own"] == "sim");
        Ok(Rows { columns: vec!["cluster".into()], rows: lines(ask, "other-list") })
    });
    // The fact `log-level`. Without it there is no such setting.
    sim.on_script(steps::LOG_LABEL, move |ask, _| {
        let level = lines(ask, "log-level").pop().map_or_else(String::new, |line| line[0].as_str().unwrap().to_owned());
        let stdout = format!("level {level}\nfile /var/log/clickhouse-server/clickhouse-server.log\n");
        Ok(keephouse_core::exec::Output { status: 0, stdout, stderr: String::new(), truncated: false })
    });
    sim.with(|state| {
        state.timing.stop = Duration::from_secs(7);
        state.timing.start = Duration::from_secs(4);
        state.timing.traffic = Duration::from_secs(5);
        state.timing.topology_lag = Duration::from_secs(5);
        state.timing.boot = Duration::from_secs(12);
        state.timing.disk = Duration::from_secs(3);
        state.timing.fetch = Duration::from_secs(12);
        state.timing.keeper_catch_up = Duration::from_secs(4);
    });
    sim
}

/// Three replicas of one shard, each with Keeper. The first is the leader and has something of everything
/// that a stop could lose.
fn busy_shard(builder: Builder) -> SimCluster {
    let sim = ready(builder);
    sim.with(|state| state.set_leader(1));
    set(&sim, "s1r1", "pending", "async .\nbuffer app.b\ndistributed app.d");
    set(&sim, "s1r2", "uses", "s1r1");
    sim
}

fn network_disks() -> SimCluster {
    busy_shard(SimCluster::shape(1, 3))
}

fn local_disks() -> SimCluster {
    busy_shard(SimCluster::shape(1, 3).local_disks())
}

/// The first replica is lost with its disk. Its peers have what it had.
fn lost_replica() -> SimCluster {
    let sim = local_disks();
    sim.with(|state| state.terminate_machine("s1r1"));
    sim
}

/// The machine of the first replica runs and answers nobody. The others have found another Keeper by now.
fn go_silent(sim: &SimCluster) {
    sim.with(|state| state.machine_mut("s1r1").reachable = false);
    set(sim, "s1r2", "uses", "s1r3");
}

/// Looks at the cluster every second for a day, until `fault` says that it has struck.
fn strike(sim: &SimCluster, fault: impl Fn(&mut State) -> bool + Send + 'static) -> JoinHandle<()> {
    let sim = sim.clone();
    tokio::spawn(async move {
        for _ in 0..24 * 3600 {
            if sim.with(&fault) {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        panic!("the moment for the fault never came");
    })
}

/// Replace the first replica, while something happens right after a step.
async fn struck(sim: &SimCluster, step: &'static str, strike: fn(&SimCluster)) -> Result<()> {
    struck_and_started(sim, step, strike).await.0
}

/// Also gives the steps that had something to do.
async fn struck_and_started(
    sim: &SimCluster,
    step: &'static str,
    strike: fn(&SimCluster),
) -> (Result<()>, Vec<String>) {
    let begun = begin(sim.op_cx(), KIND, "s1r1", "test", &Idle).await.unwrap();
    let events = After::new(step, sim, strike);
    let begun = Begun { cx: OpCx { events: events.clone(), ..begun.cx }, ..begun };
    let ready = plan(&begun, RemovalPolicy::default(), &setup()).await.unwrap();
    let result = begun.execute(&ready.plan).await;
    (result, events.started())
}

fn setup() -> Setup<'static> {
    Setup {
        user_data: &NodeSpec::user_data,
        settings: NewNodes {
            interserver_password: "/kh/inter".into(),
            cluster_secret: "/kh/cluster".into(),
            sql_objects: SqlObjects::InKeeper,
            metrics: false,
        },
    }
}

/// Every run is one of the same operation. Without that, the run after one that died when all was done
/// would replace the new node too, as it should.
async fn same_operation(sim: SimCluster, node: &str, policy: RemovalPolicy) -> Result<()> {
    let id = OperationId::parse(&format!("replace:{node}:0193e4a0000070008000000000000001")).unwrap();
    let cx = sim.op_cx();
    // Packing the real text takes most of the time, and thousands of runs would do it again.
    let user_data = |spec: &NodeSpec| Ok(format!("{spec:?}"));
    let setup = Setup { user_data: &user_data, ..setup() };
    build(&cx, &id, policy, &setup).await?.plan.execute(&cx).await
}

/// The whole command, as `kh` runs it.
async fn replaced(sim: SimCluster, node: &str, policy: RemovalPolicy) -> Result<()> {
    let begun = begin(sim.op_cx(), KIND, node, "test", &Idle).await?;
    match plan(&begun, policy, &setup()).await {
        Ok(ready) => begun.execute(&ready.plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// What was done to a run, for the output when a check fails.
struct Story<'a>(&'a SimCluster, String);

impl Drop for Story<'_> {
    #[allow(clippy::print_stderr)]
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}\n{}", self.1, self.0.journal());
        }
    }
}

/// Kill the command after every call, run it again at once or an hour later, and lose every single reply. In
/// the end `check` must hold. This is what [`crash_everywhere`] does, on several threads because these
/// commands are long. It leaves out the kills before a call: nothing happens between two calls.
fn torture(build: impl Fn() -> SimCluster + Sync, node: &str, check: impl Fn(&SimCluster) + Sync) {
    torture_with(RemovalPolicy::default(), build, node, check);
}

fn torture_with(
    policy: RemovalPolicy,
    build: impl Fn() -> SimCluster + Sync,
    node: &str,
    check: impl Fn(&SimCluster) + Sync,
) {
    let paused = || tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
    let command = |sim: SimCluster| same_operation(sim, node, policy);
    let ends = async |sim: &SimCluster, story: String| {
        let story = Story(sim, story);
        let result = tokio::time::timeout(Duration::from_secs(24 * 3600), command(sim.clone())).await;
        result
            .unwrap_or_else(|_| panic!("{}: it does not end", story.1))
            .unwrap_or_else(|e| panic!("{}: {e}", story.1));
        sim.journal().assert_all_answered();
        check(sim);
    };
    let calls = paused().block_on(async {
        let sim = build();
        ends(&sim, "nothing was done to it".into()).await;
        sim.journal().0
    });
    assert!(calls.len() > 200, "{} calls are next to nothing", calls.len());

    let next = AtomicUsize::new(0);
    let some_calls = || {
        loop {
            let before = next.fetch_add(1, Ordering::Relaxed);
            let Some(call) = calls.get(before) else { return };
            let number = before + 1;
            for pause in [0, 3600] {
                paused().block_on(async {
                    let sim = build();
                    let died = sim.run_until(CrashPoint::After(number), command).await.is_none();
                    // The last run died after its last call, which is no different from ending.
                    assert!(died || number >= calls.len(), "a run was over before call {number}");
                    tokio::time::advance(Duration::from_secs(pause)).await;
                    ends(&sim, format!("killed after call {number}, and run again after {pause} s")).await;
                });
            }
            paused().block_on(async {
                let sim = build();
                let earlier = calls[..before].iter().filter(|c| c.kind == call.kind).count();
                sim.inject(On::next(call.kind).after(earlier.try_into().unwrap()), Fault::ReplyLost);
                let story = format!("the reply to `{call}` was lost");
                let first = command(sim.clone()).await;
                sim.assert_faults_used();
                if first.is_ok() {
                    let _story = Story(&sim, story);
                    check(&sim);
                } else {
                    // It may stop when it cannot know what happened.
                    ends(&sim, story).await;
                }
            });
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(some_calls);
        }
    });
}

fn live(sim: &SimCluster) -> Vec<String> {
    let mut live: Vec<_> =
        sim.with(|state| state.machines.iter().filter(|m| m.is_live()).map(|m| m.name().to_owned()).collect());
    live.sort();
    live
}

/// Keeper members. The id of a new one comes from the time, so here it is `NEW`.
fn members(sim: &SimCluster) -> Vec<u32> {
    sim.with(|state| {
        assert!(state.has_quorum());
        state.keeper.members.keys().map(|id| if *id > 1000 { NEW } else { *id }).collect()
    })
}

const NEW: u32 = 1001;

/// The hosts that a server lists, first the servers and then the Keeper nodes.
fn lists(sim: &SimCluster, server: &str) -> (Vec<String>, Vec<String>) {
    let file = sim.with(|state| String::from_utf8(state.machine(server).files[LISTS_FILE].contents.clone()).unwrap());
    let (servers, keepers) = file.split_once("</remote_servers>").unwrap();
    let hosts = |text: &str| text.split("<host>").skip(1).map(|h| h.split('<').next().unwrap().to_owned()).collect();
    (hosts(servers), hosts(keepers))
}

/// Every node is in service, has all data, and nobody is working on it.
fn assert_whole(sim: &SimCluster, nodes: &[&str], parts: usize) {
    assert_eq!(live(sim), nodes);
    sim.with(|state| {
        for machine in state.machines.iter().filter(|m| m.is_live()) {
            let name = machine.name();
            let tag = |key: &str| machine.tags.get(key).map_or("", String::as_str);
            assert_eq!((tag(tags::OP_PHASE).trim_start_matches("active"), tag(tags::OP_ID)), ("", ""), "{name}");
            assert_eq!(machine.state, NodeState::Running, "{name}");
            if machine.has_role(Role::Server) {
                assert!(machine.in_traffic && machine.runs("clickhouse-server"), "{name} does not serve");
                assert_eq!(machine.table("app.events").unwrap().parts.len(), parts, "{name}");
            }
            if machine.has_role(Role::Keeper) {
                assert!(machine.runs("clickhouse-keeper"), "{name}");
            }
        }
    });
}

/// The first replica is gone, and the fourth has taken its place everywhere.
fn assert_new_name(sim: &SimCluster) {
    assert_whole(sim, &["s1r2", "s1r3", "s1r4"], 5);
    assert_eq!(members(sim), [2, 3, NEW]);
    let hosts = ["s1r2.sim", "s1r3.sim", "s1r4.sim"].map(ToOwned::to_owned).to_vec();
    for server in ["s1r2", "s1r3", "s1r4"] {
        assert_eq!(lists(sim, server), (hosts.clone(), hosts.clone()), "{server}");
    }
    sim.with(|state| assert!(state.keeper.replicas.values().all(|names| !names.contains("s1r1"))));
}

#[test]
fn a_disk_that_can_move_takes_the_node_along() {
    torture(network_disks, "s1r1", |sim| {
        assert_whole(sim, &["s1r1", "s1r2", "s1r3"], 5);
        assert_eq!(members(sim), [2, 3, NEW]);
        assert_eq!(get(sim, "s1r1", "pending").unwrap_or_default(), "", "flushed before the stop");
        let journal = sim.journal();
        journal.assert_order(&[
            "launch",
            "s1r1 detach_traffic",
            "FLUSH",
            "run systemctl stop",
            "keeper_remove",
            "s1r1 stop",
            // With the disk ClickHouse starts, and it has to find itself under its name.
            "point_name",
            "detach_disk",
            "attach_disk",
            "keeper_add",
            "s1r1 attach_traffic",
            "s1r1 terminate",
        ]);
        assert_eq!(journal.count("DROP REPLICA"), 0);
        sim.with(|state| assert!(state.loose_disks.is_empty()));
    });
}

#[test]
fn a_silent_machine_is_switched_off_before_its_disk_moves() {
    let build = || {
        let sim = network_disks();
        go_silent(&sim);
        sim
    };
    torture(build, "s1r1", |sim| {
        assert_whole(sim, &["s1r1", "s1r2", "s1r3"], 5);
        assert_eq!(members(sim), [2, 3, NEW]);
        sim.journal().assert_order(&[
            "launch",
            "keeper_remove",
            "s1r1 stop",
            "point_name",
            "attach_disk",
            "s1r1 terminate",
        ]);
        sim.with(|state| assert!(state.loose_disks.is_empty()));
    });
}

#[test]
fn a_new_replica_takes_over_before_the_old_one_goes() {
    torture(local_disks, "s1r1", |sim| {
        assert_new_name(sim);
        sim.journal().assert_order(&[
            "launch",
            "keeper_add",
            "s1r4 attach_traffic",
            "s1r1 detach_traffic",
            "FLUSH",
            "run systemctl stop",
            "keeper_remove",
            "s1r1 terminate",
            "SYSTEM DROP REPLICA 's1r1'",
        ]);
    });
}

#[test]
fn a_lost_replica_is_forgotten_and_built_again() {
    torture(lost_replica, "s1r1", |sim| {
        assert_new_name(sim);
        // With the dead member, a fourth one would leave three of four votes to be found by two.
        sim.journal().assert_order(&[
            "launch",
            "keeper_remove",
            "keeper_add",
            "SYSTEM DROP REPLICA 's1r1'",
            "CREATE TABLE",
            "s1r4 attach_traffic",
        ]);
    });
}

fn keepers_apart() -> SimCluster {
    let sim = ready(SimCluster::shape(1, 2).separate_keepers(3));
    set(&sim, "s1r1", "uses", "k1");
    sim
}

fn assert_new_keeper(sim: &SimCluster) {
    assert_whole(sim, &["k2", "k3", "k4", "s1r1", "s1r2"], 5);
    assert_eq!(members(sim), [2, 3, NEW]);
    let hosts = ["k2.sim", "k3.sim", "k4.sim"].map(ToOwned::to_owned).to_vec();
    assert_eq!(lists(sim, "s1r1").1, hosts);
}

#[test]
fn a_keeper_node_goes_after_the_new_one_has_joined() {
    torture(keepers_apart, "k1", |sim| {
        assert_new_keeper(sim);
        sim.journal().assert_order(&["launch", "keeper_add", "keeper_remove", "k1 terminate"]);
    });
}

/// The same with the crashes of the simulator, on the shortest way.
#[tokio::test(start_paused = true)]
async fn a_keeper_node_survives_every_crash() {
    let command = |sim| same_operation(sim, "k1", RemovalPolicy::default());
    let crashes = crash_everywhere(keepers_apart, command, assert_new_keeper).await;
    assert!(crashes > 200, "only {crashes} crashes were tried");
}

#[tokio::test(start_paused = true)]
async fn a_dead_keeper_goes_before_the_new_one_joins() {
    let sim = keepers_apart();
    sim.with(|state| state.terminate_machine("k1"));
    replaced(sim.clone(), "k1", RemovalPolicy::default()).await.unwrap();
    assert_new_keeper(&sim);
    sim.journal().assert_order(&["launch", "keeper_remove", "keeper_add"]);
}

/// The simulator numbers its machines, so one that nobody lists any more only gets the tag of another cluster.
fn forget(state: &mut State, node: &str) {
    state.machine_mut(node).tags.insert(tags::CLUSTER.into(), "another".into());
}

/// The provider lists a terminated machine only for an hour or so.
#[tokio::test(start_paused = true)]
async fn a_machine_that_nobody_lists_is_known_by_what_it_left() {
    let sim = lost_replica();
    sim.with(|state| forget(state, "s1r1"));
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_new_name(&sim);

    let sim = keepers_apart();
    sim.with(|state| state.terminate_machine("k1"));
    sim.with(|state| forget(state, "k1"));
    replaced(sim.clone(), "k1", RemovalPolicy::default()).await.unwrap();
    assert_new_keeper(&sim);

    let nobody = replaced(sim, "s1r7", RemovalPolicy::default()).await;
    assert!(matches!(nobody, Err(Error::NotFound(_))), "{nobody:?}");
}

/// The command with its lock, killed at many points. Each run finds the operation of the last one.
#[tokio::test(start_paused = true)]
async fn the_next_run_finds_the_operation_of_the_last_one() {
    let moved: Check = |sim| assert_whole(sim, &["s1r1", "s1r2", "s1r3"], 5);
    let ways: [(Build, &str, Check); 4] = [
        (network_disks, "s1r1", moved),
        (local_disks, "s1r1", assert_new_name),
        (lost_replica, "s1r1", assert_new_name),
        (keepers_apart, "k1", assert_new_keeper),
    ];
    for (build, node, check) in ways {
        let sim = build();
        replaced(sim.clone(), node, RemovalPolicy::default()).await.unwrap();
        check(&sim);
        let calls = sim.journal().0.len();
        for number in (1..calls).step_by(23) {
            let sim = build();
            // Three runs die, each some calls later than the last.
            for more in [0, 40, 9] {
                let run = |sim| replaced(sim, node, RemovalPolicy::default());
                sim.run_until(CrashPoint::After(number + more), run).await.map(Result::unwrap);
            }
            replaced(sim.clone(), node, RemovalPolicy::default()).await.unwrap_or_else(|error| {
                panic!("killed at {number}: {error}\n{}", sim.journal());
            });
            check(&sim);
        }
    }
}

/// The lock is the only trace of a run that died before the provider listed its machine.
#[tokio::test(start_paused = true)]
async fn the_plan_that_is_shown_goes_on_with_the_operation_in_the_lock() {
    let sim = local_disks();
    let dead = begin(sim.op_cx(), KIND, "s1r1", "test", &Idle).await.unwrap().operation;
    let shown = preview(&sim.op_cx(), "s1r1", RemovalPolicy::default(), &setup()).await.unwrap();
    assert_eq!(shown.plan.operation, dead.as_str());
    // Another command is not in the way of a look, and has nothing to do with it.
    let shown = preview(&sim.op_cx(), "s1r2", RemovalPolicy::default(), &setup()).await.unwrap();
    assert_ne!(shown.plan.operation, dead.as_str());
    only_a_look(&sim);
}

/// `kh` shows a plan without the lock, asks, and runs the one it makes with the lock.
#[tokio::test(start_paused = true)]
async fn the_plan_that_is_shown_is_the_one_that_runs() {
    for (build, node) in [(network_disks as Build, "s1r1"), (local_disks, "s1r1"), (keepers_apart, "k1")] {
        let sim = build();
        let shown = preview(&sim.op_cx(), node, RemovalPolicy::default(), &setup()).await.unwrap();
        let begun = begin(sim.op_cx(), KIND, node, "test", &Idle).await.unwrap();
        let run = plan(&begun, RemovalPolicy::default(), &setup()).await.unwrap();
        let steps =
            |plan: &Plan| -> Vec<_> { plan.steps.iter().map(|s| (s.id().to_owned(), s.title(), s.danger())).collect() };
        assert_eq!(steps(&shown.plan), steps(&run.plan));
        assert_eq!(shown.plan.will_not, run.plan.will_not);
        assert_eq!((shown.node.id, shown.node.name), (run.node.id, run.node.name));
        let mut ids: Vec<_> = run.plan.steps.iter().map(|s| s.id().to_owned()).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), run.plan.steps.len(), "two steps have the same id");
        begun.release().await;
        only_a_look(&sim);
    }
}

/// The same command once more, when the provider still lists the old machine.
#[tokio::test(start_paused = true)]
async fn a_finished_replacement_has_nothing_left_to_do() {
    let sim = local_disks();
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    sim.clear_journal();
    let cx = sim.op_cx();
    let again = preview(&cx, "s1r1", RemovalPolicy::default(), &setup()).await.unwrap();
    for step in &again.plan.steps {
        assert_eq!(step.state(&cx).await.unwrap(), StepState::Done, "{}", step.title());
    }
    assert_eq!(live(&sim), ["s1r2", "s1r3", "s1r4"]);
}

/// The new replica stops fetching just before the old one goes. Peers are healthy, so only the comparison
/// of the parts can tell.
#[tokio::test(start_paused = true)]
async fn the_gate_brings_the_old_replica_back_and_a_later_run_completes() {
    let sim = local_disks();
    let fault = strike(&sim, |state| {
        let serves = state.machines.iter().any(|m| m.name() == "s1r4" && m.in_traffic);
        if serves {
            state.lag("s1r4", Duration::from_secs(5), None);
        }
        serves
    });
    let refused = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
    fault.await.unwrap();
    let Err(Error::Halted { next, refusals }) = &refused else { panic!("{refused:?}") };
    assert_eq!((next.as_str(), refusals.len(), refusals[0].rule.as_str()), ("gate", 1, "new-replica-incomplete"));
    assert!(refusals[0].reason.contains("s1r1 is back in service"), "{}", refusals[0]);
    let journal = sim.journal();
    assert_eq!(journal.count("terminate") + journal.count("keeper_remove") + journal.count("DROP REPLICA"), 0);
    sim.with(|state| {
        let old = state.machine("s1r1");
        assert!(old.in_traffic && old.runs("clickhouse-server"));
        assert_eq!(old.table("app.events").unwrap().parts.len(), 5);
        // It takes rows again, and the next run has to notice them.
        state.insert("s1r1", "app.events", 1000);
    });

    // The next run waits for the new replica to catch up, and leaves the old one alone meanwhile.
    let healer = sim.clone();
    let healed = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(600)).await;
        healer.with(|state| {
            assert!(state.machine("s1r1").in_traffic, "taken down before the new one had everything");
            state.lag("s1r4", Duration::from_secs(1), Some(Duration::from_secs(20)));
        });
    });
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    healed.await.unwrap();
    assert_whole(&sim, &["s1r2", "s1r3", "s1r4"], 6);
}

/// The gate has opened, and the new replica loses touch right after that. The old machine is still there, so
/// it stays.
#[tokio::test(start_paused = true)]
async fn the_gate_is_asked_again_right_before_the_machine_is_destroyed() {
    let sim = local_disks();
    let result = struck(&sim, "remove-keeper:1", |sim| {
        sim.with(|state| {
            state.lag("s1r4", Duration::from_secs(5), None);
        })
    })
    .await;
    let refused = rules(result);
    assert_eq!(refused, ["new-replica-incomplete"]);
    assert_eq!(sim.journal().count("terminate"), 0);
    sim.with(|state| {
        assert_eq!(state.machine("s1r1").table("app.events").unwrap().parts.len(), 5);
        state.lag("s1r4", Duration::from_secs(1), Some(Duration::from_secs(20)));
    });
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_new_name(&sim);
}

/// The run dies after it has emptied and stopped the old server, and somebody starts that again. It takes
/// rows, so what was proved about it no longer holds.
#[tokio::test(start_paused = true)]
async fn a_server_that_was_started_again_is_emptied_again() {
    for build in [local_disks as Build, network_disks] {
        let sim = build();
        same_operation(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        let is_stop = |c: &keephouse_testkit::Call| c.node == "s1r1" && c.text == "stop clickhouse-server";
        let stop = sim.journal().0.iter().position(is_stop).unwrap();

        let sim = build();
        let run = |sim| same_operation(sim, "s1r1", RemovalPolicy::default());
        assert!(sim.run_until(CrashPoint::After(stop + 5), run).await.is_none());
        sim.with(|state| {
            let old = state.machine_mut("i-0001");
            assert!(!old.runs("clickhouse-server"));
            old.services.insert("clickhouse-server".into(), true);
            state.insert("i-0001", "app.events", 1000);
        });
        set(&sim, "i-0001", "pending", "async .");
        let flushed = sim.journal().count("SYSTEM FLUSH ASYNC INSERT QUEUE");
        run(sim.clone()).await.unwrap();
        assert!(sim.journal().count("SYSTEM FLUSH ASYNC INSERT QUEUE") > flushed, "{}", sim.journal());
        sim.with(|state| {
            for machine in state.machines.iter().filter(|m| m.is_live()) {
                assert_eq!(machine.table("app.events").unwrap().parts.len(), 6, "{}", machine.name());
            }
        });
    }
}

/// What a replica has queued can be too long for the channel to the node.
fn long_queue(sim: &SimCluster, times: Option<u32>) {
    let ask = On::next(Kind::Query).matching("system.replication_queue AS q");
    let ask = match times {
        Some(times) => ask.times(times),
        None => ask.always(),
    };
    sim.inject(ask, Fault::Fails("the answer was cut short".into()));
}

/// After the gate has refused, the new replica fetches everything it had missed. The next run waits for that.
#[tokio::test(start_paused = true)]
async fn a_long_queue_is_waited_for_while_the_old_server_serves() {
    let sim = killed_after(local_disks, "SYSTEM STOP LISTEN").await;
    let run = |sim| same_operation(sim, "s1r1", RemovalPolicy::default());
    sim.with(|state| state.lag("s1r4", Duration::from_secs(600), None));
    // The simulator counts the calls of each run, and stops one that seems endless. The gate looks for five minutes.
    let refused = sim.run_until(CrashPoint::Before(9000), run).await.unwrap();
    assert_eq!(rules(refused), ["new-replica-incomplete"]);
    long_queue(&sim, Some(30));
    sim.with(|state| state.lag("s1r4", Duration::from_secs(60), Some(Duration::from_secs(60))));
    run(sim.clone()).await.unwrap();
    sim.assert_faults_used();
}

/// Nobody can say what only the old server had, and there is no third replica that would notice.
#[tokio::test(start_paused = true)]
async fn the_gate_does_not_open_when_parts_cannot_be_compared() {
    let sim = ready(SimCluster::shape(1, 1).local_disks());
    let result = struck(&sim, "stop-clickhouse-server:s1r1", |sim| long_queue(sim, None)).await;
    assert_eq!(rules(result), ["new-replica-incomplete"]);
    assert!(sim.with(|state| state.machine("i-0001").in_traffic));
}

/// The stop asks which folders hold rows that do not replicate. A view must not add those of a table that does.
#[tokio::test(start_paused = true)]
async fn the_last_look_is_at_local_folders_only() {
    for build in [local_disks as Build, network_disks] {
        let sim = build();
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        let journal = sim.journal();
        let asked: Vec<_> = journal.0.iter().filter(|c| c.text.contains("arrayJoin(data_paths) AS path")).collect();
        assert!(!asked.is_empty() && asked.iter().all(|c| c.text.contains("path NOT IN (SELECT")), "{asked:?}");
    }
}

/// Kills the replacement of the first replica right after a command on it.
async fn killed_after(build: Build, command: &str) -> SimCluster {
    let run = |sim| same_operation(sim, "s1r1", RemovalPolicy::default());
    let sim = build();
    run(sim.clone()).await.unwrap();
    let is_it = |c: &keephouse_testkit::Call| c.node == "s1r1" && c.text.starts_with(command);
    let at = sim.journal().0.iter().position(is_it).unwrap_or_else(|| panic!("no `{command}` in {}", sim.journal()));
    let sim = build();
    assert!(sim.run_until(CrashPoint::After(at), run).await.is_none());
    sim
}

/// The run dies while it takes the old server out of service, and then the new replica fails. The shard has one
/// server less for as long as the next run waits for something, so the old one comes back first.
#[tokio::test(start_paused = true)]
async fn the_old_server_does_not_wait_for_a_new_one_that_fails() {
    let strikes: [fn(&mut State); 2] = [
        |state| state.lag("s1r4", Duration::from_secs(600), None),
        |state| {
            state.machine_mut("s1r4").services.insert("clickhouse-server".into(), false);
        },
    ];
    let run = |sim| same_operation(sim, "s1r1", RemovalPolicy::default());
    for command in ["SYSTEM STOP LISTEN", "stop clickhouse-server"] {
        for strike in strikes {
            let sim = killed_after(local_disks, command).await;
            sim.with(strike);
            let began = tokio::time::Instant::now();
            let refused = rules(run(sim.clone()).await);
            assert!(["new-replica-incomplete", "not-emptied"].contains(&refused[0].as_str()), "{refused:?}");
            assert!(began.elapsed() < Duration::from_secs(20 * 60), "after {command} it took {:?}", began.elapsed());
            assert!(sim.with(|state| state.machine("i-0001").in_traffic));

            // The old one serves again, so now there is time to wait for the new one, more than at the gate.
            sim.with(|state| {
                state.lag("s1r4", Duration::from_secs(600), Some(Duration::from_secs(400)));
                state.machine_mut("s1r4").services.insert("clickhouse-server".into(), true);
            });
            run(sim.clone()).await.unwrap();
            assert!(sim.with(|state| !state.machine("i-0001").is_live()));
        }
    }
}

/// The run dies while it takes the old server out of service, and then another one fails. Two of three are too
/// many, so the old one comes back.
#[tokio::test(start_paused = true)]
async fn the_old_server_comes_back_when_another_one_fails() {
    let run = |sim| same_operation(sim, "s1r1", RemovalPolicy::default());
    for build in [local_disks as Build, network_disks] {
        for command in ["SYSTEM STOP LISTEN", "stop clickhouse-server"] {
            let sim = killed_after(build, command).await;
            let runs = |runs: bool| {
                move |state: &mut State| {
                    state.machine_mut("s1r2").services.insert("clickhouse-server".into(), runs);
                }
            };
            sim.with(runs(false));
            // As after a hand-over that had something to do.
            sim.with(|state| {
                let note = File { contents: b"replace".to_vec(), mode: 0o644, owner: "root:root".into() };
                state.machine_mut("i-0001").files.insert(crate::steps::HANDED_OVER.into(), note);
            });
            rules(run(sim.clone()).await);
            sim.with(|state| {
                let old = state.machine("i-0001");
                assert!(old.in_traffic && old.runs("clickhouse-server"), "after {command}");
                assert!(!old.files.contains_key(crate::steps::HANDED_OVER), "it takes new rows now");
            });
            sim.with(runs(true));
            run(sim.clone()).await.unwrap();
            assert!(sim.with(|state| !state.machine("i-0001").is_live()));
        }
    }
}

/// The new machine dies while the old server is being stopped for it, and the provider has no other one.
#[tokio::test(start_paused = true)]
async fn the_old_server_does_not_wait_for_a_machine() {
    let run = |sim| same_operation(sim, "s1r1", RemovalPolicy::default());
    for build in [local_disks as Build, network_disks] {
        let sim = killed_after(build, "stop clickhouse-server").await;
        sim.with(|state| {
            let new = state.machines.iter_mut().rfind(|m| m.is_live()).unwrap();
            assert_ne!(new.id.as_str(), "i-0001");
            new.state = NodeState::Terminated;
        });
        sim.inject(On::next(Kind::Launch).always(), Fault::Fails("no capacity".into()));
        run(sim.clone()).await.unwrap_err();
        sim.with(|state| {
            let old = state.machine("i-0001");
            assert!(old.in_traffic && old.runs("clickhouse-server"));
        });
        assert!(!get(&sim, "i-0001", "closed").unwrap().contains("native"), "the ports are still closed");
    }
}

/// The peers stop fetching while the old server is being emptied. It must not stay closed.
#[tokio::test(start_paused = true)]
async fn a_server_that_cannot_be_emptied_gets_its_clients_back() {
    for build in [local_disks as Build, network_disks] {
        let sim = build();
        let result = struck(&sim, "flush:s1r1", |sim| {
            sim.with(|state| {
                for peer in state.machines.iter().map(|m| m.id.to_string()).skip(1).collect::<Vec<_>>() {
                    state.lag(&peer, Duration::from_secs(5), None);
                }
            })
        })
        .await;
        let refused = result;
        let Err(Error::Halted { next, refusals }) = &refused else { panic!("{refused:?}") };
        assert_eq!((next.as_str(), refusals[0].rule.as_str()), ("hand-over:s1r1", "not-emptied"));
        assert!(refusals[0].reason.contains("s1r1 is back in service"), "{}", refusals[0]);
        assert!(sim.with(|state| state.machine("i-0001").in_traffic));
        assert!(!get(&sim, "i-0001", "closed").unwrap().contains("native"), "the ports are still closed");
        sim.with(|state| {
            for peer in state.machines.iter().map(|m| m.id.to_string()).skip(1).collect::<Vec<_>>() {
                state.lag(&peer, Duration::from_secs(1), Some(Duration::from_secs(20)));
            }
        });
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        assert!(sim.with(|state| !state.machine("i-0001").is_live()));
    }
}

/// A peer stops answering while the old server is being emptied. Another one has everything, so it goes on, but
/// the gate can no longer tell what the new replica lacks.
#[tokio::test(start_paused = true)]
async fn the_gate_does_not_open_when_a_replica_cannot_be_asked() {
    let sim = local_disks();
    let refused = struck(&sim, "flush:s1r1", |sim| {
        sim.with(|state| state.machine_mut("s1r3").services.insert("clickhouse-server".into(), false));
    })
    .await;
    assert_eq!(rules(refused), ["new-replica-incomplete"]);
    assert!(sim.with(|state| state.machine("i-0001").in_traffic));
    assert_eq!(sim.journal().count("terminate"), 0);
}

/// The old server is down, and a client writes to another replica. That the new one gets this part a little
/// later is no reason to doubt it.
#[tokio::test(start_paused = true)]
async fn the_gate_does_not_wait_for_a_moment_without_clients() {
    let sim = local_disks();
    let (result, started) = struck_and_started(&sim, "stop-clickhouse-server:s1r1", |sim| {
        sim.with(|state| {
            state.insert("s1r2", "app.events", 10);
            state.lag("s1r4", Duration::from_secs(10), Some(Duration::from_secs(10)));
        });
    })
    .await;
    result.unwrap();
    assert!(!started.contains(&"gate".to_owned()), "the first look was not enough");
}

/// There is always a part on its way to somebody. That must not keep the command from getting to the end.
#[tokio::test(start_paused = true)]
async fn clients_go_on_writing_all_the_time() {
    for build in [local_disks as Build, network_disks, lost_replica] {
        let sim = build();
        let clients = sim.clone();
        let clients = tokio::spawn(async move {
            for number in 0.. {
                tokio::time::sleep(Duration::from_secs(2)).await;
                clients.with(|state| {
                    // The simulator forgets to offer a part to a replica whose disk is between two machines.
                    if state.loose_disks.is_empty() {
                        state.insert(["s1r2", "s1r3"][number % 2], "app.events", 10);
                    }
                });
            }
        });
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        clients.abort();
        tokio::time::sleep(Duration::from_secs(60)).await;
        let parts = sim.with(|state| state.machine("s1r2").table("app.events").unwrap().parts.len());
        assert!(parts > 20, "only {parts} parts, so hardly anybody wrote");
        sim.with(|state| {
            for machine in state.machines.iter().filter(|m| m.is_live()) {
                assert_eq!(machine.table("app.events").unwrap().parts.len(), parts, "{}", machine.name());
            }
        });
    }
}

/// Merges go on while the peers get the last parts, so a moment later there is a new part that they have not.
#[tokio::test(start_paused = true)]
async fn what_was_handed_over_does_not_have_to_stay_so() {
    struct NeverStays;
    #[async_trait]
    impl Step for NeverStays {
        fn id(&self) -> &'static str {
            "never-stays"
        }
        fn title(&self) -> String {
            "Hand over what changes all the time".into()
        }
        fn danger(&self) -> Danger {
            Danger::None
        }
        async fn state(&self, _: &OpCx) -> Result<StepState> {
            Ok(StepState::Ready)
        }
        async fn run(&self, _: &OpCx) -> Result<()> {
            Ok(())
        }
    }
    let sim = network_disks();
    let id = OperationId::new(KIND, "s1r1").unwrap();
    let step = OrBack::new(NeverStays, Duration::from_secs(60), &sim.node("s1r1"), &id);
    let plan = Plan { operation: "test".into(), steps: vec![Box::new(step)], will_not: vec![] };
    plan.execute(&sim.op_cx()).await.unwrap();
}

/// The gate has opened, and then somebody starts the old server. It may take rows, so the machine stays.
#[tokio::test(start_paused = true)]
async fn a_server_that_runs_again_is_not_destroyed() {
    let sim = local_disks();
    let refused = struck(&sim, "remove-keeper:1", |sim| {
        sim.with(|state| state.machine_mut("i-0001").services.insert("clickhouse-server".into(), true));
    })
    .await;
    let Err(Error::Halted { next, refusals }) = &refused else { panic!("{refused:?}") };
    assert_eq!(next, "terminate:s1r1");
    assert_eq!(refusals[0].rule, "runs-again");
    assert!(refusals[0].reason.contains("ClickHouse on it answers"), "{}", refusals[0]);
    assert_eq!(sim.journal().count("terminate"), 0);
}

/// While the node was away somebody created a table with `ON CLUSTER`. Without it the node gets no clients.
#[tokio::test(start_paused = true)]
async fn a_node_that_lacks_a_statement_gets_no_clients() {
    let sim = network_disks();
    let ended = struck(&sim, "add-keeper:s1r1", |sim| {
        let ddl = File { contents: "s1r1.sim".into(), mode: 0o644, owner: "root:root".into() };
        sim.with(|state| state.machines.last_mut().unwrap().files.insert("/sim/ddl".into(), ddl));
    });
    let ended = tokio::time::timeout(Duration::from_secs(10 * 60), ended).await;
    assert!(ended.is_err(), "it did not wait: {ended:?}");
    sim.with(|state| {
        let new = state.machines.last().unwrap();
        assert!(new.runs("clickhouse-server") && !new.in_traffic);
        assert!(state.machine("i-0001").is_live());
        state.machines.last_mut().unwrap().files.remove("/sim/ddl");
    });
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_whole(&sim, &["s1r1", "s1r2", "s1r3"], 5);
}

/// The old machine cannot be asked for a while, just when its ports are closed. One look at it goes on for 15
/// seconds.
#[tokio::test(start_paused = true)]
async fn a_server_that_cannot_be_looked_at_is_not_left_closed() {
    for (failures, goes_on) in [(14, true), (60, false)] {
        let sim = local_disks();
        let strike: fn(&SimCluster) = if goes_on { |sim| no_look(sim, 14) } else { |sim| no_look(sim, 60) };
        let result = struck(&sim, "flush:s1r1", strike).await;
        sim.assert_faults_used();
        assert_eq!(result.is_ok(), goes_on, "after {failures} failures: {result:?} {}", sim.journal());
        if !goes_on {
            assert_eq!(rules(result), ["not-emptied"]);
            assert!(sim.with(|state| state.machine("i-0001").in_traffic));
            assert!(!get(&sim, "i-0001", "closed").unwrap().contains("native"), "the ports are still closed");
        }
    }
}

/// The provider does not answer for a moment while the ports are closed.
#[tokio::test(start_paused = true)]
async fn a_provider_that_fails_for_a_moment_stops_nothing() {
    for step in ["leave-traffic:s1r1", "close-listeners:s1r1", "flush:s1r1"] {
        let sim = local_disks();
        let result = struck(&sim, step, |sim| {
            sim.inject(On::next(Kind::Topology).times(3), Fault::Fails("no answer".into()));
        })
        .await;
        sim.assert_faults_used();
        result.unwrap_or_else(|error| panic!("after {step}: {error}"));
    }
}

fn no_look(sim: &SimCluster, times: u32) {
    let look = On::next(Kind::Run).matching("s1r1 run look at clickhouse-server").times(times);
    sim.inject(look, Fault::Fails("the agent does not answer".into()));
}

/// The last replica of a shard hands over to the new one, which stops fetching then. No third replica could
/// tell that it lacks something, so the gate compares it with what Keeper lists for the old one.
#[tokio::test(start_paused = true)]
async fn the_gate_works_without_a_third_replica() {
    let sim = ready(SimCluster::shape(1, 1).local_disks());
    let result = struck(&sim, "stop-clickhouse-server:s1r1", |sim| {
        sim.with(|state| {
            state.insert("s1r1", "app.events", 1000);
            state.lag("s1r2", Duration::from_secs(5), None);
        })
    })
    .await;
    assert_eq!(rules(result), ["new-replica-incomplete"]);
    assert_eq!(sim.journal().count("terminate"), 0);
    sim.with(|state| state.lag("s1r2", Duration::from_secs(1), Some(Duration::from_secs(20))));
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_whole(&sim, &["k1", "k2", "k3", "s1r2"], 6);
}

/// A tag is wrong after the new machine has come. Nothing may be forgotten on the word of such a cluster.
#[tokio::test(start_paused = true)]
async fn everybody_is_identified_again_before_a_replica_is_forgotten() {
    let sim = lost_replica();
    let result = struck(&sim, "wait-boot:s1r4", |sim| {
        sim.with(|state| {
            let file = File { contents: "i-other".into(), mode: 0o644, owner: "root:root".into() };
            state.machine_mut("s1r2").files.insert("/sim/own-id".into(), file);
        })
    })
    .await;
    let refused = result;
    let Err(Error::Halted { next, .. }) = &refused else { panic!("{refused:?}") };
    assert_eq!(next, "check-loss-again");
    assert_eq!(rules(refused), ["wrong-machine"]);
    assert_eq!(sim.journal().count("DROP REPLICA"), 0);
}

fn only_a_look(sim: &SimCluster) {
    let journal = sim.journal();
    for call in ["launch", "terminate", "set_tags", "keeper_remove", "keeper_add", "DROP", " stop i-", "traffic"] {
        assert_eq!(journal.count(call), 0, "{call}\n{journal}");
    }
}

#[tokio::test(start_paused = true)]
async fn it_refuses_before_it_changes_anything() {
    let cases: [(&str, Build, Check, &str); 13] = [
        (
            "rows wait in a table that has nowhere to put them",
            local_disks,
            |sim| set(sim, "s1r1", "pending", "dead-end app.lone"),
            "rows-cannot-be-flushed",
        ),
        (
            "the disk does not have such rows either",
            network_disks,
            |sim| set(sim, "s1r1", "pending", "dead-end app.lone"),
            "rows-cannot-be-flushed",
        ),
        (
            "only the lost one had a part",
            lost_replica,
            |sim| set(sim, "s1r2", "parts-of-s1r1", "all_9_9_0"),
            "parts-peers-need",
        ),
        (
            "nobody can look at the disk",
            local_disks,
            |sim| sim.with(|state| state.machine_mut("s1r1").reachable = false),
            "unknown-parts",
        ),
        (
            "the last copy is lost",
            || ready(SimCluster::shape(1, 1).local_disks()),
            |sim| sim.with(|state| state.terminate_machine("s1r1")),
            "no-replica-left",
        ),
        (
            "another machine answers under the name",
            network_disks,
            |sim| set(sim, "s1r1", "own-id", "i-other"),
            "wrong-machine",
        ),
        (
            "another node may be the one that is meant",
            lost_replica,
            |sim| set(sim, "s1r2", "own-id", "i-other"),
            "wrong-machine",
        ),
        (
            "a second node is down",
            network_disks,
            |sim| sim.with(|state| state.stop_machine("s1r3")),
            "node-not-running",
        ),
        (
            "somebody else lists the old name",
            local_disks,
            |sim| set(sim, "s1r2", "other-list", "reports"),
            "listed-elsewhere",
        ),
        (
            "the host name is an address",
            network_disks,
            |sim| {
                sim.with(|state| {
                    let machine = state.machine_mut("s1r1");
                    machine.tags.insert(tags::HOST.into(), "ip-10-0-0-1.ec2.internal".into());
                });
            },
            "host-cannot-move",
        ),
        (
            "the disks are unknown",
            network_disks,
            |sim| sim.with(|state| state.machine_mut("s1r1").disks_unknown = true),
            "unknown-disks",
        ),
        (
            "which disk has the data is unknown",
            network_disks,
            |sim| {
                sim.with(|state| {
                    let mut disk = state.machine("s1r1").disks[0].clone();
                    disk.id = "vol-second".into();
                    state.machine_mut("s1r1").disks.push(disk);
                });
            },
            "unclear-disks",
        ),
        ("an ON CLUSTER statement is running", local_disks, |sim| set(sim, "s1r2", "ddl", "s1r3.sim"), "ddl-running"),
    ];
    for (what, build, break_it, rule) in cases {
        let sim = build();
        break_it(&sim);
        let refused = rules(replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await);
        assert!(refused.contains(&rule.to_owned()), "{what}: {refused:?}");
        only_a_look(&sim);
    }
}

/// ClickHouse that runs and does not answer may still be writing.
#[tokio::test(start_paused = true)]
async fn a_server_that_hangs_is_for_the_operator() {
    let sim = local_disks();
    sim.inject(On::next(Kind::Query).matching("s1r1 query").always(), Fault::ReplyLost);
    let refused = rules(replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await);
    assert_eq!(refused, ["server-hangs"]);
    only_a_look(&sim);
}

/// The operator gives up a part that only the lost replica had.
#[tokio::test(start_paused = true)]
async fn a_loss_that_was_accepted_does_not_stop_it() {
    let sim = lost_replica();
    set(&sim, "s1r2", "parts-of-s1r1", "all_9_9_0");
    let policy = RemovalPolicy { accept_lost_parts: 1, ..RemovalPolicy::default() };
    replaced(sim.clone(), "s1r1", policy).await.unwrap();
    assert_new_name(&sim);

    let sim = local_disks();
    go_silent(&sim);
    let policy = RemovalPolicy { accept_unknown_parts: true, ..RemovalPolicy::default() };
    replaced(sim.clone(), "s1r1", policy).await.unwrap();
    assert_new_name(&sim);

    for build in [local_disks as Build, network_disks] {
        let sim = build();
        set(&sim, "s1r1", "pending", "dead-end app.lone\nasync .");
        let policy = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
        replaced(sim.clone(), "s1r1", policy).await.unwrap();
        assert!(sim.with(|state| !state.machine("i-0001").is_live()));
        assert!(sim.journal().count("SYSTEM FLUSH ASYNC INSERT QUEUE") > 0, "the others are not given up");
    }
}

/// A shard without a second copy goes away for the time of the move and comes back with everything.
#[tokio::test(start_paused = true)]
async fn the_only_replica_of_a_shard_can_move() {
    for local in [false, true] {
        let shape = SimCluster::shape(1, 1);
        let sim = ready(if local { shape.local_disks() } else { shape });
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        let name = if local { "s1r2" } else { "s1r1" };
        assert_whole(&sim, &["k1", "k2", "k3", name], 5);
        assert_eq!(members(&sim), [1, 2, 3]);
    }
}

/// ClickHouse is down on a machine that is up. Its local disk still has the data, so it is started to pass
/// that on.
#[tokio::test(start_paused = true)]
async fn a_server_that_is_down_comes_back_to_hand_over() {
    let sim = local_disks();
    sim.with(|state| {
        state.machine_mut("s1r1").services.insert("clickhouse-server".into(), false);
    });
    replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_new_name(&sim);
    sim.journal().assert_order(&["s1r1 run start clickhouse-server", "launch", "s1r1 terminate"]);
}

/// A new machine can die too. What it left in Keeper goes, and its name and id are not used again.
#[tokio::test(start_paused = true)]
async fn a_new_machine_that_dies_is_replaced() {
    let sim = local_disks();
    // Two operations of the same second, from which Keeper ids are made.
    let run = |sim: SimCluster, nth: u8| async move {
        let id = OperationId::parse(&format!("replace:s1r1:0193e4a000007000800000000000000{nth}")).unwrap();
        let cx = sim.op_cx();
        build(&cx, &id, RemovalPolicy::default(), &setup()).await?.plan.execute(&cx).await
    };
    let fault = strike(&sim, |state| {
        let joined = state.keeper.members.keys().any(|id| *id > 1000);
        if joined {
            state.terminate_machine("s1r4");
        }
        joined
    });
    let failed = run(sim.clone(), 1).await;
    fault.await.unwrap();
    assert!(failed.is_err());
    let lost = sim.with(|state| state.machine("s1r4").tags[tags::KEEPER_ID].clone());
    // The provider shows it as running for a while.
    tokio::time::sleep(Duration::from_secs(10)).await;
    run(sim.clone(), 2).await.unwrap();
    assert_whole(&sim, &["s1r2", "s1r3", "s1r5"], 5);
    assert_ne!(sim.with(|state| state.machine("s1r5").tags[tags::KEEPER_ID].clone()), lost);
    assert_eq!(members(&sim), [2, 3, NEW]);
}

/// Before anybody knew the new machine, it is simply launched again.
#[tokio::test(start_paused = true)]
async fn a_machine_that_dies_while_it_boots_is_launched_again() {
    let sim = network_disks();
    let fault = strike(&sim, |state| {
        let new = state.machines.iter().find(|m| m.request.is_some()).map(|m| m.id.to_string());
        new.map(|id| state.terminate_machine(&id)).is_some()
    });
    let first = replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await;
    fault.await.unwrap();
    if first.is_err() {
        tokio::time::sleep(Duration::from_secs(10)).await;
        replaced(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    }
    assert_whole(&sim, &["s1r1", "s1r2", "s1r3"], 5);
    assert_eq!(members(&sim), [2, 3, NEW]);
}

/// What the machine is told to become.
#[tokio::test(start_paused = true)]
async fn the_new_machine_gets_a_description_that_fits_the_cluster() {
    let specs = |sim: SimCluster| async move {
        let seen = std::sync::Mutex::new(Vec::new());
        let user_data = |spec: &NodeSpec| {
            seen.lock().unwrap().push(spec.clone());
            spec.user_data()
        };
        let setup = Setup { user_data: &user_data, ..setup() };
        preview(&sim.op_cx(), "s1r1", RemovalPolicy::default(), &setup).await.unwrap();
        seen.into_inner().unwrap().remove(0)
    };

    let sim = network_disks();
    let disk: DataDisk = sim.node("s1r1").data_disks.unwrap().remove(0);
    let moved = specs(sim).await;
    let server = moved.server.unwrap();
    assert_eq!(
        (moved.host.as_str(), server.replica.as_str(), moved.keeper_id > Some(1000)),
        ("s1r1.sim", "s1r1", true)
    );
    assert_eq!((server.disk, moved.version.to_string().as_str()), (Disk::Existing { id: disk.id }, "26.8.74.6"));

    let sim = local_disks();
    // An empty server under a name of the last days would run old ON CLUSTER statements.
    for server in ["s1r1", "s1r2", "s1r3"] {
        set(&sim, server, "old-names", "s1r2.sim\ns1r5.sim");
    }
    let new = specs(sim).await;
    let server = new.server.unwrap();
    assert_eq!((new.host.as_str(), server.replica.as_str(), new.keeper_id > Some(1000)), ("s1r6.sim", "s1r6", true));
    assert_eq!((server.shard.as_str(), server.disk), ("1", Disk::Local { count: 1 }));
    // Two that it can ask, and itself.
    let keepers = new.layout.keeper_file().contents.matches("<server>").count();
    assert_eq!(keepers, 3);
}
