use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::cloud::LaunchRequest;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::Step;
use keephouse_core::{NodeState, tags};
use keephouse_schema::LostParts;
use keephouse_testkit::{Kind, SimCluster};

use crate::observe::Service;
use crate::steps::*;
use crate::testing::{get, op, set, teach, torture, warned};

const PATIENCE: Duration = Duration::from_secs(600);

/// Every call is a place to die at, so the cluster is as small as it can be: one shard.
fn shard_of(replicas: u32) -> SimCluster {
    slowly(teach(SimCluster::shape(1, replicas).table("app.events", 5)))
}

/// Slow enough for a run to die while something is under way, and for the provider to show old facts.
fn slowly(sim: SimCluster) -> SimCluster {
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

fn boxed(step: impl Step + 'static) -> Box<dyn Step> {
    Box::new(step)
}

fn drain(target: &Target, policy: Option<RemovalPolicy>) -> Vec<Box<dyn Step>> {
    let op = &op();
    let hand_over = match policy {
        Some(policy) => HandOver::before_removal(target.clone(), op, policy),
        None => HandOver::before_restart(target.clone(), op),
    };
    vec![
        boxed(MoveLeadership::new(target.clone())),
        boxed(LeaveTraffic::new(target.clone(), op)),
        boxed(CloseListeners::new(target.clone(), op)),
        boxed(WaitQuiet::new(target.clone(), op, PATIENCE)),
        boxed(Flush::new(target.clone(), op)),
        boxed(hand_over),
        boxed(StopService::new(target.clone(), Service::Server, op)),
    ]
}

fn destroys_nothing(sim: &SimCluster) {
    let journal = sim.journal();
    for call in ["terminate", "keeper_remove", "SYSTEM DROP REPLICA", "SYSTEM DROP DATABASE", "DROP TABLE", "stop i-"] {
        assert_eq!(journal.count(call), 0, "{call}\n{journal}");
    }
}

/// A server with everything on it that a stop could lose.
fn busy_server() -> SimCluster {
    let sim = shard_of(3);
    sim.with(|state| state.set_leader(1));
    set(&sim, "s1r1", "pending", "async .\nbuffer app.b\ndistributed app.d");
    set(&sim, "s1r2", "uses", "s1r1");
    sim
}

fn restart(sim: &SimCluster) -> Vec<Box<dyn Step>> {
    let target = Target::of(&sim.node("s1r1"));
    let mut steps = vec![boxed(CheckFit::without(&op(), &target)), boxed(Mark::working(target.clone(), &op()))];
    steps.extend(drain(&target, None));
    steps.extend([
        boxed(StartService::new(target.clone(), Service::Server)),
        boxed(WaitReady::new(target.clone(), PATIENCE).with_version("26.8.74.6")),
        boxed(JoinTraffic::new(target.clone())),
        boxed(Mark::finished(target)),
    ]);
    steps
}

#[tokio::test(start_paused = true)]
async fn a_restart_stops_the_server_once_and_loses_nothing() {
    torture(busy_server, restart, |sim| {
        destroys_nothing(sim);
        let journal = sim.journal();
        let stops = journal.0.iter().filter(|c| c.kind == Kind::Run && c.text == "stop clickhouse-server");
        // Sent again only when the first order never arrived.
        let arrived = stops.filter(|c| !matches!(c.outcome, keephouse_testkit::Outcome::NoReply)).count();
        assert!(arrived <= 1, "the server got {arrived} signals\n{journal}");
        journal.assert_order(&["s1r1 detach_traffic", "STOP LISTEN", "FLUSH", "run systemctl stop", "attach_traffic"]);
        assert_eq!(get(sim, "s1r1", "pending").unwrap_or_default(), "", "flushed before the stop");
        sim.with(|state| {
            let node = state.machine("s1r1");
            assert!(node.in_traffic && node.runs("clickhouse-server"));
            assert_eq!(node.tags[tags::OP_ID], "");
            assert_eq!(node.tags[tags::OP_PHASE], "active");
            assert_ne!(state.leader(), Some(1));
        });
    })
    .await;
}

fn removal(sim: &SimCluster) -> Vec<Box<dyn Step>> {
    let node = sim.node("s1r1");
    let target = Target::of(&node);
    let policy = RemovalPolicy::default();
    let mut steps = vec![
        boxed(CheckFit::without(&op(), &target)),
        boxed(CheckRemovable::new(target.clone(), &op(), policy)),
        boxed(Mark::retiring(target.clone(), &op())),
    ];
    steps.extend(drain(&target, Some(policy)));
    steps.extend([
        boxed(RemoveKeeper::new(1)),
        boxed(Terminate::new(&node, &op(), policy)),
        boxed(ForgetReplica::new(&node, &op(), policy)),
        boxed(UpdateClusterLists::new()),
    ]);
    steps
}

#[tokio::test(start_paused = true)]
async fn a_removal_leaves_no_trace_of_the_node_and_takes_no_other() {
    torture(busy_server, removal, |sim| {
        let journal = sim.journal();
        journal.assert_order(&[
            "s1r1 detach_traffic",
            "run systemctl stop",
            "keeper_remove",
            "s1r1 terminate",
            "SYSTEM DROP REPLICA 's1r1'",
        ]);
        sim.with(|state| {
            let live: Vec<_> = state.machines.iter().filter(|m| m.is_live()).map(|m| m.name().to_owned()).collect();
            assert_eq!(live, ["s1r2", "s1r3"]);
            assert_eq!(state.keeper.members.keys().copied().collect::<Vec<_>>(), [2, 3]);
            assert!(state.keeper.replicas.values().all(|names| !names.contains("s1r1")));
            assert!(state.has_quorum());
            for name in live {
                let list = &state.machine(&name).files["/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml"];
                let list = String::from_utf8(list.contents.clone()).unwrap();
                assert!(!list.contains("s1r1") && list.contains("s1r3.sim"), "{list}");
            }
        });
    })
    .await;
}

fn new_node(name: &str, like: &str, sim: &SimCluster, disk: bool, more: &[(&str, &str)]) -> LaunchRequest {
    let mut tags: BTreeMap<String, String> = more.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
    tags.insert(tags::HOST.into(), format!("{name}.sim"));
    LaunchRequest {
        like: sim.node(like).id,
        name: name.into(),
        tags,
        user_data: "#!/bin/sh".into(),
        new_data_disk: disk,
        image: None,
        idempotency_token: String::new(),
    }
}

fn growth(sim: &SimCluster) -> Vec<Box<dyn Step>> {
    let more = [(tags::REPLICA, "s1r3"), (tags::ROLES, "server")];
    let launch = Launch::new(new_node("s1r3", "s1r1", sim, true, &more), None, &op());
    let target = launch.target();
    vec![
        boxed(CheckFit::all(&op())),
        boxed(launch),
        boxed(MoveName::new("s1r3.sim", target.clone())),
        boxed(WaitBoot::with_new_disk(target.clone(), &op())),
        boxed(StartService::new(target.clone(), Service::Server)),
        boxed(CopySchema::new(&sim.node("s1r1"), target.clone())),
        boxed(UpdateClusterLists::new().with(target.clone())),
        boxed(WaitReady::new(target.clone(), PATIENCE)),
        boxed(WaitComplete::new(target.clone(), LostParts::new(), PATIENCE)),
        boxed(JoinTraffic::new(target.clone())),
        boxed(Mark::finished(target)),
    ]
}

#[tokio::test(start_paused = true)]
async fn a_new_replica_is_launched_once_and_gets_everything() {
    torture(
        || shard_of(2),
        growth,
        |sim| {
            destroys_nothing(sim);
            sim.with(|state| {
                let new: Vec<_> = state.machines.iter().filter(|m| m.name() == "s1r3").collect();
                assert_eq!(new.len(), 1, "one machine for one operation");
                assert_eq!(new[0].table("app.events").unwrap().parts.len(), 5);
                assert!(new[0].in_traffic);
                assert_eq!(new[0].tags[tags::OP_ID], "");
                let lists = state.machine("s1r1").files.iter().find(|(path, _)| path.ends_with("cluster.xml"));
                assert!(String::from_utf8_lossy(&lists.unwrap().1.contents).contains("s1r3.sim"));
            });
        },
    )
    .await;
}

/// The same data on a new machine: the disk moves.
fn replacement(sim: &SimCluster) -> Vec<Box<dyn Step>> {
    let node = sim.node("s1r1");
    let old = Target::of(&node);
    let disk = node.data_disks.clone().unwrap().remove(0).id;
    let request = new_node("s1r1", "s1r1", sim, false, &[(tags::KEEPER_ID, "4")]);
    let launch = Launch::new(request, Some(node.id.clone()), &op());
    let new = launch.target();
    let mut steps = vec![
        boxed(CheckFit::without(&op(), &old)),
        boxed(Mark::retiring(old.clone(), &op())),
        boxed(launch),
        boxed(WaitBoot::before_disk(new.clone())),
    ];
    steps.extend(drain(&old, None));
    steps.extend([
        boxed(RemoveKeeper::new(1)),
        boxed(PowerOff::new(old.clone())),
        boxed(MoveDisk::new(disk.clone(), old, new.clone())),
        boxed(MoveName::new("s1r1.sim", new.clone())),
        boxed(AddKeeper::new(new.clone())),
        boxed(WaitBoot::new(new.clone())),
        boxed(StartService::new(new.clone(), Service::Server)),
        boxed(WaitReady::new(new.clone(), PATIENCE)),
        boxed(JoinTraffic::new(new.clone())),
        boxed(Terminate::new(&node, &op(), RemovalPolicy::default()).after_moving(disk)),
        boxed(UpdateClusterLists::new()),
        boxed(Mark::finished(new)),
    ]);
    steps
}

#[tokio::test(start_paused = true)]
async fn a_replacement_moves_the_disk_and_keeps_the_replica() {
    torture(busy_server, replacement, |sim| {
        sim.journal().assert_order(&[
            "run systemctl stop",
            "keeper_remove",
            "s1r1 stop",
            "detach_disk",
            "attach_disk",
            "keeper_add",
            "s1r1 terminate",
        ]);
        assert_eq!(sim.journal().count("DROP REPLICA"), 0);
        sim.with(|state| {
            let live: Vec<_> = state.machines.iter().filter(|m| m.is_live() && m.name() == "s1r1").collect();
            assert_eq!(live.len(), 1);
            assert_eq!(live[0].state, NodeState::Running);
            assert_eq!(live[0].table("app.events").unwrap().parts.len(), 5);
            assert!(live[0].in_traffic && state.has_quorum() && state.loose_disks.is_empty());
            assert_eq!(state.keeper.members.keys().copied().collect::<Vec<_>>(), [2, 3, 4]);
        });
    })
    .await;
}

/// The new machine gets the old disk, so it lacks what the old one lacked.
#[tokio::test(start_paused = true)]
async fn an_old_difference_between_servers_does_not_stop_a_replacement() {
    let sim = busy_server();
    sim.with(|state| {
        state.add_local_table("s1r2", "app.scratch", 7);
        state.add_local_table("s1r3", "app.scratch", 7);
    });
    let steps = replacement(&sim);
    let (result, warnings) = warned(&sim, steps).await;
    result.unwrap();
    assert!(warnings.iter().any(|w| w.contains("app.scratch is missing; s1r2 has it")), "{warnings:?}");
}

#[tokio::test(start_paused = true)]
async fn keeper_only_nodes_come_and_go() {
    let build = || {
        let sim = shard_of(1);
        set(&sim, "s1r1", "uses", "k1");
        sim
    };
    let steps = |sim: &SimCluster| {
        let node = sim.node("k1");
        let more = [(tags::ROLES, "keeper"), (tags::KEEPER_ID, "4")];
        let launch = Launch::new(new_node("k4", "k1", sim, true, &more), None, &op());
        let new = launch.target();
        let policy = RemovalPolicy::default();
        vec![
            boxed(CheckFit::all(&op())),
            boxed(Mark::retiring(Target::of(&node), &op())),
            boxed(launch),
            boxed(MoveName::new("k4.sim", new.clone())),
            boxed(WaitBoot::with_new_disk(new.clone(), &op())),
            boxed(AddKeeper::new(new.clone())),
            boxed(RemoveKeeper::new(1)),
            boxed(StopService::new(Target::of(&node), Service::Keeper, &op())),
            boxed(Terminate::new(&node, &op(), policy)),
            boxed(UpdateClusterLists::new()),
            boxed(Mark::finished(new)),
        ]
    };
    torture(build, steps, |sim| {
        sim.journal().assert_order(&["keeper_add", "keeper_remove", "k1 terminate"]);
        sim.with(|state| {
            assert_eq!(state.keeper.members.keys().copied().collect::<Vec<_>>(), [2, 3, 4]);
            assert!(state.machines.iter().all(|m| m.name() != "k1" || !m.is_live()));
        });
    })
    .await;
}
