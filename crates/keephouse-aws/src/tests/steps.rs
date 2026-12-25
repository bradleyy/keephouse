//! The steps of the real operations on this AWS. Here it shows whether what this crate answers is what
//! an operation needs in order to go on after a crash.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::prelude::{BASE64_STANDARD, Engine as _};
use keephouse_core::cloud::{Cloud as _, Traffic};
use keephouse_core::plan::{OpCx, Plan, Step};
use keephouse_core::{ClusterName, Node, Result, tags};
use keephouse_ops::begin::OperationId;
use keephouse_ops::steps::{JoinTraffic, Launch, Target, WaitBoot};
use keephouse_testkit::SimCluster;

use super::exec::opened;
use crate::fake::{CLUSTER, Fake, Shell};
use crate::seal::tests::NodeKey;

async fn execute(fake: &Fake, steps: Vec<Box<dyn Step>>) -> Result<()> {
    let cx = OpCx {
        cluster: ClusterName::new(CLUSTER),
        cloud: Arc::new(fake.aws()),
        exec: Arc::new(fake.aws()),
        ..SimCluster::shape(1, 2).build().op_cx()
    };
    Plan { operation: "test".into(), steps, will_not: vec![] }.execute(&cx).await
}

/// Launch a copy of `ch-1a`, wait for it, and let it format its new disk.
async fn launch_and_boot(fake: &Fake) -> Result<()> {
    let operation = OperationId::parse("replace:ch-1a:0193e4a0000070008000000000000001").unwrap();
    let mut request = super::contract::request(fake);
    // For a member of Keeper the step also asks the other members, and none of them plays along here.
    request.tags.insert(tags::ROLES.into(), "server".into());
    request.tags.remove(tags::KEEPER_ID);
    let launch = Launch::new(request, None, &operation);
    let boot = WaitBoot::with_new_disk(launch.target(), &operation);
    execute(fake, vec![Box::new(launch), Box::new(boot)]).await
}

/// New machines are installed as soon as they may format their disk. Returns those permits.
fn booting(fake: &Fake) -> Arc<Mutex<Vec<String>>> {
    let permits = Arc::new(Mutex::new(Vec::new()));
    let (given, key) = (permits.clone(), Mutex::new(NodeKey::new()));
    fake.lock().shell = Shell::plays(move |script, data| {
        let mut given = given.lock().unwrap();
        let answer = if script.contains("genpkey") {
            *key.lock().unwrap() = NodeKey::new();
            BASE64_STANDARD.encode(&key.lock().unwrap().public)
        } else if script.contains("format-permit") {
            given.push(String::from_utf8(opened(&key.lock().unwrap(), script, &data)).unwrap());
            String::new()
        } else {
            if given.is_empty() { "running" } else { "done" }.into()
        };
        (0, answer.into(), String::new())
    });
    permits
}

/// Killed at any moment, and then the same command again.
#[tokio::test(start_paused = true)]
async fn a_launch_that_was_killed_is_finished_by_the_next_run() {
    let mut killed = 0;
    // The first 15 seconds are the launch itself, up to the labels of the disks.
    for tenths in (0..150).step_by(5).chain((150..1200).step_by(50)) {
        let fake = Fake::with_cluster();
        let permits = booting(&fake);
        let first = tokio::time::timeout(Duration::from_millis(tenths * 100), launch_and_boot(&fake)).await;
        killed += usize::from(first.is_err());
        tokio::time::sleep(Duration::from_secs(20)).await;
        launch_and_boot(&fake).await.unwrap_or_else(|e| panic!("killed after {tenths} tenths of a second: {e}"));

        let (new, disk) = (fake.id("ch-1c"), fake.disk("ch-1c", "/dev/sdf"));
        assert_eq!(fake.lock().machines.len(), 3, "killed after {tenths} tenths of a second");
        let permits = permits.lock().unwrap();
        assert!(
            !permits.is_empty() && permits.iter().all(|p| *p == format!("machine={new}\ndisk={disk}\n")),
            "{permits:?}"
        );
    }
    assert!(killed > 40, "the first run was hardly ever killed: {killed}");
}

/// AWS answers once that it does not know the new disk.
#[tokio::test(start_paused = true)]
async fn a_new_disk_that_cannot_be_tagged_yet_does_not_stop_the_launch() {
    let fake = Fake::with_cluster();
    booting(&fake);
    fake.fail("CreateTags", 1, "InvalidVolume.NotFound");
    launch_and_boot(&fake).await.unwrap();
}

async fn join(fake: &Fake, node: &Node) -> Result<()> {
    execute(fake, vec![Box::new(JoinTraffic::new(Target::of(node)))]).await
}

/// The next step of a restart takes the next node out of traffic.
#[tokio::test(start_paused = true)]
async fn joining_traffic_fails_again_while_the_node_is_unhealthy() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    fake.lock().groups.iter_mut().for_each(|g| g.check = "unhealthy");
    for run in 1..=2 {
        let text = super::error(join(&fake, &node).await);
        assert!(text.contains("unhealthy"), "run {run}: {text}");
    }
    // Repaired.
    fake.lock().groups.iter_mut().for_each(|g| g.targets.iter_mut().for_each(|t| t.state = "healthy"));
    join(&fake, &node).await.unwrap();
}

/// Such a node has some of its clients. It is not done joining, and it must not be stopped either.
#[tokio::test(start_paused = true)]
async fn a_node_that_joined_only_one_group_gets_the_other_one_in_the_next_run() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    let second = |state: &crate::fake::State, _: &crate::fake::Call| {
        state.calls.iter().filter(|c| c.action == "RegisterTargets").count() == 2
    };
    fake.fail_when("RegisterTargets", 1, "AccessDenied", second);
    let text = super::error(join(&fake, &node).await);
    assert!(text.contains("RegisterTargets") && text.contains("`native`"), "{text}");
    tokio::time::sleep(Duration::from_secs(60)).await;
    let traffic = fake.aws().traffic(&node.id).await.unwrap();
    let Traffic::Registered(why) = &traffic else { panic!("{traffic:?}") };
    assert!(why.contains("it is not in `native`"), "{why}");
    join(&fake, &node).await.unwrap();
    assert_eq!(fake.aws().traffic(&node.id).await.unwrap(), Traffic::Serving);
}

#[tokio::test(start_paused = true)]
async fn joining_traffic_that_was_killed_is_finished_by_the_next_run() {
    for tenths in (0..150).step_by(3) {
        let fake = Fake::with_cluster();
        let node = fake.node("ch-1a").await;
        let _ = tokio::time::timeout(Duration::from_millis(tenths * 100), join(&fake, &node)).await;
        join(&fake, &node).await.unwrap_or_else(|e| panic!("killed after {tenths} tenths of a second: {e}"));
        let state = fake.lock();
        let healthy: Vec<_> =
            state.groups.iter().map(|g| g.targets.iter().filter(|t| t.state == "healthy").count()).collect();
        assert_eq!(healthy, [1, 1], "killed after {tenths} tenths of a second");
    }
}

#[tokio::test(start_paused = true)]
async fn joining_traffic_works_without_a_load_balancer() {
    let fake = Fake::with_cluster();
    fake.lock().groups.clear();
    let node = fake.node("ch-1a").await;
    join(&fake, &node).await.unwrap();
}
