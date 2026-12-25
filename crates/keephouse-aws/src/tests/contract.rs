//! The suites that every provider has to pass.

use std::collections::BTreeMap;

use keephouse_core::ClusterName;
use keephouse_core::cloud::LaunchRequest;
use keephouse_testkit::contract;

use super::exec::{Container, on_every_image};
use crate::fake::{CLUSTER, Fake, Shell};

pub fn request(fake: &Fake) -> LaunchRequest {
    LaunchRequest {
        like: fake.id("ch-1a"),
        name: "ch-1c".into(),
        tags: BTreeMap::from([
            ("keephouse:replica".to_owned(), "c".to_owned()),
            ("keephouse:keeper-id".to_owned(), "3".to_owned()),
            ("keephouse:host".to_owned(), "ch-1c.prod.internal".to_owned()),
        ]),
        user_data: "#!/bin/bash\necho hello\n".into(),
        new_data_disk: true,
        image: None,
        idempotency_token: "op-1".into(),
    }
}

#[tokio::test(start_paused = true)]
async fn aws_keeps_the_promises_of_a_cloud() {
    let fake = Fake::with_cluster();
    contract::cloud::all(&fake.aws(), &ClusterName::new(CLUSTER), &request(&fake)).await;
}

/// The same for a cluster whose clients know the nodes by name.
#[tokio::test(start_paused = true)]
async fn aws_keeps_the_promises_without_a_load_balancer() {
    let fake = Fake::with_cluster();
    fake.lock().groups.clear();
    contract::cloud::all_without_a_load_balancer(&fake.aws(), &ClusterName::new(CLUSTER), &request(&fake)).await;
}

/// The same with machines whose data is on instance-store disks.
#[tokio::test(start_paused = true)]
async fn aws_keeps_the_promises_with_local_disks() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").kind = "m7gd.2xlarge".into();
    contract::cloud::all(&fake.aws(), &ClusterName::new(CLUSTER), &request(&fake)).await;
}

/// One call in three meets an AWS that is too busy.
#[tokio::test(start_paused = true)]
async fn aws_keeps_the_promises_while_it_throttles() {
    let fake = Fake::with_cluster();
    for action in ["DescribeInstances", "DescribeVolumes", "RunInstances", "CreateTags", "StopInstances"] {
        fake.fail(action, 4, "RequestLimitExceeded");
    }
    for action in ["DetachVolume", "AttachVolume", "TerminateInstances", "ModifyInstanceAttribute"] {
        fake.fail(action, 4, "RequestLimitExceeded");
    }
    for action in ["SendCommand", "GetCommandInvocation"] {
        fake.fail(action, 4, "ThrottlingException");
    }
    contract::cloud::all(&fake.aws(), &ClusterName::new(CLUSTER), &request(&fake)).await;
}

/// The first answers to every kind of change are lost, after the change has happened. The SDK gives up
/// after six attempts, so what comes back in the end is an error.
#[tokio::test(start_paused = true)]
async fn aws_keeps_the_promises_when_answers_are_lost() {
    let fake = Fake::with_cluster();
    for action in ["RunInstances", "StopInstances", "TerminateInstances"] {
        fake.lose_answers(action, 7);
    }
    for action in ["CreateTags", "SendCommand"] {
        fake.lose_answers(action, 4);
    }
    contract::cloud::all(&fake.aws(), &ClusterName::new(CLUSTER), &request(&fake)).await;
}

/// The wrapper around each script runs in a real container, through a stand-in for the SSM agent.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn aws_keeps_the_promises_of_a_shell() {
    on_every_image(async |image| {
        let container = Container::start(image);
        let fake = Fake::with_cluster();
        fake.lock().shell = Shell::Docker(container.name.clone());
        let node = fake.node("ch-1a").await;
        contract::exec::all(&fake.aws(), &node).await;
    })
    .await;
}
