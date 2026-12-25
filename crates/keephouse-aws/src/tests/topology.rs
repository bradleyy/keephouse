//! Reading the cluster.

use std::time::Duration;

use keephouse_core::cloud::Cloud as _;
use keephouse_core::{ClusterName, DataDisk, DiskKind, Error, NodeState, Result, Topology};

use super::{error, rules};
use crate::fake::{CLUSTER, Fake};
use crate::{Aws, client};

async fn topology(fake: &Fake) -> Result<Topology> {
    fake.aws().topology(&ClusterName::new(CLUSTER)).await
}

#[tokio::test(start_paused = true)]
async fn a_node_is_what_its_tags_and_its_machine_say() {
    let fake = Fake::with_cluster();
    let disk = fake.disk("ch-1a", "/dev/sdf");
    let node = fake.node("ch-1a").await;
    assert_eq!(
        (&*node.host, node.shard.as_deref(), node.replica.as_deref()),
        ("ch-1a.prod.internal", Some("1"), Some("a"))
    );
    assert_eq!((node.keeper_id, node.roles.len(), node.state), (Some(1), 2, NodeState::Running));
    assert_eq!((node.zone.as_deref(), node.machine_type.as_deref()), (Some("eu-west-1a"), Some("m7g.2xlarge")));
    assert_eq!((node.image.as_deref(), node.address.is_some()), (Some("ami-1"), true));
    assert_eq!(node.launched_at.map(|t| t.to_string()).as_deref(), Some("2026-01-02T03:04:05Z"));
    let data = DataDisk {
        id: disk,
        kind: DiskKind::Network,
        dies_with_node: false,
        created_at: node.launched_at,
        from_snapshot: Some(false),
    };
    assert_eq!(node.data_disks, Some(vec![data]));
    assert_eq!(node.tags["team"], "data & <web>");
    // This is how the tag of an operation is taken away.
    assert_eq!(node.operation, None);
    let running = node.tags.clone().into_iter().chain([("keephouse-op:id".into(), "op-1".into())]).collect();
    fake.lock().get("ch-1a").tags = running;
    assert_eq!(fake.node("ch-1a").await.operation.as_deref(), Some("op-1"));
    let nothing = [("keephouse-op:id".to_owned(), String::new())].into();
    fake.aws().set_tags(&node.id, &nothing).await.unwrap();
    assert_eq!(fake.node("ch-1a").await.operation, None);
    fake.lock().get("ch-1a").tags.insert("Name".into(), String::new());
    assert!(topology(&fake).await.unwrap().find(node.id.as_str()).is_some_and(|n| n.name == node.id.as_str()));
}

/// The fake gives out two entries at a time, of machines and of disks.
#[tokio::test(start_paused = true)]
async fn every_page_is_read() {
    let fake = Fake::with_cluster();
    for n in 3..=7 {
        let n = n.to_string();
        fake.lock().machine(
            &format!("ch-{n}a"),
            &[("keephouse:shard", &n), ("keephouse:replica", "a"), ("keephouse:keeper-id", &n)],
        );
    }
    let nodes = topology(&fake).await.unwrap().nodes;
    let names: Vec<_> = nodes.iter().map(|n| &*n.name).collect();
    assert_eq!(names, ["ch-1a", "ch-1b", "ch-3a", "ch-4a", "ch-5a", "ch-6a", "ch-7a"]);
    assert!(nodes.iter().all(|n| n.data_disks.as_ref().is_some_and(|d| d.len() == 1)), "a disk is missing: {nodes:#?}");
    assert_eq!(fake.calls("DescribeInstances").len(), 4);
    assert_eq!(fake.calls("DescribeVolumes").len(), 7);
}

/// A page that cannot be read is an error, not the end of the list.
#[tokio::test(start_paused = true)]
async fn a_page_that_fails_is_an_error() {
    let fake = Fake::with_cluster();
    fake.lock().machine("ch-2a", &[("keephouse:shard", "2"), ("keephouse:replica", "a"), ("keephouse:keeper-id", "3")]);
    fake.fail("DescribeVolumes", 1, "UnauthorizedOperation");
    let error = error(topology(&fake).await);
    assert!(error.contains("DescribeVolumes") && error.contains("docs/iam.md"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_machine_with_odd_tags_is_an_error_that_names_it() {
    let fake = Fake::with_cluster();
    let (first, second) = (fake.id("ch-1a"), fake.id("ch-1b"));
    fake.lock().get("ch-1a").tags.remove("keephouse:shard");
    fake.lock().get("ch-1b").tags.insert("keephouse:roles".into(), "clickhouse".into());
    let result = topology(&fake).await;
    let text = error(topology(&fake).await);
    assert_eq!(rules(result), ["identity-tags", "identity-tags"]);
    for part in [first.as_str(), second.as_str(), "keephouse:shard is missing", "\"clickhouse\""] {
        assert!(text.contains(part), "{part} is not in: {text}");
    }
}

/// Nobody can correct the tags of a terminated machine.
#[tokio::test(start_paused = true)]
async fn a_terminated_machine_is_listed_and_its_bad_tags_do_not_matter() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1b").state = "terminated";
    let nodes = topology(&fake).await.unwrap().nodes;
    let node = nodes.into_iter().find(|n| n.name == "ch-1b").expect("terminated machines are listed");
    assert_eq!((node.state, node.data_disks), (NodeState::Terminated, None));
    fake.lock().get_terminated("ch-1b").tags.remove("keephouse:roles");
    assert_eq!(topology(&fake).await.unwrap().nodes.len(), 1);
}

/// EC2 reads `*` in a filter as "anything".
#[tokio::test(start_paused = true)]
async fn a_cluster_name_is_not_a_pattern() {
    let fake = Fake::with_cluster();
    let topology = fake.aws().topology(&ClusterName::new("p*d")).await.unwrap();
    assert!(topology.nodes.is_empty(), "nodes of another cluster: {:?}", topology.nodes);
}

#[tokio::test(start_paused = true)]
async fn disks_are_unknown_until_their_tags_say_what_they_hold() {
    let fake = Fake::with_cluster();
    let disks = async || fake.node("ch-1a").await.data_disks;
    let tag = |device: &str, value: Option<&str>| {
        let mut state = fake.lock();
        let tags = &mut state.disk_of("ch-1a", device).1.tags;
        tags.remove("keephouse:disk");
        tags.extend(value.map(|v| ("keephouse:disk".to_owned(), v.to_owned())));
    };
    for odd in [None, Some("Data"), Some("")] {
        tag("/dev/sdf", odd);
        assert_eq!(disks().await, None, "{odd:?}");
        let why = fake.aws().mirror_blockers(&fake.id("ch-1a")).await.unwrap();
        assert!(why.len() == 1 && why[0].rule == "unknown-disks" && why[0].to_string().contains("/dev/sdf"), "{why:?}");
    }
    tag("/dev/sdf", Some("other"));
    assert_eq!(disks().await, Some(vec![]), "both disks are known to hold no data");
    // A root disk without a tag is normal. Without any data disk it may be where the data is.
    tag("/dev/xvda", None);
    assert_eq!(disks().await, None);
    tag("/dev/sdf", Some("data"));
    assert_eq!(disks().await.map(|d| d.len()), Some(1));
}

/// Only an empty disk may be formatted, and only AWS knows which ones began empty.
#[tokio::test(start_paused = true)]
async fn a_disk_that_began_as_a_copy_is_told_apart() {
    for (snapshot, source, copied) in [
        (Some(""), None, Some(false)),
        (Some("snap-1"), None, Some(true)),
        (Some(""), Some("vol-1"), Some(true)),
        (None, Some("vol-1"), Some(true)),
        (None, None, None),
    ] {
        let fake = Fake::with_cluster();
        {
            let mut state = fake.lock();
            let disk = state.disk_of("ch-1a", "/dev/sdf").1;
            (disk.snapshot, disk.source) = (snapshot, source);
            disk.created = "2025-12-24T01:02:03.456Z".parse().unwrap();
        }
        let disk = fake.node("ch-1a").await.data_disks.expect("the disks are known").remove(0);
        assert_eq!(disk.from_snapshot, copied, "{snapshot:?} {source:?}");
        assert_eq!(disk.created_at.map(|t| t.to_string()).as_deref(), Some("2025-12-24T01:02:03.456Z"));
    }
}

#[tokio::test(start_paused = true)]
async fn an_instance_store_disk_is_a_local_data_disk() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").kind = "i7gd.2xlarge".into();
    let disks = fake.node("ch-1a").await.data_disks.expect("the disks are known");
    let local: Vec<_> = disks.iter().filter(|d| d.kind == DiskKind::Local).collect();
    assert!(local.len() == 1 && local[0].dies_with_node && local[0].from_snapshot == Some(false), "{disks:?}");
    assert_eq!(local[0].created_at, None, "EC2 does not say when it was made");
}

/// "No data disks" would be a guess.
#[tokio::test(start_paused = true)]
async fn disks_are_unknown_when_aws_does_not_describe_them() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").disks.push(("/dev/sdg".into(), "vol-ghost".into(), false));
    fake.lock().get("ch-1b").kind = "secret.large".into();
    assert_eq!(fake.node("ch-1a").await.data_disks, None);
    assert_eq!(fake.node("ch-1b").await.data_disks, None);
}

#[tokio::test(start_paused = true)]
async fn a_disk_that_dies_with_its_machine_is_reported_as_such() {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1a").disks[1].2 = true;
    assert!(fake.node("ch-1a").await.data_disks.is_some_and(|d| d[0].dies_with_node));
    // When AWS does not say, it may be so.
    let disk = fake.disk("ch-1a", "/dev/sdf");
    fake.lock().get("ch-1a").also = format!(
        "<blockDeviceMapping><item><deviceName>/dev/sdf</deviceName><ebs><volumeId>{disk}</volumeId></ebs></item>\
         </blockDeviceMapping>"
    );
    assert!(fake.node("ch-1a").await.data_disks.is_some_and(|d| d[0].id == disk && d[0].dies_with_node));
}

#[tokio::test(start_paused = true)]
async fn an_aws_that_is_busy_is_asked_again() {
    let fake = Fake::with_cluster();
    fake.fail("DescribeInstances", 5, "RequestLimitExceeded");
    assert_eq!(topology(&fake).await.unwrap().nodes.len(), 2);
    fake.fail("DescribeInstances", 100, "RequestLimitExceeded");
    let result = topology(&fake).await;
    assert!(matches!(result, Err(Error::Cloud { retryable: true, .. })), "{result:?}");
}

/// Without limits of its own, the SDK would wait forever.
#[tokio::test(start_paused = true)]
async fn an_aws_that_never_answers_is_an_error() {
    let config = Fake::default().config().into_builder();
    let config = config.http_client(aws_smithy_http_client::test_util::NeverClient::new()).build();
    let started = tokio::time::Instant::now();
    let aws = Aws::new(&config, None);
    // No fake counts the calls here.
    let result = tokio::time::timeout(Duration::from_secs(600), aws.topology(&ClusterName::new(CLUSTER))).await;
    let result = result.expect("it gives up by itself");
    assert!(matches!(result, Err(Error::Cloud { retryable: true, .. })), "{result:?}");
    assert!(started.elapsed() <= Duration::from_secs(121), "{:?}", started.elapsed());
}

#[tokio::test]
async fn the_real_client_can_be_built() {
    let config = client::load(Some("eu-west-1")).await.unwrap();
    assert_eq!(config.region().map(AsRef::as_ref), Some("eu-west-1"));
}
