//! Promises of [`Cloud`].

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::{ClusterName, DataDisk, DiskKind, Error, Node, NodeId, NodeState, Phase, Topology, tags};
use tokio::time::Instant;

use super::{fails_soon, nobody};
use crate::permit::{permit, stale_permit};

const BOOT: Duration = Duration::from_secs(300);
/// Providers may take a while to show a change.
const SETTLE: Duration = Duration::from_secs(60);

/// Run the suite on machines that take commands, in a cluster with a load balancer. `request` must have a name and a
/// token that nobody else uses, and ask for a new data disk. The machine in `request.like` stays as it is.
///
/// It launches a machine from `request`, and terminates it. When the data disks are network disks, it
/// launches a second one, with `-2` after the name and the token, to move the disk to. That disk is
/// then left over, because no `Cloud` can delete one.
pub async fn all(cloud: &dyn Cloud, cluster: &ClusterName, request: &LaunchRequest) {
    suite(cloud, cluster, request, true).await;
}

/// The same suite for a cluster that the provider knows no load balancer for. [`all`] would take
/// [`Traffic::NoLoadBalancer`] for a mistake, because an operation then destroys a node without another look.
pub async fn all_without_a_load_balancer(cloud: &dyn Cloud, cluster: &ClusterName, request: &LaunchRequest) {
    suite(cloud, cluster, request, false).await;
}

async fn suite(cloud: &dyn Cloud, cluster: &ClusterName, request: &LaunchRequest, balanced: bool) {
    topology_keeps_clusters_apart(cloud, cluster).await;
    a_node_that_can_be_copied_has_no_blockers(cloud, &request.like).await;
    launching_like_an_unknown_machine_fails(cloud, request).await;
    let node = launching_twice_gives_one_machine(cloud, cluster, request).await;
    let node = a_launched_machine_becomes_ready(cloud, &node).await;
    a_used_token_with_another_request_fails(cloud, &node, request).await;
    an_unknown_machine_is_an_error(cloud, &node).await;
    tags_are_added_to_the_others(cloud, &node).await;
    the_operation_tags_are_read_back(cloud, &node).await;
    if balanced {
        traffic_can_be_switched_twice(cloud, &node).await;
        a_detach_that_was_cut_short_can_be_finished_or_undone(cloud, &node).await;
    } else {
        without_a_load_balancer_there_is_nothing_to_switch(cloud, &node).await;
    }
    a_name_can_be_pointed_twice(cloud, &node).await;
    a_stale_permit_is_refused(cloud, &node).await;
    a_permit_for_another_cluster_is_refused(cloud, &node).await;
    if network_disks(&node).is_some() {
        attaching_the_disk_of_a_machine_makes_it_stay(cloud, &node).await;
        a_disk_can_move_to_another_machine(cloud, &node, request).await;
    } else {
        stopping_a_machine_with_a_local_disk_is_refused(cloud, &node).await;
    }
    terminate_takes_only_that_machine(cloud, &node, &request.like).await;
    the_token_of_a_terminated_machine_gives_no_other(cloud, &node, request).await;
}

/// What the suite really asks for.
fn marked(request: &LaunchRequest) -> LaunchRequest {
    let mut request = request.clone();
    request.tags.insert("keephouse-contract".into(), "launched".into());
    request
}

fn named<'a>(topology: &'a Topology, name: &str) -> impl Iterator<Item = &'a Node> {
    topology.live().filter(move |node| node.name == name)
}

async fn see(cloud: &dyn Cloud, cluster: &ClusterName) -> Topology {
    cloud.topology(cluster).await.unwrap_or_else(|e| panic!("topology of {cluster}: {e}"))
}

/// Read the topology until `found` is true of it.
async fn eventually(
    cloud: &dyn Cloud,
    cluster: &ClusterName,
    what: &str,
    found: impl Fn(&Topology) -> bool,
) -> Topology {
    let deadline = tokio::time::Instant::now() + SETTLE;
    loop {
        let topology = see(cloud, cluster).await;
        if found(&topology) {
            return topology;
        }
        assert!(tokio::time::Instant::now() < deadline, "{what}: not so after {SETTLE:?}: {topology:#?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

pub async fn topology_keeps_clusters_apart(cloud: &dyn Cloud, cluster: &ClusterName) {
    let topology = see(cloud, cluster).await;
    assert_eq!(topology.cluster, *cluster);
    assert!(topology.live().next().is_some(), "{cluster} has no nodes");
    let strangers: Vec<_> = topology.nodes.iter().filter(|n| n.cluster != *cluster).collect();
    assert!(strangers.is_empty(), "nodes of other clusters: {strangers:?}");
    if let Ok(other) = cloud.topology(&ClusterName::new("keephouse-no-such-cluster")).await {
        assert!(other.nodes.is_empty(), "nodes in a cluster that does not exist: {other:?}");
    }
}

pub async fn a_node_that_can_be_copied_has_no_blockers(cloud: &dyn Cloud, like: &NodeId) {
    let blockers = cloud.mirror_blockers(like).await.unwrap_or_else(|e| panic!("mirror_blockers: {e}"));
    assert!(blockers.is_empty(), "the suite launches a copy of {like}, but: {blockers:?}");
}

pub async fn launching_like_an_unknown_machine_fails(cloud: &dyn Cloud, request: &LaunchRequest) {
    let request = LaunchRequest {
        like: NodeId::new("i-keephouse-no-such-node"),
        idempotency_token: format!("{}-u", request.idempotency_token),
        ..request.clone()
    };
    fails_soon("launch like an unknown machine", cloud.launch(&request)).await;
}

/// Returns the new machine.
pub async fn launching_twice_gives_one_machine(
    cloud: &dyn Cloud,
    cluster: &ClusterName,
    request: &LaunchRequest,
) -> Node {
    let like = see(cloud, cluster).await.find(request.like.as_str()).cloned();
    let like = like.unwrap_or_else(|| panic!("{} is not in {cluster}", request.like));
    let request = marked(request);

    let first = cloud.launch(&request).await.unwrap_or_else(|e| panic!("launch: {e}"));
    let second = cloud.launch(&request).await.unwrap_or_else(|e| panic!("launch with the same token: {e}"));
    assert_eq!(first.id, second.id, "the same token gave two machines");
    assert_ne!(first.id, like.id, "launch returned the machine to copy");

    let count = |t: &Topology| named(t, &request.name).count();
    let topology = eventually(cloud, cluster, "the new machine is listed", |t| count(t) > 0).await;
    assert_eq!(count(&topology), 1, "more than one machine is named {}", request.name);
    let listed = topology.find(first.id.as_str()).unwrap_or_else(|| panic!("{} is not listed", first.id));
    assert_eq!(listed.cluster, *cluster);
    assert_eq!(listed.roles, like.roles, "roles are copied from the other machine");
    assert_eq!(listed.image, request.image.or(like.image), "the image of the request, or else of the other machine");
    for (key, value) in &request.tags {
        assert_eq!(listed.tags.get(key), Some(value), "tag {key} of the request");
    }
    if let Some(host) = request.tags.get(tags::HOST) {
        assert_eq!(listed.host, *host, "the host name comes from the tag {}", tags::HOST);
    }
    // AWS keeps the names that begin with `aws:` for itself, and an operation tag is about one machine.
    let apart = |key: &str| key == tags::NAME || key.starts_with("aws:") || key.starts_with(tags::OP_PREFIX);
    let own = |key: &str| apart(key) || request.tags.contains_key(key);
    // The value may differ: a provider may keep a note about each machine in a tag of its own.
    let lost: Vec<_> = like.tags.keys().filter(|key| !own(key) && !listed.tags.contains_key(*key)).collect();
    assert!(lost.is_empty(), "tags of the other machine that were not copied: {lost:?}");
    let marks =
        like.tags.iter().filter(|(key, _)| key.starts_with(tags::OP_PREFIX) && !request.tags.contains_key(*key));
    let taken: Vec<_> = marks.filter(|(key, value)| listed.tags.get(*key) == Some(*value)).collect();
    assert!(taken.is_empty(), "marks of an operation on the other machine that were copied: {taken:?}");
    first
}

/// `node` was launched from `request`. Whoever comes back with the same token and wants something else must hear of it,
/// because this machine is not what it asks for.
pub async fn a_used_token_with_another_request_fails(cloud: &dyn Cloud, node: &Node, request: &LaunchRequest) {
    let same = marked(request);
    let other_tags = LaunchRequest { tags: request.tags.clone(), ..same.clone() };
    for (what, other) in [
        ("user data", LaunchRequest { user_data: format!("{}# changed\n", same.user_data), ..same.clone() }),
        ("disks", LaunchRequest { new_data_disk: !same.new_data_disk, ..same.clone() }),
        ("tags", other_tags),
    ] {
        fails_soon(&format!("launch with a used token and other {what}"), cloud.launch(&other)).await;
    }
    let topology = see(cloud, &node.cluster).await;
    let ids: Vec<_> = named(&topology, &request.name).map(|n| &n.id).collect();
    assert_eq!(ids, [&node.id], "a launch that failed left a machine");
}

/// Returns the machine as `wait_ready` reports it.
pub async fn a_launched_machine_becomes_ready(cloud: &dyn Cloud, node: &Node) -> Node {
    let ready = cloud.wait_ready(&node.id, BOOT).await.unwrap_or_else(|e| panic!("wait_ready: {e}"));
    assert_eq!(ready.id, node.id);
    assert_eq!(ready.state, NodeState::Running);
    let again = cloud.wait_ready(&node.id, BOOT).await.unwrap_or_else(|e| panic!("wait_ready when ready: {e}"));
    assert_eq!(again.state, NodeState::Running);
    assert!(ready.address.is_some(), "a machine that runs has an address");
    let disks = ready.data_disks.as_ref().unwrap_or_else(|| panic!("the data disks of a new machine are known"));
    assert!(!disks.is_empty(), "a machine launched with `new_data_disk` lists its disk");
    // An operation formats a disk that is new and empty, and no other. `None` stops it, so that is always safe.
    for disk in disks {
        assert_ne!(disk.from_snapshot, Some(true), "a new data disk begins empty: {disk:?}");
        if let (Some(created), Some(launched)) = (disk.created_at, ready.launched_at) {
            let apart = created.duration_since(launched).unsigned_abs();
            assert!(apart <= BOOT, "a new data disk is as old as its machine, not {apart:?} apart: {disk:?}");
        }
    }
    ready
}

pub async fn an_unknown_machine_is_an_error(cloud: &dyn Cloud, node: &Node) {
    let (id, second) = (nobody(node).id, Duration::from_secs(1));
    fails_soon("wait_ready on an unknown machine", cloud.wait_ready(&id, second)).await;
    let tags = BTreeMap::from([("keephouse-contract".to_owned(), "x".to_owned())]);
    fails_soon("set_tags on an unknown machine", cloud.set_tags(&id, &tags)).await;
    fails_soon("attach_traffic on an unknown machine", cloud.attach_traffic(&id, second)).await;
    fails_soon("mirror_blockers of an unknown machine", cloud.mirror_blockers(&id)).await;
    fails_soon("stop an unknown machine", cloud.stop(&id, second)).await;
    fails_soon("attach_disk to an unknown machine", cloud.attach_disk(&id, "vol-0", second)).await;
    fails_soon("attach an unknown disk", cloud.attach_disk(&node.id, "vol-keephouse-none", second)).await;
    fails_soon("point_name at an unknown machine", cloud.point_name(&name_beside(node), &id)).await;
    a_machine_that_is_gone_has_no_traffic(cloud, &id).await;
}

/// An operation that is run again meets machines that it has terminated already.
async fn a_machine_that_is_gone_has_no_traffic(cloud: &dyn Cloud, id: &NodeId) {
    let is_gone = |what: &str, result: keephouse_core::Result<Traffic>| match result {
        Err(Error::NotFound(_)) => {}
        other => panic!("{what} a machine that is gone should be `NotFound`, not {other:?}"),
    };
    is_gone("`traffic` of", cloud.traffic(id).await);
    is_gone("`detach_traffic` on", cloud.detach_traffic(id, SETTLE).await.map(|()| Traffic::Out));
}

pub async fn tags_are_added_to_the_others(cloud: &dyn Cloud, node: &Node) {
    let set = |value: &str| BTreeMap::from([("keephouse-contract-2".to_owned(), value.to_owned())]);
    for value in ["first", "second, with = and ' in it"] {
        cloud.set_tags(&node.id, &set(value)).await.unwrap_or_else(|e| panic!("set_tags: {e}"));
        let topology = eventually(cloud, &node.cluster, "the tag is listed", |t| {
            let node = t.find(node.id.as_str());
            node.and_then(|n| n.tags.get("keephouse-contract-2")).is_some_and(|v| v == value)
        })
        .await;
        let tags = topology.find(node.id.as_str()).map(|n| n.tags.clone()).unwrap_or_default();
        let lost: Vec<_> = node.tags.iter().filter(|(k, v)| tags.get(*k) != Some(*v)).collect();
        assert!(lost.is_empty(), "set_tags changed or removed other tags: {lost:?}");
    }
}

/// The phase and the operation of a node are what its tags say. An empty tag says "none": no provider has a call that
/// deletes one.
pub async fn the_operation_tags_are_read_back(cloud: &dyn Cloud, node: &Node) {
    let op = Some("op-contract");
    for (tag, phase, operation) in [
        ("joining", Phase::Joining, op),
        ("retiring", Phase::Retiring, op),
        ("active", Phase::Active, op),
        ("", Phase::Active, None),
    ] {
        let set = [(tags::OP_PHASE, tag), (tags::OP_ID, operation.unwrap_or_default())];
        let set = set.map(|(k, v)| (k.to_owned(), v.to_owned())).into();
        cloud.set_tags(&node.id, &set).await.unwrap_or_else(|e| panic!("set_tags: {e}"));
        eventually(cloud, &node.cluster, &format!("the node is {phase:?} for the operation {operation:?}"), |t| {
            t.find(node.id.as_str()).is_some_and(|n| n.phase == phase && n.operation.as_deref() == operation)
        })
        .await;
    }
}

async fn traffic(cloud: &dyn Cloud, node: &Node) -> Traffic {
    cloud.traffic(&node.id).await.unwrap_or_else(|e| panic!("traffic: {e}"))
}

async fn attach(cloud: &dyn Cloud, node: &Node) {
    cloud.attach_traffic(&node.id, SETTLE).await.unwrap_or_else(|e| panic!("attach_traffic: {e}"));
}

async fn detach(cloud: &dyn Cloud, node: &Node) {
    cloud.detach_traffic(&node.id, SETTLE).await.unwrap_or_else(|e| panic!("detach_traffic: {e}"));
}

/// A run that crashed after the switch does it again. `node` is new, and gets no clients before it is attached.
pub async fn traffic_can_be_switched_twice(cloud: &dyn Cloud, node: &Node) {
    let new = traffic(cloud, node).await;
    assert_eq!(new, Traffic::Out, "a new machine. Without a load balancer, run `all_without_a_load_balancer`");
    for round in ["once", "twice"] {
        attach(cloud, node).await;
        assert_eq!(traffic(cloud, node).await, Traffic::Serving, "attached {round}");
    }
    for round in ["once", "twice"] {
        detach(cloud, node).await;
        assert_eq!(traffic(cloud, node).await, Traffic::Out, "detached {round}");
    }
}

/// The caller gave up while the last clients finished. The node takes no new ones by then. The next run waits for the
/// rest, or puts the node back. With slow clients this shows [`Traffic::Draining`]; without any, the detach may be over
/// at once.
pub async fn a_detach_that_was_cut_short_can_be_finished_or_undone(cloud: &dyn Cloud, node: &Node) {
    for back in [true, false] {
        attach(cloud, node).await;
        let cut = cloud.detach_traffic(&node.id, Duration::from_secs(1)).await;
        let seen = traffic(cloud, node).await;
        match cut {
            Ok(()) => assert_eq!(seen, Traffic::Out, "after a detach that was done in time"),
            Err(Error::Timeout { .. }) => {
                assert!(matches!(seen, Traffic::Draining | Traffic::Out), "after a detach that was not: {seen:?}");
            }
            Err(error) => panic!("a detach that runs out of time should be `Timeout`, not {error}"),
        }
        if back {
            attach(cloud, node).await;
            assert_eq!(traffic(cloud, node).await, Traffic::Serving, "attached while it was on its way out");
        } else {
            detach(cloud, node).await;
            assert_eq!(traffic(cloud, node).await, Traffic::Out, "detached for the second time");
        }
    }
}

/// `node` serves, and a client stays connected for longer than this takes, a minute or two. At the end it serves again.
/// Whoever looks while a detach waits must not take the node for one that has left.
pub async fn a_node_whose_clients_stay_is_draining(cloud: &dyn Cloud, node: &Node) {
    let began = Instant::now();
    let while_it_waits = async {
        loop {
            match traffic(cloud, node).await {
                Traffic::Serving if began.elapsed() < SETTLE => tokio::time::sleep(Duration::from_millis(200)).await,
                other => return other,
            }
        }
    };
    let (left, seen) = tokio::join!(cloud.detach_traffic(&node.id, Duration::from_secs(10)), while_it_waits);
    assert_eq!(seen, Traffic::Draining, "while the detach waits");
    assert!(matches!(left, Err(Error::Timeout { .. })), "a client holds up the detach, which gave {left:?}");
    // The provider may have cut the client off at the end.
    let seen = traffic(cloud, node).await;
    assert!(matches!(seen, Traffic::Draining | Traffic::Out), "after the detach: {seen:?}");
    attach(cloud, node).await;
    assert_eq!(traffic(cloud, node).await, Traffic::Serving, "attached while it was draining");
}

/// `node` is known to a load balancer, and new clients do not reach it through every one of them: it is unhealthy, or
/// not registered everywhere. At the end it is out of traffic.
pub async fn a_half_registered_node_is_neither_in_nor_out(cloud: &dyn Cloud, node: &Node) {
    match traffic(cloud, node).await {
        Traffic::Registered(why) => assert!(!why.trim().is_empty(), "`Registered` without a reason"),
        other => panic!("a node that new clients do not reach everywhere should be `Registered`, not {other:?}"),
    }
    // It may complete what is missing. It must not say so when it could not.
    let attached = cloud.attach_traffic(&node.id, SETTLE).await;
    let seen = traffic(cloud, node).await;
    assert_eq!(attached.is_ok(), seen.serves(), "attach_traffic gave {attached:?}, and `traffic` says {seen:?}");
    detach(cloud, node).await;
    assert_eq!(traffic(cloud, node).await, Traffic::Out, "a half registered node leaves like any other");
}

/// Both switches are success, so that operations work, and nobody claims that clients are gone or there.
pub async fn without_a_load_balancer_there_is_nothing_to_switch(cloud: &dyn Cloud, node: &Node) {
    assert_eq!(traffic(cloud, node).await, Traffic::NoLoadBalancer);
    attach(cloud, node).await;
    assert_eq!(traffic(cloud, node).await, Traffic::NoLoadBalancer, "attached");
    detach(cloud, node).await;
    assert_eq!(traffic(cloud, node).await, Traffic::NoLoadBalancer, "detached");
}

/// An unused host name in the same domain as the node's.
fn name_beside(node: &Node) -> String {
    let domain = node.host.split_once('.').map(|(_, domain)| format!(".{domain}")).unwrap_or_default();
    format!("{}-name{domain}", node.name)
}

pub async fn a_name_can_be_pointed_twice(cloud: &dyn Cloud, node: &Node) {
    let point = async || {
        let update = cloud.point_name(&name_beside(node), &node.id).await;
        update.unwrap_or_else(|e| panic!("point_name: {e}")) == NameUpdate::Updated
    };
    assert_eq!(point().await, point().await, "the provider manages a name or it does not");
}

/// The disks of a node, when all of them can move.
fn network_disks(node: &Node) -> Option<&[DataDisk]> {
    let disks = node.data_disks.as_deref()?;
    (!disks.is_empty() && disks.iter().all(|d| d.kind == DiskKind::Network)).then_some(disks)
}

/// Stopping such a machine erases the disk, so nothing may happen.
pub async fn stopping_a_machine_with_a_local_disk_is_refused(cloud: &dyn Cloud, node: &Node) {
    match cloud.stop(&node.id, BOOT).await {
        Err(Error::Refused(_)) => {}
        other => panic!("stopping a machine with a local or unknown data disk should be refused, not {other:?}"),
    }
    let after = cloud.wait_ready(&node.id, SETTLE).await.unwrap_or_else(|e| panic!("it was stopped anyway: {e}"));
    assert_eq!(after.data_disks, node.data_disks, "the disks after a refused stop");
}

/// The disk is attached already, and may still be set to go with its machine, as EC2 sets a disk that comes with a
/// launch. "Done already" is only half of it then.
pub async fn attaching_the_disk_of_a_machine_makes_it_stay(cloud: &dyn Cloud, node: &Node) {
    let disk = network_disks(node).and_then(<[_]>::first).unwrap_or_else(|| panic!("no network disk: {node:?}"));
    for round in ["once", "twice"] {
        let attached = cloud.attach_disk(&node.id, &disk.id, BOOT).await;
        attached.unwrap_or_else(|e| panic!("attach_disk {round} to the machine that has it: {e}"));
        eventually(cloud, &node.cluster, &format!("attached {round}, the disk outlives its machine"), |t| {
            let disks = t.find(node.id.as_str()).and_then(|n| n.data_disks.as_deref()).unwrap_or_default();
            disks.iter().any(|d| d.id == disk.id && !d.dies_with_node)
        })
        .await;
    }
}

/// Takes the first data disk of `node` to a new machine, with every step done twice, and terminates
/// the new machine.
pub async fn a_disk_can_move_to_another_machine(cloud: &dyn Cloud, node: &Node, request: &LaunchRequest) {
    let first = network_disks(node).and_then(<[_]>::first).unwrap_or_else(|| panic!("no network disk: {node:?}"));
    let disk = first.id.as_str();
    let request = LaunchRequest {
        name: format!("{}-2", request.name),
        idempotency_token: format!("{}-2", request.idempotency_token),
        new_data_disk: false,
        ..request.clone()
    };
    let other = cloud.launch(&request).await.unwrap_or_else(|e| panic!("launch without a data disk: {e}"));
    let other = cloud.wait_ready(&other.id, BOOT).await.unwrap_or_else(|e| panic!("wait_ready: {e}"));
    assert_eq!(other.data_disks, Some(vec![]), "a machine launched without a data disk");

    let holds = |topology: &Topology, id: &NodeId| -> Option<DataDisk> {
        let disks = topology.find(id.as_str())?.data_disks.as_ref()?;
        disks.iter().find(|d| d.id == disk).cloned()
    };
    fails_soon("detach a disk of a running machine", cloud.detach_disk(&node.id, disk, SETTLE)).await;
    for round in ["once", "twice"] {
        cloud.stop(&node.id, BOOT).await.unwrap_or_else(|e| panic!("stop {round}: {e}"));
    }
    let stopped = |t: &Topology| t.find(node.id.as_str()).is_some_and(|n| n.state == NodeState::Stopped);
    let topology = eventually(cloud, &node.cluster, "the machine is stopped", stopped).await;
    assert!(holds(&topology, &node.id).is_some(), "a network disk stays with its stopped machine");
    fails_soon("attach a disk that another machine has", cloud.attach_disk(&other.id, disk, SETTLE)).await;
    let topology = see(cloud, &node.cluster).await;
    assert!(holds(&topology, &node.id).is_some(), "a refused `attach_disk` took the disk away");

    for round in ["once", "twice"] {
        cloud.detach_disk(&node.id, disk, BOOT).await.unwrap_or_else(|e| panic!("detach_disk {round}: {e}"));
    }
    eventually(cloud, &node.cluster, "the disk is detached", |t| holds(t, &node.id).is_none()).await;
    for round in ["once", "twice"] {
        cloud.attach_disk(&other.id, disk, BOOT).await.unwrap_or_else(|e| panic!("attach_disk {round}: {e}"));
    }
    let moved = eventually(cloud, &node.cluster, "the disk is attached", |t| holds(t, &other.id).is_some()).await;
    assert!(holds(&moved, &node.id).is_none(), "one disk on two machines");
    assert!(holds(&moved, &other.id).is_some_and(|d| !d.dies_with_node), "the disk must outlive its new machine");
    let facts = |d: DataDisk| (d.created_at, d.from_snapshot);
    let (was, is) = (facts(first.clone()), holds(&moved, &other.id).map(facts));
    assert_eq!(is, Some(was), "a disk that moved is as old as before");
    // An operation that is run again must not take the disk from its new machine.
    cloud.detach_disk(&node.id, disk, BOOT).await.unwrap_or_else(|e| panic!("detach_disk when it has moved: {e}"));
    let still = eventually(cloud, &node.cluster, "the disk stays", |t| holds(t, &other.id).is_some()).await;
    assert_eq!(holds(&still, &other.id), holds(&moved, &other.id));

    cloud.terminate(permit(&other)).await.unwrap_or_else(|e| panic!("terminate {}: {e}", other.id));
}

pub async fn a_stale_permit_is_refused(cloud: &dyn Cloud, node: &Node) {
    refuses(cloud, node, stale_permit(node), "stale-observation").await;
}

/// The tag is read again right before the machine is destroyed.
pub async fn a_permit_for_another_cluster_is_refused(cloud: &dyn Cloud, node: &Node) {
    let elsewhere = Node { cluster: ClusterName::new("keephouse-no-such-cluster"), ..node.clone() };
    refuses(cloud, node, permit(&elsewhere), "wrong-cluster").await;
}

async fn refuses(cloud: &dyn Cloud, node: &Node, permit: RemovalPermit, rule: &str) {
    match cloud.terminate(permit).await {
        Err(Error::Refused(refusals)) if refusals.iter().any(|r| r.rule == rule) => {}
        other => panic!("terminate should be refused as `{rule}`, not {other:?}"),
    }
    let after = cloud.wait_ready(&node.id, SETTLE).await;
    assert!(after.is_ok(), "the machine is gone after a refused terminate: {after:?}");
}

pub async fn terminate_takes_only_that_machine(cloud: &dyn Cloud, node: &Node, other: &NodeId) {
    cloud.terminate(permit(node)).await.unwrap_or_else(|e| panic!("terminate: {e}"));
    let gone = |t: &Topology| t.find(node.id.as_str()).is_none_or(|n| n.state == NodeState::Terminated);
    let topology = eventually(cloud, &node.cluster, "the machine is terminated", gone).await;
    let other = topology.find(other.as_str());
    assert!(other.is_some_and(|n| n.state == NodeState::Running), "the other machine must stay: {other:?}");
    // A run that crashed after the first request sends it again.
    match cloud.terminate(permit(node)).await {
        Ok(()) | Err(Error::NotFound(_)) => {}
        Err(error) => panic!("terminate for the second time: {error}"),
    }
    a_machine_that_is_gone_has_no_traffic(cloud, &node.id).await;
}

/// `node` was launched from `request`, and was terminated a moment ago. A run that crashed in between launches it again.
/// It must learn what became of its machine: another one would have the same name and the same tags, and no operation
/// that takes care of it.
pub async fn the_token_of_a_terminated_machine_gives_no_other(cloud: &dyn Cloud, node: &Node, request: &LaunchRequest) {
    let again = cloud.launch(&marked(request)).await;
    let again = again.unwrap_or_else(|e| panic!("launch with the token of a terminated machine: {e}"));
    assert_eq!((&again.id, again.state), (&node.id, NodeState::Terminated), "the token of a terminated machine");
    let topology = see(cloud, &node.cluster).await;
    let live: Vec<_> = named(&topology, &request.name).collect();
    assert!(live.is_empty(), "the token of a terminated machine made another one: {live:?}");
}
