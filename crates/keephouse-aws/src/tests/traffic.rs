//! Target groups.

use std::time::Duration;

use keephouse_core::cloud::{Cloud as _, Traffic};
use keephouse_core::{Error, Node, NodeId, Result};
use keephouse_testkit::permit;

use super::{error, rules};
use crate::fake::{Call, Fake, Group, State, Target};

const LONG: Duration = Duration::from_secs(120);

/// A cluster whose node `ch-1a` gets traffic by its id and by its address, on two ports.
async fn busy() -> (Fake, Node) {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    let address = node.address.clone().expect("an address");
    let other = fake.id("ch-1b");
    {
        let mut state = fake.lock();
        for id in [node.id.as_str(), other.as_str()] {
            state.groups[0].has(id, "8123", "healthy");
            state.groups[0].has(id, "8443", "healthy");
        }
        state.groups[1].has(&address, "9000", "healthy");
        // Groups of others, enough for a third page.
        state.groups.push(Group::new("web", "instance", false));
        state.groups.push(Group { vpc: "vpc-2", ..Group::new("far", "ip", false) });
        state.groups[3].has(&address, "80", "healthy");
        state.groups.push(Group { port: "9440", ..Group::new("native-tls", "instance", true) });
        state.groups[4].has(node.id.as_str(), "9440", "healthy");
    }
    (fake, node)
}

/// What a new process sees: nothing is remembered from one call to the next.
async fn traffic(fake: &Fake, node: &NodeId) -> Traffic {
    fake.aws().traffic(node).await.unwrap()
}

/// Why the node does not serve, though it is registered.
async fn why(fake: &Fake, node: &NodeId) -> String {
    match traffic(fake, node).await {
        Traffic::Registered(why) => why,
        other => panic!("{other:?}"),
    }
}

fn left(fake: &Fake) -> Vec<usize> {
    fake.lock().groups.iter().map(|g| g.targets.len()).collect()
}

/// Every entry of every group, in no particular order.
fn targets(fake: &Fake) -> Vec<(&'static str, String, String, &'static str)> {
    let state = fake.lock();
    let of = |g: &Group| g.targets.iter().map(|t| (g.name, t.id.clone(), t.port.clone(), t.state)).collect::<Vec<_>>();
    let mut all: Vec<_> = state.groups.iter().flat_map(of).collect();
    all.sort();
    all
}

#[tokio::test(start_paused = true)]
async fn a_node_leaves_every_group_of_its_cluster_and_drains() {
    let (fake, node) = busy().await;
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Serving);
    fake.aws().detach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!(left(&fake), [2, 0, 0, 1, 0], "the other node stays, and so does the same address in another network");
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Out);
}

/// A restart takes the node out and puts it back.
#[tokio::test(start_paused = true)]
async fn a_node_comes_back_on_every_port_that_it_had() {
    let (fake, node) = busy().await;
    let before = targets(&fake);
    fake.aws().detach_traffic(&node.id, LONG).await.unwrap();
    assert_ne!(targets(&fake), before);
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!(targets(&fake), before);
    // Only what is missing is asked for.
    let sent = fake.changes().len();
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!(fake.changes().len(), sent);
    fake.lock().groups[0].targets.retain(|t| (&*t.id, &*t.port) != (node.id.as_str(), "8443"));
    assert_eq!(why(&fake, &node.id).await, "it is not in `http` with port 8443");
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!(targets(&fake), before);
    let last = fake.calls("RegisterTargets").pop().expect("a call").fields;
    assert_eq!(last.get("Targets.member.1.Port").map(String::as_str), Some("8443"));
    assert!(!last.contains_key("Targets.member.2.Port"), "{last:?}");
}

/// The ports to come back to are read from the other nodes, or else from the group.
#[tokio::test(start_paused = true)]
async fn a_node_does_not_leave_a_port_that_it_would_not_get_back() {
    for (others, port) in [(&["8123"][..], "8123"), (&["8123", "8443", "9009"], "8123, 8443, 9009"), (&[], "8123")] {
        let (fake, node) = busy().await;
        let other = fake.id("ch-1b");
        let third = fake
            .lock()
            .machine("ch-1c", &[("keephouse:shard", "1"), ("keephouse:replica", "c"), ("keephouse:keeper-id", "3")]);
        fake.lock().groups[0].targets.retain(|t| t.id != other.as_str());
        for port in others {
            fake.lock().groups[0].has(other.as_str(), port, "healthy");
        }
        // One that is on its way out is no example, and neither is what does not belong to the cluster.
        fake.lock().groups[0].has(&third, "8443", "draining");
        fake.lock().groups[0].has("i-0", "8443", "healthy");
        let result = fake.aws().detach_traffic(&node.id, LONG).await;
        let list =
            |ports: &str| ports.split(", ").map(|p| format!("{} port {p}", node.id)).collect::<Vec<_>>().join(", ");
        let text = format!("`http` as {}, and kh would put it back as {} ", list("8123, 8443"), list(port));
        assert!(result.as_ref().is_err_and(|e| e.to_string().contains(&text)), "{result:?}");
        assert_eq!(rules(result), ["odd-target"]);
        assert_eq!(fake.changes(), [""; 0]);
    }
}

/// A machine that is draining still serves its old connections.
#[tokio::test(start_paused = true)]
async fn draining_is_neither_in_nor_out() {
    let (fake, node) = busy().await;
    let result = fake.aws().detach_traffic(&node.id, Duration::from_secs(5)).await;
    assert!(matches!(&result, Err(Error::Timeout { what, .. }) if what.contains("draining")), "{result:?}");
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Draining);
    // Out again, by a second run that finds it draining.
    let sent = fake.changes().len();
    fake.aws().detach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Out);
    assert_eq!(fake.changes().len(), sent, "what is draining already is left alone");
}

/// Its old entry disappears by itself, so it needs a new one.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_still_draining_can_come_back() {
    let (fake, node) = busy().await;
    let before = targets(&fake);
    assert!(fake.aws().detach_traffic(&node.id, Duration::from_secs(5)).await.is_err());
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    tokio::time::sleep(LONG).await;
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Serving);
    assert_eq!(targets(&fake), before);
}

#[tokio::test(start_paused = true)]
async fn a_node_joins_every_group_of_its_cluster_and_becomes_healthy() {
    let (fake, _) = busy().await;
    let node = fake.node("ch-1b").await;
    fake.lock().groups[0].targets.retain(|t| t.id != node.id.as_str());
    let before = targets(&fake);
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    let new: Vec<_> = targets(&fake).into_iter().filter(|t| !before.contains(t)).collect();
    let (id, address) = (node.id.to_string(), node.address.expect("an address"));
    let mut wanted = vec![
        ("http", id.clone(), "8123".to_owned(), "healthy"),
        ("http", id.clone(), "8443".into(), "healthy"),
        ("native", address, "9000".into(), "healthy"),
        ("native-tls", id, "9440".into(), "healthy"),
    ];
    wanted.sort();
    assert_eq!(new, wanted, "on the ports of the others, by address in `native`, and in no group of somebody else");
}

#[tokio::test(start_paused = true)]
async fn a_node_that_does_not_become_healthy_is_an_error_with_the_reason() {
    let (fake, _) = busy().await;
    fake.lock().groups[1].check = "unhealthy";
    let node = fake.id("ch-1b");
    let text = error(fake.aws().attach_traffic(&node, LONG).await);
    assert!(text.contains("`native`") && text.contains("[503]"), "{text}");
    // A second run waits again, and does not register it once more.
    let sent = fake.changes().len();
    assert!(fake.aws().attach_traffic(&node, LONG).await.is_err());
    assert_eq!(fake.changes().len(), sent);
}

/// It already is registered then, so giving up would help nobody.
#[tokio::test(start_paused = true)]
async fn an_outage_of_the_health_checks_is_waited_out() {
    let (fake, _) = busy().await;
    let registered = |state: &State, _: &Call| state.calls.iter().any(|c| c.action == "RegisterTargets");
    fake.fail_when("DescribeTargetHealth", 20, "HealthUnavailable", registered);
    let node = fake.id("ch-1b");
    fake.aws().attach_traffic(&node, LONG).await.unwrap();
    fake.fail("DescribeTargetHealth", 1_000, "HealthUnavailable");
    let text = error(fake.aws().traffic(&node).await);
    assert!(text.contains("HealthUnavailable") && text.contains("target group `"), "{text}");
}

/// A change was cut off between two groups. The same call finishes it, and so does the opposite one.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_in_some_of_its_groups_can_go_either_way() {
    for (cut, next) in [("detach", "detach"), ("detach", "attach"), ("attach", "attach"), ("attach", "detach")] {
        let (fake, node) = busy().await;
        let before = targets(&fake);
        let go = async |way: &str| match way {
            "attach" => fake.aws().attach_traffic(&node.id, LONG).await,
            _ => fake.aws().detach_traffic(&node.id, LONG).await,
        };
        let action = if cut == "attach" { "RegisterTargets" } else { "DeregisterTargets" };
        if cut == "attach" {
            go("detach").await.unwrap();
        }
        fake.fail_when(action, 1, "AccessDenied", |_, call| call.fields["TargetGroupArn"].contains("/native/"));
        assert!(go(cut).await.is_err(), "{cut}");
        tokio::time::sleep(LONG).await;
        let missing = why(&fake, &node.id).await;
        let expected = if cut == "attach" { "`native` with port 9000" } else { "`http` with port 8123, 8443" };
        assert!(missing.starts_with(&format!("it is not in {expected}")), "{missing}");
        go(next).await.unwrap();
        if next == "attach" {
            assert_eq!(targets(&fake), before, "{cut}");
        } else {
            assert_eq!(traffic(&fake, &node.id).await, Traffic::Out, "{cut}");
        }
    }
}

/// A cluster with these entries for `ch-1a` in its groups `http` and `native`.
async fn seen_as(http: Option<&'static str>, native: Option<&'static str>) -> (Fake, NodeId) {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    let address = node.address.expect("an address");
    for (group, id, port, state) in [(0, node.id.as_str(), "8123", http), (1, &*address, "9000", native)] {
        if let Some(state) = state {
            fake.lock().groups[group].has(id, port, state);
        }
    }
    (fake, node.id)
}

/// To be registered is not to serve. A restart would go on to the next node otherwise.
#[tokio::test(start_paused = true)]
async fn a_node_serves_only_when_it_is_healthy_in_every_group() {
    let [healthy, unhealthy, initial, unused, draining] =
        ["healthy", "unhealthy", "initial", "unused", "draining"].map(Some);
    let is = |why: &str| Traffic::Registered(why.into());
    let bad = "in `http` it is unhealthy with port 8123: Health checks failed with these codes: [503]";
    let left = "in `native` it is draining with port 9000: Target deregistration is in progress";
    let absent = "it is not in `native` with port 9000";
    for (http, native, wanted) in [
        (healthy, healthy, Traffic::Serving),
        (None, None, Traffic::Out),
        (draining, draining, Traffic::Draining),
        (None, draining, Traffic::Draining),
        // It takes no new clients, and nobody took it out.
        (
            Some("unhealthy.draining"),
            Some("unhealthy.draining"),
            is("in `http` it is unhealthy.draining with port 8123: Health checks failed with these codes: [503]; \
                in `native` it is unhealthy.draining with port 9000: Health checks failed with these codes: [503]"),
        ),
        (healthy, None, is(absent)),
        (healthy, draining, is(left)),
        (unhealthy, healthy, is(bad)),
        (unhealthy, None, is(&format!("{bad}; {absent}"))),
        (healthy, initial, is("in `native` it is initial with port 9000: Initial health checks in progress")),
        (
            healthy,
            unused,
            is("in `native` it is unused with port 9000: Target is in an Availability Zone that is not enabled for \
                the load balancer"),
        ),
    ] {
        let (fake, node) = seen_as(http, native).await;
        assert_eq!(traffic(&fake, &node).await, wanted, "{http:?} and {native:?}");
    }
}

/// A zonal shift keeps clients away from targets that ELB goes on calling healthy. When ELB does not know whether there
/// is one, neither does `kh`.
#[tokio::test(start_paused = true)]
async fn a_healthy_target_that_is_held_back_does_not_serve() {
    for (state, reason) in [
        ("zonal_shift_active", "ZonalShiftActive"),
        ("zonal_shift_delegated_to_dns", "ZonalShiftDelegatedToDns"),
        ("unknown", "Unknown"),
        ("", "Unknown"),
    ] {
        let (fake, node) = seen_as(Some("healthy"), Some("healthy")).await;
        fake.lock().groups[1].targets[0].held_back = Some((state, reason));
        let why = why(&fake, &node).await;
        let state = if state.is_empty() { "in an unknown state" } else { state };
        assert_eq!(why, format!("in `native` it is {state} with port 9000: A test keeps clients away"));
        let result = fake.aws().attach_traffic(&node, LONG).await;
        assert!(matches!(&result, Err(Error::Timeout { what, .. }) if what.contains(state)), "{result:?}");
    }
}

/// Nobody checks the targets of such a group, so waiting for `healthy` would never end. The node still belongs in it,
/// for the day when it is used.
#[tokio::test(start_paused = true)]
async fn a_group_that_no_load_balancer_uses_does_not_count() {
    let (fake, _) = busy().await;
    fake.lock().groups[4].in_use = false;
    let node = fake.id("ch-1b");
    fake.aws().attach_traffic(&node, LONG).await.unwrap();
    assert_eq!(traffic(&fake, &node).await, Traffic::Serving);
    assert_eq!(left(&fake)[4], 2);
    for group in &mut fake.lock().groups {
        group.in_use = false;
    }
    assert_eq!(traffic(&fake, &node).await, Traffic::NoLoadBalancer);
    fake.aws().detach_traffic(&node, LONG).await.unwrap();
    tokio::time::sleep(LONG).await;
    fake.aws().topology(&keephouse_core::ClusterName::new(crate::fake::CLUSTER)).await.unwrap();
    assert_eq!(left(&fake), [2, 1, 0, 1, 1]);
}

/// Clients of such a cluster know the nodes by name. There is nothing to switch, and it is not said that there was.
#[tokio::test(start_paused = true)]
async fn a_cluster_without_a_target_group_has_nothing_to_switch() {
    let fake = Fake::with_cluster();
    // Behind an Application Load Balancer that is a target itself, there is another group with the nodes.
    let mut front = Group::new("front", "alb", true);
    front.has("arn:aws:elasticloadbalancing:eu-west-1:123456789012:loadbalancer/app/x/1", "80", "healthy");
    fake.lock().groups = vec![Group::new("web", "instance", false), front];
    let node = fake.id("ch-1a");
    fake.aws().detach_traffic(&node, LONG).await.unwrap();
    assert_eq!(traffic(&fake, &node).await, Traffic::NoLoadBalancer);
    fake.aws().attach_traffic(&node, LONG).await.unwrap();
    assert_eq!(traffic(&fake, &node).await, Traffic::NoLoadBalancer);
    assert_eq!(fake.changes(), [""; 0]);
}

/// Otherwise a node would be taken out, and its successor not be put in.
#[tokio::test(start_paused = true)]
async fn a_node_in_a_group_without_the_tag_is_refused() {
    let (fake, node) = busy().await;
    fake.lock().groups[2].has(node.id.as_str(), "80", "healthy");
    assert_eq!(rules(fake.aws().detach_traffic(&node.id, LONG).await), ["untagged-target-group"]);
    assert_eq!(rules(fake.aws().traffic(&node.id).await), ["untagged-target-group"]);
    assert_eq!(rules(fake.aws().terminate(permit(&node)).await), ["untagged-target-group"]);
    assert_eq!(fake.changes(), [""; 0]);
}

/// The new node is in no group. "No load balancer" would leave it without clients, and nobody would know.
#[tokio::test(start_paused = true)]
async fn a_group_without_the_tag_that_holds_another_node_is_refused_too() {
    let (fake, node) = busy().await;
    let new = fake.id("ch-1b");
    for group in &mut fake.lock().groups {
        group.tags.clear();
        group.targets.retain(|t| t.id != new.as_str());
    }
    let refused = |result: Result<()>| {
        let text = result.as_ref().expect_err("a refusal").to_string();
        assert!(text.contains(node.id.as_str()) && text.contains("`native`"), "{text}");
        assert!(rules(result).iter().all(|r| r == "untagged-target-group"));
    };
    refused(fake.aws().attach_traffic(&new, LONG).await);
    refused(fake.aws().traffic(&new).await.map(drop));
    assert_eq!(fake.changes(), [""; 0]);
    // A machine without ClickHouse, or a terminated one, says nothing about where clients come from.
    let tags = fake.lock().get("ch-1a").tags.clone();
    {
        let mut state = fake.lock();
        let keeper = &mut state.get("ch-1a").tags;
        keeper.insert("keephouse:roles".into(), "keeper".into());
        keeper.retain(|key, _| key != "keephouse:shard" && key != "keephouse:replica");
    }
    assert_eq!(traffic(&fake, &new).await, Traffic::NoLoadBalancer);
    fake.lock().get("ch-1a").tags = tags;
    refused(fake.aws().traffic(&new).await.map(drop));
    fake.lock().get("ch-1a").state = "terminated";
    assert_eq!(traffic(&fake, &new).await, Traffic::NoLoadBalancer);
}

/// Two nodes in different zones, and one tagged group of addresses that holds both.
async fn by_address(group: Group, addresses: [&str; 2], zones: [&str; 2]) -> (Fake, Node) {
    let fake = Fake::with_cluster();
    fake.lock().get("ch-1b").zone = "eu-west-1b";
    fake.lock().groups = vec![Group { port: "9000", ..group }];
    for (address, zone) in addresses.into_iter().zip(zones) {
        fake.lock().groups[0].has(address, "9000", "healthy");
        fake.lock().groups[0].targets.last_mut().expect("a target").zone = zone.into();
    }
    let node = fake.node("ch-1a").await;
    (fake, node)
}

/// Such as `10.0.0.3`.
fn address(fake: &Fake, name: &str) -> String {
    fake.lock().get(name).address.clone()
}

fn zones(fake: &Fake) -> Vec<(String, String)> {
    let mut all: Vec<_> = fake.lock().groups[0].targets.iter().map(|t| (t.id.clone(), t.zone.clone())).collect();
    all.sort();
    all
}

/// The load balancer reaches the nodes from another network. ELB does not find out the zone of such an address.
#[tokio::test(start_paused = true)]
async fn a_node_in_a_group_of_another_network_leaves_it_and_comes_back() {
    let names = Fake::with_cluster();
    let [a, b] = ["ch-1a", "ch-1b"].map(|name| address(&names, name));
    for zones_before in [["all", "all"], ["eu-west-1a", "eu-west-1b"]] {
        let shared = Group { vpc: "vpc-2", ..Group::new("shared", "ip", true) };
        let (fake, node) = by_address(shared, [&a, &b], zones_before).await;
        let before = zones(&fake);
        assert_eq!(traffic(&fake, &node.id).await, Traffic::Serving);
        fake.aws().detach_traffic(&node.id, LONG).await.unwrap();
        assert_eq!(targets(&fake), [("shared", b.clone(), "9000".into(), "healthy")]);
        assert_eq!(traffic(&fake, &node.id).await, Traffic::Out);
        fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
        assert_eq!(zones(&fake), before);
        fake.aws().terminate(permit(&node)).await.unwrap();
        tokio::time::sleep(LONG).await;
        fake.aws().topology(&node.cluster).await.unwrap();
        assert_eq!(left(&fake), [1], "its address will belong to another machine one day");
    }
    // Without an example.
    let shared = Group { vpc: "vpc-2", ..Group::new("shared", "ip", true) };
    let (fake, node) = by_address(shared, [&a, "10.9.9.9"], ["all", "all"]).await;
    fake.aws().detach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Out, "this is not a cluster without a load balancer");
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    assert!(zones(&fake).contains(&(a, "all".into())), "{:?}", zones(&fake));
}

#[tokio::test(start_paused = true)]
async fn a_node_is_found_by_its_ipv6_address() {
    let names = Fake::with_cluster();
    let six = Group { family: "ipv6", ..Group::new("six", "ip", true) };
    let (fake, node) = by_address(six, ["fd00::3", "fd00::6"], ["eu-west-1a", "eu-west-1b"]).await;
    // Another way to write the same address.
    for (name, address) in [("ch-1a", "fd00:0::3"), ("ch-1b", "fd00::6")] {
        fake.lock().get(name).more_addresses = vec![address];
    }
    let before = zones(&fake);
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Serving);
    fake.aws().detach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!((left(&fake), traffic(&fake, &node.id).await), (vec![1], Traffic::Out));
    fake.lock().get("ch-1a").more_addresses = vec!["fd00::3"];
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    assert_eq!(zones(&fake), before);
    // A machine without such an address cannot be in this group, and that is no reason to call it out of traffic.
    fake.lock().get("ch-1a").more_addresses.clear();
    let mut native = Group::new("native", "ip", true);
    native.has(&address(&names, "ch-1a"), "8123", "healthy");
    fake.lock().groups.push(native);
    assert_eq!(why(&fake, &node.id).await, "it has no address that `six` could have");
    let result = fake.aws().attach_traffic(&node.id, LONG).await;
    assert!(matches!(&result, Err(Error::Timeout { what, .. }) if what.contains("no address")), "{result:?}");
}

/// Clients reach it there, but it would come back under its first address.
#[tokio::test(start_paused = true)]
async fn a_node_in_a_group_under_its_second_address_is_not_moved() {
    let names = Fake::with_cluster();
    let b = address(&names, "ch-1b");
    let own = Group::new("own", "ip", true);
    let (fake, node) = by_address(own, ["10.0.0.77", &b], ["eu-west-1a", "eu-west-1b"]).await;
    fake.lock().get("ch-1a").more_addresses = vec!["10.0.0.77"];
    assert_eq!(traffic(&fake, &node.id).await, Traffic::Serving);
    let result = fake.aws().detach_traffic(&node.id, LONG).await;
    let text = result.as_ref().expect_err("a refusal").to_string();
    let main = node.address.clone().expect("an address");
    assert!(text.contains(&format!("as 10.0.0.77 port 9000, and kh would put it back as {main} port 9000 ")), "{text}");
    assert_eq!(rules(result), ["odd-target"]);
    // To put it in changes nothing, because it is in.
    fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
    // Without the tag, nobody would know that it was there.
    let tags = std::mem::take(&mut fake.lock().groups[0].tags);
    assert_eq!(rules(fake.aws().traffic(&node.id).await), ["untagged-target-group"]);
    assert_eq!(fake.changes(), [""; 0]);
    fake.lock().groups[0].tags = tags;
    fake.aws().terminate(permit(&node)).await.unwrap();
    tokio::time::sleep(LONG).await;
    fake.aws().topology(&node.cluster).await.unwrap();
    assert_eq!(left(&fake), [1]);
}

/// With balancing across zones turned off, this decides which clients reach the node.
#[tokio::test(start_paused = true)]
async fn a_node_comes_back_for_the_clients_of_the_same_zones() {
    let names = Fake::with_cluster();
    let [a, b] = ["ch-1a", "ch-1b"].map(|name| address(&names, name));
    for (own, other) in [("all", "all"), ("eu-west-1a", "eu-west-1b"), ("eu-west-1c", "eu-west-1c"), ("", "")] {
        let (fake, node) = by_address(Group::new("own", "ip", true), [&a, &b], [own, other]).await;
        fake.aws().detach_traffic(&node.id, LONG).await.unwrap();
        fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
        // ELB may leave out a zone that it found by itself.
        let zone = if own.is_empty() { "eu-west-1a" } else { own };
        assert!(zones(&fake).contains(&(a.clone(), zone.into())), "{own} {other}: {:?}", zones(&fake));
        let sent = fake.calls("RegisterTargets")[0].fields.get("Targets.member.1.AvailabilityZone").cloned();
        assert_eq!(sent.is_some(), own == other && !own.is_empty(), "{own}: {sent:?}");
    }
    for (own, other, others) in [("all", "eu-west-1b", &*b), ("eu-west-1a", "all", &b), ("all", "all", "10.9.9.9")] {
        let (fake, node) = by_address(Group::new("own", "ip", true), [&a, others], [own, other]).await;
        assert_eq!(rules(fake.aws().detach_traffic(&node.id, LONG).await), ["odd-target"], "{own} {other}");
        assert_eq!(fake.changes(), [""; 0]);
    }
    // One example that says `all` is enough, whatever order ELB lists them in.
    for order in [["eu-west-1b", "all"], ["all", "eu-west-1b"]] {
        let (fake, node) = by_address(Group::new("own", "ip", true), [&b, "10.0.0.88"], order).await;
        fake.lock().get("ch-1b").more_addresses = vec!["10.0.0.88"];
        fake.aws().attach_traffic(&node.id, LONG).await.unwrap();
        assert!(zones(&fake).contains(&(a.clone(), "all".into())), "{order:?}: {:?}", zones(&fake));
    }
}

#[tokio::test(start_paused = true)]
async fn a_terminated_machine_is_not_found() {
    let (fake, node) = busy().await;
    fake.lock().get("ch-1a").state = "terminated";
    for result in [
        fake.aws().detach_traffic(&node.id, LONG).await,
        fake.aws().attach_traffic(&node.id, LONG).await,
        fake.aws().traffic(&node.id).await.map(drop),
    ] {
        assert!(matches!(result, Err(Error::NotFound(_))), "{result:?}");
    }
}

/// An unhealthy node gets no traffic, so nobody takes it out before it is terminated. Its address will
/// belong to another machine one day.
#[tokio::test(start_paused = true)]
async fn a_terminated_machine_does_not_stay_in_its_groups() {
    let doomed = async || {
        let (fake, node) = busy().await;
        let other = fake.id("ch-1b");
        let own = |t: &&mut Target| t.id != other.as_str();
        fake.lock().groups.iter_mut().flat_map(|g| &mut g.targets).filter(own).for_each(|t| t.state = "unhealthy");
        (fake, node)
    };
    let (fake, node) = doomed().await;
    fake.aws().terminate(permit(&node)).await.unwrap();
    assert_eq!(fake.changes()[0], "TerminateInstances", "nothing comes between the permit and the termination");
    tokio::time::sleep(LONG).await;
    fake.aws().topology(&node.cluster).await.unwrap();
    assert_eq!(left(&fake), [2, 0, 0, 1, 0]);

    let (fake, node) = doomed().await;
    fake.fail("DeregisterTargets", 1, "AccessDenied");
    let text = error(fake.aws().terminate(permit(&node)).await);
    assert!(text.contains("`http`") && text.contains("is terminated") && text.contains("by hand"), "{text}");

    let (fake, node) = doomed().await;
    fake.fail("TerminateInstances", 1, "UnauthorizedOperation");
    assert!(fake.aws().terminate(permit(&node)).await.is_err());
    assert_eq!(fake.changes(), ["TerminateInstances"], "a machine that lives keeps its entries");
}
