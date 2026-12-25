//! Client traffic through load balancer target groups.
//!
//! The groups of a cluster are the ones with its `keephouse:cluster` tag. When one of its servers sits in any
//! other group, everything stops: `kh` could take a node out there, but would not know to put its successor in.
//! For the same reason all nodes in a group need the same ports there, and the same setting for zones.
//!
//! A group of addresses can be in another network (VPC) than the machine, and can hold any address of it.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::time::Duration;

use aws_sdk_ec2::types::Instance;
use aws_sdk_elasticloadbalancingv2::types::{
    AdministrativeOverride, TargetAdministrativeOverrideStateEnum, TargetDescription, TargetGroupIpAddressTypeEnum,
    TargetHealthDescription, TargetHealthStateEnum, TargetTypeEnum,
};
use futures_util::stream::{StreamExt as _, TryStreamExt as _, iter};
use keephouse_core::cloud::Traffic;
use keephouse_core::identity::Identity;
use keephouse_core::{Error, NodeId, NodeState, Refusal, Result, Role, tags};

use crate::Aws;
use crate::client::{failed, no_machine};
use crate::machine::{state, tags_of};
use crate::wait::{Wait, passing};

/// The part of the load balancer that a target gets its clients from: a zone, or `all`. `None` is the zone where the
/// machine is.
type Zone = Option<String>;

pub(crate) struct Group {
    arn: String,
    name: String,
    /// Whether a load balancer sends clients here. Without one, nobody checks the health of its targets.
    in_use: bool,
    /// Whether it belongs to another network than the machine.
    foreign: bool,
    /// How `kh` calls the machine here: by its id, or by its main address. `None` when it has no such address.
    target: Option<String>,
    /// The ports that a node of this cluster has here: those of the other servers, or else the group's own.
    ports: BTreeMap<Option<i32>, Zone>,
    /// The entries of the machine. There is one for each port it is registered with.
    entries: Vec<TargetHealthDescription>,
}

impl Group {
    /// Why new clients do not reach the machine through this group on every port.
    fn missing(&self) -> Option<String> {
        if self.target.is_none() && self.entries.is_empty() {
            return Some(format!("it has no address that `{}` could have", self.name));
        }
        let absent: Vec<_> = self.absent().map(|(port, _)| *port).collect();
        // An old port that it is leaving is no loss when it has all that it should have.
        let bad = self.entries.iter().find(|e| !serves(e) && !(absent.is_empty() && drains(e)));
        match bad {
            Some(entry) => Some(format!("in `{}` it is {}", self.name, describe(entry))),
            None if absent.is_empty() => None,
            None => {
                let absent: Vec<_> = absent.into_iter().map(number).collect();
                Some(format!("it is not in `{}` with port {}", self.name, absent.join(", ")))
            }
        }
    }

    /// The ports where the machine neither gets nor awaits clients.
    fn absent(&self) -> impl Iterator<Item = (&Option<i32>, &Zone)> {
        self.ports.iter().filter(|(p, _)| !staying(&self.entries).any(|e| port(e) == **p))
    }
}

/// The entries that are not leaving.
fn staying(entries: &[TargetHealthDescription]) -> impl Iterator<Item = &TargetHealthDescription> {
    entries.iter().filter(|e| !drains(e))
}

fn port(entry: &TargetHealthDescription) -> Option<i32> {
    entry.target().and_then(TargetDescription::port)
}

fn number(port: Option<i32>) -> String {
    port.map_or("?".into(), |p| p.to_string())
}

/// One of [`names`].
fn target_name(entry: &TargetHealthDescription) -> String {
    plain(entry.target().and_then(TargetDescription::id).unwrap_or_default())
}

fn target_zone(entry: &TargetHealthDescription, machine: &Instance) -> Zone {
    let zone = entry.target().and_then(TargetDescription::availability_zone);
    zone.filter(|zone| Some(*zone) != own_zone(machine)).map(Into::into)
}

/// How a target is registered.
fn describe_target(name: &str, port: Option<i32>, zone: &Zone) -> String {
    let zone = zone.as_ref().map(|zone| format!(" (zone {zone})")).unwrap_or_default();
    format!("{name} port {}{zone}", number(port))
}

fn own_zone(machine: &Instance) -> Option<&str> {
    machine.placement().and_then(|p| p.availability_zone())
}

/// There are several ways to write the same IPv6 address.
fn plain(name: &str) -> String {
    name.parse::<IpAddr>().map_or_else(|_| name.to_owned(), |address| address.to_string())
}

/// Everything that a target group can call this machine: its id, and each of its addresses.
fn names(machine: &Instance) -> BTreeSet<String> {
    let cards = machine.network_interfaces();
    let v4 = cards.iter().flat_map(|c| c.private_ip_addresses()).filter_map(|a| a.private_ip_address());
    let v6 = cards.iter().flat_map(|c| c.ipv6_addresses()).filter_map(|a| a.ipv6_address());
    let main = [machine.instance_id(), machine.private_ip_address(), machine.ipv6_address()];
    main.into_iter().flatten().chain(v4).chain(v6).map(plain).collect()
}

fn health(entry: &TargetHealthDescription) -> Option<&TargetHealthStateEnum> {
    entry.target_health().and_then(|h| h.state())
}

fn drains(entry: &TargetHealthDescription) -> bool {
    health(entry) == Some(&TargetHealthStateEnum::Draining)
}

/// Such as a zonal shift. It keeps new clients away from a target that goes on being `healthy`.
fn overridden(entry: &TargetHealthDescription) -> Option<&AdministrativeOverride> {
    entry.administrative_override().filter(|o| o.state() != Some(&TargetAdministrativeOverrideStateEnum::NoOverride))
}

fn serves(entry: &TargetHealthDescription) -> bool {
    health(entry) == Some(&TargetHealthStateEnum::Healthy) && overridden(entry).is_none()
}

fn describe(entry: &TargetHealthDescription) -> String {
    let (state, why) = match (health(entry), overridden(entry)) {
        (Some(TargetHealthStateEnum::Healthy), Some(o)) => (o.state().map(|s| s.as_str()), o.description()),
        (state, _) => (
            state.map(TargetHealthStateEnum::as_str),
            entry.target_health().and_then(|h| h.description().or(h.reason().map(|r| r.as_str()))),
        ),
    };
    let why = why.map(|why| format!(": {why}")).unwrap_or_default();
    format!("{} with port {}{why}", state.unwrap_or("in an unknown state"), number(port(entry)))
}

fn judge(groups: &[Group]) -> Traffic {
    let groups: Vec<_> = groups.iter().filter(|g| g.in_use).collect();
    if groups.is_empty() {
        return Traffic::NoLoadBalancer;
    }
    if groups.iter().all(|g| g.entries.is_empty()) {
        return Traffic::Out;
    }
    if groups.iter().flat_map(|g| &g.entries).all(drains) {
        return Traffic::Draining;
    }
    let missing: Vec<_> = groups.into_iter().filter_map(Group::missing).collect();
    if missing.is_empty() { Traffic::Serving } else { Traffic::Registered(missing.join("; ")) }
}

impl Aws {
    pub(crate) async fn read_traffic(&self, id: &NodeId) -> Result<Traffic> {
        Ok(judge(&self.groups_of(id).await?.1))
    }

    /// The machine, and the target groups of its cluster.
    async fn groups_of(&self, id: &NodeId) -> Result<(Instance, Vec<Group>)> {
        let instance = self.instance(id).await?;
        if state(&instance) == Some(NodeState::Terminated) {
            return Err(no_machine(id));
        }
        let cluster = tags_of(instance.tags()).remove(tags::CLUSTER).unwrap_or_default();
        let mut servers = self.instances_of(&cluster).await?;
        servers.retain(|i| {
            let is_server = Identity::read(&tags_of(i.tags())).is_ok_and(|i| i.roles.contains(&Role::Server));
            is_server && i.instance_id() != Some(id.as_str()) && state(i) != Some(NodeState::Terminated)
        });
        let groups = self.target_groups(&instance, &servers).await?;
        Ok((instance, groups))
    }

    /// The target groups of the machine's cluster. Refuses when the machine or one of `servers`, which are others of
    /// the same cluster, is in another group.
    pub(crate) async fn target_groups(&self, machine: &Instance, servers: &[Instance]) -> Result<Vec<Group>> {
        let id = machine.instance_id().unwrap_or_default();
        let cluster = tags_of(machine.tags()).remove(tags::CLUSTER).unwrap_or_default();
        let mut groups = Vec::new();
        let mut found = self.elb.describe_target_groups().page_size(400).into_paginator().items().send();
        while let Some(group) = found.next().await {
            let group = group.map_err(|e| failed("DescribeTargetGroups", &e))?;
            let foreign = group.vpc_id() != machine.vpc_id();
            let target = match group.target_type() {
                // ELB takes instances of its own network only.
                Some(TargetTypeEnum::Instance) if !foreign => machine.instance_id(),
                Some(TargetTypeEnum::Ip) => match group.ip_address_type() {
                    Some(TargetGroupIpAddressTypeEnum::Ipv6) => machine.ipv6_address(),
                    _ => machine.private_ip_address(),
                },
                _ => continue,
            };
            let target = target.map(plain);
            let Some(arn) = group.target_group_arn.clone() else { continue };
            let in_use = !group.load_balancer_arns().is_empty();
            let name = group.target_group_name.unwrap_or_else(|| arn.clone());
            // For a foreign address, ELB has to be told a zone.
            let ports = [(group.port, foreign.then(|| "all".to_owned()))].into();
            groups.push(Group { arn, name, in_use, foreign, target, ports, entries: vec![] });
        }
        let mut ours = BTreeSet::new();
        for some in groups.chunks(20) {
            let arns = some.iter().map(|g| g.arn.clone()).collect();
            let request = self.elb.describe_tags().set_resource_arns(Some(arns));
            let answer = request.send().await.map_err(|e| failed("DescribeTags of the target groups", &e))?;
            for group in answer.tag_descriptions() {
                let mut tags = group.tags().iter();
                if tags.any(|t| t.key() == Some(tags::CLUSTER) && t.value() == Some(&cluster)) {
                    ours.extend(group.resource_arn().map(str::to_owned));
                }
            }
        }
        // The same address in another network may be another machine. Only the tag says that it is not.
        groups.retain(|group| !group.foreign || ours.contains(&group.arn));
        let targets = self.targets(&groups).await?;
        let own_names = names(machine);
        let servers: BTreeMap<_, _> = servers.iter().flat_map(|s| names(s).into_iter().map(move |n| (n, s))).collect();
        let mut kept = Vec::new();
        let mut no = Vec::new();
        for (mut group, targets) in groups.into_iter().zip(targets) {
            let (own, others): (Vec<_>, Vec<_>) =
                targets.into_iter().partition(|t| own_names.contains(&target_name(t)));
            if ours.contains(&group.arn) {
                let example = |t| Some((port(t), target_zone(t, servers.get(&target_name(t))?)));
                // In order, so that a zone counts more than none.
                let examples: BTreeSet<_> = staying(&others).filter_map(example).collect();
                if !examples.is_empty() {
                    group.ports = examples.into_iter().collect();
                }
                group.entries = own;
                kept.push(group);
                continue;
            }
            let other = others.iter().find_map(|t| servers.get(&target_name(t))?.instance_id());
            if let Some(inside) = own.first().map(|_| id).or(other) {
                let why =
                    format!("machine {inside} is in target group `{}`, which has no tag for its cluster", group.name);
                no.push(Refusal::new("untagged-target-group", why).with_fix(format!(
                    "Add the tag {} = {cluster} to the target group, or take the machine out of it",
                    tags::CLUSTER
                )));
            }
        }
        if no.is_empty() { Ok(kept) } else { Err(Error::Refused(no)) }
    }

    /// All targets of each group.
    async fn targets(&self, groups: &[Group]) -> Result<Vec<Vec<TargetHealthDescription>>> {
        let ask = async |group: &Group| {
            // Asked for one target without its port, ELB leaves out entries with another port.
            let answer = self.elb.describe_target_health().target_group_arn(&group.arn).send().await;
            let call = || format!("DescribeTargetHealth of target group `{}`", group.name);
            Ok(answer.map_err(|e| failed(call(), &e))?.target_health_descriptions.unwrap_or_default())
        };
        // One after the other would take long in an account with many target groups.
        iter(groups.iter().map(ask).collect::<Vec<_>>()).buffered(8).try_collect().await
    }

    pub(crate) async fn take_out_of_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        let (machine, mut groups) = self.groups_of(id).await?;
        let odd = groups.iter().filter_map(|group| {
            let now = staying(&group.entries);
            let now = now.map(|e| describe_target(&target_name(e), port(e), &target_zone(e, &machine)));
            let now: BTreeSet<_> = now.collect();
            let name = group.target.as_deref().unwrap_or("?");
            let later = group.ports.iter().map(|(port, zone)| describe_target(name, *port, zone)).collect();
            (!now.is_empty() && now != later).then(|| {
                let list = |all: BTreeSet<String>| all.into_iter().collect::<Vec<_>>().join(", ");
                let why = format!(
                    "machine {id} is in target group `{}` as {}, and kh would put it back as {}",
                    group.name,
                    list(now),
                    list(later)
                );
                Refusal::new("odd-target", why).with_fix(
                    "Register all nodes of this group in the same way: by their first private address, and with the \
                     same ports and zones. Register a single node as kh would, with one target group for each port, \
                     which has that port as its own",
                )
            })
        });
        let odd: Vec<_> = odd.collect();
        if !odd.is_empty() {
            return Err(Error::Refused(odd));
        }
        self.deregister(id, &groups).await?;
        self.watch_traffic(&machine, &mut groups, "to leave", timeout, Traffic::left).await
    }

    /// Take the machine out of the groups that it is in.
    pub(crate) async fn deregister(&self, id: &NodeId, groups: &[Group]) -> Result<()> {
        for group in groups {
            let targets: Vec<_> = staying(&group.entries).filter_map(|e| e.target().cloned()).collect();
            if targets.is_empty() {
                continue;
            }
            let request = self.elb.deregister_targets().target_group_arn(&group.arn).set_targets(Some(targets));
            let call = format!("DeregisterTargets {id} from target group `{}`", group.name);
            request.send().await.map_err(|e| failed(call, &e))?;
        }
        Ok(())
    }

    pub(crate) async fn put_into_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        let (machine, mut groups) = self.groups_of(id).await?;
        for group in &groups {
            let Some(name) = &group.target else { continue };
            let own_zone = own_zone(&machine).filter(|_| group.foreign);
            let target = |(port, zone): (&Option<i32>, &Zone)| {
                let zone = zone.as_deref().or(own_zone).map(Into::into);
                TargetDescription::builder().id(name).set_port(*port).set_availability_zone(zone).build()
            };
            let targets: Vec<_> = group.absent().map(target).collect();
            if targets.is_empty() {
                continue;
            }
            let request = self.elb.register_targets().target_group_arn(&group.arn).set_targets(Some(targets));
            let call = format!("RegisterTargets {id} in target group `{}`", group.name);
            request.send().await.map_err(|e| failed(call, &e))?;
        }
        self.watch_traffic(&machine, &mut groups, "to be healthy in", timeout, Traffic::joined).await
    }

    async fn watch_traffic(
        &self,
        machine: &Instance,
        groups: &mut [Group],
        what: &str,
        timeout: Duration,
        done: fn(&Traffic) -> bool,
    ) -> Result<()> {
        let id = machine.instance_id().unwrap_or_default();
        let names = names(machine);
        let mut wait = Wait::new(format!("machine {id} {what} its target groups"), timeout);
        loop {
            let seen = match self.targets(groups).await {
                Ok(targets) => {
                    for (group, mut targets) in groups.iter_mut().zip(targets) {
                        targets.retain(|t| names.contains(&target_name(t)));
                        group.entries = targets;
                    }
                    match judge(groups) {
                        traffic if done(&traffic) => return Ok(()),
                        Traffic::Registered(why) => why,
                        Traffic::Draining => "it is draining".into(),
                        Traffic::Serving => "it is healthy in all of them".into(),
                        Traffic::Out | Traffic::NoLoadBalancer => "it is in none of them".into(),
                    }
                }
                Err(error) => passing(error)?,
            };
            wait.again(seen).await?;
        }
    }
}
