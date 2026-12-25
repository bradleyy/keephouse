//! Load balancers, DNS and secrets.

use serde_json::json;
use tokio::time::Instant;

use super::ec2::{VPC, ZONE};
use super::{Answer, CLUSTER, Call, Fields, State, after, bad, page, xml, xml_list, xml_tags};

/// A target group.
#[derive(Clone, Debug)]
pub struct Group {
    pub name: &'static str,
    /// `instance` or `ip`.
    pub kind: &'static str,
    /// `ipv4` or `ipv6`.
    pub family: &'static str,
    pub vpc: &'static str,
    /// Where a target goes that is registered without a port.
    pub port: &'static str,
    pub tags: Fields,
    /// Id or address, port, state, and what the state becomes and when. `None` as the state removes it.
    pub targets: Vec<Target>,
    /// What a new target becomes after the first checks.
    pub check: &'static str,
    /// Whether a load balancer sends clients here. Without one, all targets are `unused`.
    pub in_use: bool,
}

#[derive(Clone, Debug)]
pub struct Target {
    pub id: String,
    pub port: String,
    /// The zone whose clients come here, or `all`. Empty where targets are called by their id.
    pub zone: String,
    pub state: &'static str,
    /// State and reason of something other than its health that keeps clients away. An empty state is left out of the answer.
    pub held_back: Option<(&'static str, &'static str)>,
    /// In this order.
    pub next: Vec<(Instant, Option<&'static str>)>,
}

/// The state of a new target that ELB does not list yet.
const HIDDEN: &str = "hidden";

impl Group {
    pub fn new(name: &'static str, kind: &'static str, ours: bool) -> Self {
        let tags = if ours { [("keephouse:cluster".to_owned(), CLUSTER.to_owned())].into() } else { Fields::new() };
        Self {
            name,
            kind,
            family: "ipv4",
            vpc: VPC,
            port: "8123",
            tags,
            targets: vec![],
            check: "healthy",
            in_use: true,
        }
    }

    pub fn has(&mut self, id: &str, port: &str, state: &'static str) {
        let zone = if self.kind == "ip" { ZONE.into() } else { String::new() };
        self.targets.push(Target { id: id.into(), port: port.into(), zone, state, held_back: None, next: vec![] });
    }

    fn describe(&self, target: &Target) -> String {
        let state = if self.in_use || target.state == "draining" { target.state } else { "unused" };
        let (reason, why) = match state {
            "healthy" => ("", ""),
            "initial" => ("Elb.InitialHealthChecking", "Initial health checks in progress"),
            "draining" => ("Target.DeregistrationInProgress", "Target deregistration is in progress"),
            "unhealthy" | "unhealthy.draining" => {
                ("Target.ResponseCodeMismatch", "Health checks failed with these codes: [503]")
            }
            "unused" if self.in_use => {
                ("Target.NotInUse", "Target is in an Availability Zone that is not enabled for the load balancer")
            }
            "unused" => ("Target.NotInUse", "Target group is not configured to receive traffic from the load balancer"),
            other => panic!("ELB has no state {other}"),
        };
        let why = if reason.is_empty() { String::new() } else { xml("Reason", reason) + &xml("Description", why) };
        let (is_held_back, reason, note) = match target.held_back {
            Some((state, reason)) => (state, reason, "A test keeps clients away"),
            None => ("no_override", "NoOverride", "No override is currently active on target"),
        };
        let reason = xml("Reason", format!("AdministrativeOverride.{reason}")) + &xml("Description", note);
        let is_held_back = if is_held_back.is_empty() { String::new() } else { xml("State", is_held_back) };
        let zone = if target.zone.is_empty() { String::new() } else { xml("AvailabilityZone", &target.zone) };
        xml("Target", xml("Id", &target.id) + &xml("Port", &target.port) + &zone)
            + &xml("HealthCheckPort", &target.port)
            + &xml("TargetHealth", xml("State", state) + &why)
            + &xml("AdministrativeOverride", is_held_back + &reason)
    }
}

fn arn(name: &str) -> String {
    format!("arn:aws:elasticloadbalancing:eu-west-1:123456789012:targetgroup/{name}/1")
}

impl State {
    pub(super) fn traffic_passes_time(&mut self, now: Instant) {
        for group in &mut self.groups {
            for target in &mut group.targets {
                while target.next.first().is_some_and(|(at, _)| *at <= now) {
                    target.state = target.next.remove(0).1.unwrap_or("gone");
                }
            }
            group.targets.retain(|t| t.state != "gone");
        }
    }

    pub(super) fn elb(&mut self, call: &Call) -> Answer {
        let good = |inner: String| {
            Answer::Good(xml(&format!("{}Response", call.action), xml(&format!("{}Result", call.action), inner)))
        };
        match call.action.as_str() {
            "DescribeTargetGroups" => {
                let all = self.groups.iter().map(|g| {
                    let ids = xml("TargetGroupArn", arn(g.name)) + &xml("TargetGroupName", g.name);
                    let balancer =
                        "arn:aws:elasticloadbalancing:eu-west-1:123456789012:loadbalancer/net/ch/1".to_owned();
                    ids + &xml("TargetType", g.kind)
                        + &xml("IpAddressType", g.family)
                        + &xml("VpcId", g.vpc)
                        + &xml("Port", g.port)
                        + &xml_list("LoadBalancerArns", "member", g.in_use.then_some(balancer))
                });
                let (some, next) = page(all.collect(), call.get("Marker"));
                let next = next.map(|n| xml("NextMarker", n)).unwrap_or_default();
                return good(xml_list("TargetGroups", "member", some) + &next);
            }
            "DescribeTags" => {
                let arns = call.list("ResourceArns.member");
                assert!(arns.len() <= 20, "ELB takes 20 at once");
                let tags = arns.into_iter().map(|wanted| {
                    let group = self.groups.iter().find(|g| arn(g.name) == wanted).expect("a group");
                    xml("ResourceArn", wanted) + &xml_tags("Tags", "member", ["Key", "Value"], &group.tags)
                });
                return good(xml_list("TagDescriptions", "member", tags.collect::<Vec<_>>()));
            }
            _ => {}
        }
        let wanted = call.need("TargetGroupArn");
        let group = self.groups.iter_mut().find(|g| arn(g.name) == wanted).expect("a group");
        match call.action.as_str() {
            "DescribeTargetHealth" => {
                let targets = group.targets.iter().filter(|t| t.state != HIDDEN).map(|t| group.describe(t));
                good(xml_list("TargetHealthDescriptions", "member", targets.collect::<Vec<_>>()))
            }
            "RegisterTargets" => {
                let field = |n: i32, key: &str| call.get(&format!("Targets.member.{n}.{key}"));
                let stopped = |id: &&str| self.machines.get(*id).is_some_and(|m| m.state != "running");
                if let Some(id) = (1..).map_while(|n| field(n, "Id")).find(stopped) {
                    let why = "The following targets are not in a running state and cannot be registered";
                    return bad("InvalidTarget", format!("{why}: '{id}'"));
                }
                for n in (1..).take_while(|n| field(*n, "Id").is_some()) {
                    let id = call.need(&format!("Targets.member.{n}.Id"));
                    let port = field(n, "Port").unwrap_or(group.port);
                    let zone = match (group.kind, field(n, "AvailabilityZone")) {
                        ("instance", None) => "",
                        ("instance", Some(_)) => {
                            return bad("ValidationError", "You cannot specify an Availability Zone for an instance");
                        }
                        (_, _) if id.contains(':') != (group.family == "ipv6") => {
                            return bad("ValidationError", format!("'{id}' is not a valid {} address", group.family));
                        }
                        (_, Some(zone)) => zone,
                        (_, None) if group.vpc != VPC => {
                            let why = "is outside of the VPC, so you must specify an Availability Zone";
                            return bad("ValidationError", format!("The IP address '{id}' {why}"));
                        }
                        // ELB finds out where the address is.
                        (_, None) => self.machines.values().find(|m| m.has_address(id)).expect("a machine").zone,
                    };
                    group.targets.retain(|t| !(t.id == id && t.port == port));
                    let next = vec![(after(2), Some("initial")), (after(10), Some(group.check))];
                    group.targets.push(Target {
                        id: id.into(),
                        port: port.into(),
                        zone: zone.into(),
                        state: HIDDEN,
                        held_back: None,
                        next,
                    });
                }
                good(String::new())
            }
            "DeregisterTargets" => {
                // Without a port, ELB removes only the target with the port of the group.
                let targets = call.pairs("Targets.member", "Id", "Port");
                for target in &mut group.targets {
                    if targets.contains(&(&target.id, &target.port)) {
                        // Without clients there is nothing to wait for.
                        (target.state, target.next) = if group.in_use {
                            ("draining", vec![(after(30), None)])
                        } else {
                            ("unused", vec![(after(1), None)])
                        };
                    }
                }
                good(String::new())
            }
            other => panic!("the fake has no ELB action {other}"),
        }
    }

    pub(super) fn route53(&mut self, call: &Call) -> Answer {
        let zone = |(id, name): &(&str, &str)| {
            xml("Id", format!("/hostedzone/{id}")) + &xml("Name", name) + &xml("CallerReference", "x")
        };
        let path = call.action.trim_end_matches('/').to_owned();
        match path.split(['/', ' ']).collect::<Vec<_>>()[..] {
            ["GET", "", "hostedzonesbyname"] => {
                // The list begins at the name and goes on with others.
                let zones = xml_list("HostedZones", "HostedZone", self.zones.iter().map(zone));
                Answer::Good(xml(
                    "ListHostedZonesByNameResponse",
                    zones + &xml("IsTruncated", false) + "<MaxItems>100</MaxItems>",
                ))
            }
            ["GET", "", "hostedzone", id] => match self.zones.iter().find(|z| z.0 == id) {
                Some(found) => Answer::Good(xml("GetHostedZoneResponse", xml("HostedZone", zone(found)))),
                None => bad("NoSuchHostedZone", format!("No hosted zone found with ID: {id}")),
            },
            ["GET", "", "hostedzone", _, "rrset"] => {
                let start = call.need("name");
                let sets = self.records.iter().filter(|(name, ..)| name.trim_end_matches('.') >= start);
                let sets = sets.map(|(name, kind, rest)| xml("Name", name) + &xml("Type", kind) + rest);
                let sets = xml_list("ResourceRecordSets", "ResourceRecordSet", sets.collect::<Vec<_>>());
                Answer::Good(xml(
                    "ListResourceRecordSetsResponse",
                    sets + "<IsTruncated>false</IsTruncated><MaxItems>300</MaxItems>",
                ))
            }
            ["POST", "", "hostedzone", _, "rrset"] => {
                let inside = |tag: &str| {
                    let rest = call.body.split_once(&format!("<{tag}>")).expect("a start tag").1;
                    rest.split_once(&format!("</{tag}>")).expect("an end tag").0
                };
                assert_eq!(inside("Action"), "UPSERT");
                let name = format!("{}.", inside("Name").trim_end_matches('.'));
                self.records.retain(|(n, kind, _)| !(*n == name && kind == inside("Type")));
                let rest = xml("TTL", inside("TTL")) + &xml("ResourceRecords", inside("ResourceRecords"));
                self.records.push((name, inside("Type").into(), rest));
                self.records.sort();
                Answer::Good(xml("ChangeResourceRecordSetsResponse", change("PENDING")))
            }
            ["GET", "", "change", "C1"] => {
                let asked = self.calls.iter().filter(|c| c.action == call.action).count();
                let status = if asked < 3 { "PENDING" } else { "INSYNC" };
                Answer::Good(xml("GetChangeResponse", change(status)))
            }
            ref other => panic!("the fake has no Route 53 path {other:?}"),
        }
    }

    pub(super) fn secret(&mut self, call: &Call) -> Answer {
        assert_eq!(call.action, "GetSecretValue");
        match self.secrets.get(call.need("SecretId")) {
            Some(secret) => Answer::Good(secret.to_string()),
            None => bad("ResourceNotFoundException", "Secrets Manager can't find the specified secret."),
        }
    }

    pub(super) fn parameter(&mut self, call: &Call) -> Answer {
        assert_eq!(call.need("WithDecryption"), "true");
        match self.parameters.get(call.need("Name")) {
            Some((kind, value)) => {
                let parameter = json!({ "Name": call.need("Name"), "Type": kind, "Value": value, "Version": 1 });
                Answer::Good(json!({ "Parameter": parameter }).to_string())
            }
            None => bad("ParameterNotFound", ""),
        }
    }
}

fn change(status: &str) -> String {
    xml("ChangeInfo", xml("Id", "/change/C1") + &xml("Status", status) + &xml("SubmittedAt", "2026-01-02T03:04:05Z"))
}
