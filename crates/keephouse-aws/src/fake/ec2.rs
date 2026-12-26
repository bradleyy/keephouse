//! Machines and disks.

use tokio::time::Instant;

use super::{Answer, CLUSTER, Call, Fields, State, after, bad, page, xml, xml_list, xml_tags, xml_time};

/// Where all machines are.
pub const VPC: &str = "vpc-1";
/// Where all machines begin.
pub const ZONE: &str = "eu-west-1a";

#[derive(Clone, Debug)]
pub struct Machine {
    pub state: &'static str,
    /// What the state becomes, and when.
    pub next: Option<(Instant, &'static str)>,
    pub reason: Option<(&'static str, &'static str)>,
    pub tags: Fields,
    /// Device, disk, and whether the disk is deleted with the machine.
    pub disks: Vec<(String, String, bool)>,
    pub kind: String,
    pub image: String,
    pub address: String,
    /// Those besides its main IPv4 address.
    pub more_addresses: Vec<&'static str>,
    pub zone: &'static str,
    pub launched: jiff::Timestamp,
    pub token: Option<String>,
    /// The request that made it.
    pub made_by: Fields,
    pub known_at: Instant,
    /// When its SSM agent answers.
    pub agent_at: Instant,
    pub keep_running: bool,
    pub keep_existing: bool,
    /// Until when it is protected although that was turned off.
    pub kept_until: Instant,
    /// More about the machine, in EC2's XML. It replaces what the fake would say.
    pub also: String,
}

/// Machine, device and state.
type Holder = (String, String, &'static str);

#[derive(Clone, Debug)]
pub struct Disk {
    pub kind: &'static str,
    pub zone: &'static str,
    pub key: Option<&'static str>,
    pub tags: Fields,
    pub holder: Option<Holder>,
    pub next: Option<(Instant, &'static str)>,
    /// Until when a move does not show, and the holder that does.
    before: Option<(Instant, Option<Holder>)>,
    /// The next detach never ends.
    pub stuck: bool,
    /// Attached to more than one machine.
    pub shared: bool,
    pub size: u32,
    pub created: jiff::Timestamp,
    /// Empty for a disk that began empty. `None` when AWS leaves it out.
    pub snapshot: Option<&'static str>,
    /// The disk that it is a copy of.
    pub source: Option<&'static str>,
    /// When its machine lists it, when it is described by itself, and when it can be tagged.
    pub mapped_at: Instant,
    pub listed_at: Instant,
    pub known_at: Instant,
}

impl Machine {
    pub(super) fn has_address(&self, address: &str) -> bool {
        self.address == address || self.more_addresses.contains(&address)
    }
}

fn owned(tags: &[(&str, &str)]) -> Fields {
    tags.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
}

/// `*` in a filter matches anything.
fn matches(pattern: &str, value: &str) -> bool {
    pattern.split_once('*').map_or(pattern == value, |(start, end)| value.starts_with(start) && value.ends_with(end))
}

impl State {
    /// Add a node that has run for a long time, with a root disk and a data disk.
    pub fn machine(&mut self, name: &str, tags: &[(&str, &str)]) -> String {
        let id = self.id("i");
        let host = format!("{name}.prod.internal");
        let base = [
            ("Name", name),
            ("keephouse:cluster", CLUSTER),
            ("keephouse:roles", "server+keeper"),
            ("keephouse:host", &host),
            ("team", "data & <web>"),
            ("aws:cloudformation:stack-name", "ch"),
        ];
        let root = self.disk(&[("keephouse:disk", "other")]);
        let data = self.disk(&[("keephouse:disk", "data")]);
        let machine = Machine {
            state: "running",
            next: None,
            reason: None,
            tags: owned(&[&base, tags].concat()),
            disks: vec![],
            kind: "m7g.2xlarge".into(),
            image: "ami-1".into(),
            address: format!("10.0.0.{}", self.ids),
            more_addresses: vec![],
            zone: ZONE,
            launched: self.now(),
            token: None,
            made_by: Fields::new(),
            known_at: Instant::now(),
            agent_at: Instant::now(),
            keep_running: false,
            keep_existing: false,
            kept_until: Instant::now(),
            also: String::new(),
        };
        self.machines.insert(id.clone(), machine);
        self.hold(&id, "/dev/xvda", &root, true);
        self.hold(&id, "/dev/sdf", &data, false);
        id
    }

    pub fn disk(&mut self, tags: &[(&str, &str)]) -> String {
        let id = self.id("vol");
        let disk = Disk {
            kind: "gp3",
            zone: "eu-west-1a",
            key: None,
            tags: owned(tags),
            holder: None,
            next: None,
            before: None,
            stuck: false,
            shared: false,
            size: 500,
            created: self.now(),
            snapshot: Some(""),
            source: None,
            mapped_at: Instant::now(),
            listed_at: Instant::now(),
            known_at: Instant::now(),
        };
        self.disks.insert(id.clone(), disk);
        id
    }

    pub fn hold(&mut self, machine: &str, device: &str, disk: &str, dies: bool) {
        self.disks.get_mut(disk).expect("a disk").holder = Some((machine.into(), device.into(), "attached"));
        self.machines.get_mut(machine).expect("a machine").disks.push((device.into(), disk.into(), dies));
    }

    /// The id of the only machine with this name that is not terminated.
    pub fn named(&self, name: &str) -> String {
        let is_it = |m: &Machine| m.tags.get("Name").is_some_and(|n| n == name) && m.state != "terminated";
        let ids: Vec<_> = self.machines.iter().filter(|(_, m)| is_it(m)).map(|(id, _)| id.clone()).collect();
        assert_eq!(ids.len(), 1, "machines named {name}: {ids:?}");
        ids[0].clone()
    }

    pub fn get(&mut self, name: &str) -> &mut Machine {
        let id = self.named(name);
        self.machines.get_mut(&id).expect("a machine")
    }

    pub fn get_terminated(&mut self, name: &str) -> &mut Machine {
        let mut dead = self.machines.values_mut().filter(|m| m.state == "terminated");
        dead.find(|m| m.tags.get("Name").is_some_and(|n| n == name)).expect("a terminated machine")
    }

    /// The disk of a machine at this device.
    pub fn disk_of(&mut self, name: &str, device: &str) -> (String, &mut Disk) {
        let disks = self.get(name).disks.clone();
        let id = disks.into_iter().find(|(d, ..)| d == device).unwrap_or_else(|| panic!("{name} has no {device}")).1;
        let disk = self.disks.get_mut(&id).expect("a disk");
        (id, disk)
    }

    pub(super) fn pass_time(&mut self) {
        let now = Instant::now();
        let mut deleted = Vec::new();
        for machine in self.machines.values_mut() {
            let Some((_, state)) = machine.next.take_if(|(at, _)| *at <= now) else { continue };
            machine.state = state;
            if state == "terminated" {
                let gone = machine.disks.drain(..);
                deleted.extend(gone.map(|(_, disk, dies)| (disk, dies)));
            }
        }
        for (id, dies) in deleted {
            if dies {
                self.disks.remove(&id);
            } else if let Some(disk) = self.disks.get_mut(&id) {
                disk.holder = None;
            }
        }
        for (id, disk) in &mut self.disks {
            let Some((_, state)) = disk.next.take_if(|(at, _)| *at <= now) else { continue };
            let Some(holder) = disk.holder.as_mut() else { continue };
            holder.2 = state;
            if state == "detached" {
                if let Some(machine) = self.machines.get_mut(&holder.0) {
                    machine.disks.retain(|(_, disk, _)| disk != id);
                }
                disk.holder = None;
            }
        }
        self.traffic_passes_time(now);
    }

    fn known(&mut self, id: &str) -> Result<&mut Machine, Answer> {
        if !id.starts_with("i-") || !id[2..].chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(bad("InvalidInstanceID.Malformed", format!("Invalid id: \"{id}\"")));
        }
        let now = Instant::now();
        let machine = self.machines.get_mut(id).filter(|m| m.known_at <= now);
        machine.ok_or_else(|| bad("InvalidInstanceID.NotFound", format!("The instance ID '{id}' does not exist")))
    }

    pub(super) fn ec2(&mut self, call: &Call) -> Answer {
        self.ec2_or(call).unwrap_or_else(|answer| answer)
    }

    fn ec2_or(&mut self, call: &Call) -> Result<Answer, Answer> {
        let good = |inner: String| Ok(Answer::Good(xml(&format!("{}Response", call.action), inner)));
        match call.action.as_str() {
            "DescribeInstances" => {
                let ids = call.list("InstanceId");
                assert!(ids.is_empty() || call.get("MaxResults").is_none(), "EC2 refuses MaxResults with ids");
                for id in &ids {
                    self.known(id)?;
                }
                let filters = call.pairs("Filter", "Name", "Value.1");
                let fits = |m: &Machine| {
                    filters.iter().all(|(name, value)| match name.strip_prefix("tag:") {
                        Some(tag) => m.tags.get(tag).is_some_and(|v| matches(value, v)),
                        None if *name == "client-token" => m.token.as_deref() == Some(value),
                        None => panic!("the fake has no filter {name}"),
                    })
                };
                let now = Instant::now();
                let listed = self
                    .machines
                    .iter()
                    .filter(|(id, m)| m.known_at <= now && fits(m) && (ids.is_empty() || ids.contains(&id.as_str())));
                let mapped = |m: &Machine| {
                    let is_mapped = |id: &str| self.disks.get(id).is_none_or(|d| d.mapped_at <= now);
                    Machine { disks: m.disks.iter().filter(|(_, id, _)| is_mapped(id)).cloned().collect(), ..m.clone() }
                };
                let all = listed.map(|(id, m)| xml("instancesSet", xml("item", instance(id, &mapped(m))))).collect();
                let (some, next) = page(all, call.get("NextToken"));
                good(xml_list("reservationSet", "item", some) + &next.map(|n| xml("nextToken", n)).unwrap_or_default())
            }
            "DescribeVolumes" => {
                let ids = call.list("VolumeId");
                if let Some(id) = ids.iter().find(|id| !self.disks.contains_key(**id)) {
                    return Err(bad("InvalidVolume.NotFound", format!("The volume '{id}' does not exist.")));
                }
                let holders = call.list("Filter.1.Value");
                assert!(ids.is_empty() != holders.is_empty(), "all disks of the account were asked for");
                let now = Instant::now();
                let held =
                    |d: &Disk| d.listed_at <= now && d.holder.as_ref().is_some_and(|h| holders.contains(&h.0.as_str()));
                let listed = self.disks.iter().filter(|(id, d)| ids.contains(&id.as_str()) || held(d));
                let (some, next) = page(listed.map(|(id, d)| volume(id, d)).collect(), call.get("NextToken"));
                good(xml_list("volumeSet", "item", some) + &next.map(|n| xml("nextToken", n)).unwrap_or_default())
            }
            "DescribeInstanceTypes" => {
                let kinds = call.list("InstanceType").into_iter().map(|kind| {
                    let cpu = xml("defaultCores", 8) + &xml("defaultThreadsPerCore", 1);
                    let local = xml("instanceStorageSupported", kind.contains("gd."));
                    xml("instanceType", kind)
                        + if kind.starts_with("secret") { "" } else { &local }
                        + &xml("burstablePerformanceSupported", kind.starts_with('t'))
                        + &xml("vCpuInfo", cpu)
                });
                good(xml_list("instanceTypeSet", "item", kinds.collect::<Vec<_>>()))
            }
            "DescribeImages" => {
                let id = call.need("ImageId.1");
                let (root, size, extra) = match id {
                    "ami-1" => ("/dev/xvda", 8, None),
                    "ami-ubuntu" => ("/dev/sda1", 80, Some("/dev/sdb")),
                    _ => return Err(bad("InvalidAMIID.NotFound", format!("The image id '[{id}]' does not exist"))),
                };
                let mapped = |device: &str| xml("deviceName", device) + &xml("ebs", xml("volumeSize", size));
                let disks = xml_list("blockDeviceMapping", "item", [root].into_iter().chain(extra).map(mapped));
                good(xml("imagesSet", xml("item", xml("imageId", id) + &xml("rootDeviceName", root) + &disks)))
            }
            "DescribeInstanceAttribute" => {
                let machine = self.known(call.need("InstanceId"))?;
                let attribute = call.need("Attribute");
                let on = match attribute {
                    "disableApiTermination" => machine.keep_existing,
                    "disableApiStop" => machine.keep_running,
                    other => panic!("the fake has no attribute {other}"),
                };
                good(xml(attribute, xml("value", on)))
            }
            "DescribeInstanceCreditSpecifications" => {
                let id = call.need("InstanceId.1");
                // It says so of the types without bursts too.
                let mode = if self.known(id)?.kind.starts_with('t') { "unlimited" } else { "standard" };
                let one = xml("instanceId", id) + &xml("cpuCredits", mode);
                good(xml("instanceCreditSpecificationSet", xml("item", one)))
            }
            "RunInstances" => self.run_instances(call),
            "CreateTags" => {
                let id = call.need("ResourceId.1");
                let tags = call.pairs("Tag", "Key", "Value");
                let tags = tags.into_iter().map(|(k, v)| (k.to_owned(), v.to_owned()));
                assert!(tags.len() > 0 && !call.fields.contains_key("ResourceId.2"));
                if id.starts_with("vol-") {
                    let disk = self.disks.get_mut(id).expect("a disk");
                    if disk.known_at > Instant::now() {
                        return Err(bad("InvalidVolume.NotFound", format!("The volume '{id}' does not exist.")));
                    }
                    disk.tags.extend(tags);
                } else {
                    self.known(id)?.tags.extend(tags);
                }
                good(xml("return", true))
            }
            "StopInstances" => {
                let machine = self.known(call.need("InstanceId.1"))?;
                if machine.keep_running {
                    return Err(bad("OperationNotPermitted", "The instance may not be stopped"));
                }
                let before = machine.state;
                if before == "running" {
                    (machine.state, machine.next) = ("stopping", Some((after(20), "stopped")));
                }
                good(changed(call.need("InstanceId.1"), before, machine.state))
            }
            "TerminateInstances" => {
                assert!(call.get("InstanceId.2").is_none(), "more than one machine at once");
                let unseen = self.terminates_unseen_for;
                let machine = self.known(call.need("InstanceId.1"))?;
                if machine.keep_existing || machine.keep_running || machine.kept_until > Instant::now() {
                    return Err(bad("OperationNotPermitted", "The instance may not be terminated"));
                }
                let before = machine.state;
                if unseen > 0 {
                    machine.next = Some((after(unseen), "shutting-down"));
                } else if before != "terminated" {
                    (machine.state, machine.next) = ("shutting-down", Some((after(20), "terminated")));
                }
                good(changed(call.need("InstanceId.1"), before, machine.state))
            }
            "ModifyInstanceAttribute" => {
                let kept_until = after(self.protects_for);
                let machine = self.known(call.need("InstanceId"))?;
                if let Some(value) = call.get("DisableApiTermination.Value") {
                    (machine.keep_existing, machine.kept_until) = (value == "true", kept_until);
                } else if let Some(value) = call.get("DisableApiStop.Value") {
                    (machine.keep_running, machine.kept_until) = (value == "true", kept_until);
                } else {
                    let device = call.need("BlockDeviceMapping.1.DeviceName");
                    let disk = machine.disks.iter_mut().find(|(d, ..)| d == device).expect("a disk at this device");
                    disk.2 = call.need("BlockDeviceMapping.1.Ebs.DeleteOnTermination") == "true";
                }
                good(xml("return", true))
            }
            "DetachVolume" => {
                let id = call.need("VolumeId");
                assert!(call.get("Force").is_none(), "a forced detach can damage the file system");
                let disk = self.disks.get_mut(id).expect("a disk");
                let before = Some((after(self.disk_moves_unseen_for), disk.holder.clone()));
                match &mut disk.holder {
                    Some(holder) if holder.0 == call.need("InstanceId") => {
                        disk.before = before;
                        holder.2 = "detaching";
                        let answer = attachment(id, holder);
                        disk.next = (!disk.stuck).then(|| (after(self.disk_moves_for.unwrap_or(5)), "detached"));
                        good(answer)
                    }
                    _ => Err(bad("IncorrectState", format!("Volume '{id}' is in the 'available' state."))),
                }
            }
            "AttachVolume" => {
                let (id, machine) = (call.need("VolumeId"), call.need("InstanceId"));
                let device = call.need("Device").to_owned();
                self.known(machine)?.disks.push((device.clone(), id.into(), true));
                let disk = self.disks.get_mut(id).expect("a disk");
                assert!(disk.holder.is_none(), "the disk is attached already");
                disk.before = Some((after(self.disk_moves_unseen_for), None));
                let holder = (machine.into(), device, "attaching");
                let answer = attachment(id, &holder);
                disk.holder = Some(holder);
                disk.next = Some((after(self.disk_moves_for.unwrap_or(5)), "attached"));
                good(answer)
            }
            other => panic!("the fake has no EC2 action {other}"),
        }
    }

    fn run_instances(&mut self, call: &Call) -> Result<Answer, Answer> {
        let token = call.need("ClientToken").to_owned();
        assert_eq!((call.need("MinCount"), call.need("MaxCount")), ("1", "1"));
        let answer = |id: &str, m: &Machine| {
            Ok(Answer::Good(xml("RunInstancesResponse", xml("instancesSet", xml("item", instance(id, m))))))
        };
        if let Some((id, machine)) = self.machines.iter().find(|(_, m)| m.token.as_ref() == Some(&token)) {
            if machine.made_by != call.fields {
                return Err(bad(
                    "IdempotentParameterMismatch",
                    "Arguments on this idempotent request are inconsistent",
                ));
            }
            return answer(id, machine);
        }
        let mut tags = [("instance", Fields::new()), ("volume", Fields::new()), ("network-interface", Fields::new())];
        for n in 1..=3 {
            let list = format!("TagSpecification.{n}");
            let kind = call.need(&format!("{list}.ResourceType"));
            let of_kind = tags.iter_mut().find(|(k, _)| *k == kind).expect("a kind of resource");
            of_kind.1 = owned(&call.pairs(&format!("{list}.Tag"), "Key", "Value"));
            assert!(!of_kind.1.keys().any(|k| k.starts_with("aws:")), "EC2 refuses tags that begin with aws:");
        }
        let [(_, on_machine), (_, on_disks), _] = tags;
        let id = self.id("i");
        let next = if self.launch_fails.is_some() { "terminated" } else { "running" };
        let machine = Machine {
            state: "pending",
            next: Some((after(30), next)),
            reason: self.launch_fails,
            tags: on_machine,
            disks: vec![],
            kind: call.need("InstanceType").into(),
            image: call.need("ImageId").into(),
            address: format!("10.0.0.{}", self.ids),
            more_addresses: vec![],
            zone: ZONE,
            launched: self.now(),
            token: Some(token),
            made_by: call.fields.clone(),
            known_at: Instant::now() + self.hidden_for,
            agent_at: after(60),
            keep_running: call.get("DisableApiStop") == Some("true"),
            keep_existing: call.get("DisableApiTermination") == Some("true"),
            kept_until: Instant::now(),
            also: String::new(),
        };
        self.machines.insert(id.clone(), machine.clone());
        for (device, _) in call.pairs("BlockDeviceMapping", "DeviceName", "DeviceName") {
            let nth = (1..).find(|n| call.get(&format!("BlockDeviceMapping.{n}.DeviceName")) == Some(device));
            let of = |key: &str| call.get(&format!("BlockDeviceMapping.{}.{key}", nth.expect("a number")));
            if of("NoDevice").is_none() {
                let disk = self.disk(&[]);
                let made = self.disks.get_mut(&disk).expect("a disk");
                (made.tags, made.known_at) = (on_disks.clone(), Instant::now() + self.hidden_for * 2);
                self.hold(&id, device, &disk, of("Ebs.DeleteOnTermination") == Some("true"));
            }
        }
        // The answer to the launch itself lists no disks.
        answer(&id, &machine)
    }
}

fn state(element: &str, name: &str) -> String {
    let code = match name {
        "pending" => 0,
        "running" => 16,
        "shutting-down" => 32,
        "terminated" => 48,
        "stopping" => 64,
        "stopped" => 80,
        other => panic!("EC2 has no state {other}"),
    };
    xml(element, xml("code", code) + &xml("name", name))
}

/// What EC2 says to a stop or a termination.
fn changed(id: &str, before: &str, now: &str) -> String {
    let one = xml("instanceId", id) + &state("currentState", now) + &state("previousState", before);
    xml("instancesSet", xml("item", one))
}

fn attachment(disk: &str, (machine, device, state): &Holder) -> String {
    xml("volumeId", disk) + &xml("instanceId", machine) + &xml("device", device) + &xml("status", state)
}

fn instance(id: &str, m: &Machine) -> String {
    let reason = |(code, message): (&str, &str)| xml("stateReason", xml("code", code) + &xml("message", message));
    let on_disk = |(device, disk, dies): &(String, String, bool)| {
        let ebs = xml("volumeId", disk) + &xml("status", "attached") + &xml("deleteOnTermination", dies);
        xml("deviceName", device) + &xml("ebs", ebs + &xml_time("attachTime", m.launched))
    };
    if m.state == "terminated" {
        // Almost everything is forgotten.
        let state = state("instanceState", m.state) + &m.reason.map(reason).unwrap_or_default();
        return xml("instanceId", id) + &state + &xml_tags("tagSet", "item", ["key", "value"], &m.tags);
    }
    let (v6, v4): (Vec<&str>, Vec<&str>) = m.more_addresses.iter().partition(|a| a.contains(':'));
    let v4 = v4.into_iter().map(|a| xml("privateIpAddress", a));
    let second = xml("attachment", xml("deviceIndex", 1)) + &xml_list("privateIpAddressesSet", "item", v4);
    let public = xml("association", xml("publicIp", "54.1.2.3") + &xml("ipOwnerId", "amazon"));
    let card = [
        xml("networkInterfaceId", "eni-1"),
        xml("subnetId", "subnet-a"),
        xml("groupSet", xml("item", xml("groupId", "sg-1")) + &xml("item", xml("groupId", "sg-2"))),
        xml("attachment", xml("deviceIndex", 0)),
        xml("privateIpAddressesSet", xml("item", xml("privateIpAddress", &m.address))),
        xml_list("ipv6AddressesSet", "item", v6.iter().map(|a| xml("ipv6Address", a))),
        xml("sourceDestCheck", true),
        xml("interfaceType", "interface"),
        if m.state == "running" { public } else { String::new() },
    ];
    [
        xml("instanceId", id),
        xml("imageId", &m.image),
        state("instanceState", m.state),
        m.reason.map(reason).unwrap_or_default(),
        xml("instanceType", &m.kind),
        xml("keyName", "ops"),
        xml_time("launchTime", m.launched),
        // EC2 sends some elements empty when there is nothing to say.
        xml("placement", xml("availabilityZone", m.zone) + &xml("groupName", "") + &xml("tenancy", "default")),
        xml("monitoring", xml("state", "enabled")),
        xml("privateIpAddress", &m.address),
        v6.first().map(|a| xml("ipv6Address", a)).unwrap_or_default(),
        xml("vpcId", VPC),
        xml("rootDeviceName", if m.image == "ami-ubuntu" { "/dev/sda1" } else { "/dev/xvda" }),
        xml_list("blockDeviceMapping", "item", m.disks.iter().map(on_disk)),
        m.token.as_ref().map(|t| xml("clientToken", t)).unwrap_or_default(),
        xml_tags("tagSet", "item", ["key", "value"], &m.tags),
        xml_list(
            "networkInterfaceSet",
            "item",
            [card.concat()].into_iter().chain((v6.len() < m.more_addresses.len()).then_some(second)),
        ),
        xml("iamInstanceProfile", xml("arn", "arn:aws:iam::123456789012:instance-profile/ch")),
        xml("ebsOptimized", true),
        xml("cpuOptions", xml("coreCount", 8) + &xml("threadsPerCore", 1)),
        // Weak on purpose: a copy must not repeat it.
        xml("metadataOptions", xml("httpTokens", "optional") + &xml("httpPutResponseHopLimit", 2)),
        xml("maintenanceOptions", xml("autoRecovery", "disabled")),
        xml("privateDnsNameOptions", xml("hostnameType", "ip-name") + &xml("enableResourceNameDnsARecord", true)),
        // The SDK takes the last of two elements with the same name.
        m.also.clone(),
    ]
    .concat()
}

fn volume(id: &str, disk: &Disk) -> String {
    let before = disk.before.as_ref().filter(|(until, _)| *until > Instant::now());
    let holder = before.map_or(&disk.holder, |(_, before)| before);
    let status = if holder.is_some() { "in-use" } else { "available" };
    let holder = holder.as_ref().map(|holder| {
        xml("item", attachment(id, holder) + &xml_time("attachTime", disk.created) + &xml("deleteOnTermination", false))
    });
    let holders = holder.unwrap_or_default().repeat(if disk.shared { 2 } else { 1 });
    [
        xml("volumeId", id),
        xml("size", disk.size),
        disk.snapshot.map(|id| xml("snapshotId", id)).unwrap_or_default(),
        disk.source.map(|id| xml("sourceVolumeId", id)).unwrap_or_default(),
        xml("availabilityZone", disk.zone),
        xml_time("createTime", disk.created),
        xml("status", status),
        xml("attachmentSet", holders),
        xml_tags("tagSet", "item", ["key", "value"], &disk.tags),
        xml("volumeType", disk.kind),
        xml("iops", 6000),
        if disk.kind == "gp3" { xml("throughput", 250) } else { String::new() },
        xml("encrypted", disk.key.is_some()),
        disk.key.map(|key| xml("kmsKeyId", key)).unwrap_or_default(),
        xml("multiAttachEnabled", false),
    ]
    .concat()
}
