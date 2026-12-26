//! Launching a machine that is a true copy of another one.

use std::collections::BTreeMap;
use std::time::Duration;

use aws_sdk_ec2::error::ProvideErrorMetadata as _;
use aws_sdk_ec2::operation::run_instances::builders::RunInstancesFluentBuilder;
use aws_sdk_ec2::types::{
    AttributeBooleanValue, BlockDeviceMapping, CapacityReservationPreference, CpuOptionsRequest,
    CreditSpecificationRequest, EbsBlockDevice, HttpTokensState, IamInstanceProfileSpecification, Image, Instance,
    InstanceAttributeName, InstanceLifecycleType, InstanceMaintenanceOptionsRequest, InstanceMetadataEndpointState,
    InstanceMetadataOptionsRequest, InstanceNetworkInterface, InstanceNetworkInterfaceSpecification,
    InstanceNetworkPerformanceOptionsRequest, MonitoringState, PrivateDnsNameOptionsRequest, ResourceType,
    RunInstancesMonitoringEnabled, TagSpecification, Tenancy, Volume, VolumeType,
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use keephouse_core::cloud::LaunchRequest;
use keephouse_core::identity::{Identity, Tags};
use keephouse_core::{Error, Node, NodeId, NodeState, Refusal, Result, tags};
use sha2::{Digest as _, Sha256};

use crate::Aws;
use crate::client::{failed, failed_on, may_pass, no_machine};
use crate::machine::{Machine, NOT_DATA, filter, state, stop_protected, tag, tags_of};
use crate::wait::{Wait, passing};

/// How long EC2 may take to show a machine it has launched, and its disks.
const SHOWN: Duration = Duration::from_secs(120);

/// Why a copy of this machine would differ from it.
pub(crate) fn blockers(machine: &Machine) -> Vec<Refusal> {
    let id = machine.id();
    let instance = &machine.instance;
    let mut no = Vec::from_iter(machine.auto_scaling_refusal());
    let mut block = |rule: &str, what: String, fix: &str| {
        no.push(Refusal::new(rule, format!("machine {id} {what}")).with_fix(fix));
    };
    let (primary, others): (Vec<_>, Vec<_>) =
        instance.network_interfaces().iter().partition(|n| device_index(n) == Some(0));
    if !others.is_empty() {
        let ids: Vec<_> = others.iter().map(|n| n.network_interface_id().unwrap_or("?")).collect();
        block(
            "extra-interface",
            format!("has more network interfaces: {}", ids.join(", ")),
            "Remove them, or replace this machine by hand",
        );
    }
    for card in primary {
        let elastic = card.association().filter(|a| a.ip_owner_id() != Some("amazon"));
        if let Some(address) = elastic {
            let what = format!("has the Elastic IP {}", address.public_ip().unwrap_or("?"));
            block("elastic-ip", what, "Release it, or move it to the new machine by hand");
        }
        if card.private_ip_addresses().len() > 1 || !card.ipv4_prefixes().is_empty() || !card.ipv6_prefixes().is_empty()
        {
            block("extra-addresses", "has more than one private address".into(), "Remove them, or move them by hand");
        }
        if card.source_dest_check() == Some(false) {
            block(
                "no-address-check",
                "forwards traffic for others: its source/destination check is off".into(),
                "Turn the check on, or replace this machine by hand",
            );
        }
        if card.interface_type().is_some_and(|kind| kind != "interface") {
            let what = format!("has a network interface of type {}", card.interface_type().unwrap_or("?"));
            block("special-interface", what, "Replace this machine by hand");
        }
    }
    if let Some(kind) = instance.instance_lifecycle() {
        let what =
            if *kind == InstanceLifecycleType::Spot { "is a spot instance" } else { "was bought for a limited time" };
        block("spot", what.into(), "Launch its replacement by hand, as an on-demand instance");
    }
    if let Some(place) = instance.placement() {
        let group = place.group_name().filter(|g| !g.is_empty());
        if group.is_some() || place.host_id().is_some() || place.host_resource_group_arn().is_some() {
            let what =
                group.map_or_else(|| "is tied to a dedicated host".into(), |g| format!("is in placement group `{g}`"));
            block("placement", what, "Replace this machine by hand");
        }
        if place.tenancy().is_some_and(|t| *t != Tenancy::Default) {
            block("tenancy", "runs on hardware of its own".into(), "Replace this machine by hand");
        }
    }
    let reservation = instance.capacity_reservation_specification();
    let only_reserved =
        |r: &CapacityReservationPreference| *r == CapacityReservationPreference::CapacityReservationsOnly;
    if reservation.is_some_and(|r| {
        r.capacity_reservation_target().is_some() || r.capacity_reservation_preference().is_some_and(only_reserved)
    }) {
        block("capacity-reservation", "uses a capacity reservation of its own".into(), "Replace this machine by hand");
    }
    let special = [
        ("Nitro Enclaves", instance.enclave_options().and_then(|e| e.enabled()) == Some(true)),
        ("hibernation", instance.hibernation_options().and_then(|h| h.configured()) == Some(true)),
        ("a licence configuration", !instance.licenses().is_empty()),
        ("AMD SEV-SNP", instance.cpu_options().and_then(|c| c.amd_sev_snp()).is_some_and(|s| s.as_str() == "enabled")),
    ];
    let special: Vec<_> = special.iter().filter(|(_, on)| *on).map(|(name, _)| *name).collect();
    if !special.is_empty() {
        block("special-option", format!("was launched with {}", special.join(" and ")), "Replace this machine by hand");
    }
    if let Err(why) = machine.data_disks() {
        block("unknown-disks", format!("cannot be copied: {why}"), "Tag its disks");
    }
    no
}

fn device_index(card: &InstanceNetworkInterface) -> Option<i32> {
    card.attachment().and_then(|a| a.device_index())
}

/// Of the request only. What is copied from the other machine may change between two tries.
fn fingerprint(request: &LaunchRequest) -> String {
    let LaunchRequest { like, name, tags, user_data, new_data_disk, image, idempotency_token } = request;
    let whole = serde_json::json!([like, name, tags, user_data, new_data_disk, image, idempotency_token]);
    hex::encode(&Sha256::digest(whole.to_string())[..16])
}

/// What `RunInstances` itself writes into [`tags::OP_LAUNCH`]. On the machine: a fingerprint of the request, then
/// the new disks and what they hold, as in `/dev/sdf=data /dev/xvda=other`. A run that finds the machine again
/// needs nothing else to tell whether it is the right one and to finish it. On each new disk: the fingerprint
/// alone, which proves that this launch made the disk.
struct Mark {
    fingerprint: String,
    /// The devices of the new disks and what they hold.
    disks: Vec<(String, String)>,
}

impl Mark {
    fn on(instance: &Instance) -> Option<Self> {
        let mark = tags_of(instance.tags()).remove(tags::OP_LAUNCH)?;
        let mut words = mark.split(' ');
        let fingerprint = words.next()?.to_owned();
        let disks =
            words.filter_map(|w| w.split_once('=')).map(|(d, holds)| (d.to_owned(), holds.to_owned())).collect();
        Some(Self { fingerprint, disks })
    }
}

/// The mark on the machine, which has to be the one of this request. `None` when there is no mark.
fn ours(instance: &Instance, request: &LaunchRequest) -> Result<Option<Mark>> {
    let mark = Mark::on(instance);
    if mark.as_ref().is_some_and(|m| m.fingerprint != fingerprint(request)) {
        return Err(Error::Config(format!(
            "launch token {} was used for machine {} with other settings. Start the operation again under a new id",
            request.idempotency_token,
            instance.instance_id().unwrap_or("?")
        )));
    }
    Ok(mark)
}

/// The tags of the new machine: those of the old one, then those of the request.
fn new_tags(old: &Tags, request: &LaunchRequest) -> Tags {
    let mut tags = old.clone();
    // AWS reserves `aws:`. The marks of an operation belong to the old machine.
    tags.retain(|key, _| !key.starts_with("aws:") && !key.starts_with(tags::OP_PREFIX));
    tags.insert(tags::NAME.into(), request.name.clone());
    tags.extend(request.tags.clone());
    let roles = tags.get(tags::ROLES).cloned().unwrap_or_default();
    // A Keeper-only copy of a server must not claim the server's shard, and the other way round.
    for (role, keys) in [("server", &[tags::SHARD, tags::REPLICA][..]), ("keeper", &[tags::KEEPER_ID])] {
        if !roles.split('+').any(|r| r == role) {
            tags.retain(|key, _| !keys.contains(&key.as_str()) || request.tags.contains_key(key));
        }
    }
    tags
}

/// Everything about a disk that a new one should share.
fn like_volume(volume: &Volume) -> aws_sdk_ec2::types::builders::EbsBlockDeviceBuilder {
    let kind = volume.volume_type().cloned().unwrap_or(VolumeType::Gp3);
    // EC2 reports numbers for every type and refuses them in a request where they cannot be chosen.
    let general = matches!(kind, VolumeType::Gp3 | VolumeType::Gp3a);
    let choose_iops = general || matches!(kind, VolumeType::Io1 | VolumeType::Io2 | VolumeType::Io2a);
    let encrypted = volume.encrypted() == Some(true);
    EbsBlockDevice::builder()
        .volume_type(kind)
        .set_volume_size(volume.size())
        .set_iops(volume.iops().filter(|_| choose_iops))
        .set_throughput(volume.throughput().filter(|_| general))
        .set_encrypted(encrypted.then_some(true))
        .set_kms_key_id(volume.kms_key_id().filter(|_| encrypted).map(Into::into))
}

struct Protection {
    termination: bool,
    stop: bool,
}

impl Aws {
    pub(crate) async fn launch_copy(&self, request: &LaunchRequest) -> Result<Node> {
        let token = &request.idempotency_token;
        if token.is_empty()
            || token.len() > 64
            || !token.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        {
            return Err(Error::Config(format!(
                "{token:?} cannot be a launch token: use up to 64 letters, digits, - _ and ."
            )));
        }
        // An earlier run may have launched it and died before it could say so.
        if let Some(instance) = self.launched_with(token).await? {
            return self.finish(&instance, request).await;
        }
        let machine = match self.machine(&request.like).await {
            Err(Error::NotFound(what)) => return Err(Error::NotFound(format!("{what}, which should be copied,"))),
            machine => machine?,
        };
        let protection = self.protection(&request.like).await?;
        // Its disk is to move, and for that it has to stop. By then it is out of client traffic, too late to refuse.
        let server = request.tags.get(tags::ROLES).is_none_or(|roles| roles.contains("server"));
        if protection.stop && server && !request.new_data_disk {
            return Err(stop_protected(&request.like).into());
        }
        let credits = self.cpu_credits(&machine).await?;
        let image = self.image(request, &machine.instance).await?;
        let input = self.run_instances(request, &machine, &protection, &image)?.set_credit_specification(credits);
        let instance = match input.send().await {
            Ok(done) => done.instances.unwrap_or_default().pop(),
            Err(error) => {
                // Perhaps an earlier try did launch, and EC2 did not list it a moment ago. The old
                // machine may have changed since, or the new one be terminated, which makes EC2
                // refuse the same token.
                let maybe = may_pass(&error)
                    || matches!(error.code(), Some("IdempotentParameterMismatch" | "IdempotentInstanceTerminated"));
                let found = if maybe { self.launched_with_soon(token).await? } else { None };
                Some(found.ok_or_else(|| failed(format!("RunInstances like {}", request.like), &error))?)
            }
        };
        let instance = instance.ok_or_else(|| Error::Cloud {
            operation: format!("RunInstances like {}", request.like),
            message: "AWS answered without a machine. Run the command again: it finds the machine if there is one"
                .into(),
            retryable: true,
        })?;
        self.finish(&instance, request).await
    }

    async fn launched_with(&self, token: &str) -> Result<Option<Instance>> {
        let mut instances = self.instances(filter("client-token", [token.to_owned()])).await?.into_iter();
        match (instances.next(), instances.next()) {
            // AWS keeps tokens for each zone, so the same one works again in another zone.
            (Some(one), Some(other)) => Err(Error::Cloud {
                operation: format!("looking for the machine with launch token {token}"),
                message: format!(
                    "there are two, {} and {}. Terminate the one that is not needed",
                    one.instance_id().unwrap_or("?"),
                    other.instance_id().unwrap_or("?")
                ),
                retryable: false,
            }),
            (one, _) => Ok(one),
        }
    }

    async fn launched_with_soon(&self, token: &str) -> Result<Option<Instance>> {
        let mut wait = Wait::new("the machine of an earlier try", Duration::from_secs(20));
        loop {
            let found = self.launched_with(token).await?;
            if found.is_some() || wait.again("").await.is_err() {
                return Ok(found);
            }
        }
    }

    /// Check that the machine is the one that was asked for, and label its disks.
    async fn finish(&self, instance: &Instance, request: &LaunchRequest) -> Result<Node> {
        let id = NodeId::new(instance.instance_id().unwrap_or_default());
        let mut wait = Wait::new(format!("AWS to list machine {id} and its disks"), SHOWN);
        loop {
            let seen = match self.instance(&id).await {
                Ok(instance) if state(&instance) == Some(NodeState::Terminated) => {
                    let mark = ours(&instance, request)?;
                    let node = Machine { instance, volumes: BTreeMap::new(), kind: None }.node();
                    // AWS takes the tags off some time after the end.
                    return node.ok().filter(|_| mark.is_some()).ok_or_else(|| Error::Cloud {
                        operation: format!("finding the machine with launch token {}", request.idempotency_token),
                        message: format!("it is {id}, and it is terminated. Start the operation again under a new id"),
                        retryable: false,
                    });
                }
                Ok(instance) => match ours(&instance, request)? {
                    None => format!("the tag {} is not there", tags::OP_LAUNCH),
                    Some(mark) => match self.finish_disks(instance, &mark).await {
                        Ok(Ok(node)) => return Ok(node),
                        Ok(Err(seen)) => seen,
                        Err(error) => passing(error)?,
                    },
                },
                Err(Error::NotFound(_)) => "AWS does not list it".into(),
                Err(error) => passing(error)?,
            };
            wait.again(seen).await?;
        }
    }

    /// The inner error is what is not there yet.
    async fn finish_disks(&self, instance: Instance, mark: &Mark) -> Result<Result<Node, String>> {
        let listed = |device: &str| {
            let mut all = instance.block_device_mappings().iter();
            all.any(|m| m.device_name() == Some(device) && m.ebs().is_some_and(|e| e.volume_id().is_some()))
        };
        if let Some((missing, _)) = mark.disks.iter().find(|(device, _)| !listed(device)) {
            return Ok(Err(format!("disk {missing} is not there")));
        }
        let Some(machine) = self.with_disks(vec![instance]).await?.pop() else { return Ok(Err("it is gone".into())) };
        if let Some(open) = self.label_disks(&machine, mark).await? {
            return Ok(Err(open));
        }
        match machine.data_disks() {
            Ok(_) => machine.into_node().map(Ok),
            Err(why) => Ok(Err(why)),
        }
    }

    /// Finish the disks of a machine whose launch was interrupted. `None` when there is nothing left to
    /// do, or else what is not there yet.
    pub(crate) async fn finish_labels(&self, instance: Instance) -> Result<Option<String>> {
        let Some(mark) = Mark::on(&instance) else { return Ok(None) };
        match self.with_disks(vec![instance]).await?.pop() {
            Some(machine) => self.label_disks(&machine, &mark).await,
            None => Ok(None),
        }
    }

    /// Say of each disk that the launch made whether it holds data. One `RunInstances` gives all disks
    /// the same tags, so this cannot be done in the same request. Returns `None` when all of them were
    /// labelled before, or else what is not there yet: fresh labels show only in the next look.
    async fn label_disks(&self, machine: &Machine, mark: &Mark) -> Result<Option<String>> {
        let mut open = None;
        for mapping in machine.instance.block_device_mappings() {
            let Some((_, holds)) = mark.disks.iter().find(|(d, _)| mapping.device_name() == Some(d)) else { continue };
            let disk = mapping.ebs().and_then(|e| e.volume_id()).unwrap_or_default();
            let tags = machine.volumes.get(disk).map(|v| tags_of(v.tags())).unwrap_or_default();
            // All disks of a launch have tags from the start.
            if tags.is_empty() {
                open = Some(format!("AWS does not show the tags of disk {disk}"));
                continue;
            }
            // Somebody may have put another disk there since. What that one holds is not known here.
            if tags.contains_key(tags::DISK) || tags.get(tags::OP_LAUNCH) != Some(&mark.fingerprint) {
                continue;
            }
            let sent = self.ec2.create_tags().resources(disk).tags(tag(tags::DISK, holds)).send().await;
            match sent {
                // Normal for a few seconds after a launch.
                Err(e) if e.code() == Some("InvalidVolume.NotFound") => {}
                sent => drop(sent.map_err(|e| failed(format!("CreateTags {disk}"), &e))?),
            }
            open = Some(format!("disk {disk} has no tag {} yet", tags::DISK));
        }
        Ok(open)
    }

    async fn protection(&self, id: &NodeId) -> Result<Protection> {
        let ask = async |attribute: InstanceAttributeName| {
            let request = self.ec2.describe_instance_attribute().instance_id(id.as_str()).attribute(attribute);
            request.send().await.map_err(|e| failed_on("DescribeInstanceAttribute", id, &e))
        };
        let on = |value: Option<&AttributeBooleanValue>| value.and_then(AttributeBooleanValue::value) == Some(true);
        Ok(Protection {
            termination: on(ask(InstanceAttributeName::DisableApiTermination).await?.disable_api_termination()),
            stop: on(ask(InstanceAttributeName::DisableApiStop).await?.disable_api_stop()),
        })
    }

    /// How a machine of a burstable type pays for its bursts. The other types have no such setting.
    async fn cpu_credits(&self, machine: &Machine) -> Result<Option<CreditSpecificationRequest>> {
        if machine.kind.as_ref().and_then(|k| k.burstable_performance_supported()) != Some(true) {
            return Ok(None);
        }
        let id = machine.id();
        let found = self.ec2.describe_instance_credit_specifications().instance_ids(id.as_str()).send().await;
        let found = found.map_err(|e| failed_on("DescribeInstanceCreditSpecifications", &id, &e))?;
        let mode = found.instance_credit_specifications().iter().find_map(|c| c.cpu_credits());
        let mode = mode.ok_or_else(|| Error::Cloud {
            operation: format!("DescribeInstanceCreditSpecifications {id}"),
            message: "AWS does not say how the machine pays for CPU bursts".into(),
            retryable: true,
        })?;
        Ok(Some(CreditSpecificationRequest::builder().cpu_credits(mode).build()))
    }

    async fn image(&self, request: &LaunchRequest, like: &Instance) -> Result<Image> {
        let id = request.image.as_deref().or(like.image_id()).ok_or_else(|| no_machine(&request.like))?;
        let gone = || Error::NotFound(format!("image {id} for the new machine (give another one to use instead)"));
        let found = self.ec2.describe_images().image_ids(id).send().await.map_err(|e| match e.code() {
            Some("InvalidAMIID.NotFound" | "InvalidAMIID.Unavailable" | "InvalidAMIID.Malformed") => gone(),
            _ => failed(format!("DescribeImages {id}"), &e),
        })?;
        found.images.unwrap_or_default().pop().ok_or_else(gone)
    }

    fn run_instances(
        &self,
        request: &LaunchRequest,
        machine: &Machine,
        protection: &Protection,
        image: &Image,
    ) -> Result<RunInstancesFluentBuilder> {
        let like = &machine.instance;
        let refuse = |rule: &str, why: String, fix: &str| Error::from(Refusal::new(rule, why).with_fix(fix));
        let data = machine.data_disks().map_err(|why| {
            refuse("unknown-disks", format!("machine {} cannot be copied: {why}", request.like), "Tag its disks")
        })?;
        let tags = new_tags(&machine.tags(), request);
        Identity::read(&tags).map_err(|problems| {
            let why = format!("the new machine `{}` would have odd tags: {}", request.name, problems.join("; "));
            refuse("identity-tags", why, "Correct the tags on the machine to copy")
        })?;

        let is_data = |volume: &Volume| data.iter().any(|d| volume.volume_id() == Some(&d.id));
        let old_root = like.root_device_name().unwrap_or_default();
        // Another image may call its root disk something else.
        let new_root = image.root_device_name().unwrap_or(old_root);
        let mut disks = BTreeMap::new();
        let mut mark = vec![fingerprint(request)];
        for mapping in like.block_device_mappings() {
            let device = mapping.device_name().unwrap_or_default();
            let Some(volume) = mapping.ebs().and_then(|e| machine.volumes.get(e.volume_id()?)) else { continue };
            let is_root = device == old_root;
            if is_data(volume) && !is_root && !request.new_data_disk {
                continue;
            }
            if is_data(volume) && is_root && !request.new_data_disk {
                let why = format!("the data of machine {} is on its root disk, which cannot move", request.like);
                return Err(refuse("root-disk", why, "Copy the data from another replica"));
            }
            let device = if is_root { new_root } else { device };
            mark.push(format!("{device}={}", if is_data(volume) { "data" } else { NOT_DATA }));
            let mut disk = like_volume(volume).delete_on_termination(!is_data(volume));
            if is_root {
                let mut parts = image.block_device_mappings().iter().filter(|m| m.device_name() == Some(new_root));
                let least = parts.find_map(|m| m.ebs().and_then(|e| e.volume_size()));
                disk = disk.set_volume_size(volume.size().max(least));
            }
            let disk = BlockDeviceMapping::builder().device_name(device).ebs(disk.build()).build();
            disks.insert(device.to_owned(), disk);
        }
        // Disks of the image that the old machine does not have.
        for device in image.block_device_mappings().iter().filter_map(|m| m.device_name()) {
            let unwanted = || BlockDeviceMapping::builder().device_name(device).no_device("").build();
            disks.entry(device.to_owned()).or_insert_with(unwanted);
        }

        let about = |key: &str| !key.starts_with("keephouse:") || key == tags::CLUSTER;
        let shared: Vec<_> = tags.iter().filter(|(k, _)| about(k) && !k.starts_with(tags::OP_PREFIX)).collect();
        let shared: Vec<_> = shared.into_iter().map(|(k, v)| tag(k, v)).collect();
        let all = tags.iter().map(|(k, v)| tag(k, v)).chain([tag(tags::OP_LAUNCH, &mark.join(" "))]).collect();
        let on_disks = shared.iter().cloned().chain([tag(tags::OP_LAUNCH, &fingerprint(request))]).collect();
        let labels =
            [(ResourceType::Instance, all), (ResourceType::Volume, on_disks), (ResourceType::NetworkInterface, shared)];
        let labels =
            labels.map(|(kind, tags)| TagSpecification::builder().resource_type(kind).set_tags(Some(tags)).build());

        let mut run = self
            .ec2
            .run_instances()
            .client_token(&request.idempotency_token)
            .min_count(1)
            .max_count(1)
            .set_image_id(image.image_id().map(Into::into))
            .set_instance_type(like.instance_type().cloned())
            .set_key_name(like.key_name().map(Into::into))
            .set_ebs_optimized(like.ebs_optimized())
            .set_block_device_mappings(Some(disks.into_values().collect()))
            .network_interfaces(network_card(machine)?)
            .set_tag_specifications(Some(labels.into()))
            .disable_api_termination(protection.termination)
            .disable_api_stop(protection.stop);
        if !request.user_data.is_empty() {
            run = run.user_data(BASE64_STANDARD.encode(&request.user_data));
        }
        if let Some(arn) = like.iam_instance_profile().and_then(|p| p.arn()) {
            run = run.iam_instance_profile(IamInstanceProfileSpecification::builder().arn(arn).build());
        }
        if let Some(state) = like.monitoring().and_then(|m| m.state()) {
            let on = matches!(state, MonitoringState::Enabled | MonitoringState::Pending);
            run = run.monitoring(RunInstancesMonitoringEnabled::builder().enabled(on).build());
        }
        // Version 1 of the metadata service hands the machine's role to anyone who can make it fetch
        // a URL. SSM needs the service itself.
        let metadata = like.metadata_options();
        run = run.metadata_options(
            InstanceMetadataOptionsRequest::builder()
                .http_tokens(HttpTokensState::Required)
                .http_endpoint(InstanceMetadataEndpointState::Enabled)
                .set_http_put_response_hop_limit(metadata.and_then(|m| m.http_put_response_hop_limit()))
                .set_http_protocol_ipv6(metadata.and_then(|m| m.http_protocol_ipv6()).cloned())
                .set_instance_metadata_tags(metadata.and_then(|m| m.instance_metadata_tags()).cloned())
                .build(),
        );
        if let Some(names) = like.private_dns_name_options() {
            run = run.private_dns_name_options(
                PrivateDnsNameOptionsRequest::builder()
                    .set_hostname_type(names.hostname_type().cloned())
                    .set_enable_resource_name_dns_a_record(names.enable_resource_name_dns_a_record())
                    .set_enable_resource_name_dns_aaaa_record(names.enable_resource_name_dns_aaaa_record())
                    .build(),
            );
        }
        if let Some(recovery) = like.maintenance_options().and_then(|m| m.auto_recovery()) {
            let options = InstanceMaintenanceOptionsRequest::builder().auto_recovery(recovery.clone());
            run = run.maintenance_options(options.build());
        }
        if let Some(weight) = like.network_performance_options().and_then(|n| n.bandwidth_weighting()) {
            let options = InstanceNetworkPerformanceOptionsRequest::builder().bandwidth_weighting(weight.clone());
            run = run.network_performance_options(options.build());
        }
        // Several machine types refuse CPU options even when they name the default.
        let chosen = like.cpu_options().map(|c| (c.core_count(), c.threads_per_core()));
        let default = machine.kind.as_ref().and_then(|k| k.v_cpu_info());
        let default = default.map(|c| (c.default_cores(), c.default_threads_per_core()));
        if let Some((cores, threads)) = chosen.filter(|chosen| Some(*chosen) != default) {
            let options = CpuOptionsRequest::builder().set_core_count(cores).set_threads_per_core(threads);
            run = run.cpu_options(options.build());
        }
        Ok(run)
    }
}

/// Subnet and security groups have to be part of the interface as soon as there is one in the request.
fn network_card(machine: &Machine) -> Result<InstanceNetworkInterfaceSpecification> {
    let instance = &machine.instance;
    let card = instance.network_interfaces().iter().find(|n| device_index(n) == Some(0));
    let missing = || Error::Cloud {
        operation: format!("copying machine {}", machine.id()),
        message: "AWS does not describe its network interface".into(),
        retryable: true,
    };
    let card = card.ok_or_else(missing)?;
    // A stopped machine has no public address, so it cannot say whether it normally gets one. Then
    // the subnet decides.
    let running = state(instance) == Some(NodeState::Running);
    let ipv6 = i32::try_from(card.ipv6_addresses().len()).unwrap_or_default();
    Ok(InstanceNetworkInterfaceSpecification::builder()
        .device_index(0)
        .subnet_id(card.subnet_id().ok_or_else(missing)?)
        .set_groups(Some(card.groups().iter().filter_map(|g| g.group_id().map(Into::into)).collect()))
        .set_associate_public_ip_address(running.then(|| card.association().is_some()))
        .set_ipv6_address_count((ipv6 > 0).then_some(ipv6))
        .delete_on_termination(true)
        .build())
}
