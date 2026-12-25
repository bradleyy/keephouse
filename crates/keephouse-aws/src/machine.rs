//! Instances as nodes: listing them, reading their disks, and changing one of them.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use aws_sdk_ec2::error::ProvideErrorMetadata as _;
use aws_sdk_ec2::primitives::DateTime;
use aws_sdk_ec2::types::{
    AttributeBooleanValue, Filter, Instance, InstanceStateName, InstanceType, InstanceTypeInfo, Tag, Volume,
};
use keephouse_core::exec::{NodeExec as _, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::identity::{Identity, Tags};
use keephouse_core::{
    ClusterName, DataDisk, DiskKind, Error, Node, NodeId, NodeState, Refusal, Result, Topology, tags,
};

use crate::Aws;
use crate::client::{failed, failed_on, may_pass, no_machine};
use crate::wait::{Wait, passing};

/// Value of [`tags::DISK`] on a disk that holds no ClickHouse or Keeper data, such as the root disk.
pub(crate) const NOT_DATA: &str = "other";
/// Instance-store disks have no id of their own in EC2.
pub(crate) const LOCAL_DISKS: &str = "instance-store";
const AUTO_SCALING_GROUP: &str = "aws:autoscaling:groupName";
/// How long EC2 may deny that something exists right after it was made.
const SETTLE: Duration = Duration::from_secs(15);

/// An instance together with what EC2 says about its type and disks.
pub(crate) struct Machine {
    pub instance: Instance,
    pub volumes: BTreeMap<String, Volume>,
    /// `None` when EC2 does not describe the type.
    pub kind: Option<InstanceTypeInfo>,
}

pub(crate) fn tags_of(list: &[Tag]) -> Tags {
    list.iter().filter_map(|t| Some((t.key()?.to_owned(), t.value().unwrap_or_default().to_owned()))).collect()
}

pub(crate) fn tag(key: &str, value: &str) -> Tag {
    Tag::builder().key(key).value(value).build()
}

pub(crate) fn filter(name: impl Into<String>, values: impl IntoIterator<Item = String>) -> Filter {
    Filter::builder().name(name).set_values(Some(values.into_iter().collect())).build()
}

/// `None` for a state that this version of keephouse does not know.
pub(crate) fn state(instance: &Instance) -> Option<NodeState> {
    Some(match instance.state()?.name()? {
        InstanceStateName::Pending => NodeState::Pending,
        InstanceStateName::Running => NodeState::Running,
        InstanceStateName::Stopping => NodeState::Stopping,
        InstanceStateName::Stopped => NodeState::Stopped,
        // There is no way back from `shutting-down`.
        InstanceStateName::ShuttingDown | InstanceStateName::Terminated => NodeState::Terminated,
        _ => return None,
    })
}

/// EC2's own word for the state, and its reason, such as an encryption key it cannot use.
pub(crate) fn state_and_reason(instance: &Instance) -> String {
    let state = instance.state().and_then(|s| s.name()).map_or("unknown", InstanceStateName::as_str);
    match instance.state_reason() {
        Some(reason) => format!("{state}: {} ({})", reason.message().unwrap_or("-"), reason.code().unwrap_or("-")),
        None => state.to_owned(),
    }
}

fn time(at: &DateTime) -> Option<jiff::Timestamp> {
    jiff::Timestamp::new(at.secs(), i32::try_from(at.subsec_nanos()).ok()?).ok()
}

/// Whether the disk began as a copy of a snapshot or of another disk. EC2 names an empty snapshot for a disk
/// that began empty. When it names none at all, nobody knows.
fn is_copy(volume: &Volume) -> Option<bool> {
    let from = |source: Option<&str>| source.map(|id| !id.is_empty());
    if from(volume.source_volume_id()) == Some(true) { Some(true) } else { from(volume.snapshot_id()) }
}

impl Machine {
    pub fn id(&self) -> NodeId {
        NodeId::new(self.instance.instance_id().unwrap_or_default())
    }

    pub fn tags(&self) -> Tags {
        tags_of(self.instance.tags())
    }

    pub fn auto_scaling_refusal(&self) -> Option<Refusal> {
        let group = self.tags().remove(AUTO_SCALING_GROUP)?;
        Some(
            Refusal::new(
                "auto-scaling-group",
                format!(
                    "machine {} belongs to Auto Scaling group `{group}`, which replaces machines by itself",
                    self.id()
                ),
            )
            .with_fix("Detach it from the group first, and lower the group's desired capacity by one"),
        )
    }

    pub fn data_disks(&self) -> Result<Vec<DataDisk>, String> {
        if state(&self.instance) == Some(NodeState::Terminated) {
            return Err("the machine is terminated".into());
        }
        let mut data = Vec::new();
        let mut root_is_labelled = false;
        for mapping in self.instance.block_device_mappings() {
            let device = mapping.device_name().unwrap_or_default();
            let Some(ebs) = mapping.ebs() else { continue };
            let id = ebs.volume_id().unwrap_or_default();
            let Some(volume) = self.volumes.get(id) else {
                return Err(format!("AWS does not describe disk {id}"));
            };
            let is_root = self.instance.root_device_name() == Some(device);
            match tags_of(volume.tags()).get(tags::DISK).map(String::as_str) {
                Some("data") => data.push(DataDisk {
                    id: id.to_owned(),
                    kind: DiskKind::Network,
                    dies_with_node: ebs.delete_on_termination().unwrap_or(true),
                    created_at: volume.create_time().and_then(time),
                    from_snapshot: is_copy(volume),
                }),
                Some(NOT_DATA) => root_is_labelled |= is_root,
                None if is_root => {}
                seen => {
                    let seen = seen.map_or_else(|| "is missing".to_owned(), |v| format!("is {v:?}"));
                    return Err(format!(
                        "tag {} on disk {id} ({device}) {seen}: set it to `data`, or to `{NOT_DATA}` when the disk \
                         holds no ClickHouse or Keeper data",
                        tags::DISK
                    ));
                }
            }
        }
        let has_local = self.kind.as_ref().and_then(InstanceTypeInfo::instance_storage_supported);
        match has_local {
            // Such a disk cannot carry a tag, so it always counts as holding data.
            Some(true) => {
                data.push(DataDisk {
                    id: LOCAL_DISKS.into(),
                    kind: DiskKind::Local,
                    dies_with_node: true,
                    created_at: None,
                    from_snapshot: Some(false),
                });
            }
            Some(false) => {}
            None => return Err("AWS does not say whether this machine type has disks of its own".into()),
        }
        if data.is_empty() && !root_is_labelled {
            return Err(format!("no disk has the tag {} = data", tags::DISK));
        }
        Ok(data)
    }

    /// # Errors
    /// What is wrong with the identity tags.
    pub fn node(&self) -> Result<Node, Vec<String>> {
        let tags = self.tags();
        let identity = Identity::read(&tags)?;
        let instance = &self.instance;
        let state =
            state(instance).ok_or_else(|| vec![format!("its state is {}", state_and_reason(&self.instance))])?;
        let id = self.id();
        Ok(Node {
            name: tags.get(tags::NAME).filter(|n| !n.is_empty()).cloned().unwrap_or_else(|| id.to_string()),
            id,
            cluster: identity.cluster,
            roles: identity.roles,
            shard: identity.shard,
            replica: identity.replica,
            keeper_id: identity.keeper_id,
            host: identity.host,
            address: instance.private_ip_address().map(Into::into),
            phase: identity.phase,
            operation: identity.operation,
            data_disks: self.data_disks().ok(),
            zone: instance.placement().and_then(|p| p.availability_zone()).map(Into::into),
            machine_type: instance.instance_type().map(|t| t.as_str().to_owned()),
            image: instance.image_id().map(Into::into),
            state,
            launched_at: instance.launch_time().and_then(time),
            tags,
        })
    }

    /// [`Machine::node`] for a caller that named this machine.
    pub fn into_node(self) -> Result<Node> {
        self.node().map_err(|problems| Error::Refused(vec![odd_tags(&self, &problems)]))
    }
}

fn odd_tags(machine: &Machine, problems: &[String]) -> Refusal {
    let name = machine.tags().remove(tags::NAME).map(|n| format!(" ({n})")).unwrap_or_default();
    Refusal::new("identity-tags", format!("machine {}{name}: {}", machine.id(), problems.join("; "))).with_fix(format!(
        "Correct the tags on the machine. If it is no node of the cluster, take its {} tag away",
        tags::CLUSTER
    ))
}

pub(crate) fn stop_protected(id: &NodeId) -> Refusal {
    Refusal::new("stop-protection", format!("AWS protects machine {id} against being stopped"))
        .with_fix("Turn off its stop protection")
}

impl Aws {
    /// Instances that match, page by page.
    pub(crate) async fn instances(&self, wanted: Filter) -> Result<Vec<Instance>> {
        let mut instances = Vec::new();
        let mut pages = self.ec2.describe_instances().filters(wanted).into_paginator().page_size(200).send();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| failed("DescribeInstances", &e))?;
            instances.extend(
                page.reservations.unwrap_or_default().into_iter().flat_map(|r| r.instances.unwrap_or_default()),
            );
        }
        Ok(instances)
    }

    /// One instance, read now. Terminated ones are listed for about an hour.
    pub(crate) async fn instance(&self, id: &NodeId) -> Result<Instance> {
        let found = self.ec2.describe_instances().instance_ids(id.as_str()).send().await;
        let found = found.map_err(|e| failed_on("DescribeInstances", id, &e))?;
        let mut instances =
            found.reservations.unwrap_or_default().into_iter().flat_map(|r| r.instances.unwrap_or_default());
        instances.next().ok_or_else(|| no_machine(id))
    }

    /// `NotFound` when it is terminated: nothing more can be done with it.
    pub(crate) async fn machine(&self, id: &NodeId) -> Result<Machine> {
        let instance = self.instance(id).await?;
        if state(&instance) == Some(NodeState::Terminated) {
            return Err(no_machine(id));
        }
        self.with_disks(vec![instance]).await?.pop().ok_or_else(|| no_machine(id))
    }

    /// The same instances, with their disks and types.
    pub(crate) async fn with_disks(&self, instances: Vec<Instance>) -> Result<Vec<Machine>> {
        let living = |i: &&Instance| i.state().and_then(|s| s.name()) != Some(&InstanceStateName::Terminated);
        let ids: Vec<_> = instances.iter().filter(living).filter_map(|i| i.instance_id().map(str::to_owned)).collect();
        let kinds: BTreeSet<_> = instances.iter().filter_map(|i| i.instance_type().cloned()).collect();

        let mut volumes = BTreeMap::new();
        // EC2 takes 200 values in one filter, and 100 machine types in one request.
        for ids in ids.chunks(200) {
            let attached = filter("attachment.instance-id", ids.iter().cloned());
            let mut found =
                self.ec2.describe_volumes().filters(attached).into_paginator().page_size(500).items().send();
            while let Some(volume) = found.next().await {
                let volume = volume.map_err(|e| failed("DescribeVolumes", &e))?;
                volumes.insert(volume.volume_id().unwrap_or_default().to_owned(), volume);
            }
        }
        let mut types: BTreeMap<InstanceType, InstanceTypeInfo> = BTreeMap::new();
        for kinds in kinds.into_iter().collect::<Vec<_>>().chunks(100) {
            let mut found = self
                .ec2
                .describe_instance_types()
                .set_instance_types(Some(kinds.to_vec()))
                .into_paginator()
                .items()
                .send();
            while let Some(info) = found.next().await {
                let info = info.map_err(|e| failed("DescribeInstanceTypes", &e))?;
                types.extend(info.instance_type().cloned().map(|kind| (kind, info)));
            }
        }
        let machine = |instance: Instance| {
            let of = |v: &Volume| v.attachments().iter().any(|a| a.instance_id() == instance.instance_id());
            Machine {
                volumes: volumes.iter().filter(|(_, v)| of(v)).map(|(id, v)| (id.clone(), v.clone())).collect(),
                kind: instance.instance_type().and_then(|kind| types.get(kind)).cloned(),
                instance,
            }
        };
        Ok(instances.into_iter().map(machine).collect())
    }

    /// Every instance with the tag of this cluster, terminated ones included.
    pub(crate) async fn instances_of(&self, cluster: &str) -> Result<Vec<Instance>> {
        let mut found = self.instances(filter(format!("tag:{}", tags::CLUSTER), [cluster.to_owned()])).await?;
        // EC2 reads `*` and `?` in a filter as wildcards.
        found.retain(|i| tags_of(i.tags()).get(tags::CLUSTER).is_some_and(|tag| tag == cluster));
        Ok(found)
    }

    pub(crate) async fn read_topology(&self, cluster: &ClusterName) -> Result<Topology> {
        let mut nodes = Vec::new();
        let mut refusals = Vec::new();
        for machine in self.with_disks(self.instances_of(cluster.as_str()).await?).await? {
            match machine.node() {
                Ok(node) => {
                    if let Err(why) = machine.data_disks() {
                        tracing::debug!(node = %node.id, why, "the data disks are not known");
                    }
                    nodes.push(node);
                }
                // Somebody got rid of a machine with bad tags. It must not block the others.
                Err(problems) if state(&machine.instance) == Some(NodeState::Terminated) => {
                    tracing::debug!(machine = %machine.id(), ?problems, "left out a terminated machine");
                }
                Err(problems) => refusals.push(odd_tags(&machine, &problems)),
            }
        }
        if !refusals.is_empty() {
            return Err(Error::Refused(refusals));
        }
        nodes.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));
        Ok(Topology { cluster: cluster.clone(), nodes })
    }

    pub(crate) async fn wait_until_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node> {
        let mut wait = Wait::new(format!("machine {id} to run and to take commands"), timeout);
        loop {
            let seen = match self.instance(id).await {
                Ok(instance) => match state(&instance) {
                    // The run that launched it may have ended before it could say what the disks hold.
                    Some(NodeState::Running) => match self.finish_labels(instance).await {
                        Ok(None) => break,
                        Ok(Some(open)) => open,
                        Err(error) => passing(error)?,
                    },
                    Some(NodeState::Pending) | None => state_and_reason(&instance),
                    Some(_) => {
                        return Err(Error::Cloud {
                            operation: format!("starting machine {id}"),
                            message: format!("it does not run. AWS says {}", state_and_reason(&instance)),
                            retryable: false,
                        });
                    }
                },
                Err(Error::NotFound(_)) => "AWS does not list it".into(),
                Err(error) => passing(error)?,
            };
            wait.again(seen).await?;
        }
        let node = self.machine(id).await?.into_node()?;
        // Being listed as online in SSM is a memory of the last contact. Only an answer is proof.
        let hello = Script::new("see whether the machine takes commands", "true");
        let mut seen = "no answer".to_owned();
        // The script does nothing, so it is safe to walk away from it.
        while let Ok(answer) = tokio::time::timeout(wait.left(), self.run(&node, &hello)).await {
            let Err(error) = answer else { return self.machine(id).await?.into_node() };
            seen = error.to_string();
            wait.again(&seen).await?;
        }
        Err(wait.over(seen))
    }

    pub(crate) async fn write_tags(&self, id: &NodeId, tags: &Tags) -> Result<()> {
        let request = self.ec2.create_tags().resources(id.as_str());
        let request = request.set_tags(Some(tags.iter().map(|(k, v)| tag(k, v)).collect()));
        let mut wait = Wait::new(format!("AWS to tag {id}"), SETTLE);
        loop {
            let Err(e) = request.clone().send().await else { return Ok(()) };
            // Normal for a few seconds after a launch, and while somebody else changes the same tags.
            let is_early = matches!(e.code(), Some("InvalidInstanceID.NotFound" | "ConcurrentTagAccess"));
            if !is_early || wait.again("").await.is_err() {
                return Err(failed_on("CreateTags", id, &e));
            }
        }
    }

    pub(crate) async fn stop_machine(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        let machine = self.machine(id).await?;
        if state(&machine.instance) != Some(NodeState::Stopped) {
            let mut no = Vec::from_iter(machine.auto_scaling_refusal());
            let fix = "Leave the machine running, or move its data to another replica first";
            match machine.data_disks() {
                Ok(disks) if disks.iter().all(|d| d.kind == DiskKind::Network) => {}
                Ok(_) => no.push(
                    Refusal::new("local-disk", format!("stopping machine {id} would erase its instance-store disks"))
                        .with_fix(fix),
                ),
                Err(why) => no.push(
                    Refusal::new(
                        "unknown-disks",
                        format!("it is not known what stopping machine {id} would erase: {why}"),
                    )
                    .with_fix("Tag its disks"),
                ),
            }
            if !no.is_empty() {
                return Err(Error::Refused(no));
            }
            let sent = self.ec2.stop_instances().instance_ids(id.as_str()).send().await;
            if let Err(e) = sent {
                if e.code() == Some("OperationNotPermitted") {
                    return Err(stop_protected(id).into());
                }
                // The request may have worked and its answer got lost.
                if !matches!(state(&self.instance(id).await?), Some(NodeState::Stopping | NodeState::Stopped)) {
                    return Err(failed_on("StopInstances", id, &e));
                }
            }
        }
        let mut wait = Wait::new(format!("machine {id} to stop"), timeout);
        loop {
            let seen = match self.instance(id).await {
                Ok(instance) => match state(&instance) {
                    Some(NodeState::Stopped) => return Ok(()),
                    Some(NodeState::Terminated) => return Err(no_machine(id)),
                    _ => state_and_reason(&instance),
                },
                Err(error) => passing(error)?,
            };
            wait.again(seen).await?;
        }
    }

    pub(crate) async fn destroy(&self, permit: RemovalPermit) -> Result<()> {
        let machine = self.machine(permit.node()).await?;
        let mut no = Vec::from_iter(machine.auto_scaling_refusal());
        let tag = machine.tags().remove(tags::CLUSTER);
        if tag.as_deref() != Some(permit.cluster().as_str()) {
            let tag = tag.map_or_else(|| "no cluster".to_owned(), |t| format!("cluster `{t}`"));
            no.push(
                Refusal::new(
                    "wrong-cluster",
                    format!("machine {} is tagged for {tag}, not for cluster `{}`", permit.node(), permit.cluster()),
                )
                .with_fix("Check --cluster and the cluster tag on the machine"),
            );
        }
        if !no.is_empty() {
            return Err(Error::Refused(no));
        }

        // Afterwards AWS no longer says which address the machine had.
        let groups = self.target_groups(&machine.instance, &[]).await?;

        // Nothing but the destruction itself may come after this line.
        let id = permit.redeem()?;
        let mut unlocked = Vec::new();
        let mut protections = ["termination protection", "stop protection"].into_iter();
        let mut wait = Wait::new(format!("AWS to let go of machine {id}"), SETTLE);
        let error = loop {
            let sent = self.ec2.terminate_instances().instance_ids(id.as_str()).send().await;
            let Err(e) = sent else { break None };
            let error = failed_on("TerminateInstances", &id, &e);
            if e.code() != Some("OperationNotPermitted") {
                break Some(error);
            }
            let Some(protection) = protections.next() else {
                // Protection that was turned off can hold for some seconds more.
                match wait.again("").await {
                    Ok(()) => continue,
                    Err(_) => break Some(error),
                }
            };
            // Stop protection keeps a machine from being terminated as well.
            let off = AttributeBooleanValue::builder().value(false).build();
            let change = self.ec2.modify_instance_attribute().instance_id(id.as_str());
            let change = if protection == "stop protection" {
                change.disable_api_stop(off)
            } else {
                change.disable_api_termination(off)
            };
            if let Err(e) = change.send().await {
                let error = failed_on(&format!("ModifyInstanceAttribute to turn off {protection} of"), &id, &e);
                if may_pass(&e) {
                    unlocked.push(format!("perhaps {protection}"));
                }
                return Err(unprotected(error, &unlocked));
            }
            unlocked.push(protection.to_owned());
        };
        self.see_it_go(&id, error).await.map_err(|e| unprotected(e, &unlocked))?;
        // A target group goes on checking the address, and would send clients to whoever gets it next.
        self.deregister(&id, &groups).await.map_err(|e| match e {
            Error::Cloud { operation, message, .. } => Error::Cloud {
                operation,
                message: format!("{message}. The machine is terminated. Take it out of the target group by hand"),
                retryable: false,
            },
            other => other,
        })
    }

    /// Wait until the machine is gone. `refused` is an error that AWS answered to the request. It
    /// counts unless the request worked all the same, and only its answer got lost.
    async fn see_it_go(&self, id: &NodeId, mut refused: Option<Error>) -> Result<()> {
        let mut wait = Wait::new(format!("machine {id} to go away"), Duration::from_secs(60));
        loop {
            let seen = match self.instance(id).await {
                Err(Error::NotFound(_)) => return Ok(()),
                Ok(instance) if state(&instance) == Some(NodeState::Terminated) => return Ok(()),
                Ok(instance) => match refused.take() {
                    Some(error) => return Err(error),
                    None => state_and_reason(&instance),
                },
                Err(look) => passing(look).map_err(|look| refused.take().unwrap_or(look))?,
            };
            wait.again(seen).await.map_err(|late| refused.take().unwrap_or(late))?;
        }
    }
}

/// Add to an error which protection of the machine is off now.
fn unprotected(error: Error, unlocked: &[String]) -> Error {
    if unlocked.is_empty() {
        return error;
    }
    let and = format!("kh turned off its {}. Turn it on again if the machine is to stay", unlocked.join(" and "));
    match error {
        Error::Cloud { operation, message, retryable } => {
            Error::Cloud { operation, message: format!("{message}. {and}"), retryable }
        }
        Error::Timeout { what, after } => Error::Timeout { what: format!("{what}. {and}"), after },
        other => other,
    }
}
