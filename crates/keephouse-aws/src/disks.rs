//! Moving a network disk from one machine to another.
//!
//! Neither request takes a token, so each one is sent only after a look at the disk, and what the
//! disk looks like afterwards decides whether it worked.

use std::time::Duration;

use aws_sdk_ec2::error::ProvideErrorMetadata as _;
use aws_sdk_ec2::types::{
    EbsInstanceBlockDeviceSpecification, Instance, InstanceBlockDeviceMappingSpecification, Volume, VolumeAttachment,
    VolumeAttachmentState,
};
use keephouse_core::{Error, NodeId, NodeState, Refusal, Result};
use tokio::time::Instant;

use crate::Aws;
use crate::client::{failed, failed_on, no_machine};
use crate::machine::{LOCAL_DISKS, state, state_and_reason};
use crate::wait::{Wait, passing};

/// The attachment that says where the disk is now, or is going to.
fn attachment(volume: &Volume) -> Option<&VolumeAttachment> {
    volume.attachments().iter().find(|a| a.state() != Some(&VolumeAttachmentState::Detached))
}

fn holder(volume: &Volume) -> Option<&str> {
    attachment(volume).map(|a| a.instance_id().unwrap_or("an unknown machine"))
}

fn describe(volume: &Volume) -> String {
    let state = |a: &VolumeAttachment| a.state().map_or("unknown", VolumeAttachmentState::as_str).to_owned();
    match attachment(volume) {
        Some(a) => format!("it is {} on {}", state(a), a.instance_id().unwrap_or("an unknown machine")),
        None => format!("it is {}", volume.state().map_or("unknown", |s| s.as_str())),
    }
}

impl Aws {
    async fn volume(&self, disk: &str) -> Result<Volume> {
        if disk == LOCAL_DISKS {
            let why = "instance-store disks are part of their machine and cannot be moved";
            return Err(Refusal::new("local-disk", why).with_fix("Copy the data from another replica").into());
        }
        let found = self.ec2.describe_volumes().volume_ids(disk).send().await.map_err(|e| match e.code() {
            Some("InvalidVolume.NotFound" | "InvalidParameterValue" | "InvalidVolumeID.Malformed") => {
                Error::NotFound(format!("disk {disk}"))
            }
            _ => failed(format!("DescribeVolumes {disk}"), &e),
        })?;
        let volume = found.volumes.unwrap_or_default().pop().ok_or_else(|| Error::NotFound(format!("disk {disk}")))?;
        if volume.multi_attach_enabled() == Some(true) || volume.attachments().len() > 1 {
            let why = format!("disk {disk} can be attached to several machines at once");
            return Err(Refusal::new("shared-disk", why).with_fix("Move it by hand").into());
        }
        Ok(volume)
    }

    pub(crate) async fn take_disk_off(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        let volume = self.volume(disk).await?;
        // Free, or on its new machine already.
        if holder(&volume) != Some(id.as_str()) {
            return Ok(());
        }
        let instance = self.instance(id).await?;
        let mut doubt = match state(&instance) {
            // AWS frees the disks of such a machine by itself.
            Some(NodeState::Terminated) => Doubt(None),
            Some(NodeState::Stopped) => {
                if attachment(&volume).and_then(|a| a.device()) == instance.root_device_name() {
                    let why = format!("disk {disk} is the root disk of machine {id}");
                    return Err(Refusal::new("root-disk", why).with_fix("Copy the data from another replica").into());
                }
                // Never forced: that can damage the file system.
                let sent = self.ec2.detach_volume().volume_id(disk).instance_id(id.as_str()).send().await;
                Doubt::about(sent.err().map(|e| failed(format!("DetachVolume {disk} from {id}"), &e)))
            }
            _ => {
                let why = format!("machine {id} is {}, so disk {disk} may be in use", state_and_reason(&instance));
                return Err(Refusal::new("machine-not-stopped", why).with_fix("Stop the machine first").into());
            }
        };
        let mut wait = Wait::new(format!("disk {disk} to be detached from {id}"), timeout);
        loop {
            let seen = match self.volume(disk).await {
                Ok(volume) if holder(&volume) != Some(id.as_str()) => return Ok(()),
                Ok(volume) => {
                    let moves =
                        attachment(&volume).is_some_and(|a| a.state() != Some(&VolumeAttachmentState::Attached));
                    doubt.look(moves)?;
                    describe(&volume)
                }
                Err(error) => passing(error)?,
            };
            wait.again(seen).await.map_err(|late| doubt.or(late))?;
        }
    }

    pub(crate) async fn put_disk_on(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        let volume = self.volume(disk).await?;
        let instance = self.instance(id).await?;
        if state(&instance) == Some(NodeState::Terminated) {
            return Err(no_machine(id));
        }
        let zone = instance.placement().and_then(|p| p.availability_zone());
        if volume.availability_zone() != zone {
            let [disk_zone, zone] = [volume.availability_zone(), zone].map(|z| z.unwrap_or("an unknown zone"));
            let why =
                format!("disk {disk} is in {disk_zone} and machine {id} in {zone}, and a disk cannot change zones");
            return Err(Refusal::new("other-zone", why).with_fix(format!("Use a machine in {disk_zone}")).into());
        }
        let taken = |volume: &Volume| {
            let why = format!("disk {disk} is not free for machine {id}: {}", describe(volume));
            Error::from(Refusal::new("disk-in-use", why).with_fix("Detach it from that machine first"))
        };
        let mut doubt = Doubt::about(match holder(&volume) {
            // On this machine already, or on another one. The loop below tells.
            Some(_) => None,
            None => {
                let device = free_device(&instance)
                    .ok_or_else(|| Refusal::new("no-device-name", format!("machine {id} has no free disk name")))?;
                let request = self.ec2.attach_volume().volume_id(disk).instance_id(id.as_str()).device(device);
                request.send().await.err().map(|e| failed(format!("AttachVolume {disk} to {id}"), &e))
            }
        });
        let mut wait = Wait::new(format!("disk {disk} to be attached to {id}"), timeout);
        loop {
            let seen = match self.volume(disk).await {
                Ok(volume) => match attachment(&volume) {
                    Some(a) if a.instance_id() != Some(id.as_str()) => return Err(taken(&volume)),
                    Some(a) if a.state() == Some(&VolumeAttachmentState::Attached) => break,
                    trace => {
                        doubt.look(trace.is_some())?;
                        describe(&volume)
                    }
                },
                Err(error) => passing(error)?,
            };
            wait.again(seen).await.map_err(|late| doubt.or(late))?;
        }
        self.keep_disk(id, disk, timeout).await
    }

    /// Make sure that the disk outlives the machine.
    async fn keep_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        let mut wait = Wait::new(format!("disk {disk} to outlive machine {id}"), timeout);
        loop {
            let instance = self.instance(id).await?;
            let mut mappings = instance.block_device_mappings().iter();
            let Some(mapping) = mappings.find(|m| m.ebs().and_then(|e| e.volume_id()) == Some(disk)) else {
                wait.again("the machine does not list the disk").await?;
                continue;
            };
            if mapping.ebs().and_then(|e| e.delete_on_termination()) == Some(false) {
                return Ok(());
            }
            let keep = EbsInstanceBlockDeviceSpecification::builder().delete_on_termination(false).build();
            let keep = InstanceBlockDeviceMappingSpecification::builder()
                .set_device_name(mapping.device_name().map(Into::into))
                .ebs(keep)
                .build();
            let request = self.ec2.modify_instance_attribute().instance_id(id.as_str()).block_device_mappings(keep);
            let call = format!("ModifyInstanceAttribute to keep disk {disk} after the end of");
            request.send().await.map_err(|e| failed_on(&call, id, &e))?;
            wait.again("it is set to be deleted together with the machine").await?;
        }
    }
}

/// A request to move a disk that AWS answered with an error, and until when that may be untrue: the
/// request may have worked and its answer got lost, and then a second one fails. When the disk moves,
/// it did work. When it still does not after a short while, the error is real.
struct Doubt(Option<(Error, Instant)>);

impl Doubt {
    fn about(error: Option<Error>) -> Self {
        Self(error.map(|error| (error, Instant::now() + Duration::from_secs(10))))
    }

    /// # Errors
    /// The error, once it is certain.
    fn look(&mut self, moves: bool) -> Result<()> {
        if moves {
            self.0 = None;
        }
        self.0.take_if(|(_, until)| Instant::now() >= *until).map_or(Ok(()), |(error, _)| Err(error))
    }

    /// What to say when the time is over.
    fn or(&mut self, late: Error) -> Error {
        self.0.take().map_or(late, |(error, _)| error)
    }
}

/// Current machine types ignore the name, and the node finds the disk by its id. EC2 recommends
/// `/dev/sdf` to `/dev/sdp`.
fn free_device(instance: &Instance) -> Option<String> {
    let taken = |name: &str| instance.block_device_mappings().iter().any(|m| m.device_name() == Some(name));
    ('f'..='p').map(|letter| format!("/dev/sd{letter}")).find(|name| !taken(name))
}
