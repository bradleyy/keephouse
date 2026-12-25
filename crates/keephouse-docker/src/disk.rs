//! Data disks, which can move from one container to another.
//!
//! The mounts of a container are fixed when it is made. So a node does not mount its disk itself but its *slot*: a
//! symbolic link, which Docker follows each time the container starts. A disk moves when two links change.
//!
//! The links and the disks are folders in one volume of the cluster, because a link that Docker follows must
//! not lead out of its volume:
//!
//! ```text
//! <cluster>-slots/links/<slot>        -> ../disks/<disk>, or ../empty/<slot>
//! <cluster>-slots/disks/<disk>/          the data
//! <cluster>-slots/nodes/<slot>/disk      where the link leads, in words, for people and for this crate
//! <cluster>-slots/empty/<slot>/          what the node has in place of a disk
//! <cluster>-slots/boot/<slot>/user-data  until the first boot of the node takes it away
//! ```
//!
//! A launch that dies before there is a container leaves its folders here until the cluster goes.
//!
//! Each disk also has an empty volume with its name, which says that the disk is there and how old it is. A volume with
//! driver options for each slot would need no such folders, but Kiri mounts such a volume once and never looks at the
//! options again (seen on 0.3.4).

use std::collections::BTreeMap;
use std::time::Duration;

use jiff::Timestamp;
use keephouse_core::{Error, Node, NodeId, Refusal, Result, tags};
use serde::Deserialize;
use uuid::Uuid;

use crate::command::{USUAL, docker, failure, remove, run};
use crate::container::{BASE, Container, HELPER, Slot, exists_for, inspect, one};
use crate::machine::{BOOT, neighbours, wait_up};

pub(crate) fn slots_volume(base: &str) -> String {
    format!("{base}-slots")
}

pub(crate) fn disk_volume(slot: &str) -> String {
    format!("{slot}-disk")
}

/// Make the empty volume that stands for a new disk.
pub(crate) async fn create(base: &str, slot: &str) -> Result<String> {
    let name = disk_volume(slot);
    let labels = [format!("{BASE}={base}"), format!("{}=data", tags::DISK)];
    docker(&["volume", "create", "--label", &labels[0], "--label", &labels[1], &name]).await?;
    Ok(name)
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Volume {
    name: String,
    created_at: Timestamp,
    labels: Option<BTreeMap<String, String>>,
}

/// Add what only the volumes know to the data disks of these nodes. A disk that is gone stays unknown.
pub(crate) async fn describe(nodes: &mut [Node]) -> Result<()> {
    let names: Vec<String> = nodes.iter().flat_map(|n| n.data_disks.iter().flatten()).map(|d| d.id.clone()).collect();
    let volumes: Vec<Volume> = inspect("volume", &names.iter().map(String::as_str).collect::<Vec<_>>()).await?;
    for disk in nodes.iter_mut().flat_map(|n| n.data_disks.iter_mut().flatten()) {
        if let Some(volume) = volumes.iter().find(|volume| volume.name == disk.id) {
            disk.created_at = Some(volume.created_at);
            // Nothing but `create` makes a disk, and it makes an empty one.
            disk.from_snapshot = Some(false);
        }
    }
    Ok(())
}

/// How a script about a slot and a disk begins, or a slot and `none`. The slot leads to `$folder` then.
const BEGIN: &str = r#"
set -eu
slot=$1 disk=$2
cd /slots
if [ "$disk" = none ]; then folder=empty/$slot; else folder=disks/$disk; fi
make_folder() { install -d -o clickhouse -g clickhouse -m 0750 "$folder"; }
"#;

/// The user data comes on stdin.
const PREPARE: &str = r#"
length=$3
mkdir -p boot links disks empty "nodes/$slot"
mkdir -m 0700 "boot/$slot"
umask 077
cat >"boot/$slot/user-data"
if [ "$(wc -c <"boot/$slot/user-data")" -ne "$length" ]; then echo 'the user data arrived cut short' >&2; exit 1; fi
make_folder
ln -s "../$folder" "links/$slot"
echo "$disk dies" >"nodes/$slot/disk"
"#;

/// Lay out what the first boot of a node needs, before there is a container: its new disk, if it gets
/// one, and its user data. A container that exists can then start whatever happens to the one who made
/// it. User data can hold secrets, so it is in no argument, label or variable.
pub(crate) async fn prepare(base: &str, image: &str, slot: &str, disk: Option<&str>, user_data: &str) -> Result<()> {
    let slots = slots_volume(base);
    if !exists_for(base, "volume", &slots).await? {
        docker(&["volume", "create", "--label", &format!("{BASE}={base}"), &slots]).await?;
    }
    let args = [slot, disk.unwrap_or("none"), &user_data.len().to_string()];
    in_slots(base, image, &format!("{BEGIN}{PREPARE}"), &args, user_data).await?;
    Ok(())
}

/// Prints the link of another node that has the disk by now, or nothing when the disk is gone.
const DISCARD: &str = r#"
exec 9>lock
flock 9
rm -rf "nodes/${slot:?}" "links/${slot:?}" "empty/${slot:?}" "boot/${slot:?}"
for link in links/*; do
  if [ "$(readlink "$link")" = "../$folder" ]; then echo "$link"; exit; fi
done
[ "$disk" = none ] || rm -rf "disks/${disk:?}"
"#;

/// Remove the folders of a node that is gone or did not come to be, and this disk with it. A disk that has moved to
/// another node stays.
pub(crate) async fn discard(base: &str, image: &str, slot: &str, disk: Option<&str>) -> Result<()> {
    let script = format!("{BEGIN}{DISCARD}");
    let holder = in_slots(base, image, &script, &[slot, disk.unwrap_or("none")], "").await?;
    match disk {
        Some(disk) if holder.is_empty() => remove(&["volume", "rm", "--force"], &[disk]).await,
        _ => Ok(()),
    }
}

/// Run a script next to the slots, in a container of its own.
async fn in_slots(base: &str, image: &str, script: &str, args: &[&str], stdin: &str) -> Result<String> {
    let all = beside_slots(base, image, script, args);
    let done = run(&all.iter().map(String::as_str).collect::<Vec<_>>(), Some(stdin.as_bytes()), USUAL).await?;
    if done.ok { Ok(String::from_utf8_lossy(&done.stdout).trim().into()) } else { Err(failure(&["run"], done.stderr)) }
}

/// The arguments of `docker` for that. The volume is at `/slots`.
pub(crate) fn beside_slots(base: &str, image: &str, script: &str, args: &[&str]) -> Vec<String> {
    let name = format!("{base}-slot-{}", Uuid::new_v4().simple());
    let label = format!("{HELPER}={base}");
    // The label is for `down`: when the cluster goes at this moment, Docker makes the volume once more. Kiri takes the
    // label only together with the driver.
    let slots = format!(
        "type=volume,source={},target=/slots,volume-driver=local,volume-label={BASE}={base}",
        slots_volume(base)
    );
    let mut all = vec!["run", "--rm", "--interactive", "--pull", "never", "--name", &name, "--network", "none"];
    // Docker keeps it when this process dies before the start, and then `down` has to find it.
    all.extend(["--label", &label, "--memory", "64m", "--mount", &slots]);
    all.extend(["--user", "root", "--entrypoint", "/bin/bash"]);
    all.extend([image, "-c", script, "kh"]);
    all.extend(args);
    all.into_iter().map(str::to_owned).collect()
}

enum SlotChange<'a> {
    Empty,
    /// A disk that was somewhere else before, unless one of these slots has it.
    Moved(&'a str, &'a [&'a str]),
}

/// Prints the name of the slot that has the disk already, or nothing when the change is made.
const CHANGE: &str = r#"
end=$3
shift 3
exec 9>lock
flock 9
for other; do
  if [ "$(readlink "links/$other" || true)" = "../$folder" ]; then echo "$other"; exit; fi
done
if [ "$disk" = none ]; then make_folder; fi
# The machine could not start any more with a link that leads nowhere.
if [ ! -d "$folder" ]; then echo "the data of disk $disk is gone" >&2; exit 1; fi
ln -sfn "../$folder" "links/$slot.new"
mv -fT "links/$slot.new" "links/$slot"
echo "$disk $end" >"nodes/$slot/new"
mv -f "nodes/$slot/new" "nodes/$slot/disk"
"#;

/// Change what the next start of a node mounts. Two changes never happen at the same time.
async fn change_slot(container: &Container, change: &SlotChange<'_>) -> Result<()> {
    let (disk, end, others): (_, _, &[&str]) = match change {
        SlotChange::Empty => ("none", "dies", &[]),
        SlotChange::Moved(disk, others) => (*disk, "keep", others),
    };
    let script = format!("{BEGIN}{CHANGE}");
    let args = [&[container.slot()?, disk, end], others].concat();
    let holder = in_slots(container.base(), &container.image, &script, &args, "").await?;
    if holder.is_empty() { Ok(()) } else { Err(in_use(disk, &holder)) }
}

fn in_use(disk: &str, holder: &str) -> Error {
    Refusal::new("disk-in-use", format!("{holder} has disk {disk}"))
        .with_fix("Stop that node and detach the disk from it first")
        .into()
}

/// Insist that `disk` is a disk of the cluster.
async fn check_disk(base: &str, disk: &str) -> Result<()> {
    let missing = || Error::NotFound(format!("disk {disk} in {base}"));
    // The name goes into a path and into the arguments of `docker`.
    let fits = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    if !disk.starts_with(|c: char| c.is_ascii_alphanumeric()) || !disk.chars().all(fits) {
        return Err(missing());
    }
    let volume = inspect::<Volume>("volume", &[disk]).await?.pop().ok_or_else(missing)?;
    let labels = volume.labels.unwrap_or_default();
    if labels.get(BASE).is_none_or(|b| b != base) || !labels.contains_key(tags::DISK) {
        return Err(missing());
    }
    Ok(())
}

pub(crate) fn unknown(container: &Container, why: &str) -> Refusal {
    Refusal::new("unknown-disks", format!("nobody knows which disk {} has: {why}", container.config.hostname))
        .with_fix("Try again when `kh local status` shows the node as healthy")
}

/// Nobody stops a node whose disk is not known.
pub(crate) async fn check_stop(container: &Container) -> Result<()> {
    let known = container.disks(&container.look().await?);
    known.map(drop).map_err(|why| unknown(container, &why).into())
}

pub(crate) async fn detach(id: &NodeId, disk: &str) -> Result<()> {
    let container = one(id).await?;
    check_disk(container.base(), disk).await?;
    let seen = container.look().await?;
    // Free, or on its new node already.
    if !container.may_use(&seen, disk) {
        return Ok(());
    }
    let name = &container.config.hostname;
    let running = |state: &str| {
        Refusal::new("machine-not-stopped", format!("{name} is {state}, so disk {disk} may be in use"))
            .with_fix("Stop the node first")
    };
    if !container.stopped() {
        return Err(running(&container.state.status).into());
    }
    // Emptying the slot could take another disk away.
    container.disks(&seen).map_err(|why| unknown(&container, &why))?;
    change_slot(&container, &SlotChange::Empty).await?;
    // Started since, it has the disk all the same.
    let now = one(id).await?;
    if now.stopped() { Ok(()) } else { Err(running(&now.state.status).into()) }
}

pub(crate) async fn attach(id: &NodeId, disk: &str) -> Result<()> {
    let container = one(id).await?;
    let (base, name) = (container.base(), &container.config.hostname);
    check_disk(base, disk).await?;
    let nodes = neighbours(base).await?;
    let mut others = nodes.iter().filter(|(node, _)| node.id != container.id);
    if let Some((holder, _)) = others.clone().find(|(node, seen)| node.uses(seen, disk)) {
        return Err(in_use(disk, &holder.config.hostname));
    }
    for (node, seen) in others.clone() {
        node.disks(seen).map_err(|why| unknown(node, &why))?;
    }
    let seen = container.look().await?;
    match &seen.slot {
        Some(Slot { disk: Some(own), .. }) if own != disk => {
            let why = format!("{name} has disk {own}, and a local node has room for one disk");
            return Err(Refusal::new("no-free-slot", why)
                .with_fix("Use a node that was launched without a disk")
                .into());
        }
        Some(Slot { disk: Some(_), keep: true }) => {}
        _ => {
            let others = others.by_ref().map(|(node, _)| node.slot()).collect::<Result<Vec<_>>>()?;
            change_slot(&container, &SlotChange::Moved(disk, &others)).await?;
        }
    }
    // Docker looks at the link only when it starts a container. A machine that is just starting may have the
    // disk already, and a second start could hit it in the middle of its user data.
    if one(id).await?.running() {
        wait_up(id, BOOT).await?;
    }
    let now = one(id).await?;
    if !now.stopped() && !has(&now, disk).await? {
        docker(&["restart", &now.id]).await?;
        wait_up(id, BOOT).await?;
    }
    if has(&one(id).await?, disk).await? {
        return Ok(());
    }
    Err(Error::Cloud {
        operation: format!("attach disk {disk} to {name}"),
        message: "the node does not have it, so something else changed the node at the same time. Try again".into(),
        retryable: true,
    })
}

async fn has(container: &Container, disk: &str) -> Result<bool> {
    let disks = container.disks(&container.look().await?);
    Ok(disks.is_ok_and(|disks| disks.iter().any(|d| d.id == disk && !d.dies_with_node)))
}

/// Give up waiting after `timeout`. Docker finishes what it has begun, and calling again goes on from there.
pub(crate) async fn within<T>(timeout: Duration, what: String, work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(timeout, work).await.unwrap_or(Err(Error::Timeout { what, after: timeout }))
}
