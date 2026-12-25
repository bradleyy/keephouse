//! Data disks, which can move from one container to another.
//!
//! The mounts of a container are fixed when it is made. So a node does not mount its network disk itself
//! but its *slot*: a symbolic link. Docker follows the link each time the container starts, and a disk moves
//! when two links change. That keeps the container, and with it the node's id and everything outside the data
//! folder.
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
//! What a launch leaves here that failed or died goes with the next launch or the next `up`.
//!
//! Each network disk also has an empty volume with its name, which says that the disk is there and how old it
//! is. A volume with driver options for each slot would need no such folders, but Kiri mounts such a volume
//! once and never looks at the options again (seen on 0.3.4).
//!
//! A local disk is a volume in memory that the node mounts directly. It is empty after a stop, as an instance
//! store on EC2: Docker makes a new one at each start, and for Kiri `image/boot` deletes what is in it.

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::future::join_all;
use jiff::Timestamp;
use keephouse_core::{DiskKind, Error, Node, NodeId, Refusal, Result, tags};
use serde::Deserialize;
use uuid::Uuid;

use crate::command::{POLL, USUAL, docker, failure, remove, run};
use crate::container::{BASE, Container, DISK, HELPER, Seen, Slot, exists_for, inspect, list, one};
use crate::machine::{BOOT, neighbours, wait_up};

/// Room on a local disk. It is memory of the node, on top of what the node may use otherwise.
pub(crate) const LOCAL_SIZE: i64 = 256 * 1024 * 1024;

pub(crate) fn slots_volume(base: &str) -> String {
    format!("{base}-slots")
}

pub(crate) fn disk_volume(slot: &str) -> String {
    format!("{slot}{DISK}")
}

pub(crate) async fn new_network(base: &str, slot: &str) -> Result<String> {
    create(base, slot, &[]).await
}

pub(crate) async fn new_local(base: &str, slot: &str) -> Result<String> {
    let options = format!("o=size={LOCAL_SIZE},uid=101,gid=101,mode=0750");
    create(base, slot, &["--opt", "type=tmpfs", "--opt", "device=tmpfs", "--opt", &options]).await
}

async fn create(base: &str, slot: &str, options: &[&str]) -> Result<String> {
    let name = disk_volume(slot);
    let labels = [format!("{BASE}={base}"), format!("{}=data", tags::DISK)];
    let args = [&["volume", "create", "--label", &labels[0], "--label", &labels[1]], options, &[&name]].concat();
    docker(&args).await?;
    Ok(name)
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Volume {
    name: String,
    created_at: Timestamp,
    labels: Option<BTreeMap<String, String>>,
    options: Option<BTreeMap<String, String>>,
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
shift 3
mkdir -p boot
# The first of the folders, because `SWEEP` goes by it.
mkdir -m 0700 "boot/$slot"
mkdir -p links disks empty "nodes/$slot"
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
    let (length, nodes) = (user_data.len().to_string(), list(&format!("{BASE}={base}")).await?);
    let args = [&[slot, disk.unwrap_or("none"), &length], &with_folders(&nodes)[..]].concat();
    in_slots(base, image, &format!("{BEGIN}{PREPARE}{SWEEP}"), &args, user_data).await?;
    Ok(())
}

/// Removes the folders that no node has. Arguments: those that have one. A launch that goes on right now has
/// no container yet either, and it takes less than the ten minutes that this waits.
const SWEEP: &str = r#"
set -eu
cd /slots
find boot -mindepth 1 -maxdepth 1 -mmin +10 -printf '%f\n' | while read -r slot; do
  case " $* " in
    *" $slot "*) ;;
    *) rm -rf "nodes/${slot:?}" "links/${slot:?}" "empty/${slot:?}" "boot/${slot:?}" ;;
  esac
done
"#;

/// Remove what launches left behind that died before they had a container. `nodes` are all there are.
pub(crate) async fn sweep(base: &str, image: &str, nodes: &[Container]) -> Result<()> {
    in_slots(base, image, SWEEP, &with_folders(nodes), "").await?;
    Ok(())
}

fn with_folders(nodes: &[Container]) -> Vec<&str> {
    nodes.iter().filter_map(Container::folders).collect()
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
async fn change_slot(base: &str, image: &str, slot: &str, change: &SlotChange<'_>) -> Result<()> {
    let (disk, end, others): (_, _, &[&str]) = match change {
        SlotChange::Empty => ("none", "dies", &[]),
        SlotChange::Moved(disk, others) => (*disk, "keep", others),
    };
    let script = format!("{BEGIN}{CHANGE}");
    let holder = in_slots(base, image, &script, &[&[slot, disk, end], others].concat(), "").await?;
    if holder.is_empty() { Ok(()) } else { Err(in_use(disk, &holder)) }
}

fn in_use(disk: &str, holder: &str) -> Error {
    Refusal::new("disk-in-use", format!("{holder} has disk {disk}"))
        .with_fix("Stop that node and detach the disk from it first")
        .into()
}

/// Insist that `disk` is a network disk of the cluster.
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
    if volume.options.is_some_and(|options| options.contains_key("type")) {
        let why = format!("disk {disk} is part of its node and cannot be moved");
        return Err(Refusal::new("local-disk", why).with_fix("Copy the data from another replica").into());
    }
    Ok(())
}

pub(crate) fn unknown(container: &Container, why: &str) -> Refusal {
    Refusal::new("unknown-disks", format!("nobody knows which disk {} has: {why}", container.config.hostname))
        .with_fix("Try again when `kh local status` shows the node as healthy")
}

/// Insist that stopping the node loses nothing.
pub(crate) async fn check_stop(container: &Container) -> Result<()> {
    let refusal = match container.disks(&container.look().await?) {
        Ok(disks) if disks.iter().all(|d| d.kind == DiskKind::Network) => return Ok(()),
        Ok(_) => {
            let why = format!("stopping {} would erase its local disk", container.config.hostname);
            Refusal::new("local-disk", why).with_fix("Leave it running, or move its data to another replica first")
        }
        Err(why) => unknown(container, &why),
    };
    Err(refusal.into())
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
    let Some(slot) = container.slot() else { return Ok(()) };
    change_slot(container.base(), &container.image, slot, &SlotChange::Empty).await?;
    // Started since, it has the disk all the same.
    let now = one(id).await?;
    if now.stopped() { Ok(()) } else { Err(running(&now.state.status).into()) }
}

pub(crate) async fn attach(id: &NodeId, disk: &str) -> Result<()> {
    let container = one(id).await?;
    let (base, name) = (container.base(), &container.config.hostname);
    check_disk(base, disk).await?;
    let no_room =
        |why: String| Refusal::new("no-free-slot", why).with_fix("Use a node that was launched without a disk");
    let Some(slot) = container.slot() else {
        return Err(no_room(format!("{name} has a local disk, and a local node has room for one disk")).into());
    };
    let nodes = settled_neighbours(base).await?;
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
            return Err(no_room(format!("{name} has disk {own}, and a local node has room for one disk")).into());
        }
        Some(Slot { disk: Some(_), keep: true }) => {}
        _ => {
            let others: Vec<&str> = others.by_ref().filter_map(|(node, _)| node.slot()).collect();
            change_slot(base, &container.image, slot, &SlotChange::Moved(disk, &others)).await?;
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

/// A node that is just starting cannot say yet which disk it has, so wait a moment for that.
async fn settled_neighbours(base: &str) -> Result<Vec<(Container, Seen)>> {
    let starting = |(node, seen): &&(Container, Seen)| node.running() && node.disks(seen).is_err();
    let nodes = neighbours(base).await?;
    if !nodes.iter().any(|node| starting(&node)) {
        return Ok(nodes);
    }
    join_all(nodes.iter().filter(starting).map(|(node, _)| async {
        for _ in 0..50 {
            tokio::time::sleep(POLL).await;
            let Ok(now) = one(&NodeId::new(&node.id)).await else { break };
            let Ok(seen) = now.look().await else { break };
            if !starting(&&(now, seen)) {
                break;
            }
        }
    }))
    .await;
    neighbours(base).await
}

/// Give up waiting after `timeout`. Docker finishes what it has begun, and calling again goes on from there.
pub(crate) async fn within<T>(timeout: Duration, what: String, work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(timeout, work).await.unwrap_or(Err(Error::Timeout { what, after: timeout }))
}
