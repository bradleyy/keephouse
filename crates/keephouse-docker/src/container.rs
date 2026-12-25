//! Containers seen as nodes: labels as tags, the changes made to them later, and the data disk.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use jiff::Timestamp;
use keephouse_core::identity::Identity;
use keephouse_core::{DataDisk, DiskKind, Error, Node, NodeId, NodeState, Refusal, Result, tags};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::command::{POLL, USUAL, docker, ends_at_this_moment, failure, has_lost_its_disk, is_missing, run};

pub(crate) type Tags = BTreeMap<String, String>;

/// Labels that belong to this crate, like the `aws:` tags on EC2: nobody else may set them.
pub(crate) const RESERVED: &str = "keephouse.local/";
/// On everything one [`crate::LocalCluster`] makes: the name of its network.
pub(crate) const BASE: &str = "keephouse.local/network";
/// A digest of the launch token: `docker` trims the values it searches for.
pub(crate) const TOKEN: &str = "keephouse.local/token";
/// On a container that is no node but does something for the cluster it names, and ends.
pub(crate) const HELPER: &str = "keephouse.local/helper";
/// A digest of the whole launch request. Only launched nodes have it.
pub(crate) const REQUEST: &str = "keephouse.local/request";
/// All tags in one label, as JSON, because a key may hold a `=` and Docker would split it there.
pub(crate) const TAGS: &str = "keephouse.local/tags";
pub(crate) const SHAPE: &str = "keephouse.local/shape";
/// The host names that should lead to the node, with spaces between them. Kept with the tags.
pub(crate) const NAMES: &str = "keephouse.local/names";
/// The node is on its way out of client traffic: it turns new clients away. Empty when that is over.
pub(crate) const DRAINING: &str = "keephouse.local/draining";
/// `up` has let clients in to the server. It does that once, and then leaves the traffic to others.
pub(crate) const OPENED: &str = "keephouse.local/opened";
/// When the machine had started that was then switched off on purpose. One that went down with the computer
/// has another start since, or no note.
pub(crate) const SWITCHED_OFF: &str = "keephouse.local/switched-off";

/// The name of the node's folders on the volume with the slots; see [`crate::disk`].
pub(crate) const SLOT: &str = "keephouse.local/slot";

pub(crate) const DATA: &str = "/var/lib/clickhouse";
/// Everything that is read from the outside, so that one `docker cp` gets it, also while the node is stopped.
pub(crate) const SEEN: &str = "/var/lib/kh-local/seen";
/// The end of the name of a disk.
pub(crate) const DISK: &str = "-disk";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Container {
    pub id: String,
    /// The id of its image. It leads to the image also when that has lost its name.
    pub image: String,
    pub created: Timestamp,
    pub state: State,
    pub config: Config,
    pub host_config: HostConfig,
    pub network_settings: NetworkSettings,
    mounts: Vec<Mount>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct State {
    pub status: String,
    pub exit_code: i64,
    pub started_at: Timestamp,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Config {
    pub image: String,
    pub hostname: String,
    #[serde(default)]
    pub labels: Tags,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct HostConfig {
    pub memory: i64,
    pub nano_cpus: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct NetworkSettings {
    pub networks: BTreeMap<String, Endpoint>,
    #[serde(default)]
    ports: BTreeMap<String, Option<Vec<Published>>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct Endpoint {
    #[serde(rename = "IPAddress")]
    pub address: String,
    pub aliases: Option<BTreeSet<String>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Published {
    host_port: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Mount {
    /// Empty for a mount that is not a volume.
    #[serde(default)]
    name: String,
    destination: String,
}

/// What only the container itself can tell.
#[derive(Debug, Clone, Default)]
pub(crate) struct Seen {
    /// The tags as they are now: the first ones, and what [`change_tags`] changed since.
    pub tags: Tags,
    /// What the node's slot leads to.
    pub slot: Option<Slot>,
    /// The disk that some boot found mounted, and when.
    pub mounted: Option<(Timestamp, Option<String>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Slot {
    pub disk: Option<String>,
    /// The disk outlives the node.
    pub keep: bool,
}

impl Seen {
    pub fn names(&self) -> BTreeSet<String> {
        self.tags.get(NAMES).map_or("", String::as_str).split_whitespace().map(str::to_owned).collect()
    }

    pub fn is_draining(&self) -> bool {
        self.tags.get(DRAINING).is_some_and(|note| !note.is_empty())
    }

    /// An operation has begun with the node and not ended.
    pub fn in_operation(&self) -> bool {
        self.tags.get(tags::OP_ID).is_some_and(|id| !id.is_empty())
    }
}

impl Container {
    /// The network it was made in, which is also the first part of every name in its cluster.
    pub fn base(&self) -> &str {
        self.config.labels.get(BASE).map_or("", String::as_str)
    }

    pub fn running(&self) -> bool {
        self.state.status == "running"
    }

    pub fn stopped(&self) -> bool {
        matches!(self.state.status.as_str(), "exited" | "dead")
    }

    /// Docker is destroying it, or has begun to and cannot finish. At the end of every removal it is `dead`
    /// for a moment, and nothing can be read from it any more.
    fn is_going(&self) -> bool {
        matches!(self.state.status.as_str(), "removing" | "dead")
    }

    /// Somebody wanted this machine off, and nobody has started it since.
    pub fn switched_off(&self, seen: &Seen) -> bool {
        self.stopped() && seen.tags.get(SWITCHED_OFF) == Some(&self.state.started_at.to_string())
    }

    /// It has said since its start which disk it has, and that is when it begins to take commands. On Kiri its first
    /// word can be too early to count, so it says it again for a while: see `image/note-again`.
    pub fn has_booted(&self, seen: &Seen) -> bool {
        seen.mounted.as_ref().is_some_and(|(at, _)| *at >= self.state.started_at)
    }

    /// The volume that is the node's local disk. `None` on a node with a slot for a network disk.
    pub fn local_disk(&self) -> Option<&str> {
        let mount = self.mounts.iter().find(|mount| mount.destination == DATA && mount.name.ends_with(DISK))?;
        Some(&mount.name)
    }

    /// Name of the node's slot. `None` on a node with a local disk.
    pub fn slot(&self) -> Option<&str> {
        self.folders().filter(|_| self.local_disk().is_none())
    }

    /// The name of the node's folders on the volume with the slots. A node with a local disk has them too.
    pub fn folders(&self) -> Option<&str> {
        self.config.labels.get(SLOT).map(String::as_str)
    }

    /// Its place in the network of its cluster.
    pub fn endpoint(&self) -> Option<&Endpoint> {
        self.network_settings.networks.get(self.base())
    }

    /// Where clients reach it. `None` when it is out of traffic, and empty while it does not run.
    pub fn traffic_address(&self) -> Option<&str> {
        Some(&self.network_settings.networks.get(&traffic_network(self.base()))?.address)
    }

    /// The port on this computer that leads to `port` in the container.
    pub fn published(&self, port: u16) -> Option<u16> {
        let bindings = self.network_settings.ports.get(&format!("{port}/tcp"))?.as_ref()?;
        bindings.iter().find_map(|b| b.host_port.parse().ok())
    }

    /// The tags it was made with.
    pub fn first_tags(&self) -> Result<Tags> {
        let tags = self.config.labels.get(TAGS).and_then(|text| serde_json::from_str(text).ok());
        tags.ok_or_else(|| self.bad(format!("its label {TAGS} is missing or damaged")))
    }

    /// `NotFound` when the container was destroyed since it was listed.
    pub async fn look(&self) -> Result<Seen> {
        let mut tags = self.first_tags()?;
        match read_seen(&self.id).await {
            Ok(seen) => {
                tags.extend(seen.tags);
                Ok(Seen { tags, ..seen })
            }
            Err(_) if is_gone(&self.id).await? => Err(gone(&self.id)),
            // It has never run and never will, so what it was made with is as good as all there is. The others must
            // not become unreadable because of it. Its disk counts as unknown.
            Err(error) if self.state.status == "created" && has_lost_its_disk(&error.to_string()) => {
                Ok(Seen { tags, ..Seen::default() })
            }
            Err(error) => {
                let what = format!("cannot read the changes to its tags: {error}. If this stays, {}", self.removal());
                Err(self.bad(what))
            }
        }
    }

    /// The data disks, or why they are not known.
    pub fn disks(&self, seen: &Seen) -> Result<Vec<DataDisk>, String> {
        // Only the volume knows when it was made: see `disk::describe`.
        let disk = |id: &str, kind, dies_with_node| {
            vec![DataDisk { id: id.into(), kind, dies_with_node, created_at: None, from_snapshot: None }]
        };
        if let Some(volume) = self.local_disk() {
            return Ok(disk(volume, DiskKind::Local, true));
        }
        let Some(slot) = &seen.slot else { return Err("the note about its disk is missing or damaged".into()) };
        let id = if matches!(self.state.status.as_str(), "running" | "paused") {
            // The slot says what the next boot will mount. A machine that runs has what it began with.
            match &seen.mounted {
                Some((_, id)) if self.has_booted(seen) => id,
                _ => return Err("it is still starting".into()),
            }
        } else {
            &slot.disk
        };
        let dies_with_node = !(slot.keep && slot.disk == *id);
        Ok(id.as_deref().map(|id| disk(id, DiskKind::Network, dies_with_node)).unwrap_or_default())
    }

    /// Whether the node is known to use the disk now, or to do so at its next boot.
    pub fn uses(&self, seen: &Seen, disk: &str) -> bool {
        seen.slot.as_ref().is_some_and(|slot| slot.disk.as_deref() == Some(disk))
            || self.disks(seen).is_ok_and(|disks| disks.iter().any(|d| d.id == disk))
    }

    /// The same, but unknown counts as yes.
    pub fn may_use(&self, seen: &Seen, disk: &str) -> bool {
        self.uses(seen, disk) || self.disks(seen).is_err()
    }

    pub fn node(&self, seen: &Seen) -> Result<Node> {
        let mut tags = seen.tags.clone();
        // The notes of this crate are about this one machine, and nobody else's business.
        tags.retain(|key, _| !key.starts_with(RESERVED));
        tags.entry(tags::HOST.into()).or_insert_with(|| self.config.hostname.clone());
        let identity = Identity::read(&tags).map_err(|problems| self.bad(problems.join("; ")))?;
        let state = match self.state.status.as_str() {
            "created" | "restarting" => NodeState::Pending,
            "running" if !self.has_booted(seen) => NodeState::Pending,
            // A paused container is a machine that hangs. EC2 also calls that running.
            "running" | "paused" => NodeState::Running,
            "removing" => NodeState::Stopping,
            "exited" | "dead" => NodeState::Stopped,
            other => return Err(self.bad(format!("Docker reports the unknown state {other:?}"))),
        };
        Ok(Node {
            id: NodeId::new(&self.id),
            cluster: identity.cluster,
            name: tags.get(tags::NAME).cloned().unwrap_or_default(),
            roles: identity.roles,
            shard: identity.shard,
            replica: identity.replica,
            keeper_id: identity.keeper_id,
            host: identity.host,
            address: self.endpoint().map(|e| e.address.clone()).filter(|address| !address.is_empty()),
            phase: identity.phase,
            operation: identity.operation,
            data_disks: self.disks(seen).ok(),
            zone: None,
            machine_type: Some(self.machine_type()),
            image: Some(self.config.image.clone()),
            state,
            launched_at: Some(self.created),
            tags,
        })
    }

    /// The limits in words, such as `docker-2cpu-900m`.
    fn machine_type(&self) -> String {
        let HostConfig { memory, nano_cpus } = self.host_config;
        format!("docker-{}cpu-{}m", nano_cpus / 1_000_000_000, memory / (1024 * 1024))
    }

    /// What to do about a container that is of no use any more.
    pub fn removal(&self) -> String {
        format!("`docker rm --force {}` removes this one node, and no other", self.config.hostname)
    }

    fn bad(&self, what: String) -> Error {
        let message = format!("container {} ({}): {what}", self.config.hostname, self.id);
        Error::Cloud { operation: "read node".into(), message, retryable: false }
    }
}

pub(crate) fn traffic_network(base: &str) -> String {
    format!("{base}-traffic")
}

/// Every keephouse container with this label, in any state.
pub(crate) async fn list(label: &str) -> Result<Vec<Container>> {
    whole(|| async {
        let ids = docker(&["ps", "--all", "--quiet", "--no-trunc", "--filter", &format!("label={label}")]).await?;
        inspect("container", &ids.lines().collect::<Vec<_>>()).await
    })
    .await
}

/// Ask again when a container has no tags. Every one of ours is made with them, but a busy engine has been seen to describe
/// a container without them, and that one was gone a moment later. What stays like this is damaged, and is an error later.
async fn whole<F: Future<Output = Result<Vec<Container>>>>(ask: impl Fn() -> F) -> Result<Vec<Container>> {
    let mut tries = 1;
    loop {
        let found = ask().await?;
        if tries == 5 || found.iter().all(|container| container.config.labels.contains_key(TAGS)) {
            return Ok(found);
        }
        tries += 1;
        tokio::time::sleep(POLL).await;
    }
}

/// One keephouse container, by its full id.
pub(crate) async fn one(id: &NodeId) -> Result<Container> {
    let id = full_id(id)?;
    let found = whole(|| async { inspect("container", &[id]).await }).await?.pop();
    let container = found.ok_or_else(|| gone(id))?;
    if container.base().is_empty() {
        return Err(Refusal::new("not-a-local-node", format!("container {id} was not made by keephouse")).into());
    }
    Ok(container)
}

/// Whether a volume or network with this name exists. One that somebody else made is an error: a name
/// that happens to be the same must not cost them their data.
pub(crate) async fn exists_for(base: &str, kind: &str, name: &str) -> Result<bool> {
    let format = format!("{{{{index .Labels {BASE:?}}}}}");
    let args = [kind, "inspect", "--format", &format, name];
    let seen = run(&args, None, USUAL).await?;
    if !seen.ok {
        return if is_missing(&seen.stderr) { Ok(false) } else { Err(failure(&args, seen.stderr)) };
    }
    if String::from_utf8_lossy(&seen.stdout).trim() == base {
        return Ok(true);
    }
    let reason = format!("the Docker {kind} `{name}` exists and is not part of `{base}`");
    Err(Refusal::new("name-taken", reason).with_fix("Give the cluster another name").into())
}

/// Whether the container was destroyed, or is being destroyed now.
pub(crate) async fn is_gone(id: &str) -> Result<bool> {
    Ok(inspect::<Container>("container", &[id]).await?.iter().all(Container::is_going))
}

pub(crate) fn gone(id: &str) -> Error {
    Error::NotFound(format!("container {id}"))
}

/// Docker also takes names and shortened ids, and those can come to mean another container.
pub(crate) fn full_id(id: &NodeId) -> Result<&str> {
    let text = id.as_str();
    if text.len() == 64 && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return Ok(text);
    }
    Err(Error::NotFound(format!("container {text:?} (a local node id is the full id of 64 hex digits)")))
}

/// What Docker says about these containers or volumes. Those that are not there, or no more, are left out.
pub(crate) async fn inspect<T: DeserializeOwned>(kind: &str, names: &[&str]) -> Result<Vec<T>> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let args = [&[kind, "inspect"], names].concat();
    let finished = run(&args, None, USUAL).await?;
    if !finished.ok && !is_missing(&finished.stderr) {
        return Err(failure(&args, finished.stderr));
    }
    serde_json::from_slice(&finished.stdout).map_err(|e| failure(&args, format!("cannot read its answer: {e}")))
}

pub(crate) fn check_tags(tags: &Tags) -> Result<()> {
    match tags.keys().find(|k| k.starts_with(RESERVED)) {
        Some(key) => Err(Refusal::new("reserved-tag", format!("the tag {key} belongs to keephouse-docker")).into()),
        None => Ok(()),
    }
}

/// Docker cannot change the labels of a container, so each later change is a small file inside it.
/// The files go when the container goes, and `docker cp` also works while it is stopped. A change
/// never touches an earlier file, so two changes at the same time both count.
pub(crate) async fn change_tags(id: &str, tags: &Tags) -> Result<()> {
    let text = serde_json::to_vec(tags).map_err(other)?;
    let dir = tempfile::tempdir().map_err(other)?;
    let (there, changes) = (dir.path().join("there"), format!("{id}:{SEEN}/tags/"));
    if let Err(error) = docker(&["cp", "--quiet", &changes, &there.to_string_lossy()]).await {
        return Err(if is_gone(id).await? { gone(id) } else { error });
    }
    let there = files(&there).await?;
    let names = there.iter().filter_map(|file| file.file_stem()?.to_str());
    let file = dir.path().join(format!("{}.json", name_after(names)));
    tokio::fs::write(&file, text).await.map_err(other)?;
    docker(&["cp", "--quiet", &file.to_string_lossy(), &changes]).await?;
    Ok(())
}

/// A name for the next change. The names are version 7 UUIDs, and their order is the order of the changes. So the clock of
/// this computer is not enough: it can have been set back, or an earlier change came from a computer whose clock is
/// ahead.
fn name_after<'a>(names: impl Iterator<Item = &'a str>) -> Uuid {
    let now = Uuid::now_v7();
    match names.filter_map(|name| name.parse::<Uuid>().ok()).max() {
        Some(last) if last > now => {
            let (seconds, nanos) = last.get_timestamp().map_or((0, 0), |at| at.to_unix());
            let next = Duration::new(seconds, nanos) + Duration::from_millis(1);
            Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, next.as_secs(), next.subsec_nanos()))
        }
        _ => now,
    }
}

/// Here, `tags` holds only the changes.
async fn read_seen(id: &str) -> Result<Seen> {
    let mut tries = 0;
    loop {
        tries += 1;
        let dir = tempfile::tempdir().map_err(other)?;
        let target = dir.path().join("seen");
        match docker(&["cp", "--quiet", &format!("{id}:{SEEN}"), &target.to_string_lossy()]).await {
            // The next try finds it as it is after its end.
            Err(error) if tries < 20 && ends_at_this_moment(&error.to_string()) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            copied => copied?,
        };
        match read_changes(&target.join("tags")).await {
            // A change that is being written right now can be read half. A moment later it is whole.
            Err(_) if tries < 5 => tokio::time::sleep(Duration::from_millis(100)).await,
            Err(error) => return Err(error),
            Ok(tags) => {
                let note = async |path: &str| tokio::fs::read_to_string(target.join(path)).await.ok();
                let slot = note("slot/disk").await.as_deref().and_then(read_slot);
                let mounted = note("mounted").await.as_deref().and_then(read_mounted);
                return Ok(Seen { tags, slot, mounted });
            }
        }
    }
}

/// The files with changes, in the order in which the changes were made.
async fn files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut entries = tokio::fs::read_dir(dir).await.map_err(other)?;
    let mut files = Vec::new();
    while let Some(entry) = entries.next_entry().await.map_err(other)? {
        files.push(entry.path());
    }
    files.sort();
    Ok(files)
}

async fn read_changes(dir: &Path) -> Result<Tags> {
    let mut tags = Tags::new();
    for file in files(dir).await? {
        let text = tokio::fs::read(&file).await.map_err(other)?;
        let change: Tags = serde_json::from_slice(&text).map_err(other)?;
        tags.extend(change);
    }
    Ok(tags)
}

/// `<disk> keep`, `<disk> dies`, or `none dies`, as [`crate::disk`] writes it.
fn read_slot(note: &str) -> Option<Slot> {
    let (disk, end) = note.trim_end().split_once(' ')?;
    let keep = match end {
        "keep" => true,
        "dies" => false,
        _ => return None,
    };
    Some(Slot { disk: some_disk(disk), keep })
}

/// `<time> <disk>` or `<time> none`, as `first-boot` and `note-again` in the image write it.
fn read_mounted(note: &str) -> Option<(Timestamp, Option<String>)> {
    let (at, disk) = note.trim_end().split_once(' ')?;
    Some((at.parse().ok()?, some_disk(disk)))
}

fn some_disk(word: &str) -> Option<String> {
    (word != "none").then(|| word.to_owned())
}

pub(crate) fn other(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Other(Box::new(error))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    /// `volume` is where its data folder is.
    fn container(status: &str, volume: &str) -> Container {
        serde_json::from_value(serde_json::json!({
            "Id": "0".repeat(64),
            "Image": "sha256:1",
            "Created": "2026-01-01T00:00:00Z",
            "State": {"Status": status, "ExitCode": 0, "StartedAt": "2026-01-02T00:00:00.5Z"},
            "Config": {"Image": "i", "Hostname": "h", "Labels": {BASE: "b", SLOT: "x"}},
            "HostConfig": {"Memory": 1, "NanoCpus": 1},
            "NetworkSettings": {"Networks": {"b": {"IPAddress": "", "Aliases": null}}},
            "Mounts": [{"Name": volume, "Destination": DATA}],
        }))
        .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn a_container_without_tags_is_looked_at_again() {
        let mut good = container("running", "");
        good.config.labels.insert(TAGS.into(), "{}".into());
        let asked = AtomicU32::new(0);
        let answer = |good_from: u32| {
            let good =
                if asked.fetch_add(1, Ordering::Relaxed) + 1 >= good_from { good.clone() } else { container("", "") };
            Ok(vec![good])
        };
        let found = whole(|| async { answer(3) }).await.unwrap();
        assert!(found[0].first_tags().is_ok() && asked.swap(0, Ordering::Relaxed) == 3);
        let found = whole(|| async { answer(u32::MAX) }).await.unwrap();
        assert!(found[0].first_tags().is_err(), "damaged for good, which nobody may overlook");
        assert_eq!(asked.swap(0, Ordering::Relaxed), 5);
        assert!(whole(|| async { Ok(Vec::new()) }).await.unwrap().is_empty());
    }

    /// The tags of a server without a host name, and others on top.
    fn server(more: &[(&str, &str)]) -> Tags {
        let own = [(tags::CLUSTER, "c"), (tags::ROLES, "server"), (tags::SHARD, "1"), (tags::REPLICA, "a")];
        own.iter().chain(more).map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
    }

    fn seen(slot: &str, mounted: &str) -> Seen {
        Seen { tags: Tags::new(), slot: read_slot(slot), mounted: read_mounted(mounted) }
    }

    #[test]
    fn a_machine_that_runs_has_the_disk_it_began_with() {
        let ids = |status: &str, seen: &Seen| {
            let disks = container(status, "b-slots").disks(seen)?;
            Ok::<_, String>(disks.into_iter().map(|d| (d.id, d.dies_with_node)).collect::<Vec<_>>())
        };
        let now = "2026-01-02T00:00:01.123456789Z";
        // Just attached: the machine has it only after its restart.
        let attached = seen("d1 keep\n", &format!("{now} none\n"));
        assert_eq!(ids("running", &attached), Ok(vec![]));
        assert_eq!(ids("exited", &attached), Ok(vec![("d1".into(), false)]));
        assert!(container("running", "b-slots").may_use(&attached, "d1"), "nobody else may take it now");
        assert_eq!(ids("running", &seen("d1 dies", &format!("{now} d1"))), Ok(vec![("d1".into(), true)]));
        // What an earlier boot found says nothing about this one.
        let old = seen("d1 keep", "2026-01-01T23:59:59Z none");
        assert!(ids("running", &old).is_err() && ids("paused", &old).is_err() && ids("exited", &old).is_ok());
        for damaged in ["", "d1", "d1 perhaps"] {
            let damaged = seen(damaged, &format!("{now} d1"));
            assert!(ids("exited", &damaged).is_err() && ids("running", &damaged).is_err());
            assert!(container("exited", "b-slots").may_use(&damaged, "d1"));
        }
    }

    #[test]
    fn a_machine_is_pending_until_it_takes_commands() {
        let state = |status: &str, mounted: &str| {
            container(status, "b-slots").node(&Seen { tags: server(&[]), ..seen("d1 dies", mounted) }).unwrap().state
        };
        let (before, after) = ("2026-01-01T23:59:59Z d1", "2026-01-02T00:00:01Z d1");
        for not_yet in ["", before] {
            assert_eq!(state("running", not_yet), NodeState::Pending);
            assert_eq!(state("exited", not_yet), NodeState::Stopped);
        }
        assert_eq!(state("running", after), NodeState::Running);
        assert_eq!(state("paused", after), NodeState::Running);
    }

    #[test]
    fn a_container_is_going_until_the_very_end() {
        for (status, is_going) in [("removing", true), ("dead", true), ("exited", false), ("running", false)] {
            assert_eq!(container(status, "b-slots").is_going(), is_going, "{status}");
        }
    }

    #[test]
    fn own_notes_are_no_tags_of_the_node() {
        let own = [(OPENED, "yes"), (DRAINING, "yes"), (NAMES, "h x"), (SWITCHED_OFF, "2026-01-02T00:00:00Z")];
        let node = container("running", "b-slots").node(&Seen { tags: server(&own), ..Seen::default() }).unwrap();
        assert!(node.tags.keys().all(|key| !key.starts_with(RESERVED)), "{node:#?}");
        assert_eq!(node.tags.len(), server(&[]).len() + 1, "{node:#?}");
    }

    #[test]
    fn only_the_run_that_was_ended_on_purpose_counts_as_switched_off() {
        let noted = |at: &str| Seen { tags: Tags::from([(SWITCHED_OFF.into(), at.into())]), ..Seen::default() };
        let this_run = container("exited", "b-slots").state.started_at.to_string();
        assert!(container("exited", "b-slots").switched_off(&noted(&this_run)));
        assert!(!container("running", "b-slots").switched_off(&noted(&this_run)));
        assert!(!container("exited", "b-slots").switched_off(&noted("2026-01-01T00:00:00Z")));
        assert!(!container("exited", "b-slots").switched_off(&Seen::default()));
    }

    #[test]
    fn a_change_comes_after_every_other_whatever_the_clock_says() {
        let at = |seconds| Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, seconds, 999_000_000)).to_string();
        let now = Timestamp::now().as_second().unsigned_abs();
        let (old, ahead) = (at(now - 300), at(now + 300));
        for there in [vec![], vec![old.as_str()], vec![&ahead, &old], vec!["z", &ahead]] {
            let next = name_after(there.iter().copied()).to_string();
            assert!(there.iter().all(|name| *name == "z" || *name < next.as_str()), "{next} after {there:?}");
        }
        // It is no further ahead than it has to be, and the change after it comes later still.
        let next = name_after([ahead.as_str()].into_iter()).to_string();
        assert!(next < at(now + 302) && name_after([next.as_str()].into_iter()).to_string() > next);
        assert!(name_after([old.as_str()].into_iter()).to_string() < at(now + 60));
    }

    #[test]
    fn a_volume_that_is_no_slot_is_a_local_disk() {
        let local = container("running", "x-disk");
        assert_eq!((local.slot(), local.folders()), (None, Some("x")));
        assert_eq!(container("running", "b-slots").slot(), Some("x"));
        let disks = local.disks(&Seen::default()).unwrap();
        assert!(matches!(&disks[..], [disk] if disk.id == "x-disk" && disk.kind == DiskKind::Local), "{disks:?}");
        assert!(disks[0].dies_with_node);
    }

    #[test]
    fn a_node_is_what_its_tags_say_and_its_own_name_is_the_last_resort() {
        let node = |more: &[(&str, &str)]| {
            container("running", "b-slots").node(&Seen { tags: server(more), ..Seen::default() })
        };
        let plain = node(&[(tags::OP_ID, "")]).unwrap();
        assert_eq!((plain.host.as_str(), &plain.tags[tags::HOST], plain.operation), ("h", &"h".to_owned(), None));
        assert_eq!(node(&[(tags::HOST, "s1r1")]).unwrap().host, "s1r1");
        // Every problem, and which container has it.
        let odd = node(&[(tags::OP_PHASE, "Joining"), (tags::KEEPER_ID, "1")]).unwrap_err().to_string();
        assert!([tags::OP_PHASE, tags::KEEPER_ID, "container h ("].iter().all(|part| odd.contains(part)), "{odd}");
    }
}
