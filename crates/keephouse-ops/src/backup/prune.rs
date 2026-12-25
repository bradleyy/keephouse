//! `kh backup prune`.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::Event;
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState};
use keephouse_core::text::{brief, size};
use keephouse_core::{Error, OLDEST_SUPPORTED, Refusal, Result};
use keephouse_server::system;

use super::catalogue::{Backup, Catalogue};
use super::job::jobs_on;
use super::machine::delete;
use super::missing::version;
use super::place::{CATALOGUE, Kind, Place, parse_name};
use super::store::{Folder, Store, failed, running};
use super::verify::damage;
use crate::steps::still_ours;

/// Delete all but the newest full backups and what is built on those. Only backups that have all their
/// objects count as one to keep.
///
/// Remains of backups that were never finished, or whose deletion was, go too. Anything that keephouse
/// does not know stays, and so does every backup that something else is built on.
///
/// # Errors
/// [`Error::Refused`] when the catalogue has an entry that cannot be read: a backup could depend on
/// one that would be deleted, and when a server is too old.
pub async fn prune(cx: &OpCx, place: &Place, keep: NonZeroU32) -> Result<Plan> {
    place.must_be_of(&cx.cluster)?;
    let old = old_versions(cx).await?;
    if !old.is_empty() {
        return Err(Error::Refused(old));
    }
    let choice = Choice::read(&Store::open(cx, place).await?, keep).await?;
    for (name, problem) in &choice.damaged {
        cx.events.emit(Event::Warning { message: format!("{name} is damaged: {problem}") });
    }
    let mut will_not = vec![
        format!(
            "Delete the {keep} newest full backups that have all their objects, or the incremental ones that need them"
        ),
        "Read what is in the objects. `kh backup verify` can".into(),
        "Notice when another cluster is restoring one of these backups now".into(),
        "Delete old versions of objects in a bucket with versioning. A lifecycle rule of the bucket does".into(),
    ];
    will_not.extend(choice.left.iter().map(|(name, why)| format!("Delete {name}: {why}")));
    let mut steps: Vec<Box<dyn Step>> = Vec::new();
    for name in choice.delete {
        let bytes = choice.folders.get(&name).map_or(0, |folder| folder.bytes);
        steps.push(Box::new(Delete { id: format!("delete:{name}"), place: place.clone(), keep, name, bytes }));
    }
    Ok(Plan { operation: format!("prune backups in {place}"), steps, will_not })
}

/// What can be deleted now.
struct Choice {
    /// Incremental backups before the full ones that they need.
    delete: Vec<String>,
    /// What stays although it is old or unknown, and why.
    left: BTreeMap<String, String>,
    /// Full backups that are newer than those to keep, and what is wrong with them.
    damaged: BTreeMap<String, String>,
    folders: BTreeMap<String, Folder>,
}

impl Choice {
    async fn read(store: &Store<'_>, keep: NonZeroU32) -> Result<Self> {
        let (catalogue, folders) = (store.catalogue().await?, store.folders().await?);
        let strangers = store.strange_bases().await?;
        let keep = usize::try_from(keep.get()).unwrap_or(usize::MAX);
        let (mut sound, mut damaged) = (0, BTreeMap::new());
        for backup in fulls(&catalogue) {
            if sound == keep {
                break;
            }
            match damage(store, backup).await?.into_iter().next() {
                None => sound += 1,
                Some(problem) => _ = damaged.insert(backup.name.clone(), problem),
            }
        }
        Self::make(&catalogue, folders, &strangers.into_iter().collect(), damaged, keep).map_err(Error::Refused)
    }

    fn make(
        catalogue: &Catalogue,
        folders: Vec<Folder>,
        strange_bases: &BTreeSet<String>,
        damaged: BTreeMap<String, String>,
        keep: usize,
    ) -> std::result::Result<Self, Vec<Refusal>> {
        let unreadable = catalogue.unreadable.iter().map(|(name, why)| {
            Refusal::new("unreadable-entry", format!("the catalogue entry {name} cannot be read: {why}"))
                .with_fix("Find out what it is. Another backup may be built on one that would be deleted")
        });
        let unreadable: Vec<_> = unreadable.collect();
        if !unreadable.is_empty() {
            return Err(unreadable);
        }
        let mut left = BTreeMap::new();
        let folders: BTreeMap<_, _> = folders.into_iter().map(|folder| (folder.name.clone(), folder)).collect();
        for folder in folders.values().filter(|folder| folder.strange > 0) {
            let what = if parse_name(&folder.name).is_none() {
                "keephouse did not make it".to_owned()
            } else {
                format!(
                    "it holds {} object(s) that keephouse did not write, such as {}",
                    folder.strange, folder.example
                )
            };
            left.insert(folder.name.clone(), what);
        }

        let kept: BTreeSet<_> = fulls(catalogue).take(keep + damaged.len()).map(|b| b.name.as_str()).collect();
        for (name, problem) in &damaged {
            left.insert(name.clone(), format!("it is damaged, and so not one of the {keep} to keep: {problem}"));
        }
        let mut old: BTreeSet<&str> = BTreeSet::new();
        for backup in &catalogue.backups {
            let base = backup.base.as_deref().unwrap_or(&backup.name);
            if kept.contains(base) {
                continue;
            }
            if catalogue.get(base).is_none() {
                let why = if folders.contains_key(base) {
                    left.insert(
                        base.to_owned(),
                        format!("{} is built on it. Its catalogue entry is missing", backup.name),
                    );
                    format!(
                        "the catalogue entry of its base {base} is missing, and only ClickHouse itself can restore it"
                    )
                } else {
                    format!("its base {base} is gone, so nobody can restore it. Delete it by hand")
                };
                left.insert(backup.name.clone(), why);
            } else if backup.shards.iter().any(|shard| strange_bases.contains(&shard.uuid)) {
                left.insert(backup.name.clone(), "a backup that keephouse did not make is built on it".into());
            } else if !left.contains_key(&backup.name) {
                old.insert(&backup.name);
            }
        }
        // A backup that stays needs its base.
        for backup in catalogue.backups.iter().filter(|b| !old.contains(b.name.as_str())).collect::<Vec<_>>() {
            if let Some(base) = &backup.base
                && old.remove(base.as_str())
            {
                left.insert(base.clone(), format!("{} is built on it", backup.name));
            }
        }

        // Nobody goes on with a backup that is older than the newest complete one.
        let newest = catalogue.backups.last().map_or("", |b| b.name.as_str());
        let remains = folders.keys().map(String::as_str).filter(|name| {
            parse_name(name).is_some() && *name < newest && catalogue.get(name).is_none() && !left.contains_key(*name)
        });
        let mut delete: Vec<_> = old.iter().copied().chain(remains).map(ToOwned::to_owned).collect();
        delete.sort_by_key(|name| (parse_name(name).map(|(_, kind)| kind) == Some(Kind::Full), name.clone()));
        Ok(Self { delete, left, damaged, folders })
    }
}

/// The newest first.
fn fulls(catalogue: &Catalogue) -> impl Iterator<Item = &Backup> {
    catalogue.backups.iter().rev().filter(|b| b.kind == Kind::Full)
}

/// A server that does not answer is refused later, by [`busy`].
async fn old_versions(cx: &OpCx) -> Result<Vec<Refusal>> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let (major, minor) = OLDEST_SUPPORTED;
    let mut refusals = Vec::new();
    for node in running(&topology) {
        let Ok(server) = system::server(cx.sql.as_ref(), node).await else { continue };
        if version(&server.version).iter().take(2).lt([&major, &minor]) {
            let reason = format!("{} runs ClickHouse {}", node.name, server.version);
            let fix = format!("keephouse changes only {major}.{minor} and newer");
            refusals.push(Refusal::new("old-version", reason).with_fix(fix));
        }
    }
    Ok(refusals)
}

/// What keeps anything from being deleted: a backup or a restore that uses the place, or a server that
/// does not say whether it does.
async fn busy(cx: &OpCx) -> Result<Vec<Refusal>> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let mut refusals = Vec::new();
    for (node, answer) in jobs_on(cx, &running(&topology), "").await {
        match answer {
            Ok(jobs) => refusals.extend(jobs.iter().filter(|job| job.runs()).map(|job| {
                Refusal::new("backup-running", format!("{} is running on {}", job.id, node.name))
                    .with_fix("Wait until it has finished")
            })),
            Err(error) => refusals.push(
                Refusal::new("server-unknown", format!("{} may be using a backup: {}", node.name, brief(error)))
                    .with_fix("Repair the server or stop its machine first"),
            ),
        }
    }
    Ok(refusals)
}

/// Deletes one backup: first its entry in the catalogue, so that nobody finds half of it.
struct Delete {
    id: String,
    place: Place,
    keep: NonZeroU32,
    name: String,
    bytes: u64,
}

impl Delete {
    /// How many objects it still has.
    async fn left(&self, store: &Store<'_>) -> Result<u64> {
        let objects = store.folders().await?.into_iter().find(|f| f.name == self.name).map_or(0, |f| f.objects);
        let catalogue = store.catalogue().await?;
        Ok(objects + u64::from(catalogue.get(&self.name).is_some()))
    }
}

#[async_trait]
impl Step for Delete {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Delete {} ({}) for good", self.name, size(self.bytes))
    }

    fn danger(&self) -> Danger {
        Danger::Destructive
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(24 * 3600)
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let store = Store::open(cx, &self.place).await?;
        if self.left(&store).await? == 0 {
            return Ok(StepState::Done);
        }
        // Everything may have changed since the plan was made.
        let choice = Choice::read(&store, self.keep).await?;
        if choice.delete.contains(&self.name) {
            let refusals = busy(cx).await?;
            return Ok(if refusals.is_empty() { StepState::Ready } else { StepState::Blocked(refusals) });
        }
        let why = choice.left.get(&self.name).map_or("it is one of those to keep now", String::as_str);
        let refusal = Refusal::new("backup-needed", format!("{} cannot be deleted: {why}", self.name));
        Ok(StepState::Blocked(vec![refusal.with_fix("Run the command again to plan anew")]))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let store = Store::open(cx, &self.place).await?;
        let mut before = self.left(&store).await?;
        while before > 0 {
            let entry = format!("{CATALOGUE}/{}.json", self.name);
            still_ours(cx, &self.id).await?;
            let complaint = delete(cx, &store.via, &self.place, &entry, &self.name).await?;
            let left = self.left(&store).await?;
            if left >= before {
                let what = format!("{left} object(s) of {} cannot be deleted", self.name);
                return Err(failed(&store.via, &what, &complaint));
            }
            if left > 0 {
                let message = format!("{left} object(s) of {} are left", self.name);
                cx.events.emit(Event::StepProgress { step: self.id.clone(), message });
            }
            before = left;
        }
        Ok(())
    }
}
