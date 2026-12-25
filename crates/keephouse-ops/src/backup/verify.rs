//! `kh backup verify`.

use keephouse_core::Result;
use keephouse_core::plan::OpCx;

use super::catalogue::Backup;
use super::place::Place;
use super::store::Store;

/// What a check of the objects cannot show.
pub const NO_PROOF: &str = "Only a restore proves a backup. Try one in another cluster from time to time.";

/// What [`verify`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub backup: Backup,
    /// What is broken. Empty means that nothing was found.
    pub problems: Vec<String>,
}

impl Report {
    #[must_use]
    pub fn is_sound(&self) -> bool {
        self.problems.is_empty()
    }
}

/// Check that every object of a backup, and of the one it is built on, is there and has the right size.
///
/// # Errors
/// When it is not in the catalogue, or the servers or the bucket cannot be asked. A damaged backup is
/// not an error but a [`Report`] with problems.
pub async fn verify(cx: &OpCx, place: &Place, name: &str) -> Result<Report> {
    let store = Store::open(cx, place).await?;
    let backup = store.backup(name).await?;
    let problems = damage(&store, &backup).await?;
    Ok(Report { backup, problems })
}

/// What is wrong with the objects of a backup and its base, one sentence each.
pub(super) async fn damage(store: &Store<'_>, backup: &Backup) -> Result<Vec<String>> {
    let mut problems = Vec::new();
    let base = match &backup.base {
        None => None,
        Some(base) => {
            let catalogue = store.catalogue().await?;
            let found = catalogue.get(base).cloned();
            if found.is_none() {
                problems.push(format!("the base {base} is not in the catalogue"));
            }
            found
        }
    };
    for shard in &backup.shards {
        problems.extend(objects(store, backup, &shard.shard).await?);
        // A shard that the base does not have is complete by itself.
        let (Some(base), Some(uuid)) = (&base, &shard.base_uuid) else { continue };
        match base.shard(&shard.shard) {
            Some(below) if below.uuid == *uuid => problems.extend(objects(store, base, &shard.shard).await?),
            _ => problems.push(format!("shard {} is built on another backup than {}", shard.shard, base.name)),
        }
    }
    Ok(problems)
}

async fn objects(store: &Store<'_>, backup: &Backup, name: &str) -> Result<Vec<String>> {
    let Some(shard) = backup.shard(name) else { return Ok(vec![]) };
    let folder = backup.folder(shard);
    let attempts = store.attempts(&backup.name, name).await?;
    if !attempts.iter().any(|a| a.number == shard.attempt && a.complete) {
        return Ok(vec![format!("{folder} has no list of files, so nothing in it can be restored")]);
    }
    let checked = store.check(&folder).await?;
    let mut problems = checked.problems();
    if checked.uuid != shard.uuid {
        problems.push("it is not the backup that the catalogue describes".into());
    }
    Ok(problems.into_iter().map(|problem| format!("{folder}: {problem}")).collect())
}
