//! `kh backup verify`.

use std::fmt;

use keephouse_core::Result;
use keephouse_core::event::Event;
use keephouse_core::plan::OpCx;
use keephouse_core::text::size;

use super::catalogue::{Backup, Shard};
use super::machine::{Read, read_table};
use super::place::Place;
use super::store::{Item, Store};

/// How much [`verify`] looks at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Depth {
    /// That every object is there and has the right size. Takes seconds and reads no data.
    Objects,
    /// Also read the tables from the bucket and compare them with their checksums. It reads everything,
    /// so it takes as long as a restore. One server does it, with two threads and at low priority.
    Contents,
}

/// What [`verify`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub backup: Backup,
    pub depth: Depth,
    /// What is broken. Empty means that nothing was found.
    pub problems: Vec<String>,
    /// Tables with rows that [`Depth::Contents`] cannot read. ClickHouse opens only tables of the
    /// `MergeTree` family in a backup, and none of an incremental one when its base has been moved.
    pub not_read: Vec<String>,
    /// Tables that were read.
    pub read: usize,
    /// Where ClickHouse reads the base when it is not in this place, as after the bucket was copied.
    pub other_bases: Vec<String>,
}

impl Report {
    #[must_use]
    pub fn is_sound(&self) -> bool {
        self.problems.is_empty()
    }

    /// What the check shows, one sentence each.
    #[must_use]
    pub fn proves(&self) -> Vec<String> {
        if !self.is_sound() {
            return vec![];
        }
        let with_base = self.backup.base.as_ref().map_or(String::new(), |base| format!(" and of its base {base}"));
        let mut proves = vec![format!(
            "Every object of {} shard(s){with_base} is there and has the right size.",
            self.backup.shards.len()
        )];
        if self.depth == Depth::Contents {
            proves.push(format!("The rows of {} table(s) can be read and fit their checksums.", self.read));
        }
        proves
    }

    /// What it does not show, one sentence each.
    #[must_use]
    pub fn does_not_prove(&self) -> Vec<String> {
        let mut open = Vec::new();
        if self.depth == Depth::Objects {
            open.push("Whether the objects have the right bytes in them; check the contents for that.".to_owned());
        } else {
            open.push(
                "Whether default_compression_codec.txt and metadata_version.txt of each part are intact. ClickHouse has \
                 no checksum of these two. They hold no rows."
                    .into(),
            );
            if !self.not_read.is_empty() {
                let tables = self.not_read.join(", ");
                open.push(format!("Whether these tables can be read, which only a restore shows: {tables}."));
            }
        }
        if !self.other_bases.is_empty() {
            open.push(format!(
                "Whether the incremental backup and the base in this place fit together. ClickHouse reads the base where it \
                 was when the backup was made, at {}. The base that is here, which a restore uses, was read by itself.",
                self.other_bases.join(", ")
            ));
        }
        open.push("Whether the backup can be restored; try that in another cluster from time to time.".into());
        open.push("Whether the right rows were in the tables when the backup was made.".into());
        open.extend(self.backup.notes.iter().map(|note| format!("Known to be missing: {note}.")));
        open
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = if self.is_sound() { "no damage found" } else { "damaged" };
        write!(f, "{}: {state} ({})", self.backup.name, size(self.backup.stored_bytes()))?;
        let mut list = |head: &str, lines: &[String]| {
            if lines.is_empty() {
                return Ok(());
            }
            write!(f, "\n{head}:")?;
            lines.iter().try_for_each(|line| write!(f, "\n  {line}"))
        };
        list("Problems", &self.problems)?;
        list("This shows", &self.proves())?;
        list("This does not show", &self.does_not_prove())
    }
}

/// Check a backup, and the one it is built on.
///
/// # Errors
/// When it is not in the catalogue, or the servers or the bucket cannot be asked. A damaged backup is
/// not an error but a [`Report`] with problems.
pub async fn verify(cx: &OpCx, place: &Place, name: &str, depth: Depth) -> Result<Report> {
    let store = Store::open(cx, place).await?;
    let backup = store.backup(name).await?;
    let problems = damage(&store, &backup).await?;
    let mut report = Report { backup, depth, problems, not_read: vec![], read: 0, other_bases: vec![] };
    if depth == Depth::Contents && report.is_sound() {
        read_all(&store, &mut report).await?;
    }
    Ok(report)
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

async fn read_all(store: &Store<'_>, report: &mut Report) -> Result<()> {
    let base = match &report.backup.base {
        Some(base) => Some(store.backup(base).await?),
        None => None,
    };
    for shard in report.backup.shards.clone() {
        let items = tables_with_rows(store, &report.backup, &shard).await?;
        read_tables(store, report, &report.backup.folder(&shard), &shard.shard, &items).await?;
        let Some((base, below)) = base.as_ref().and_then(|base| Some((base, base.shard(&shard.shard)?))) else {
            continue;
        };
        let folder = base.folder(below);
        let used = store.check(&report.backup.folder(&shard)).await?.base;
        // The engine that opens a backup takes no other address for the base than the one written there.
        if shard.base_uuid.is_none() || used == format!("S3('{}')", store.place.url(&folder)) {
            continue;
        }
        // All of it: a file is taken from the base when it has the same bytes, whatever its table is called.
        let below = tables_with_rows(store, base, below).await?;
        read_tables(store, report, &folder, &format!("{} of {}", shard.shard, base.name), &below).await?;
        report.other_bases.push(used);
    }
    Ok(())
}

async fn tables_with_rows(store: &Store<'_>, backup: &Backup, shard: &Shard) -> Result<Vec<Item>> {
    let mut items = store.contents(&backup.folder(shard)).await?;
    items.retain(|item| item.has_data);
    Ok(items)
}

async fn read_tables(store: &Store<'_>, report: &mut Report, folder: &str, shard: &str, items: &[Item]) -> Result<()> {
    for item in items {
        let name = format!("{}.{} of shard {shard}", item.database, item.name);
        store.cx.events.emit(Event::StepProgress { step: "verify".into(), message: format!("reading {name}") });
        // One without parts belongs to another family, or holds users or functions.
        let read = match item.parts {
            0 => Read::CannotOpen,
            _ => read_table(store.cx, &store.via, (store.place, folder), (&item.database, &item.name)).await?,
        };
        match read {
            Read::CannotOpen => report.not_read.push(name),
            Read::Parts { sound, broken } => {
                report.read += 1;
                let lost = item.parts.saturating_sub(sound);
                if !broken.is_empty() || lost > 0 {
                    let examples = if broken.is_empty() { String::new() } else { format!(": {}", broken.join("; ")) };
                    let problem = format!("{name}: {lost} of {} parts cannot be read{examples}", item.parts);
                    report.problems.push(problem);
                }
            }
        }
    }
    Ok(())
}
