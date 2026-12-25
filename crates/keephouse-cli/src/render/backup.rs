//! Lists and checks of backups.

use jiff::Timestamp;
use serde::Serialize;

use super::{Page, Tone, list, size};
use crate::backend::backup::{Backup, Catalogue, Kind, NO_PROOF, Report};
use crate::terminal::Look;

/// A backup for scripts. The JSON of [`Backup`] itself is what lies in the bucket, with what keephouse needs to find
/// the files there.
#[derive(Serialize)]
pub struct Saved<'a> {
    name: &'a str,
    cluster: &'a str,
    kind: Kind,
    base: Option<&'a str>,
    finished: Timestamp,
    version: &'a str,
    shards: Vec<SavedShard<'a>>,
    notes: &'a [String],
}

#[derive(Serialize)]
struct SavedShard<'a> {
    shard: &'a str,
    total_bytes: u64,
    stored_bytes: u64,
}

impl<'a> From<&'a Backup> for Saved<'a> {
    fn from(backup: &'a Backup) -> Self {
        let shards = backup.shards.iter().map(|s| SavedShard {
            shard: &s.shard,
            total_bytes: s.total_bytes,
            stored_bytes: s.stored_bytes,
        });
        Self {
            name: &backup.name,
            cluster: &backup.cluster,
            kind: backup.kind,
            base: backup.base.as_deref(),
            finished: backup.finished,
            version: &backup.version,
            shards: shards.collect(),
            notes: &backup.notes,
        }
    }
}

pub fn catalogue(catalogue: &Catalogue, look: Look) -> String {
    let mut page = Page::new(look);
    if catalogue.backups.is_empty() {
        page.line(Tone::Plain, "No complete backups there.");
    } else {
        let rows: Vec<_> = catalogue.backups.iter().map(row).collect();
        // The names say when each began.
        page.table(&["BACKUP", "SIZE", "NEEDS", "CLICKHOUSE"], &rows);
    }
    let lacks = |b: &Backup| b.notes.iter().map(|note| format!("{}: {note}", b.name)).collect::<Vec<_>>();
    let notes: Vec<_> = catalogue.backups.iter().flat_map(lacks).collect();
    list(&mut page, Tone::Caution, "What is not in them:", &notes);
    let unreadable: Vec<_> = catalogue.unreadable.iter().map(|(name, why)| format!("{name}: {why}")).collect();
    list(&mut page, Tone::Caution, "Could not read:", &unreadable);
    page.finish()
}

fn row(backup: &Backup) -> Vec<(Tone, String)> {
    vec![
        (Tone::Plain, backup.name.clone()),
        (Tone::Plain, size(backup.stored_bytes())),
        (Tone::Plain, backup.base.clone().unwrap_or_else(|| "-".into())),
        (Tone::Plain, backup.version.clone()),
    ]
}

pub fn report(report: &Report, look: Look) -> String {
    let mut page = Page::new(look);
    let Backup { name, cluster, .. } = &report.backup;
    let (tone, state) = if report.is_sound() { (Tone::Good, "no damage found") } else { (Tone::Danger, "damaged") };
    page.line(tone, &format!("Backup {name} of cluster {cluster}: {state}"));
    list(&mut page, Tone::Danger, "Problems:", &report.problems);
    if report.is_sound() {
        page.line(Tone::Plain, NO_PROOF);
    }
    list(&mut page, Tone::Caution, "What is not in it:", &report.backup.notes);
    page.finish()
}
