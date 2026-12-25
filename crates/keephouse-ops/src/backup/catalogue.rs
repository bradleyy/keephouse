//! The list of complete backups. It lies next to them, one file for each.

use std::fmt;

use jiff::Timestamp;
use keephouse_core::text::brief;
use serde::{Deserialize, Serialize};

use super::place::{Kind, parse_name};

/// Rises when an older keephouse would misread an entry.
const FORMAT: u32 = 1;

/// One complete backup of a cluster, as its catalogue entry describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backup {
    pub(super) format: u32,
    /// For example `20261224T014327Z-full`.
    pub name: String,
    pub cluster: String,
    pub kind: Kind,
    /// The full backup that has to be there too.
    pub base: Option<String>,
    pub finished: Timestamp,
    /// The newest version of ClickHouse that ran in the cluster.
    pub version: String,
    pub shards: Vec<Shard>,
    /// What this backup does not have although somebody may expect it, one sentence each.
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shard {
    pub shard: String,
    /// The folder below that of the shard. A new one is used after every failure.
    pub(super) attempt: u32,
    /// ClickHouse's own id of what is in that folder.
    pub(super) uuid: String,
    pub(super) base_uuid: Option<String>,
    /// Size of the tables, with what is in the base.
    pub total_bytes: u64,
    /// What this backup added to the bucket.
    pub stored_bytes: u64,
}

impl Backup {
    pub(super) fn new(name: &str, cluster: &str, kind: Kind, finished: Timestamp) -> Self {
        Self {
            format: FORMAT,
            name: name.into(),
            cluster: cluster.into(),
            kind,
            base: None,
            finished,
            version: String::new(),
            shards: vec![],
            notes: vec![],
        }
    }

    /// Every write that was acknowledged before this moment is in the backup. Of later ones, some are.
    #[must_use]
    pub fn covers(&self) -> Option<Timestamp> {
        parse_name(&self.name).map(|(begun, _)| begun)
    }

    #[must_use]
    pub fn stored_bytes(&self) -> u64 {
        self.shards.iter().map(|s| s.stored_bytes).sum()
    }

    /// Where the files of one shard are, below the place for backups.
    pub(super) fn folder(&self, shard: &Shard) -> String {
        format!("{}/{}/{}", self.name, shard.shard, shard.attempt)
    }

    pub(super) fn shard(&self, name: &str) -> Option<&Shard> {
        self.shards.iter().find(|s| s.shard == name)
    }

    /// Read an entry. The error says why it cannot be used.
    pub(super) fn parse(name: &str, text: &str) -> Result<Self, String> {
        #[derive(Deserialize)]
        struct Format {
            format: u32,
        }
        let found: Format = serde_json::from_str(text).map_err(|_| "it is not an entry of keephouse".to_owned())?;
        if found.format > FORMAT {
            return Err("a newer version of keephouse wrote it".into());
        }
        let backup: Self = serde_json::from_str(text).map_err(brief)?;
        let is_whole = backup.name == name && parse_name(name).is_some_and(|(_, kind)| kind == backup.kind);
        let has_base = backup.kind == Kind::Full || backup.base.is_some();
        if is_whole && has_base { Ok(backup) } else { Err("it contradicts itself".into()) }
    }
}

impl fmt::Display for Backup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {} shard(s), {}", self.name, self.shards.len(), size(self.stored_bytes()))?;
        if let Some(base) = &self.base {
            write!(f, ", needs {base}")?;
        }
        write!(f, ", ClickHouse {}", self.version)?;
        self.notes.iter().try_for_each(|note| write!(f, "\n  {note}"))
    }
}

/// Every backup in one place.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Catalogue {
    /// The oldest first.
    pub backups: Vec<Backup>,
    /// Entries that this keephouse cannot read, and why.
    pub unreadable: Vec<(String, String)>,
}

impl Catalogue {
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Backup> {
        self.backups.iter().find(|b| b.name == name)
    }
}

pub(super) fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "kB", "MB", "GB", "TB"];
    let mut unit = 0;
    let (mut whole, mut tenth) = (bytes, 0);
    while whole >= 1000 && unit + 1 < UNITS.len() {
        (whole, tenth) = (whole / 1000, whole % 1000 / 100);
        unit += 1;
    }
    if unit == 0 { format!("{whole} B") } else { format!("{whole}.{tenth} {}", UNITS[unit]) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entry_that_cannot_be_trusted_is_no_backup() {
        let name = "20261224T014327Z-full";
        let backup = Backup::new(name, "sim", Kind::Full, Timestamp::UNIX_EPOCH);
        let text = serde_json::to_string(&backup).unwrap();
        assert_eq!(Backup::parse(name, &text), Ok(backup));
        for (name, text, why) in [
            (name, "", "not an entry"),
            (name, "{\"format\":2,\"name\":\"x\"}", "newer version"),
            (name, "{\"format\":1,\"name\":\"x\"}", "missing field"),
            ("20261224T014328Z-full", &text, "contradicts"),
            (name, &text.replace("\"full\"", "\"incremental\""), "contradicts"),
        ] {
            assert!(Backup::parse(name, text).unwrap_err().contains(why), "{text}");
        }
        let lost = Backup::new("20261224T014327Z-incremental", "sim", Kind::Incremental, Timestamp::UNIX_EPOCH);
        let text = serde_json::to_string(&lost).unwrap();
        assert!(Backup::parse(&lost.name, &text).is_err(), "an incremental backup without a base");
    }

    #[test]
    fn sizes_are_short() {
        for (bytes, text) in
            [(0, "0 B"), (999, "999 B"), (1234, "1.2 kB"), (84_200_000, "84.2 MB"), (u64::MAX, "18446744.0 TB")]
        {
            assert_eq!(size(bytes), text);
        }
    }
}
