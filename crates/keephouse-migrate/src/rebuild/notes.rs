//! What a rebuild writes into the ledger, and what a later run makes of it.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::parts::Chunk;
use super::shape::{Limits, Names};
use crate::action::Name;

/// Characters of a note in one entry of the ledger. The server takes 128 KiB for a value, and quotes
/// in it are escaped twice on the way.
const PIECE: usize = 24 << 10;

/// A note about the copy is written after its rows are safe in the staging table and before they go
/// into the new one. So a later run knows about every row that may be there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "note", rename_all = "kebab-case")]
pub(crate) enum Note {
    /// From here on, an empty new table is filled.
    Begun(Begun),
    /// The same in a later round. A program that knows of no rounds would take the names of the first one, so it must not
    /// be able to read this.
    BegunAgain(Begun),
    /// The new table is there, and nobody has written to it yet.
    Created(Created),
    /// These rows are about to be attached.
    Staged(Chunk),
    /// They are in the new table.
    Attached {
        staging: String,
        #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
        late: BTreeMap<String, i64>,
    },
    /// They never were, and their staging table is gone.
    Discarded {
        staging: String,
    },
    /// These partitions of the new table are being emptied, and the chunks count as not copied.
    Emptying {
        shard: u32,
        partitions: BTreeSet<String>,
        stagings: BTreeSet<String>,
    },
    Emptied,
    /// The two tables are about to change places. There is no way back from here.
    Swapping,
    /// They did not after all.
    NotSwapped,
    /// All that is left is for a person to do, and the step said what.
    HandedOver,
    /// A person said that the step did not run, and nothing is left of it.
    GivenUp,
    /// A part of a note that is too long for one entry. The parts come one after another.
    Piece {
        number: usize,
        of: usize,
        text: String,
    },
}

impl Note {
    pub fn begun(begun: Begun) -> Self {
        if begun.round > 1 { Self::BegunAgain(begun) } else { Self::Begun(begun) }
    }

    /// What to write into the ledger for this note.
    ///
    /// # Errors
    /// When it is no JSON.
    pub fn entries(&self) -> serde_json::Result<Vec<Value>> {
        let text: Vec<char> = serde_json::to_string(self)?.chars().collect();
        if text.len() <= PIECE {
            return Ok(vec![serde_json::to_value(self)?]);
        }
        let of = text.len().div_ceil(PIECE);
        let piece = |(number, text): (usize, &[char])| Self::Piece { number, of, text: text.iter().collect() };
        text.chunks(PIECE).enumerate().map(piece).map(serde_json::to_value).collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Begun {
    /// Counts how often the copy was started from nothing.
    pub attempt: u32,
    /// The table to rebuild. The file may say something else by the time somebody asks.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub table: Option<Name>,
    pub fingerprint: String,
    /// Of the names of its tables.
    #[serde(default = "first")]
    pub round: u32,
    /// The old table on each host.
    pub uuids: BTreeMap<String, String>,
    pub digest: String,
    /// The settings that limit merges, as they were.
    pub limits: Limits,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Created {
    /// The new table on each host.
    pub uuids: BTreeMap<String, String>,
    /// The settings that limit merges, as the file wants them.
    pub limits: Limits,
}

fn first() -> u32 {
    1
}

impl Begun {
    pub fn names(&self, table: &Name) -> Names {
        Names::new(&self.fingerprint, self.round, table)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct State {
    pub begun: Option<Begun>,
    pub created: Option<Created>,
    pub chunks: Vec<Chunk>,
    /// Nobody knows yet whether it arrived.
    pub open: Option<Chunk>,
    pub emptying: Option<(u32, BTreeSet<String>)>,
    pub swapping: bool,
    pub handed_over: bool,
    /// The parts of a long note so far.
    pieces: Vec<String>,
}

impl State {
    /// # Errors
    /// When an entry is no note.
    pub fn of(entries: &[Value]) -> serde_json::Result<Self> {
        let mut this = Self::default();
        entries.iter().try_for_each(|entry| this.read(entry))?;
        Ok(this)
    }

    /// Whether a table with this UUID is the one that the rebuild began with.
    pub fn is_old(&self, uuid: &str) -> bool {
        self.begun.as_ref().is_some_and(|begun| begun.uuids.values().any(|old| old == uuid))
    }

    /// Whether it is the one that the rebuild made.
    pub fn is_new(&self, uuid: &str) -> bool {
        self.created.as_ref().is_some_and(|created| created.uuids.values().any(|new| new == uuid))
    }

    /// Take the next entry of the ledger.
    ///
    /// # Errors
    /// When it is no note.
    pub fn read(&mut self, entry: &Value) -> serde_json::Result<()> {
        match Note::deserialize(entry)? {
            Note::Piece { number, of, text } => {
                // A run may have died before it had written all of them.
                if number == 0 {
                    self.pieces.clear();
                }
                self.pieces.push(text);
                if number + 1 == of {
                    let note = serde_json::from_str(&std::mem::take(&mut self.pieces).concat())?;
                    self.take(note);
                }
            }
            note => self.take(note),
        }
        Ok(())
    }

    pub fn take(&mut self, note: Note) {
        match note {
            // `read` puts them together.
            Note::Piece { .. } => {}
            Note::Begun(begun) | Note::BegunAgain(begun) => *self = Self { begun: Some(begun), ..Self::default() },
            Note::Created(created) => self.created = Some(created),
            Note::GivenUp => *self = Self::default(),
            Note::Staged(chunk) => self.open = Some(chunk),
            Note::Attached { staging, late } => {
                let chunk = self.open.take_if(|open| open.staging == staging);
                self.chunks.extend(chunk.map(|chunk| Chunk { late, ..chunk }));
            }
            Note::Discarded { staging } => {
                self.open.take_if(|open| open.staging == staging);
            }
            Note::Emptying { shard, partitions, stagings } => {
                self.open.take_if(|open| stagings.contains(&open.staging));
                self.chunks.retain(|chunk| !stagings.contains(&chunk.staging));
                self.emptying = Some((shard, partitions));
            }
            Note::Emptied => self.emptying = None,
            Note::Swapping => self.swapping = true,
            Note::NotSwapped => self.swapping = false,
            Note::HandedOver => self.handed_over = true,
        }
    }

    pub fn of_shard(&self, shard: u32) -> Vec<Chunk> {
        self.chunks.iter().filter(|chunk| chunk.shard == shard).cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rebuild::parts::{Copied, Landing};

    fn chunk(staging: &str, into: &str) -> Chunk {
        Chunk {
            shard: 1,
            staging: staging.into(),
            parts: vec![Copied { name: "all_1_1_0".into(), partition: "all".into(), rows: 3, masked: false }],
            rows: 3,
            into: [(into.to_owned(), Landing { uuids: vec!["u".into()], after: 0 })].into(),
            at: 0,
            late: BTreeMap::new(),
        }
    }

    fn begun(attempt: u32) -> Note {
        in_round(attempt, 1)
    }

    fn in_round(attempt: u32, round: u32) -> Note {
        Note::begun(Begun {
            attempt,
            table: None,
            fingerprint: "f".into(),
            round,
            uuids: [("ch1".to_owned(), "old".to_owned())].into(),
            digest: "d".into(),
            limits: Limits::new(),
        })
    }

    #[test]
    fn a_later_run_knows_what_was_copied() {
        let mut state = State::default();
        let done = |staging: &str| Note::Attached { staging: staging.into(), late: BTreeMap::new() };
        let emptying = Note::Emptying { shard: 1, partitions: ["p".into()].into(), stagings: ["a".into()].into() };
        for note in [
            begun(1),
            Note::Staged(chunk("a", "p")),
            done("a"),
            Note::Staged(chunk("b", "q")),
            done("b"),
            Note::Staged(chunk("c", "q")),
            Note::Discarded { staging: "c".into() },
            emptying,
            Note::Staged(chunk("d", "q")),
        ] {
            // As the ledger keeps it.
            let entries = note.entries().unwrap();
            assert_eq!(serde_json::from_value::<Note>(entries[0].clone()).unwrap(), note);
            assert_eq!(entries.len(), 1);
            state.read(&entries[0]).unwrap();
        }
        assert_eq!(state.chunks, [chunk("b", "q")]);
        assert_eq!(state.open, Some(chunk("d", "q")));
        assert_eq!(state.emptying, Some((1, ["p".into()].into())));

        state.take(Note::Emptied);
        state.take(Note::Swapping);
        assert!(state.emptying.is_none() && state.swapping);
        let late = BTreeMap::from([("q".to_owned(), 5)]);
        state.take(Note::Attached { staging: "d".into(), late: late.clone() });
        assert_eq!(state.chunks[1], Chunk { late, ..chunk("d", "q") });
        state.take(Note::NotSwapped);
        assert!(!state.swapping && state.chunks.len() == 2);
        state.take(begun(2));
        assert!(state.chunks.is_empty() && state.open.is_none());
    }

    #[test]
    fn a_table_is_known_by_its_uuid() {
        let mut state = State::default();
        state.take(begun(1));
        assert!(state.is_old("old") && !state.is_new("new"));
        let uuids = BTreeMap::from([("ch1".to_owned(), "new".to_owned())]);
        state.take(Note::Created(Created { uuids, limits: Limits::new() }));
        assert!(state.is_new("new") && !state.is_new("old") && !state.is_old("new"));
        state.take(Note::GivenUp);
        assert_eq!(state, State::default());
    }

    /// What the program could read before there were rounds.
    #[derive(Deserialize)]
    #[serde(tag = "note", rename_all = "kebab-case")]
    enum Before {
        Begun { fingerprint: String },
    }

    /// It would go on with the names of the first round, whose old table is another one.
    #[test]
    fn an_older_program_does_not_go_on_with_a_later_round() {
        let entry = |round| in_round(1, round).entries().unwrap().remove(0);
        let Before::Begun { fingerprint } = serde_json::from_value(entry(1)).unwrap();
        assert_eq!(fingerprint, "f");
        assert!(serde_json::from_value::<Before>(entry(2)).is_err());
        assert_eq!(State::of(&[entry(2)]).unwrap().begun.unwrap().round, 2);
    }

    #[test]
    fn a_long_note_is_written_in_pieces() {
        let mut long = chunk("a", "p");
        let landing = |n: u32| (format!("2026-{n}\"é"), Landing { uuids: vec!["u".repeat(36)], after: 0 });
        long.into = (0..2000).map(landing).collect();
        let entries = Note::Staged(long.clone()).entries().unwrap();
        assert!(entries.len() > 3, "{}", entries.len());
        assert!(entries.iter().all(|entry| entry.to_string().len() < 40_000));

        let mut state = State::default();
        // A run died in the middle, and the next one began anew.
        for entry in &entries[..2] {
            state.read(entry).unwrap();
        }
        state.read(&begun(1).entries().unwrap()[0]).unwrap();
        for entry in &entries {
            assert_eq!(state.open, None);
            state.read(entry).unwrap();
        }
        assert_eq!(state.open, Some(long));
        // The start is missing.
        assert!(entries[1..].iter().any(|entry| state.read(entry).is_err()));
    }
}
