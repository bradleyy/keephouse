//! What the ledger's records add up to.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use jiff::Timestamp;
use keephouse_core::{Error, Refusal, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::files::Direction;
use crate::ledger::{FORMAT, Intent, Record, StepId};
use crate::rebuild;
use crate::report::Problem;

/// One row of the ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    pub seq: u64,
    pub epoch: u64,
    /// Milliseconds since 1970 by the server's clock.
    pub at: i64,
    pub run: String,
    pub detail: String,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct History {
    /// The number of the last record.
    pub last: u64,
    /// Whoever took the lock and did not release it. It may be dead.
    pub holder: Option<Holder>,
    /// Since the last record, by the server's clock.
    pub silent: Duration,
    pub migrations: BTreeMap<String, Past>,
    /// Hosts that missed something and were not brought up to date since.
    pub outstanding: Vec<Outstanding>,
    /// The UUIDs of tables that a rebuild set aside before it came to its end.
    pub set_aside: BTreeSet<String>,
}

/// The part of a [`StepId`] under which `kh migrate repair` keeps the list of outstanding hosts.
pub(crate) const CATCH_UP: &str = "catch-up";

/// As `catchup` writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Outstanding {
    /// `host:port`
    pub host: String,
    pub reason: String,
    pub since: Timestamp,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct OutstandingNote {
    pub outstanding: Vec<Outstanding>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Holder {
    pub place: String,
    pub ttl: Duration,
    pub direction: Option<Direction>,
}

/// What is known about one migration.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Past {
    pub applied: Option<Applied>,
    /// The steps of a run up or down that did not reach its end.
    pub open: BTreeMap<StepId, Attempt>,
    /// By the number of the step.
    pub notes: BTreeMap<usize, Vec<Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Applied {
    pub at: i64,
    pub fingerprints: Vec<String>,
    pub by_word: bool,
}

/// The last thing that happened to a step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Attempt {
    /// It may have been sent. Look before sending it again.
    Open {
        /// Names the statement on the servers, together with the epoch.
        seq: u64,
        epoch: u64,
        at: i64,
        /// The time of the last record of that run, after which it sent nothing more.
        ended: i64,
        intent: Box<Intent>,
        /// Why the last run gave up on it.
        problem: Option<Problem>,
    },
    Done {
        fingerprint: String,
    },
    Failed {
        problem: Problem,
    },
}

impl Past {
    /// The direction of the run that did not reach its end.
    pub fn half_way(&self) -> Option<Direction> {
        self.open.keys().next().map(|id| id.direction)
    }
}

impl History {
    /// # Errors
    /// When a record is not one this version understands.
    pub fn fold(mut entries: Vec<Entry>, last: u64) -> Result<Self> {
        // The hosts all return the same rows. Two different ones with one number can only mean that
        // the server forgot a token after days; the older one had the lock.
        entries.sort_by_key(|e| (e.seq, e.at));
        entries.dedup_by_key(|e| e.seq);
        let mut records = Vec::new();
        for entry in entries {
            let head: Value = serde_json::from_str(&entry.detail).unwrap_or_default();
            let newer = head["format"].as_u64().is_some_and(|format| format > u64::from(FORMAT));
            match serde_json::from_str::<Record>(&entry.detail) {
                Ok(record) if !newer => records.push((entry, record)),
                _ => return Err(newer_ledger(entry.seq)),
            }
        }
        let skipped: Vec<u64> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Locked { skipped, .. } => Some(skipped.clone()),
                _ => None,
            })
            .flatten()
            .collect();
        records.retain(|(entry, _)| !skipped.contains(&entry.seq));

        let mut ends: BTreeMap<u64, i64> = BTreeMap::new();
        for (entry, _) in &records {
            let end = ends.entry(entry.epoch).or_insert(entry.at);
            *end = entry.at.max(*end);
        }
        let mut this = Self { last, ..Self::default() };
        for (entry, record) in records {
            this.last = this.last.max(entry.seq);
            let ended = ends.get(&entry.epoch).copied().unwrap_or(entry.at);
            this.add(&entry, ended, record);
        }
        Ok(this)
    }

    fn add(&mut self, entry: &Entry, ended: i64, record: Record) {
        match record {
            Record::Locked { place, ttl_ms, direction, .. } => {
                self.holder = Some(Holder { place, ttl: Duration::from_millis(ttl_ms), direction });
            }
            Record::Released => self.holder = None,
            Record::Beat => {}
            Record::Intent { id, intent } => {
                let attempt = Attempt::Open {
                    seq: entry.seq,
                    epoch: entry.epoch,
                    at: entry.at,
                    ended,
                    intent: Box::new(intent),
                    problem: None,
                };
                self.of(&id).open.insert(id, attempt);
            }
            Record::Progress { id, note } if id.part.as_deref() == Some(CATCH_UP) => {
                self.outstanding = serde_json::from_value::<OutstandingNote>(note).unwrap_or_default().outstanding;
            }
            Record::Progress { id, note } => self.of(&id).notes.entry(id.step).or_default().push(note),
            Record::Done { id, fingerprint, .. } => {
                if let Some(notes) = self.of(&id).notes.get(&id.step).filter(|_| id.part.is_none()) {
                    let tables = rebuild::set_aside(notes);
                    self.set_aside.extend(tables);
                }
                self.of(&id).open.insert(id, Attempt::Done { fingerprint });
            }
            Record::Failed { id, problem } => {
                self.of(&id).open.insert(id, Attempt::Failed { problem });
            }
            Record::Blocked { id, problem: why } => match self.of(&id).open.get_mut(&id) {
                Some(Attempt::Open { problem, .. }) => *problem = Some(why),
                // It stopped before a statement was sent.
                Some(Attempt::Failed { problem }) => *problem = why,
                Some(Attempt::Done { .. }) => {}
                None => {
                    self.of(&id).open.insert(id, Attempt::Failed { problem: why });
                }
            },
            Record::Applied { migration, fingerprints, by_word } => {
                // Somebody may say so of a rebuild that was not at its end.
                let notes = self.migrations.get(&migration).into_iter().flat_map(|past| past.notes.values());
                self.set_aside.extend(notes.flat_map(|notes| rebuild::set_aside(notes)));
                let applied = Some(Applied { at: entry.at, fingerprints, by_word });
                self.migrations.insert(migration, Past { applied, ..Past::default() });
            }
            Record::Reverted { migration } => {
                self.migrations.remove(&migration);
            }
            Record::Forgotten => {
                self.migrations.clear();
                self.outstanding.clear();
                self.set_aside.clear();
            }
        }
    }

    fn of(&mut self, id: &StepId) -> &mut Past {
        self.migrations.entry(id.migration.clone()).or_default()
    }

    pub fn is_applied(&self, migration: &str) -> bool {
        self.migrations.get(migration).is_some_and(|past| past.applied.is_some())
    }
}

fn newer_ledger(seq: u64) -> Error {
    Refusal::new("newer-ledger", format!("record {seq} of keephouse.migrations was written by a newer keephouse"))
        .with_fix("Use that version or a later one")
        .into()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::action::{Action, Reach};
    use crate::report::How;
    use crate::route::Route;

    fn id(step: usize) -> StepId {
        StepId { migration: "0001_a".into(), direction: Direction::Up, step, part: None }
    }

    fn intent() -> Record {
        let action = Action::Run { table: None, reach: Reach::Once, harmless: false, known: true };
        let intent = Intent {
            fingerprint: "f".into(),
            title: "t".into(),
            action,
            route: Route::Once,
            idempotent: false,
            before: vec![],
        };
        Record::Intent { id: id(1), intent }
    }

    fn locked(skipped: Vec<u64>) -> Record {
        Record::Locked { format: FORMAT, place: "here".into(), ttl_ms: 1000, direction: None, skipped }
    }

    fn fold(records: Vec<Record>) -> History {
        let entries = records.into_iter().enumerate().map(|(n, record)| Entry {
            seq: n as u64 + 1,
            epoch: 1,
            at: 0,
            run: "r".into(),
            detail: serde_json::to_string(&record).unwrap(),
        });
        History::fold(entries.collect(), 0).unwrap()
    }

    /// Only then is it known that the new table has every row of the old one.
    #[test]
    fn a_rebuild_that_came_to_its_end_has_set_its_table_aside() {
        let note = |note: Value| Record::Progress { id: id(1), note };
        let begun = note(json!({
            "note": "begun", "attempt": 1, "fingerprint": "f", "uuids": {"ch1": "a", "ch2": "b"}, "digest": "d", "limits": {}
        }));
        let swapping = note(json!({ "note": "swapping" }));
        let done = Record::Done { id: id(1), fingerprint: "f".into(), how: How::Seen, unchecked: vec![] };
        let settled = |by_word| Record::Applied { migration: "0001_a".into(), fingerprints: vec![], by_word };
        let reverted = Record::Reverted { migration: "0001_a".into() };
        let aside = |records: &[&Record]| fold(records.iter().map(|record| (*record).clone()).collect()).set_aside;
        assert!(aside(&[&begun, &swapping]).is_empty());
        assert!(aside(&[&begun, &swapping, &reverted]).is_empty());
        assert!(aside(&[&begun, &done]).is_empty());
        let both = BTreeSet::from(["a".to_owned(), "b".to_owned()]);
        assert_eq!(aside(&[&begun, &swapping, &done, &settled(false), &reverted]), both);
        assert_eq!(aside(&[&begun, &swapping, &settled(true)]), both);
        assert!(aside(&[&begun, &swapping, &done, &Record::Forgotten]).is_empty());
    }

    #[test]
    fn a_step_without_an_end_stays_open() {
        let problem = Problem::new("p", "m");
        let history = fold(vec![locked(vec![]), intent(), Record::Blocked { id: id(1), problem: problem.clone() }]);
        let open = &history.migrations["0001_a"].open[&id(1)];
        assert!(matches!(open, Attempt::Open { seq: 2, problem: Some(p), .. } if *p == problem), "{open:?}");
        assert!(history.holder.is_some() && history.last == 3);
    }

    #[test]
    fn up_down_and_up_again_leaves_nothing_behind() {
        let done = Record::Done { id: id(1), fingerprint: "f".into(), how: How::Seen, unchecked: vec![] };
        let applied = Record::Applied { migration: "0001_a".into(), fingerprints: vec!["f".into()], by_word: false };
        let up = vec![locked(vec![]), intent(), done, applied, Record::Released];
        assert!(fold(up.clone()).is_applied("0001_a"));
        let down = [up.clone(), vec![Record::Reverted { migration: "0001_a".into() }]].concat();
        assert_eq!(fold(down.clone()).migrations.len(), 0);
        let again = fold([down, up.clone()].concat());
        assert!(again.is_applied("0001_a") && again.migrations["0001_a"].open.is_empty() && again.holder.is_none());
        assert_eq!(fold([up, vec![Record::Forgotten]].concat()).migrations.len(), 0);
    }

    #[test]
    fn a_host_that_missed_something_is_known_until_it_was_repaired() {
        let note = |hosts: &[&str]| {
            let since = Timestamp::UNIX_EPOCH;
            let waiting = |host: &&str| Outstanding { host: host.to_string(), reason: "r".into(), since };
            let note = OutstandingNote { outstanding: hosts.iter().map(waiting).collect() };
            let id = StepId { step: 0, part: Some(CATCH_UP.into()), ..id(1) };
            Record::Progress { id, note: serde_json::to_value(note).unwrap() }
        };
        let away = fold(vec![note(&["ch2:9000"])]);
        assert_eq!(away.outstanding[0].host, "ch2:9000");
        // The note is about hosts, so it does not make the migration one that began.
        assert!(away.migrations.is_empty());
        assert!(fold(vec![note(&["ch2:9000"]), note(&[])]).outstanding.is_empty());
        assert!(fold(vec![note(&["ch2:9000"]), Record::Forgotten]).outstanding.is_empty());
    }

    #[test]
    fn an_attempt_knows_when_its_run_ended() {
        let entry = |seq, epoch, at, record: &Record| Entry {
            seq,
            epoch,
            at,
            run: "r".into(),
            detail: serde_json::to_string(record).unwrap(),
        };
        let records = vec![
            entry(1, 1, 10, &locked(vec![])),
            entry(2, 1, 20, &intent()),
            entry(3, 1, 70, &Record::Released),
            entry(4, 4, 99, &locked(vec![])),
        ];
        let history = History::fold(records, 0).unwrap();
        let open = &history.migrations["0001_a"].open[&id(1)];
        assert!(matches!(open, Attempt::Open { at: 20, ended: 70, .. }), "{open:?}");
    }

    /// Its writer had only one host with the record, and so did not act on it.
    #[test]
    fn a_skipped_record_does_not_count() {
        let history = fold(vec![locked(vec![]), intent(), locked(vec![2])]);
        assert_eq!(history.migrations.len(), 0);
    }

    #[test]
    fn records_of_a_newer_version_are_not_guessed_at() {
        for detail in
            [json!({"event": "locked", "format": 2, "place": "", "ttl_ms": 1}), json!({"event": "split"}), json!("")]
        {
            let entry = Entry { seq: 1, epoch: 1, at: 0, run: "r".into(), detail: detail.to_string() };
            let error = History::fold(vec![entry], 0).unwrap_err();
            assert!(error.to_string().contains("newer-ledger"), "{error}");
        }
    }
}
