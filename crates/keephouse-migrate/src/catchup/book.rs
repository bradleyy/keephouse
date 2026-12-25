//! What the ledger says about every object: which steps made it what it is, and on which hosts.
//!
//! [`History`] forgets the steps of a migration once that is applied. Here they are the point.

use std::collections::BTreeMap;
use std::fmt;

use jiff::Timestamp;
use keephouse_core::Result;
use keephouse_schema::{Key, Kind};
use serde::{Deserialize, Serialize};

use crate::action::{Action, Name, Thing};
use crate::cluster::Task;
use crate::facts::Before;
use crate::files::{Direction, Set};
use crate::history::{CATCH_UP, Entry, History};
use crate::ledger::{Record, StepId};
use crate::report::How;
use crate::route::Route;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Sort {
    Database,
    Function,
    /// Whatever shares the names of tables.
    Table,
}

/// Something migrations make.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Item {
    pub sort: Sort,
    pub name: Name,
}

impl fmt::Display for Item {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.name.fmt(f)
    }
}

impl Item {
    pub fn new(thing: Thing, name: &Name) -> Self {
        let sort = match thing {
            Thing::Table => Sort::Table,
            Thing::Database => Sort::Database,
            Thing::Function => Sort::Function,
        };
        Self { sort, name: name.clone() }
    }

    pub fn table(name: &Name) -> Self {
        Self::new(Thing::Table, name)
    }

    pub fn database(name: &str) -> Self {
        Self { sort: Sort::Database, name: Name { database: None, name: name.to_owned() } }
    }

    /// `None` for what migrations do not make, such as users.
    pub fn of(key: &Key) -> Option<Self> {
        let sort = match key.kind {
            Kind::Database => Sort::Database,
            Kind::Function => Sort::Function,
            Kind::Table | Kind::Dictionary | Kind::View | Kind::MaterializedView | Kind::InnerTable => Sort::Table,
            _ => return None,
        };
        Some(Self { sort, name: Name { database: key.database.clone(), name: key.name.clone() } })
    }

    /// The database it is in.
    pub fn parent(&self) -> Option<Self> {
        self.name.database.as_deref().map(Self::database)
    }
}

/// A step that was sent, or that was so already.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Deed {
    pub id: StepId,
    pub seq: u64,
    /// When it began and when it was over, by the servers' clock, in milliseconds since 1970.
    pub at: i64,
    pub over: i64,
    /// The mark on its statement.
    pub tag: String,
    pub fingerprint: String,
    pub title: String,
    pub action: Action,
    pub route: Option<Route>,
    pub before: Vec<Before>,
    /// Hosts that nobody could ask when it was done.
    pub unchecked: Vec<String>,
    /// Nobody has looked at the hosts at its end: the run stopped, or a person said that it is done.
    pub unproved: bool,
    /// The run stopped, so a later one goes on with it.
    pub open: bool,
    /// What the queue of ON CLUSTER still knows, by `host:port`.
    pub tasks: BTreeMap<String, Task>,
}

/// What the ledger expects of an object.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Expect {
    pub present: bool,
    /// The steps that made it so, by their place in [`Book::deeds`], also from the time when it had
    /// another name.
    pub deeds: Vec<usize>,
}

/// One step in the history of an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Way {
    /// Its place in [`Book::deeds`].
    pub deed: usize,
    /// What the object was called before the step.
    pub name: Item,
    /// Its place in [`Before::objects`]. `None` when the step was about its database.
    pub place: Option<usize>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct Book {
    pub deeds: Vec<Deed>,
    pub items: BTreeMap<Item, Expect>,
    pub outstanding: Vec<Waiting>,
    /// By `host:port`.
    pub caught_up: BTreeMap<String, CaughtUp>,
    /// Where a note can go: under a migration that is applied.
    pub last_applied: Option<String>,
}

/// What a repair leaves in the ledger for later runs.
///
/// The engine writes such notes too, with nothing but the hosts that are outstanding. So each has all of
/// those, and only what is new of the rest.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Note {
    pub outstanding: Vec<Waiting>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caught_up: Vec<CaughtUp>,
}

/// How far a host has come that once missed something. The record of a step says for ever that it was
/// away. Without this, the next repair would run old steps again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct CaughtUp {
    pub host: String,
    /// When its copy of the ledger was made. A new machine in its place has another.
    pub born: Option<i64>,
    /// It has the steps up to this record of the ledger,
    pub through: u64,
    /// but not these.
    pub but: Vec<u64>,
    /// Of those, the ones that its definition once left open, and will not show any more.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unseen: Vec<u64>,
    /// Tables that a repair made without the rows they had.
    pub empty: Vec<Name>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Waiting {
    pub host: String,
    pub reason: String,
    pub since: Timestamp,
}

impl Book {
    /// `set` fills in the steps for which the ledger has no names: those that were so before, and
    /// those of migrations that somebody only declared to be applied.
    ///
    /// # Errors
    /// When a newer version wrote the ledger.
    pub fn read(mut entries: Vec<Entry>, set: &Set, database: &str) -> Result<Self> {
        let history = History::fold(entries.clone(), 0)?;
        entries.sort_by_key(|e| (e.seq, e.at));
        entries.dedup_by_key(|e| e.seq);
        let records: Vec<(Entry, Record)> = entries
            .into_iter()
            .filter_map(|entry| serde_json::from_str(&entry.detail).ok().map(|record| (entry, record)))
            .collect();
        let skipped: Vec<u64> = records
            .iter()
            .flat_map(|(_, record)| if let Record::Locked { skipped, .. } = record { skipped.as_slice() } else { &[] })
            .copied()
            .collect();
        let mut book = Self::default();
        let mut applied_at: BTreeMap<String, u64> = BTreeMap::new();
        for (entry, record) in records.into_iter().filter(|(entry, _)| !skipped.contains(&entry.seq)) {
            match record {
                Record::Intent { id, intent } => {
                    book.drop_open(&id);
                    book.deeds.push(Deed {
                        tag: tag(database, &id, entry.epoch, entry.seq),
                        id,
                        seq: entry.seq,
                        at: entry.at,
                        over: entry.at,
                        fingerprint: intent.fingerprint,
                        title: intent.title,
                        action: intent.action.within(database),
                        route: Some(intent.route),
                        before: intent.before,
                        unchecked: Vec::new(),
                        unproved: true,
                        open: true,
                        tasks: BTreeMap::new(),
                    });
                }
                Record::Done { id, fingerprint, how, unchecked } => {
                    if let Some(deed) = book.deeds.iter_mut().rfind(|d| d.id == id && d.open) {
                        deed.open = false;
                        deed.over = entry.at;
                        deed.unproved = how == How::Person;
                        deed.unchecked = unchecked;
                    } else {
                        book.fill_in(set, &id, Some(&fingerprint), &entry, database, unchecked);
                    }
                }
                Record::Failed { id, .. } => book.drop_open(&id),
                Record::Applied { migration, by_word, .. } => {
                    let steps = set.find(&migration).map_or(0, |m| m.up.len());
                    for step in (1..=steps).filter(|_| by_word) {
                        let id = StepId { migration: migration.clone(), direction: Direction::Up, step, part: None };
                        if !book.deeds.iter().any(|d| d.id == id) {
                            book.fill_in(set, &id, None, &entry, database, Vec::new());
                        }
                    }
                    // With a step that nobody ended, a person said so.
                    book.deeds.iter_mut().filter(|d| d.id.migration == migration).for_each(|d| d.open = false);
                    applied_at.insert(migration, entry.seq);
                }
                Record::Reverted { migration } => {
                    let since = applied_at.remove(&migration).unwrap_or(0);
                    let went_down =
                        |d: &Deed| d.id.migration == migration && d.id.direction == Direction::Down && d.seq > since;
                    // Otherwise somebody said that it never ran.
                    if !book.deeds.iter().any(went_down) {
                        book.deeds.retain(|d| d.id.migration != migration);
                    }
                    book.deeds.iter_mut().filter(|d| d.id.migration == migration).for_each(|d| d.open = false);
                }
                Record::Forgotten => {
                    book.deeds.clear();
                    book.outstanding.clear();
                    book.caught_up.clear();
                }
                Record::Progress { id, note } if id.part.as_deref() == Some(CATCH_UP) => {
                    let Note { outstanding, caught_up } = serde_json::from_value(note).unwrap_or_default();
                    book.outstanding = outstanding;
                    book.caught_up.extend(caught_up.into_iter().map(|c| (c.host.clone(), c)));
                }
                Record::Progress { id, note } if crate::rebuild::is_given_up(&note) => {
                    let of = |id: &StepId| (id.migration.clone(), id.direction, id.step);
                    book.deeds.retain(|d| of(&d.id) != of(&id));
                }
                Record::Progress { .. }
                | Record::Blocked { .. }
                | Record::Locked { .. }
                | Record::Beat
                | Record::Released => {}
            }
        }
        book.last_applied = history.migrations.into_iter().rfind(|(_, past)| past.applied.is_some()).map(|(id, _)| id);
        for deed in 0..book.deeds.len() {
            book.follow(deed);
        }
        Ok(book)
    }

    /// Whether a table should be in this database.
    pub fn expects_tables(&self, database: &str) -> bool {
        // Nobody saw the end of it, so the table may never have been there. Any other open step found one.
        let is_new = |deed: &Deed| deed.open && matches!(deed.action, Action::Create { .. } | Action::Replace { .. });
        self.items.iter().any(|(item, expect)| {
            let is_made = expect.present && !expect.deeds.last().is_some_and(|deed| is_new(&self.deeds[*deed]));
            is_made && item.sort == Sort::Table && item.name.database.as_deref() == Some(database)
        })
    }

    /// The place for a note.
    pub fn note_id(&self) -> Option<StepId> {
        let migration = self.last_applied.clone()?;
        Some(StepId { migration, direction: Direction::Up, step: 0, part: Some(CATCH_UP.into()) })
    }

    /// A statement that changed nothing, or was recorded anew.
    fn drop_open(&mut self, id: &StepId) {
        self.deeds.retain(|d| !(d.open && d.id == *id));
    }

    fn fill_in(
        &mut self,
        set: &Set,
        id: &StepId,
        fingerprint: Option<&str>,
        entry: &Entry,
        database: &str,
        unchecked: Vec<String>,
    ) {
        let step = set.find(&id.migration).and_then(|m| m.steps(id.direction).get(id.step.checked_sub(1)?));
        let Some(step) = step.filter(|s| fingerprint.is_none_or(|known| known == s.fingerprint)) else { return };
        self.deeds.push(Deed {
            id: id.clone(),
            seq: entry.seq,
            at: entry.at,
            over: entry.at,
            tag: String::new(),
            fingerprint: step.fingerprint.clone(),
            title: step.title.clone(),
            action: step.action.clone().within(database),
            route: None,
            before: Vec::new(),
            unchecked,
            unproved: false,
            open: false,
            tasks: BTreeMap::new(),
        });
    }

    fn follow(&mut self, deed: usize) {
        let mut set = |item: Item, present: bool| {
            let expect = self.items.entry(item).or_default();
            expect.present = present;
            expect.deeds.push(deed);
        };
        match self.deeds[deed].action.clone() {
            Action::Create { thing, name, .. } | Action::Replace { thing, name, .. } => {
                set(Item::new(thing, &name), true);
            }
            Action::Alter { table, .. }
            | Action::Mutate { table }
            | Action::Rework { table, .. }
            | Action::Rebuild { table } => set(Item::table(&table), true),
            Action::Drop { thing: Thing::Database, name, .. } => {
                set(Item::database(&name.name), false);
                for item in self.inside(&name.name) {
                    let expect = self.items.entry(item).or_default();
                    expect.present = false;
                    expect.deeds.push(deed);
                }
            }
            Action::Drop { thing, name, .. } => set(Item::new(thing, &name), false),
            Action::Rename { thing: Thing::Database, from, to } => {
                self.rename(Item::database(&from.name), Item::database(&to.name), deed);
                for item in self.inside(&from.name) {
                    let name = Name { database: Some(to.name.clone()), ..item.name.clone() };
                    self.rename(item, Item::table(&name), deed);
                }
            }
            Action::Rename { thing, from, to } => self.rename(Item::new(thing, &from), Item::new(thing, &to), deed),
            Action::Exchange { first, second } => {
                let (first, second) = (Item::table(&first), Item::table(&second));
                let mut one = self.items.remove(&first).unwrap_or_default();
                let mut other = self.items.remove(&second).unwrap_or_default();
                for expect in [&mut one, &mut other] {
                    expect.present = true;
                    expect.deeds.push(deed);
                }
                self.items.insert(first, other);
                self.items.insert(second, one);
            }
            Action::Insert { .. } | Action::Run { .. } => {}
        }
    }

    fn rename(&mut self, from: Item, to: Item, deed: usize) {
        let mut moved = self.items.remove(&from).unwrap_or_default();
        moved.deeds.push(deed);
        self.items.insert(from, Expect { present: false, deeds: moved.deeds.clone() });
        self.items.insert(to, Expect { present: true, ..moved });
    }

    /// The steps of an object, from the first to the last, each with the name that it had before.
    pub fn trail(&self, item: &Item, expect: &Expect) -> Vec<Way> {
        let mut name = item.clone();
        let back = expect.deeds.iter().rev().map(|&deed| {
            let mut place = Some(0);
            match &self.deeds[deed].action {
                Action::Rename { thing: Thing::Database, from, to } if name.sort == Sort::Table => {
                    if name.name.database.as_ref() == Some(&to.name) {
                        name.name.database = Some(from.name.clone());
                    }
                    place = None;
                }
                Action::Drop { thing: Thing::Database, .. } if name.sort == Sort::Table => place = None,
                Action::Rename { thing, from, to } if name == Item::new(*thing, to) => name = Item::new(*thing, from),
                Action::Exchange { first, second } => {
                    let (first, second) = (Item::table(first), Item::table(second));
                    (name, place) = if name == first { (second, Some(1)) } else { (first, Some(0)) };
                }
                _ => {}
            }
            Way { deed, name: name.clone(), place }
        });
        let mut trail: Vec<Way> = back.collect();
        trail.reverse();
        trail
    }

    fn inside(&self, database: &str) -> Vec<Item> {
        let inside = |item: &&Item| item.name.database.as_deref() == Some(database);
        self.items.keys().filter(inside).cloned().collect()
    }
}

/// As `run.rs` marks its statements.
fn tag(database: &str, id: &StepId, epoch: u64, seq: u64) -> String {
    let scope: String = database.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    format!("keephouse:{scope}:{}:{}{}:{epoch}.{seq}.", id.migration, id.direction.as_str(), id.step)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::files::Source;
    use crate::ledger::Intent;

    pub fn name(name: &str) -> Name {
        Name { database: Some("d".into()), name: name.into() }
    }

    pub fn id(migration: &str, step: usize) -> StepId {
        StepId { migration: migration.into(), direction: Direction::Up, step, part: None }
    }

    /// Each record gets the next number and second.
    pub fn book(records: Vec<Record>, set: &Set) -> Book {
        let entry = |(n, record): (u64, &Record)| Entry {
            seq: n,
            epoch: 1,
            at: i64::try_from(n).unwrap() * 1000,
            run: "r".into(),
            detail: serde_json::to_string(record).unwrap(),
        };
        Book::read((1..).zip(&records).map(entry).collect(), set, "d").unwrap()
    }

    pub fn intent(id: StepId, action: Action, before: Vec<Before>) -> Record {
        let intent = Intent {
            fingerprint: "f".into(),
            title: "t".into(),
            action,
            route: Route::Queue,
            idempotent: false,
            before,
        };
        Record::Intent { id, intent }
    }

    pub fn done(id: StepId, unchecked: &[&str]) -> Record {
        let unchecked = unchecked.iter().map(ToString::to_string).collect();
        Record::Done { id, fingerprint: "f".into(), how: How::Seen, unchecked }
    }

    pub fn applied(migration: &str) -> Record {
        Record::Applied { migration: migration.into(), fingerprints: vec![], by_word: false }
    }

    fn create(table: &str) -> Action {
        Action::Create { thing: Thing::Table, name: name(table), engine: None, if_absent: false }
    }

    fn present(book: &Book) -> Vec<String> {
        book.items.iter().filter(|(_, e)| e.present).map(|(i, _)| i.to_string()).collect()
    }

    #[test]
    fn objects_are_followed_through_their_names() {
        let mut records = Vec::new();
        let rename = Action::Rename { thing: Thing::Table, from: name("a"), to: name("c") };
        let swap = Action::Exchange { first: name("b"), second: name("c") };
        let drop = Action::Drop { thing: Thing::Table, name: name("b"), if_present: false };
        for (n, action) in [create("a"), create("b"), rename, swap, drop].into_iter().enumerate() {
            records.extend([intent(id("0001", n + 1), action, vec![]), done(id("0001", n + 1), &[])]);
        }
        let book = book(records, &Set::default());
        assert_eq!(present(&book), ["d.c"]);
        // What is called c now was made as b. And a, which was b at the end, is gone.
        assert_eq!(book.items[&Item::table(&name("c"))].deeds, [1, 3]);
        assert_eq!(book.items[&Item::table(&name("b"))].deeds, [0, 2, 3, 4]);
        assert!(!book.items[&Item::table(&name("a"))].present);
        let trail = |of: &str| {
            let item = Item::table(&name(of));
            let trail = book.trail(&item, &book.items[&item]);
            trail.into_iter().map(|way| (way.name.name.name, way.place.unwrap())).collect::<Vec<_>>()
        };
        assert_eq!(trail("c"), [("b".to_owned(), 0), ("b".to_owned(), 0)]);
        let of_b = [("a", 0), ("a", 0), ("c", 1), ("b", 0)];
        assert_eq!(trail("b"), of_b.map(|(name, place)| (name.to_owned(), place)));
    }

    #[test]
    fn what_failed_or_never_ran_does_not_count() {
        let failed = Record::Failed { id: id("0002", 1), problem: crate::report::Problem::new("x", "x") };
        let mut records = vec![
            intent(id("0001", 1), create("a"), vec![]),
            done(id("0001", 1), &["ch2:9000"]),
            applied("0001"),
            intent(id("0002", 1), create("b"), vec![]),
            failed,
            intent(id("0002", 1), create("c"), vec![]),
        ];
        let half = book(records.clone(), &Set::default());
        assert_eq!(present(&half), ["d.a", "d.c"]);
        assert_eq!(half.deeds[0].unchecked, ["ch2:9000"]);
        assert!(!half.deeds[0].open && half.deeds[1].open);
        assert_eq!(half.last_applied.as_deref(), Some("0001"));
        assert_eq!(half.deeds[1].tag, "keephouse:d:0002:up1:1.6.");
        assert!(half.expects_tables("d") && !half.expects_tables("other"));
        let expects = |action| {
            let records = [&records[..3], &[intent(id("0002", 1), action, vec![])]].concat();
            book(records, &Set::default()).expects_tables("d")
        };
        assert!(expects(Action::Mutate { table: name("a") }));
        assert!(!expects(Action::Drop { thing: Thing::Table, name: name("a"), if_present: false }));

        records.push(Record::Reverted { migration: "0001".into() });
        let never = book(records.clone(), &Set::default());
        assert_eq!(present(&never), ["d.c"], "somebody said that it never ran");
        assert!(!never.expects_tables("d"), "nobody knows whether c was made");
        records.push(Record::Forgotten);
        assert_eq!(present(&book(records, &Set::default())), Vec::<String>::new());
    }

    /// The copy of a rebuild is dropped then, on the way back too, and nobody should wait for it.
    #[test]
    fn a_rebuild_that_was_given_up_leaves_no_deeds() {
        let down = StepId { direction: Direction::Down, ..id("0002", 1) };
        let part = StepId { part: Some("create".into()), ..down.clone() };
        let mut records = vec![
            intent(id("0001", 1), create("a"), vec![]),
            done(id("0001", 1), &[]),
            applied("0001"),
            applied("0002"),
            intent(part.clone(), create("a__rebuild_1"), vec![]),
            done(part, &[]),
        ];
        assert_eq!(present(&book(records.clone(), &Set::default())), ["d.a", "d.a__rebuild_1"]);
        records.push(Record::Progress { id: down, note: serde_json::json!({ "note": "given-up" }) });
        assert_eq!(present(&book(records, &Set::default())), ["d.a"]);
    }

    /// The engine's notes say nothing about it, and must not make anybody forget it.
    #[test]
    fn who_caught_up_stays_known() {
        let of = |host: &str, through| CaughtUp { host: host.into(), born: Some(5), through, ..CaughtUp::default() };
        let note = |note: serde_json::Value| Record::Progress {
            id: StepId { step: 0, part: Some(CATCH_UP.into()), ..id("0001", 1) },
            note,
        };
        let own = |caught_up| note(serde_json::to_value(Note { outstanding: vec![], caught_up }).unwrap());
        let waiting = Waiting { host: "ch3:9000".into(), reason: "down".into(), since: Timestamp::UNIX_EPOCH };
        let engines = note(serde_json::json!({ "outstanding": [waiting] }));
        let mut records = vec![own(vec![of("ch1:9000", 2), of("ch2:9000", 2)]), own(vec![of("ch2:9000", 7)]), engines];
        let read = book(records.clone(), &Set::default());
        assert_eq!(read.outstanding, [waiting]);
        let through: Vec<u64> = read.caught_up.values().map(|c| c.through).collect();
        assert_eq!(through, [2, 7]);
        records.push(Record::Forgotten);
        let read = book(records, &Set::default());
        assert!(read.caught_up.is_empty() && read.outstanding.is_empty());
    }

    #[test]
    fn a_migration_that_was_reverted_leaves_nothing() {
        let down = StepId { direction: Direction::Down, ..id("0001", 1) };
        let drop = Action::Drop { thing: Thing::Table, name: name("a"), if_present: false };
        let book = book(
            vec![
                intent(id("0001", 1), create("a"), vec![]),
                done(id("0001", 1), &[]),
                applied("0001"),
                intent(down.clone(), drop, vec![]),
                done(down, &["ch2:9000"]),
                Record::Reverted { migration: "0001".into() },
            ],
            &Set::default(),
        );
        assert_eq!(present(&book), Vec::<String>::new());
        assert_eq!(book.items[&Item::table(&name("a"))].deeds, [0, 1], "a host may still have it");
        assert_eq!(book.last_applied, None);
    }

    #[test]
    fn files_fill_in_what_the_ledger_does_not_name() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(
            folder.path().join("0001_a.sql"),
            "CREATE TABLE IF NOT EXISTS a (x UInt8) ENGINE = Memory;\nCREATE FUNCTION f AS (x) -> x;",
        )
        .unwrap();
        let set = Set::read(&[Source { scope: None, folder: folder.path().into() }]).unwrap();
        let fingerprint = set.migrations[0].up[0].fingerprint.clone();
        let already =
            |fingerprint| Record::Done { id: id("0001_a", 1), fingerprint, how: How::Already, unchecked: vec![] };
        assert_eq!(present(&book(vec![already(fingerprint)], &set)), ["d.a"]);
        assert!(book(vec![already("another".into())], &set).items.is_empty(), "the file says something else now");
        let word = Record::Applied { migration: "0001_a".into(), fingerprints: vec![], by_word: true };
        assert_eq!(present(&book(vec![word], &set)), ["f", "d.a"]);
    }
}
