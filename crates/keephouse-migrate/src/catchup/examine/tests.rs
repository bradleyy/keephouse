use keephouse_schema::Inventory;
use serde_json::{Value, json};

use super::super::book::tests::{applied, book, done, id, intent, name};
use super::super::host::{Hand, Registered};
use super::*;
use crate::action::{Change, Part, Reach};
use crate::facts::{self, Before};
use crate::files::Source;
use crate::history::CATCH_UP;
use crate::ledger::{Record, StepId};
use crate::route::Route;

const REPLICATED: &str = "ENGINE = ReplicatedMergeTree('/t/{uuid}/{shard}', '{replica}') ORDER BY id";

/// A table of database `d`, as a host shows it.
struct Made<'a> {
    name: &'a str,
    uuid: &'a str,
    /// Columns and engine.
    text: String,
    rows: u64,
}

fn made<'a>(name: &'a str, uuid: &'a str, text: &str) -> Made<'a> {
    Made { name, uuid, text: text.into(), rows: 0 }
}

/// `ch1` to `ch4`, two for each shard. `None` for one that does not answer.
fn views(hosts: [Option<Vec<Made<'_>>>; 4]) -> Vec<View> {
    let view = |(index, tables): (usize, Option<Vec<Made<'_>>>)| {
        let (shard, replica) = (index / 2 + 1, index % 2 + 1);
        let label = format!("ch{}:9000", index + 1);
        let database = json!({
            "kind": "database", "database": null, "name": "d", "definition": "CREATE DATABASE d ENGINE = Atomic",
            "normalized": "CREATE DATABASE d ENGINE = Atomic", "uuid": "0", "engine": "Atomic", "stored": "locally",
            "hides_secret": false, "table": null,
        });
        let table = |t: &Made<'_>| {
            let replicates = t.text.contains("Replicated");
            let path = format!("/t/{}/0{shard}", t.uuid);
            json!({
                "kind": "table", "database": "d", "name": t.name, "uuid": t.uuid, "stored": "locally",
                "definition": format!("CREATE TABLE d.{} UUID '{}' {}", t.name, t.uuid, t.text),
                "normalized": format!("CREATE TABLE d.{} {}", t.name, t.text),
                "engine": if replicates { "ReplicatedMergeTree" } else { "MergeTree" },
                "hides_secret": t.text.contains("[HIDDEN]"),
                "table": {
                    "has_own_data": true, "rows": t.rows, "loads_after_others": false,
                    "replica": replicates
                        .then(|| json!({"keeper": "default", "path": path, "replica": format!("r{replica}")})),
                },
            })
        };
        let seen = tables.map(|tables| {
            let objects: Vec<Value> = std::iter::once(database).chain(tables.iter().map(table)).collect();
            let inventory = json!({
                "node": label, "version": "26.3.1.1", "shard": format!("0{shard}"), "replica": format!("r{replica}"),
                "objects": objects, "detached": [], "secrets_withheld": null, "notes": [],
            });
            let mut inventory: Inventory = serde_json::from_value(inventory).unwrap();
            // As the real one is, and those who look something up in it rely on that.
            inventory.objects.sort_by(|a, b| a.key.cmp(&b.key));
            let mut live = Live::of(inventory);
            live.born = Some(0);
            // Its text stands for its hash.
            live.hashes = tables.iter().map(|t| (Item::table(&name(t.name)), t.text.clone())).collect();
            live.names.insert(format!("ch{}", index + 1));
            live
        });
        View {
            label,
            name: format!("ch{}", index + 1),
            shard: u32::try_from(shard).unwrap(),
            node: None,
            seen: seen.ok_or_else(|| "down".to_owned()),
            starts: false,
        }
    };
    hosts.into_iter().enumerate().map(view).collect()
}

fn create(table: &str) -> Action {
    Action::Create { thing: Thing::Table, name: name(table), engine: None, if_absent: false }
}

fn drop_table(table: &str) -> Action {
    Action::Drop { thing: Thing::Table, name: name(table), if_present: false }
}

/// What every host had before the step.
fn before(uuid: &str) -> Vec<Before> {
    before_on(1..=4, uuid, "x")
}

fn before_on(hosts: std::ops::RangeInclusive<usize>, uuid: &str, text: &str) -> Vec<Before> {
    let object = facts::Object { id: uuid.into(), engine: "x".into(), definition: text.into() };
    let of =
        |n: usize| Before { host: format!("ch{n}:9000"), objects: [Some(object.clone()), None], mutations: vec![] };
    hosts.map(of).collect()
}

fn steps(actions: Vec<(Action, Vec<Before>, &[&str])>) -> Vec<Record> {
    let mut records = Vec::new();
    for (n, (action, before, unchecked)) in actions.into_iter().enumerate() {
        records.extend([intent(id("0001", n + 1), action, before), done(id("0001", n + 1), unchecked)]);
    }
    records.push(applied("0001"));
    records
}

fn examine(records: Vec<Record>, views: &[View], evidence: &Evidence, set: &Set) -> Examined {
    let so_far = &SoFar::default();
    Examiner { book: &book(records, set), views, evidence, set, so_far, cluster: Some("c") }.run()
}

fn look(records: Vec<Record>, views: &[View]) -> Examined {
    examine(records, views, &Evidence::default(), &Set::default())
}

/// Host, object, what, and the statements of the repair.
fn told(examined: &Examined) -> Vec<(&str, &str, What, Vec<&str>)> {
    fn of(gap: &Gap) -> (&str, &str, What, Vec<&str>) {
        let Gap { host, object, what, remedy, .. } = gap;
        let statements = match remedy {
            Remedy::Repair { statements, .. } => statements.iter().map(String::as_str).collect(),
            Remedy::Person { .. } => vec![],
        };
        (host.as_str(), object.as_str(), *what, statements)
    }
    examined.gaps.iter().map(of).collect()
}

/// Of the only object that has a gap.
fn advice(examined: &Examined) -> &str {
    let gaps: Vec<&Gap> = examined.gaps.iter().filter(|gap| gap.what != What::Unseen).collect();
    let [Gap { remedy: Remedy::Person { advice }, .. }] = gaps.as_slice() else { panic!("{:#?}", examined.gaps) };
    advice
}

#[test]
fn nobody_knows_who_is_right() {
    let one = "(id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192";
    let two = &format!("{one}, old_parts_lifetime = 7");
    let hosts = || {
        let of = |uuid, text| Some(vec![made("t", uuid, text)]);
        views([of("1", one), of("2", one), of("3", two), of("4", two)])
    };
    let records = || steps(vec![(create("t"), vec![], &[])]);
    let found = look(records(), &hosts());
    assert_eq!(found.gaps.len(), 4);
    assert!(found.fixes.is_empty() && told(&found).iter().all(|gap| gap.3.is_empty()), "{:#?}", found.gaps);

    // When somebody changed two of them, the other two are right. That still is no reason to touch any.
    let hand = Hand { user: "eve".into(), at: 60_000, sure: true };
    let mut evidence = Evidence::default();
    evidence.hands.insert((2, Item::table(&name("t"))), hand.clone());
    evidence.hands.insert((3, Item::table(&name("t"))), hand.clone());
    let found = examine(records(), &hosts(), &evidence, &Set::default());
    assert_eq!(told(&found), [("ch3:9000", "d.t", What::Differs, vec![]), ("ch4:9000", "d.t", What::Differs, vec![])]);
    assert!(found.fixes.is_empty());
    assert!(matches!(&found.gaps[0].cause, Cause::ByHand { user, .. } if user == "eve"));
    let Remedy::Person { advice } = &found.gaps[0].remedy else { panic!() };
    assert!(advice.contains("ALTER TABLE `d`.`t` RESET SETTING old_parts_lifetime"), "{advice}");

    // What somebody did before the migration ran explains nothing.
    for hand in evidence.hands.values_mut() {
        hand.at = -5000;
    }
    assert_eq!(examine(records(), &hosts(), &evidence, &Set::default()).gaps.len(), 4);
}

#[test]
fn only_the_very_table_that_was_dropped_is_dropped() {
    let text = "(id UInt64) ENGINE = MergeTree";
    let records = |unchecked: &'static [&'static str]| {
        steps(vec![(create("t"), vec![], &[]), (drop_table("t"), before("old"), unchecked)])
    };
    let hosts = |uuid| views([Some(vec![]), Some(vec![]), Some(vec![]), Some(vec![made("t", uuid, text)])]);
    let found = look(records(&["ch4:9000"]), &hosts("old"));
    assert_eq!(told(&found), [("ch4:9000", "d.t", What::LeftOver, vec!["DROP TABLE `d`.`t` SYNC"])]);
    assert!(matches!(&found.fixes[0].act, Act::Drop { uuid, .. } if uuid == "old"));
    assert!(matches!(found.gaps[0].remedy, Remedy::Repair { destroys: true, .. }));
    // Another table under the old name.
    let found = look(records(&["ch4:9000"]), &hosts("new"));
    assert!(advice(&found).contains("not the one that the migration was about"), "{:?}", found.gaps);
    // The host did have the step. So somebody made it again.
    let found = look(records(&[]), &hosts("old"));
    assert!(found.fixes.is_empty() && found.gaps.len() == 1, "{:?}", found.gaps);
}

#[test]
fn another_shard_is_no_replica() {
    let hosts = |text: &str| {
        let have = || Some(vec![made("t", "1", text)]);
        views([have(), have(), Some(vec![]), Some(vec![])])
    };
    let records = || steps(vec![(create("t"), vec![], &["ch3:9000", "ch4:9000"])]);
    let found = look(records(), &hosts(&format!("(id UInt64) {REPLICATED}")));
    assert_eq!(found.fixes.len(), 2, "{:#?}", found.gaps);
    let same_path = "(id UInt64) ENGINE = ReplicatedMergeTree('/t/fixed', '{replica}') ORDER BY id";
    let found = look(records(), &hosts(same_path));
    assert!(found.fixes.is_empty(), "{:#?}", found.fixes);
    let Remedy::Person { advice } = &found.gaps[0].remedy else { panic!() };
    assert!(advice.contains("the two shards would share"), "{advice}");
}

#[test]
fn secrets_stay_where_they_are() {
    let have = || Some(vec![made("t", "1", "(id UInt64) ENGINE = MySQL('h', 'd', 't', 'u', '[HIDDEN]')")]);
    let found = look(steps(vec![(create("t"), vec![], &["ch4:9000"])]), &views([have(), have(), have(), Some(vec![])]));
    assert!(advice(&found).contains("holds a password"), "{:?}", found.gaps);
}

/// The text of a step is run only when it changes what a table is, and only from the file that ran.
#[test]
fn steps_that_change_rows_never_run_again() {
    let away: &[&str] = &["ch4:9000"];
    let examine = |text: &str, other_file: bool| {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("0002_more.sql"), text).unwrap();
        let mut set = Set::read(&[Source { scope: None, folder: folder.path().into() }]).unwrap();
        let mut records = steps(vec![(create("t"), vec![], &[])]);
        for (n, step) in set.migrations[0].up.iter().enumerate() {
            // Of a table without rows of its own nobody would need this.
            let was = ["(id UInt64) ENGINE = MergeTree", "(id UInt64, n UInt8) ENGINE = MergeTree"][n.min(1)];
            let known = before_on(1..=3, "1", was);
            let mut record = intent(id("0002_more", n + 1), step.action.clone().within("d"), known);
            if let Record::Intent { intent, .. } = &mut record {
                intent.fingerprint.clone_from(&step.fingerprint);
                intent.title.clone_from(&step.title);
            }
            records.extend([record, done(id("0002_more", n + 1), away)]);
        }
        records.push(applied("0002_more"));
        if other_file {
            set.migrations[0].up[0].fingerprint = "another".into();
        }
        let new = |uuid| Some(vec![made("t", uuid, "(id UInt64, n UInt8) ENGINE = MergeTree")]);
        let old = Some(vec![made("t", "1", "(id UInt64) ENGINE = MergeTree")]);
        super::tests::examine(records, &views([new("1"), new("1"), new("1"), old]), &Evidence::default(), &set)
    };
    let add = "ALTER TABLE t ADD COLUMN n UInt8;";
    let found = examine(&format!("{add}\nTRUNCATE TABLE t;"), false);
    let acts: Vec<&Act> = found.fixes.iter().map(|fix| &fix.act).collect();
    assert!(matches!(acts.as_slice(), [Act::Step { deed: 1, sql, .. }] if sql.contains("ADD COLUMN")), "{acts:?}");
    let unseen = &found.gaps[1];
    assert!(unseen.what == What::Unseen && unseen.object == "0002_more, step 2", "{unseen:?}");

    // What was in the column that goes away may have been needed before.
    let found =
        examine(&format!("{add}\nALTER TABLE t UPDATE n = old WHERE 1;\nALTER TABLE t DROP COLUMN old;"), false);
    assert!(found.fixes.is_empty(), "{:?}", found.fixes);
    assert!(advice(&found).contains("missed 0002_more, step 2 too"), "{}", advice(&found));
    let found = examine(add, true);
    assert!(found.fixes.is_empty(), "{:?}", found.fixes);
    assert!(advice(&found).contains("The file of 0002_more, step 1 is not here"), "{}", advice(&found));
}

/// A replica gets it from the others. A shard has nobody to get it from.
#[test]
fn a_shard_that_missed_work_on_its_rows_is_told() {
    let have = || Some(vec![made("t", "1", &format!("(id UInt64) {REPLICATED}"))]);
    let truncate = || Action::Run { table: Some(name("t")), reach: Reach::Table, harmless: true, known: true };
    let of = |unchecked: &'static [&'static str], hosts: &[View]| {
        let found = look(steps(vec![(create("t"), vec![], &[]), (truncate(), vec![], unchecked)]), hosts);
        told(&found).into_iter().map(|gap| (gap.0.to_owned(), gap.2)).collect::<Vec<_>>()
    };
    let all = views([have(), have(), have(), have()]);
    assert_eq!(of(&["ch4:9000"], &all), []);
    let both = [("ch3:9000".to_owned(), What::Unseen), ("ch4:9000".to_owned(), What::Unseen)];
    assert_eq!(of(&["ch3:9000", "ch4:9000"], &all), both);
    let one_away = views([have(), have(), None, have()]);
    assert_eq!(of(&["ch3:9000", "ch4:9000"], &one_away), both[1..]);
    assert_eq!(of(&["ch4:9000"], &one_away), []);
}

#[test]
fn hosts_that_cannot_be_judged_are_outstanding() {
    let have = || Some(vec![made("t", "1", &format!("(id UInt64) {REPLICATED}"))]);
    let mut hosts = views([have(), have(), Some(vec![]), None]);
    let records = || steps(vec![(create("t"), vec![], &["ch3:9000"])]);
    let found = look(records(), &hosts);
    assert_eq!(found.outstanding, [Open { host: 3, item: None, why: "down".into(), busy: false }]);
    assert_eq!(told(&found).len(), 1);
    // The queue will bring it by itself.
    if let Ok(live) = &mut hosts[2].seen {
        live.busy = Some("busy".into());
    }
    let found = look(records(), &hosts);
    assert_eq!((found.outstanding.len(), found.gaps.len()), (2, 0));
}

#[test]
fn a_place_in_keeper_is_freed_only_for_its_heir() {
    let have = || Some(vec![made("t", "1", &format!("(id UInt64) {REPLICATED}"))]);
    let records = || steps(vec![(create("t"), vec![], &["ch2:9000"])]);
    let hosts = || views([have(), Some(vec![]), have(), have()]);
    let forgets = |hosts: &[View], registered: Registered| {
        let mut evidence = Evidence::default();
        evidence.replicas.insert("/t/1/01".into(), vec![registered]);
        let found = examine(records(), hosts, &evidence, &Set::default());
        told(&found)[0].3.iter().any(|s| s.starts_with("SYSTEM DROP REPLICA 'r2' FROM ZKPATH '/t/1/01'"))
    };
    let registered =
        |host: &str, active| Registered { replica: "r2".into(), host: host.into(), port: "9000".into(), active };
    assert!(forgets(&hosts(), registered("ch2", false)));
    assert!(!forgets(&hosts(), registered("ch2", true)), "it is alive");
    assert!(forgets(&hosts(), registered("ch0", false)), "the machine before had another name");
    assert!(!forgets(&hosts(), registered("ch3", false)), "that is another host of the cluster");
    let mut one_away = hosts();
    one_away[3].seen = Err("down".into());
    assert!(!forgets(&one_away, registered("ch0", false)), "ch0 may be what Keeper calls ch4");
    assert!(forgets(&one_away, registered("ch2", false)));
}

/// A new machine gets the table of the ledger first. The server would refuse to take the place of a replica that
/// is alive, so the plan must not offer that.
#[test]
fn the_ledger_waits_for_the_session_of_the_old_machine() {
    let path = "/keephouse/c/migrations";
    let table: Object = serde_json::from_value(json!({
        "kind": "table", "database": "keephouse", "name": "migrations", "uuid": "9", "stored": "locally",
        "definition": "x", "normalized": "x", "engine": "ReplicatedMergeTree", "hides_secret": false,
        "table": {
            "has_own_data": true, "rows": 1, "loads_after_others": false,
            "replica": {"keeper": "default", "path": path, "replica": "x"},
        },
    }))
    .unwrap();
    let mut hosts = views([Some(vec![]), Some(vec![]), Some(vec![]), Some(vec![])]);
    for live in hosts[..3].iter_mut().flat_map(|view| &mut view.seen) {
        live.items.insert(ledger(), vec![table.clone()]);
    }
    hosts[3].seen.as_mut().unwrap().born = None;
    let look = |active| {
        let old = Registered { replica: "02-r2".into(), host: "ch4".into(), port: "9000".into(), active };
        let mut evidence = Evidence::default();
        evidence.replicas.insert(path.into(), vec![old]);
        examine(steps(vec![]), &hosts, &evidence, &Set::default())
    };
    let create = "create the ledger, keephouse.migrations";
    let free = "SYSTEM DROP REPLICA '02-r2' FROM ZKPATH '/keephouse/c/migrations'";
    let found = look(false);
    assert_eq!(told(&found), [("ch4:9000", "keephouse.migrations", What::Missing, vec![free, create])]);
    assert_eq!(found.outstanding, []);
    let found = look(true);
    assert_eq!(told(&found), [("ch4:9000", "keephouse.migrations", What::Missing, vec![create])]);
    let [open] = found.outstanding.as_slice() else { panic!("{:?}", found.outstanding) };
    assert!(open.busy && open.why.contains("open session of ch4"), "{open:?}");
}

/// It says so itself, in the ledger's own record of what was there before.
#[test]
fn a_run_that_stopped_leaves_hosts_behind_too() {
    let table = |uuid| Some(vec![made("t", uuid, "(id UInt64) ENGINE = MergeTree")]);
    let drop = intent(id("0002", 1), drop_table("t"), before("old"));
    let mut records = steps(vec![(create("t"), vec![], &[])]);
    records.push(drop);
    let hosts = views([Some(vec![]), Some(vec![]), Some(vec![]), table("old")]);
    // Whoever runs the migration again finishes that.
    assert!(look(records.clone(), &hosts).fixes.is_empty());
    // Somebody said that it is done.
    records.push(applied("0002"));
    assert_eq!(told(&look(records, &hosts))[0].3, ["DROP TABLE `d`.`t` SYNC"]);
}

fn alter(table: &str, part: &str) -> Action {
    let changes = vec![Change::Add { part: Part::Column, name: part.into(), if_needed: false }];
    Action::Alter { table: name(table), changes, every_host: false }
}

fn rename(from: &str, to: &str) -> Action {
    Action::Rename { thing: Thing::Table, from: name(from), to: name(to) }
}

const ONE: &str = "(id UInt64) ENGINE = MergeTree";
const TWO: &str = "(id UInt64, n UInt8) ENGINE = MergeTree";

/// The ledger's list of who was away says for ever that a host lacks a step. The definition knows better.
#[test]
fn a_host_stands_where_its_definition_says() {
    let away: &[&str] = &["ch4:9000"];
    let records = || {
        steps(vec![
            (create("t"), vec![], &[]),
            (alter("t", "n"), before_on(1..=3, "1", ONE), away),
            (rename("t", "u"), before_on(1..=3, "1", TWO), away),
        ])
    };
    let hosts = |old: Made<'static>| {
        let new = || Some(vec![made("u", "1", TWO)]);
        views([new(), new(), new(), Some(vec![old])])
    };
    let rename = "RENAME TABLE `d`.`t` TO `d`.`u`";
    let found = look(records(), &hosts(made("t", "1", TWO)));
    assert_eq!(told(&found), [("ch4:9000", "d.u", What::Moved, vec![rename])]);
    let Act::Step { guards, .. } = &found.fixes[0].act else { panic!("{:?}", found.fixes) };
    assert_eq!((guards[0].uuid.as_deref(), guards[0].hash.as_deref()), (Some("1"), Some(TWO)));
    // As it was before the ALTER. That needs its file.
    let found = look(records(), &hosts(made("t", "1", ONE)));
    assert!(advice(&found).contains("The file of 0001, step 2 is not here"), "{:?}", found.gaps);
    // Neither. Its UUID still says that it is the one, and a new name takes nothing away.
    let mine = "(id UInt64, mine UInt8) ENGINE = MergeTree";
    let found = look(records(), &hosts(made("t", "1", mine)));
    assert_eq!(told(&found), [("ch4:9000", "d.u", What::Moved, vec![rename])]);
    let found = look(records(), &hosts(made("u", "1", mine)));
    assert!(found.fixes.is_empty() && !found.gaps.is_empty(), "{:?}", found.gaps);
    // Another table with the same definition is not the one that was meant.
    let found = look(records(), &hosts(made("t", "7", TWO)));
    assert!(found.fixes.is_empty() && !found.gaps.is_empty(), "{:?}", found.gaps);
}

/// Then its UUID is no name, and what it is called and how it is defined has to be enough.
#[test]
fn a_table_that_each_host_made_for_itself_is_renamed() {
    let away: &[&str] = &["ch4:9000"];
    let was = |hosts: usize| (1..=hosts).flat_map(|n| before_on(n..=n, &n.to_string(), ONE)).collect::<Vec<_>>();
    let records_of = |action, hosts| {
        let mut records = steps(vec![(create("t"), vec![], &[]), (action, was(hosts), away)]);
        if let Record::Intent { intent, .. } = &mut records[0] {
            intent.route = Route::Hosts { hosts: vec![] };
        }
        records
    };
    let records = |action| records_of(action, 3);
    let new = |uuid, name| Some(vec![made(name, uuid, ONE)]);
    let with = |uuid, now| views([new("1", now), new("2", now), new("3", now), new(uuid, "t")]);
    let hosts = |now| with("4", now);
    let found = look(records(rename("t", "u")), &hosts("u"));
    assert_eq!(told(&found), [("ch4:9000", "d.u", What::Moved, vec!["RENAME TABLE `d`.`t` TO `d`.`u`"])]);
    // The host went away right after the ledger noted what it has, and somebody made the table anew since.
    let known = || records_of(rename("t", "u"), 4);
    assert_eq!(look(known(), &hosts("u")).fixes.len(), 1);
    assert!(look(known(), &with("8", "u")).fixes.is_empty());
    // To drop something needs more than that.
    let gone = views([Some(vec![]), Some(vec![]), Some(vec![]), new("4", "t")]);
    let found = look(records(drop_table("t")), &gone);
    assert!(advice(&found).contains("run DROP TABLE `d`.`t` SYNC there"), "{:?}", found.gaps);
}

#[test]
fn what_a_host_caught_up_with_is_remembered() {
    let away: &[&str] = &["ch4:9000"];
    let have = || Some(vec![made("t", "1", TWO)]);
    let records = |note: Option<CaughtUp>| {
        let truncate = Action::Run { table: Some(name("t")), reach: Reach::Table, harmless: true, known: true };
        let mut records = steps(vec![
            (create("t"), vec![], &[]),
            (alter("t", "n"), before_on(1..=3, "1", ONE), away),
            (truncate, vec![], away),
        ]);
        let note = note.map(|caught_up| json!({ "outstanding": [], "caught_up": [caught_up] }));
        let of = |note| Record::Progress { id: StepId { step: 0, part: Some(CATCH_UP.into()), ..id("0001", 1) }, note };
        records.extend(note.map(of));
        records
    };
    let all = views([have(), have(), have(), have()]);
    let found = look(records(None), &all);
    // Nobody can see the last step.
    let note = CaughtUp { host: "ch4:9000".into(), born: Some(0), through: 5, but: vec![5], ..CaughtUp::default() };
    assert_eq!(found.caught_up, std::slice::from_ref(&note));
    assert_eq!(told(&found).len(), 1);
    let found = look(records(Some(note.clone())), &all);
    assert_eq!((found.caught_up.as_slice(), found.gaps.len()), (&[][..], 1));

    // With that known, a definition that fits the past is a change by hand, and no step runs again.
    let old = || views([have(), have(), have(), Some(vec![made("t", "1", ONE)])]);
    let found = look(records(Some(note.clone())), &old());
    assert!(found.fixes.is_empty() && matches!(found.gaps[0].cause, Cause::Unknown), "{:?}", found.gaps);
    // Of a new machine in its place it says nothing.
    let mut new = old();
    if let Ok(live) = &mut new[3].seen {
        live.born = Some(1);
    }
    assert_ne!(look(records(Some(note)), &new).gaps[0].cause, Cause::Unknown);
}

/// The queue of a shard with new machines only has nobody who comes back.
#[test]
fn a_shard_that_is_lost_starts_anew() {
    let have = || Some(vec![made("t", "1", &format!("(id UInt64) {REPLICATED}"))]);
    let records = || steps(vec![(create("t"), before("0"), &[])]);
    let mut hosts = views([have(), have(), Some(vec![]), Some(vec![])]);
    for view in &mut hosts[2..] {
        view.seen.as_mut().unwrap().born = Some(1_000_000);
    }
    let of = |replica: &str, active| Registered {
        replica: replica.into(),
        host: format!("old-{replica}"),
        port: "9000".into(),
        active,
    };
    let look = |hosts: &[View], active| {
        let mut evidence = Evidence::default();
        evidence.replicas.insert("/t/1/02".into(), vec![of("r1", false), of("x", active)]);
        examine(records(), hosts, &evidence, &Set::default())
    };
    let gone = |found: &Examined| {
        let of = |gap: &Gap| match &gap.remedy {
            Remedy::Repair { statements, destroys } => {
                (statements.iter().filter(|s| s.starts_with("SYSTEM DROP REPLICA")).count(), *destroys)
            }
            Remedy::Person { .. } => panic!("{gap:?}"),
        };
        found.gaps.iter().map(of).collect::<Vec<_>>()
    };
    let found = look(&hosts, false);
    assert_eq!(gone(&found), [(2, true), (0, false)], "{:#?}", found.gaps);
    assert!(found.gaps[0].message.contains("rows of shard 2 are lost"));
    assert_eq!(gone(&look(&hosts, true)), [(1, false), (0, false)], "somebody has it");
    // The one that does not answer may have the rows.
    hosts[3].seen = Err("down".into());
    assert_eq!(gone(&look(&hosts, false)), [(0, false)]);
}

#[test]
fn a_change_by_hand_on_every_host_is_told() {
    let hosts = |text| {
        let have = || Some(vec![made("t", "1", text)]);
        let mut hosts = views([have(), have(), have(), have()]);
        for live in hosts.iter_mut().flat_map(|view| &mut view.seen) {
            live.changed.insert(Item::table(&name("t")), 60_000);
            live.parts.entry(Item::table(&name("t"))).or_default().add(Part::Column, "id");
        }
        hosts
    };
    let records = |more: Vec<_>| steps([vec![(create("t"), vec![], &[][..])], more].concat());
    let mut evidence = Evidence::default();
    let hand = Hand { user: "eve".into(), at: 60_000, sure: true };
    evidence.hands.insert((1, Item::table(&name("t"))), hand);
    let of = |found: &Examined| told(found).iter().map(|gap| (gap.0.to_owned(), gap.2)).collect::<Vec<_>>();
    let found = examine(records(vec![]), &hosts(ONE), &evidence, &Set::default());
    assert_eq!(of(&found), [("ch2:9000".to_owned(), What::Drifted)]);
    // One host that nobody changed since shows that all are as the migrations left them.
    let mut one = hosts(ONE);
    one[3].seen.as_mut().unwrap().changed.insert(Item::table(&name("t")), 1000);
    assert_eq!(of(&examine(records(vec![]), &one, &evidence, &Set::default())), []);
    // A column that a step added needs no query log.
    let add = vec![(alter("t", "n"), before_on(1..=4, "1", ONE), &[][..])];
    let found = examine(records(add), &hosts(ONE), &Evidence::default(), &Set::default());
    assert_eq!(of(&found).len(), 4, "{:?}", found.gaps);
    assert!(found.gaps[0].message.contains("lacks the column n that 0001, step 2 added"), "{}", found.gaps[0].message);
}

/// Here `plain` was made anew under another name. The host has the new one already.
#[test]
fn what_was_dropped_makes_room_for_a_new_name() {
    let away: &[&str] = &["ch4:9000"];
    let records = steps(vec![
        (create("t"), vec![], &[]),
        (create("t_new"), vec![], &[]),
        (rename("t", "t_old"), before_on(1..=3, "1", ONE), away),
        (rename("t_new", "t"), before_on(1..=3, "2", ONE), away),
        (drop_table("t_old"), before_on(1..=3, "1", ONE), away),
    ]);
    let new = || Some(vec![made("t", "2", ONE)]);
    let hosts = views([new(), new(), new(), Some(vec![made("t", "1", ONE), made("t_new", "2", ONE)])]);
    let found = look(records, &hosts);
    let statements = vec!["DROP TABLE `d`.`t` SYNC", "RENAME TABLE `d`.`t_new` TO `d`.`t`"];
    assert_eq!(told(&found), [("ch4:9000", "d.t", What::Moved, statements)]);
    assert!(matches!(found.gaps[0].remedy, Remedy::Repair { destroys: true, .. }));
    assert!(matches!(&found.fixes[0].act, Act::Drop { uuid, .. } if uuid == "1"), "{:?}", found.fixes);
}

/// With a `distributed_ddl.pool_size` above one, a host that comes back may run what it missed in another order.
/// It did run all of it, so no step may run there again.
#[test]
fn the_queue_lost_the_order() {
    let (three, away): (_, &[&str]) = ("(id UInt64, n UInt16) ENGINE = MergeTree", &["ch4:9000"]);
    let was = |text| before_on(1..=3, "1", text);
    let of = |text| Some(vec![made("t", "1", text)]);
    let hosts = views([of(three), of(three), of(three), of(TWO)]);
    let actions =
        vec![(create("t"), vec![], &[][..]), (alter("t", "n"), was(ONE), away), (alter("t", "n"), was(TWO), away)];
    let set = Set::default();
    let mut read = book(steps(actions), &set);
    for deed in &mut read.deeds {
        deed.tasks.insert("ch4:9000".into(), Task::Finished);
    }
    let (evidence, so_far) = (Evidence::default(), &SoFar::default());
    let found =
        Examiner { book: &read, views: &hosts, evidence: &evidence, set: &set, so_far, cluster: Some("c") }.run();
    assert_eq!(told(&found), [("ch4:9000", "d.t", What::Differs, vec![])]);
    assert!(advice(&found).contains("Compare SHOW CREATE TABLE"), "{:?}", found.gaps);
    assert!(found.fixes.is_empty());
    // The queue forgets it in a week, so the ledger has to know.
    let known: Vec<_> = found.caught_up.iter().map(|known| (known.host.as_str(), known.but.len())).collect();
    assert_eq!(known, [("ch4:9000", 0)]);
}

/// Both have the same definition, so only the UUIDs tell.
#[test]
fn two_tables_that_somebody_swapped() {
    let of = |t, u| Some(vec![made("t", t, ONE), made("u", u, ONE)]);
    let hosts = views([of("1", "2"), of("1", "2"), of("1", "2"), of("2", "1")]);
    let mut evidence = Evidence::default();
    for table in ["t", "u"] {
        let hand = Hand { user: "eve".into(), at: 60_000, sure: true };
        evidence.hands.insert((3, Item::table(&name(table))), hand);
    }
    let records = steps(vec![(create("t"), vec![], &[]), (create("u"), vec![], &[])]);
    let found = examine(records, &hosts, &evidence, &Set::default());
    assert_eq!(told(&found), [("ch4:9000", "d.t", What::Moved, vec![])]);
    assert!(found.gaps[0].message.starts_with("what is called d.t on ch4:9000 should be d.u: eve"), "{:?}", found.gaps);
    assert!(advice(&found).contains("EXCHANGE TABLES"), "{:?}", found.gaps);
    assert!(found.fixes.is_empty());
}

/// With and without the steps in the middle the definition is the same, and the values are not.
#[test]
fn a_definition_that_does_not_tell() {
    let away: &[&str] = &["ch4:9000"];
    let remove = Change::Remove { part: Part::Column, name: "n".into(), if_needed: false };
    let remove = Action::Alter { table: name("t"), changes: vec![remove], every_host: false };
    let records = steps(vec![
        (create("t"), vec![], &[]),
        (remove, before_on(1..=3, "1", TWO), away),
        (alter("t", "n"), before_on(1..=3, "1", ONE), away),
    ]);
    let have = |rows| Some(vec![Made { rows, ..made("t", "1", TWO) }]);
    let found = look(records.clone(), &views([have(1), have(1), have(1), have(1)]));
    let unseen: Vec<_> = told(&found).into_iter().map(|gap| (gap.0, gap.1, gap.2)).collect();
    let both = ["0001, step 2", "0001, step 3"];
    assert_eq!(unseen, both.map(|step| ("ch4:9000", step, What::Unseen)));
    let note = CaughtUp { host: "ch4:9000".into(), born: Some(0), through: 5, ..CaughtUp::default() };
    assert_eq!(found.caught_up, [CaughtUp { but: vec![3, 5], unseen: vec![3, 5], ..note }]);
}

/// It missed one step and has the later ones. Then only the times and the query log show that nobody else was
/// there.
#[test]
fn a_host_that_got_later_steps() {
    let last = "(id UInt64, m UInt8, l UInt8) ENGINE = MergeTree";
    let records = |later: usize| {
        let of = |text| [before_on(1..=3, "1", TWO), before_on(4..=4, "1", text)].concat();
        let all = vec![
            (create("t"), vec![], &[][..]),
            (alter("t", "n"), before_on(1..=3, "1", ONE), &["ch4:9000"][..]),
            (alter("t", "m"), of(ONE), &[][..]),
            (alter("t", "l"), of("(id UInt64, m UInt8) ENGINE = MergeTree"), &[][..]),
        ];
        steps(all.into_iter().take(2 + later).collect())
    };
    // Whether a repair would run the step that is missing. It would need its file.
    let is_found = |later: usize, changed: i64, evidence: &Evidence| {
        let new = || Some(vec![made("t", "1", "(id UInt64, n UInt8, m UInt8, l UInt8) ENGINE = MergeTree")]);
        let mut hosts = views([new(), new(), new(), Some(vec![made("t", "1", last)])]);
        hosts[3].seen.as_mut().unwrap().changed.insert(Item::table(&name("t")), changed);
        let found = examine(records(later), &hosts, evidence, &Set::default());
        advice(&found).contains("The file of 0001, step 2 is not here")
    };
    let none = Evidence::default();
    // The step before the last one is done in second 6, and clocks may differ by five.
    assert!(is_found(1, 6000 + SKEW, &none));
    assert!(!is_found(1, 6001 + SKEW, &none), "somebody changed it later");
    // Between two steps nobody can see a change, unless there is a log.
    assert!(!is_found(2, 8000, &none));
    let mut log = Evidence::default();
    log.reach.insert(3, 0);
    assert!(is_found(2, 8000, &log));
    log.hands.insert((3, Item::table(&name("t"))), Hand { user: "eve".into(), at: 7000, sure: true });
    assert!(!is_found(2, 8000, &log));
}
