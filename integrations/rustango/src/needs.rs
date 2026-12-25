//! What the migrations of rustango and those of ClickHouse need of each other.
//!
//! A ClickHouse file waits with `-- requires: rustango:<app>:<id>`, and a migration of rustango with a gate.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use keephouse_app::needs::{Step, circles, gone};
use keephouse_core::check::{Finding, Severity};
use keephouse_core::{Refusal, Result};
use keephouse_migrate::Set;
use serde_json::json;

use crate::APP;
use crate::files::{File, Files};
use crate::gate::Gate;
use crate::ledger::{Ledger, Ledgers, Row, no_ledger};

/// What the program and its folder say, before any server is asked.
pub(crate) struct Needs {
    /// `None` if there are none in `folder`.
    files: Option<Files>,
    folder: PathBuf,
    gates: Vec<Gate>,
}

impl Needs {
    /// # Errors
    /// When a file of rustango cannot be read.
    pub fn read(folder: &Path) -> Result<Self> {
        Ok(Self::new(folder, Files::read(folder)?, inventory::iter::<Gate>.into_iter().copied()))
    }

    fn new(folder: &Path, files: Option<Files>, gates: impl IntoIterator<Item = Gate>) -> Self {
        let mut gates: Vec<Gate> = gates.into_iter().collect();
        gates.sort_by_key(|gate| (gate.app, gate.migration, gate.line));
        Self { files, folder: folder.to_owned(), gates }
    }

    /// Whether a crate is linked whose migrations are not in this project. It may also be that somebody has forgotten
    /// them, so only the ledger of rustango can say that such a gate does not matter.
    fn is_unused(&self, gate: &Gate) -> bool {
        self.files.as_ref().is_some_and(|files| files.0.iter().all(|file| file.app != gate.app))
    }

    /// The gates that rustango will ask.
    fn used(&self) -> impl Iterator<Item = &Gate> {
        self.gates.iter().filter(|gate| !self.is_unused(gate))
    }

    pub fn has_used_gates(&self) -> bool {
        self.used().next().is_some()
    }

    pub fn has_gates(&self) -> bool {
        !self.gates.is_empty()
    }

    /// Whether either side can need something of the other.
    pub fn is_linked(&self, set: &Set) -> bool {
        self.has_gates() || APP.is_wanted(set)
    }

    /// The names that rustango's files have. `None` if there are no files to look at.
    fn known(&self) -> Option<BTreeSet<String>> {
        self.files.as_ref().map(Files::tokens)
    }

    /// What ClickHouse migrations wait for and no file has.
    pub fn not_there(&self, set: &Set) -> BTreeSet<String> {
        self.known().map(|known| APP.not_there(set, &known)).unwrap_or_default()
    }

    /// The same as refusals.
    pub fn unknown(&self, set: &Set) -> Vec<Refusal> {
        self.known().map(|known| APP.unknown(set, &known)).unwrap_or_default()
    }

    /// Gates that wait for a file that does not exist, or that rustango would ask too late or never.
    pub fn wrong_gates(&self, set: &Set) -> Vec<Refusal> {
        let mut found = Vec::new();
        for gate in self.used() {
            let Gate { app, migration, file, line, .. } = gate;
            for id in gate.needs.iter().filter(|id| set.find(id).is_none()) {
                let reason = format!("{file}, line {line}: there is no ClickHouse migration {id}");
                found.push(
                    Refusal::new("missing-requirement", reason).with_fix("Write the name of its file without .sql"),
                );
            }
            let Some(files) = &self.files else { continue };
            let of_the_app: Vec<&File> = files.0.iter().filter(|file| file.app == *app).collect();
            // A squash leaves gates out, because every database that is older has passed them.
            if of_the_app.iter().any(|file| file.body.replaces.iter().any(|id| id == migration)) {
                continue;
            }
            let Some(theirs) = of_the_app.iter().find(|file| file.id == *migration) else {
                let names = of_the_app.iter().map(|file| file.id.as_str()).collect::<Vec<_>>().join(", ");
                let reason = format!("{file}, line {line}: the app {app} has no migration {migration}");
                found.push(Refusal::new("missing-requirement", reason).with_fix(format!("There are {names}")));
                continue;
            };
            let path = theirs.path.display();
            if theirs.body.runs(migration) {
                if !theirs.body.begins_with(migration) {
                    let reason = format!(
                        "{file}, line {line}: {app}:{migration} would wait for ClickHouse only after what stands above \
                         the operation `data_rust` with the id {migration}"
                    );
                    let fix = format!("Move that operation to the top of the operations of {path}");
                    found.push(Refusal::new("gate-not-in-file", reason).with_fix(fix));
                }
            } else {
                let reason = format!(
                    "{file}, line {line}: {app}:{migration} would not wait for ClickHouse, because its file does not \
                     say so"
                );
                let fix = format!("Put this first into the operations of {path}: {}", operation(migration));
                found.push(Refusal::new("gate-not-in-file", reason).with_fix(fix));
            }
        }
        found
    }

    /// Migrations that wait for each other, also with others of both sides in between.
    pub fn circles(&self, set: &Set) -> Vec<Refusal> {
        let before = self.order(set);
        circles(self.used().map(Gate::token), |name| before.get(name).cloned().unwrap_or_default())
    }

    /// Worth a word, but no reason to stop.
    pub fn remarks(&self, set: &Set, ledgers: Option<&Ledgers>) -> Vec<String> {
        let unused = self.gates.iter().filter(|gate| self.is_unused(gate)).map(|gate| {
            let Gate { app, file, line, .. } = gate;
            let folder = self.folder.display();
            format!(
                "{file}, line {line}: this project has no migrations of an app {app}, so nothing waits here. If they are \
                 not beside `{folder}`, say where with `rustango_migrations` in config/clickhouse.toml"
            )
        });
        let mut remarks: Vec<String> = unused.collect();
        if self.files.is_none() && self.is_linked(set) {
            remarks.push(format!(
                "there are no migrations of rustango in `{}` or beside it, so their names and gates were not checked. Say \
                 where they are with `rustango_migrations` in config/clickhouse.toml",
                self.folder.display()
            ));
        }
        for ledger in ledgers.into_iter().flat_map(|ledgers| &ledgers.0) {
            if let Err(why) = &ledger.rows {
                let at = ledger.place.at();
                remarks.push(format!("nobody knows what rustango has applied{at}, which is not active: {why}"));
            }
        }
        remarks
    }

    /// Why the ClickHouse migrations `back` cannot be taken back. With `never_ran` somebody vouches for it that what
    /// nobody can read has no migrations.
    pub fn keeps(&self, back: &BTreeSet<&str>, ledgers: &Ledgers, never_ran: bool) -> Vec<Refusal> {
        let gates = self.gates.iter().flat_map(|gate| gate.needs.iter().map(move |id| (gate, *id)));
        let gates: Vec<(&Gate, &str)> = gates.filter(|(_, id)| back.contains(id)).collect();
        if gates.is_empty() {
            return Vec::new();
        }
        // Said once, however many gates there are.
        let unknown = |why: String, fix: &str| {
            let needs: Vec<String> = gates.iter().map(|(gate, id)| format!("{} needs {id}", gate.token())).collect();
            let reason = format!("{}, and nobody can tell whether that is applied{why}", needs.join(", "));
            Refusal::new("no-rustango-ledger", reason).with_fix(fix)
        };
        let mut found = Vec::new();
        for ledger in &ledgers.0 {
            let at = ledger.place.at();
            match &ledger.rows {
                Ok(Some(rows)) => {
                    for (gate, id) in &gates {
                        let mut all = rows.iter().enumerate();
                        if let Some((index, row)) = all.find(|(_, row)| holds(gate, row) && !row.is_untouched) {
                            found.push(needed(gate, id, ledger, index, row));
                        }
                    }
                }
                Ok(None) if ledger.is_missing() && !never_ran => found.push(unknown(
                    format!("{at}: {}", no_ledger()),
                    "If rustango has never run there, say so with --without-rustango",
                )),
                // The one of an inactive tenant, whose database may be gone for good. Only a person knows that.
                Err(_) if !never_ran => found.push(unknown(
                    format!("{at}, whose database cannot be read"),
                    "If that database is gone for good, say so with --without-rustango",
                )),
                // Somebody vouches for it, or it is a new database of a tenant.
                Ok(None) | Err(_) => (),
            }
        }
        found
    }

    /// Whether what is applied `here`, on ClickHouse, has anything to do with rustango.
    pub fn matter_to(&self, set: &Set, here: &BTreeSet<String>) -> bool {
        !APP.waits(set, here, &BTreeSet::new()).is_empty()
            || self.gates.iter().flat_map(|gate| gate.needs).any(|id| here.contains(*id))
    }

    /// Migrations of one side that are applied without what they need from the other. `here` are those of ClickHouse.
    pub fn broken(&self, set: &Set, here: &BTreeSet<String>, ledgers: &Ledgers) -> Vec<Finding> {
        let there = ledgers.applied();
        let mut found = Vec::new();
        for wait in APP.waits(set, here, &there) {
            let needed = format!("{}{}", wait.requires, ledgers.lacking(&wait.requires));
            let fix = format!("Run `{}`, or take this one back", apply(&wait.requires));
            found.push(gone(Severity::Warning, &wait.migration, &needed, fix));
        }
        for gate in &self.gates {
            let token = gate.token();
            if there.contains(&token)
                || ledgers.0.iter().any(|l| l.known().iter().any(|r| r.is_applied() && holds(gate, r)))
            {
                for id in gate.needs.iter().filter(|id| !here.contains(**id)) {
                    found.push(gone(Severity::Critical, &token, id, "Run `manage clickhouse apply`".into()));
                }
            }
        }
        found
    }

    /// What has to run before what, on both sides.
    fn order(&self, set: &Set) -> BTreeMap<String, Vec<Step>> {
        let mut before: BTreeMap<String, Vec<Step>> = BTreeMap::new();
        let mut add = |from: &str, how, to: String| before.entry(from.to_owned()).or_default().push(Step { how, to });
        let files = self.files.as_ref().map_or(&[][..], |files| &files.0);
        // A squash runs in place of those that it replaces.
        let real = |name: String| {
            let replaces = |file: &&File| file.body.replaces.iter().any(|id| APP.token(&file.app, id) == name);
            files.iter().find(replaces).map_or_else(|| name.clone(), |file| APP.token(&file.app, &file.id))
        };
        for migration in &set.migrations {
            for other in set.before(migration) {
                add(&migration.id, "runs after", other.id.clone());
            }
            for name in APP.ours(&migration.waits_for) {
                add(&migration.id, "waits for", real(name.clone()));
            }
        }
        for file in files {
            let from = APP.token(&file.app, &file.id);
            for parent in &file.body.parents {
                add(&from, "runs after", real(APP.token(&file.app, parent)));
            }
            for other in &file.body.depends_on {
                add(&from, "runs after", real(format!("rustango:{other}")));
            }
        }
        for gate in self.used() {
            for id in gate.needs {
                add(&gate.token(), "waits for the ClickHouse migration", (*id).to_owned());
            }
        }
        before
    }
}

/// Whether this row has passed the gate, under the name of the gate or another one.
fn holds(gate: &Gate, row: &Row) -> bool {
    row.app == gate.app && (row.is(gate.migration) || row.body.runs(gate.migration))
}

fn needed(gate: &Gate, id: &str, ledger: &Ledger, index: usize, row: &Row) -> Refusal {
    let (token, at) = (gate.token(), ledger.place.at());
    if row.is_applied() && row.id != gate.migration && !row.body.replaces.is_empty() {
        let reason = format!("{token} is applied{at}, as a part of {}, and needs {id}", row.id);
        let fix = "rustango takes no squashed migration back. Undo this one with a new ClickHouse migration";
        return Refusal::new("needed-by-rustango", reason).with_fix(fix);
    }
    let (reason, fix) = match row.state.as_str() {
        "applied" => (
            format!("{token} is applied{at} and needs {id}"),
            format!("Take that back first: `{}`", ledger.way_back(index)),
        ),
        "rolling_back" => (
            format!("{token} is half taken back{at} and needs {id}"),
            "Finish that first with the same `manage dbmigrate down` as before".into(),
        ),
        "running" | "partial" | "failed" => (
            format!("{token} has begun{at}, is not finished and needs {id}"),
            format!("Finish that first with `{}`, then take it back", apply(&token)),
        ),
        state => (
            format!("{token} is in a state{at} that this version does not know, `{state}`, and needs {id}"),
            "Look with `manage dbmigrate status`".into(),
        ),
    };
    Refusal::new("needed-by-rustango", reason).with_fix(fix)
}

/// The command that applies this migration of rustango.
pub(crate) fn apply(token: &str) -> String {
    format!("manage dbmigrate apply {}", token.trim_start_matches("rustango:"))
}

/// What makes rustango ask the gate. A new database has nothing yet that could depend on ClickHouse, so it goes past.
fn operation(migration: &str) -> serde_json::Value {
    json!({
        "op": "data_rust",
        "v": 1,
        "id": migration,
        "tables": { "read": [], "write": [] },
        "down": { "noop": "it only reads" },
        "on_fresh": "skip",
    })
}

#[cfg(test)]
mod tests {
    use keephouse_migrate::Source;

    use super::*;
    use crate::ledger::Place;
    use crate::ledger::tests::{ledger, tenant, with_bodies};

    const GATE: Gate = Gate { app: "shop", migration: "0002_b", needs: &["2_b"], file: "src/shop.rs", line: 7 };

    /// ClickHouse files, each with what it requires.
    fn set(files: &[(&str, &str)]) -> Set {
        let folder = tempfile::tempdir().unwrap();
        for (name, requires) in files {
            let head = if requires.is_empty() { String::new() } else { format!("-- requires: {requires}\n") };
            let text = format!("{head}CREATE TABLE t{name} (a UInt8) ENGINE = Memory;");
            std::fs::write(folder.path().join(format!("{name}.sql")), text).unwrap();
        }
        Set::read(&[Source { scope: None, folder: folder.path().to_owned() }]).unwrap()
    }

    /// Files of rustango, as `app:id`, each with its operations.
    fn needs(files: &[(&str, serde_json::Value)]) -> Needs {
        let file = |(name, operations): &(&str, serde_json::Value)| {
            let (app, id) = name.split_once(':').unwrap();
            serde_json::from_value(json!({ "engine": 2, "app": app, "id": id, "operations": operations })).unwrap()
        };
        Needs::new(Path::new("migrations"), Some(Files(files.iter().map(file).collect())), [GATE])
    }

    fn gated() -> Needs {
        needs(&[("shop:0001_a", json!([])), ("shop:0002_b", json!([operation("0002_b")]))])
    }

    fn texts(refusals: &[Refusal]) -> Vec<String> {
        refusals.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn names_that_nobody_has_are_refused() {
        let files = set(&[("1_a", "rustango:shop:0001_a"), ("2_b", "rustango:shop:0009_x")]);
        let found = texts(&gated().unknown(&files));
        assert!(found.len() == 1 && found[0].contains("no migration rustango:shop:0009_x"), "{found:?}");
        assert!(found[0].contains("There are rustango:shop:0001_a, rustango:shop:0002_b"), "{found:?}");
        assert_eq!(texts(&gated().wrong_gates(&files)), [""; 0]);
        let found = texts(&gated().wrong_gates(&set(&[("1_a", "")])));
        assert!(found.len() == 1 && found[0].contains("src/shop.rs, line 7: there is no ClickHouse migration 2_b"));
        // Without files there is nothing to compare with, and the ledger decides.
        let without = Needs::new(Path::new("migrations"), None, [GATE]);
        assert_eq!((without.unknown(&files).len(), without.wrong_gates(&files).len()), (0, 0));
        let remarks = without.remarks(&files, None);
        assert!(remarks.len() == 1 && remarks[0].contains("no migrations of rustango in `migrations`"), "{remarks:?}");
    }

    #[test]
    fn a_gate_that_rustango_would_not_ask_is_refused() {
        let files = set(&[("2_b", "")]);
        let found = texts(&needs(&[("shop:0002_b", json!([]))]).wrong_gates(&files));
        assert!(found.len() == 1 && found[0].contains("[gate-not-in-file]"), "{found:?}");
        assert!(found[0].contains(r#""id":"0002_b""#) && found[0].contains(r#""on_fresh":"skip""#), "{found:?}");
        let found = texts(&needs(&[("shop:0001_a", json!([]))]).wrong_gates(&files));
        assert!(found.len() == 1 && found[0].contains("the app shop has no migration 0002_b"), "{found:?}");
        // What stands above it would run before rustango asks.
        let late = needs(&[("shop:0002_b", json!([{ "op": "drop_table" }, operation("0002_b")]))]);
        let found = texts(&late.wrong_gates(&files));
        assert!(
            found.len() == 1 && found[0].contains("[gate-not-in-file]. Move that operation to the top"),
            "{found:?}"
        );
        // The app is not used here at all.
        let other = needs(&[("crm:0001_a", json!([]))]);
        assert_eq!((other.wrong_gates(&files).len(), other.has_used_gates()), (0, false));
        assert!(other.remarks(&files, None)[0].contains("no migrations of an app shop"));
        assert_eq!(gated().remarks(&files, None), [""; 0]);
        // After a squash the gate is gone, and so is the reason for it.
        let mut squashed = needs(&[("shop:0003_squash", json!([]))]);
        squashed.files.as_mut().unwrap().0[0].body.replaces = vec!["0002_b".into()];
        assert_eq!(squashed.wrong_gates(&files).len(), 0);
    }

    #[test]
    fn two_that_wait_for_each_other_are_refused() {
        let found = texts(&gated().circles(&set(&[("1_a", "rustango:shop:0002_b"), ("2_b", "")])));
        let says = "rustango:shop:0002_b waits for the ClickHouse migration 2_b, which runs after 1_a, which waits for \
                    rustango:shop:0002_b [circle]";
        assert!(found.len() == 1 && found[0].contains(says), "{found:?}");
        assert!(gated().circles(&set(&[("2_b", ""), ("3_c", "rustango:shop:0002_b")])).is_empty());
    }

    /// The gate is on one migration, and ClickHouse waits for another one that comes later.
    #[test]
    fn a_circle_can_go_through_the_order_of_rustango() {
        let circles = |later: serde_json::Value, waits_for: &str| {
            let mut all = needs(&[("shop:0002_b", json!([operation("0002_b")])), ("shop:0001_a", json!([]))]);
            let files = &mut all.files.as_mut().unwrap().0;
            files.push(serde_json::from_value(later).unwrap());
            texts(&all.circles(&set(&[("2_b", waits_for)])))
        };
        let child = json!({ "engine": 2, "app": "shop", "id": "0003_c", "parents": ["0002_b"] });
        let found = circles(child.clone(), "rustango:shop:0003_c");
        let says = "waits for the ClickHouse migration 2_b, which waits for rustango:shop:0003_c, which runs after \
                    rustango:shop:0002_b";
        assert!(found.len() == 1 && found[0].contains(says), "{found:?}");
        assert_eq!(circles(child, "rustango:shop:0001_a"), [""; 0]);
        let of_another_app = json!({ "engine": 2, "app": "crm", "id": "0001_x", "depends_on": ["shop:0002_b"] });
        assert_eq!(circles(of_another_app, "rustango:crm:0001_x").len(), 1);
        let squash = json!({ "engine": 2, "app": "shop", "id": "0004_squash", "parents": ["0002_b"],
                             "replaces": ["0003_c"] });
        assert_eq!(circles(squash, "rustango:shop:0003_c").len(), 1);
    }

    fn keeps(rows: &[&str]) -> Vec<String> {
        let parents = [r"{}", r#"{"parents": ["0001_a"]}"#];
        let ledgers = Ledgers(vec![with_bodies(ledger(Place::Project, rows), &parents)]);
        texts(&gated().keeps(&BTreeSet::from(["2_b"]), &ledgers, false))
    }

    #[test]
    fn what_rustango_needs_stays_and_the_way_back_is_named() {
        let found = keeps(&["shop:0001_a", "shop:0002_b"]);
        assert!(found.len() == 1 && found[0].contains("`manage dbmigrate down --to shop:0001_a`"), "{found:?}");
        assert_eq!(keeps(&["shop:0001_a"]), [""; 0]);
        for (state, says) in [
            ("running", "`manage dbmigrate apply shop:0002_b`"),
            ("partial", "has begun, is not finished"),
            ("failed", "is not finished"),
            ("rolling_back", "half taken back"),
            ("frozen", "does not know, `frozen`"),
        ] {
            let found = keeps(&["shop:0001_a", &format!("shop:0002_b/{state}")]);
            assert!(found.len() == 1 && found[0].contains(says), "{state}: {found:?}");
        }
        // Its gate was shut, so nothing of it is there.
        assert_eq!(keeps(&["shop:0002_b/untouched"]), [""; 0]);
        let others = Ledgers(vec![ledger(Place::Project, &["shop:0002_b"])]);
        assert!(gated().keeps(&BTreeSet::from(["3_c"]), &others, false).is_empty(), "it needs another one");
    }

    #[test]
    fn a_squash_and_a_tenant_that_is_not_active_keep_it_too() {
        let squash = with_bodies(ledger(Place::Project, &["shop:0003_squash"]), &[r#"{"replaces": ["0002_b"]}"#]);
        let found = texts(&gated().keeps(&BTreeSet::from(["2_b"]), &Ledgers(vec![squash]), false));
        assert!(found.len() == 1 && found[0].contains("with a new ClickHouse migration"), "{found:?}");

        let gone = Ledger { place: tenant("gone", false), rows: Err("no such host".into()) };
        let all = Ledgers(vec![ledger(Place::Registry, &[]), ledger(tenant("old", false), &["shop:0002_b"]), gone]);
        let found = texts(&gated().keeps(&BTreeSet::from(["2_b"]), &all, false));
        assert!(found.len() == 2 && found[0].contains("`manage dbmigrate down 1 --tenant old`"), "{found:?}");
        assert!(found[1].contains("for the tenant gone, whose database cannot be read"), "{found:?}");
        // The flag is for what nobody can read. What can be read still counts.
        let found = texts(&gated().keeps(&BTreeSet::from(["2_b"]), &all, true));
        assert!(found.len() == 1 && found[0].contains("--tenant old"), "{found:?}");
        let remarks = gated().remarks(&set(&[("2_b", "")]), Some(&all));
        assert!(remarks.len() == 1 && remarks[0].contains("for the tenant gone, which is not active: no such host"));
    }

    #[test]
    fn no_ledger_is_no_empty_one_unless_the_registry_led_there() {
        let none = |place| Ledgers(vec![Ledger { place, rows: Ok(None) }]);
        let back = BTreeSet::from(["2_b"]);
        let found = texts(&gated().keeps(&back, &none(Place::Project), false));
        assert!(found.len() == 1 && found[0].contains("no-rustango-ledger"), "{found:?}");
        assert!(gated().keeps(&back, &none(Place::Project), true).is_empty());
        assert!(gated().keeps(&back, &none(tenant("acme", true)), false).is_empty());
        let found = texts(&gated().keeps(&back, &none(Place::Registry), false));
        assert!(found.len() == 1 && found[0].contains("applied in the registry: the SQL database has no table"));
        assert!(gated().keeps(&back, &none(Place::Registry), true).is_empty());
    }

    /// Somebody may have forgotten the files of an app. Its rows in the ledger count all the same.
    #[test]
    fn a_gate_without_its_file_keeps_what_it_needs() {
        let other = needs(&[("crm:0001_a", json!([]))]);
        let ledgers = Ledgers(vec![ledger(Place::Project, &["shop:0002_b"])]);
        assert_eq!(other.keeps(&BTreeSet::from(["2_b"]), &ledgers, false).len(), 1);
        let files = set(&[("2_b", "")]);
        assert_eq!(other.broken(&files, &BTreeSet::new(), &ledgers).len(), 1);
        assert!(other.matter_to(&files, &BTreeSet::from(["2_b".to_owned()])));
    }

    #[test]
    fn a_side_without_what_it_needs_is_found() {
        let files = set(&[("1_a", "rustango:shop:0001_a"), ("2_b", "")]);
        let found = |here: &[&str], rows: &[&str]| -> Vec<(Severity, String)> {
            let here = here.iter().map(ToString::to_string).collect();
            let found = gated().broken(&files, &here, &Ledgers(vec![ledger(Place::Project, rows)]));
            found.into_iter().map(|f| (f.severity, f.subject)).collect()
        };
        assert_eq!(found(&["1_a", "2_b"], &["shop:0001_a", "shop:0002_b"]), []);
        assert_eq!(found(&[], &[]), []);
        assert_eq!(found(&["1_a", "2_b"], &[]), [(Severity::Warning, "1_a".to_owned())]);
        let critical = [(Severity::Critical, "rustango:shop:0002_b".to_owned())];
        assert_eq!(found(&["1_a"], &["shop:0001_a", "shop:0002_b"]), critical);
    }

    #[test]
    fn one_requirement_or_one_gate_is_a_link() {
        let without = Needs::new(Path::new("migrations"), None, []);
        assert!(without.is_linked(&set(&[("1_a", "rustango:shop:0001_a")])));
        assert!(!without.is_linked(&set(&[("1_a", "")])) && gated().is_linked(&set(&[("1_a", "")])));
    }

    #[test]
    fn requirements_of_other_programs_are_not_ours() {
        let files = set(&[("1_a", "cot:shop:m_0001_initial")]);
        assert_eq!((APP.is_wanted(&files), gated().unknown(&files).len()), (false, 0));
        assert_eq!(gated().unknown(&set(&[("1_a", "rustango:shop:1")])).len(), 1);
    }
}
