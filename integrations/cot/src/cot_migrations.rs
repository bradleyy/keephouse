//! Cot's own migrations, as far as they and ClickHouse migrations wait for each other.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cot::App;
use cot::db::migrations::{DynMigration, MigrationDependency, MigrationEngine, Operation, SyncDynMigration};
use cot::db::{Database, model};
use keephouse_app::ledger::elsewhere;
use keephouse_app::needs::{self, Step};
use keephouse_core::{Error, Refusal, Result};
use keephouse_migrate::{Goal, Set};

use crate::APP;
use crate::gate::Gated;

/// The SQL database of the project.
pub(crate) struct Sql {
    pub database: Database,
    /// Only there the ledger can be in a schema that Cot does not look in.
    pub is_postgres: bool,
}

/// `raw_as` reads the columns by their place, so the name of this model does not matter.
/// Its type does: Cot refuses application models inside a migration, and migration models outside of one.
#[model(model_type = "internal")]
struct Applied {
    #[model(primary_key)]
    id: i32,
    app: String,
    name: String,
}

pub(crate) const NO_LEDGER: &str = "the SQL database has no table cot__migrations. Either Cot has never run on it, or \
                                    [database] names the wrong one";

/// The migrations that Cot's ledger has. `None` if there is no ledger: that is a new database, or not the one that was
/// meant, and nothing in it says which.
///
/// # Errors
/// When the ledger cannot be read, or is where Cot would not look.
pub(crate) async fn applied(sql: &Sql) -> Result<Option<BTreeSet<String>>> {
    let wrong = |what: String| Error::Other(format!("cannot read Cot's table cot__migrations: {what}").into());
    if sql.is_postgres {
        // It says that a table does not exist when this user only may not see it. And it finds one in any schema of the
        // search_path, while Cot makes a new one in the first.
        let rows = sql.database.raw_as::<Applied>(PLACES).await.map_err(|error| wrong(error.to_string()))?;
        let here = rows.first().map_or("", |row| row.app.as_str());
        let with: Vec<&str> = rows.iter().map(|row| row.name.as_str()).filter(|schema| !schema.is_empty()).collect();
        if !is_here(here, &with).map_err(wrong)? {
            return Ok(None);
        }
    }
    match sql.database.raw_as::<Applied>("SELECT id, app, name FROM cot__migrations").await {
        Ok(rows) => Ok(Some(rows.iter().map(|row| APP.token(&row.app, &row.name)).collect())),
        Err(error) if is_missing(&error) => Ok(None),
        Err(error) => Err(wrong(error.to_string())),
    }
}

/// The schema that this user looks in, and those that have a ledger. Every user can read these catalogs.
const PLACES: &str = "SELECT 0, coalesce(current_schema()::text, ''), coalesce(n.nspname::text, '') FROM (SELECT 1) one \
                      LEFT JOIN (pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace) \
                      ON c.relname = 'cot__migrations' ORDER BY 3";

/// Whether the schema that this user looks in has the ledger. `with` are all that have one.
fn is_here(here: &str, with: &[&str]) -> Result<bool, String> {
    if with.contains(&here) {
        return Ok(true);
    }
    if with.is_empty() && !here.is_empty() {
        return Ok(false);
    }
    let anew = "start a server of this project there once: Cot makes a new table then";
    Err(elsewhere(here, with.first().copied(), anew))
}

/// MySQL has a code for it, and SQLite says it in words only. PostgreSQL was asked before.
fn is_missing(error: &cot::db::DatabaseError) -> bool {
    let cot::db::DatabaseError::DatabaseEngineError(engine) = error else { return false };
    engine.as_database_error().and_then(|error| error.code()).as_deref() == Some("42S02")
        || engine.to_string().contains("no such table: cot__migrations")
}

/// One of Cot's migrations with these dependencies only. Cot refuses a list in which one is missing, so whoever leaves
/// some out has looked after them.
#[derive(Clone)]
struct With(Arc<SyncDynMigration>, Vec<MigrationDependency>);

impl DynMigration for With {
    fn app_name(&self) -> &str {
        self.0.app_name()
    }
    fn name(&self) -> &str {
        self.0.name()
    }
    fn dependencies(&self) -> &[MigrationDependency] {
        &self.1
    }
    fn operations(&self) -> &[Operation] {
        self.0.operations()
    }
}

#[derive(Clone)]
struct Shared(Arc<SyncDynMigration>);

impl Shared {
    fn token(&self) -> String {
        APP.token(self.0.app_name(), self.0.name())
    }

    fn with(&self, dependencies: &[MigrationDependency]) -> With {
        With(self.0.clone(), dependencies.to_vec())
    }
}

impl DynMigration for Shared {
    fn app_name(&self) -> &str {
        self.0.app_name()
    }
    fn name(&self) -> &str {
        self.0.name()
    }
    fn dependencies(&self) -> &[MigrationDependency] {
        self.0.dependencies()
    }
    fn operations(&self) -> &[Operation] {
        self.0.operations()
    }
}

/// The part of a run that is for one of the two databases.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Leg {
    ClickHouse { goal: Goal, migrations: Vec<String> },
    Cot(Vec<String>),
}

impl Leg {
    pub fn migrations(&self) -> &[String] {
        match self {
            Self::ClickHouse { migrations, .. } | Self::Cot(migrations) => migrations,
        }
    }
}

/// All migrations of the project's apps, in the order in which Cot runs them.
pub(crate) struct CotMigrations(Vec<Shared>);

impl CotMigrations {
    /// # Errors
    /// When Cot itself would not start with them.
    pub fn of(apps: &[Box<dyn App>]) -> Result<Self> {
        let mut all: Vec<Shared> = apps.iter().flat_map(|app| app.migrations()).map(|m| Shared(m.into())).collect();
        MigrationEngine::new(all.clone())
            .and_then(|_| MigrationEngine::sort_migrations(&mut all))
            .map_err(|e| Error::Other(format!("Cot's migrations: {e}").into()))?;
        Ok(Self(all))
    }

    pub fn tokens(&self) -> BTreeSet<String> {
        self.0.iter().map(Shared::token).collect()
    }

    fn find(&self, token: &str) -> Option<&Shared> {
        self.0.iter().find(|m| m.token() == token)
    }

    /// Gates that wait for a file that does not exist. Not those of a crate that is linked but not used as an app: they
    /// are never asked.
    pub fn wrong_gates(&self, set: &Set) -> Vec<Refusal> {
        let used = compiled().into_iter().filter(|gated| self.find(&gated.token()).is_some());
        let wrong = used.filter(|gated| set.find(gated.id).is_none()).map(|Gated { id, file, line, .. }| {
            let reason = format!("{file}, line {line}: there is no ClickHouse migration {id}");
            Refusal::new("missing-requirement", reason).with_fix("Write the name of its file without .sql")
        });
        wrong.collect()
    }

    /// Why the ClickHouse migrations `back` cannot be taken back. `there` is what Cot has applied, or the reason why
    /// nobody can tell. With `never_ran` somebody vouches for it that this means nothing.
    pub fn keeps(
        &self,
        gates: &Gates,
        back: &BTreeSet<&str>,
        there: Result<&BTreeSet<String>, &str>,
        never_ran: bool,
    ) -> Vec<Refusal> {
        let gates = gates.iter().flat_map(|(token, ids)| ids.iter().map(move |id| (token, id)));
        let gates: Vec<(&String, &String)> = gates.filter(|(_, id)| back.contains(id.as_str())).collect();
        match there {
            Ok(there) => {
                let needed = gates.into_iter().filter(|(token, _)| there.contains(*token));
                needed.map(|(token, id)| self.needed(token, id)).collect()
            }
            Err(_) if gates.is_empty() || never_ran => Vec::new(),
            // Said once, however many gates there are.
            Err(why) => {
                let needs: Vec<String> = gates.iter().map(|(token, id)| format!("{token} needs {id}")).collect();
                let reason = format!("{}, and nobody can tell whether that is applied: {why}", needs.join(", "));
                let fix = "If Cot has never run there, say so with --without-cot";
                vec![Refusal::new("no-cot-ledger", reason).with_fix(fix)]
            }
        }
    }

    fn needed(&self, token: &str, id: &str) -> Refusal {
        let fix = if self.find(token).is_some() {
            format!("Take that back first: run this program with `{}`", self.way_back(token))
        } else {
            // Its code is here all the same, or nobody would know of the gate.
            "No app of this program has that migration. Take it back first with a program that uses its app, with the \
             command `migration rollback`"
                .into()
        };
        Refusal::new("needed-by-cot", format!("{token} is applied and needs {id}")).with_fix(fix)
    }

    /// The command that takes this migration back, and with it all that came later. Cot keeps the one that is named.
    fn way_back(&self, token: &str) -> String {
        let earlier = self.0.iter().take_while(|m| m.token() != token);
        let app = self.find(token).map_or("", |m| m.0.app_name());
        let before = earlier.filter(|m| m.0.app_name() == app).last().map_or("zero", |m| m.0.name());
        format!("migration rollback {before} --app {app}")
    }

    /// Migrations that wait for each other, also with others of both sides in between.
    pub fn circles(&self, set: &Set, gates: &Gates) -> Vec<Refusal> {
        if !APP.is_wanted(set) {
            return Vec::new();
        }
        let ours = gates.keys().filter(|token| self.find(token).is_some()).cloned();
        needs::circles(ours, |name| self.before(set, gates, name))
    }

    /// What has to run before the migration `name` of either side.
    fn before(&self, set: &Set, gates: &Gates, name: &str) -> Vec<Step> {
        let step = |how, to: &str| Step { how, to: to.to_owned() };
        if let Some(migration) = set.find(name) {
            let earlier = set.before(migration).into_iter().map(|other| step("runs after", &other.id));
            return earlier.chain(APP.ours(&migration.waits_for).map(|token| step("waits for", token))).collect();
        }
        let Some(migration) = self.find(name) else { return Vec::new() };
        let meant = migration.0.dependencies().iter().filter_map(|dependency| self.meant(migration, *dependency));
        let gates = gates.get(name).into_iter().flatten();
        meant
            .map(|other| step("runs after", &other.token()))
            .chain(gates.map(|id| step("waits for the ClickHouse migration", id)))
            .collect()
    }

    /// The migration that a dependency means. It names that, or a table that it creates, and Cot does not say which. But
    /// it refuses a list without it.
    fn meant(&self, of: &Shared, dependency: MigrationDependency) -> Option<&Shared> {
        let others = self.0.iter().filter(|other| other.token() != of.token());
        others.into_iter().find(|other| MigrationEngine::new([of.with(&[dependency]), other.with(&[])]).is_ok())
    }

    /// Put the migrations of both sides that are still missing into one order. Nothing has run then, so two that wait
    /// for each other are found before anything changes.
    ///
    /// Cot puts independent migrations in the order of their names. So the gate of the app `audit` may wait for a
    /// ClickHouse migration that waits for one of the app `shop`, which Cot alone would only run later.
    ///
    /// # Errors
    /// A refusal when what is left waits for each other. [`Self::circles`] says how.
    pub fn order(
        &self,
        set: &Set,
        pending: &[String],
        applied: &BTreeSet<String>,
        gates: &Gates,
    ) -> Result<Vec<Leg>, Refusal> {
        // A name that nobody has is refused by itself, and is no circle.
        let mut done: BTreeSet<String> = applied | &APP.not_there(set, &self.tokens());
        let (there, mut left): (Vec<&Shared>, Vec<&Shared>) = self.0.iter().partition(|m| done.contains(&m.token()));
        // What is applied stays so, even if a dependency of it is not: Cot looks at each migration by itself.
        let mut there: Vec<With> = there.into_iter().map(|m| m.with(&[])).collect();
        let mut pending: Vec<&String> = pending.iter().collect();
        let mut legs = Vec::new();
        while !left.is_empty() {
            let next = left.iter().position(|migration| {
                let mut with = there.clone();
                with.push(migration.with(migration.0.dependencies()));
                let needs = needs(set, &pending, gates.get(&migration.token()));
                MigrationEngine::new(with).is_ok() && waits_for(set, &needs).all(|token| done.contains(token))
            });
            let Some(next) = next else {
                let names = left.iter().map(|m| m.token()).collect::<Vec<_>>().join(", ");
                return Err(Refusal::new("circle", format!("there is no order in which these can run: {names}")));
            };
            let migration = left.remove(next);
            let token = migration.token();
            for id in gates.get(&token).into_iter().flatten() {
                let migrations = needs(set, &pending, Some(&vec![id.clone()]));
                if !migrations.is_empty() {
                    pending.retain(|id| !migrations.contains(id));
                    legs.push(Leg::ClickHouse { goal: Goal::Through(id.clone()), migrations });
                }
            }
            match legs.last_mut() {
                Some(Leg::Cot(migrations)) => migrations.push(token.clone()),
                _ => legs.push(Leg::Cot(vec![token.clone()])),
            }
            there.push(migration.with(&[]));
            done.insert(token);
        }
        if !pending.is_empty() {
            let migrations = pending.into_iter().cloned().collect();
            legs.push(Leg::ClickHouse { goal: Goal::Latest, migrations });
        }
        Ok(legs)
    }

    /// Run one of them, whose dependencies have run.
    ///
    /// # Errors
    /// When one of its operations fails.
    pub async fn run(&self, token: &str, database: &Database) -> Result<()> {
        let Some(migration) = self.find(token) else {
            return Err(Error::NotFound(format!("the migration {token}")));
        };
        let engine = MigrationEngine::new([migration.with(&[])]);
        let result = match engine {
            Ok(engine) => engine.run(database).await,
            Err(error) => Err(error),
        };
        result.map_err(|error| {
            let mut text = format!("{token} failed: {error}");
            // A gate changes nothing.
            let gates = inventory::iter::<Gated>.into_iter().filter(|gated| gated.token() == token).count();
            if migration.0.operations().len() > 1 + gates {
                text.push_str(
                    ". Cot runs a migration without a transaction, so what its earlier operations did is still there",
                );
            }
            Error::Other(text.into())
        })
    }
}

/// For each gated migration of Cot, the ClickHouse migrations that it needs.
pub(crate) type Gates = BTreeMap<String, Vec<String>>;

fn compiled() -> Vec<&'static Gated> {
    let mut all: Vec<&Gated> = inventory::iter::<Gated>.into_iter().collect();
    all.sort_by_key(|gated| (gated.app, gated.migration, gated.line));
    all
}

/// Every gate that is compiled into the program, also of a crate that is linked but not used as an app. Another program
/// may have run its migrations on the same database, so only Cot's ledger can say that such a gate does not matter.
pub(crate) fn gates() -> Gates {
    let mut gates = Gates::new();
    for gated in compiled() {
        gates.entry(gated.token()).or_default().push(gated.id.to_owned());
    }
    gates
}

fn waits_for<'a>(set: &'a Set, ids: &[String]) -> impl Iterator<Item = &'a String> {
    ids.iter().filter_map(|id| set.find(id)).flat_map(|m| APP.ours(&m.waits_for))
}

/// Those of the pending migrations that have to run for these gates, in order.
fn needs(set: &Set, pending: &[&String], gates: Option<&Vec<String>>) -> Vec<String> {
    let mut wanted: BTreeSet<&str> = BTreeSet::new();
    let mut open: Vec<&str> = gates.into_iter().flatten().map(String::as_str).collect();
    while let Some(id) = open.pop() {
        if wanted.insert(id)
            && let Some(migration) = set.find(id)
        {
            open.extend(set.before(migration).iter().map(|m| m.id.as_str()));
        }
    }
    pending.iter().filter(|id| wanted.contains(id.as_str())).map(|id| (*id).clone()).collect()
}

#[cfg(test)]
mod tests {
    use cot::db::migrations::Migration as _;
    use keephouse_migrate::Source;

    use super::*;

    struct Fake(&'static str, &'static str, &'static [MigrationDependency]);

    impl DynMigration for Fake {
        fn app_name(&self) -> &str {
            self.0
        }
        fn name(&self) -> &str {
            self.1
        }
        fn dependencies(&self) -> &[MigrationDependency] {
            self.2
        }
        fn operations(&self) -> &[Operation] {
            &[]
        }
    }

    const AFTER_SHOP_1: &[MigrationDependency] = &[MigrationDependency::migration("shop", "1")];

    /// `audit` comes before `shop` in Cot's order.
    fn project() -> CotMigrations {
        let all = [Fake("audit", "1", &[]), Fake("shop", "1", &[]), Fake("shop", "2", AFTER_SHOP_1)];
        CotMigrations(all.into_iter().map(|m| Shared(Arc::new(m))).collect())
    }

    fn files(files: &[(&str, &str)]) -> Set {
        let folder = tempfile::tempdir().unwrap();
        for (name, requires) in files {
            let head = if requires.is_empty() { String::new() } else { format!("-- requires: {requires}\n") };
            let text = format!("{head}CREATE TABLE t{name} (a UInt8) ENGINE = Memory;");
            std::fs::write(folder.path().join(format!("{name}.sql")), text).unwrap();
        }
        Set::read(&[Source { scope: None, folder: folder.path().to_owned() }]).unwrap()
    }

    fn gates(gates: &[(&str, &str)]) -> Gates {
        gates.iter().map(|(token, id)| ((*token).to_owned(), vec![(*id).to_owned()])).collect()
    }

    fn order(set: &Set, applied: &[&str], gates: &Gates) -> Result<Vec<String>, Refusal> {
        let pending: Vec<String> = set.migrations.iter().map(|m| m.id.clone()).collect();
        let applied = applied.iter().map(ToString::to_string).collect();
        let legs = project().order(set, &pending, &applied, gates)?;
        Ok(legs.iter().flat_map(|leg| leg.migrations().to_vec()).collect())
    }

    #[test]
    fn without_any_requirement_cot_comes_first() {
        let set = files(&[("1_a", ""), ("2_b", "")]);
        let all = order(&set, &[], &Gates::new()).unwrap();
        assert_eq!(all, ["cot:audit:1", "cot:shop:1", "cot:shop:2", "1_a", "2_b"]);
        assert_eq!(order(&set, &["cot:audit:1", "cot:shop:1"], &Gates::new()).unwrap(), ["cot:shop:2", "1_a", "2_b"]);
    }

    #[test]
    fn a_gate_brings_what_it_needs_and_no_more() {
        let set = files(&[("1_a", ""), ("2_b", ""), ("3_c", "")]);
        let all = order(&set, &[], &gates(&[("cot:shop:2", "2_b")])).unwrap();
        assert_eq!(all, ["cot:audit:1", "cot:shop:1", "1_a", "2_b", "cot:shop:2", "3_c"]);
    }

    #[test]
    fn another_app_goes_first_if_the_gate_waits_for_it() {
        let set = files(&[("1_a", "cot:shop:1"), ("2_b", "")]);
        let all = order(&set, &[], &gates(&[("cot:audit:1", "1_a")])).unwrap();
        assert_eq!(all, ["cot:shop:1", "1_a", "cot:audit:1", "cot:shop:2", "2_b"]);
    }

    fn circles(files_: &[(&str, &str)], waiting: &[(&str, &str)]) -> Vec<String> {
        project().circles(&files(files_), &gates(waiting)).iter().map(ToString::to_string).collect()
    }

    #[test]
    fn two_that_wait_for_each_other_are_refused() {
        let (two, gate) = ([("1_a", ""), ("2_b", "cot:shop:2")], [("cot:shop:1", "2_b")]);
        let refusal = order(&files(&two), &[], &gates(&gate)).unwrap_err();
        assert_eq!(refusal.rule, "circle");
        // The way back to the start goes through Cot's own order.
        assert_eq!(
            circles(&two, &gate),
            ["cot:shop:1 waits for the ClickHouse migration 2_b, which waits for cot:shop:2, which runs after \
              cot:shop:1 [circle]. Take one of these requirements away"]
        );
    }

    #[test]
    fn a_circle_can_go_through_the_order_of_the_files_and_is_said_once() {
        let found = circles(
            &[("1_a", "cot:shop:2"), ("2_b", ""), ("3_c", "")],
            // The first only waits for the circle. The two others are in it.
            &[("cot:audit:1", "3_c"), ("cot:shop:1", "2_b"), ("cot:shop:2", "3_c")],
        );
        assert!(found.iter().all(|circle| !circle.contains("cot:audit:1")), "{found:?}");
        assert!(found[0].contains("2_b, which runs after 1_a, which waits for cot:shop:2"), "{found:?}");
        assert_eq!(circles(&[("1_a", "cot:shop:2")], &[("cot:shop:2", "1_a")]).len(), 1);
        // Both gates are in this one: 1 waits for the file, that for 2, and 2 runs after 1.
        let both = [("cot:shop:1", "2_b"), ("cot:shop:2", "1_a")];
        assert_eq!(circles(&[("1_a", ""), ("2_b", "cot:shop:2")], &both).len(), 1);
        assert_eq!(circles(&[("1_a", "cot:shop:1")], &[("cot:shop:2", "1_a")]), [""; 0]);
        // A name that nobody has is another mistake.
        assert_eq!(circles(&[("1_a", "cot:shop:9")], &[("cot:shop:2", "1_a")]), [""; 0]);
    }

    #[test]
    fn a_name_that_nobody_has_is_no_circle() {
        let set = files(&[("1_a", "cot:shop:9")]);
        let all = order(&set, &[], &gates(&[("cot:shop:2", "1_a")])).unwrap();
        assert_eq!(all, ["cot:audit:1", "cot:shop:1", "1_a", "cot:shop:2"]);
    }

    #[test]
    fn a_dependency_that_is_not_applied_holds_up_only_what_is_pending() {
        // Cot looks at each migration by itself, so 2 can be there without 1.
        let all = order(&files(&[("1_a", "")]), &["cot:shop:2"], &Gates::new()).unwrap();
        assert_eq!(all, ["cot:audit:1", "cot:shop:1", "1_a"]);
    }

    #[test]
    fn the_ledger_counts_only_where_cot_would_look_for_it() {
        assert_eq!(is_here("public", &["public"]), Ok(true));
        assert_eq!(is_here("shop", &["public", "shop"]), Ok(true));
        assert_eq!(is_here("public", &[]), Ok(false));
        let text = |here: &str, with: &[&str]| is_here(here, with).unwrap_err();
        assert!(text("shop", &["public"]).contains("it is in the schema `public`, and this user looks in `shop`"));
        assert!(text("", &["public"]).contains("Give it USAGE"));
        assert!(text("", &[]).contains("may not use any schema"));
    }

    #[test]
    fn a_name_that_no_app_has_is_refused() {
        let project = project();
        for (requires, wanted) in [("cot:shop:2", true), ("rustango:shop:0001_initial", false)] {
            let set = files(&[("1_a", requires)]);
            assert_eq!((APP.is_wanted(&set), APP.unknown(&set, &project.tokens()).len()), (wanted, 0));
        }
        let error = Error::Refused(APP.unknown(&files(&[("1_a", "cot:shop:3")]), &project.tokens())).to_string();
        assert!(error.contains("cot:shop:3") && error.contains("There are cot:shop:1, cot:shop:2"), "{error}");
    }

    #[test]
    fn what_cot_needs_stays_and_the_way_back_is_named() {
        let gates = gates(&[("cot:shop:2", "1_a"), ("cot:audit:1", "2_b"), ("cot:gone:1", "4_d")]);
        let keeps = |back: &[&str], there: Result<&[&str], &str>, never_ran| {
            let there = there.map(|there| there.iter().map(ToString::to_string).collect::<BTreeSet<_>>());
            let there = there.as_ref().map_err(|why| *why);
            let found = project().keeps(&gates, &back.iter().copied().collect(), there, never_ran);
            found.iter().map(ToString::to_string).collect::<Vec<_>>()
        };
        let all: &[&str] = &["cot:audit:1", "cot:shop:1", "cot:shop:2", "cot:gone:1"];
        let found = keeps(&["1_a"], Ok(all), true);
        assert!(found.len() == 1 && found[0].contains("`migration rollback 1 --app shop`"), "{found:?}");
        let found = keeps(&["2_b"], Ok(all), false);
        assert!(found.len() == 1 && found[0].contains("`migration rollback zero --app audit`"), "{found:?}");
        // This program cannot take that back, but it is applied all the same.
        let found = keeps(&["4_d"], Ok(all), false);
        assert!(found.len() == 1 && found[0].contains("No app of this program has that migration"), "{found:?}");
        assert_eq!(keeps(&["1_a"], Ok(&all[..2]), false), [""; 0]);
        assert_eq!(keeps(&["3_c"], Err("no"), false), [""; 0]);
        // One reason, and it is said once.
        let found = keeps(&["1_a", "2_b"], Err("why not"), false);
        assert_eq!(
            found,
            ["cot:audit:1 needs 2_b, cot:shop:2 needs 1_a, and nobody can tell whether that is applied: why not \
              [no-cot-ledger]. If Cot has never run there, say so with --without-cot"]
        );
        assert_eq!(keeps(&["1_a", "2_b"], Err("no"), true), [""; 0]);
    }

    struct Migration;

    impl cot::db::migrations::Migration for Migration {
        const APP_NAME: &'static str = "shop";
        const MIGRATION_NAME: &'static str = "2";
        const DEPENDENCIES: &'static [MigrationDependency] = &[];
        const OPERATIONS: &'static [Operation] = crate::after_clickhouse!("1_a", []);
    }

    #[test]
    fn a_gate_knows_its_migration_and_only_those_of_the_project_need_a_file() {
        assert_eq!(Migration::OPERATIONS.len(), 1);
        // Cot's ledger decides whether it matters, not the list of apps.
        assert_eq!(super::gates(), gates(&[("cot:shop:2", "1_a")]));
        assert_eq!(project().wrong_gates(&files(&[("1_a", "")])), []);
        let error = Error::Refused(project().wrong_gates(&files(&[("1_b", "")]))).to_string();
        assert!(error.contains("cot_migrations.rs, line ") && error.contains("no ClickHouse migration 1_a"), "{error}");
        assert_eq!(CotMigrations(Vec::new()).wrong_gates(&files(&[("1_b", "")])), []);
    }
}
