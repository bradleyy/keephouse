//! What each verb of the command does.

use std::collections::BTreeSet;

use cot::Bootstrapper;
use cot::project::{WithApps, WithConfig};
use keephouse_app::command::{Make, Verb};
use keephouse_app::needs::{gone, waiting};
use keephouse_app::output::{Output, in_short};
use keephouse_app::verbs::{self, Run, Told, cannot_tell, read_for};
use keephouse_core::check::{Finding, Severity};
use keephouse_core::{Error, ExitCode, Refusal, Result};
use keephouse_migrate::report::{Plan, Wait};
use keephouse_migrate::{Engine, Goal, Request, Set};

use crate::command::Args;
use crate::cot_migrations::{CotMigrations, Gates, Leg, NO_LEDGER, Sql, applied, gates};
use crate::{APP, settings, table};

/// Run one, and print how it ended.
pub(crate) async fn run(args: Args, bootstrapper: Bootstrapper<WithConfig>) -> ExitCode {
    let out = Output { app: APP, json: args.common.json, tenant: None };
    let told = Told::default();
    match dispatch(args, &out, &told, bootstrapper).await {
        Ok(code) => code,
        Err(error) => {
            if !out.json {
                out.warn(&format!("error: {}", in_short(&error)));
            }
            out.failure(&error, told.take());
            ExitCode::from(&error)
        }
    }
}

async fn dispatch(args: Args, out: &Output, told: &Told, bootstrapper: Bootstrapper<WithConfig>) -> Result<ExitCode> {
    let Args { common: args, with_cot, without_cot } = args;
    if let Verb::Make(Make { schema: true, .. }) = args.verb {
        return verbs::print(out, &table::declared());
    }
    let settings = settings::from_config(bootstrapper.context().config())?;
    if let Verb::New { name } = &args.verb {
        return verbs::new(out, &settings, name);
    }
    let set = read_for(&args.verb, &settings)?;
    let project = bootstrapper.with_apps();
    let (cot, gates) = (CotMigrations::of(project.context().apps())?, gates());
    let mut refusals = APP.unknown(&set, &cot.tokens());
    // A gate may be written before its file, and `make` writes that. With --check everything has to be there.
    if !matches!(args.verb, Verb::Make(Make { check: false, .. })) {
        refusals.extend(cot.wrong_gates(&set));
        refusals.extend(cot.circles(&set, &gates));
    }
    let verb = args.verb.clone();
    let run = Run { args, out: out.clone(), settings, set, refusals, told: told.clone() };
    run.may_begin()?;
    let both = Both { run, cot, gates, without_cot };
    match verb {
        Verb::New { name } => verbs::new(out, &both.run.settings, &name),
        Verb::Make(make) => both.run.make(make, &table::declared()).await,
        Verb::Plan { .. } | Verb::Apply { .. } if with_cot => both.with_cot(project).await,
        Verb::Plan { migration } | Verb::Apply { migration, .. } => {
            both.alone(project, migration.map_or(Goal::Latest, Goal::Through)).await
        }
        Verb::Down { migration, .. } => both.alone(project, Goal::Revert(migration)).await,
        Verb::Status => both.run.status().await,
        Verb::Check => both.check(project).await,
        Verb::Repair { .. } => both.run.repair().await,
        Verb::Settle { migration, step, done, .. } => both.run.settle(&migration, step, done).await,
    }
}

/// `None` if the project has no SQL database.
async fn open(project: Bootstrapper<WithApps>) -> Result<Option<Sql>> {
    let url = project.context().config().database.url.as_ref();
    let is_postgres = url.is_some_and(|url| url.as_str().starts_with("postgresql:"));
    let project = project.with_database().await.map_err(|e| Error::Other(format!("SQL database: {e}").into()))?;
    Ok(project.context().try_database().cloned().map(|database| Sql { database, is_postgres }))
}

/// `None` if nobody can tell what Cot has applied. [`unknown`] says why.
pub(crate) async fn applied_in(sql: Option<&Sql>) -> Result<Option<BTreeSet<String>>> {
    match sql {
        Some(sql) => applied(sql).await,
        None => Ok(None),
    }
}

const NO_URL: &str = "[database] has no url";

fn unknown(sql: Option<&Sql>) -> &'static str {
    if sql.is_some() { NO_LEDGER } else { NO_URL }
}

pub(crate) fn no_url() -> Error {
    Error::Config(NO_URL.into())
}

/// A command, and what Cot's side has to say about it.
pub(crate) struct Both {
    pub run: Run,
    pub cot: CotMigrations,
    pub gates: Gates,
    without_cot: bool,
}

impl Both {
    /// `plan`, `apply` and `down` for ClickHouse alone. The SQL database is asked only if it matters.
    async fn alone(&self, project: Bootstrapper<WithApps>, goal: Goal) -> Result<ExitCode> {
        let engine = self.run.engine().await?;
        let set = &self.run.set;
        let reverts = matches!(goal, Goal::Revert(_));
        let matters = if reverts { !self.gates.is_empty() } else { APP.is_wanted(set) };
        let sql = if matters { open(project).await? } else { None };
        if matters && !reverts && sql.is_none() {
            return Err(no_url());
        }
        let there = applied_in(sql.as_ref()).await?;
        let not_there = APP.not_there(set, &self.cot.tokens());
        let satisfied = there.iter().flatten().cloned().chain(not_there).collect();
        let mut plan = engine.plan(set, &Request { goal: goal.clone(), satisfied }).await?;
        APP.explain(&mut plan, |_, wait| waits_for_cot(wait));
        if reverts {
            plan.refusals.extend(self.needed_by_cot(&plan, sql.as_ref(), there.as_ref()));
        } else {
            plan.refusals.extend(self.run.emptied(&engine).await?);
        }
        let code = self.run.show(&mut plan, None)?;
        if self.run.args.runs() {
            let migrations: Vec<String> = plan.migrations.iter().map(|m| m.id.clone()).collect();
            let legs = if migrations.is_empty() { Vec::new() } else { vec![Leg::ClickHouse { goal, migrations }] };
            self.carry_out(engine, &plan, sql.as_ref(), &legs).await?;
        }
        Ok(code)
    }

    async fn with_cot(&self, project: Bootstrapper<WithApps>) -> Result<ExitCode> {
        let set = &self.run.set;
        // Before the SQL database is touched: if ClickHouse is away, nothing has changed anywhere.
        let engine = self.run.engine().await?;
        let sql = open(project).await?.ok_or_else(no_url)?;
        let there = applied(&sql).await?.unwrap_or_default();
        let tokens = self.cot.tokens();
        let satisfied = &tokens | &APP.not_there(set, &tokens);
        let mut plan = engine.plan(set, &Request { goal: Goal::Latest, satisfied }).await?;
        let pending: Vec<String> = plan.migrations.iter().map(|m| m.id.clone()).collect();
        let legs = match self.cot.order(set, &pending, &there, &self.gates) {
            Ok(legs) => Some(legs),
            Err(circle) => {
                // Those that were found in the files say more.
                if self.run.refusals.iter().all(|refusal| refusal.rule != circle.rule) {
                    plan.refusals.push(circle);
                }
                None
            }
        };
        plan.refusals.extend(self.run.emptied(&engine).await?);
        if legs.iter().flatten().any(|leg| matches!(leg, Leg::Cot(_))) {
            plan.warnings.push(
                "this plan does not say what the migrations of Cot change or delete, because Cot does not tell. Read \
                 them in the code"
                    .into(),
            );
        }
        let order = legs.as_ref().map(|legs| legs.iter().flat_map(Leg::migrations).cloned().collect::<Vec<_>>());
        let code = self.run.show(&mut plan, order.as_deref())?;
        if self.run.args.runs() {
            self.carry_out(engine, &plan, Some(&sql), &legs.unwrap_or_default()).await?;
        }
        Ok(code)
    }

    /// Why a plan down cannot run, as far as Cot is concerned.
    pub fn needed_by_cot(&self, plan: &Plan, sql: Option<&Sql>, there: Option<&BTreeSet<String>>) -> Vec<Refusal> {
        let back: BTreeSet<&str> = plan.migrations.iter().map(|m| m.id.as_str()).collect();
        self.cot.keeps(&self.gates, &back, there.ok_or_else(|| unknown(sql)), self.without_cot)
    }

    async fn check(&self, project: Bootstrapper<WithApps>) -> Result<ExitCode> {
        let engine = self.run.engine().await?;
        let set = &self.run.set;
        let mut report = self.run.check(&engine).await?;
        if APP.is_wanted(set) || !self.gates.is_empty() {
            let there = match open(project).await {
                Ok(sql) => applied_in(sql.as_ref()).await.map(|there| there.ok_or_else(|| unknown(sql.as_ref()))),
                Err(error) => Err(error),
            };
            let here: BTreeSet<String> = self.run.applied(&engine).await?.into_iter().collect();
            match there {
                Ok(Ok(there)) => report.findings.extend(broken(set, &self.gates, &here, &there)),
                // It is no problem where neither side needs anything yet.
                Ok(Err(why)) if is_linked(set, &self.gates, &here) => report.unchecked.push(cannot_tell(why.into())),
                Ok(Err(_)) => (),
                Err(error) => report.unchecked.push(cannot_tell(error.to_string())),
            }
        }
        self.run.found(&report)
    }

    /// Ask, and run the `legs` of a plan.
    async fn carry_out(&self, engine: Engine, plan: &Plan, sql: Option<&Sql>, legs: &[Leg]) -> Result<()> {
        self.run.begin(plan, legs.iter().map(|leg| leg.migrations().len()).sum())?;
        self.work(engine, plan, sql, legs).await
    }
}

pub(crate) fn waits_for_cot(wait: &Wait) -> Refusal {
    waiting(wait, "", "Cot applies it when a server starts, and so does `clickhouse apply --with-cot`".into())
}

/// Whether what is applied `here`, on ClickHouse, has anything to do with Cot.
fn is_linked(set: &Set, gates: &Gates, here: &BTreeSet<String>) -> bool {
    !APP.waits(set, here, &BTreeSet::new()).is_empty() || gates.values().flatten().any(|id| here.contains(id))
}

/// Migrations of one side that are applied without what they need from the other.
fn broken(set: &Set, gates: &Gates, here: &BTreeSet<String>, there: &BTreeSet<String>) -> Vec<Finding> {
    let mut found = Vec::new();
    for Wait { migration, requires } in APP.waits(set, here, there) {
        let fix = "Run `clickhouse apply --with-cot`, or take this one back";
        found.push(gone(Severity::Warning, &migration, &requires, fix.into()));
    }
    for (token, ids) in gates.iter().filter(|(token, _)| there.contains(*token)) {
        for id in ids.iter().filter(|id| !here.contains(*id)) {
            found.push(gone(Severity::Critical, token, id, "Run `clickhouse apply`".into()));
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use keephouse_migrate::Source;

    use super::*;

    #[test]
    fn a_side_without_what_it_needs_is_found() {
        let folder = tempfile::tempdir().unwrap();
        let text = "-- requires: cot:shop:1\nCREATE TABLE a (a UInt8) ENGINE = Memory;";
        std::fs::write(folder.path().join("1_a.sql"), text).unwrap();
        std::fs::write(folder.path().join("2_b.sql"), "CREATE TABLE b (a UInt8) ENGINE = Memory;").unwrap();
        let set = Set::read(&[Source { scope: None, folder: folder.path().to_owned() }]).unwrap();
        let gates = Gates::from([("cot:shop:2".to_owned(), vec!["2_b".to_owned()])]);
        let names = |names: &[&str]| names.iter().map(ToString::to_string).collect::<BTreeSet<String>>();
        let found = |here: &[&str], there: &[&str]| -> Vec<(Severity, String)> {
            let found = broken(&set, &gates, &names(here), &names(there));
            found.into_iter().map(|f| (f.severity, f.subject)).collect()
        };
        assert_eq!(found(&["1_a", "2_b"], &["cot:shop:1", "cot:shop:2"]), []);
        assert_eq!(found(&[], &[]), []);
        assert_eq!(found(&["1_a", "2_b"], &[]), [(Severity::Warning, "1_a".to_owned())]);
        assert_eq!(found(&["1_a"], &["cot:shop:1", "cot:shop:2"]), [(Severity::Critical, "cot:shop:2".to_owned())]);
        // One requirement or one gate is a link, once the file is applied.
        for (gates, here, linked) in
            [(&Gates::new(), "1_a", true), (&Gates::new(), "2_b", false), (&gates, "2_b", true), (&gates, "3_c", false)]
        {
            assert_eq!(is_linked(&set, gates, &names(&[here])), linked, "{here}");
        }
    }

    #[test]
    fn a_step_that_waits_for_cot_says_who_applies_that() {
        let refusal = waits_for_cot(&Wait { migration: "2_b".into(), requires: "cot:shop:1".into() }).to_string();
        assert!(refusal.contains("2_b requires cot:shop:1, which is not applied [waits-for-outside]"), "{refusal}");
        assert!(refusal.contains("`clickhouse apply --with-cot`"), "{refusal}");
    }
}
