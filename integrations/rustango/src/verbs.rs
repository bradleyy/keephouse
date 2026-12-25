//! What each verb of the command does.

use std::collections::BTreeSet;

use keephouse_app::command::{Make, Verb};
use keephouse_app::needs::waiting;
use keephouse_app::output::Output;
use keephouse_app::verbs::{self, Run, Told, cannot_tell, read_for, release};
use keephouse_core::{Error, ExitCode, Refusal, Result};
use keephouse_migrate::report::{CheckReport, Event, Plan, Wait};
use keephouse_migrate::{Engine, Goal, Request};
use rustango::manage::CommandContext;

use crate::APP;
use crate::command::{Args, End, Failed};
use crate::gate::no_tenant;
use crate::ledger::{Databases, Ledgers, no_ledger};
use crate::needs::{Needs, apply};
use crate::settings::{Settings, for_tenant};
use crate::table;

/// # Errors
/// How the command ended, if not well.
pub(crate) fn run(context: CommandContext, args: Args) -> impl Future<Output = Result<(), Failed>> + Send {
    let out = Output { app: APP, json: args.common.json, tenant: tenant(&context) };
    let databases = Databases::of(context);
    async move {
        let told = Told::default();
        match dispatch(databases, args, &out, &told).await {
            Ok(None) => Ok(()),
            Ok(Some(end)) => Err(end.failed()),
            Err(error) => {
                out.failure(&error, told.take());
                Err(End::from(&error).failed())
            }
        }
    }
}

#[cfg(feature = "tenancy")]
fn tenant(context: &CommandContext) -> Option<String> {
    context.tenant().map(|org| org.slug.clone())
}

#[cfg(not(feature = "tenancy"))]
fn tenant(_: &CommandContext) -> Option<String> {
    None
}

/// `None` if the command did what it was asked. Otherwise what it has shown is not good news, and rustango prints a last
/// line about it.
type Ended = Option<End>;

fn ended(verb: &str, code: ExitCode) -> Ended {
    let why = match code {
        ExitCode::Ok => return None,
        ExitCode::Findings => "problems were found",
        _ if verb == "repair" => "the hosts are not all up to date yet",
        _ => "not everything could be checked",
    };
    Some(End { code, why: format!("clickhouse {verb}: {why}") })
}

async fn dispatch(databases: Result<Databases>, args: Args, out: &Output, told: &Told) -> Result<Ended> {
    let databases = databases?;
    let Args { common: mut args, without_rustango } = args;
    let is_make = matches!(args.verb, Verb::Make(_));
    if (is_make || matches!(args.verb, Verb::New { .. })) && out.tenant.is_some() {
        let reason = "the files are the same for every tenant";
        return Err(Refusal::new("shared-by-tenants", reason).with_fix("Leave --tenant and --all-tenants out").into());
    }
    if let Verb::Make(Make { schema: true, .. }) = args.verb {
        return verbs::print(out, &table::declared()?).map(|_| None);
    }
    let mut settings = Settings::load()?;
    if let Verb::New { name } = &args.verb {
        return verbs::new(out, &settings.clickhouse, name).map(|_| None);
    }
    let set = read_for(&args.verb, &settings.clickhouse)?;
    let needs = Needs::read(&settings.rustango_migrations)?;
    let mut refusals = needs.unknown(&set);
    // A gate may be written before its file, and `make` writes that. With --check everything has to be there.
    if !matches!(args.verb, Verb::Make(Make { check: false, .. })) {
        refusals.extend(needs.wrong_gates(&set));
        refusals.extend(needs.circles(&set));
        if settings.is_per_tenant() && needs.has_used_gates() {
            refusals.push(no_tenant());
        }
    }
    if is_make && settings.is_per_tenant() {
        refusals.extend(table::of_the_registry());
        // It works in databases of its own and only needs one that exists to connect to.
        settings.clickhouse.database = "default".into();
    }
    let slug = out.tenant.as_deref();
    let settings = if is_make { settings.clickhouse } else { settings.of(slug, databases.has_tenants())? };
    // With --all-tenants one command is for many databases, so their common name will do.
    if let Verb::Apply { run, .. } | Verb::Down { run, .. } | Verb::Repair { run } = &mut args.verb {
        run.confirm = run.confirm.take().map(|name| for_tenant(&name, slug.unwrap_or_default()));
    }
    let verb = args.verb.clone();
    let run = Run { args, out: out.clone(), settings, set, refusals, told: told.clone() };
    run.may_begin()?;
    let both = Both { run, needs, databases, without_rustango };
    let code = match verb {
        Verb::Plan { migration } | Verb::Apply { migration, .. } => {
            return both.plan(migration.map_or(Goal::Latest, Goal::Through)).await;
        }
        Verb::Down { migration, .. } => return both.plan(Goal::Revert(migration)).await,
        Verb::New { name } => verbs::new(out, &both.run.settings, &name)?,
        Verb::Make(make) => both.run.make(make, &table::declared()?).await?,
        Verb::Status => both.run.status().await?,
        Verb::Check => both.check().await?,
        Verb::Repair { .. } => both.run.repair().await?,
        Verb::Settle { migration, step, done, .. } => both.run.settle(&migration, step, done).await?,
    };
    Ok(ended(&both.run.args.name, code))
}

/// A command, and what rustango's side has to say about it.
struct Both {
    run: Run,
    needs: Needs,
    databases: Databases,
    without_rustango: bool,
}

impl Both {
    /// `plan`, `apply` and `down`. The SQL databases are asked only if they matter.
    async fn plan(&self, goal: Goal) -> Result<Ended> {
        let set = &self.run.set;
        let engine = self.run.engine().await?;
        let reverts = matches!(goal, Goal::Revert(_));
        let matters = if reverts { self.needs.has_gates() } else { APP.is_wanted(set) };
        // One that is not active gets no migrations, but what it has may still need something.
        let ledgers = if matters { Some(self.databases.read(reverts).await?) } else { None };
        let there = ledgers.as_ref().map(Ledgers::applied).unwrap_or_default();
        let satisfied = there.into_iter().chain(self.needs.not_there(set)).collect();
        let mut plan = engine.plan(set, &Request { goal: goal.clone(), satisfied }).await?;
        plan.warnings.extend(self.needs.remarks(set, ledgers.as_ref()));
        if let Some(ledgers) = &ledgers {
            if reverts {
                plan.refusals.extend(self.keeps(&plan, ledgers));
            }
            APP.explain(&mut plan, |plan, wait| waits_for(plan, &plan.waits, wait, ledgers));
        }
        if !reverts {
            plan.refusals.extend(self.run.emptied(&engine).await?);
        }
        if self.run.show(&mut plan, None)? != ExitCode::Ok {
            return Ok(Some(End::from(&Error::Refused(plan.refusals))));
        }
        if self.run.args.runs() {
            self.carry_out(engine, &plan, goal, ledgers.is_some()).await?;
        }
        Ok(None)
    }

    /// Why a plan down cannot run, as far as rustango is concerned.
    fn keeps(&self, plan: &Plan, ledgers: &Ledgers) -> Vec<Refusal> {
        let back: BTreeSet<&str> = plan.migrations.iter().map(|m| m.id.as_str()).collect();
        self.needs.keeps(&back, ledgers, self.without_rustango)
    }

    /// Do what the plan says. What it was made of may have changed until the lock is ours, so both sides are read again
    /// then. The engine refuses if its part has become another one.
    async fn carry_out(&self, engine: Engine, plan: &Plan, goal: Goal, asks_rustango: bool) -> Result<()> {
        self.run.begin(plan, plan.migrations.len())?;
        let mut migrations = Vec::new();
        if !plan.migrations.is_empty() {
            let held = engine.hold(Some(plan.direction)).await?;
            let work = async {
                let mut request = Request { goal, ..Request::default() };
                if asks_rustango {
                    let reverts = matches!(request.goal, Goal::Revert(_));
                    let ledgers = self.databases.read(reverts).await?;
                    request.satisfied = ledgers.applied();
                    let refusals = if reverts {
                        self.keeps(plan, &ledgers)
                    } else {
                        let waits = APP.waits(&self.run.set, plan.migrations.iter().map(|m| &m.id), &request.satisfied);
                        waits.iter().map(|wait| waits_for(plan, &waits, wait, &ledgers)).collect()
                    };
                    if !refusals.is_empty() {
                        return Err(Error::Refused(refusals));
                    }
                }
                held.apply(&self.run.set, &request, Some(plan)).await
            };
            let result = held.during(work).await;
            release(&held, &result).await;
            migrations = result?;
        }
        self.run.out.event(&Event::Finished { migrations });
        Ok(())
    }

    async fn check(&self) -> Result<ExitCode> {
        let engine = self.run.engine().await?;
        let mut report = self.run.check(&engine).await?;
        if self.needs.is_linked(&self.run.set) {
            match self.databases.read(false).await {
                Ok(ledgers) => self.compare(&engine, &ledgers, &mut report).await?,
                Err(error) => report.unchecked.push(cannot_tell(error.to_string())),
            }
        }
        self.run.found(&report)
    }

    async fn compare(&self, engine: &Engine, ledgers: &Ledgers, report: &mut CheckReport) -> Result<()> {
        let here: BTreeSet<String> = self.run.applied(engine).await?.into_iter().collect();
        if !ledgers.is_missing() {
            report.findings.extend(self.needs.broken(&self.run.set, &here, ledgers));
        } else if self.needs.matter_to(&self.run.set, &here) {
            report.unchecked.push(cannot_tell(no_ledger()));
        }
        Ok(())
    }
}

/// Why a migration of ClickHouse waits for one of rustango's, and what to run. `waits` are all that do.
fn waits_for(plan: &Plan, waits: &[Wait], wait: &Wait, ledgers: &Ledgers) -> Refusal {
    // The migration of rustango may itself wait for one of these, and its gate would send people back here.
    let ready = plan.migrations.iter().take_while(|m| waits.iter().all(|wait| wait.migration != m.id)).last();
    let first = ready.map(|m| format!("`manage clickhouse apply {}`, then ", m.id)).unwrap_or_default();
    let fix = format!("Run {first}`{}`, then this again", apply(&wait.requires));
    waiting(wait, &ledgers.lacking(&wait.requires), fix)
}

#[cfg(test)]
mod tests {
    use keephouse_migrate::Direction;
    use keephouse_migrate::report::PlannedMigration;

    use super::*;
    use crate::ledger::tests::{ledger, tenant};

    fn plan(ids: &[&str]) -> Plan {
        let planned = |id: &&str| PlannedMigration {
            id: (*id).into(),
            file: format!("{id}.sql").into(),
            resumes: false,
            steps: Vec::new(),
        };
        Plan {
            format: 1,
            cluster: None,
            database: "shop".into(),
            hosts: Vec::new(),
            direction: Direction::Up,
            migrations: ids.iter().map(planned).collect(),
            refusals: Vec::new(),
            waits: Vec::new(),
            warnings: Vec::new(),
        }
    }

    #[test]
    fn a_step_that_waits_says_why_and_what_can_run_before_it() {
        let ledgers = Ledgers(vec![ledger(tenant("acme", true), &["shop:1"]), ledger(tenant("big", true), &[])]);
        let explained = |planned: &[&str]| {
            let wait = |id: &str, token: &str| Wait { migration: id.into(), requires: token.into() };
            let waits = [wait("2_b", "rustango:shop:1"), wait("3_c", "cot:x:1"), wait("2_bc", "rustango:x:9")];
            waits_for(&plan(planned), &waits, &waits[0], &ledgers).to_string()
        };
        assert_eq!(
            explained(&["1_a", "2_b", "2_bc", "3_c"]),
            "2_b requires rustango:shop:1, which is not applied for big [waits-for-outside]. Run `manage clickhouse \
             apply 1_a`, then `manage dbmigrate apply shop:1`, then this again"
        );
        let first = explained(&["2_b", "2_bc", "3_c"]);
        assert!(first.ends_with("Run `manage dbmigrate apply shop:1`, then this again"), "{first}");
    }
}
