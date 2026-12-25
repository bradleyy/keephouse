//! What each verb of the command does, as far as it is the same with every framework.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::{Query, Rows};
use keephouse_core::{Error, ExitCode, Refusal, Result};
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::catchup::report::Remedy;
use keephouse_migrate::generate::{Answers, Schema};
use keephouse_migrate::report::{CheckReport, Event, FORMAT, MigrationStatus, Plan, Unchecked};
use keephouse_migrate::{Engine, Held, Listener, Options, Ruling, Set, Source, files};
use serde::Deserialize;
use serde_json::json;
use tokio::time::timeout;

use crate::command::{Args, Make, Verb};
use crate::consent::{consent, listen, stop};
use crate::output::Output;
use crate::settings::Settings;

/// How long a run that has failed tries to give the lock back.
const RELEASE: Duration = Duration::from_secs(10);

/// How the engine said that it failed. The command says it once, as the last thing.
#[derive(Clone, Default)]
pub struct Told(Arc<Mutex<Option<Event>>>);

impl Told {
    pub fn take(&self) -> Option<Event> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

/// `make --schema`.
///
/// # Errors
/// When it has no JSON form.
pub fn print(out: &Output, declared: &Schema) -> Result<ExitCode> {
    Output { json: true, ..out.clone() }.object(declared)?;
    Ok(ExitCode::Ok)
}

/// Write an empty migration.
///
/// # Errors
/// When the name or the folder is not usable.
pub fn new(out: &Output, settings: &Settings, name: &str) -> Result<ExitCode> {
    // The engine refuses a comment that names a migration of the framework and is no `requires`, also in an example.
    let template = format!(
        "\
-- What this changes, and why.

-- Statements end with ; and each is one step. Write no ON CLUSTER: it is added where it belongs.
-- What has to run first goes into a `requires` line above them. The README of {}-keephouse shows some.
",
        out.app.name
    );
    let file = files::create(&settings.migrations, name, &template)?;
    out.text(&format!("Wrote {}", file.display()));
    out.object(&json!({ "format": FORMAT, "file": file }))?;
    Ok(ExitCode::Ok)
}

/// The migrations of the project. A folder that is missing is no empty folder: in a deployment it was forgotten.
///
/// # Errors
/// When a file cannot be read, or is no migration.
pub fn read(settings: &Settings) -> Result<Set> {
    Set::read(&[Source { scope: None, folder: settings.migrations.clone() }])
}

/// The same for a verb that needs some.
///
/// # Errors
/// Also when there are none.
pub fn read_for(verb: &Verb, settings: &Settings) -> Result<Set> {
    if matches!(verb, Verb::Make(_)) {
        // It writes the first file into a folder that does not exist yet.
        return if settings.migrations.exists() { read(settings) } else { Ok(Set::default()) };
    }
    let set = read(settings)?;
    if set.migrations.is_empty() {
        let reason = format!("there are no migrations in the folder {}", settings.migrations.display());
        return Err(Refusal::new("no-files", reason).with_fix("Was it left out of the image?").into());
    }
    Ok(set)
}

/// One command for one database.
pub struct Run {
    pub args: Args,
    pub out: Output,
    pub settings: Settings,
    pub set: Set,
    /// What is wrong with the names by which the two sides wait for each other.
    pub refusals: Vec<Refusal>,
    pub told: Told,
}

impl Run {
    /// Whether the verb can go on.
    ///
    /// # Errors
    /// [`Error::Refused`] when a name is wrong, or [`Error::Stopped`] before the turn of this one came.
    pub fn may_begin(&self) -> Result<()> {
        // These say it later, together with everything else that they find.
        let says_it = matches!(
            self.args.verb,
            Verb::Plan { .. } | Verb::Apply { .. } | Verb::Down { .. } | Verb::Make(Make { check: true, .. })
        );
        if !self.refusals.is_empty() && !says_it {
            return Err(Error::Refused(self.refusals.clone()));
        }
        if self.args.runs() && stop().is_stopped() {
            return Err(Error::Stopped { next: self.out.tenant.clone().unwrap_or_default() });
        }
        Ok(())
    }

    fn options(&self) -> Options {
        let mut options = Options { place: self.out.app.place(&self.args.name), stop: stop(), ..Options::default() };
        if let Some(patience) = self.args.verb.patience() {
            options.leave_behind.clone_from(&patience.leave_behind);
            options.wait_for_lock = patience.wait.unwrap_or(options.wait_for_lock);
        }
        options
    }

    /// # Errors
    /// When no server answers.
    pub async fn engine(&self) -> Result<Engine> {
        Engine::connect(self.settings.target()?, self.options(), self.listener()).await
    }

    /// The start and the end of a run are ours to tell, because the engine may have only a part of it.
    fn listener(&self) -> Listener {
        let (out, told) = (self.out.clone(), self.told.clone());
        Arc::new(move |event| match event {
            Event::Failed { .. } => *told.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(event.clone()),
            Event::Started { .. } | Event::Finished { .. } => (),
            _ => out.event(event),
        })
    }

    fn agree(&self, destroys: bool) -> Result<()> {
        let database = &self.settings.database;
        if let Some(tenant) = &self.out.tenant {
            self.out.text(&format!("This is for {tenant}, in the database {database}."));
        }
        let (yes, confirm) = self.args.verb.running().map_or((false, None), |run| (run.yes, run.confirm.as_deref()));
        consent(yes, confirm, self.args.json, database, destroys)?;
        listen(self.out.app);
        Ok(())
    }

    /// Show a plan, and say whether it can run. `order` is there if the framework's own migrations run too.
    ///
    /// # Errors
    /// [`Error::Refused`] with everything that forbids it.
    pub fn show(&self, plan: &mut Plan, order: Option<&[String]>) -> Result<ExitCode> {
        plan.refusals.extend(self.refusals.iter().cloned());
        // The events of a run are its JSON, and one that has nothing to do says so at its end.
        let (runs, is_empty) = (self.args.runs(), order.map_or(plan.migrations.is_empty(), <[String]>::is_empty));
        if !runs || !self.out.json && !is_empty {
            self.out.plan(plan, order)?;
        }
        if plan.refusals.is_empty() {
            Ok(ExitCode::Ok)
        } else if self.out.json && !runs {
            // They are in the object already.
            Ok(ExitCode::Refused)
        } else {
            Err(Error::Refused(plan.refusals.clone()))
        }
    }

    /// Ask, and say that a run with so many `migrations` begins.
    ///
    /// # Errors
    /// [`Error::Refused`] when nobody agrees.
    pub fn begin(&self, plan: &Plan, migrations: usize) -> Result<()> {
        if migrations > 0 {
            self.agree(plan.migrations.iter().flat_map(|m| &m.steps).any(|step| step.destroys))?;
        }
        self.out.event(&Event::Started { format: FORMAT, direction: plan.direction, migrations });
        // People have read them above the plan, unless there was none to show.
        if self.out.json || migrations == 0 {
            for message in &plan.warnings {
                self.out.event(&Event::Warning { message: message.clone() });
            }
        }
        Ok(())
    }

    /// Write the migration that the `declared` tables need, or with `--check` see that there is none.
    ///
    /// # Errors
    /// When one is missing, or a question is open.
    pub async fn make(&self, args: Make, declared: &Schema) -> Result<ExitCode> {
        let answers =
            Answers { renamed: args.renamed.into_iter().collect(), dropped: args.dropped.into_iter().collect() };
        let draft = self.engine().await?.make(&self.set, None, declared, &answers).await?;
        if args.check {
            let mut refusals = self.refusals.clone();
            match draft.check() {
                Ok(_) => (),
                Err(Error::Refused(more)) => refusals.extend(more),
                Err(error) => return Err(error),
            }
            if !refusals.is_empty() {
                return Err(Error::Refused(refusals));
            }
            self.out.draft(&draft, None)?;
            return Ok(ExitCode::Ok);
        }
        let file = draft.write(&self.settings.migrations, args.name.as_deref()).map_err(|error| match error {
            Error::Refused(mut refusals) => {
                for question in refusals.iter_mut().filter(|r| r.rule == "question") {
                    question.fix = question.fix.take().map(|fix| format!("{fix}, with --renamed or --dropped"));
                }
                Error::Refused(refusals)
            }
            other => other,
        })?;
        self.out.draft(&draft, file.as_deref())?;
        Ok(ExitCode::Ok)
    }

    /// Whether somebody has deleted the database and created it again. The ledger is in another one and still says that
    /// everything is applied, so a run would find nothing to do.
    ///
    /// # Errors
    /// When the servers cannot be asked.
    pub async fn emptied(&self, engine: &Engine) -> Result<Option<Refusal>> {
        #[derive(Deserialize)]
        struct Count {
            tables: u32,
        }
        let applied = self.applied(engine).await?;
        if applied.is_empty() {
            return Ok(None);
        }
        let query = Query::new("SELECT toUInt32(count()) AS tables FROM system.tables WHERE database = {name:String}")
            .param("name", &self.settings.database);
        let target = self.settings.target()?;
        for node in &target.nodes {
            // What is wrong with a host that does not answer is said elsewhere.
            let Ok(count) = target.sql.query(node, &query).await.and_then(Rows::decode::<Count>) else { continue };
            if count.iter().any(|count| count.tables > 0) {
                return Ok(None);
            }
        }
        // Migrations need not leave a table behind, so what they should have left decides.
        let is_missing = engine.expects_tables(&self.set).await?;
        Ok(is_missing.then(|| emptied(&self.settings.database, &applied, self.out.tenant.as_deref())))
    }

    /// The ClickHouse migrations that are applied, in the order of the files.
    ///
    /// # Errors
    /// When the servers cannot be asked.
    pub async fn applied(&self, engine: &Engine) -> Result<Vec<String>> {
        let status = engine.status(&self.set).await?;
        Ok(status.migrations.into_iter().filter(MigrationStatus::is_applied).map(|m| m.id).collect())
    }

    /// # Errors
    /// When the servers cannot be asked.
    pub async fn status(&self) -> Result<ExitCode> {
        let engine = self.engine().await?;
        let status = engine.status(&self.set).await?;
        self.out.status(&status)?;
        // It has shown what it was asked for, so a question that fails here is no reason to fail.
        if let Ok(Some(refusal)) = self.emptied(&engine).await {
            self.out.warn(&format!("Warning: {refusal}"));
        }
        Ok(if status.unchecked.is_empty() { ExitCode::Ok } else { ExitCode::Failure })
    }

    /// What is wrong on the side of ClickHouse. A database that was made anew counts, though its ledger is in order.
    ///
    /// # Errors
    /// When the servers cannot be asked.
    pub async fn check(&self, engine: &Engine) -> Result<CheckReport> {
        let mut report = engine.check(&self.set).await?;
        match self.emptied(engine).await {
            Ok(None) => (),
            Ok(Some(Refusal { rule, reason, fix })) => report.findings.push(Finding {
                check: format!("migrations/{rule}"),
                severity: Severity::Critical,
                subject: self.settings.database.clone(),
                message: reason,
                evidence: Vec::new(),
                fix,
            }),
            Err(error) => report.unchecked.push(Unchecked {
                subject: format!("whether `{}` was deleted and created again", self.settings.database),
                reason: error.to_string(),
            }),
        }
        Ok(report)
    }

    /// Show what `check` has found.
    ///
    /// # Errors
    /// When it has no JSON form.
    pub fn found(&self, report: &CheckReport) -> Result<ExitCode> {
        self.out.check(report)?;
        Ok(if report.findings.iter().any(|f| f.severity > Severity::Info) {
            ExitCode::Findings
        } else if report.unchecked.is_empty() {
            ExitCode::Ok
        } else {
            ExitCode::Failure
        })
    }

    /// # Errors
    /// When the servers cannot be compared, or nobody agrees.
    pub async fn repair(&self) -> Result<ExitCode> {
        let hosts = CatchUp::connect(self.settings.target()?, self.options(), self.listener()).await?;
        let shown = hosts.compare(&self.set).await?;
        self.out.text(&shown.to_string());
        if !self.args.runs() {
            self.out.object(&shown)?;
            return Ok(ExitCode::Ok);
        }
        if shown.repairs().next().is_some() {
            self.agree(shown.repairs().any(|gap| matches!(gap.remedy, Remedy::Repair { destroys: true, .. })))?;
        }
        let outcome = hosts.repair(&self.set, Some(&shown)).await?;
        if !outcome.done.is_empty() {
            for done in &outcome.done {
                self.out.text(&format!("{}: {}", done.host, done.statement));
            }
            self.out.text(&outcome.now.to_string());
        }
        self.out.object(&outcome)?;
        let left = outcome.now.findings().iter().any(|f| f.severity > Severity::Info);
        Ok(if left || !outcome.now.outstanding.is_empty() { ExitCode::Failure } else { ExitCode::Ok })
    }

    /// # Errors
    /// When there is no such step, or it is still at work.
    pub async fn settle(&self, id: &str, step: Option<usize>, done: bool) -> Result<ExitCode> {
        let (ruling, word) = if done { (Ruling::Done, "done") } else { (Ruling::NotRun, "not-run") };
        self.engine().await?.settle(&self.set, id, step, ruling).await?;
        let what = step.map_or_else(|| id.to_owned(), |step| format!("step {step} of {id}"));
        self.out.text(&format!("Noted: {what} counts as {word}"));
        self.out.object(&json!({ "format": FORMAT, "migration": id, "step": step, "ruling": word }))?;
        Ok(ExitCode::Ok)
    }
}

/// Give the lock back after a run.
pub async fn release<T>(held: &Held, result: &Result<T>) {
    if result.is_ok() {
        held.release(result).await;
    } else {
        // Servers that are gone do not take it back either. It expires by itself.
        let _ = timeout(RELEASE, held.release(result)).await;
    }
}

/// Why nobody can tell whether each side has what it needs from the other.
#[must_use]
pub fn cannot_tell(reason: String) -> Unchecked {
    Unchecked { subject: "what the two databases need of each other".into(), reason }
}

fn emptied(database: &str, applied: &[String], tenant: Option<&str>) -> Refusal {
    let reason = format!(
        "{} applied to the database `{database}`, and nothing of that is there: it was deleted and created again",
        if applied.len() == 1 { "1 migration is".into() } else { format!("{} migrations are", applied.len()) }
    );
    let tenant = tenant.map(|slug| format!(" --tenant {slug}")).unwrap_or_default();
    let commands: Vec<String> =
        applied.iter().rev().map(|id| format!("`kh migrate settle {id} --not-run{tenant}`")).collect();
    let commands = commands.join(", ");
    let fix = format!("If `{database}` is the right one, say so with {commands}, and then run this again");
    Refusal::new("database-emptied", reason).with_fix(fix)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::App;

    #[test]
    fn a_new_file_is_a_migration_once_it_has_a_statement() {
        for name in ["cot", "rustango"] {
            let folder = tempfile::tempdir().unwrap();
            let text = format!("urls = [\"http://a\"]\nmigrations = {:?}", folder.path());
            let settings = Settings::parse(text.parse().unwrap(), "here").unwrap();
            let out = Output { app: App { name, command: "clickhouse" }, json: false, tenant: None };
            new(&out, &settings, "add_events").unwrap();
            assert!(read(&settings).is_err(), "nobody has filled it in");
            let file = folder.path().join("0001_add_events.sql");
            let text = std::fs::read_to_string(&file).unwrap();
            std::fs::write(&file, text + "CREATE TABLE events (a UInt8) ENGINE = Memory;").unwrap();
            assert_eq!(read_for(&Verb::Status, &settings).unwrap().migrations[0].id, "0001_add_events");
        }
    }
}
