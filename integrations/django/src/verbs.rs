//! What the Python package can ask for.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use keephouse_core::check::{Finding, Severity};
use keephouse_core::plan::StopFlag;
use keephouse_core::sql::{Query, Rows};
use keephouse_core::{Error, ExitCode, Refusal, Result};
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::cluster::Target;
use keephouse_migrate::connect::by_address;
use keephouse_migrate::files::Migration;
use keephouse_migrate::report::{MigrationStatus, Plan, Problem, State, Status, Stopped, Unchecked};
use keephouse_migrate::{Direction, Engine, Goal, Held, Options, Request, Ruling, Set};
use keephouse_server::Credentials;
use secrecy::SecretString;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::chain::{BEGUN, Chain, DjangoMigration, Part, base, begun, empty};
use crate::past::Order;
use crate::test_database;
use crate::wire::{Reply, Turns, Wire, problem};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Job {
    verb: Verb,
    /// Not there if the verb needs no server.
    server: Option<Server>,
    #[serde(default)]
    leave_behind: Vec<String>,
    /// Seconds to wait for another run.
    wait: Option<u64>,
    /// All ClickHouse migrations of the project, in the order in which Django runs them.
    #[serde(default)]
    chain: Vec<DjangoMigration>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
enum Verb {
    /// Read the statements and say what they do. Asks no server.
    Read,
    Status,
    Plan {
        ids: Vec<String>,
        direction: Direction,
    },
    Migrate {
        id: String,
        direction: Direction,
    },
    Settle {
        id: String,
        step: Option<usize>,
        done: bool,
    },
    Check,
    /// Bring hosts up to date that have missed something. Shows first what it would do, and waits for an answer.
    Repair,
    /// Wait until no other run is at work. One that is dead has lost the lock after a while.
    TakeTurn,
    /// Drop the database if it is one for tests, and create it anew.
    CreateTestDatabase,
    DropTestDatabase,
}

/// Where ClickHouse is.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Server {
    urls: Vec<String>,
    cluster: Option<String>,
    user: String,
    password: Option<SecretString>,
    pub database: String,
    ca_file: Option<PathBuf>,
}

impl Server {
    /// `is_there` is false while the database may not exist.
    pub fn target(&self, is_there: bool) -> Result<Target> {
        let ca = self.ca_file.as_ref().map(|path| {
            std::fs::read(path).map_err(|e| Error::Config(format!("CA_FILE: cannot read {}: {e}", path.display())))
        });
        let mut credentials = Credentials::new(&self.user, self.password.clone())?;
        if is_there {
            credentials = credentials.in_database(&self.database)?;
        }
        by_address(&self.urls, self.cluster.clone(), ca.transpose()?.as_deref(), &credentials)
    }
}

pub(crate) struct Answer {
    pub result: Value,
    pub code: ExitCode,
}

impl From<Value> for Answer {
    fn from(result: Value) -> Self {
        Self { result, code: ExitCode::Ok }
    }
}

pub(crate) async fn run(job: Job, wire: &Wire, turns: Turns, stop: StopFlag) -> Result<Answer> {
    let chain = Chain::read(job.chain)?;
    if matches!(job.verb, Verb::Read) {
        return Ok(read(&chain).into());
    }
    let server = job.server.ok_or_else(|| Error::Config("the request names no server".into()))?;
    let mut options = Options { stop, leave_behind: job.leave_behind, ..Options::default() };
    options.place = format!("Django, process {}", std::process::id());
    if let Some(seconds) = job.wait {
        options.wait_for_lock = Duration::from_secs(seconds);
    }
    let mut work = Work { server, options, wire: wire.clone(), turns, chain };
    match job.verb {
        Verb::Read => Ok(read(&work.chain).into()),
        Verb::Status => work.status().await,
        Verb::Plan { ids, direction } => work.plan(&ids, direction).await,
        Verb::Migrate { id, direction } => work.migrate(&id, direction).await,
        Verb::Settle { id, step, done } => work.settle(&id, step, done).await,
        Verb::Check => work.check().await,
        Verb::Repair => work.repair().await,
        Verb::TakeTurn => work.take_turn().await,
        Verb::CreateTestDatabase => {
            test_database::remove(&work.server).await?;
            test_database::create(&work.server).await?;
            work.forget().await
        }
        Verb::DropTestDatabase => {
            let answer = work.forget().await?;
            test_database::remove(&work.server).await?;
            Ok(answer)
        }
    }
}

fn read(chain: &Chain) -> Value {
    let steps = |migration: &DjangoMigration, direction| -> Vec<Value> {
        let steps = chain.steps(migration, direction).into_iter();
        steps.map(|step| json!({ "title": step.title, "destroys": step.destroys, "rewrites": step.rewrites })).collect()
    };
    let of = |m: &DjangoMigration| {
        let (up, down) = (steps(m, Direction::Up), steps(m, Direction::Down));
        json!({ "id": m.id, "up": up, "down": down })
    };
    json!({ "migrations": chain.migrations.iter().map(of).collect::<Vec<_>>() })
}

/// Its up part has run to the end, and no down part has begun. The state does not say so if there is no file.
fn is_applied(migration: &MigrationStatus) -> bool {
    migration.applied_at.is_some() && migration.stopped.is_none()
}

/// Something of it has run, or was said to have run.
fn is_touched(migration: &MigrationStatus) -> bool {
    migration.applied_at.is_some() || migration.stopped.is_some()
}

struct Work {
    server: Server,
    options: Options,
    wire: Wire,
    turns: Turns,
    chain: Chain,
}

impl Work {
    async fn engine(&self) -> Result<Engine> {
        Engine::connect(self.server.target(true)?, self.options.clone(), self.wire.listener(BTreeSet::new())).await
    }

    async fn look(&self, engine: &Engine) -> Result<Sight> {
        let status = engine.status(&self.chain.set).await?;
        // Before the first migration there may be no ledger.
        let order = if status.migrations.iter().any(is_touched) {
            Order::read(&self.server.target(true)?, &self.server.database).await?
        } else {
            Order::default()
        };
        Ok(Sight { status, order })
    }

    async fn status(&self) -> Result<Answer> {
        let engine = self.engine().await?;
        let sight = self.look(&engine).await?;
        let migrations: Vec<Value> = self.chain.migrations.iter().map(|m| sight.of(m)).collect();
        let emptied = self.emptied(&engine, &sight).await?;
        Ok(json!({
            "cluster": sight.status.cluster,
            "database": sight.status.database,
            "migrations": migrations,
            "others": sight.strangers(&self.chain).iter().map(Stranger::json).collect::<Vec<_>>(),
            "holder": sight.status.holder,
            "unchecked": sight.status.unchecked,
            "emptied": emptied.map(Problem::from),
        })
        .into())
    }

    /// Whether somebody has deleted the database and created it again. The ledger is in another one and still says that
    /// everything is applied, so a run would find nothing to do. Who has said that a migration is applied needs no table.
    async fn emptied(&self, engine: &Engine, sight: &Sight) -> Result<Option<Refusal>> {
        #[derive(Deserialize)]
        struct Count {
            tables: u32,
        }
        let applied: BTreeSet<&str> =
            sight.status.migrations.iter().filter(|m| is_applied(m)).map(|m| base(&m.id)).collect();
        if !sight.status.migrations.iter().any(|m| is_applied(m) && !m.by_word) {
            return Ok(None);
        }
        let database = &self.server.database;
        let query = Query::new("SELECT toUInt32(count()) AS tables FROM system.tables WHERE database = {name:String}")
            .param("name", database);
        let target = self.server.target(true)?;
        for node in &target.nodes {
            // What is wrong with a host that does not answer is said elsewhere.
            let Ok(count) = target.sql.query(node, &query).await.and_then(Rows::decode::<Count>) else { continue };
            if count.iter().any(|count| count.tables > 0) {
                return Ok(None);
            }
        }
        // Migrations need not leave a table behind, so what they should have left decides.
        let says_so = ["migrations/object-missing", "migrations/host-lacks-object"];
        let missing = self.compared(engine, sight).await?.0.iter().any(|f| says_so.contains(&f.check.as_str()));
        // In the order in which they can go.
        let known = self.chain.migrations.iter().rev().map(|m| m.id.as_str()).filter(|id| applied.contains(id));
        let others = applied.iter().copied().filter(|id| self.chain.migrations.iter().all(|m| m.id != *id));
        let commands: Vec<String> =
            others.chain(known).map(|id| format!("`kh migrate settle {id} --not-run`")).collect();
        let many =
            if applied.len() == 1 { "1 migration is".into() } else { format!("{} migrations are", applied.len()) };
        let reason = format!(
            "{many} applied to the database `{database}`, and it has no table: it was deleted and created again, or its tables were"
        );
        let fix = format!(
            "If `{database}` is the right one, say so with {}. Then `kh migrate repair` runs what Django has as applied",
            commands.join(", ")
        );
        Ok(missing.then(|| Refusal::new("database-emptied", reason).with_fix(fix)))
    }

    /// What is ahead. The engine looks at the servers for everything that needs no Python code to run first. What comes
    /// after code depends on what that does, so only its statements are shown.
    async fn plan(&self, ids: &[String], direction: Direction) -> Result<Answer> {
        let engine = self.engine().await?;
        let sight = self.look(&engine).await?;
        let mut names: Vec<(&DjangoMigration, String)> = Vec::new();
        for id in ids {
            let migration = self.chain.find(id)?;
            if let Some(other) = out_of_step(&self.chain, migration, direction, |other| {
                ids.contains(&other.id) || sight.is_at_the_end(other, direction)
            }) {
                let refusals = [refuse_out_of_step(id, &other.id, direction)];
                let result = json!({ "migrations": [], "warnings": [], "refusals": refusals });
                return Ok(Answer { result, code: ExitCode::Refused });
            }
            let mut own = migration.names();
            if direction == Direction::Down {
                own.reverse();
            }
            own.retain(|name| {
                let there = sight.find(name);
                match direction {
                    Direction::Up => !there.is_some_and(is_applied),
                    Direction::Down => there.is_some_and(is_touched),
                }
            });
            names.extend(own.into_iter().map(|name| (migration, name)));
        }
        let mut after_code: BTreeSet<&str> = BTreeSet::new();
        let mut ahead: Vec<String> = Vec::new();
        for (_, name) in &names {
            let is_code = !self.python_steps(name, direction).is_empty();
            if is_code || self.neighbours(name, direction).any(|other| after_code.contains(other)) {
                after_code.insert(name);
            } else if !name.ends_with(BEGUN) {
                ahead.push(name.clone());
            }
        }

        let mut plan: Option<Plan> = None;
        if !ahead.is_empty() {
            let stand_ins = self.chain.migrations.iter().filter(|m| sight.ruling(m) == Some(Ruling::Done));
            let left_out = stand_ins.flat_map(DjangoMigration::names).collect();
            let (set, all) = self.chain.joined(&ahead, direction, &left_out);
            plan = Some(engine.plan(&set, &Request { goal: goal(&all, direction), ..Request::default() }).await?);
        }
        let planned = |name: &str| plan.iter().flat_map(|p| &p.migrations).find(|m| m.id == name);
        let mut migrations: Vec<Value> = Vec::new();
        for (migration, name) in &names {
            let mut steps = self.python_steps(name, direction);
            if !self.chain.has_statements(name, direction) {
                // Nothing that a person has to know of.
            } else if let Some(planned) = planned(name) {
                for step in &planned.steps {
                    steps.push(with_name(step, name)?);
                }
            } else {
                for step in self.chain.set.find(name).map(|part| part.steps(direction)).unwrap_or_default() {
                    let step = json!({ "title": step.title, "destroys": step.destroys, "rewrites": step.rewrites });
                    steps.push(with_name(&step, name)?);
                }
            }
            let resumes = migration.names().len() > names.iter().filter(|(m, _)| m.id == migration.id).count()
                || planned(name).is_some_and(|p| p.resumes);
            let same = migrations.last_mut().filter(|last| last["id"] == migration.id);
            if let Some(all) = same.and_then(|last| last["steps"].as_array_mut()) {
                all.extend(steps);
            } else {
                migrations.push(json!({ "id": migration.id, "resumes": resumes, "steps": steps }));
            }
        }
        let (mut warnings, refusals) = plan.map(|p| (p.warnings, p.refusals)).unwrap_or_default();
        // Who runs a migration hears of what the ledger has besides in better words.
        warnings.retain(|warning| !warning.ends_with("there is no such file"));
        let code = if refusals.is_empty() { ExitCode::Ok } else { ExitCode::Refused };
        let result = json!({ "migrations": migrations, "warnings": warnings, "refusals": refusals });
        Ok(Answer { result, code })
    }

    /// The names that have to run in this direction before this one.
    fn neighbours<'a>(&'a self, name: &'a str, direction: Direction) -> impl Iterator<Item = &'a str> {
        let mine =
            self.chain.set.find(name).into_iter().flat_map(|m| &m.requires).filter(move |_| direction == Direction::Up);
        let theirs = self
            .chain
            .set
            .migrations
            .iter()
            .filter(move |m| direction == Direction::Down && m.requires.iter().any(|id| id == name));
        mine.map(String::as_str).chain(theirs.map(|m| m.id.as_str()))
    }

    /// How a plan shows the names in the ledger that stand for code.
    fn python_steps(&self, name: &str, direction: Direction) -> Vec<Value> {
        let named = self.chain.migrations.iter().flat_map(DjangoMigration::named);
        let found = named.filter_map(|(id, part)| match part {
            Part::Python { .. } if id == name => {
                let title = format!("Python {}", part.title(direction));
                Some(json!({ "migration": id, "direction": direction, "title": title }))
            }
            _ => None,
        });
        found.collect()
    }

    async fn migrate(&mut self, id: &str, direction: Direction) -> Result<Answer> {
        // A second connection, because the one that holds the lock cannot be asked for the ledger. It has a stop flag of
        // its own, so that a mark in the ledger can still be taken back when the package has gone away.
        let pause = Pause::default();
        let options = Options { stop: pause.follow(self.options.stop.clone()), ..self.options.clone() };
        let migration = self.chain.find(id)?;
        let only_marks = migration.names().into_iter().filter(|name| !self.chain.has_statements(name, direction));
        let listener = self.wire.listener(only_marks.collect());
        let runner = Engine::connect(self.server.target(true)?, options, listener);
        let (reader, runner) = tokio::try_join!(self.engine(), runner)?;
        let held = runner.hold(Some(direction)).await?;
        let progress = Progress::default();
        let work = async {
            // Only now, because the run that had the lock before may have changed a lot. Not with a plan: that would look
            // through the rows once more for values that do not fit a new type, and `Verb::Plan` has done so.
            let status = reader.status(&self.chain.set).await?;
            if is_at_the_end(migration, direction, &status) {
                return Ok(false);
            }
            // Only what the ledger says itself counts here, because the engine runs whatever else is needed.
            if let Some(other) =
                out_of_step(&self.chain, migration, direction, |other| is_at_the_end(other, direction, &status))
            {
                return Err(refuse_out_of_step(id, &other.id, direction).into());
            }
            let (chain, wire, turns) = (&self.chain, &self.wire, &mut self.turns);
            let mut turn =
                Turn { chain, reader: &reader, held: &held, wire, turns, pause: &pause, progress: &progress };
            turn.run(migration, direction).await
        };
        let result = held.during(work).await.map_err(|error| progress.part_way(error));
        held.release(&result).await;
        let ran = result?;
        if direction == Direction::Down && !migration.replaces.is_empty() {
            self.forget_replaced(&reader, migration).await.map_err(|error| progress.part_way(error))?;
        }
        Ok(json!({ "ran": ran }).into())
    }

    /// What a squashed migration replaces went with it. Until this is written down, the order of the records says so.
    async fn forget_replaced(&self, engine: &Engine, migration: &DjangoMigration) -> Result<()> {
        let status = engine.status(&self.chain.set).await?;
        for one in status.migrations.iter().rev().filter(|m| migration.replaces(&m.id) && is_touched(m)) {
            let set = Set { migrations: vec![empty(&one.id)] };
            engine.settle(&set, &one.id, None, Ruling::NotRun).await?;
        }
        Ok(())
    }

    async fn settle(&self, id: &str, step: Option<usize>, done: bool) -> Result<Answer> {
        // The mark for the start of code is nothing that a person has to know of.
        let id = id.strip_suffix(BEGUN).unwrap_or(id);
        let ruling = if done { Ruling::Done } else { Ruling::NotRun };
        let engine = self.engine().await?;
        let status = engine.status(&self.chain.set).await?;
        let find = |name: &str| status.migrations.iter().find(|m| m.id == name);
        let mut names = match self.chain.owner(id) {
            Some(migration) if step.is_some() && !migration.is_whole() && migration.id == id => {
                return Err(unknown_part(migration, "--step belongs to one part of a migration with Python code"));
            }
            Some(migration) if migration.id == id => migration.names(),
            Some(_) if self.chain.set.find(&begun(id)).is_some() => vec![begun(id), id.to_owned()],
            Some(_) => vec![id.to_owned()],
            None => match self.chain.migrations.iter().find(|m| m.id == base(id)) {
                Some(migration) => return Err(unknown_part(migration, &format!("{id} is no part of {}", base(id)))),
                None => strangers(&status, id)?,
            },
        };
        let is_known = self.chain.owner(id).is_some();
        if done && !is_known && names.iter().any(|name| find(name).is_none_or(|m| !is_applied(m))) {
            let reason =
                format!("{id} has stopped part way, and only code that has this migration can say what is done");
            let fix = format!(
                "Run the code that has it, or say `kh migrate settle {id} --not-run` when nothing of it is there"
            );
            return Err(Refusal::new("unknown-migration", reason).with_fix(fix).into());
        }
        let mut set = self.chain.set.clone();
        if !is_known {
            set.migrations.extend(names.iter().map(|name| empty(name)));
        }
        if step.is_some() {
            engine.settle(&set, id, step, ruling).await?;
            return Ok(json!({ "settled": [id] }).into());
        }
        if !done {
            names.reverse();
        }
        // What has been so all along keeps its date.
        names.retain(|name| match find(name) {
            Some(there) if done => !(is_applied(there) && there.state != State::FileChanged),
            Some(there) => is_touched(there),
            None => done,
        });
        for name in &names {
            engine.settle(&set, name, None, ruling).await?;
        }
        Ok(json!({ "settled": names }).into())
    }

    async fn check(&self) -> Result<Answer> {
        let engine = self.engine().await?;
        let sight = self.look(&engine).await?;
        let (findings, unchecked) = self.compared(&engine, &sight).await?;
        Ok(json!({ "findings": findings, "unchecked": unchecked }).into())
    }

    /// What the engine finds, in the names of Django's migrations.
    async fn compared(&self, engine: &Engine, sight: &Sight) -> Result<(Vec<Finding>, Vec<Unchecked>)> {
        // A squashed migration has made nothing itself where it stands for others, but it says what they have made.
        let mut set = self.chain.set.clone();
        for migration in self.chain.migrations.iter().filter(|m| sight.ruling(m) == Some(Ruling::Done)) {
            let names = migration.names();
            let (own, others) = set.migrations.into_iter().partition(|m| names.contains(&m.id));
            set.migrations = others;
            let own: Vec<_> = own;
            let last = sight.status.migrations.iter().rfind(|m| migration.replaces(&m.id) && is_applied(m));
            if let Some(last) = last {
                set.migrations.push(Migration { up: own.into_iter().flat_map(|m| m.up).collect(), ..empty(&last.id) });
            }
        }
        let report = engine.check(&set).await?;
        let mut findings = report.findings;
        let is_whole = |name: &str| self.chain.owner(name).is_some_and(DjangoMigration::is_whole);
        findings.retain(|finding| match finding.check.as_str() {
            "migrations/pending" | "migrations/half-way" => is_whole(&finding.subject),
            "migrations/file-missing" => false,
            "migrations/file-changed" => !self.chain.is_replaced(&finding.subject),
            _ => true,
        });
        for migration in self.chain.migrations.iter().filter(|m| !m.is_whole()) {
            findings.extend(sight.finding(migration));
        }
        findings.extend(sight.strangers(&self.chain).iter().filter_map(Stranger::finding));
        findings.sort_by_key(|finding| std::cmp::Reverse(finding.severity));
        Ok((findings, report.unchecked))
    }

    async fn repair(&mut self) -> Result<Answer> {
        let hosts =
            CatchUp::connect(self.server.target(true)?, self.options.clone(), self.wire.listener(BTreeSet::new()))
                .await?;
        let shown = match hosts.compare(&self.chain.set).await {
            Ok(shown) => shown,
            // There is no other host that could have more than this one, so what Django has as applied can run all the
            // same.
            Err(Error::Refused(refusals)) if self.server.cluster.is_none() && !refusals.is_empty() => {
                let refused = Problem::from(refusals[0].clone());
                return Ok(json!({ "shown": null, "text": "", "outcome": null, "refused": refused }).into());
            }
            Err(error) => return Err(error),
        };
        let mut answer = json!({
            "shown": shown,
            "text": shown.to_string(),
            "outcome": null,
            "is_left": !shown.outstanding.is_empty() || is_serious(&shown.findings()),
        });
        if shown.repairs().next().is_none() {
            return Ok(answer.into());
        }
        let question = json!({ "event": "repair", "shown": shown, "text": shown.to_string() });
        if self.turns.give(&self.wire, &question).await == Some(Reply::Go) {
            let outcome = hosts.repair(&self.chain.set, Some(&shown)).await?;
            answer["text"] = outcome.now.to_string().into();
            answer["is_left"] = (!outcome.now.outstanding.is_empty() || is_serious(&outcome.now.findings())).into();
            answer["outcome"] = serde_json::to_value(outcome).map_err(|e| Error::Other(e.into()))?;
        }
        Ok(answer.into())
    }

    async fn take_turn(&self) -> Result<Answer> {
        self.engine().await?.hold(None).await?.release(&Ok(())).await;
        Ok(json!({}).into())
    }

    /// A new database has no migrations, whatever the ledger says about an old one of this name.
    async fn forget(&self) -> Result<Answer> {
        self.engine().await?.forget().await?;
        Ok(json!({ "database": self.server.database }).into())
    }
}

/// A step of a plan, and the migration in the ledger that it belongs to.
fn with_name(step: &impl Serialize, name: &str) -> Result<Value> {
    let mut value = serde_json::to_value(step).map_err(|e| Error::Other(e.into()))?;
    value["migration"] = name.into();
    Ok(value)
}

/// All of its parts have run in this direction.
fn is_at_the_end(migration: &DjangoMigration, direction: Direction, status: &Status) -> bool {
    let has = |name: &String| status.migrations.iter().any(|m| m.id == *name && is_applied(m));
    match direction {
        Direction::Up => migration.names().iter().all(has),
        Direction::Down => !status.migrations.iter().any(|s| migration.names().contains(&s.id) && is_touched(s)),
    }
}

/// One that has to run in this direction before `migration`, and is not over.
fn out_of_step<'a>(
    chain: &'a Chain,
    migration: &DjangoMigration,
    direction: Direction,
    is_over: impl Fn(&DjangoMigration) -> bool,
) -> Option<&'a DjangoMigration> {
    let mut others = chain.migrations.iter().filter(|other| match direction {
        Direction::Up => migration.requires.contains(&other.id),
        Direction::Down => other.requires.contains(&migration.id),
    });
    others.rfind(|other| !is_over(other))
}

fn goal(id: &str, direction: Direction) -> Goal {
    match direction {
        Direction::Up => Goal::Through(id.to_owned()),
        Direction::Down => Goal::Revert(id.to_owned()),
    }
}

fn unknown_part(migration: &DjangoMigration, reason: &str) -> Error {
    let parts: Vec<String> = migration.named().map(|(name, _)| name).filter(|name| *name != migration.id).collect();
    let refusal = Refusal::new("unknown-part", reason);
    let fix = if parts.is_empty() {
        format!("It has no parts. Say {}", migration.id)
    } else {
        format!("Its parts are {}", parts.join(", "))
    };
    refusal.with_fix(fix).into()
}

/// The names in the ledger that belong to a migration which the project does not have, in the order in which they ran.
fn strangers(status: &Status, id: &str) -> Result<Vec<String>> {
    let there = status.migrations.iter().filter(|m| is_touched(m) && (m.id == id || base(&m.id) == id));
    let mut names: Vec<String> = there.map(|m| m.id.clone()).collect();
    if names.is_empty() {
        return Err(Error::NotFound(format!("the migration {id}, in the project and in the ledger")));
    }
    // By name, `#1` comes after the plain one, which is the last to run.
    names.sort_by_key(|name| (name == id, name.clone()));
    Ok(names)
}

fn is_serious(findings: &[Finding]) -> bool {
    findings.iter().any(|finding| finding.severity > Severity::Info)
}

fn refuse_out_of_step(id: &str, other: &str, direction: Direction) -> Refusal {
    let reason = match direction {
        Direction::Up => format!("{id} needs {other}, which is not applied in ClickHouse"),
        Direction::Down => format!("{other} needs {id}, and is still applied in ClickHouse"),
    };
    Refusal::new("out-of-step", reason).with_fix("`kh migrate status` shows what Django and ClickHouse have")
}

/// A stop flag that follows another one, except during a pause.
#[derive(Default)]
struct Pause(Arc<AtomicBool>);

impl Pause {
    fn follow(&self, leader: StopFlag) -> StopFlag {
        let (flag, is_paused) = (StopFlag::default(), self.0.clone());
        let follower = flag.clone();
        tokio::spawn(async move {
            while !leader.is_stopped() || is_paused.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            follower.stop();
        });
        flag
    }

    fn set(&self, is_paused: bool) {
        self.0.store(is_paused, Ordering::SeqCst);
    }
}

/// How far a run of one migration has come. The engine gets its parts one by one and only knows how far that one is.
#[derive(Default)]
struct Progress {
    /// The part that it is at.
    at: RefCell<String>,
    /// A statement of the migration has run, or its code has begun.
    has_begun: Cell<bool>,
    /// What to do if the end of the code that is running does not get into the ledger.
    fix: RefCell<Option<String>>,
}

impl Progress {
    /// From then on the migration is there in part, whatever has ended the run, and the same command goes on with it.
    fn part_way(&self, error: Error) -> Error {
        if !self.has_begun.get() {
            return error;
        }
        let at = self.at.borrow().clone();
        let (next, mut refusals) = match error {
            Error::Locked(_) | Error::Stopped { .. } => return error,
            // The engine names the last step that it has seen, and that has ended before the code began.
            Error::Halted { next, refusals } => (if next.starts_with(&at) { next } else { at }, refusals),
            Error::Refused(refusals) => (at, refusals),
            error => {
                let mut problem = problem(&error);
                problem.fix.get_or_insert_with(|| "Run the same command again when that is over".into());
                (at, vec![problem.into()])
            }
        };
        if let (Some(fix), Some(first)) = (self.fix.take(), refusals.first_mut()) {
            first.fix = Some(fix);
        }
        Error::Halted { next, refusals }
    }
}

/// One migration under the lock.
struct Turn<'a> {
    chain: &'a Chain,
    reader: &'a Engine,
    held: &'a Held,
    wire: &'a Wire,
    turns: &'a mut Turns,
    pause: &'a Pause,
    progress: &'a Progress,
}

impl Turn<'_> {
    /// Returns `false` if somebody else has done all of it.
    async fn run(&mut self, migration: &DjangoMigration, direction: Direction) -> Result<bool> {
        let mut ran = false;
        let mut parts: Vec<(String, Option<&Part>)> = migration.named().map(|(id, part)| (id, Some(part))).collect();
        if parts.iter().all(|(id, _)| *id != migration.id) {
            parts.push((migration.id.clone(), None));
        }
        if direction == Direction::Down {
            parts.reverse();
        }
        for (id, part) in parts {
            self.progress.at.replace(id.clone());
            ran |= match part {
                Some(part @ Part::Python { idempotent, .. }) => {
                    self.python(&id, part.title(direction), *idempotent, direction).await?
                }
                _ => self.engine(&id, direction).await?,
            };
        }
        Ok(ran)
    }

    async fn engine(&self, id: &str, direction: Direction) -> Result<bool> {
        let request = Request { goal: goal(id, direction), ..Request::default() };
        let ran = !self.held.apply(&self.chain.set, &request, None).await?.is_empty();
        self.progress.has_begun.set(self.progress.has_begun.get() || ran);
        Ok(ran)
    }

    async fn python(&mut self, id: &str, title: &str, idempotent: bool, direction: Direction) -> Result<bool> {
        let begun = begun(id);
        let status = self.reader.status(&self.chain.set).await?;
        let has = |name: &str| status.migrations.iter().any(|m| m.id == name && is_applied(m));
        let (has_begun, has_ended) = (has(&begun), has(id));
        let (first, last, is_over) = match direction {
            Direction::Up => (begun.as_str(), id, has_ended),
            Direction::Down => (id, begun.as_str(), !has_begun),
        };
        if is_over {
            return Ok(false);
        }
        // What is there of a step that has begun is the same in both directions.
        if has_begun && !has_ended && !idempotent {
            return Err(half_way(id, title, direction).into());
        }
        // Whoever starts this program may be gone since the last statement, or go away before the code begins. The ledger
        // should not say then that it has begun, because a person would have to look what it has done.
        self.pause.set(true);
        let has_begun = self.begin(id, title, first, direction).await;
        self.pause.set(false);
        let stopped = || Error::Stopped { next: id.to_owned() };
        if !has_begun? {
            return Err(stopped());
        }
        // The ledger may have had that from before.
        self.progress.has_begun.set(true);
        if !idempotent {
            self.progress.fix.replace(half_way(id, title, direction).fix);
        }
        if self.turns.next().await.ok_or_else(stopped)? != Reply::Go {
            return Err(Error::Halted {
                next: id.to_owned(),
                refusals: vec![Refusal::new("python", format!("the Python code of {id} failed"))],
            });
        }
        self.engine(last, direction).await?;
        self.progress.fix.take();
        Ok(true)
    }

    /// Say in the ledger that the code begins, and let the package begin. `false` if the package is gone. The ledger is
    /// as it was then.
    async fn begin(&mut self, id: &str, title: &str, mark: &str, direction: Direction) -> Result<bool> {
        if self.turns.give(self.wire, &json!({ "event": "ready", "migration": id })).await != Some(Reply::Go) {
            return Ok(false);
        }
        self.engine(mark, direction).await?;
        // What to do if it fails, or if its end is not seen.
        let fix = half_way(id, title, direction).fix;
        let question = json!({ "event": "python", "migration": id, "direction": direction, "fix": fix });
        if self.turns.give(self.wire, &question).await == Some(Reply::Begun) {
            return Ok(true);
        }
        let back = match direction {
            Direction::Up => Direction::Down,
            Direction::Down => Direction::Up,
        };
        self.engine(mark, back).await?;
        Ok(false)
    }
}

/// Code has begun, and nobody saw its end. A migration that is `--done` is there, in both directions, and the code that
/// takes it back has done its work when nothing is there any more.
fn half_way(id: &str, title: &str, direction: Direction) -> Refusal {
    let (reason, answers) = match direction {
        Direction::Up => (
            format!("the Python code of {id}, {title}, has begun, and nobody saw its end"),
            format!(
                "If it has done all of its work, say `kh migrate settle {id} --done`. If it has done nothing, say \
                 `kh migrate settle {id} --not-run`, and it runs again"
            ),
        ),
        Direction::Down => (
            format!("the Python code that takes back {id}, {title}, has begun, and nobody saw its end"),
            format!(
                "If it has taken back everything, say `kh migrate settle {id} --not-run`, because nothing of {id} is \
                 there then. If it has done nothing, say `kh migrate settle {id} --done`, and it runs again"
            ),
        ),
    };
    Refusal::new("half-way", format!("{reason}. It is not known what it has done")).with_fix(format!(
        "Look at the data. {answers}. If running the code twice does no harm, say RunPython(..., idempotent=True) in the \
         migration, and it is run again"
    ))
}

/// What the ledger says, and what follows from it for the migrations of the project.
struct Sight {
    status: Status,
    order: Order,
}

impl Sight {
    fn find(&self, name: &str) -> Option<&MigrationStatus> {
        self.status.migrations.iter().find(|m| m.id == name)
    }

    fn has(&self, name: &str) -> bool {
        self.find(name).is_some_and(is_applied)
    }

    /// What the ledger does not say itself about a squashed migration. It counts as done where all those are that it
    /// replaces, and as not run where these were taken back since. `migrate` writes that down.
    fn ruling(&self, migration: &DjangoMigration) -> Option<Ruling> {
        if migration.replaces.is_empty() {
            return None;
        }
        let names = migration.names();
        if names.iter().all(|name| self.has(name)) {
            return self.order.is_undone(migration).then_some(Ruling::NotRun);
        }
        let is_there = migration.replaces.iter().all(|one| one.is_there(&|id| self.has(id)));
        let is_new = !names.iter().any(|name| self.find(name).is_some_and(is_touched));
        let stands = is_there && is_new && !self.order.has_taken_back_what_it_replaces(migration);
        stands.then_some(Ruling::Done)
    }

    /// As [`is_at_the_end`], and with squashed migrations as `migrate` will write them down.
    fn is_at_the_end(&self, migration: &DjangoMigration, direction: Direction) -> bool {
        match self.ruling(migration) {
            Some(ruling) => (ruling == Ruling::Done) == (direction == Direction::Up),
            None => is_at_the_end(migration, direction, &self.status),
        }
    }

    /// The state of a migration from those of its parts.
    fn of(&self, migration: &DjangoMigration) -> Value {
        let names = migration.names();
        let there: Vec<&MigrationStatus> = names.iter().filter_map(|name| self.find(name)).collect();
        let ruling = self.ruling(migration);
        let state = if there.iter().any(|m| m.state == State::FileChanged) {
            State::FileChanged
        } else if ruling == Some(Ruling::Done) || (ruling.is_none() && names.iter().all(|name| self.has(name))) {
            State::Applied
        } else if ruling.is_none() && there.iter().any(|m| is_touched(m)) {
            State::Partly
        } else {
            State::Pending
        };
        let stopped = there.iter().find_map(|m| m.stopped.as_ref());
        let direction = (state == State::Partly).then(|| match stopped {
            Some(stopped) if migration.is_whole() => stopped.id.direction,
            _ => self.order.direction(migration),
        });
        let code = migration.named().find(|(id, _)| self.has(&begun(id)) && !self.has(id));
        let stopped = stopped.map(|stopped| json!(stopped)).or_else(|| {
            let ((id, part), direction) = (code?, direction?);
            let problem = Problem::from(half_way(&id, part.title(direction), direction));
            Some(json!({ "migration": id, "direction": direction, "unsettled": true, "problem": problem }))
        });
        let last = self.find(&migration.id);
        json!({
            "id": migration.id,
            "state": state,
            "direction": direction,
            "applied_at": last.and_then(|m| m.applied_at),
            "by_word": last.is_some_and(|m| m.by_word),
            "stopped": stopped,
            "ruling": ruling.map(|ruling| if ruling == Ruling::Done { "done" } else { "not-run" }),
        })
    }

    /// What `check` says about a migration in several parts. The engine only knows the parts.
    fn finding(&self, migration: &DjangoMigration) -> Option<Finding> {
        let found = self.of(migration);
        let id = &migration.id;
        let (check, severity, message, fix) = match (found["state"].as_str(), found["direction"].as_str()) {
            (Some("pending"), _) => {
                ("pending", Severity::Info, format!("{id} is not applied"), "kh migrate apply".to_owned())
            }
            (Some("partly"), direction) => {
                let doing = if direction == Some("down") { "taken back" } else { "applied" };
                let fix = found["stopped"]["problem"]["fix"].as_str().unwrap_or("Run the same command again");
                ("half-way", Severity::Critical, format!("{id} is only partly {doing}"), fix.to_owned())
            }
            _ => return None,
        };
        let problem = found["stopped"]["problem"]["message"].as_str();
        Some(Finding {
            check: format!("migrations/{check}"),
            severity,
            subject: id.clone(),
            message,
            evidence: problem.map(str::to_owned).into_iter().collect(),
            fix: Some(fix),
        })
    }

    /// What the ledger has and the project does not. Without those that a squashed migration has replaced, unless one of
    /// them is there only in part.
    fn strangers(&self, chain: &Chain) -> Vec<Stranger<'_>> {
        let unknown = self.status.migrations.iter().filter(|m| is_touched(m) && chain.owner(&m.id).is_none());
        let ids: BTreeSet<&str> = unknown.map(|m| base(&m.id)).collect();
        let of = |id| {
            let mut names = self.status.migrations.iter().filter(|m| base(&m.id) == id);
            Stranger {
                id,
                there: self.find(id),
                stopped: names.find_map(|m| m.stopped.as_ref()),
                is_left_over: self.has(id) && self.order.is_left_over(id, &chain.migrations),
            }
        };
        let strangers = ids.into_iter().filter(|id| chain.migrations.iter().all(|m| m.id != *id)).map(of);
        strangers.filter(|one| one.state() == State::Partly || !chain.is_replaced(one.id)).collect()
    }
}

/// A migration that the ledger has and the project does not.
struct Stranger<'a> {
    id: &'a str,
    /// What the ledger has under its plain name.
    there: Option<&'a MigrationStatus>,
    /// Of any of its names.
    stopped: Option<&'a Stopped>,
    is_left_over: bool,
}

impl Stranger<'_> {
    fn state(&self) -> State {
        // The plain name comes after all the others, and goes before them.
        if self.stopped.is_none() && self.there.is_some_and(is_applied) { State::FileMissing } else { State::Partly }
    }

    fn json(&self) -> Value {
        json!({
            "id": self.id,
            "state": self.state(),
            "applied_at": self.there.and_then(|m| m.applied_at),
            "by_word": self.there.is_some_and(|m| m.by_word),
            "stopped": self.stopped,
            "is_left_over": self.is_left_over,
        })
    }

    /// What `check` says about it. The engine only knows the names, and speaks of files.
    fn finding(&self) -> Option<Finding> {
        let id = self.id;
        let (check, severity, message, fix) = match self.state() {
            State::Partly => (
                "half-way",
                Severity::Critical,
                format!("{id} is there only in part, and this project has no such migration"),
                format!(
                    "Go on with the code that has it. If nobody has it any more, take away what is there of it, and say \
                     `kh migrate settle {id} --not-run`"
                ),
            ),
            _ if self.is_left_over => return None,
            _ => (
                "file-missing",
                Severity::Warning,
                format!("{id} is applied, and this project has no such migration"),
                "Restore the file, or use the code that has it".to_owned(),
            ),
        };
        let problem = self.stopped.and_then(|stopped| stopped.problem.as_ref());
        Some(Finding {
            check: format!("migrations/{check}"),
            severity,
            subject: id.to_owned(),
            message,
            evidence: problem.map(|problem| problem.message.clone()).into_iter().collect(),
            fix: Some(fix),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_that_has_begun_can_be_continued() {
        let codes = |progress: &Progress| {
            [
                Error::Refused(vec![Refusal::new("not-there", "a")]),
                Error::NotFound("a server".into()),
                Error::Halted { next: "s/1#1, step 1".into(), refusals: vec![] },
                Error::Locked("x".into()),
                Error::Stopped { next: "s/1#2".into() },
            ]
            .map(|error| ExitCode::from(&progress.part_way(error)) as u8)
        };
        let progress = Progress { at: RefCell::new("s/1#2".into()), ..Progress::default() };
        assert_eq!(codes(&progress), [65, 1, 75, 69, 75]);
        progress.has_begun.set(true);
        assert_eq!(codes(&progress), [75, 75, 75, 69, 75]);
    }

    #[test]
    fn a_run_that_ends_during_code_names_the_code() {
        let progress = Progress { at: RefCell::new("s/1#2".into()), has_begun: Cell::new(true), ..Progress::default() };
        let named = |next: &str| match progress.part_way(Error::Halted { next: next.into(), refusals: vec![] }) {
            Error::Halted { next, .. } => next,
            error => error.to_string(),
        };
        assert_eq!(named("s/1#1, step 3"), "s/1#2");
        assert_eq!(named("s/1#2:begun, down, step 1"), "s/1#2:begun, down, step 1");
        // The same command would only say it once more.
        progress.fix.replace(Some("Look at the data".into()));
        let error = progress.part_way(Error::NotFound("a server".into()));
        assert!(error.to_string().ends_with("Look at the data"), "{error}");
    }

    #[test]
    fn a_stranger_is_whole_or_there_in_part() {
        let status = |id: &str, is_applied: bool, stopped: bool| -> MigrationStatus {
            let step = json!({"migration": id, "direction": "up", "step": 1, "unsettled": true, "problem": null});
            serde_json::from_value(json!({
                "id": id,
                "state": "file-missing",
                "applied_at": is_applied.then_some("2026-01-01T00:00:00Z"),
                "by_word": false,
                "stopped": stopped.then_some(step),
            }))
            .unwrap()
        };
        let chain = Chain::read(Vec::new()).unwrap();
        let migrations = vec![
            status("s/1", true, false),
            status("s/2", true, true),
            status("s/3#1", true, false),
            status("s/4#1", true, false),
            status("s/4", true, false),
        ];
        let empty =
            json!({"format": 1, "cluster": null, "database": "d", "migrations": [], "holder": null, "unchecked": []});
        let status = Status { migrations, ..serde_json::from_value(empty).unwrap() };
        let sight = Sight { status, order: Order::default() };
        let strangers = sight.strangers(&chain);
        let found: Vec<_> = strangers.iter().map(|one| (one.id, one.state())).collect();
        let (whole, partly) = (State::FileMissing, State::Partly);
        assert_eq!(found, [("s/1", whole), ("s/2", partly), ("s/3", partly), ("s/4", whole)]);
        let checks: Vec<_> = strangers.iter().filter_map(|one| Some(one.finding()?.check)).collect();
        let [missing, half] = ["migrations/file-missing", "migrations/half-way"];
        assert_eq!(checks, [missing, half, half, missing]);
    }

    #[test]
    fn what_an_answer_means_depends_on_the_way() {
        let fix = |direction| half_way("s/1#2", "fill", direction).fix.unwrap();
        assert!(fix(Direction::Up).contains("done all of its work, say `kh migrate settle s/1#2 --done`"));
        assert!(fix(Direction::Down).contains("taken back everything, say `kh migrate settle s/1#2 --not-run`"));
    }
}
