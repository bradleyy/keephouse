//! The engine: plan, apply, and settle by hand.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use keephouse_core::lease::LEASE_TTL;
use keephouse_core::plan::StopFlag;
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{Error, ExitCode, Refusal, Result};
use keephouse_sql::split;

use tokio::time::Instant;

use crate::action::{Action, Name, Reach, Rewrites, Thing};
use crate::cluster::{Cluster, Target, no_answer};
use crate::files::{Direction, Migration, Set, Step};
use crate::history::{Attempt, CATCH_UP, History, Outstanding, OutstandingNote, Past};
use crate::ledger::{Ledger, NodesLock, Record, Session, StepId};
use crate::planning::{Request, Selection, select};
use crate::preflight::preflight;
use crate::report::{Event, FORMAT, How, Plan, PlannedMigration, PlannedStep, Problem, Undo};
use crate::route::{Route, Shape, label, route};
use crate::run::{Halt, Run, is_at_rest, probe_says_no, read, shape, text};
use crate::{cost, rebuild};

/// Receives the events of a run, in order.
pub type Listener = Arc<dyn Fn(&Event) + Send + Sync>;

#[derive(Debug, Clone)]
pub struct Options {
    /// Shown to whoever finds the lock taken. The machine and what runs there, never a person.
    pub place: String,
    /// A run that shows no sign of life for this long is taken to be dead.
    pub lease: Duration,
    /// How long to wait for another run that is alive.
    pub wait_for_lock: Duration,
    /// How long a host may be silent, or a mutation may fail, before the run gives up.
    pub patience: Duration,
    /// Hosts that are down for longer, by their names in the cluster. They miss the migration and
    /// have to be brought up to date later.
    pub leave_behind: Vec<String>,
    /// Ends a run between two looks at the servers. Running it again continues.
    pub stop: StopFlag,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            place: format!("process {}", std::process::id()),
            lease: LEASE_TTL,
            wait_for_lock: Duration::from_secs(600),
            patience: Duration::from_secs(60),
            leave_behind: Vec::new(),
            stop: StopFlag::default(),
        }
    }
}

/// What a person found out about a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ruling {
    /// Every host has its effect.
    Done,
    /// No host has any of it.
    NotRun,
}

pub struct Engine {
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) options: Options,
    pub(crate) listener: Listener,
}

/// The lock, held by [`Engine::hold`].
pub struct Held {
    engine: Engine,
    session: Session,
}

impl Held {
    /// Keep the lock alive during `work`, in which [`Self::apply`] may be called.
    ///
    /// # Errors
    /// As soon as the lock can no longer be trusted, and the work is dropped then: [`Error::Locked`] when somebody else
    /// has it, and otherwise an error that says since when no server answers. An [`Event::Failed`] tells the step that a
    /// dropped [`Self::apply`] was at.
    pub async fn during<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let result: Result<T, Halt> = self.session.while_held(async { Ok(work.await?) }).await;
        result.map_err(|halt| match halt {
            Halt::Error(error) => error,
            lost @ Halt::Step(_) => self.engine.fail(lost),
        })
    }

    /// Like [`Engine::apply`], under the lock that is held already.
    ///
    /// # Errors
    /// The first thing that went wrong.
    pub async fn apply(&self, set: &Set, request: &Request, shown: Option<&Plan>) -> Result<Vec<String>> {
        let mut finished = Vec::new();
        let result = self.engine.run_in(&self.session, set, request, shown, &mut finished).await;
        self.engine.close(result, finished)
    }

    /// Give the lock back. Dropping it instead leaves it until it expires.
    pub async fn release<T>(&self, result: &Result<T>) {
        let result = result.as_ref().map(|_| ()).map_err(ToString::to_string);
        self.engine.unlock(&self.session, &result).await;
    }
}

impl Engine {
    /// Connect and find out which servers there are.
    ///
    /// # Errors
    /// When no server answers, or the target does not make sense.
    pub async fn connect(target: Target, options: Options, listener: Listener) -> Result<Self> {
        if options.lease < Duration::from_secs(1) {
            return Err(Error::Config("the lease has to last a second or more".into()));
        }
        let cluster = Arc::new(Cluster::connect(target, &options.leave_behind).await?);
        Ok(Self { cluster, options, listener })
    }

    #[must_use]
    pub fn cluster(&self) -> &Cluster {
        &self.cluster
    }

    /// Look at the servers and say what a run would do. Changes nothing.
    ///
    /// # Errors
    /// When the servers cannot be asked. What forbids the run is in [`Plan::refusals`] instead.
    pub async fn plan(&self, set: &Set, request: &Request) -> Result<Plan> {
        let history = Ledger::new(self.cluster.clone()).read().await?;
        self.plan_with(set, request, &history, true).await
    }

    /// With `search`, the rows are searched for values that do not fit a new type. That takes a while, so
    /// it is not for a run that has the lock.
    async fn plan_with(&self, set: &Set, request: &Request, history: &History, search: bool) -> Result<Plan> {
        let direction = request.goal.direction();
        let Selection { migrations, mut refusals, waits, mut warnings } = select(set, history, request)?;
        warnings.extend(history.outstanding.iter().map(|o| format!("{}: {}", o.host, missed(o))));
        let mut plan = Plan {
            format: FORMAT,
            cluster: self.cluster.name.clone(),
            database: self.cluster.database.clone(),
            hosts: self.cluster.hosts.iter().map(label).collect(),
            direction,
            migrations: Vec::new(),
            refusals: Vec::new(),
            waits,
            warnings,
        };
        if !migrations.is_empty() {
            refusals.extend(self.cluster.obstacles().await?);
        }
        let mut touched = Touched::default();
        let nothing = Past::default();
        for migration in migrations {
            let past = history.migrations.get(&migration.id).unwrap_or(&nothing);
            let mut steps = Vec::new();
            for (index, step) in migration.steps(direction).iter().enumerate() {
                let id = StepId { migration: migration.id.clone(), direction, step: index + 1, part: None };
                let attempt = past.open.get(&id);
                if matches!(attempt, Some(Attempt::Done { .. })) {
                    continue;
                }
                let unsettled = matches!(attempt, Some(Attempt::Open { .. }));
                // With hosts missing there is one reason to refuse, not one for each step.
                let has_begun = past.notes.contains_key(&id.step);
                let look = refusals.is_empty().then_some(Looking { search, unsettled, has_begun });
                let planned = self.plan_step(migration, &id, step, look, &mut touched).await?;
                let planned = (PlannedStep { unsettled, ..planned.0 }, planned.1);
                let place = |r: Refusal| Refusal {
                    reason: format!("{}, line {}: {}", migration.file.display(), step.line, r.reason),
                    ..r
                };
                plan.refusals.extend(planned.1.into_iter().map(place));
                steps.push(planned.0);
            }
            let (id, file) = (migration.id.clone(), migration.file.clone());
            plan.migrations.push(PlannedMigration { id, file, resumes: !past.open.is_empty(), steps });
        }
        refusals.append(&mut plan.refusals);
        plan.refusals = refusals;
        Ok(plan)
    }

    async fn plan_step(
        &self,
        migration: &Migration,
        id: &StepId,
        step: &Step,
        look: Option<Looking>,
        touched: &mut Touched,
    ) -> Result<(PlannedStep, Vec<Refusal>)> {
        let action = step.action.clone().within(&self.cluster.database);
        let mut refusals = Vec::new();
        let mut planned = PlannedStep {
            step: id.step,
            line: step.line,
            title: step.title.clone(),
            fingerprint: step.fingerprint.clone(),
            route: None,
            rewrites: step.rewrites,
            undo: match id.direction {
                _ if step.destroys => Undo::Never,
                Direction::Down => Undo::ApplyAgain,
                Direction::Up if migration.down.is_empty() => Undo::ByHand,
                Direction::Up => Undo::Down,
            },
            destroys: step.destroys,
            unsettled: false,
            cost: None,
            notes: Vec::new(),
        };
        let Some(Looking { search, unsettled, has_begun }) = look else { return Ok((planned, refusals)) };
        refusals.extend(self.syntax(step).await?);
        let facts = read(&self.cluster, &action, None).await;
        let live = facts.iter().flatten().next();
        // With one server there is no choice, whatever earlier steps do.
        let shape = if self.cluster.hosts.len() == 1 {
            Some(Shape::default())
        } else {
            touched.shape(&action, shape(&self.cluster, step, &action, live).await)
        };
        if let Some(shape) = shape {
            match route(&action, shape, &self.cluster.hosts) {
                Ok(route) => {
                    let on_cluster = (route == Route::Queue).then_some(self.cluster.name.as_deref()).flatten();
                    if let Err(problem) = text(&step.sql, &action, "x", on_cluster) {
                        refusals.push(problem.into());
                    }
                    planned.route = Some(route);
                }
                Err(refusal) => refusals.push(refusal),
            }
        }
        if let Action::Rebuild { table } = &action {
            refusals.extend(
                rebuild::plan(&self.cluster, step, table, has_begun, |name| touched.0.contains_key(name)).await?,
            );
        } else if !unsettled && !touched.any(&action) {
            // What an earlier step of this plan works on will look different by then.
            refusals.extend(preflight(&action, &self.cluster.hosts, &facts).err().unwrap_or_default());
            // Before anything ran. Earlier steps may bring what the probe asks for.
            if let Some(probe) = step.probe.as_ref().filter(|_| touched.0.is_empty()) {
                refusals.extend(probe_says_no(&self.cluster, probe).await.err());
            }
        }
        let takes_view = matches!(action, Action::Drop { .. } | Action::Replace { .. });
        if takes_view && facts.iter().flatten().any(|f| f.has_inner) {
            planned.notes.push("The rows of this view are in a table of its own, which goes with it".into());
            planned.destroys = true;
        }
        let new_type = matches!(&action, Action::Alter { .. }) && step.rewrites == Rewrites::Columns;
        if new_type && touched.any(&action) {
            planned.notes.push(
                "A step before this one changes the table, so nobody looked whether its values fit the new type".into(),
            );
        }
        if !touched.any(&action) && !search {
            planned.cost = cost::estimate(&self.cluster, step).await;
        } else if !touched.any(&action)
            && let Some(estimate) = cost::examine(&self.cluster, step, true, |view| touched.has(view)).await
        {
            planned.destroys |=
                estimate.loses_values || estimate.refusals.iter().any(|refusal| refusal.rule == "values-do-not-fit");
            planned.cost = Some(estimate.cost);
            planned.rewrites = estimate.rewrites.unwrap_or(planned.rewrites);
            planned.notes.extend(estimate.notes);
            if !unsettled {
                refusals.extend(estimate.refusals);
            }
        }
        if planned.destroys {
            planned.undo = Undo::Never;
        }
        let several = self.cluster.hosts.len() > 1;
        if let Action::Create { engine: Some(engine), name, .. } = &action
            && several
            && engine.ends_with("MergeTree")
            && !engine.starts_with("Replicated")
        {
            planned.notes.push(format!("{name} does not replicate: each host will have a table and rows of its own"));
        }
        if shape.is_some_and(|s| s.in_replicated_database)
            && planned.route == Some(Route::Once)
            && matches!(action, Action::Mutate { .. } | Action::Run { reach: Reach::Table, .. })
            && self.cluster.hosts.iter().any(|h| h.shard > 1)
            && !step.idempotent
        {
            let note = "The database hands this to its shards, and might do so twice if a host dies at that moment";
            planned.notes.push(note.into());
        }
        if matches!(action, Action::Insert { .. } | Action::Run { .. }) && step.probe.is_none() {
            planned.notes.push("Its effect cannot be seen, so the server's word is all there is".into());
        }
        touched.add(&action, shape);
        Ok((planned, refusals))
    }

    /// Let a server read the statement without running it.
    async fn syntax(&self, step: &Step) -> Result<Option<Refusal>> {
        const EXPLAIN: &str = "EXPLAIN AST ";
        let statements = split(&step.sql).map_err(|e| Error::Other(e.to_string().into()))?;
        if statements.iter().any(|s| s.inline_data.is_some()) {
            return Ok(None);
        }
        match self.cluster.ask(&Query::new(format!("{EXPLAIN}{}", step.sql))).await {
            Err(Error::Sql { code: Some(62), message, .. }) => {
                let number = message.split("failed at position ").nth(1).unwrap_or_default();
                let number: String = number.chars().take_while(char::is_ascii_digit).collect();
                let place = number.parse::<usize>().unwrap_or(0).saturating_sub(EXPLAIN.len() + 1);
                let line = step.line + step.sql.bytes().take(place).filter(|b| *b == b'\n').count();
                let reason = format!("ClickHouse does not understand this statement from line {line} on");
                Ok(Some(Refusal::new("syntax", reason).with_fix("Correct it there or a little before")))
            }
            Err(error) if no_answer(&error) => Err(error),
            _ => Ok(None),
        }
    }

    /// Do what [`Self::plan`] says, and return the migrations that were applied or reverted.
    ///
    /// With `shown`, the run refuses to do more than that plan has, or something else. Events go to the listener, and
    /// the last one is [`Event::Finished`] or [`Event::Failed`].
    ///
    /// # Errors
    /// The first thing that went wrong. Nothing later has run, and running it again continues.
    pub async fn apply(&self, set: &Set, request: &Request, shown: Option<&Plan>) -> Result<Vec<String>> {
        let mut finished = Vec::new();
        let result = self.run(set, request, shown, &mut finished).await;
        self.close(result, finished)
    }

    fn close(&self, result: Result<(), Halt>, migrations: Vec<String>) -> Result<Vec<String>> {
        let halt = match result {
            Ok(()) => {
                (self.listener)(&Event::Finished { migrations: migrations.clone() });
                return Ok(migrations);
            }
            Err(halt) => halt,
        };
        Err(self.fail(halt))
    }

    /// Tell the listener, and turn it into an error.
    fn fail(&self, halt: Halt) -> Error {
        let (id, problem) = match &halt {
            Halt::Step(stopped) => (Some(stopped.0.clone()), stopped.1.clone()),
            Halt::Error(error) => (None, describe(error)),
        };
        let error = halt.into_error();
        let exit_code = ExitCode::from(&error) as u8;
        (self.listener)(&Event::Failed { id, problem, exit_code });
        error
    }

    async fn run(
        &self,
        set: &Set,
        request: &Request,
        shown: Option<&Plan>,
        finished: &mut Vec<String>,
    ) -> Result<(), Halt> {
        let first = self.plan(set, request).await?;
        refuse(&first)?;
        let direction = first.direction;
        (self.listener)(&Event::Started { format: FORMAT, direction, migrations: first.migrations.len() });
        for message in &first.warnings {
            (self.listener)(&Event::Warning { message: message.clone() });
        }
        if first.migrations.is_empty() {
            return Ok(());
        }
        let session = self.lock(Some(direction)).await?;
        let work = self.run_in(&session, set, request, Some(shown.unwrap_or(&first)), finished);
        let result = session.while_held(work).await;
        self.unlock(&session, &result).await;
        result
    }

    async fn run_in(
        &self,
        session: &Session,
        set: &Set,
        request: &Request,
        agreed: Option<&Plan>,
        finished: &mut Vec<String>,
    ) -> Result<(), Halt> {
        // Somebody else may have been faster.
        let history = session.history().await?;
        let plan = self.plan_with(set, request, &history, false).await?;
        refuse(&plan)?;
        if let Some(agreed) = agreed {
            agree(agreed, &plan)?;
        }
        self.note_left_behind(session, &history, &plan).await?;
        let run = Run { options: &self.options, listener: &self.listener, session };
        for planned in &plan.migrations {
            let Some(migration) = set.find(&planned.id) else { continue };
            let past = history.migrations.get(&planned.id).cloned().unwrap_or_default();
            run.migration(migration, plan.direction, &past).await?;
            finished.push(planned.id.clone());
        }
        Ok(())
    }

    /// Take the lock for several runs and for what the caller does between them, such as the migrations of an SQL
    /// database that take turns with these. `direction` is for whoever finds the lock taken, `None` when the work may go
    /// both ways.
    ///
    /// # Errors
    /// [`Error::Locked`] when somebody else keeps it.
    pub async fn hold(self, direction: Option<Direction>) -> Result<Held> {
        let session = self.lock(direction).await?;
        Ok(Held { engine: self, session })
    }

    /// Run one migration of a plan that was agreed to, while somebody else keeps the lock alive.
    pub(crate) async fn run_one(
        &self,
        session: &Session,
        set: &Set,
        id: &str,
        request: &Request,
        shown: &Plan,
    ) -> Result<()> {
        // Whoever had the lock before may have done it.
        let mut history = session.history().await?;
        let plan = self.plan_with(set, request, &history, false).await?;
        let Some(planned) = plan.migrations.iter().find(|m| m.id == id) else { return Ok(()) };
        refuse(&plan)?;
        agree(shown, &plan)?;
        only(id, &plan)?;
        self.note_left_behind(session, &history, &plan).await?;
        let migration = set.find(id).ok_or_else(|| Error::NotFound(format!("the migration {id}")))?;
        let past = history.migrations.remove(&planned.id).unwrap_or_default();
        let run = Run { options: &self.options, listener: &self.listener, session };
        run.migration(migration, plan.direction, &past).await.map_err(Halt::into_error)
    }

    /// Write down who misses what comes now, where `kh migrate repair` finds it and later strikes it out.
    async fn note_left_behind(&self, session: &Session, history: &History, plan: &Plan) -> Result<()> {
        let mut outstanding = history.outstanding.clone();
        for host in self.cluster.hosts.iter().filter(|h| h.left_behind).map(label) {
            if !outstanding.iter().any(|o| o.host == host) {
                let reason = "it was left behind on request".into();
                outstanding.push(Outstanding { host, reason, since: Timestamp::now() });
            }
        }
        let Some(first) = plan.migrations.first().filter(|_| outstanding != history.outstanding) else {
            return Ok(());
        };
        let id =
            StepId { migration: first.id.clone(), direction: Direction::Up, step: 0, part: Some(CATCH_UP.to_owned()) };
        let note = serde_json::to_value(OutstandingNote { outstanding }).map_err(|e| Error::Other(Box::new(e)))?;
        session.record(&Record::Progress { id, note }).await.map(|_| ())
    }

    /// Take the lock, and give way to an operation on the nodes.
    pub(crate) async fn lock(&self, direction: Option<Direction>) -> Result<Session> {
        let options = &self.options;
        let waiting = |holder: &str| (self.listener)(&Event::WaitingForLock { holder: holder.to_owned() });
        let (cluster, patience, place) = (self.cluster.clone(), options.wait_for_lock, &options.place);
        let mut session = Session::acquire(cluster, options.lease, patience, place, direction, waiting).await?;
        let given_way = session.pass(|| self.give_way()).await;
        if given_way.is_err() {
            self.unlock(&session, &given_way).await;
        }
        given_way.map(|()| session)
    }

    /// Release the lock, unless it is lost. The result of the run matters more than that of this.
    pub(crate) async fn unlock<T, E: std::fmt::Debug>(&self, session: &Session, result: &Result<T, E>) {
        // Without servers this could go on for as long as the lock lasts.
        let patience = session.ttl() / 3;
        let released = tokio::time::timeout(patience, session.release()).await.unwrap_or_else(|_| {
            Err(Error::Timeout { what: "a server to give the lock back to".into(), after: patience })
        });
        if let Err(error) = released
            && result.is_ok()
        {
            let seconds = session.ttl().as_secs();
            let message = format!("the lock could not be released and will expire in {seconds}s: {}", brief(error));
            (self.listener)(&Event::Warning { message });
        }
    }

    /// Returns what is left of an operation that died.
    ///
    /// # Errors
    /// [`Error::Locked`] while somebody restarts, replaces or removes nodes.
    async fn give_way(&self) -> Result<Vec<NodesLock>> {
        let first = NodesLock::read(&self.cluster).await?;
        if first.is_empty() {
            return Ok(first);
        }
        let who = NodesLock::holder(&first);
        (self.listener)(&Event::WaitingForLock { holder: who.clone() });
        let start = Instant::now();
        while start.elapsed() < LEASE_TTL {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let now = NodesLock::read(&self.cluster).await?;
            if now.is_empty() {
                return Ok(now);
            }
            if now != first {
                return Err(Error::Locked(format!("{who} is at work on the nodes")));
            }
        }
        let message = format!("{who} left its lock and shows no sign of life. Going on without waiting for it");
        (self.listener)(&Event::Warning { message });
        Ok(first)
    }

    /// Record what a person found out: about one step, or with `None` about the whole migration.
    ///
    /// A whole migration that is `Done` counts as applied without running, which also accepts a
    /// file that was changed since. One that is `NotRun` counts as never applied.
    ///
    /// # Errors
    /// When there is no such step, or a statement of it is still at work, or a host cannot be asked about
    /// that. Name a host that is gone in [`Options::leave_behind`]. Also when the tables of a rebuild contradict it.
    pub async fn settle(&self, set: &Set, id: &str, step: Option<usize>, ruling: Ruling) -> Result<()> {
        let migration = set.find(id).ok_or_else(|| Error::NotFound(format!("the migration {id}")))?;
        let session = self.lock(None).await?;
        let work = async {
            let history = session.history().await?;
            let past = history.migrations.get(id).cloned().unwrap_or_default();
            for (id, attempt) in past.open.iter().filter(|(id, _)| step.is_none_or(|step| id.step == step)) {
                is_at_rest(&self.cluster, id, attempt).await?;
            }
            let records = rulings(migration, &past, step, ruling)?;
            let run = Run { options: &self.options, listener: &self.listener, session: &session };
            rebuild::rule(&run, migration, &past, step, ruling).await?;
            for record in records {
                session.record(&record).await?;
            }
            Ok(())
        };
        let result = session.while_held(work).await;
        self.unlock(&session, &result).await;
        result
    }

    /// Forget all migrations of this database, because it was dropped. A database of the same name
    /// starts anew. For test databases.
    ///
    /// # Errors
    /// When the lock is held by a run that is alive.
    pub async fn forget(&self) -> Result<()> {
        let session = self.lock(None).await?;
        let result = session.record(&Record::Forgotten).await.map(|_| ());
        self.unlock(&session, &result).await;
        result
    }
}

/// The records that say what a person ruled.
fn rulings(migration: &Migration, past: &Past, step: Option<usize>, ruling: Ruling) -> Result<Vec<Record>> {
    let Some(number) = step else {
        let name = migration.id.clone();
        return Ok(vec![match ruling {
            Ruling::Done => Record::Applied {
                migration: name,
                fingerprints: migration.up.iter().map(|s| s.fingerprint.clone()).collect(),
                by_word: true,
            },
            Ruling::NotRun => Record::Reverted { migration: name },
        }]);
    };
    let direction = past.half_way().unwrap_or(Direction::Up);
    let Some(step) = number.checked_sub(1).and_then(|n| migration.steps(direction).get(n)) else {
        let (count, way) = (migration.steps(direction).len(), direction.as_str());
        return Err(Error::Config(format!("{} has no step {number}: it has {count} on the way {way}", migration.id)));
    };
    let id = StepId { migration: migration.id.clone(), direction, step: number, part: None };
    let ids = past.open.keys().filter(|open| open.step == number).cloned();
    let ids: BTreeSet<StepId> = ids.chain([id]).collect();
    Ok(ids
        .into_iter()
        .map(|id| match ruling {
            Ruling::Done => {
                Record::Done { id, fingerprint: step.fingerprint.clone(), how: How::Person, unchecked: Vec::new() }
            }
            Ruling::NotRun => {
                Record::Failed { id, problem: Problem::new("settled", "somebody said that it did not run") }
            }
        })
        .collect())
}

/// How to look at a step.
#[derive(Clone, Copy)]
struct Looking {
    search: bool,
    /// An earlier run sent it and did not see its end.
    unsettled: bool,
    /// An earlier run left notes about it.
    has_begun: bool,
}

/// What a person has to know about a host that is not up to date.
pub(crate) fn missed(host: &Outstanding) -> String {
    let since = host.since.strftime("%Y-%m-%d %H:%M UTC");
    format!("not up to date since {since}, because {}. `kh migrate repair` compares and repairs it", host.reason)
}

/// Make sure that nothing else has to run before this migration.
pub(crate) fn only(id: &str, plan: &Plan) -> Result<()> {
    let Some(other) = plan.migrations.iter().find(|m| m.id != id) else { return Ok(()) };
    let reason = format!("{} has to run before {id}, and it was not in the plan or did not run", other.id);
    Err(Refusal::new("plan-changed", reason).with_fix("Make a new plan").into())
}

/// Make sure that a run does no more than what was agreed to.
fn agree(shown: &Plan, now: &Plan) -> Result<()> {
    let changed = |reason: String| {
        Err(Refusal::new("plan-changed", reason).with_fix("Look at the new plan, and agree to that one").into())
    };
    if (shown.direction, &shown.database) != (now.direction, &now.database) {
        return changed("the plan that was agreed to is for another database or direction".into());
    }
    for migration in &now.migrations {
        let Some(agreed) = shown.migrations.iter().find(|m| m.id == migration.id) else {
            return changed(format!("{} was not in the plan that was agreed to", migration.id));
        };
        // Steps that another run has done meanwhile are missing now, which is fine.
        let same = |step: &&PlannedStep| {
            agreed.steps.iter().any(|a| (a.step, &a.fingerprint) == (step.step, &step.fingerprint))
        };
        if let Some(step) = migration.steps.iter().find(|step| !same(step)) {
            return changed(format!(
                "{}, line {}: this is not the statement that was agreed to",
                migration.file.display(),
                step.line
            ));
        }
    }
    Ok(())
}

fn refuse(plan: &Plan) -> Result<()> {
    if plan.refusals.is_empty() { Ok(()) } else { Err(Error::Refused(plan.refusals.clone())) }
}

/// An error in the form that events have.
pub(crate) fn describe(error: &Error) -> Problem {
    match error {
        Error::Refused(refusals) if !refusals.is_empty() => {
            let mut all = refusals.iter().cloned().map(Problem::from);
            let mut problem = all.next().unwrap_or_else(|| Problem::new("refused", error.to_string()));
            for more in all {
                problem.message = format!("{}; {}", problem.message, more.message);
            }
            problem
        }
        Error::Locked(_) => Problem::new("locked", error.to_string()),
        Error::Stopped { .. } => Problem::new("stopped", error.to_string()),
        Error::NotFound(_) | Error::Timeout { .. } | Error::NotSent { .. } | Error::Sql { code: None, .. } => {
            Problem::new("no-connection", brief(error))
        }
        Error::Sql { code, .. } => Problem { clickhouse_code: *code, ..Problem::new("clickhouse", brief(error)) },
        // Its text is that of refusals, which are our own words.
        Error::Halted { .. } => Problem::new("error", error.to_string()),
        _ => Problem::new("error", brief(error)),
    }
}

/// The objects that earlier steps of a plan change, and whether they will replicate if that is known.
#[derive(Default)]
struct Touched(BTreeMap<Name, Option<bool>>);

impl Touched {
    fn names(action: &Action) -> Vec<&Name> {
        match action {
            Action::Rename { from, to, .. } => vec![from, to],
            Action::Exchange { first, second } => vec![first, second],
            _ => action.object().into_iter().collect(),
        }
    }

    fn any(&self, action: &Action) -> bool {
        Self::names(action).iter().any(|name| self.0.contains_key(name) || self.0.contains_key(&database(name)))
    }

    /// By the name as people read it.
    fn has(&self, name: &str) -> bool {
        self.0.keys().any(|known| known.to_string() == name)
    }

    /// `None` when it depends on a step before.
    fn shape(&self, action: &Action, live: Shape) -> Option<Shape> {
        let Some(name) = action.object() else { return Some(live) };
        if self.0.contains_key(&database(name)) {
            return None;
        }
        match self.0.get(name) {
            None => Some(live),
            Some(replicated) => Some(Shape { replicated: (*replicated)?, ..live }),
        }
    }

    fn add(&mut self, action: &Action, shape: Option<Shape>) {
        let replicated = match action {
            Action::Create { thing: Thing::Table, engine, .. } => engine.as_ref().map(|e| e.starts_with("Replicated")),
            Action::Rename { .. } | Action::Exchange { .. } | Action::Replace { .. } | Action::Drop { .. } => None,
            _ => shape.map(|s| s.replicated),
        };
        for name in Self::names(action) {
            self.0.insert(name.clone(), replicated);
        }
    }
}

/// The name under which a database itself is touched.
fn database(name: &Name) -> Name {
    Name { database: None, name: name.database.clone().unwrap_or_default() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(step: usize, fingerprint: &str) -> PlannedStep {
        PlannedStep {
            step,
            line: step,
            title: "t".into(),
            fingerprint: fingerprint.into(),
            route: None,
            rewrites: Rewrites::Nothing,
            undo: Undo::ByHand,
            destroys: false,
            unsettled: false,
            cost: None,
            notes: vec![],
        }
    }

    fn plan(direction: Direction, migrations: &[(&str, &[(usize, &str)])]) -> Plan {
        let planned = |(id, steps): &(&str, &[(usize, &str)])| PlannedMigration {
            id: (*id).into(),
            file: "f.sql".into(),
            resumes: false,
            steps: steps.iter().map(|(n, print)| step(*n, print)).collect(),
        };
        Plan {
            format: FORMAT,
            cluster: None,
            database: "d".into(),
            hosts: vec![],
            direction,
            migrations: migrations.iter().map(planned).collect(),
            refusals: vec![],
            waits: vec![],
            warnings: vec![],
        }
    }

    #[test]
    fn a_run_does_what_was_agreed_to_and_no_more() {
        let up = |migrations: &[(&str, &[(usize, &str)])]| plan(Direction::Up, migrations);
        let shown = up(&[("1_a", &[(1, "x"), (2, "y")]), ("2_b", &[(1, "z")])]);
        for (now, agreed) in [
            (shown.clone(), true),
            // Another run did some of it meanwhile.
            (up(&[("1_a", &[(2, "y")]), ("2_b", &[(1, "z")])]), true),
            (up(&[("2_b", &[(1, "z")])]), true),
            (up(&[]), true),
            // The file changed, or there is a new one.
            (up(&[("2_b", &[(1, "z"), (2, "drop")])]), false),
            (up(&[("2_b", &[(1, "other")])]), false),
            (up(&[("1_a", &[(1, "y"), (2, "x")])]), false),
            (up(&[("3_c", &[(1, "z")])]), false),
            (plan(Direction::Down, &[("2_b", &[(1, "z")])]), false),
            (Plan { database: "other".into(), ..shown.clone() }, false),
        ] {
            let result = agree(&shown, &now);
            assert_eq!(result.is_ok(), agreed, "{now:?}: {result:?}");
        }
        // A plan from before steps had a fingerprint says too little.
        assert!(agree(&up(&[("2_b", &[(1, "")])]), &up(&[("2_b", &[(1, "z")])])).is_err());
    }
}
