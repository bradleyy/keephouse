//! Carries out one statement so that a crash at any point does no harm.
//!
//! What is about to happen is recorded first, on two hosts. Then the statement is sent once, and
//! from then on only the live state counts: the server's reply is a hint. A later run that finds
//! such a record without an end looks at the live state in the same way before it does anything.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::sql::{Query, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal, Result};
use keephouse_sql::split;
use serde_json::Value;
use tokio::time::Instant;

use crate::action::{Action, Name, Reach, Thing, is_access, tagged};
use crate::cluster::{Cluster, Host, Task, never_left, no_answer, unseen};
use crate::engine::{Listener, Options, describe};
use crate::facts::{self, Before, Facts, Trace, server_problem};
use crate::files::{Direction, Migration, Step};
use crate::history::{Attempt, Past};
use crate::judge::{Case, Reply, Verdict};
use crate::ledger::{Intent, Lost, Record, Session, StepId};
use crate::preflight::preflight;
use crate::reads::{self, CatchingUp, Sources};
use crate::rebuild;
use crate::report::{Event, How, Problem};
use crate::route::{Route, Shape, label, route};

/// Why a run ended early.
#[derive(Debug)]
pub(crate) enum Halt {
    /// At this step, and the ledger says so.
    Step(Box<(StepId, Problem)>),
    Error(Error),
}

impl From<Error> for Halt {
    fn from(error: Error) -> Self {
        Self::Error(error)
    }
}

impl From<Lost> for Halt {
    fn from(lost: Lost) -> Self {
        match lost {
            Lost::Taken(error) => Self::Error(error),
            Lost::Silent { at, why } => {
                let what = format!("a server to renew the lock with ({why})");
                match at {
                    Some(id) => Self::Error(Error::NotFound(what)).during(&id),
                    None => Self::Error(Error::NotFound(what)),
                }
            }
        }
    }
}

impl From<Lost> for Error {
    fn from(lost: Lost) -> Self {
        Halt::from(lost).into_error()
    }
}

impl Halt {
    pub fn into_error(self) -> Error {
        match self {
            Self::Step(stopped) => {
                let (id, problem) = *stopped;
                Error::Halted { next: id.to_string(), refusals: vec![problem.into()] }
            }
            Self::Error(error) => error,
        }
    }

    /// Once a step has begun, a lost connection is something that running the same command again gets over.
    fn during(self, id: &StepId) -> Self {
        match self {
            Self::Error(error) if !matches!(error, Error::Locked(_) | Error::Stopped { .. } | Error::Halted { .. }) => {
                let mut problem = describe(&error);
                if no_answer(&error) || matches!(error, Error::NotFound(_)) {
                    problem.fix = Some("Run the same command again when that is over".into());
                }
                Self::at(id, problem)
            }
            other => other,
        }
    }

    fn at(id: &StepId, problem: Problem) -> Self {
        Self::Step(Box::new((id.clone(), problem)))
    }
}

/// How long a statement may take that does its work before it returns.
const LONG: Duration = Duration::from_secs(24 * 3600);
/// And one that only leaves a note for the servers to work on.
const SHORT: Duration = Duration::from_secs(600);

/// How often a statement is sent when each time the connection breaks and nothing happens.
const TRIES: usize = 3;

pub(crate) struct Run<'a> {
    pub options: &'a Options,
    pub listener: &'a Listener,
    pub session: &'a Session,
}

/// What a run does with every statement, whatever the profile of its user says.
const SETTINGS: [(&str, &str); 14] = [
    ("alter_sync", "0"),
    ("mutations_sync", "0"),
    ("lightweight_deletes_sync", "0"),
    // Leaves a mutation that can be found, whatever the server's default is.
    ("lightweight_delete_mode", "alter_update"),
    ("distributed_ddl_task_timeout", "0"),
    ("async_insert", "0"),
    // Otherwise a Distributed table sends the rows later in files, and all files of one INSERT have its
    // token: the shards take the first and drop the rest as repetitions.
    ("distributed_foreground_insert", "1"),
    // With these, a replicated table drops what it got from the same statement before.
    ("insert_deduplicate", "1"),
    ("deduplicate_insert", "enable"),
    // The profile of the user may turn them on, and then replicas that lag take part in the reading. A statement that asks
    // for them itself waits for all replicas.
    ("enable_parallel_replicas", "0"),
    // After a crash, what is not in the query log counts as never sent.
    ("log_queries", "1"),
    ("log_queries_min_type", "QUERY_START"),
    ("log_queries_min_query_duration_ms", "0"),
    ("log_queries_probability", "1"),
];

/// A statement on its way.
struct Sent<'a> {
    id: &'a StepId,
    step: &'a Step,
    intent: &'a Intent,
    tag: String,
    /// By the server's clock, in milliseconds since 1970.
    since: i64,
}

/// What came back when it was sent.
struct Answer {
    /// By host.
    replies: Vec<Reply>,
    /// The connection broke, or an earlier run sent it. It may still arrive before this moment. Then
    /// whoever sent it has been silent for a lease, which counts as dead for the lock as well.
    arrives_until: Option<Instant>,
    /// An earlier run sent it.
    resumed: bool,
}

impl Run<'_> {
    fn emit(&self, event: &Event) {
        (self.listener)(event);
    }

    fn cluster(&self) -> &Arc<Cluster> {
        self.session.cluster()
    }

    /// Everything of one migration that is not done yet.
    pub async fn migration(&self, migration: &Migration, direction: Direction, past: &Past) -> Result<(), Halt> {
        self.emit(&Event::MigrationStarted { migration: migration.id.clone(), resumes: !past.open.is_empty() });
        for (index, step) in migration.steps(direction).iter().enumerate() {
            let id = StepId { migration: migration.id.clone(), direction, step: index + 1, part: None };
            let attempt = past.open.get(&id);
            if matches!(attempt, Some(Attempt::Done { .. })) {
                continue;
            }
            if self.options.stop.is_stopped() {
                return Err(Error::Stopped { next: id.to_string() }.into());
            }
            self.session.is_at(&id);
            self.emit(&Event::StepStarted { id: id.clone(), title: step.title.clone() });
            let ended = if let Action::Rebuild { table } = &step.action {
                self.rebuild(&id, step, table, past).await
            } else {
                self.statement(&id, step, attempt).await
            };
            ended.map_err(|halt| halt.during(&id))?;
        }
        let id = migration.id.clone();
        let record = match direction {
            Direction::Up => Record::Applied {
                migration: id.clone(),
                fingerprints: migration.up.iter().map(|s| s.fingerprint.clone()).collect(),
                by_word: false,
            },
            Direction::Down => Record::Reverted { migration: id.clone() },
        };
        // Everything ran, and the same command writes this down.
        let steps = migration.steps(direction).len();
        let last = StepId { migration: id.clone(), direction, step: steps, part: None };
        self.session.record(&record).await.map_err(|error| Halt::from(error).during(&last))?;
        self.emit(&Event::MigrationFinished { migration: id });
        Ok(())
    }

    async fn rebuild(&self, id: &StepId, step: &Step, table: &Name, past: &Past) -> Result<(), Halt> {
        let mut table = table.clone();
        table.database.get_or_insert_with(|| self.cluster().database.clone());
        rebuild::run(&StepCx { run: self, id, step, table, past }).await?;
        self.done(id, &step.fingerprint, How::Seen, self.left_behind()).await
    }

    fn left_behind(&self) -> Vec<String> {
        self.cluster().hosts.iter().filter(|h| h.left_behind).map(label).collect()
    }

    /// One statement, from wherever the last run left it.
    pub async fn statement(&self, id: &StepId, step: &Step, attempt: Option<&Attempt>) -> Result<(), Halt> {
        if let Some(Attempt::Open { seq, epoch, at, ended, intent, .. }) = attempt {
            let sent = Sent { id, step, intent, tag: tag(self.cluster(), id, *epoch, *seq), since: *at };
            let left = self.options.lease.saturating_sub(self.session.since(*ended));
            let answer =
                Answer { replies: self.no_replies(), arrives_until: Some(Instant::now() + left), resumed: true };
            let same = intent.fingerprint == step.fingerprint;
            let changed = |what: &str| {
                Problem::new("changed-step", format!("{what}, and the file says something else now"))
                    .with_fix("Restore the step as it was, or settle it with `kh migrate settle`")
            };
            match self.settle(&sent, &answer).await? {
                Verdict::Done { how, unchecked } => {
                    self.done(id, &intent.fingerprint, how, unchecked).await?;
                    return if same { Ok(()) } else { Err(Halt::at(id, changed("the statement took effect"))) };
                }
                Verdict::Partly { lacking, .. } if same => return self.carry(&sent, Some(lacking)).await,
                Verdict::Partly { .. } => {
                    return Err(self.block(id, changed("the statement took effect on some hosts")).await);
                }
                Verdict::Failing(problem) | Verdict::Unclear(problem) => return Err(self.block(id, problem).await),
                Verdict::NotRun(_) | Verdict::Wait { .. } | Verdict::Trace => {}
            }
        }

        let action = step.action.clone().within(&self.cluster().database);
        let facts = self.facts(&action, None).await;
        let hosts = &self.cluster().hosts;
        let already = match preflight(&action, hosts, &facts) {
            Ok(already) => already,
            Err(refusals) => return Err(self.fail(id, one(refusals)).await),
        };
        if already {
            return self.done(id, &step.fingerprint, How::Already, self.left_behind()).await;
        }
        if let Some(probe) = &step.probe
            && let Err(refusal) = probe_says_no(self.cluster(), probe).await
        {
            return Err(self.fail(id, refusal.into()).await);
        }
        let shape = shape(self.cluster(), step, &action, facts.iter().flatten().next()).await;
        let route = match route(&action, shape, hosts) {
            Ok(route) => route,
            Err(refusal) => return Err(self.fail(id, refusal.into()).await),
        };
        let before: Vec<Before> = hosts
            .iter()
            .zip(&facts)
            .filter_map(|(host, facts)| Some(facts.as_ref().ok()?.before(&label(host))))
            .collect();
        let intent = Intent {
            fingerprint: step.fingerprint.clone(),
            title: step.title.clone(),
            idempotent: step.idempotent,
            action,
            route,
            before,
        };
        let record = Record::Intent { id: id.clone(), intent: intent.clone() };
        let (seq, since) = self.session.record(&record).await?;
        let sent = Sent { id, step, intent: &intent, tag: tag(self.cluster(), id, self.session.epoch, seq), since };
        self.carry(&sent, None).await
    }

    /// Send the statement until every host has it.
    async fn carry(&self, sent: &Sent<'_>, mut only: Option<Vec<usize>>) -> Result<(), Halt> {
        let id = sent.id;
        let mut lost = String::new();
        for _ in 0..TRIES {
            let targets = match only.as_deref().map(|lacking| self.may_complete(sent, lacking)) {
                None => None,
                Some(Ok(targets)) => Some(targets),
                Some(Err(problem)) => return Err(self.block(id, problem).await),
            };
            if let Err(problem) = self.caught_up(sent).await? {
                return Err(self.give_up(id, only.as_deref(), problem).await);
            }
            let answer = match self.send(sent, targets.as_deref(), &mut lost).await? {
                Ok(answer) => answer,
                Err(problem) => return Err(self.give_up(id, only.as_deref(), problem).await),
            };
            match self.settle(sent, &answer).await? {
                Verdict::Done { how, unchecked } => {
                    return self.done(id, &sent.intent.fingerprint, how, unchecked).await;
                }
                Verdict::NotRun(Some(problem)) => return Err(self.fail(id, problem).await),
                Verdict::Partly { problem: Some(problem), lacking } => {
                    return Err(self.give_up(id, Some(&lacking), problem).await);
                }
                Verdict::Partly { problem: None, lacking } => only = Some(lacking),
                Verdict::Failing(problem) | Verdict::Unclear(problem) => return Err(self.block(id, problem).await),
                Verdict::NotRun(None) | Verdict::Wait { .. } | Verdict::Trace => {}
            }
        }
        let problem =
            Problem::new("no-connection", format!("the statement did not reach a server in {TRIES} tries: {lost}"));
        let problem = problem.with_fix("Check the connection and run this again");
        Err(self.give_up(id, only.as_deref(), problem).await)
    }

    /// `lacking` are the hosts without the effect, when others have it.
    async fn give_up(&self, id: &StepId, lacking: Option<&[usize]>, mut problem: Problem) -> Halt {
        let Some(lacking) = lacking else { return self.fail(id, problem).await };
        problem.message = format!("it took effect, but not on {}: {}", self.names(lacking), problem.message);
        self.block(id, problem).await
    }

    fn names(&self, hosts: &[usize]) -> String {
        hosts.iter().map(|h| label(&self.cluster().hosts[*h])).collect::<Vec<_>>().join(", ")
    }

    /// The hosts to send the statement to again, when only some have its effect.
    fn may_complete(&self, sent: &Sent<'_>, lacking: &[usize]) -> Result<Vec<usize>, Problem> {
        let hosts = &self.cluster().hosts;
        let targets = targets(hosts, &sent.intent.route, &sent.intent.action, lacking);
        targets.filter(|targets| targets.iter().all(|h| hosts[*h].direct)).ok_or_else(|| {
            let message = format!("the statement took effect on some hosts, but not on {}", self.names(lacking));
            Problem::new("hosts-differ", message)
                .with_fix("Bring those hosts up to date with `kh migrate repair`, then run this again")
        })
    }

    /// Wait until the hosts that will run a statement have all rows it reads. A replica that lags gives
    /// it fewer rows, and the server calls that a success.
    async fn caught_up(&self, sent: &Sent<'_>) -> Result<Result<(), Problem>, Halt> {
        let cluster = self.cluster();
        let action = &sent.intent.action;
        let sources = Sources::of(&sent.step.sql, action);
        if sources.is_empty() {
            return Ok(Ok(()));
        }
        // Each host runs a mutation for itself.
        let only = match (&sent.intent.route, action) {
            (Route::Once, Action::Insert { .. } | Action::Run { .. }) => cluster.next(),
            _ => None,
        };
        let start = Instant::now();
        let mut state = CatchingUp::default();
        let mut said = String::new();
        loop {
            let sights = cluster.everywhere(&reads::look()).await;
            for (host, sight) in cluster.hosts.iter().zip(&sights) {
                if let (Err(why), false) = (sight, host.left_behind) {
                    return Ok(Err(unseen(&label(host), why).into()));
                }
            }
            let sights: Vec<_> = sights.iter().map(|sight| sight.as_ref().ok()).collect();
            let Some((host, table)) = state.lacks(&sources, &cluster.database, &sights, only) else {
                return Ok(Ok(()));
            };
            let why = format!("{} has not fetched all of {table} yet, which the statement reads", self.names(&[host]));
            if start.elapsed() >= self.options.patience {
                return Ok(Err(Problem::new("replica-behind", why)
                    .with_fix("See system.replication_queue there. Run this again when the replica has caught up")));
            }
            if self.options.stop.is_stopped() {
                return Err(Error::Stopped { next: sent.id.to_string() }.into());
            }
            if why != said {
                self.emit(&Event::StepWaiting { id: sent.id.clone(), reason: why.clone() });
                said = why;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Send the statement once to each host that should get it. The inner error is a statement that
    /// cannot be sent at all.
    async fn send(
        &self,
        sent: &Sent<'_>,
        only: Option<&[usize]>,
        lost: &mut String,
    ) -> Result<Result<Answer, Problem>, Halt> {
        let cluster = self.cluster();
        let route = &sent.intent.route;
        let on_cluster = (*route == Route::Queue && only.is_none()).then_some(cluster.name.as_deref()).flatten();
        let sql = match text(&sent.step.sql, &sent.intent.action, &sent.tag, on_cluster) {
            Ok(sql) => sql,
            Err(problem) => return Ok(Err(problem)),
        };
        let returns_at_once = !matches!(sent.intent.action, Action::Insert { .. } | Action::Run { .. });
        let mut query = Query::new(sql).with_timeout(if returns_at_once { SHORT } else { LONG });
        for (name, value) in SETTINGS {
            query = query.setting(name, value);
        }
        query = query.setting("log_comment", &sent.tag);
        if matches!(sent.intent.action, Action::Insert { .. }) {
            // Otherwise the server drops rows that it had before, as after up, down and up again.
            query = query.setting("insert_deduplication_token", &sent.tag);
        }

        self.session.prove().await?;
        let mut arrives_until = None;
        let mut reply = |answer: Result<()>| match answer {
            Ok(()) => Reply::Yes,
            Err(Error::Sql { code: Some(code), message, .. }) => Reply::No(refused(code, &message)),
            Err(error) => {
                if !never_left(&error) {
                    arrives_until = Some(Instant::now() + self.options.lease);
                }
                *lost = brief(error);
                Reply::None
            }
        };
        let targets: Option<Vec<usize>> = match (only, route) {
            (Some(only), _) => Some(only.to_vec()),
            (None, Route::Hosts { hosts }) => {
                Some((0..cluster.hosts.len()).filter(|h| hosts.contains(&label(&cluster.hosts[*h]))).collect())
            }
            (None, _) => None,
        };
        let replies = if let Some(targets) = targets {
            let answers = join_all(targets.iter().map(|host| cluster.tell_host(*host, &query))).await;
            let mut replies = self.no_replies();
            for (host, answer) in targets.iter().zip(answers) {
                replies[*host] = reply(answer);
            }
            replies
        } else {
            vec![reply(cluster.tell(&query).await); cluster.hosts.len()]
        };
        Ok(Ok(Answer { replies, arrives_until, resumed: false }))
    }

    fn no_replies(&self) -> Vec<Reply> {
        vec![Reply::None; self.cluster().hosts.len()]
    }

    /// Look until it is clear what became of the statement.
    async fn settle(&self, sent: &Sent<'_>, answer: &Answer) -> Result<Verdict, Halt> {
        let intent = sent.intent;
        let mut unfinished = vec![BTreeSet::new(); self.cluster().hosts.len()];
        let start = Instant::now();
        let mut traces: Option<Vec<Trace>> = None;
        // The log was read while the statement could still arrive, so it does not say the last word.
        let mut read_early = false;
        let mut said = String::new();
        // When the current reason to give up was first seen.
        let mut doubt: Option<Instant> = None;
        let mut before: Option<Verdict> = None;
        let mut pause = Duration::from_millis(50);
        let mut entry = None;
        loop {
            // The queue first: a task that is over by now shows its effect in the facts.
            let queued = match intent.route {
                Route::Queue => self.cluster().tasks(&sent.tag, &mut entry).await,
                _ => Ok(BTreeMap::new()),
            };
            // Whoever looked before may have seen a mutation that is gone by now. The parts still show it.
            let mut facts = read_with(self.cluster(), &intent.action, Some(&sent.tag), answer.resumed).await;
            let tasks = queued.unwrap_or_else(|error| {
                // Without the queue nobody can tell, whatever the hosts show.
                facts.fill(Err(format!("the queue of ON CLUSTER cannot be read: {}", brief(error))));
                BTreeMap::new()
            });
            if let Some(probe) = &sent.step.probe {
                self.ask_probe(probe, &mut facts).await;
            }
            for (facts, trace) in facts.iter_mut().zip(traces.iter().flatten()) {
                if let Ok(facts) = facts {
                    facts.trace = Some(*trace);
                }
            }
            for (host, (facts, unfinished)) in self.cluster().hosts.iter().zip(facts.iter().zip(&mut unfinished)) {
                if let Ok(facts) = facts {
                    remember(unfinished, intent, &label(host), facts);
                }
            }
            let in_flight = answer.arrives_until.is_some_and(|until| Instant::now() < until);
            let read_too_early = traces.is_some() && read_early;
            let case = Case {
                action: &intent.action,
                route: &intent.route,
                before: &intent.before,
                harmless: intent.action.harmless() || intent.idempotent,
                tag: &sent.tag,
                hosts: &self.cluster().hosts,
                now: &facts,
                tasks: &tasks,
                replies: &answer.replies,
                in_flight: in_flight || read_too_early,
                sent_anywhere: answer.resumed || !self.cluster().is_direct(),
                unfinished: &unfinished,
            };
            let verdict = case.judge();
            tracing::debug!(step = %sent.id, ?verdict, "looked");
            let (why, giving_up) = match verdict {
                Verdict::Done { how, .. } if how != How::Unchanged => return Ok(verdict),
                Verdict::Trace => {
                    read_early = in_flight;
                    traces = Some(self.traces(sent).await);
                    continue;
                }
                Verdict::Wait { why, working: true } => {
                    doubt = None;
                    // What is not in the log now may be there at the next look.
                    traces = None;
                    (why, None)
                }
                Verdict::Wait { why, working: false } => {
                    let problem =
                        Problem::new("outcome-unknown", format!("no end after {:?}: {why}", self.options.patience))
                            .with_fix("Run this again when the hosts are well. It looks before it does anything");
                    (why, Some(Verdict::Unclear(problem)))
                }
                Verdict::Failing(problem) => (problem.message.clone(), Some(Verdict::Failing(problem))),
                // One look is not one moment: a statement may end between two of its questions.
                other => {
                    if before.as_ref() == Some(&other) {
                        return Ok(other);
                    }
                    before = Some(other);
                    // A server that was gone may be back in a moment.
                    let lost = answer.replies.contains(&Reply::None);
                    tokio::time::sleep(Duration::from_millis(if lost { 1000 } else { 100 })).await;
                    continue;
                }
            };
            before = None;
            if let Some(verdict) = giving_up
                && doubt.get_or_insert_with(Instant::now).elapsed() >= self.options.patience
            {
                return Ok(verdict);
            }
            if start.elapsed() > Duration::from_millis(500) && why != said {
                self.emit(&Event::StepWaiting { id: sent.id.clone(), reason: why.clone() });
                said = why;
            }
            if self.options.stop.is_stopped() {
                return Err(Error::Stopped { next: sent.id.to_string() }.into());
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(2));
        }
    }

    async fn facts(&self, action: &Action, tag: Option<&str>) -> Vec<Result<Facts, String>> {
        read(self.cluster(), action, tag).await
    }

    async fn ask_probe(&self, probe: &str, facts: &mut [Result<Facts, String>]) {
        let look = facts::look_at_probe(probe, self.cluster());
        for (facts, sight) in facts.iter_mut().zip(self.cluster().everywhere(&look).await) {
            if let Ok(facts) = facts {
                facts.probe = Some(sight.map(|s| facts::probed(&s)));
            }
        }
    }

    /// What the query logs say. A host that cannot say counts as unknown.
    async fn traces(&self, sent: &Sent<'_>) -> Vec<Trace> {
        let cluster = self.cluster();
        // The log is written every few seconds. Without this it may not have the statement yet.
        let flush = Query::new("SYSTEM FLUSH LOGS query_log").with_timeout(Duration::from_secs(60));
        let flushed: Vec<bool> = if cluster.is_direct() {
            let all = (0..cluster.hosts.len()).map(|host| cluster.tell_host(host, &flush));
            join_all(all).await.iter().map(Result::is_ok).collect()
        } else {
            let name = literal(cluster.name.as_deref().unwrap_or_default());
            let flush = Query::new(format!("SYSTEM FLUSH LOGS ON CLUSTER {name} query_log"))
                .setting("distributed_ddl_task_timeout", 60)
                .with_timeout(Duration::from_secs(70));
            vec![cluster.tell(&flush).await.is_ok(); cluster.hosts.len()]
        };
        let sights = cluster.everywhere(&facts::look_at_log(&sent.tag, sent.since)).await;
        let trace = |(sight, flushed): (Result<_, String>, bool)| match sight {
            Ok(sight) if flushed => facts::trace(&sight, &sent.intent.action),
            _ => Trace::Unknown,
        };
        sights.into_iter().zip(flushed).map(trace).collect()
    }

    async fn done(&self, id: &StepId, fingerprint: &str, how: How, unchecked: Vec<String>) -> Result<(), Halt> {
        let record =
            Record::Done { id: id.clone(), fingerprint: fingerprint.into(), how, unchecked: unchecked.clone() };
        self.session.record(&record).await?;
        if id.part.is_none() {
            self.emit(&Event::StepFinished { id: id.clone(), how, unchecked });
        }
        Ok(())
    }

    /// The statement changed nothing.
    async fn fail(&self, id: &StepId, problem: Problem) -> Halt {
        self.close(id, problem.clone(), Record::Failed { id: id.clone(), problem }).await
    }

    /// The statement may have changed something, or cannot end by itself.
    async fn block(&self, id: &StepId, problem: Problem) -> Halt {
        self.close(id, problem.clone(), Record::Blocked { id: id.clone(), problem }).await
    }

    async fn close(&self, id: &StepId, problem: Problem, record: Record) -> Halt {
        match self.session.record(&record).await {
            Ok(_) => Halt::at(id, problem),
            Err(error) => error.into(),
        }
    }
}

/// Who has to get a statement again so that the hosts that lack its effect have it, and nobody has it
/// twice. `None` when there is no such way.
fn targets(hosts: &[Host], route: &Route, action: &Action, lacking: &[usize]) -> Option<Vec<usize>> {
    match (route, action) {
        (Route::Hosts { hosts: told }, _) => {
            let was_told = |host: usize| told.contains(&label(&hosts[host]));
            // A replica has it from the host of its shard that was told. When that one lacks it too, the
            // statement never got there. When not, the replica is behind for another reason.
            let source = |host: usize| {
                let same_shard = |other: &usize| hosts[*other].shard == hosts[host].shard;
                lacking.iter().copied().filter(same_shard).find(|other| was_told(*other))
            };
            let targets = lacking.iter().map(|h| if was_told(*h) { Some(*h) } else { source(*h) });
            targets.collect::<Option<BTreeSet<usize>>>().map(|targets| targets.into_iter().collect())
        }
        // A table that is made again on its own may become a replica of nothing.
        (Route::Queue, Action::Create { .. } | Action::Rework { .. } | Action::Alter { every_host: false, .. })
        | (Route::Once, _) => None,
        (Route::Queue, _) => Some(lacking.to_vec()),
    }
}

/// The mark of a statement on the servers. `catchup` knows this form too.
pub(crate) fn tag(cluster: &Cluster, id: &StepId, epoch: u64, seq: u64) -> String {
    let scope: String = cluster.database.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    // The dot at the end keeps 1.2 apart from 1.23.
    format!("keephouse:{scope}:{}:{}{}:{epoch}.{seq}.", id.migration, id.direction.as_str(), id.step)
}

/// The facts about an action on every host.
pub(crate) async fn read(cluster: &Cluster, action: &Action, tag: Option<&str>) -> Vec<Result<Facts, String>> {
    read_with(cluster, action, tag, false).await
}

async fn read_with(cluster: &Cluster, action: &Action, tag: Option<&str>, parts: bool) -> Vec<Result<Facts, String>> {
    let sights = cluster.everywhere(&facts::look(action, tag, cluster, parts)).await;
    sights.into_iter().map(|sight| sight.and_then(|s| Facts::read(&s).map_err(brief))).collect()
}

/// Keep the mutations of a statement that did not end yet. Those that ended are listed for a while.
fn remember(unfinished: &mut BTreeSet<String>, intent: &Intent, host: &str, now: &Facts) {
    let command = match &intent.action {
        Action::Alter { .. } => "",
        Action::Rework { command, .. } => command.as_str(),
        _ => return,
    };
    let Some(before) = intent.before.iter().find(|b| b.host == host) else { return };
    for (id, mutation) in
        now.mutations.iter().filter(|(id, m)| !before.mutations.contains(id) && m.command.contains(command))
    {
        if mutation.done {
            unfinished.remove(id);
        } else {
            unfinished.insert(id.clone());
        }
    }
}

/// What decides the route of a step.
pub(crate) async fn shape(cluster: &Cluster, step: &Step, action: &Action, live: Option<&Facts>) -> Shape {
    let shape = live.map(Shape::of).unwrap_or_default();
    let several = cluster.hosts.len() > 1;
    let in_keeper = match action {
        Action::Create { thing: Thing::Function, .. }
        | Action::Replace { thing: Thing::Function, .. }
        | Action::Drop { thing: Thing::Function, .. } => several && cluster.shares_functions().await,
        Action::Run { reach: Reach::Host, .. } => live.is_some_and(|f| f.access_in_keeper) && is_access(&step.sql),
        _ => false,
    };
    Shape { in_keeper, ..shape }
}

/// Make sure that a probe can show something: before the statement ran, it has to say no.
pub(crate) async fn probe_says_no(cluster: &Cluster, probe: &str) -> Result<(), Refusal> {
    let look = facts::look_at_probe(probe, cluster);
    for (host, sight) in cluster.hosts.iter().zip(cluster.everywhere(&look).await).filter(|(h, _)| !h.left_behind) {
        match sight {
            Ok(sight) if facts::probed(&sight) => {
                let reason =
                    format!("the probe says yes on {} before the statement ran, so it shows nothing", label(host));
                return Err(Refusal::new("probe-already-true", reason).with_fix(
                    "Write one that is true only when every row has arrived, for example by comparing counts",
                ));
            }
            Ok(_) => {}
            Err(why) => {
                let reason = format!("the probe cannot be asked on {}: {why}", label(host));
                return Err(Refusal::new("probe-fails", reason).with_fix("Correct it, or remove it"));
            }
        }
    }
    Ok(())
}

fn refused(code: i32, message: &str) -> Problem {
    const SETTING_CONSTRAINT_VIOLATION: i32 = 452;
    let problem = server_problem(Some(code), message);
    if code == SETTING_CONSTRAINT_VIOLATION {
        return problem.with_fix(
            "The user's profile forbids a setting that keephouse needs to find its statements again. Allow it there",
        );
    }
    problem
}

/// Whether an attempt is still at work, for a person who wants to say how it ended.
///
/// # Errors
/// Also when a host does not answer, because then nobody knows.
pub(crate) async fn is_at_rest(cluster: &Cluster, id: &StepId, attempt: &Attempt) -> Result<()> {
    let Attempt::Open { seq, epoch, intent, .. } = attempt else { return Ok(()) };
    let tag = tag(cluster, id, *epoch, *seq);
    let tasks = match intent.route {
        Route::Queue => cluster.tasks(&tag, &mut None).await?,
        _ => BTreeMap::new(),
    };
    let facts = read(cluster, &intent.action, Some(&tag)).await;
    for (host, facts) in cluster.hosts.iter().zip(facts).filter(|(host, _)| !host.left_behind) {
        let name = label(host);
        let facts = facts.map_err(|why| Error::from(unseen(&name, &why)))?;
        let mut unfinished = BTreeSet::new();
        remember(&mut unfinished, intent, &name, &facts);
        unfinished.extend(
            facts.mutations.iter().filter(|(_, m)| !m.done && m.command.contains(&tag)).map(|(id, _)| id.clone()),
        );
        let what = match unfinished.first() {
            _ if facts.running => "its statement is running".to_owned(),
            _ if tasks.get(&name) == Some(&Task::Waiting) => {
                "its statement waits in the queue of ON CLUSTER".to_owned()
            }
            Some(mutation) => format!("its mutation {mutation} is not finished"),
            None => continue,
        };
        return Err(Refusal::new("still-at-work", format!("{id} is still at work on {name}: {what}"))
            .with_fix("Wait until that ends, or stop it with KILL QUERY or KILL MUTATION. Then say how it ended")
            .into());
    }
    Ok(())
}

/// The statement as it goes to the server.
pub(crate) fn text(sql: &str, action: &Action, tag: &str, on_cluster: Option<&str>) -> Result<String, Problem> {
    let unknown = |why: String| {
        Problem::new("unknown-statement", why).with_fix("Run it by hand on each host, then settle the step")
    };
    let sql = match action {
        Action::Mutate { .. } => tagged(sql, tag).ok_or_else(|| unknown("the statement has no plain WHERE".into()))?,
        _ => sql.to_owned(),
    };
    let Some(cluster) = on_cluster else { return Ok(sql) };
    let statements = split(&sql).map_err(|e| unknown(e.kind.to_string()))?;
    let [statement] = statements.as_slice() else {
        return Err(unknown("this is not one statement".into()));
    };
    statement.with_on_cluster(cluster).map_err(|e| unknown(e.to_string()))
}

fn one(refusals: Vec<Refusal>) -> Problem {
    let mut all = refusals.into_iter();
    let Some(first) = all.next() else { return Problem::new("refused", "refused") };
    let mut problem = Problem::from(first);
    for more in all {
        problem.message = format!("{}; {}", problem.message, more.reason);
    }
    problem
}

/// What a step works with that keephouse carries out as several statements.
pub(crate) struct StepCx<'a> {
    pub run: &'a Run<'a>,
    pub id: &'a StepId,
    pub step: &'a Step,
    /// With its database.
    pub table: Name,
    pub past: &'a Past,
}

impl StepCx<'_> {
    pub fn cluster(&self) -> &Cluster {
        self.run.cluster()
    }

    pub fn session(&self) -> &Session {
        self.run.session
    }

    /// Run one statement, or go on with it after a crash. Nothing happens if an earlier run has done
    /// it. `part` names the statement within the step and must not change between versions.
    ///
    /// # Errors
    /// Pass them on as they are: where it stopped is recorded.
    pub async fn statement(&self, part: &str, sql: &str) -> Result<(), Halt> {
        let id = StepId { part: Some(part.to_owned()), ..self.id.clone() };
        let attempt = self.past.open.get(&id);
        if matches!(attempt, Some(Attempt::Done { .. })) {
            return Ok(());
        }
        let step = Step::read(sql, self.step.line).map_err(|why| Error::Other(format!("{id}: {why}").into()))?;
        self.run.statement(&id, &step, attempt).await
    }

    /// Whether an earlier run has done it.
    pub fn is_done(&self, part: &str) -> bool {
        let id = StepId { part: Some(part.to_owned()), ..self.id.clone() };
        matches!(self.past.open.get(&id), Some(Attempt::Done { .. }))
    }

    /// Whether an earlier run may have sent it and did not see its end.
    pub fn is_open(&self, part: &str) -> bool {
        let id = StepId { part: Some(part.to_owned()), ..self.id.clone() };
        matches!(self.past.open.get(&id), Some(Attempt::Open { .. }))
    }

    /// Write down how far the step is. [`Self::notes`] returns it after a crash.
    pub async fn note(&self, note: Value) -> Result<(), Halt> {
        self.session().record(&Record::Progress { id: self.id.clone(), note }).await?;
        Ok(())
    }

    /// The notes of earlier runs, oldest first.
    pub fn notes(&self) -> &[Value] {
        self.past.notes.get(&self.id.step).map(Vec::as_slice).unwrap_or_default()
    }

    /// Tell whoever is watching what the step is doing.
    pub fn say(&self, what: impl Into<String>) {
        self.run.emit(&Event::StepWaiting { id: self.id.clone(), reason: what.into() });
    }

    /// Tell something that has to be seen after the run too.
    pub fn warn(&self, message: String) {
        self.run.emit(&Event::Warning { message });
    }

    /// Stop here, for a person to act. Running the migration again continues.
    pub async fn stop(&self, problem: Problem) -> Halt {
        self.run.block(self.id, problem).await
    }

    /// Somebody asked the run to stop. Ask this between two pieces of work.
    pub fn is_stopped(&self) -> bool {
        self.run.options.stop.is_stopped()
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use keephouse_core::Node;
    use keephouse_core::sql::{Rows, Sql};
    use serde_json::json;

    use super::*;
    use crate::cluster::Target;
    use crate::connect::node;

    /// Two shards. The tables have changed places on `a`, and no statement reaches `b`. Keeps the ledger.
    #[derive(Default)]
    struct Half(std::sync::Mutex<Vec<Value>>);

    #[async_trait]
    impl Sql for Half {
        async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
            let is_a = node.name == "a";
            let shard = if is_a { 1 } else { 2 };
            let (columns, rows) = if query.sql.starts_with("SELECT hostName() AS host") {
                (json!(["host", "port", "database", "engine"]), json!([[node.name, 9000, "d", "Atomic"]]))
            } else if query.sql.starts_with("SELECT host_name") {
                let hosts = json!([["a", 9000, 1, 1], ["b", 9000, 2, 1]]);
                (json!(["host_name", "port", "shard_num", "replica_num"]), hosts)
            } else if query.sql.starts_with("SELECT shard_num") {
                (json!(["shard_num", "replica_num"]), json!([[shard, 1]]))
            } else {
                let (first, second) = if is_a { ("2", "1") } else { ("1", "2") };
                let mut rows = vec![
                    json!(["here", node.name, "26.12.1.1"]),
                    json!(["self", "", format!("{shard}/1")]),
                    json!(["table", "ReplicatedMergeTree", ""]),
                    json!(["path", "/ledger", r#"["/ledger",0]"#]),
                    json!(["last", "", "[0,0]"]),
                    json!(["object", "0", json!([first, "", first]).to_string()]),
                    json!(["object", "1", json!([second, "", second]).to_string()]),
                ];
                for row in
                    self.0.lock().unwrap().iter().filter(|row| query.params.get("seq") == Some(&row["seq"].to_string()))
                {
                    rows.push(json!(["entry", row["run"], json!([0, row["detail"]]).to_string()]));
                }
                (json!(["kind", "name", "value"]), json!(rows))
            };
            Ok(Rows { columns: serde_json::from_value(columns).unwrap(), rows: serde_json::from_value(rows).unwrap() })
        }

        async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
            let Some((_, row)) = query.sql.split_once("FORMAT JSONEachRow ") else {
                return Err(Error::NotSent { node: node.name.clone(), message: "refused".into() });
            };
            self.0.lock().unwrap().push(serde_json::from_str(row).unwrap());
            Ok(())
        }
    }

    /// With the word that nothing changed, the next run would send it to `a` again.
    #[tokio::test(start_paused = true)]
    async fn a_statement_that_some_hosts_have_is_not_called_failed() {
        let sql = Arc::new(Half::default());
        let nodes = ["a", "b"].map(|name| node(name, name.into())).to_vec();
        let target = Target { sql: sql.clone(), nodes, cluster: Some("main".into()) };
        let cluster = Arc::new(Cluster::connect(target, &[]).await.unwrap());
        let lease = Duration::from_secs(60);
        let session = Session::acquire(cluster, lease, lease, "here", None, |_| ()).await.unwrap();
        let (options, listener): (_, Listener) = (Options::default(), Arc::new(|_| ()));
        let run = Run { options: &options, listener: &listener, session: &session };

        let step = Step::read("EXCHANGE TABLES d.t AND d.u", 1).unwrap();
        let object =
            |id: &str| Some(crate::facts::Object { id: id.into(), engine: String::new(), definition: id.into() });
        let before = |host: &str| Before { host: host.into(), objects: [object("1"), object("2")], mutations: vec![] };
        let id = StepId { migration: "1_a".into(), direction: Direction::Up, step: 1, part: None };
        // The second one cannot be sent at all.
        let update = Action::Mutate { table: Name { database: None, name: "t".into() } };
        for (action, why) in [
            (step.action.clone(), "the statement did not reach a server in 3 tries"),
            (update, "the statement has no plain WHERE"),
        ] {
            let intent = Intent {
                fingerprint: step.fingerprint.clone(),
                title: step.title.clone(),
                action,
                route: Route::Hosts { hosts: ["a:9000", "b:9000"].map(String::from).into() },
                idempotent: false,
                before: vec![before("a:9000"), before("b:9000")],
            };
            let sent = Sent { id: &id, step: &step, intent: &intent, tag: "tag".into(), since: 0 };
            let ended = run.carry(&sent, Some(vec![1])).await.unwrap_err().into_error().to_string();
            assert!(ended.contains(&format!("not on b:9000: {why}")), "{ended}");
            assert_eq!(sql.0.lock().unwrap().last().unwrap()["event"], "blocked");
        }
    }

    #[test]
    fn what_a_step_was_interrupted_by_can_be_continued() {
        let id = StepId { migration: "1_a".into(), direction: Direction::Up, step: 1, part: None };
        let ended = |error: Error| keephouse_core::ExitCode::from(&Halt::Error(error).during(&id).into_error()) as u8;
        assert_eq!(ended(Error::NotFound("a server".into())), 75);
        assert_eq!(ended(Refusal::new("x", "y").into()), 75);
        assert_eq!(ended(Error::Stopped { next: "s".into() }), 75);
        assert_eq!(ended(Error::Locked("x".into())), 69);
    }

    #[test]
    fn a_statement_goes_again_to_whoever_was_to_have_it() {
        let hosts = [(1, 1), (2, 1), (3, 2), (4, 2)].map(|(n, shard)| Host::fake(&format!("ch{n}"), shard, n));
        let name = || Name { database: Some("d".into()), name: "t".into() };
        let to = |told: &[u8]| Route::Hosts { hosts: told.iter().map(|n| format!("ch{n}:9000")).collect() };
        let update = Action::Mutate { table: name() };
        let exchange = Action::Exchange { first: name(), second: name() };
        let alter = |every_host| Action::Alter { table: name(), changes: vec![], every_host };
        let optimize = Action::Run { table: Some(name()), reach: Reach::Parts, harmless: true, known: true };
        for (route, action, lacking, expected) in [
            // One host of each shard was told, and the statement for the second shard was lost.
            (to(&[1, 3]), &update, vec![2, 3], Some(vec![2])),
            // The host that was told has it, so its replica is behind.
            (to(&[1, 3]), &update, vec![3], None),
            (to(&[1, 3]), &update, vec![1, 2, 3], None),
            (to(&[1, 2, 3, 4]), &exchange, vec![1, 3], Some(vec![1, 3])),
            (Route::Queue, &alter(true), vec![1], Some(vec![1])),
            (Route::Queue, &alter(false), vec![1], None),
            (Route::Queue, &optimize, vec![1], Some(vec![1])),
            (Route::Once, &update, vec![1], None),
        ] {
            assert_eq!(targets(&hosts, &route, action, &lacking), expected, "{route:?} {action:?} {lacking:?}");
        }
    }
}
