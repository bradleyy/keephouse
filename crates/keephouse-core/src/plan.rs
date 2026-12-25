//! Operations as lists of steps that can be repeated safely.
//!
//! There is no state file. Each step looks at the live cluster to say whether it is already done,
//! so running the same command again after a crash continues where it stopped.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde::Serialize;

use crate::cloud::Cloud;
use crate::error::{Error, Refusal, Result};
use crate::event::{Event, EventSink};
use crate::exec::NodeExec;
use crate::keeper::Keeper;
use crate::lease::Lease;
use crate::moment::Moment;
use crate::node::ClusterName;
use crate::sql::Sql;
use crate::text::brief;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Danger {
    /// Only looks or waits.
    None,
    /// Changes something that can be changed back.
    Reversible,
    /// Takes a node out of service for a while.
    Disruptive,
    /// Cannot be undone.
    Destructive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepState {
    Done,
    Ready,
    Blocked(Vec<Refusal>),
}

/// Set from a signal handler. The executor stops between steps.
#[derive(Debug, Clone, Default)]
pub struct StopFlag(Arc<AtomicBool>);

impl StopFlag {
    pub fn stop(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

pub struct OpCx {
    pub cluster: ClusterName,
    /// Name in `remote_servers`, for `ON CLUSTER`.
    pub clickhouse_cluster: String,
    pub cloud: Arc<dyn Cloud>,
    pub exec: Arc<dyn NodeExec>,
    pub sql: Arc<dyn Sql>,
    pub keeper: Arc<dyn Keeper>,
    pub lease: Arc<dyn Lease>,
    pub events: Arc<dyn EventSink>,
    pub stop: StopFlag,
}

#[async_trait]
pub trait Step: Send + Sync {
    /// Stable and unique in its plan, for example `drop-old-replica`.
    fn id(&self) -> &str;

    /// What it will do, shown to the operator before anything runs.
    fn title(&self) -> String;

    fn danger(&self) -> Danger;

    fn timeout(&self) -> Duration {
        Duration::from_secs(600)
    }

    /// Read live state. Must not change anything, and gets half an hour.
    async fn state(&self, cx: &OpCx) -> Result<StepState>;

    /// Do it. Called only after `state` said [`StepState::Ready`]. Must be safe to repeat.
    async fn run(&self, cx: &OpCx) -> Result<()>;
}

pub struct Plan {
    pub operation: String,
    pub steps: Vec<Box<dyn Step>>,
    /// What the operator might expect and the operation leaves alone, one sentence each.
    pub will_not: Vec<String>,
}

impl Plan {
    /// Run every step that is not done yet, in order. Each step must show its result in the live
    /// cluster before the next one starts.
    ///
    /// # Errors
    /// The first refusal, failure or timeout. Later steps do not run.
    pub async fn execute(&self, cx: &OpCx) -> Result<()> {
        let emit = |event| cx.events.emit(event);
        emit(Event::PlanStarted { operation: self.operation.clone(), steps: self.steps.len() });
        let mut changed = false;
        // A lease may take its lock at the first renewal, which belongs to the first step that runs. Being cut off there
        // could leave a lock without an owner.
        let mut has_lock = false;
        for step in &self.steps {
            let id = step.id().to_owned();
            if cx.stop.is_stopped() {
                return Err(Error::Stopped { next: id });
            }
            match look(step.as_ref(), cx, has_lock).await? {
                StepState::Done => {
                    emit(Event::StepSkipped { step: id, title: step.title() });
                    continue;
                }
                StepState::Blocked(refusals) if changed => return Err(Error::Halted { next: id, refusals }),
                StepState::Blocked(refusals) => return Err(Error::Refused(refusals)),
                StepState::Ready => {}
            }
            // Looking at the cluster can take minutes, and the operator may have given up meanwhile.
            if cx.stop.is_stopped() {
                return Err(Error::Stopped { next: id });
            }
            emit(Event::StepStarted { step: id.clone(), title: step.title() });
            has_lock = true;
            if let Err(error) = Self::run_step(step.as_ref(), cx).await {
                // A refusal is in kh's own words. Anything else may repeat what a server said.
                let shown = match &error {
                    Error::Refused(_) => error.to_string(),
                    error => brief(error),
                };
                emit(Event::StepFailed { step: id.clone(), error: shown });
                return Err(match error {
                    Error::Refused(refusals) if changed => Error::Halted { next: id, refusals },
                    error => error,
                });
            }
            changed |= step.danger() != Danger::None;
            emit(Event::StepFinished { step: id });
        }
        if let Err(error) = cx.lease.finished().await {
            // Everything is done. Without the mark the next command may look at this operation once more.
            emit(Event::Warning { message: format!("the end of the operation could not be written down: {error}") });
        }
        emit(Event::PlanFinished { operation: self.operation.clone() });
        Ok(())
    }

    async fn run_step(step: &dyn Step, cx: &OpCx) -> Result<()> {
        let limit = step.timeout();
        renew_for(step, cx.lease.as_ref()).await?;
        tokio::select! {
            done = tokio::time::timeout(limit, step.run(cx)) => {
                done.map_err(|_| Error::Timeout { what: step.title(), after: limit })??;
            }
            lost = hold(cx.lease.as_ref(), step.id()) => return Err(lost),
        }
        match look(step, cx, true).await? {
            StepState::Done => Ok(()),
            StepState::Ready => {
                Err(Error::NotConverged { step: step.id().to_owned(), detail: "still not done".into() })
            }
            StepState::Blocked(refusals) => Err(Error::NotConverged {
                step: step.id().to_owned(),
                detail: refusals.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "),
            }),
        }
    }
}

/// How long after a renewal this run counts on the lock. Nobody else can have it before, and there is time left to stop.
fn trust(lease: &dyn Lease) -> Duration {
    lease.ttl() * 5 / 6
}

/// Renew the lease for a step that begins.
///
/// Keeper may have no leader for a moment, or because this very operation has stopped a member that the next step starts
/// again. A step that runs already goes on then as long as nobody else can have the lock, so this one begins as well.
/// Only a step that destroys something needs the proof first.
async fn renew_for(step: &dyn Step, lease: &dyn Lease) -> Result<()> {
    let is_held = || lease.renewed_at().is_some_and(|at| at.elapsed() < trust(lease));
    if step.danger() == Danger::Destructive || !is_held() {
        return lease.renew(step.id()).await;
    }
    // A Keeper node that hangs must not use up the time.
    let patience = lease.ttl() / 6;
    let failed = match tokio::time::timeout(patience, lease.renew(step.id())).await {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(certain @ (Error::Locked(_) | Error::Refused(_) | Error::Halted { .. }))) => return Err(certain),
        Ok(Err(error)) => error,
        Err(_) => Error::Timeout { what: "the lock to be renewed".into(), after: patience },
    };
    if is_held() { Ok(()) } else { Err(failed) }
}

/// How long a look at the cluster is repeated when somebody does not answer.
const SILENCE: Duration = Duration::from_secs(120);

/// Whether nobody answered, or a server could not reach Keeper. That says nothing about the cluster, and passes.
fn is_silence(error: &Error) -> bool {
    const KEEPER_EXCEPTION: i32 = 999;
    matches!(
        error,
        Error::NotSent { .. } | Error::Timeout { .. } | Error::Sql { code: None | Some(KEEPER_EXCEPTION), .. }
    )
}

/// Ask for the state of a step. Work that took days should not end because one question got no answer. Before anything
/// has begun the operator hears of it at once.
async fn ask(step: &dyn Step, cx: &OpCx, at_work: bool) -> Result<StepState> {
    let mut silent_since = None;
    loop {
        let error = match step.state(cx).await {
            Err(error) if at_work && is_silence(&error) && !cx.stop.is_stopped() => error,
            answer => return answer,
        };
        if silent_since.get_or_insert_with(tokio::time::Instant::now).elapsed() >= SILENCE {
            return Err(error);
        }
        // Some of these repeat themselves for every address that a server has tried.
        let why = brief(&error);
        let message = format!("asking again, because there was no answer: {}", why.lines().next().unwrap_or_default());
        cx.events.emit(Event::StepProgress { step: step.id().to_owned(), message });
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// Read the state of a step. This can take minutes, so the lock is kept meanwhile when there is one. A provider that never
/// answers must not hold it for ever.
async fn look(step: &dyn Step, cx: &OpCx, has_lock: bool) -> Result<StepState> {
    const LIMIT: Duration = Duration::from_secs(1800);
    let kept = async { if has_lock { hold(cx.lease.as_ref(), step.id()).await } else { std::future::pending().await } };
    tokio::select! {
        state = tokio::time::timeout(LIMIT, ask(step, cx, has_lock)) => state.unwrap_or_else(|_| {
            Err(Error::Timeout { what: format!("the state of the cluster, for the step `{}`", step.title()), after: LIMIT })
        }),
        lost = kept => Err(lost),
    }
}

/// Keep the lease alive while a step runs. Returns only when the lease can no longer be trusted: it was taken over, or
/// could not be renewed. Another run may take it one period after our last renewal, so this one stops before that.
async fn hold(lease: &dyn Lease, step: &str) -> Error {
    let ttl = lease.ttl();
    let mut last = Moment::now();
    let age = |last: Moment| lease.renewed_at().unwrap_or(last).elapsed();
    let mut next_try = ttl / 4;
    loop {
        // Not in one piece: while the computer sleeps this timer stands still, and the lease does not.
        tokio::time::sleep(ttl / 12).await;
        if age(last) < next_try {
            continue;
        }
        let sent = Moment::now();
        // After a sleep of the computer the lock is old, and may still be ours. Only trying shows it.
        let patience = trust(lease).saturating_sub(age(last)).max(ttl / 12);
        let why = match tokio::time::timeout(patience, lease.renew(step)).await {
            Ok(Ok(())) => {
                last = sent;
                next_try = ttl / 4;
                continue;
            }
            Ok(Err(lost @ Error::Locked(_))) => return lost,
            Ok(Err(error)) => brief(error),
            Err(_) => "Keeper did not answer in time".to_owned(),
        };
        let age = age(last);
        if age >= trust(lease) {
            let why = format!("the lock could not be renewed for {}s: {why}", age.as_secs());
            let refusal =
                Refusal::new("lock-not-renewed", why).with_fix("Run the same command again when Keeper answers");
            return Error::Halted { next: step.to_owned(), refusals: vec![refusal] };
        }
        next_try = age + ttl / 12;
    }
}
