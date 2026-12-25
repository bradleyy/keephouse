//! Migrations as an operation of `kh`, which shows, confirms and runs all its operations alike.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::{Event as CoreEvent, EventSink};
use keephouse_core::lease::Lease;
use keephouse_core::plan::{Danger, OpCx, Plan as CorePlan, Step as CoreStep, StepState};
use keephouse_core::{Error, Moment, Result};
use tokio::sync::Mutex;

use crate::engine::{Engine, Listener, only};
use crate::files::{Direction, Set};
use crate::ledger::{Record, Session};
use crate::planning::{Goal, Request};
use crate::report::{Event, Plan, PlannedMigration};

/// A plan for the executor in keephouse-core, and the lock to put into its context.
pub struct Operation {
    pub plan: CorePlan,
    /// Taken when the first step starts, so that making a plan changes nothing. Release it at the end.
    pub lease: Arc<dyn Lease>,
}

/// Sends the engine's events to where the operations of `kh` report. Give it to [`Engine::connect`].
pub fn forward(events: Arc<dyn EventSink>) -> Listener {
    Arc::new(move |event| {
        let (step, message) = match event {
            Event::WaitingForLock { holder } => {
                events.emit(CoreEvent::Warning { message: format!("waiting for {holder}, who has the lock") });
                return;
            }
            Event::Warning { message } => {
                events.emit(CoreEvent::Warning { message: message.clone() });
                return;
            }
            Event::StepStarted { id, title } => (id, title.clone()),
            Event::StepWaiting { id, reason } => (id, format!("waiting: {reason}")),
            Event::StepFinished { id, unchecked, .. } if !unchecked.is_empty() => {
                (id, format!("done, but not checked on {}", unchecked.join(", ")))
            }
            _ => return,
        };
        events.emit(CoreEvent::StepProgress {
            step: step.migration.clone(),
            message: format!("{}: {message}", step.step),
        });
    })
}

impl Engine {
    /// The plan as an operation with one step for each migration.
    ///
    /// # Errors
    /// [`Error::Refused`] when the plan has refusals.
    pub fn operation(self: Arc<Self>, set: Arc<Set>, request: &Request, plan: &Plan) -> Result<Operation> {
        if !plan.refusals.is_empty() {
            return Err(Error::Refused(plan.refusals.clone()));
        }
        let lease = Arc::new(MigrationLease { engine: self, direction: plan.direction, session: Mutex::new(None) });
        let step = |planned: &PlannedMigration| -> Box<dyn CoreStep> {
            let id = planned.id.clone();
            let goal = match plan.direction {
                Direction::Up => Goal::Through(id.clone()),
                Direction::Down => Goal::Revert(id.clone()),
            };
            Box::new(MigrationStep {
                title: title(planned, plan.direction),
                destroys: planned.steps.iter().any(|s| s.destroys),
                request: Request { goal, satisfied: request.satisfied.clone() },
                shown: plan.clone(),
                id,
                set: set.clone(),
                lease: lease.clone(),
            })
        };
        let operation = match plan.direction {
            Direction::Up => "apply migrations",
            Direction::Down => "revert migrations",
        };
        let plan = CorePlan {
            operation: operation.into(),
            steps: plan.migrations.iter().map(step).collect(),
            will_not: vec![],
        };
        Ok(Operation { plan, lease })
    }
}

fn title(planned: &PlannedMigration, direction: Direction) -> String {
    let steps: Vec<&str> = planned.steps.iter().map(|s| s.title.as_str()).collect();
    let verb = if direction == Direction::Up { "apply" } else { "revert" };
    format!("{verb} {}: {}", planned.id, steps.join("; "))
}

struct MigrationLease {
    engine: Arc<Engine>,
    direction: Direction,
    session: Mutex<Option<Arc<Session>>>,
}

impl MigrationLease {
    async fn session(&self) -> Result<Arc<Session>> {
        let mut held = self.session.lock().await;
        if let Some(session) = &*held {
            return Ok(session.clone());
        }
        let session = Arc::new(self.engine.lock(Some(self.direction)).await?);
        *held = Some(session.clone());
        Ok(session)
    }
}

#[async_trait]
impl Lease for MigrationLease {
    async fn renew(&self, _step: &str) -> Result<()> {
        self.session().await?.record(&Record::Beat).await.map(|_| ())
    }

    /// The ledger has the end of each migration already.
    async fn finished(&self) -> Result<()> {
        Ok(())
    }

    async fn release(&self) -> Result<()> {
        match self.session.lock().await.take() {
            Some(session) => session.release().await,
            None => Ok(()),
        }
    }

    fn ttl(&self) -> Duration {
        self.engine.options.lease
    }

    fn renewed_at(&self) -> Option<Moment> {
        Some(self.session.try_lock().ok()?.as_ref()?.proved_at())
    }
}

struct MigrationStep {
    id: String,
    title: String,
    destroys: bool,
    /// For this migration only.
    request: Request,
    /// What was agreed to.
    shown: Plan,
    set: Arc<Set>,
    lease: Arc<MigrationLease>,
}

#[async_trait]
impl CoreStep for MigrationStep {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        if self.destroys { Danger::Destructive } else { Danger::Reversible }
    }

    /// Writing a large table again takes as long as it takes.
    fn timeout(&self) -> Duration {
        Duration::from_secs(7 * 24 * 3600)
    }

    async fn state(&self, _cx: &OpCx) -> Result<StepState> {
        let plan = self.lease.engine.plan(&self.set, &self.request).await?;
        if !plan.migrations.iter().any(|m| m.id == self.id) {
            return Ok(StepState::Done);
        }
        if !plan.refusals.is_empty() {
            return Ok(StepState::Blocked(plan.refusals));
        }
        match only(&self.id, &plan) {
            Err(Error::Refused(refusals)) => Ok(StepState::Blocked(refusals)),
            other => other.map(|()| StepState::Ready),
        }
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        let session = self.lease.session().await?;
        self.lease.engine.run_one(&session, &self.set, &self.id, &self.request, &self.shown).await
    }
}
