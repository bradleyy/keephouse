//! A repair as an operation of `kh`, which shows, confirms and runs all its operations alike.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::lease::Lease;
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState};
use keephouse_core::{Error, Moment, Refusal, Result};
use tokio::sync::{Mutex, OnceCell};

use super::crew::Crew;
use super::repair::{Agreed, agreed, covered};
use super::report::{Comparison, Gap, Remedy};
use super::{CatchUp, Scope};
use crate::files::{Direction, Set};
use crate::ledger::{Record, Session};
use crate::operation::Operation;

impl CatchUp {
    /// What `shown` can repair, with one step for each host, and a last one that writes down which
    /// hosts are outstanding. Show `shown` as text too: it has the reasons and the statements.
    #[must_use]
    pub fn operation(self: Arc<Self>, set: Arc<Set>, shown: &Comparison) -> Operation {
        let (agreed, crew, session) = (agreed(shown), OnceCell::new(), Mutex::new(None));
        let work = Arc::new(Work { catch_up: self, set, agreed, crew, session });
        let mut hosts: Vec<&str> = shown.repairs().map(|gap| gap.host.as_str()).collect();
        hosts.dedup();
        let step = |host: &str| -> Box<dyn Step> {
            let gaps = || shown.repairs().filter(|gap| gap.host == host);
            let deletes = |gap: &&Gap| matches!(gap.remedy, Remedy::Repair { destroys: true, .. });
            let names = |gaps: Vec<&Gap>| gaps.iter().map(|gap| gap.object.clone()).collect::<Vec<_>>().join(", ");
            let gone = names(gaps().filter(deletes).collect());
            let gone = if gone.is_empty() { gone } else { format!(". This deletes data of {gone} for good") };
            Box::new(HostStep {
                id: format!("catch-up:{host}"),
                title: format!("bring {host} up to date: {}{gone}", names(gaps().collect())),
                host: host.to_owned(),
                destroys: !gone.is_empty(),
                work: work.clone(),
            })
        };
        let mut steps: Vec<Box<dyn Step>> = hosts.into_iter().map(step).collect();
        steps.push(Box::new(NoteStep { work: work.clone() }));
        let plan = Plan { operation: "bring hosts up to date".into(), steps, will_not: CatchUp::left_alone(shown) };
        Operation { plan, lease: work }
    }
}

struct Work {
    catch_up: Arc<CatchUp>,
    set: Arc<Set>,
    agreed: Agreed,
    /// The same hosts for all steps.
    crew: OnceCell<Crew>,
    /// Taken when the first step starts, so that making a plan changes nothing.
    session: Mutex<Option<Arc<Session>>>,
}

impl Work {
    async fn crew(&self) -> Result<&Crew> {
        self.crew.get_or_try_init(|| self.catch_up.crew()).await
    }

    async fn session(&self) -> Result<Arc<Session>> {
        let mut held = self.session.lock().await;
        if let Some(session) = &*held {
            return Ok(session.clone());
        }
        let crew = self.crew().await?;
        let look = self.catch_up.settled(crew, &self.set, &Scope::default()).await?;
        self.catch_up.make_room(crew, &look, &self.agreed, &mut Vec::new()).await?;
        let session = Arc::new(crew.engine.lock(Some(Direction::Up)).await?);
        *held = Some(session.clone());
        Ok(session)
    }
}

#[async_trait]
impl Lease for Work {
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
        self.catch_up.engine.options.lease
    }

    fn renewed_at(&self) -> Option<Moment> {
        Some(self.session.try_lock().ok()?.as_ref()?.proved_at())
    }
}

struct HostStep {
    id: String,
    title: String,
    host: String,
    destroys: bool,
    work: Arc<Work>,
}

#[async_trait]
impl Step for HostStep {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        if self.destroys { Danger::Destructive } else { Danger::Reversible }
    }

    /// Altering a table that does not replicate may write its parts again.
    fn timeout(&self) -> Duration {
        Duration::from_secs(24 * 3600)
    }

    async fn state(&self, _cx: &OpCx) -> Result<StepState> {
        let work = &self.work;
        let scope = Scope { host: Some(self.host.clone()) };
        let look = work.catch_up.settled(work.crew().await?, &work.set, &scope).await?;
        let now = work.catch_up.comparison(&look);
        if covered(&work.agreed, &now).iter().any(|(host, _)| *host == self.host) {
            return Ok(StepState::Ready);
        }
        let is_agreed = |object: String| work.agreed.contains_key(&(self.host.clone(), object));
        let refusal = |rule: &'static str, reason: &str, fix: &str| {
            let reason = format!("{} cannot be repaired now: {reason}", self.host);
            Ok(StepState::Blocked(vec![Refusal::new(rule, reason).with_fix(fix)]))
        };
        for open in look.examined.outstanding.iter().filter(|open| look.views[open.host].label == self.host) {
            match &open.item {
                None if open.busy => return refusal("still-busy", &open.why, "Run this again later"),
                None => return refusal("host-down", &open.why, "Run this again when it is back"),
                Some(item) if is_agreed(item.to_string()) => {
                    return refusal("still-busy", &open.why, "Run this again later");
                }
                // It works on something else.
                Some(_) => {}
            }
        }
        if let Some(gap) = now.repairs().find(|gap| gap.host == self.host && is_agreed(gap.object.clone())) {
            return refusal("plan-changed", &gap.message, "Look at the new plan");
        }
        Ok(StepState::Done)
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        let work = &self.work;
        let session = work.session().await?;
        let scope = Scope { host: Some(self.host.clone()) };
        let crew = work.crew().await?;
        let outcome = work.catch_up.rounds(crew, &session, &work.set, &work.agreed, &scope, Vec::new()).await?;
        let left = outcome.now.outstanding.iter().filter(|o| o.host == self.host && !o.busy);
        let left: Vec<Refusal> = left.map(|o| Refusal::new("not-repaired", o.reason.clone())).collect();
        if left.is_empty() { Ok(()) } else { Err(Error::Refused(left)) }
    }
}

struct NoteStep {
    work: Arc<Work>,
}

#[async_trait]
impl Step for NoteStep {
    fn id(&self) -> &str {
        "outstanding"
    }

    fn title(&self) -> String {
        "write into the ledger which hosts are outstanding".into()
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, _cx: &OpCx) -> Result<StepState> {
        let catch_up = &self.work.catch_up;
        let look = catch_up.look(self.work.crew().await?, &self.work.set).await?;
        let is_noted = catch_up.is_noted(&look, &catch_up.comparison(&look));
        Ok(if is_noted { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        let session = self.work.session().await?;
        let catch_up = &self.work.catch_up;
        let look = catch_up.look(self.work.crew().await?, &self.work.set).await?;
        catch_up.note(&session, &look, &catch_up.comparison(&look)).await
    }
}
