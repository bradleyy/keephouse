//! Taking a server out of service and giving it back when that does not work out.
//!
//! The shared steps do the work. Two things are added here: a server whose drain fails gets its clients back, and
//! what came in while a long step ran is looked for once more right before the stop.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::Event;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Refusal, Result};
use tokio::time::{Instant, sleep};

use super::views::start_paused;
use super::{MINUTE, SECOND, said};
use crate::begin::OperationId;
use crate::observe::{Activity, Service, listeners, service_state};
use crate::steps::{CheckFit, Mark, StopService, Target, halt, reopen, words};

/// Whether this operation has stopped the service on the node already. Then nothing that prepares the
/// stop may be done again, or hold up the way back.
///
/// A reboot removes the note about the stop. So a service that does not run on a node with the mark of this operation
/// counts as well: nobody could ask it anything, and the rest of the turn is what brings it back.
async fn is_past(cx: &OpCx, target: &Target, service: Service, operation: &OperationId) -> Result<bool> {
    let node = target.get(cx).await?;
    if node.state != NodeState::Running {
        return Ok(false);
    }
    let state = service_state(cx.exec.as_ref(), &node, service).await?;
    let is_down = operation.owns(&node) && state.activity != Activity::Running;
    Ok(is_down || state.was_stopped_by(operation.as_str()))
}

/// Whether the same call may work a moment later: a busy machine did not answer in time, or a query
/// found no memory. Everything that was refused stays refused.
fn may_pass(error: &Error) -> bool {
    match error {
        Error::Refused(why) | Error::Halted { refusals: why, .. } => is_silence(why),
        Error::Config(_) | Error::NotFound(_) | Error::Locked(_) | Error::Stopped { .. } => false,
        _ => true,
    }
}

fn is_silence(refusals: &[Refusal]) -> bool {
    refusals.iter().any(|refusal| refusal.rule == "node-silent")
}

/// At least this many looks or runs before a step gives up.
const TRIES: usize = 3;

async fn look_patiently<F: Future<Output = Result<StepState>>>(look: impl Fn() -> F) -> Result<StepState> {
    let start = Instant::now();
    let mut looks = 0;
    loop {
        let found = look().await;
        looks += 1;
        let is_known = match &found {
            Ok(StepState::Blocked(why)) => !is_silence(why),
            Ok(_) => true,
            Err(error) => !may_pass(error),
        };
        if is_known || (looks >= TRIES && start.elapsed() >= MINUTE) {
            return found;
        }
        sleep(2 * SECOND).await;
    }
}

/// A step that does not give up when one call fails. From its mark until its return, a server is out of
/// service or down, and must not stay so for that.
pub(super) struct Patient(Box<dyn Step>);

impl Patient {
    pub fn boxed(step: Box<dyn Step>) -> Box<dyn Step> {
        Box::new(Self(step))
    }
}

#[async_trait]
impl Step for Patient {
    fn id(&self) -> &str {
        self.0.id()
    }

    fn title(&self) -> String {
        self.0.title()
    }

    fn danger(&self) -> Danger {
        self.0.danger()
    }

    fn timeout(&self) -> Duration {
        self.0.timeout() + 20 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        look_patiently(|| self.0.state(cx)).await
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        for _ in 1..TRIES {
            let start = Instant::now();
            let Err(error) = self.0.run(cx).await else { return Ok(()) };
            // What has failed after a long wait would only make everybody wait again.
            if !may_pass(&error) || start.elapsed() >= 2 * MINUTE {
                return Err(error);
            }
            sleep(2 * SECOND).await;
            match self.state(cx).await? {
                StepState::Done => return Ok(()),
                StepState::Blocked(refusals) => return Err(Error::Refused(refusals)),
                StepState::Ready => {}
            }
        }
        self.0.run(cx).await
    }
}

/// Something to do before a service stops, and never after.
///
/// It goes on until a look has found the step done. New work can come in at any time, and a look can
/// meet a peer that is a second behind.
pub(super) struct BeforeStop {
    id: String,
    target: Target,
    service: Service,
    operation: OperationId,
    step: Patient,
    /// Put the server back into service when it fails.
    gives_back: bool,
    /// The stop itself. It has to leave its note, so only it can say whether it is done.
    is_stop: bool,
    /// `run` has seen that the step is done. The next look may see new work again, and that is for
    /// [`LastLook`].
    is_done: AtomicBool,
}

impl BeforeStop {
    /// The node is still in full service. A look at the whole cluster may be in a plan once for each node, so its id
    /// gets the name of this one.
    pub fn check(
        target: &Target,
        service: Service,
        operation: &OperationId,
        step: impl Step + 'static,
    ) -> Box<dyn Step> {
        let own = format!(":{}", target.name());
        let id = if step.id().ends_with(&own) { step.id().to_owned() } else { step.id().to_owned() + &own };
        Box::new(Self::new(id, target, service, operation, step))
    }

    /// The server is on its way out of service.
    pub fn drain(target: &Target, operation: &OperationId, step: impl Step + 'static) -> Box<dyn Step> {
        let id = step.id().to_owned();
        Box::new(Self { gives_back: true, ..Self::new(id, target, Service::Server, operation, step) })
    }

    /// The stop of a server that is drained by now. A backup may have started meanwhile, or one of the `others` may
    /// have gone down. There are `None` for the only server.
    pub fn stop(target: &Target, operation: &OperationId, others: Option<CheckFit>) -> Box<dyn Step> {
        let mut step = StopService::new(target.clone(), Service::Server, operation);
        if let Some(others) = others {
            step = step.while_others_are_fit(others);
        }
        let id = step.id().to_owned();
        Box::new(Self { gives_back: true, is_stop: true, ..Self::new(id, target, Service::Server, operation, step) })
    }

    fn new(id: String, target: &Target, service: Service, operation: &OperationId, step: impl Step + 'static) -> Self {
        let (target, operation) = (target.clone(), operation.clone());
        let step = Patient(Box::new(step));
        Self {
            id,
            target,
            service,
            operation,
            step,
            gives_back: false,
            is_stop: false,
            is_done: AtomicBool::new(false),
        }
    }

    async fn look(&self, cx: &OpCx) -> Result<StepState> {
        look_patiently(|| async {
            if !self.is_stop && is_past(cx, &self.target, self.service, &self.operation).await? {
                return Ok(StepState::Done);
            }
            self.step.0.state(cx).await
        })
        .await
    }

    async fn run_until_done(&self, cx: &OpCx) -> Result<()> {
        let start = Instant::now();
        let mut runs = 0;
        loop {
            match self.look(cx).await? {
                StepState::Done => return Ok(()),
                StepState::Blocked(refusals) => return Err(Error::Refused(refusals)),
                StepState::Ready if runs == 10 || start.elapsed() > self.step.0.timeout() => {
                    let name = self.target.name();
                    let reason = format!("{name} got new work again and again: `{}` is never done", self.step.title());
                    let fix = format!("Find out what sends work to {name} past the load balancer");
                    return Err(Refusal::new("never-quiet", reason).with_fix(fix).into());
                }
                StepState::Ready => {
                    runs += 1;
                    self.step.run(cx).await?;
                }
            }
        }
    }
}

#[async_trait]
impl Step for BeforeStop {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        self.step.title()
    }

    fn danger(&self) -> Danger {
        self.step.danger()
    }

    fn timeout(&self) -> Duration {
        // The last of several runs can begin when the time of the step is over.
        self.step.timeout() * 2 + 10 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        if self.is_done.load(Ordering::Relaxed) {
            return Ok(StepState::Done);
        }
        match self.look(cx).await {
            // Looking must not change anything, so the way back is for `run`.
            Ok(StepState::Blocked(_)) | Err(_) if self.gives_back => Ok(StepState::Ready),
            found => found,
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let mut refusals = match self.run_until_done(cx).await {
            Ok(()) => {
                self.is_done.store(true, Ordering::Relaxed);
                return Ok(());
            }
            // Whoever has the lock now works on this node.
            Err(error @ Error::Locked(_)) => return Err(error),
            Err(error) if !self.gives_back => return Err(error),
            Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) => refusals,
            Err(error) => vec![Refusal::new("drain-failed", brief(error))],
        };
        let name = self.target.name();
        let mut given_back = give_back(cx, &self.id, &self.target, &self.operation).await;
        for _ in 1..TRIES {
            if given_back.as_ref().is_err_and(may_pass) {
                sleep(2 * SECOND).await;
                given_back = give_back(cx, &self.id, &self.target, &self.operation).await;
            }
        }
        refusals.push(match given_back {
            Ok(()) => Refusal::new("back-in-service", format!("{name} was not stopped, and has its clients back")),
            Err(error) => Refusal::new(
                "out-of-service",
                format!("{name} is out of client traffic, and stays so: {}", words(&error)),
            )
            .with_fix("Run the command again when the cause is gone"),
        });
        Err(Error::Halted { next: self.id.clone(), refusals })
    }
}

/// Undo what the drain has done so far. The mark goes last: while it is there, no other operation can
/// start, and this one finds the node again.
pub(super) async fn give_back(cx: &OpCx, step: &str, target: &Target, operation: &OperationId) -> Result<()> {
    let node = target.get(cx).await?;
    if service_state(cx.exec.as_ref(), &node, Service::Server).await?.activity != Activity::Running {
        let refusal = Refusal::new("server-down", format!("ClickHouse on {} does not run", node.name));
        return Err(halt(step, refusal));
    }
    // Not at every look: a late reload would open what the next run closes.
    if listeners(cx.exec.as_ref(), &node).await?.closed().next().is_some() {
        reopen(cx, step, &node).await?;
    }
    start_paused(cx, &node, operation).await?;
    cx.cloud.attach_traffic(&node.id, 10 * MINUTE).await?;
    Mark::finished(target.clone()).run(cx).await
}

/// Notes are in memory, so they are gone after a reboot.
pub(super) async fn has_note(cx: &OpCx, node: &Node, path: &str, note: &str) -> Result<bool> {
    let look = Script::new(NOTE_LABEL, format!("cat {path} 2>/dev/null\nexit 0\n"));
    Ok(said(cx, node, &look).await?.trim() == note.trim())
}

pub(super) async fn write_note(cx: &OpCx, node: &Node, path: &str, note: &str) -> Result<()> {
    cx.exec.put_file(node, path, note.as_bytes(), 0o644, "root:root").await
}

/// Goes through the preparation once more, for [`BeforeStop`] to repeat until nothing is left to do.
///
/// Each step alone can take long. Meanwhile a configuration change opens the ports, a table sends on
/// rows, or another replica breaks.
pub(super) struct LastLook {
    pub id: String,
    pub target: Target,
    pub steps: Vec<Box<dyn Step>>,
}

#[async_trait]
impl Step for LastLook {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Look once more whether {} can stop", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        self.steps.iter().map(|step| step.timeout()).sum()
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        for step in &self.steps {
            match step.state(cx).await? {
                StepState::Done => {}
                other => return Ok(other),
            }
        }
        Ok(StepState::Done)
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        for step in &self.steps {
            if step.state(cx).await? == StepState::Ready {
                step.run(cx).await?;
            }
        }
        Ok(())
    }
}

pub(super) const NOTE_LABEL: &str = "look which operation was here";
pub(super) const LAST_LOG_LABEL: &str = "look how ClickHouse stopped";
/// The marker line comes from a stop that has written everything out. A start before it means that the
/// stop was cut short. The log may leave out both.
const LAST_LOG: &str = "log=$(clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml --key logger.log --try)\n\
     tac \"$log\" \"$log.0\" 2>/dev/null | grep -m 1 -oE 'Application: (shutting down|Starting ClickHouse)'\nexit 0\n";

/// Tells the operator when ClickHouse did not stop in an orderly way. The stop itself does not say.
pub(super) struct HowItStopped {
    id: String,
    target: Target,
    operation: OperationId,
}

/// Which operation has looked.
const LOOKED: &str = "/run/keephouse/clickhouse-server.stop-checked-by";

impl HowItStopped {
    pub fn new(target: &Target, operation: &OperationId) -> Self {
        Self { id: format!("check-stop:{}", target.name()), target: target.clone(), operation: operation.clone() }
    }
}

#[async_trait]
impl Step for HowItStopped {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Check that ClickHouse on {} stopped in an orderly way", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        // Once it runs again, the log is about the new start.
        if service_state(cx.exec.as_ref(), &node, Service::Server).await?.activity != Activity::Stopped {
            return Ok(StepState::Done);
        }
        Ok(if has_note(cx, &node, LOOKED, self.operation.as_str()).await? { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let log = said(cx, &node, &Script::new(LAST_LOG_LABEL, LAST_LOG)).await?;
        let name = &node.name;
        let warning = match log.trim() {
            "Application: shutting down" => None,
            "" => Some(format!(
                "the log of {name} does not tell whether ClickHouse stopped in an orderly way. It needs the level \
                 `information` for that"
            )),
            _ => Some(format!(
                "ClickHouse on {name} was cut off while it stopped. Rows that reached it at the very end may be lost"
            )),
        };
        if let Some(message) = warning {
            cx.events.emit(Event::Warning { message });
        }
        write_note(cx, &node, LOOKED, self.operation.as_str()).await
    }
}
