//! The old server was given up, and may come back all the same.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::cloud::Traffic;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Node, Phase, Refusal, Result};
use tokio::time::{Instant, sleep};

use super::steps::{BRINGING_BACK, outcome};
use crate::begin::OperationId;
use crate::observe::{ONLY_HEARD, Sign, find_or_gone, only_heard, sign_of_life};
use crate::steps::RUNS_AGAIN;

/// Longer than Keeper shows a server that has died as active.
const SESSION: Duration = Duration::from_secs(90);

async fn is_back(cx: &OpCx, old: &Node) -> Result<Option<Sign>> {
    let deadline = Instant::now() + SESSION;
    loop {
        let (topology, node) = find_or_gone(cx, &old.id).await?;
        let Some(node) = node else { return Ok(None) };
        match sign_of_life(cx, &topology, &node).await {
            Some(Sign::Heard(_)) if Instant::now() < deadline => sleep(Duration::from_secs(5)).await,
            sign => return Ok(sign),
        }
    }
}

fn is_about_life(refusals: &[Refusal]) -> bool {
    refusals.iter().any(|refusal| [RUNS_AGAIN, ONLY_HEARD].contains(&refusal.rule.as_str()))
}

/// A step that is right only while the old server is lost. A machine may have been cut off for a minute, or
/// somebody has started it again. It then takes rows that nobody else has yet, so it is emptied like every
/// other one instead.
pub(super) struct WhileLost {
    step: Box<dyn Step>,
    old: Node,
    operation: OperationId,
}

impl WhileLost {
    pub fn new(step: impl Step + 'static, old: &Node, operation: &OperationId) -> Self {
        Self { step: Box::new(step), old: old.clone(), operation: operation.clone() }
    }

    fn refusal(&self, sign: Sign) -> Refusal {
        let (name, id) = (&self.old.name, &self.old.id);
        match sign {
            Sign::Reachable(why) => Refusal::new(
                "server-is-back",
                format!("{name} had been given up, and is back: {why}"),
            )
            .with_fix(format!(
                "Run the command again: then {name} hands over what it has before it goes. If you give it up as it \
                     is, stop machine {id} at the provider first"
            )),
            Sign::Heard(why) => only_heard(&self.old, &why),
        }
    }

    /// This operation has taken it out of traffic, so it has to put it back.
    async fn lost_its_clients(&self, cx: &OpCx) -> Result<bool> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let Some(node) = topology.live().find(|n| n.id == self.old.id) else { return Ok(false) };
        let is_ours = node.phase == Phase::Retiring && self.operation.owns(node);
        // One that is registered gets its clients as soon as it is healthy.
        Ok(is_ours && matches!(cx.cloud.traffic(&node.id).await?, Traffic::Out | Traffic::Draining))
    }
}

#[async_trait]
impl Step for WhileLost {
    fn id(&self) -> &str {
        self.step.id()
    }

    fn title(&self) -> String {
        self.step.title()
    }

    fn danger(&self) -> Danger {
        self.step.danger()
    }

    fn timeout(&self) -> Duration {
        self.step.timeout() + 4 * SESSION + BRINGING_BACK
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let sign = match is_back(cx, &self.old).await? {
            Some(sign) => sign,
            // The step may take a while, and look for itself.
            None => match self.step.state(cx).await? {
                StepState::Blocked(refusals) if is_about_life(&refusals) => {
                    let Some(sign) = is_back(cx, &self.old).await? else { return Ok(StepState::Blocked(refusals)) };
                    sign
                }
                state => return Ok(state),
            },
        };
        // `run` puts it back.
        if self.lost_its_clients(cx).await? {
            return Ok(StepState::Ready);
        }
        Ok(StepState::Blocked(vec![self.refusal(sign)]))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let sign = match is_back(cx, &self.old).await? {
            Some(sign) => sign,
            // The step may take a while, and look for itself.
            None => match self.step.run(cx).await {
                Err(Error::Refused(refusals)) if is_about_life(&refusals) => {
                    let Some(sign) = is_back(cx, &self.old).await? else { return Err(Error::Refused(refusals)) };
                    sign
                }
                result => return result,
            },
        };
        let mut refusal = self.refusal(sign);
        if self.lost_its_clients(cx).await? {
            refusal.reason += &format!(". {}", outcome(cx, &self.old, &self.operation).await);
        }
        Err(Error::Halted { next: self.id().to_owned(), refusals: vec![refusal] })
    }
}
