//! Client traffic from the load balancer.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::cloud::Traffic;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Node, NodeState, Phase, Refusal, Result, Role, Topology};

use super::{MINUTE, Target, done_when, leaving, ready_unless};
use crate::begin::OperationId;

/// Takes a server out of client traffic and waits for its connections to drain.
pub struct LeaveTraffic {
    id: String,
    target: Target,
    operation: OperationId,
}

impl LeaveTraffic {
    #[must_use]
    pub fn new(target: Target, operation: &OperationId) -> Self {
        Self { id: format!("leave-traffic:{}", target.name()), target, operation: operation.clone() }
    }
}

/// Refuses to take clients away from the only server that serves them. A cluster of one server has no choice,
/// and one without a load balancer has nothing to take away.
pub(crate) async fn last_in_traffic(cx: &OpCx, topology: &Topology, node: &Node) -> Result<Option<Refusal>> {
    let others: Vec<_> = topology.with_role(Role::Server).filter(|n| n.id != node.id).collect();
    // One that joins is no choice before it serves: it may be there to take the place of this one.
    if others.iter().all(|n| n.phase == Phase::Joining) {
        return Ok(None);
    }
    for other in others.into_iter().filter(|n| n.state == NodeState::Running) {
        let traffic = cx.cloud.traffic(&other.id).await?;
        if traffic.serves() || traffic == Traffic::NoLoadBalancer {
            return Ok(None);
        }
    }
    let reason = format!("no server but {} gets client traffic", node.name);
    Ok(Some(Refusal::new("last-in-traffic", reason).with_fix("Put another server into traffic first")))
}

#[async_trait]
impl Step for LeaveTraffic {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Take {} out of client traffic", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Disruptive
    }

    fn timeout(&self) -> Duration {
        20 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        // One that hangs should lose its clients all the more.
        if leaving(cx, &self.target, &self.operation).await?.is_err_and(|state| state == StepState::Done) {
            return Ok(StepState::Done);
        }
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let Some(node) = self.target.find(&topology)? else { return Ok(StepState::Done) };
        match cx.cloud.traffic(&node.id).await {
            Ok(traffic) if traffic.left() => Ok(StepState::Done),
            Err(Error::NotFound(_)) => Ok(StepState::Done),
            // New clients do not reach it as it is. What is left is to wait for the last ones.
            Ok(Traffic::Draining) => Ok(StepState::Ready),
            Ok(_) => Ok(ready_unless(last_in_traffic(cx, &topology, node).await?.into_iter().collect())),
            Err(error) => Err(error),
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        cx.cloud.detach_traffic(&node.id, 15 * MINUTE).await
    }
}

/// Puts a server into client traffic. [`super::WaitReady`] must come before it.
pub struct JoinTraffic {
    id: String,
    target: Target,
}

impl JoinTraffic {
    #[must_use]
    pub fn new(target: Target) -> Self {
        Self { id: format!("join-traffic:{}", target.name()), target }
    }
}

#[async_trait]
impl Step for JoinTraffic {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Put {} into client traffic", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        20 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        Ok(done_when(cx.cloud.traffic(&node.id).await?.joined()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        cx.cloud.attach_traffic(&node.id, 15 * MINUTE).await
    }
}
