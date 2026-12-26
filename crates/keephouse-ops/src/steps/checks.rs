//! Checks before anything changes.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::Event;
use keephouse_core::guard::{RemovalPolicy, permit_data_loss_of};
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Node, NodeId, NodeState, OLDEST_SUPPORTED, Phase, Refusal, Result, Role, Topology};
use keephouse_server::system;
use tokio::time::{Instant, sleep};

use super::drain::waiting;
use super::service::backup_running;
use super::{MINUTE, SECOND, Target, blocked_by, done_unless, patiently, refusals_of, service_on};
use crate::begin::OperationId;
use crate::observe::{
    Identity, NodeReport, Service, confirm_target, ensemble, identify, look, observe_removal, or_late, unready_but,
};

/// Refuses to start unless every node that the operation relies on is healthy, supported and the one
/// that its tags say.
///
/// Nodes that carry the operation's id are left out, so an interrupted operation can go on. So is the
/// node that is about to go out of service: it may be the one that is broken. But when it answers, its
/// version has to be a supported one too.
///
/// Servers lose Keeper for a moment when one of its members stops or their lists change, and an
/// operation does both. So it looks again for a minute before it calls a node ill.
pub struct CheckFit {
    id: String,
    operation: OperationId,
    target: Option<Target>,
    leaving: Vec<u32>,
    may_be_ill: bool,
}

/// Refusals that can go away by themselves within seconds.
const PASSING: [&str; 5] = ["node-not-ready", "identity-unknown", "keeper-quorum", "keeper-member-down", "ddl-unknown"];

impl CheckFit {
    /// Every node has to be fit. Done, without a look, once every server carries this operation's id: then it
    /// is at work everywhere, and finds its own traces.
    #[must_use]
    pub fn all(operation: &OperationId) -> Self {
        let id = "check-cluster".to_owned();
        Self { id, operation: operation.clone(), target: None, leaving: vec![], may_be_ill: false }
    }

    /// Every node but this one has to be fit.
    #[must_use]
    pub fn without(operation: &OperationId, target: &Target) -> Self {
        let id = format!("check-cluster:{}", target.name());
        Self { id, target: Some(target.clone()), ..Self::all(operation) }
    }

    /// The operation takes these members out of Keeper, so it does not matter whether they are up. The
    /// member on the target and those on nodes with the operation's id are known without this.
    #[must_use]
    pub fn with_leaving(mut self, members: impl IntoIterator<Item = u32>) -> Self {
        self.leaving.extend(members);
        self
    }

    /// Go on, with a warning, although another machine or Keeper member is down too. For the removal of a dead
    /// node, which takes nothing away from the others: when two are dead, one of them has to go first, and the
    /// guards of the later steps count who is left.
    #[must_use]
    pub fn despite_dead_nodes(mut self) -> Self {
        self.may_be_ill = true;
        self
    }

    /// Whether this is the machine that the operation has destroyed. Providers list it for a while.
    fn is_gone(&self, node: &Node) -> bool {
        node.state == NodeState::Terminated
            && matches!(&self.target, Some(Target::Machine { id, .. }) if *id == node.id)
    }

    /// The operation has marked every server.
    fn is_everywhere(&self, topology: &Topology) -> bool {
        let mut servers = topology.with_role(Role::Server).peekable();
        self.target.is_none() && servers.peek().is_some() && servers.all(|node| self.operation.owns(node))
    }

    async fn refusals(&self, cx: &OpCx) -> Result<Vec<Refusal>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        if self.is_everywhere(&topology) {
            return Ok(vec![]);
        }
        let target = match &self.target {
            Some(target) => target.find(&topology)?,
            None => None,
        };
        let away: Vec<&NodeId> =
            topology.live().filter(|n| self.operation.owns(n)).chain(target).map(|n| &n.id).collect();
        let nodes: Vec<&Node> = topology.live().filter(|n| !away.contains(&&n.id)).collect();
        let (running, down): (Vec<&Node>, Vec<&Node>) = nodes.iter().partition(|n| n.state == NodeState::Running);
        let mut refusals: Vec<_> = down
            .iter()
            .map(|n| {
                Refusal::new("node-not-running", format!("the machine of {} is {:?}", n.name, n.state))
                    .with_fix("Start it, or remove the node first")
            })
            .collect();

        let (identities, reports) = tokio::join!(identify(cx, &topology, &running), look(cx, &running));
        for (node, identity) in running.iter().zip(identities) {
            refusals.extend(match identity {
                Identity::Proven => None,
                Identity::Mismatch(why) => Some(
                    Refusal::new(
                        "wrong-machine",
                        format!("{} ({}) is not what its tags say: {why}", node.name, node.id),
                    )
                    .with_fix("Correct the tags of the machines"),
                ),
                Identity::Unknown(why) => {
                    Some(Refusal::new("identity-unknown", format!("{} cannot be identified: {why}", node.name)))
                }
            });
        }
        let lost_shard = topology.nodes.iter().find(|n| self.is_gone(n)).and_then(|n| n.shard.as_ref());
        for report in &reports {
            refusals.extend(old_version(report));
            let same_shard = |other: &&NodeReport| {
                other.node.id != report.node.id && report.node.shard.is_some() && other.node.shard == report.node.shard
            };
            let peers: Vec<_> = reports.iter().filter(same_shard).collect();
            // The peers of a dead node wait for a part that only it had. That ends only some time after
            // Keeper has forgotten it, and must not keep the operation from getting there.
            let its_peer = lost_shard.is_some() && report.node.shard.as_ref() == lost_shard;
            let why = unready_but(report, &peers, |replica| {
                self.target.is_some() && (its_peer || replica.replica_is_active.values().any(|active| !active))
            });
            if !why.is_empty() {
                let reason = format!("{} is not healthy: {}", report.node.name, why.join("; "));
                refusals.push(Refusal::new("node-not-ready", reason).with_fix("Repair it or wait for it first"));
            }
        }
        refusals.extend(self.keeper(cx, &topology, &away).await?);
        refusals.extend(busy_cluster(cx, &running, &away, &topology).await?);
        if let Some(node) = target.filter(|n| n.state == NodeState::Running && n.phase == Phase::Active) {
            let own = [node];
            let (mistaken, reports) = tokio::join!(tags_of_target(cx, &topology, node), look(cx, &own));
            refusals.extend(mistaken);
            refusals.extend(reports.iter().filter_map(old_version));
        }
        Ok(refusals)
    }

    /// Every Keeper member has to take part, except those that the operation works on.
    async fn keeper(&self, cx: &OpCx, topology: &Topology, away: &[&NodeId]) -> Result<Vec<Refusal>> {
        let ensemble = match refusals_of(ensemble(cx, topology).await)? {
            Ok(ensemble) => ensemble,
            Err(refusals) => return Ok(refusals),
        };
        let excused = |id: u32| {
            let is_its = |n: &&Node| n.keeper_id == Some(id) && (away.contains(&&n.id) || self.is_gone(n));
            self.leaving.contains(&id) || topology.nodes.iter().any(|n| is_its(&n))
        };
        let down = ensemble.down.iter().filter(|(id, _)| !excused(**id));
        Ok(down
            .map(|(id, why)| {
                Refusal::new("keeper-member-down", format!("Keeper member {id} does not take part: {why}"))
                    .with_fix("Bring it back, or remove it from Keeper if it is gone for good")
            })
            .collect())
    }
}

/// The target itself may be ill, but it must be the node that the operator means.
async fn tags_of_target(cx: &OpCx, topology: &Topology, node: &Node) -> Vec<Refusal> {
    let refusals = confirm_target(cx, topology, node).await;
    // The others have been identified above, with the same words.
    refusals.into_iter().filter(|r| r.rule == "wrong-machine").collect()
}

fn old_version(report: &NodeReport) -> Option<Refusal> {
    let facts = report.facts()?;
    let (major, minor) = OLDEST_SUPPORTED;
    let supported = facts.version().is_some_and(|version| version >= OLDEST_SUPPORTED);
    (!supported).then(|| {
        let reason = format!("{} runs ClickHouse {}", report.node.name, facts.server.version);
        Refusal::new("old-version", reason).with_fix(format!("keephouse changes only {major}.{minor} and newer"))
    })
}

/// Statements and copies that would hang or break when a node goes away.
async fn busy_cluster(cx: &OpCx, running: &[&Node], away: &[&NodeId], topology: &Topology) -> Result<Vec<Refusal>> {
    let mut refusals = Vec::new();
    let servers: Vec<_> = running.iter().filter(|n| n.has_role(Role::Server)).collect();
    if servers.is_empty() && topology.with_role(Role::Server).all(|n| away.contains(&&n.id)) {
        // No statement can wait for a server but for those that the operation works on.
        return Ok(refusals);
    }
    // A server that does not answer has been refused above.
    let mut tasks = None;
    for server in &servers {
        if let Ok(found) = system::unfinished_ddl(cx.sql.as_ref(), server).await {
            tasks = Some(found);
            break;
        }
    }
    let Some(tasks) = tasks else {
        return Ok(vec![Refusal::new("ddl-unknown", "no server says whether an ON CLUSTER statement is running")]);
    };
    // A host that is away cannot run its share, and entries for hosts that left stay for days.
    let expected = |host: &str| topology.live().any(|n| n.host == host && !away.contains(&&n.id));
    let waiting = tasks.iter().filter(|t| t.status != "Finished" && t.exception_code == 0 && expected(&t.host));
    refusals.extend(waiting.map(|t| {
        Refusal::new("ddl-running", format!("an ON CLUSTER statement has not finished on {} ({})", t.host, t.entry))
            .with_fix("Wait until it has finished")
    }));
    for server in servers {
        if let Ok(running) = backup_running(cx, server).await {
            refusals.extend(running);
        }
    }
    Ok(refusals)
}

#[async_trait]
impl Step for CheckFit {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        "Check that the rest of the cluster is healthy".into()
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        5 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let deadline = Instant::now() + MINUTE;
        let mut told = false;
        loop {
            let mut refusals = self.refusals(cx).await?;
            if self.may_be_ill {
                let is_dead = |r: &Refusal| ["keeper-member-down", "node-not-running"].contains(&r.rule.as_str());
                let (dead, others): (Vec<_>, Vec<_>) = refusals.into_iter().partition(is_dead);
                refusals = others;
                for refusal in dead.iter().filter(|_| refusals.is_empty()) {
                    cx.events.emit(Event::Warning { message: format!("going on although {}", refusal.reason) });
                }
            }
            let may_pass = refusals.iter().all(|r| PASSING.contains(&r.rule.as_str()));
            if refusals.is_empty() || !may_pass || Instant::now() >= deadline {
                return Ok(done_unless(refusals));
            }
            if !told {
                let why = refusals.iter().map(|r| r.reason.as_str()).collect::<Vec<_>>().join("; ");
                let message = format!("looking again for a minute, because {why}");
                cx.events.emit(Event::StepProgress { step: self.id().to_owned(), message });
                told = true;
            }
            sleep(3 * SECOND).await;
        }
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Ok(())
    }
}

/// Refuses early when the node holds something that would be lost with it, before the node is taken
/// out of service. Parts that its peers have not fetched yet and rows that a flush can move do not matter
/// here: [`super::HandOver`] and [`super::Flush`] take care of them.
pub struct CheckRemovable {
    target: Target,
    operation: OperationId,
    policy: RemovalPolicy,
}

impl CheckRemovable {
    #[must_use]
    pub fn new(target: Target, operation: &OperationId, policy: RemovalPolicy) -> Self {
        Self { target, operation: operation.clone(), policy }
    }

    async fn look(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let Some(node) = self.target.find(&topology)? else { return Ok(StepState::Done) };
        if node.phase == Phase::Retiring && self.operation.owns(node) {
            return Ok(StepState::Done);
        }
        // No step after this one gets past a machine that hangs.
        if let Err(refusals) = refusals_of(service_on(cx, &self.target, Service::Server).await)? {
            return Ok(StepState::Blocked(refusals));
        }
        let mut refusals = confirm_target(cx, &topology, node).await;
        match refusals_of(observe_removal(cx, &topology, node, &self.operation, None).await)? {
            Ok(mut seen) => {
                // A silent node has said nothing about what waits on it.
                if !seen.rows_waiting.is_empty() && !self.policy.accept_unreplicated_loss {
                    refusals.extend(waiting(cx, node).await?.refusal(&node.name, true));
                }
                seen.parts_only_here = seen.parts_only_here.map(|_| 0);
                seen.rows_waiting.clear();
                let lost = permit_data_loss_of(&seen, &self.policy).err().unwrap_or_default();
                refusals.extend(or_late(lost, &seen, &topology, &self.policy));
            }
            Err(unknown) => refusals.extend(unknown),
        }
        Ok(done_unless(refusals))
    }
}

#[async_trait]
impl Step for CheckRemovable {
    fn id(&self) -> &'static str {
        "check-removable"
    }

    fn title(&self) -> String {
        format!("Check that nothing is lost with {}", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        patiently(cx, self.id(), || self.look(cx), blocked_by).await
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Ok(())
    }
}
