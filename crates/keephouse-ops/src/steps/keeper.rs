//! Members of the Keeper ensemble.
//!
//! Keeper answers `OK` to changes that it drops and to changes that destroy its quorum. So every
//! change is checked before, and looked up in the member list after. The answer proves nothing.

use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::exec::Script;
use keephouse_core::guard::permit_keeper_change;
use keephouse_core::keeper::Member;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Role, Topology};
use keephouse_keeper::{Ensemble, caught_up};
use keephouse_server::system::{self, Replica};
use tokio::time::timeout;

use super::{MINUTE, SECOND, Target, done_when, refusals_of, still_ours, until};
use crate::observe::{Activity, Identity, Service, ensemble, identify, keepers, service_state};

/// Between leader and follower. The same port as everywhere in keephouse.
pub(crate) const RAFT_PORT: u16 = 9234;

async fn look(cx: &OpCx) -> Result<(Topology, Ensemble)> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let ensemble = ensemble(cx, &topology).await?;
    Ok((topology, ensemble))
}

fn node_of(topology: &Topology, id: u32) -> Result<Node> {
    let found = keepers(topology).into_iter().find(|n| n.keeper_id == Some(id));
    found.ok_or_else(|| Error::NotFound(format!("the node of Keeper member {id}")))
}

fn keeper_id(node: &Node) -> Result<u32> {
    node.keeper_id.ok_or_else(|| Error::Config(format!("{} has no tag for its Keeper id", node.name)))
}

/// Adds a node to the Keeper ensemble and waits until it has the data.
pub struct AddKeeper {
    id: String,
    target: Target,
}

impl AddKeeper {
    #[must_use]
    pub fn new(target: Target) -> Self {
        Self { id: format!("add-keeper:{}", target.name()), target }
    }
}

fn refuse_add(ensemble: &Ensemble, id: u32, host: &str) -> Vec<Refusal> {
    let taken = |m: &&Member| m.id == id || m.host == host;
    let mut refusals: Vec<_> = ensemble
        .members
        .iter()
        .filter(taken)
        .map(|m| {
            Refusal::new("keeper-id-taken", format!("Keeper member {} is on host {} already", m.id, m.host))
                .with_fix("Give the new member an id that was never used, or remove the old member first")
        })
        .collect();
    let voters = ensemble.members.iter().filter(|m| m.votes).count();
    // The joiner does not count before it has the data. Only a single member cannot go by that rule:
    // two are always both needed.
    if voters > 1 {
        refusals.extend(permit_keeper_change(voters + 1, ensemble.up.len()).err());
    }
    refusals
}

#[async_trait]
impl Step for AddKeeper {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Add {} to Keeper", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        32 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let (topology, ensemble) = match refusals_of(look(cx).await)? {
            Ok(seen) => seen,
            Err(refusals) => return Ok(StepState::Blocked(refusals)),
        };
        let node = self.target.find(&topology)?.ok_or_else(|| self.target.missing())?;
        let id = keeper_id(node)?;
        if ensemble.members.iter().any(|m| m.id == id && m.host == node.host) {
            return Ok(done_when(ensemble.up.contains(&id)));
        }
        let refusals = refuse_add(&ensemble, id, &node.host);
        Ok(if refusals.is_empty() { StepState::Ready } else { StepState::Blocked(refusals) })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let (topology, _) = look(cx).await?;
        let node = self.target.find(&topology)?.ok_or_else(|| self.target.missing())?.clone();
        let member = Member { id: keeper_id(&node)?, host: node.host.clone(), raft_port: RAFT_PORT, votes: true };
        until(cx, &self.id, &format!("Keeper to accept {}", node.name), (10 * MINUTE, 2 * SECOND), || async {
            let (topology, ensemble) = look(cx).await?;
            if ensemble.members.iter().any(|m| m.id == member.id && m.host == member.host) {
                return Ok(vec![]);
            }
            let refusals = refuse_add(&ensemble, member.id, &member.host);
            if !refusals.is_empty() {
                return Err(Error::Halted { next: self.id.clone(), refusals });
            }
            let leader = node_of(&topology, ensemble.leader)?;
            let asked = cx.keeper.request_add(&leader, &member, &node).await;
            // An add that a dead run asked for may be on its way, and then the node counts as one that belongs to
            // an ensemble already. One whose member did not listen yet is dropped after an `OK`, and asked again.
            let listed = wait_listed(cx, &self.id, &leader, member.id, true).await;
            match asked {
                Err(Error::Refused(refusals)) if listed.is_err() => {
                    Err(Error::Halted { next: self.id.clone(), refusals })
                }
                Err(error) if listed.is_err() => Err(error),
                _ => listed.map(|()| vec![]),
            }
        })
        .await?;
        let (topology, ensemble) = look(cx).await?;
        let index = cx.keeper.status(&node_of(&topology, ensemble.leader)?).await?.last_committed;
        until(cx, &self.id, &format!("Keeper on {} to get the data", node.name), (20 * MINUTE, SECOND), || async {
            let behind = !caught_up(cx.keeper.as_ref(), &node, index).await?;
            Ok(if behind { vec![format!("it has not reached log index {index}")] } else { vec![] })
        })
        .await
    }
}

/// Wait until the member list has this member, or no longer has it.
async fn wait_listed(cx: &OpCx, step: &str, leader: &Node, id: u32, wanted: bool) -> Result<()> {
    until(cx, step, "the Keeper member list to change", (20 * SECOND, SECOND), || async {
        let members = cx.keeper.members(leader).await?;
        let listed = members.iter().any(|m| m.id == id);
        let word = if listed { "still" } else { "not" };
        Ok(if listed == wanted { vec![] } else { vec![format!("member {id} is {word} in the list")] })
    })
    .await
}

/// Moves the leadership to a member other than `away_from`, so that its stop interrupts nobody.
async fn move_leadership(cx: &OpCx, step: &str, away_from: u32) -> Result<()> {
    until(cx, step, "another Keeper member to lead", (3 * MINUTE, 2 * SECOND), || async {
        let (topology, ensemble) = look(cx).await?;
        if ensemble.leader != away_from {
            return Ok(vec![]);
        }
        let Some(other) = ensemble.up.iter().find(|id| **id != away_from) else {
            return Ok(vec!["no other member is up".into()]);
        };
        // A member that cannot win the vote says nothing, so the next look decides.
        cx.keeper.request_leadership(&node_of(&topology, *other)?).await?;
        Ok(vec![format!("member {other} was asked to lead")])
    })
    .await
}

/// Makes sure that a node which is about to stop does not lead the Keeper ensemble.
pub struct MoveLeadership {
    id: String,
    target: Target,
}

impl MoveLeadership {
    #[must_use]
    pub fn new(away_from: Target) -> Self {
        Self { id: format!("move-leadership:{}", away_from.name()), target: away_from }
    }
}

#[async_trait]
impl Step for MoveLeadership {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Let another Keeper member than {} lead", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let (topology, ensemble) = match refusals_of(look(cx).await)? {
            Ok(seen) => seen,
            Err(refusals) => return Ok(StepState::Blocked(refusals)),
        };
        let node = self.target.find(&topology)?;
        let leads = node.and_then(|n| n.keeper_id) == Some(ensemble.leader);
        if leads && ensemble.up.len() < 2 {
            let reason = format!("{} is the only Keeper member that is up", self.target.name());
            return Ok(StepState::Blocked(vec![Refusal::new("keeper-quorum", reason)]));
        }
        Ok(done_when(!leads))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        move_leadership(cx, &self.id, keeper_id(&node)?).await
    }
}

/// Takes a member out of the Keeper ensemble, alive or dead, and stops its process. It is done when
/// every server that answers has found another member.
///
/// Without the stop its clients would look healthy for half a minute, then lose their sessions, and
/// some would connect to it again. The process comes back with the next boot, so a node that stays
/// has to lose its Keeper role as well. Never give its id to a member with an empty disk.
pub struct RemoveKeeper {
    id: String,
    member: u32,
}

impl RemoveKeeper {
    #[must_use]
    pub fn new(member: u32) -> Self {
        Self { id: format!("remove-keeper:{member}"), member }
    }

    /// The machine of the removed member while the process on it runs. One that cannot be asked, or
    /// that nobody can tell from another, is left alone: its clients notice by themselves.
    async fn still_runs(&self, cx: &OpCx, topology: &Topology) -> Option<Node> {
        let node = keepers(topology).into_iter().find(|n| n.keeper_id == Some(self.member))?;
        let state = service_state(cx.exec.as_ref(), &node, Service::Keeper).await.ok()?;
        let runs = matches!(state.activity, Activity::Running | Activity::Starting);
        (runs && identify(cx, topology, &[&node]).await == [Identity::Proven]).then_some(node)
    }

    /// Servers without Keeper, and those that still hang on the removed member. A server that does not
    /// answer is left out: whoever needs it asks it.
    async fn cut_off(&self, cx: &OpCx, topology: &Topology, ensemble: &Ensemble) -> Vec<String> {
        let old = topology.nodes.iter().filter(|n| n.keeper_id == Some(self.member)).map(|n| n.host.as_str());
        let old: Vec<_> = old.filter(|host| ensemble.members.iter().all(|m| m.host != *host)).collect();
        let ask = |node: Node| {
            let old = &old;
            async move {
                let sql = cx.sql.as_ref();
                let replicas = timeout(20 * SECOND, system::replicas(sql, &node)).await.ok()?.ok()?;
                let connected = matches!(
                    timeout(20 * SECOND, system::keeper_connections(sql, &node)).await,
                    Ok(Ok(all)) if all.iter().all(|c| !c.is_expired && !old.contains(&c.host.as_str()))
                );
                let lost = |r: &Replica| r.is_session_expired || r.is_readonly || r.total_replicas == 0;
                (!connected || replicas.iter().any(lost))
                    .then(|| format!("{} has not found another Keeper member yet", node.name))
            }
        };
        let servers = topology.with_role(Role::Server).filter(|n| n.state == NodeState::Running).cloned();
        join_all(servers.map(ask).collect::<Vec<_>>()).await.into_iter().flatten().collect()
    }
}

#[async_trait]
impl Step for RemoveKeeper {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Remove member {} from Keeper and stop it", self.member)
    }

    fn danger(&self) -> Danger {
        Danger::Destructive
    }

    fn timeout(&self) -> Duration {
        15 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(match refusals_of(look(cx).await)? {
            Err(refusals) => StepState::Blocked(refusals),
            Ok((topology, ensemble)) if ensemble.members.iter().all(|m| m.id != self.member) => {
                let is_left = self.still_runs(cx, &topology).await.is_none();
                done_when(is_left && self.cut_off(cx, &topology, &ensemble).await.is_empty())
            }
            Ok((_, ensemble)) => match ensemble.can_remove(self.member) {
                Ok(()) => StepState::Ready,
                Err(refusal) => StepState::Blocked(vec![refusal]),
            },
        })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        until(cx, &self.id, "Keeper to let the member go", (8 * MINUTE, 2 * SECOND), || async {
            let (topology, ensemble) = look(cx).await?;
            if ensemble.members.iter().all(|m| m.id != self.member) {
                return Ok(vec![]);
            }
            if ensemble.leader == self.member {
                move_leadership(cx, &self.id, self.member).await?;
                return Ok(vec!["the leadership has moved".into()]);
            }
            // The other members may have gone down since the last look.
            if let Err(refusal) = ensemble.can_remove(self.member) {
                return Err(super::halt(&self.id, refusal));
            }
            let leader = node_of(&topology, ensemble.leader)?;
            still_ours(cx, &self.id).await?;
            let asked = cx.keeper.request_remove(&leader, self.member).await;
            wait_listed(cx, &self.id, &leader, self.member, false).await?;
            asked.map(|()| vec![])
        })
        .await?;
        until(cx, &self.id, "the servers to find another Keeper member", (6 * MINUTE, SECOND), || async {
            let (topology, ensemble) = look(cx).await?;
            if let Some(node) = self.still_runs(cx, &topology).await {
                let stop = Script::new("stop clickhouse-keeper", "systemctl stop clickhouse-keeper\n");
                let output = cx.exec.run(&node, &stop.with_timeout(3 * MINUTE)).await?;
                if !output.success() {
                    return Ok(vec![format!("Keeper on {} does not stop: {}", node.name, brief(output.stderr))]);
                }
            }
            Ok(self.cut_off(cx, &topology, &ensemble).await)
        })
        .await
    }
}
