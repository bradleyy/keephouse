//! What somebody made on one server and nowhere else.

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::event::Event;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeId, NodeState, Phase, Refusal, Result, Role};
use keephouse_schema::{Inventory, Kind, Object, Secrets, Stored};
use tokio::time::sleep;

use crate::begin::OperationId;
use crate::steps::{SECOND, blocked_by};

/// Refuses early when the node has a user, a view, a function or anything else made with SQL that no other
/// server has. `CheckRemovable` looks only at rows.
///
/// The tables themselves are not compared here. Two servers may have a view of one name with different
/// queries, and nobody can tell which is the right one, so the operator only hears of it.
pub(super) struct CheckOnlyHere {
    node: NodeId,
    name: String,
    operation: OperationId,
    policy: RemovalPolicy,
}

const RULE: &str = "only-on-node";
/// How many names fit into a message.
const NAMES: usize = 20;

impl CheckOnlyHere {
    pub fn new(node: &Node, operation: &OperationId, policy: RemovalPolicy) -> Self {
        Self { node: node.id.clone(), name: node.name.clone(), operation: operation.clone(), policy }
    }

    async fn refusal(&self, cx: &OpCx, node: &Node, others: &[&Node]) -> Result<Option<Refusal>> {
        let warn = |message| cx.events.emit(Event::Warning { message });
        let name = &node.name;
        let here = match Inventory::read(cx.sql.as_ref(), node, Secrets::Send).await {
            Ok(here) => here,
            Err(error) if self.policy.accept_unknown_parts => {
                warn(format!(
                    "nobody can say whether {name} has users, views or functions of its own: {}",
                    brief(error)
                ));
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let others = join_all(others.iter().map(|other| Inventory::read(cx.sql.as_ref(), other, Secrets::Send))).await;
        let (others, mut silent): (Vec<_>, Vec<_>) = others.into_iter().partition(Result::is_ok);
        let others: Vec<Inventory> = others.into_iter().flatten().collect();
        if others.is_empty()
            && let Some(Err(error)) = silent.pop()
        {
            return Err(error);
        }

        let differs = different(&here, &others);
        if !differs.is_empty() {
            warn(format!(
                "these are not the same on {name} as on the others of its shard, and what {name} has goes with it: {}",
                list(differs)
            ));
        }
        let only = only_here(&here, &others);
        if only.is_empty() {
            return Ok(None);
        }
        let only = list(only);
        if self.policy.accept_unreplicated_loss {
            warn(format!("only {name} has these, and they are lost with it: {only}"));
            return Ok(None);
        }
        Ok(Some(Refusal::new(RULE, format!("no other server has these, which are on {name}: {only}")).with_fix(
            format!(
                "Create on another server what is still needed, and drop it on {name}. If you give up all of it, pass \
                 --accept-unreplicated-loss"
            ),
        )))
    }

    async fn look(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let Some(node) = topology.nodes.iter().find(|n| n.id == self.node) else { return Ok(StepState::Done) };
        // Once it is off the lists, what is dropped everywhere else stays on it.
        if node.phase == Phase::Retiring && self.operation.owns(node) {
            return Ok(StepState::Done);
        }
        if node.state == NodeState::Terminated {
            let name = &node.name;
            let message =
                format!("users, views and functions that somebody made on {name} alone are gone with its machine");
            cx.events.emit(Event::Warning { message });
            return Ok(StepState::Done);
        }
        let others = topology.with_role(Role::Server).filter(|n| n.phase == Phase::Active && n.id != node.id);
        let others: Vec<_> = others.filter(|n| n.state == NodeState::Running).collect();
        match self.refusal(cx, node, &others).await {
            Ok(None) => Ok(StepState::Done),
            Ok(Some(refusal)) => Ok(StepState::Blocked(vec![refusal])),
            Err(Error::Refused(refusals)) => Ok(StepState::Blocked(refusals)),
            Err(error) => Err(error),
        }
    }
}

/// Objects that are on this server's disk and on no other server.
fn only_here<'a>(here: &'a Inventory, others: &[Inventory]) -> Vec<&'a Object> {
    let is_lost = |object: &&Object| {
        // An inner table belongs to a view that is in the list.
        object.stored != Stored::InKeeper
            && object.key.kind != Kind::InnerTable
            && others.iter().all(|other| other.get(&object.key).is_none())
    };
    let mut lost: Vec<_> = here.objects.iter().filter(is_lost).collect();
    // A user and its grants, but the user first.
    lost.sort_by_key(|object| object.key.kind == Kind::Grant);
    lost
}

/// Objects that every other server of the shard defines in another way.
fn different<'a>(here: &'a Inventory, others: &[Inventory]) -> Vec<&'a Object> {
    let peers: Vec<_> = others.iter().filter(|other| other.shard == here.shard).collect();
    let is_different = |object: &&Object| {
        let mut theirs = peers.iter().filter_map(|peer| peer.get(&object.key)).peekable();
        theirs.peek().is_some() && theirs.all(|other| other.normalized != object.normalized)
    };
    here.objects.iter().filter(is_different).collect()
}

fn list(objects: Vec<&Object>) -> String {
    let mut names: Vec<_> = objects.iter().take(NAMES).map(|object| object.key.to_string()).collect();
    if objects.len() > NAMES {
        names.push(format!("and {} more", objects.len() - NAMES));
    }
    names.join(", ")
}

#[async_trait]
impl Step for CheckOnlyHere {
    fn id(&self) -> &'static str {
        "check-only-here"
    }

    fn title(&self) -> String {
        format!("Check that nothing was made on {} alone", self.name)
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        // An `ON CLUSTER` statement makes a table on one server a moment before the others.
        for _ in 0..3 {
            let found = self.look(cx).await?;
            if !blocked_by(&found).iter().any(|refusal| refusal.rule == RULE) {
                return Ok(found);
            }
            sleep(SECOND).await;
        }
        self.look(cx).await
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Ok(())
    }
}
