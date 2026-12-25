//! The Keeper nodes that servers use, when one joins or leaves.

use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::Event;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Node, NodeState, Phase, Refusal, Result, Role, Topology};

use super::{Target, UpdateClusterLists, wait};
use crate::observe::ensemble;

pub(crate) const HOSTS_LABEL: &str = "look at the list of Keeper nodes";

/// The server reads a changed file within seconds.
const RELOAD: Duration = Duration::from_secs(60);

/// [`UpdateClusterLists`], and then a look at the Keeper nodes that each server really uses.
///
/// A list that the operator keeps in a file of their own is not overwritten, and the shared step looks only at
/// the servers in it. A server that goes on to use a Keeper node which is gone, or never hears of a new one,
/// loses Keeper some day when the others are fine.
pub struct UpdateLists {
    update: UpdateClusterLists,
    changes: Vec<Change>,
    /// The operator has heard of a list that cannot be checked.
    warned: OnceLock<()>,
}

/// What happened to the Keeper ensemble.
pub enum Change {
    Joined(Target),
    Left(Box<Node>),
}

impl UpdateLists {
    #[must_use]
    pub fn new(update: UpdateClusterLists, changes: impl IntoIterator<Item = Change>) -> Self {
        Self { update, changes: changes.into_iter().collect(), warned: OnceLock::new() }
    }

    /// The servers that use an old list, with what is wrong about it.
    async fn wrong(&self, cx: &OpCx, topology: &Topology) -> Result<BTreeMap<String, Vec<String>>> {
        let mut nodes = Vec::new();
        for change in &self.changes {
            nodes.push(match change {
                Change::Left(node) => (node.as_ref(), false),
                Change::Joined(target) => (target.find(topology)?.ok_or_else(|| target.missing())?, true),
            });
        }
        let is = |node: &Node, host: &String| node.host == *host || node.address.as_ref() == Some(host);
        let mut wrong: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut unclear: BTreeMap<&String, Vec<String>> = BTreeMap::new();
        for server in topology.with_role(Role::Server) {
            // One that leaves does not need it, and a changed file would open its ports again.
            if server.state != NodeState::Running || server.phase == Phase::Retiring {
                continue;
            }
            let hosts = hosts_in_use(cx, server).await?;
            let knows_others = hosts.iter().any(|host| topology.with_role(Role::Keeper).any(|n| is(n, host)));
            for (node, joined) in &nodes {
                let has_it = hosts.iter().any(|host| is(node, host));
                if *joined && !has_it && !knows_others {
                    unclear.entry(&node.host).or_default().push(format!("{} on {}", hosts.join(", "), server.name));
                } else if *joined != has_it {
                    let what = if *joined { "does not know the Keeper node" } else { "still uses the Keeper node" };
                    wrong.entry(format!("{what} {}", node.host)).or_default().push(server.name.clone());
                }
            }
        }
        // Perhaps one name for all of them. Only the operator can tell where it leads.
        if !unclear.is_empty() && self.warned.set(()).is_ok() {
            for (host, names) in unclear {
                let names = names.join("; ");
                let message =
                    format!("servers reach Keeper by other names ({names}). Make sure that these lead to {host} too");
                cx.events.emit(Event::Warning { message });
            }
        }
        Ok(wrong)
    }

    async fn refusals(&self, cx: &OpCx) -> Result<Vec<Refusal>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let wrong = self.wrong(cx, &topology).await?;
        if wrong.is_empty() {
            return Ok(vec![]);
        }
        let hosts: Vec<_> = ensemble(cx, &topology).await?.members.into_iter().map(|m| m.host).collect();
        let refusal = |(what, servers): (String, Vec<String>)| {
            Refusal::new("keeper-list", format!("{}: the configuration {what}", servers.join(", "))).with_fix(format!(
                "Change <zookeeper> where you keep the configuration, then run the command again. The Keeper nodes are \
                 now: {}",
                hosts.join(", ")
            ))
        };
        Ok(wrong.into_iter().map(refusal).collect())
    }
}

async fn hosts_in_use(cx: &OpCx, server: &Node) -> Result<Vec<String>> {
    let output = cx.exec.run(server, &Script::new(HOSTS_LABEL, include_str!("keeper_hosts.sh"))).await?;
    let lines: Vec<_> = output.stdout.lines().collect();
    match lines.as_slice() {
        [hosts @ .., "end"] if output.success() && !hosts.is_empty() => {
            Ok(hosts.iter().filter_map(|line| line.strip_prefix("host ")).map(ToOwned::to_owned).collect())
        }
        _ => Err(Error::Exec {
            node: server.name.clone(),
            status: output.status.to_string(),
            stderr: format!("cannot read which Keeper nodes ClickHouse uses: {}", output.stderr.trim()),
        }),
    }
}

#[async_trait]
impl Step for UpdateLists {
    fn id(&self) -> &str {
        self.update.id()
    }

    fn title(&self) -> String {
        self.update.title()
    }

    fn danger(&self) -> Danger {
        self.update.danger()
    }

    fn timeout(&self) -> Duration {
        self.update.timeout() + RELOAD
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(match self.update.state(cx).await? {
            StepState::Ready => StepState::Ready,
            // One change of the configuration for both.
            StepState::Blocked(mut refusals) => {
                refusals.extend(self.refusals(cx).await?);
                StepState::Blocked(refusals)
            }
            StepState::Done if self.refusals(cx).await?.is_empty() => StepState::Done,
            StepState::Done => StepState::Ready,
        })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        self.update.run(cx).await?;
        let look = async || Ok(self.refusals(cx).await?.into_iter().map(|refusal| refusal.reason).collect());
        if wait(cx, self.id(), RELOAD, look).await.is_empty() {
            return Ok(());
        }
        match self.refusals(cx).await? {
            refusals if refusals.is_empty() => Ok(()),
            refusals => Err(Error::Halted { next: self.id().to_owned(), refusals }),
        }
    }
}
