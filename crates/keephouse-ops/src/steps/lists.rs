//! The lists of servers and Keeper nodes that every node has in its configuration.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use async_trait::async_trait;
use keephouse_bootstrap::{Layout, NodeFile};
use keephouse_core::exec::Script;
use keephouse_core::keeper::Member;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Node, NodeId, NodeState, Phase, Refusal, Result, Role};
use keephouse_server::system::{self, ClusterMember};
use sha2::{Digest, Sha256};

use super::{MINUTE, SECOND, Target, done_when, halt, refusals_of, until};
use crate::observe::ensemble;

/// Hosts of each shard, in the order of ClickHouse's shard numbers.
type Shards = Vec<BTreeSet<String>>;

/// Writes the lists of servers and Keeper nodes on every node, and waits until ClickHouse uses them.
///
/// Servers in service are listed, those that join or leave are not. One that joins under a name that is
/// listed already stays: it took the place of another. The Keeper nodes are those that Keeper itself
/// reports. A list that somebody else keeps up to date is never overwritten: it may hold
/// passwords and certificates that keephouse does not know.
pub struct UpdateClusterLists {
    also: Vec<Target>,
    without: Vec<NodeId>,
}

impl UpdateClusterLists {
    #[must_use]
    pub fn new() -> Self {
        Self { also: vec![], without: vec![] }
    }

    /// List this server although it is still joining.
    #[must_use]
    pub fn with(mut self, target: Target) -> Self {
        self.also.push(target);
        self
    }

    /// Leave this server out although it is still in service.
    #[must_use]
    pub fn without(mut self, node: &NodeId) -> Self {
        self.without.push(node.clone());
        self
    }

    async fn plan(&self, cx: &OpCx) -> Result<Lists> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        // A changed file opens the ports of a server that is being emptied, and it does not need it.
        let stays =
            |n: &&Node| n.state == NodeState::Running && n.phase != Phase::Retiring && !self.without.contains(&n.id);
        let mut nodes: Vec<(&Node, Option<Shards>)> = Vec::new();
        for node in topology.live().filter(stays) {
            let uses = if node.has_role(Role::Server) {
                let members = system::clusters(cx.sql.as_ref(), node).await?;
                Some(shards_in_use(&members, &cx.clickhouse_cluster))
            } else {
                None
            };
            nodes.push((node, uses));
        }
        let mut listed: Vec<&Node> = Vec::new();
        for target in &self.also {
            listed.push(target.find(&topology)?.ok_or_else(|| target.missing())?);
        }
        let in_use = nodes.iter().filter(|(n, _)| n.phase == Phase::Active).filter_map(|(_, uses)| uses.as_ref());
        let in_use: BTreeSet<&String> = in_use.flatten().flatten().collect();
        for phase in [Phase::Active, Phase::Joining] {
            for node in topology.with_role(Role::Server).filter(|n| n.phase == phase) {
                let is_in = phase == Phase::Active || in_use.contains(&node.host);
                if is_in && !listed.iter().any(|other| other.host == node.host) {
                    listed.push(node);
                }
            }
        }
        listed.retain(|n| !self.without.contains(&n.id));
        let members: Vec<Member> = ensemble(cx, &topology).await?.members;
        let layout = Layout::new(&cx.clickhouse_cluster, listed.iter().copied(), &members)?;
        Lists::new(cx, nodes, &layout).await
    }
}

impl Default for UpdateClusterLists {
    fn default() -> Self {
        Self::new()
    }
}

/// What every node should have, and what it has.
struct Lists {
    wanted: Shards,
    nodes: Vec<Has>,
}

struct Has {
    node: Node,
    file: NodeFile,
    /// The file is there. Otherwise the lists come from somewhere else.
    managed: bool,
    current: bool,
    /// What the running server uses. `None` for a node that runs only Keeper.
    uses: Option<Shards>,
}

impl Lists {
    async fn new(cx: &OpCx, now: Vec<(&Node, Option<Shards>)>, layout: &Layout) -> Result<Self> {
        let wanted = shards_of(&layout.cluster_file().contents);
        let mut nodes = Vec::new();
        for (node, uses) in now {
            if node.has_role(Role::Server) {
                nodes.push(Has::new(cx, node, layout.cluster_file(), uses).await?);
            }
            if node.has_role(Role::Keeper) {
                nodes.push(Has::new(cx, node, layout.keeper_file(), None).await?);
            }
        }
        Ok(Self { wanted, nodes })
    }

    /// What is not as it should be yet.
    fn missing(&self) -> Vec<String> {
        let mut missing = Vec::new();
        for has in &self.nodes {
            if has.managed && !has.current {
                missing.push(format!("{} has an old {}", has.node.name, has.file.path));
            }
            // The order gives the shard numbers, and a wrong number sends rows to a wrong shard.
            if has.uses.as_ref().is_some_and(|uses| *uses != self.wanted) {
                missing.push(format!("{} uses other lists: {:?}", has.node.name, has.uses.as_ref().unwrap_or(&vec![])));
            }
        }
        missing
    }

    fn refusals(&self) -> Vec<Refusal> {
        let mut refusals = Vec::new();
        for has in &self.nodes {
            let Some(uses) = &has.uses else { continue };
            if !has.managed && *uses != self.wanted {
                let shards = self.wanted.iter().map(|hosts| hosts.iter().cloned().collect::<Vec<_>>().join(", "));
                refusals.push(
                    Refusal::new(
                        "unmanaged-lists",
                        format!("the servers in remote_servers on {} were not listed by keephouse", has.node.name),
                    )
                    .with_fix(format!(
                        "Change them where you keep the configuration, then run the command again. The shards should \
                         be: {}",
                        shards.collect::<Vec<_>>().join(" | ")
                    )),
                );
            }
            // Shards may be added or removed at the end. Any other change gives rows a new home.
            let moved = uses.iter().zip(&self.wanted).position(|(now, then)| now.is_disjoint(then));
            let known = refusals.iter().any(|r: &Refusal| r.rule == "shard-numbers");
            if let Some(at) = moved.filter(|_| has.managed && !known) {
                let reason =
                    format!("shard number {} would change from {:?} to {:?}", at + 1, uses[at], self.wanted[at]);
                refusals.push(
                    Refusal::new("shard-numbers", reason)
                        .with_fix("Name shards so that a new one sorts last, and remove only the last one"),
                );
            }
        }
        refusals
    }
}

impl Has {
    async fn new(cx: &OpCx, node: &Node, file: NodeFile, uses: Option<Shards>) -> Result<Self> {
        let script = Script::new("compare a configuration file", format!("sha256sum {}\nexit 0\n", file.path));
        let output = cx.exec.run(node, &script).await?;
        let found = output.stdout.split_whitespace().next();
        // Missing and unreadable look the same, and root can read everything.
        if found.is_none() && !output.stderr.contains("No such file") {
            return Err(Error::Exec {
                node: node.name.clone(),
                status: output.status.to_string(),
                stderr: format!("cannot read {}: {}", file.path, output.stderr.trim()),
            });
        }
        let hash = Sha256::digest(&file.contents).iter().fold(String::new(), |mut hex, byte| {
            // A write to a String cannot fail.
            let _ = write!(hex, "{byte:02x}");
            hex
        });
        Ok(Self { node: node.clone(), managed: found.is_some(), current: found == Some(&hash), uses, file })
    }
}

/// The hosts in a rendered file, shard by shard.
fn shards_of(file: &str) -> Shards {
    let servers = file.split("</remote_servers>").next().unwrap_or_default();
    let hosts = |shard: &str| {
        let after = shard.split("<host>").skip(1);
        after.filter_map(|text| text.split_once("</host>")).map(|(host, _)| host.to_owned()).collect()
    };
    servers.split("<shard>").skip(1).map(hosts).collect()
}

fn shards_in_use(members: &[ClusterMember], cluster: &str) -> Shards {
    let mut shards = Shards::new();
    for member in members.iter().filter(|m| m.cluster == cluster) {
        let at = member.shard_num.saturating_sub(1) as usize;
        if shards.len() <= at {
            shards.resize(at + 1, BTreeSet::new());
        }
        shards[at].insert(member.host_name.clone());
    }
    shards
}

#[async_trait]
impl Step for UpdateClusterLists {
    fn id(&self) -> &'static str {
        "update-cluster-lists"
    }

    fn title(&self) -> String {
        "Update the lists of servers and Keeper nodes on every node".into()
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let lists = match refusals_of(self.plan(cx).await)? {
            Ok(lists) => lists,
            Err(refusals) => return Ok(StepState::Blocked(refusals)),
        };
        let refusals = lists.refusals();
        if !refusals.is_empty() {
            return Ok(StepState::Blocked(refusals));
        }
        Ok(done_when(lists.missing().is_empty()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        until(cx, self.id(), "every server to use the new lists", (5 * MINUTE, 3 * SECOND), || async {
            let lists = self.plan(cx).await?;
            if let Some(refusal) = lists.refusals().into_iter().next() {
                return Err(halt(self.id(), refusal));
            }
            for Has { node, file, uses, .. } in lists.nodes.iter().filter(|has| has.managed && !has.current) {
                // It is about Keeper, which goes on running.
                if uses.is_none() {
                    cx.keeper.remember_settings(node).await?;
                }
                cx.exec.put_file(node, file.path, file.contents.as_bytes(), file.mode, file.owner).await?;
            }
            Ok(lists.missing())
        })
        .await
    }
}
