//! Tables that a server should have before it is restarted.

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Topology};
use keephouse_server::system::{self, Replica};
use tokio::time::sleep;

use super::SECOND;
use crate::observe::{shard_peers, unlike_replicas};
use crate::steps::Target;

/// A server gets its clients back when it is like its peers. What it lacked before the restart would have to be
/// left out of that, and then nobody could tell whether the restart has lost it a table.
pub(super) async fn lacking(cx: &OpCx, topology: &Topology, node: &Node) -> Result<Option<Refusal>> {
    let sql = cx.sql.as_ref();
    let mut peers = shard_peers(topology, node);
    peers.retain(|peer| peer.state == NodeState::Running);
    let name = &node.name;
    if !system::sees_every_table(sql, node).await? {
        let reason = format!(
            "the ClickHouse user of keephouse may not see every table on {name}, so nobody could tell after the restart \
             whether it has all of them"
        );
        return Ok(Some(Refusal::new("tables-hidden", reason).with_fix("Give that user the right to see all tables")));
    }
    let own = system::replicas(sql, node).await?;
    // Another check asks for the health of the peers. Here, those that answer count.
    let answers = join_all(peers.iter().map(|peer| system::replicas(sql, peer))).await;
    let theirs: Vec<_> =
        peers.iter().zip(answers).filter_map(|(peer, theirs)| Some((peer.name.as_str(), theirs.ok()?))).collect();
    let mut why = unshared(&own, &theirs);
    if why.is_empty() {
        return Ok(None);
    }
    let more = why.len().saturating_sub(5);
    why.truncate(5);
    let more = if more > 0 { format!(", and {more} more") } else { String::new() };
    let reason = format!(
        "{name} does not share all tables with its shard, so nobody could tell after a restart whether it is complete: \
         {}{more}",
        why.join("; ")
    );
    let fix = format!("Create them on {name} as they are on the other servers of the shard, or drop them there");
    Ok(Some(Refusal::new("tables-missing", reason).with_fix(fix)))
}

/// The replicated tables of its peers that a server does not share with them, and why.
fn unshared(own: &[Replica], peers: &[(&str, Vec<Replica>)]) -> Vec<String> {
    let unlike = unlike_replicas(own, peers.iter().map(|(peer, theirs)| (*peer, theirs.as_slice())));
    let mut why: Vec<_> = unlike.into_values().collect();
    for (peer, theirs) in peers {
        // A peer without Keeper knows of nobody.
        for theirs in theirs.iter().filter(|theirs| theirs.total_replicas > 0) {
            let same = own.iter().find(|own| own.zookeeper_path == theirs.zookeeper_path);
            if same.is_some_and(|own| !theirs.replica_is_active.contains_key(&own.replica_name)) {
                let (database, table) = (&theirs.database, &theirs.table);
                why.push(format!("{peer} does not know this node as a replica of {database}.{table}"));
            }
        }
    }
    why
}

/// The same right before a server goes out of service. Meanwhile somebody may have made a table.
pub(super) struct HasTables {
    id: String,
    target: Target,
}

impl HasTables {
    pub fn new(target: &Target) -> Self {
        Self { id: format!("check-tables:{}", target.name()), target: target.clone() }
    }
}

#[async_trait]
impl Step for HasTables {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Check that {} has every table of its shard", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let mut looks = 0;
        loop {
            let topology = cx.cloud.topology(&cx.cluster).await?;
            let node = self.target.find(&topology)?;
            let node = node.ok_or_else(|| Error::NotFound(format!("machine `{}`", self.target.name())))?;
            let refusal = lacking(cx, &topology, node).await?;
            looks += 1;
            match refusal {
                None => return Ok(StepState::Done),
                Some(refusal) if looks == 10 => return Ok(StepState::Blocked(vec![refusal])),
                // An ON CLUSTER statement does not reach all servers in the same moment.
                Some(_) => sleep(2 * SECOND).await,
            }
        }
    }

    async fn run(&self, _: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use keephouse_testkit::SimCluster;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_replica_that_its_peer_does_not_know_shares_no_table() {
        let sim = SimCluster::shape(1, 2).table("app.events", 1).build();
        let own = system::replicas(&sim, &sim.node("s1r1")).await.unwrap();
        let mut theirs = system::replicas(&sim, &sim.node("s1r2")).await.unwrap();
        assert_eq!(unshared(&own, &[("s1r2", theirs.clone())]), Vec::<String>::new());
        theirs[0].replica_is_active.remove("s1r1").unwrap();
        let why = ["s1r2 does not know this node as a replica of app.events"];
        assert_eq!(unshared(&own, &[("s1r2", theirs.clone())]), why);
        // The peer has lost Keeper, and that is its own problem.
        theirs[0].total_replicas = 0;
        assert_eq!(unshared(&own, &[("s1r2", theirs)]), Vec::<String>::new());
    }
}
