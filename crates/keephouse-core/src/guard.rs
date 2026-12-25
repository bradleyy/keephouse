//! The rules that stop an operation from losing data or quorum.
//!
//! These are pure functions over observed state, so each rule has a unit test. The only way to
//! obtain a [`RemovalPermit`], and so the only way to terminate a node, is [`permit_removal`].

use std::time::Duration;

use crate::error::Refusal;
use crate::moment::Moment;
use crate::node::{ClusterName, NodeId};

/// How long an observation stays good enough to act on.
/// Looking at a busy cluster takes up to a minute and a half.
pub const OBSERVATION_TTL: Duration = Duration::from_secs(120);

/// A busy replica that is well reads the shared log at once, but may be a few entries behind at any moment.
pub const MAX_LOG_BEHIND: u64 = 100;

/// One replica of a shard as seen from ClickHouse, not from tags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaObservation {
    pub node: NodeId,
    pub reachable: bool,
    /// Replicated tables in read-only mode.
    pub readonly_tables: u64,
    /// Largest `absolute_delay` over all replicated tables, in seconds. `None` when any table cannot
    /// say, for example because it lost Keeper. That never counts as healthy.
    pub max_delay_secs: Option<u64>,
    /// All that it still waits for is in [`RemovalObservation::parts_peers_still_need`]. Once the operator gives those
    /// up, its delay means nothing: it can only grow. Whoever observes it asks this with the default limit of
    /// [`RemovalPolicy::max_peer_delay_secs`].
    pub waits_only_for_lost_parts: bool,
    /// Most entries of the shared log that a table has not read yet. One that has stopped reading reports a delay of 0,
    /// because it does not know what it misses. `None` when any table cannot say.
    pub max_log_entries_behind: Option<u64>,
    pub queue_size: u64,
    /// Replicated tables this replica holds, out of all of the shard's replicated tables.
    pub replicated_tables: u64,
}

/// What is known about the node that should go, and about what would be left.
#[derive(Debug, Clone)]
pub struct RemovalObservation {
    pub cluster: ClusterName,
    pub node: NodeId,
    /// Cluster name read from the node's own tags just now.
    pub node_cluster_tag: Option<String>,
    /// `true` when the node serves data. The shard rules apply only then.
    pub is_server: bool,
    /// The other replicas of the same shard.
    pub peers: Vec<ReplicaObservation>,
    /// Replicated tables that exist anywhere in the shard.
    pub shard_replicated_tables: u64,
    /// Every query behind this observation ran as a user who may see all tables, on the node and on
    /// its peers. Without that right ClickHouse returns fewer rows and no error, so "no unreplicated
    /// tables" would mean nothing.
    pub sees_every_table: bool,
    /// Data that lives on this node only: tables whose engine does not replicate, detached tables,
    /// and parts somebody detached that no peer has.
    pub unreplicated_tables: Vec<String>,
    /// Rows that are still on their way to other nodes, by table: files that wait in Distributed tables, and
    /// buffers. Waiting or a flush moves them.
    pub rows_waiting: Vec<String>,
    /// Data parts the node holds that no peer has. `None` when the node cannot be asked.
    pub parts_only_here: Option<u64>,
    /// Parts the peers are waiting for that no reachable replica has. Forgetting this node makes
    /// their loss permanent, and the peers would look healthy afterwards.
    pub parts_peers_still_need: Vec<String>,
    /// `true` while the node is still a voting Keeper member.
    pub keeper_member: bool,
    pub observed_at: Moment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemovalPolicy {
    /// Healthy peers that must remain in the shard.
    pub min_healthy_peers: usize,
    pub max_peer_delay_secs: u64,
    /// The operator accepts that a node which cannot be asked may hold parts nobody else has.
    pub accept_unknown_parts: bool,
    /// The operator accepts losing at most this many of the parts that the peers still need.
    pub accept_lost_parts: usize,
    /// The operator accepts losing what is in `unreplicated_tables` and `rows_waiting`.
    pub accept_unreplicated_loss: bool,
}

impl Default for RemovalPolicy {
    fn default() -> Self {
        Self {
            min_healthy_peers: 1,
            max_peer_delay_secs: 60,
            accept_unknown_parts: false,
            accept_lost_parts: 0,
            accept_unreplicated_loss: false,
        }
    }
}

/// Permission to destroy one node. It cannot be built or copied outside this module.
#[derive(Debug)]
pub struct RemovalPermit {
    node: NodeId,
    cluster: ClusterName,
    observed_at: Moment,
}

impl RemovalPermit {
    #[must_use]
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    #[must_use]
    pub fn cluster(&self) -> &ClusterName {
        &self.cluster
    }

    /// Trade the permit for the id to destroy. Providers call this last and send exactly the id it
    /// returns, so an old permit can never reach the provider's API.
    ///
    /// # Errors
    /// When the observation behind the permit is older than [`OBSERVATION_TTL`].
    pub fn redeem(self) -> Result<NodeId, Refusal> {
        fresh(self.observed_at)?;
        Ok(self.node)
    }
}

fn fresh(observed_at: Moment) -> Result<(), Refusal> {
    let age = observed_at.elapsed();
    if age > OBSERVATION_TTL {
        return Err(Refusal::new("stale-observation", format!("the cluster was last checked {}s ago", age.as_secs()))
            .with_fix("Run the command again"));
    }
    Ok(())
}

fn healthy(peer: &ReplicaObservation, seen: &RemovalObservation, policy: &RemovalPolicy) -> bool {
    let lost = seen.parts_peers_still_need.len();
    let given_up = peer.waits_only_for_lost_parts && lost > 0 && lost <= policy.accept_lost_parts;
    peer.reachable
        && peer.readonly_tables == 0
        && peer.max_delay_secs.is_some_and(|delay| delay <= policy.max_peer_delay_secs || given_up)
        && peer.max_log_entries_behind.is_some_and(|behind| behind <= MAX_LOG_BEHIND)
        && peer.replicated_tables >= seen.shard_replicated_tables
}

/// Decide whether the cluster may forget this node's copy of the data.
///
/// Check it before `SYSTEM DROP REPLICA` as well as before destroying the machine: once Keeper has
/// forgotten a replica, parts that only it had are gone even if its disk still exists.
///
/// # Errors
/// Every rule that forbids it, not just the first.
pub fn permit_data_loss_of(seen: &RemovalObservation, policy: &RemovalPolicy) -> Result<(), Vec<Refusal>> {
    let mut no = Vec::new();
    if let Err(stale) = fresh(seen.observed_at) {
        no.push(stale);
    }
    if seen.is_server {
        data_rules(seen, policy, &mut no);
    }
    if no.is_empty() { Ok(()) } else { Err(no) }
}

/// Decide whether a node may be destroyed.
///
/// # Errors
/// Every rule that forbids it, not just the first.
pub fn permit_removal(seen: &RemovalObservation, policy: &RemovalPolicy) -> Result<RemovalPermit, Vec<Refusal>> {
    let mut no = Vec::new();
    if let Err(stale) = fresh(seen.observed_at) {
        no.push(stale);
    }
    if seen.node_cluster_tag.as_deref() != Some(seen.cluster.as_str()) {
        let tag = seen.node_cluster_tag.as_deref().unwrap_or("nothing");
        no.push(
            Refusal::new(
                "wrong-cluster",
                format!("node {} is tagged for `{tag}`, not for cluster `{}`", seen.node, seen.cluster),
            )
            .with_fix("Check --cluster and the cluster tag on the machine"),
        );
    }
    if seen.keeper_member {
        no.push(
            Refusal::new("keeper-member", format!("node {} is still a voting Keeper member", seen.node))
                .with_fix("Move its Keeper membership to another node first"),
        );
    }
    if seen.is_server {
        data_rules(seen, policy, &mut no);
    }
    if no.is_empty() {
        Ok(RemovalPermit { node: seen.node.clone(), cluster: seen.cluster.clone(), observed_at: seen.observed_at })
    } else {
        Err(no)
    }
}

fn data_rules(seen: &RemovalObservation, policy: &RemovalPolicy, no: &mut Vec<Refusal>) {
    let left = seen.peers.iter().filter(|p| healthy(p, seen, policy)).count();
    if left < policy.min_healthy_peers.max(1) {
        no.push(
            Refusal::new(
                "last-healthy-replica",
                format!("only {left} other healthy, caught-up replica(s) of this shard would remain"),
            )
            .with_fix("Add or repair a replica of this shard first"),
        );
    }
    if !seen.sees_every_table {
        no.push(
            Refusal::new("partial-view", "the ClickHouse user may not see every table, so data could be missed")
                .with_fix(
                    "Grant it SHOW TABLES, SHOW COLUMNS ON *.* and SELECT ON system.* on every node of the shard, and drop \
                     row policies on system tables that apply to it",
                ),
        );
    }
    if !seen.unreplicated_tables.is_empty() && !policy.accept_unreplicated_loss {
        no.push(
            Refusal::new(
                "unreplicated-data",
                format!("these tables have rows on this node only: {}", seen.unreplicated_tables.join(", ")),
            )
            .with_fix(
                "Copy or convert the tables. Attach detached parts again, or drop them. ClickHouse sets \
                 a part named clone_... aside when a replica was away for too long, and ignored_... after a server ended \
                 hard. No peer has those in this list: attach one only if nobody dropped or replaced its rows meanwhile. Repair a node that answers but \
                 cannot list its tables. Or pass --accept-unreplicated-loss",
            ),
        );
    }
    if !seen.rows_waiting.is_empty() && !policy.accept_unreplicated_loss {
        no.push(
            Refusal::new(
                "rows-waiting",
                format!("rows in these tables have not reached the other nodes yet: {}", seen.rows_waiting.join(", ")),
            )
            .with_fix(
                "Wait, or send them with SYSTEM FLUSH DISTRIBUTED or, for a Buffer table, OPTIMIZE TABLE. If they can \
                 never arrive, --accept-unreplicated-loss gives them up",
            ),
        );
    }
    let needed = seen.parts_peers_still_need.len();
    if needed > policy.accept_lost_parts {
        let sample = seen.parts_peers_still_need.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
        no.push(
            Refusal::new(
                "parts-peers-need",
                format!("peers still need {needed} part(s) that only this node had: {sample}"),
            )
            .with_fix(format!(
                "Bring the node or its disk back. To give these parts up for good, pass --accept-lost-parts {needed}"
            )),
        );
    }
    match seen.parts_only_here {
        Some(0) => {}
        Some(n) => no.push(
            Refusal::new("parts-only-here", format!("{n} data part(s) exist on this node and on no peer"))
                .with_fix("Wait for the peers to fetch them"),
        ),
        None if policy.accept_unknown_parts => {}
        None => no.push(
            Refusal::new("unknown-parts", "the node cannot be asked whether it holds parts nobody else has")
                .with_fix("If the node is gone for good, pass --accept-unknown-parts"),
        ),
    }
}

/// Decide whether the Keeper ensemble may change to the given shape. Keeper itself accepts a change
/// that destroys its quorum, so this is the only check there is.
///
/// # Errors
/// When the members of the new ensemble that are up now are not a majority of it.
pub fn permit_keeper_change(voters_after: usize, up_after: usize) -> Result<(), Refusal> {
    let majority = voters_after / 2 + 1;
    if voters_after > 0 && up_after >= majority {
        return Ok(());
    }
    Err(Refusal::new(
        "keeper-quorum",
        format!("the new ensemble would have {voters_after} member(s) with {up_after} up, and needs {majority}"),
    )
    .with_fix("Bring Keeper members back, or add a new one first"))
}

/// Decide whether a Keeper ensemble can lose one more member for a while.
///
/// # Errors
/// When the members that are up now, minus one, would not be a majority of `voters`.
pub fn permit_keeper_outage(voters: usize, up: usize) -> Result<(), Refusal> {
    let majority = voters / 2 + 1;
    if up.saturating_sub(1) >= majority {
        return Ok(());
    }
    Err(Refusal::new(
        "keeper-quorum",
        format!("{up} of {voters} Keeper members are up; taking one down leaves fewer than the {majority} needed"),
    )
    .with_fix("Bring every Keeper member back first"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(name: &str) -> ReplicaObservation {
        ReplicaObservation {
            node: NodeId::new(name),
            reachable: true,
            readonly_tables: 0,
            max_delay_secs: Some(0),
            waits_only_for_lost_parts: false,
            max_log_entries_behind: Some(0),
            queue_size: 0,
            replicated_tables: 4,
        }
    }

    fn seen() -> RemovalObservation {
        RemovalObservation {
            cluster: ClusterName::new("prod"),
            node: NodeId::new("i-old"),
            node_cluster_tag: Some("prod".into()),
            is_server: true,
            peers: vec![peer("i-a")],
            shard_replicated_tables: 4,
            sees_every_table: true,
            unreplicated_tables: vec![],
            rows_waiting: vec![],
            parts_only_here: Some(0),
            parts_peers_still_need: vec![],
            keeper_member: false,
            observed_at: Moment::now(),
        }
    }

    fn rules(seen: &RemovalObservation, policy: &RemovalPolicy) -> Vec<String> {
        permit_removal(seen, policy).err().unwrap_or_default().into_iter().map(|r| r.rule).collect()
    }

    #[test]
    fn a_node_with_a_healthy_peer_may_go() {
        let permit = permit_removal(&seen(), &RemovalPolicy::default()).unwrap();
        assert_eq!(permit.node().as_str(), "i-old");
        assert_eq!(permit.redeem().unwrap().as_str(), "i-old");
    }

    #[tokio::test(start_paused = true)]
    async fn an_old_permit_is_worthless() {
        let permit = permit_removal(&seen(), &RemovalPolicy::default()).unwrap();
        tokio::time::advance(OBSERVATION_TTL + Duration::from_secs(1)).await;
        assert_eq!(permit.redeem().unwrap_err().rule, "stale-observation");
    }

    /// Somebody closes the laptop between the last look and the call.
    #[test]
    fn a_permit_from_before_a_sleep_is_worthless() {
        let mut permit = permit_removal(&seen(), &RemovalPolicy::default()).unwrap();
        permit.observed_at = permit.observed_at.slept(OBSERVATION_TTL + Duration::from_secs(1));
        assert_eq!(permit.redeem().unwrap_err().rule, "stale-observation");
        let mut old = seen();
        old.observed_at = old.observed_at.slept(OBSERVATION_TTL + Duration::from_secs(1));
        assert_eq!(rules(&old, &RemovalPolicy::default()), ["stale-observation"]);
    }

    #[test]
    fn a_partial_view_forbids_removal() {
        let mut s = seen();
        s.sees_every_table = false;
        assert_eq!(rules(&s, &RemovalPolicy::default()), ["partial-view"]);
    }

    #[test]
    fn a_peer_only_counts_when_it_really_has_the_data() {
        let policy = RemovalPolicy::default();
        let broken: [fn(&mut ReplicaObservation); 7] = [
            |p| p.reachable = false,
            |p| p.readonly_tables = 1,
            |p| p.max_delay_secs = Some(61),
            |p| p.max_delay_secs = None,
            |p| p.max_log_entries_behind = Some(MAX_LOG_BEHIND + 1),
            |p| p.max_log_entries_behind = None,
            |p| p.replicated_tables = 3,
        ];
        for breakage in broken {
            let mut s = seen();
            breakage(&mut s.peers[0]);
            assert_eq!(rules(&s, &policy), ["last-healthy-replica"]);
        }
    }

    #[test]
    fn zero_required_peers_still_means_one() {
        let mut s = seen();
        s.peers.clear();
        let policy = RemovalPolicy { min_healthy_peers: 0, ..RemovalPolicy::default() };
        assert_eq!(rules(&s, &policy), ["last-healthy-replica"]);
    }

    #[test]
    fn every_broken_rule_is_reported_at_once() {
        let mut s = seen();
        s.node_cluster_tag = None;
        s.keeper_member = true;
        s.unreplicated_tables = vec!["db.local".into()];
        s.parts_only_here = Some(2);
        assert_eq!(
            rules(&s, &RemovalPolicy::default()),
            ["wrong-cluster", "keeper-member", "unreplicated-data", "parts-only-here"]
        );
    }

    #[test]
    fn a_dead_node_needs_explicit_consent() {
        let mut s = seen();
        s.parts_only_here = None;
        assert_eq!(rules(&s, &RemovalPolicy::default()), ["unknown-parts"]);
        let policy = RemovalPolicy { accept_unknown_parts: true, ..RemovalPolicy::default() };
        assert!(permit_removal(&s, &policy).is_ok());
    }

    #[test]
    fn giving_up_parts_needs_the_exact_number() {
        let mut s = seen();
        s.parts_only_here = None;
        s.parts_peers_still_need = vec!["db.t all_1_1_0".into(), "db.t all_2_2_0".into()];
        let accept = |n| RemovalPolicy { accept_unknown_parts: true, accept_lost_parts: n, ..RemovalPolicy::default() };
        assert_eq!(rules(&s, &accept(1)), ["parts-peers-need"]);
        assert!(permit_removal(&s, &accept(2)).is_ok());
        assert!(permit_data_loss_of(&s, &accept(1)).is_err());
        assert!(permit_data_loss_of(&s, &accept(2)).is_ok());
    }

    #[test]
    fn a_delay_counts_until_its_cause_is_given_up() {
        let mut s = seen();
        s.parts_peers_still_need = vec!["db.t all_1_1_0".into()];
        s.peers[0].max_delay_secs = Some(9000);
        let accept = |n| RemovalPolicy { accept_lost_parts: n, ..RemovalPolicy::default() };
        assert_eq!(rules(&s, &accept(1)), ["last-healthy-replica"], "it waits for something else too");
        s.peers[0].waits_only_for_lost_parts = true;
        assert_eq!(rules(&s, &accept(0)), ["last-healthy-replica", "parts-peers-need"]);
        assert!(permit_removal(&s, &accept(1)).is_ok());
        s.peers[0].max_delay_secs = None;
        assert_eq!(rules(&s, &accept(1)), ["last-healthy-replica"], "unknown is not a delay");
    }

    #[test]
    fn rows_on_their_way_are_waited_for() {
        let mut s = seen();
        s.rows_waiting = vec!["db.d (3 files)".into()];
        let refusals = permit_removal(&s, &RemovalPolicy::default()).unwrap_err();
        assert_eq!(refusals[0].rule, "rows-waiting");
        assert!(refusals[0].fix.as_deref().is_some_and(|fix| fix.starts_with("Wait")));
        let policy = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
        assert!(permit_removal(&s, &policy).is_ok());
    }

    #[test]
    fn a_keeper_change_must_leave_a_live_majority() {
        assert!(permit_keeper_change(2, 2).is_ok(), "3 members, 1 dead: remove the dead one");
        assert!(permit_keeper_change(2, 1).is_err(), "3 members, 1 dead: remove a live one");
        assert!(permit_keeper_change(4, 3).is_ok());
        assert!(permit_keeper_change(0, 0).is_err());
    }

    #[test]
    fn a_keeper_only_node_skips_the_shard_rules() {
        let mut s = seen();
        s.is_server = false;
        s.peers.clear();
        s.parts_only_here = None;
        assert!(permit_removal(&s, &RemovalPolicy::default()).is_ok());
    }

    #[test]
    fn keeper_keeps_its_majority() {
        assert!(permit_keeper_outage(3, 3).is_ok());
        assert!(permit_keeper_outage(3, 2).is_err());
        assert!(permit_keeper_outage(5, 4).is_ok());
        assert!(permit_keeper_outage(1, 1).is_err());
        assert!(permit_keeper_outage(0, 0).is_err());
    }
}
