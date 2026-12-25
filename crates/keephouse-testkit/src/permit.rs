//! Removal permits for tests, from the same guard that real operations use.

use std::time::Duration;

use keephouse_core::guard::{OBSERVATION_TTL, RemovalObservation, RemovalPermit, RemovalPolicy, permit_removal};
use keephouse_core::{Moment, Node};

/// A permit to destroy `node`, as if every rule had been checked. Only for a machine that the test
/// itself started.
///
/// # Panics
/// When the guard refuses.
#[must_use]
pub fn permit(node: &Node) -> RemovalPermit {
    permit_seen_at(node, Moment::now())
}

/// A permit that was fine when it was given and is too old now. Blocks the thread for a moment, because its age is that
/// of the wall clock.
///
/// # Panics
/// When the guard refuses.
#[must_use]
pub fn stale_permit(node: &Node) -> RemovalPermit {
    let left = Duration::from_millis(200);
    let permit = permit_seen_at(node, Moment::now().slept(OBSERVATION_TTL - left));
    std::thread::sleep(left * 2);
    permit
}

fn permit_seen_at(node: &Node, observed_at: Moment) -> RemovalPermit {
    let seen = RemovalObservation {
        cluster: node.cluster.clone(),
        node: node.id.clone(),
        node_cluster_tag: Some(node.cluster.to_string()),
        is_server: false,
        peers: vec![],
        shard_replicated_tables: 0,
        sees_every_table: true,
        unreplicated_tables: vec![],
        rows_waiting: vec![],
        parts_only_here: Some(0),
        parts_peers_still_need: vec![],
        keeper_member: false,
        observed_at,
    };
    permit_removal(&seen, &RemovalPolicy::default()).unwrap_or_else(|no| panic!("no permit for {}: {no:?}", node.id))
}
