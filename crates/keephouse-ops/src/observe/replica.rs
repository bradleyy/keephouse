//! Which replicas in Keeper belong to which machine.

use std::collections::BTreeMap;

use keephouse_core::plan::OpCx;
use keephouse_core::sql::{Query, literal};
use keephouse_core::{Node, NodeState, Result, Role, Topology};
use keephouse_server::system;
use serde::Deserialize;

/// Where a replica of a table lives. Every one of them writes that into Keeper, and it stays when the server is
/// gone.
pub(crate) const REPLICA_HOSTS: &str =
    "SELECT path, value FROM system.zookeeper WHERE name = 'host' AND path IN {paths:Array(String)}";

pub(crate) fn replica_path(table: &str, replica: &str) -> String {
    format!("{table}/replicas/{replica}")
}

/// The hosts of these replicas, by [`replica_path`]. Each is looked up on a node that has the table.
pub(crate) async fn hosts<'a>(
    cx: &OpCx,
    replicas: impl Iterator<Item = (&'a Node, (&'a str, &'a str))>,
) -> Result<BTreeMap<String, String>> {
    #[derive(Deserialize)]
    struct Host {
        path: String,
        value: String,
    }
    let mut by_node: BTreeMap<_, (&Node, Vec<String>)> = BTreeMap::new();
    for (node, (table, replica)) in replicas {
        by_node.entry(&node.id).or_insert((node, vec![])).1.push(literal(&replica_path(table, replica)));
    }
    let mut hosts = BTreeMap::new();
    for (node, paths) in by_node.into_values() {
        let query = Query::new(REPLICA_HOSTS).param("paths", format!("[{}]", paths.join(", ")));
        for Host { path, value } in cx.sql.query(node, &query).await?.decode()? {
            let host = value.lines().find_map(|line| line.strip_prefix("host: "));
            hosts.extend(host.map(|host| (path, host.trim().to_owned())));
        }
    }
    Ok(hosts)
}

/// Whether Keeper may have this name for a replica of the node, by its tags.
pub(crate) fn is_its_name(node: &Node, replica: &str) -> bool {
    let (Some(shard), Some(own)) = (&node.shard, &node.replica) else { return false };
    // The second is its name in the table where keephouse writes down the migrations. Every shard shares that one.
    replica == own || replica.strip_prefix(shard).and_then(|rest| rest.strip_prefix('-')) == Some(own)
}

/// Whether no server ever sent anything to this one: none lists it, and Keeper has no replica of its name. Then
/// nothing is on it that could be lost.
pub(crate) async fn is_unknown(cx: &OpCx, topology: &Topology, node: &Node) -> Result<bool> {
    let mut asked = false;
    for server in topology.with_role(Role::Server).filter(|n| n.id != node.id && n.state == NodeState::Running) {
        let sql = cx.sql.as_ref();
        if system::clusters(sql, server).await?.iter().any(|line| line.host_name == node.host) {
            return Ok(false);
        }
        let replica = node.replica.as_deref().unwrap_or_default();
        let is_registered = |table: &system::Replica| table.replica_is_active.contains_key(replica);
        if server.shard == node.shard {
            asked = true;
            if system::replicas(sql, server).await?.iter().any(is_registered) {
                return Ok(false);
            }
        }
    }
    Ok(asked || !node.has_role(Role::Server))
}
