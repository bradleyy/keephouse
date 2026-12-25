//! What an addition, a replacement and a removal of a node have in common.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_bootstrap::{Disk, NodeSpec};
use keephouse_core::cloud::LaunchRequest;
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Query;
use keephouse_core::{DiskKind, Node, NodeId, NodeState, Phase, Refusal, Result, Role, Topology, tags};
use serde::Deserialize;

use crate::begin::OperationId;
use crate::replace::Setup;

/// Tags on the new machine. A later run needs them when the old machine cannot be asked any more: the
/// provider forgets a terminated one after a while, and a disk between two machines is on neither.
///
/// The old machine gets this one too, because the new one can be the one that is forgotten.
pub(crate) const MOVES_DISK: &str = "keephouse-op:moves-disk";
/// The operation for which the new server has got every table and every part, and clients. The provider cannot
/// tell: without a load balancer it counts every machine as in traffic.
pub(crate) const SERVES: &str = "keephouse-op:serves";
pub(crate) const OLD_REPLICA: &str = "keephouse-op:replaces-replica";
pub(crate) const OLD_KEEPER: &str = "keephouse-op:replaces-keeper";

/// What to launch. It depends only on the cluster: a run that died right after the launch asks for the same
/// machine again.
pub(crate) fn launch_request(
    spec: &NodeSpec,
    name: &str,
    like: &Node,
    operation: &OperationId,
    setup: &Setup<'_>,
) -> Result<LaunchRequest> {
    let roles = [spec.server.as_ref().map(|_| "server"), spec.keeper_id.map(|_| "keeper")];
    let moves = spec.server.as_ref().and_then(|server| match &server.disk {
        Disk::Existing { id } => Some(id.clone()),
        _ => None,
    });
    // Tags are copied from the model machine, so its own old values have to be overwritten.
    let mut tags = BTreeMap::from([
        (tags::CLUSTER, spec.cluster.to_string()),
        (tags::ROLES, roles.into_iter().flatten().collect::<Vec<_>>().join("+")),
        (tags::HOST, spec.host.clone()),
        (tags::OP_LAUNCHED_BY, operation.to_string()),
        (OLD_REPLICA, String::new()),
        (OLD_KEEPER, String::new()),
        (MOVES_DISK, moves.clone().unwrap_or_default()),
        (SERVES, String::new()),
    ]);
    if let Some(server) = &spec.server {
        tags.extend([(tags::SHARD, server.shard.clone()), (tags::REPLICA, server.replica.clone())]);
    }
    tags.extend(spec.keeper_id.map(|id| (tags::KEEPER_ID, id.to_string())));
    Ok(LaunchRequest {
        like: like.id.clone(),
        name: name.to_owned(),
        tags: tags.into_iter().map(|(key, value)| (key.to_owned(), value)).collect(),
        user_data: (setup.user_data)(spec)?,
        // The disk of a server is for ClickHouse, so a node for Keeper alone has none like it.
        new_data_disk: if spec.server.is_some() { moves.is_none() } else { !like.has_role(Role::Server) },
        // `Launch` finds one for the version, and makes a token from the operation.
        image: None,
        idempotency_token: String::new(),
    })
}

/// The disks that a new server gets when its machine is made like this one.
pub(crate) fn disk_like(model: &Node, rule: &str) -> Result<Disk, Refusal> {
    let disks = model.data_disks.as_deref().unwrap_or_default();
    let is_local = |kind| disks.iter().all(|d| d.kind == kind);
    match u8::try_from(disks.len()) {
        Ok(1) if is_local(DiskKind::Network) => Ok(Disk::New),
        Ok(count @ 1..) if is_local(DiskKind::Local) => Ok(Disk::Local { count }),
        _ => {
            let what = match &model.data_disks {
                None => "the provider does not show its data disks".to_owned(),
                Some(disks) => format!("it has {} data disks", disks.len()),
            };
            Err(Refusal::new(rule, format!("{} cannot be copied: {what}", model.name))
                .with_fix("A server needs one network disk, or only local ones, with the tag for data disks"))
        }
    }
}

/// The same name with a number that is higher than any in use. A number that is free again may still
/// have work waiting for it in Keeper.
pub(crate) fn next_name(name: &str, taken: &BTreeSet<String>) -> String {
    let stem = name.trim_end_matches(|c: char| c.is_ascii_digit());
    let (stem, width) = if stem == name { (format!("{name}-"), 1) } else { (stem.to_owned(), name.len() - stem.len()) };
    let number = |other: &str| {
        let digits = other.strip_prefix(stem.as_str())?;
        digits.chars().all(|c| c.is_ascii_digit()).then(|| digits.parse::<u64>().ok())?
    };
    let highest = taken.iter().filter_map(|other| number(other)).chain(number(name)).max().unwrap_or(1);
    format!("{stem}{:0width$}", highest.saturating_add(1))
}

/// Hosts in the queue of `ON CLUSTER`, and the replicas of `Replicated` databases, for one shard or for all. A
/// new server under such a host name would run old statements again.
pub(crate) const OLD_NAMES: &str = "SELECT ifNull(q.host, '') AS name FROM system.distributed_ddl_queue AS q \
     UNION DISTINCT SELECT database_replica_name AS name FROM system.clusters \
     WHERE {shard:String} = '' OR database_shard_name = {shard:String}";

pub(crate) async fn names_in_keeper(cx: &OpCx, node: &Node, shard: Option<&str>) -> Result<BTreeSet<String>> {
    #[derive(Deserialize)]
    struct Used {
        name: String,
    }
    let query = Query::new(OLD_NAMES).param("shard", shard.unwrap_or_default());
    let rows = cx.sql.query(node, &query).await?.decode::<Used>()?;
    Ok(rows.into_iter().map(|row| row.name).collect())
}

/// Clusters in `remote_servers` that somebody else wrote and that have a host. Those of `Replicated`
/// databases follow the database.
pub(crate) const OTHER_LISTS: &str = "SELECT DISTINCT cluster FROM system.clusters \
     WHERE host_name = {host:String} AND cluster != {own:String} AND database_replica_name = '' ORDER BY cluster";

/// A `Distributed` table over such a cluster would go on taking rows for a node that is gone.
pub(crate) async fn listed_elsewhere(cx: &OpCx, node: &Node, servers: Vec<&Node>) -> Result<Vec<Refusal>> {
    #[derive(Deserialize)]
    struct List {
        cluster: String,
    }
    let query = Query::new(OTHER_LISTS).param("host", &node.host).param("own", &cx.clickhouse_cluster);
    let mut lists: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    for server in servers {
        for List { cluster } in cx.sql.query(server, &query).await?.decode()? {
            lists.entry(cluster).or_default().push(&server.name);
        }
    }
    let refusal = |(cluster, servers): (String, Vec<&str>)| {
        let reason = format!(
            "the cluster `{cluster}` in remote_servers has {} too, on {}, and keephouse did not write that",
            node.name,
            servers.join(", ")
        );
        let fix = format!(
            "Run SYSTEM FLUSH DISTRIBUTED on the tables that use `{cluster}`, take {} out of it, then run the command \
             again",
            node.host
        );
        Refusal::new("listed-elsewhere", reason).with_fix(fix)
    };
    Ok(lists.into_iter().map(refusal).collect())
}

/// A node that no provider lists any more, put together from what ClickHouse and Keeper still know of it.
pub(crate) fn forgotten(
    topology: &Topology,
    name: &str,
    server: Option<(String, String)>,
    keeper_id: Option<u32>,
    host: &str,
) -> Node {
    let roles = [server.as_ref().map(|_| Role::Server), keeper_id.map(|_| Role::Keeper)];
    let (shard, replica) = server.unzip();
    Node {
        id: NodeId::new(format!("gone-{name}")),
        cluster: topology.cluster.clone(),
        name: name.to_owned(),
        roles: roles.into_iter().flatten().collect(),
        shard,
        replica,
        keeper_id,
        host: host.to_owned(),
        address: None,
        phase: Phase::Active,
        operation: None,
        data_disks: None,
        zone: None,
        machine_type: None,
        image: None,
        state: NodeState::Terminated,
        launched_at: None,
        tags: BTreeMap::from([(tags::CLUSTER.to_owned(), topology.cluster.to_string())]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_name_has_the_next_number() {
        let taken = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<BTreeSet<_>>();
        for (name, others, wanted) in [
            ("s1r1", &["s1r2", "s2r7"][..], "s1r3"),
            ("s1r2", &["s1r1"], "s1r3"),
            ("s1r2", &["s1r9", "s1r"], "s1r10"),
            ("ch-009", &["ch-010"], "ch-011"),
            ("ch-99", &[], "ch-100"),
            ("ch", &["ch-1"], "ch-2"),
            ("ch", &["ch-2", "ch-x"], "ch-3"),
            ("7", &["8", "s9"], "9"),
        ] {
            assert_eq!(next_name(name, &taken(others)), wanted, "{name} {others:?}");
        }
    }
}
