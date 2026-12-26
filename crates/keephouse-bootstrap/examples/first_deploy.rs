//! Writes the user data for every node of a new cluster into `FOLDER/HOST`, for `tests/aws`.
//!
//! ```text
//! first_deploy FOLDER CLUSTER DOMAIN VERSION NAME,SHARD[,KEEPER_ID]...
//! ```
//!
//! `kh` has no command for this: it makes user data only for a node that joins a cluster. Every machine also needs the
//! format permit for its data disk, which `kh` would write.

use std::error::Error;
use std::path::Path;

use keephouse_bootstrap::{Disk, Layout, NodeSpec, ServerSpec};
use keephouse_core::ClusterName;
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::keeper::Member;

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [folder, cluster, domain, version, nodes @ ..] = &args[..] else {
        return Err("give a folder, a cluster, a domain, a version and the nodes".into());
    };
    let nodes: Vec<Vec<&str>> = nodes.iter().map(|node| node.split(',').collect()).collect();
    let mut hosts = Vec::new();
    let mut members = Vec::new();
    for node in &nodes {
        let host = format!("{}.{domain}", node[0]);
        if let Some(id) = node.get(2) {
            members.push(Member { id: id.parse()?, host: host.clone(), raft_port: 9234, votes: true });
        }
        hosts.push((*node.get(1).ok_or("a node without a shard")?, host));
    }
    let layout = Layout::of_hosts("main", hosts.iter().map(|(shard, host)| (*shard, host.as_str())), &members)?;
    for (node, (shard, host)) in nodes.iter().zip(&hosts) {
        let spec = NodeSpec {
            cluster: ClusterName::new(cluster),
            host: host.clone(),
            version: version.parse()?,
            server: Some(ServerSpec { shard: (*shard).into(), replica: node[0].into(), disk: Disk::New }),
            keeper_id: node.get(2).map(|id| id.parse()).transpose()?,
            layout: layout.clone(),
            settings: NewNodes {
                interserver_password: format!("/clickhouse/{cluster}/interserver-password"),
                cluster_secret: format!("/clickhouse/{cluster}/cluster-secret"),
                sql_objects: SqlObjects::InKeeper,
                metrics: false,
            },
        };
        std::fs::write(Path::new(folder).join(host), spec.user_data()?)?;
    }
    Ok(())
}
