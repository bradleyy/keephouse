#![allow(dead_code)] // each test file uses a part of this

pub mod docker;

use keephouse_bootstrap::{Disk, Layout, NodeSpec, ServerSpec};
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::keeper::Member;
use keephouse_core::{ClusterName, Node, Role};

pub fn server(host: &str, shard: &str) -> Node {
    Node {
        roles: [Role::Server].into(),
        shard: Some(shard.into()),
        replica: Some(host.into()),
        ..Node::new(&format!("i-{host}"), "prod", host)
    }
}

pub fn member(id: u32, host: &str) -> Member {
    Member { id, host: host.into(), raft_port: 9234, votes: true }
}

/// Two shards with two replicas, and three Keeper members.
pub fn layout() -> Layout {
    let servers = [server("ch1", "1"), server("ch2", "1"), server("ch3", "2"), server("ch4", "2")];
    Layout::new("main", &servers, &[member(1, "k1"), member(2, "k2"), member(3, "k3")]).unwrap()
}

pub fn new_nodes() -> NewNodes {
    NewNodes {
        interserver_password: "/clickhouse/prod/interserver-password".into(),
        cluster_secret: "/clickhouse/prod/cluster-secret".into(),
        sql_objects: SqlObjects::default(),
        metrics: false,
    }
}

pub fn spec(layout: Layout) -> NodeSpec {
    NodeSpec {
        cluster: ClusterName::new("prod"),
        host: "ch1".into(),
        version: "26.8.74.6".parse().unwrap(),
        server: Some(ServerSpec { shard: "1".into(), replica: "ch1".into(), disk: Disk::New }),
        keeper_id: None,
        layout,
        settings: new_nodes(),
    }
}
