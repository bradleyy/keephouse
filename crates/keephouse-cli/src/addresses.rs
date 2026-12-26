//! A cluster of which only the addresses of ClickHouse are known. Migrations need no more.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::{ClusterName, Error, Node, NodeId, Refusal, Result, Topology};

/// It lists the servers, and refuses everything that needs a machine.
pub(crate) struct Addresses(pub Vec<Node>);

fn refused<T>() -> Result<T> {
    Err(Error::Config("only the addresses of these servers are known, and this needs the machines".into()))
}

#[async_trait]
impl Cloud for Addresses {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        Ok(Topology { cluster: cluster.clone(), nodes: self.0.clone() })
    }
    async fn mirror_blockers(&self, _: &NodeId) -> Result<Vec<Refusal>> {
        refused()
    }
    async fn launch(&self, _: &LaunchRequest) -> Result<Node> {
        refused()
    }
    async fn wait_ready(&self, _: &NodeId, _: Duration) -> Result<Node> {
        refused()
    }
    async fn set_tags(&self, _: &NodeId, _: &BTreeMap<String, String>) -> Result<()> {
        refused()
    }
    async fn traffic(&self, _: &NodeId) -> Result<Traffic> {
        refused()
    }
    async fn detach_traffic(&self, _: &NodeId, _: Duration) -> Result<()> {
        refused()
    }
    async fn attach_traffic(&self, _: &NodeId, _: Duration) -> Result<()> {
        refused()
    }
    async fn point_name(&self, _: &str, _: &NodeId) -> Result<NameUpdate> {
        refused()
    }
    async fn stop(&self, _: &NodeId, _: Duration) -> Result<()> {
        refused()
    }
    async fn detach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        refused()
    }
    async fn attach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        refused()
    }
    async fn terminate(&self, _: RemovalPermit) -> Result<()> {
        refused()
    }
}

#[async_trait]
impl NodeExec for Addresses {
    async fn run(&self, _: &Node, _: &Script) -> Result<Output> {
        refused()
    }
    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        refused()
    }
}
