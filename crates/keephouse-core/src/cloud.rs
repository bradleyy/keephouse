//! The machines: list, launch, tag, take out of traffic, terminate.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::{Refusal, Result};
use crate::guard::RemovalPermit;
use crate::node::{ClusterName, Node, NodeId, Topology};

/// Launch a node shaped like an existing one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchRequest {
    /// Copy machine type, network, permissions and disks from this node.
    pub like: NodeId,
    pub name: String,
    /// Tags to set on top of the ones copied from `like`.
    pub tags: BTreeMap<String, String>,
    pub user_data: String,
    /// `false` launches without a data disk, because one will be moved over.
    pub new_data_disk: bool,
    /// `None` keeps the image of `like`.
    pub image: Option<String>,
    /// The same token always yields the same machine, so a retry after a crash cannot launch two.
    pub idempotency_token: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameUpdate {
    Updated,
    /// The provider does not manage this name. The operator has to move it.
    NotManaged,
}

/// What the load balancers do with a node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "state", content = "reason")]
pub enum Traffic {
    /// New clients reach it, through every load balancer that the cluster's servers belong to.
    Serving,
    /// At least one load balancer knows it, but new clients do not reach it through all of them. The text says why:
    /// it is unhealthy, or not registered everywhere.
    Registered(String),
    /// Takes no new clients and waits for the last ones to go.
    Draining,
    Out,
    /// The provider knows no load balancer for this cluster. Who sends clients to the node is not known.
    NoLoadBalancer,
}

impl Traffic {
    /// New clients certainly reach the node.
    #[must_use]
    pub fn serves(&self) -> bool {
        matches!(self, Self::Serving)
    }

    /// Nothing is left to do for a node that is to get clients.
    #[must_use]
    pub fn joined(&self) -> bool {
        matches!(self, Self::Serving | Self::NoLoadBalancer)
    }

    /// Nothing is left to do for a node that is to lose its clients.
    #[must_use]
    pub fn left(&self) -> bool {
        matches!(self, Self::Out | Self::NoLoadBalancer)
    }
}

#[async_trait]
pub trait Cloud: Send + Sync {
    /// Read the cluster fresh from the provider. Never cached.
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology>;

    /// Reasons a copy of this node would not be a true copy, such as an Elastic IP or membership
    /// of an Auto Scaling group. Empty means it can be mirrored.
    async fn mirror_blockers(&self, id: &NodeId) -> Result<Vec<Refusal>>;

    /// The image that a copy of `like` needs to run this version of ClickHouse, for [`LaunchRequest::image`].
    /// `None` promises that the image of `like` will do, because the user data installs the version. Nobody has
    /// looked whether that works, so look at the machine before it gets any data.
    ///
    /// Making an image can take minutes. Asking again gives the one that is there.
    async fn image_for(&self, _like: &NodeId, _version: &str) -> Result<Option<String>> {
        Ok(None)
    }

    /// The same token with the same parameters gives the same machine, even one that has been
    /// terminated since: check its state. The same token with other parameters is an error. Once the
    /// provider has forgotten a terminated machine, its token fails for good, and only a new operation
    /// id helps.
    ///
    /// A machine that [`Cloud::topology`] lists has its user data, even if the caller of `launch` died.
    async fn launch(&self, request: &LaunchRequest) -> Result<Node>;

    /// Wait until the machine runs and accepts commands. Its user data may still be at work then.
    async fn wait_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node>;

    /// After the launch, only tags under [`crate::tags::OP_PREFIX`] may be set: a provider can refuse
    /// others. An empty value stands for "no tag".
    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()>;

    /// What the load balancers do with the node now. `NotFound` when the machine is gone.
    async fn traffic(&self, id: &NodeId) -> Result<Traffic>;

    /// Take the node out of every load balancer and wait for connections to drain. This also finishes a
    /// detach that was cut short. Success without a load balancer. `NotFound` when
    /// the machine is gone. `Timeout` means that some connections did not end in time: the node may already be out of
    /// traffic, and calling this again is safe.
    async fn detach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()>;

    /// Register the node everywhere it belongs and wait until it serves. Success without a load balancer.
    async fn attach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()>;

    /// Point the node's host name at another machine.
    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate>;

    /// Power the machine off and keep its network disks. Implementations must refuse when any data
    /// disk is [`crate::DiskKind::Local`] or unknown, because stopping would erase it.
    async fn stop(&self, id: &NodeId, timeout: Duration) -> Result<()>;

    /// Detach a network disk from a stopped machine. Done already is success.
    async fn detach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()>;

    /// Attach a network disk and make sure it will outlive the machine. Done already is success.
    async fn attach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()>;

    /// Destroy the machine. The permit proves that [`crate::guard`] looked at live state and
    /// allowed this exact node to go.
    ///
    /// Implementations read the machine's cluster tag again and refuse with `wrong-cluster`, then
    /// send the id from [`RemovalPermit::redeem`]. A machine that is already gone is `Ok` or
    /// `NotFound`.
    async fn terminate(&self, permit: RemovalPermit) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::Traffic;

    #[test]
    fn a_node_that_is_half_in_is_neither_in_nor_out() {
        for half in [Traffic::Registered("unhealthy".into()), Traffic::Draining] {
            assert!(!half.serves() && !half.joined() && !half.left(), "{half:?}");
        }
        assert!(Traffic::Serving.joined() && !Traffic::Serving.left());
        assert!(Traffic::Out.left() && !Traffic::Out.joined());
        let none = Traffic::NoLoadBalancer;
        assert!(none.joined() && none.left() && !none.serves());
    }
}
