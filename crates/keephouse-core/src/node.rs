//! Nodes and the cluster they form, as observed. Nothing here is stored between runs.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_id!(
    /// The provider's own id for a machine: an EC2 instance id or a container id. Never a
    /// host name, because a host name can move to another machine.
    NodeId
);
string_id!(ClusterName);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Role {
    Server,
    Keeper,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NodeState {
    Pending,
    Running,
    Stopping,
    Stopped,
    Terminated,
}

/// Where a node is in its life, from the tag keephouse writes. No tag means `Active`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Phase {
    /// Launched by an operation that has not finished with it.
    Joining,
    #[default]
    Active,
    /// About to be removed. It may still serve data.
    Retiring,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DiskKind {
    /// Outlives the machine and can move to another one in the same zone, like EBS.
    Network,
    /// Part of the machine. Stopping the machine erases it, like an NVMe instance store.
    Local,
}

/// A disk that holds ClickHouse or Keeper data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataDisk {
    pub id: String,
    pub kind: DiskKind,
    /// The provider deletes the disk together with the machine.
    pub dies_with_node: bool,
    /// `None` when the provider does not say.
    pub created_at: Option<jiff::Timestamp>,
    /// Whether it began as a copy of something. `None` when the provider does not say, and then nobody may
    /// format it.
    pub from_snapshot: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub id: NodeId,
    pub cluster: ClusterName,
    pub name: String,
    pub roles: BTreeSet<Role>,
    /// ClickHouse `{shard}` macro. `None` on a Keeper-only node.
    pub shard: Option<String>,
    /// ClickHouse `{replica}` macro. `None` on a Keeper-only node.
    pub replica: Option<String>,
    /// Keeper `server_id`. `None` when the node runs no Keeper.
    pub keeper_id: Option<u32>,
    /// Name the other nodes reach it by. It moves to the new machine when a node is replaced.
    pub host: String,
    /// Address of this very machine. Changes with every replacement.
    pub address: Option<String>,
    pub phase: Phase,
    /// The operation that is at work on this node. An empty tag is `None`.
    pub operation: Option<String>,
    /// `None` when the provider could not tell, which is not the same as "no data disks".
    pub data_disks: Option<Vec<DataDisk>>,
    pub zone: Option<String>,
    pub machine_type: Option<String>,
    pub image: Option<String>,
    pub state: NodeState,
    pub launched_at: Option<jiff::Timestamp>,
    pub tags: BTreeMap<String, String>,
}

impl Node {
    /// A running node of which nothing else is known. Its host is its name.
    #[must_use]
    pub fn new(id: &str, cluster: &str, name: &str) -> Self {
        Self {
            id: NodeId::new(id),
            cluster: ClusterName::new(cluster),
            name: name.to_owned(),
            roles: BTreeSet::new(),
            shard: None,
            replica: None,
            keeper_id: None,
            host: name.to_owned(),
            address: None,
            phase: Phase::Active,
            operation: None,
            data_disks: None,
            zone: None,
            machine_type: None,
            image: None,
            state: NodeState::Running,
            launched_at: None,
            tags: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn has_role(&self, role: Role) -> bool {
        self.roles.contains(&role)
    }
}

/// One cluster as the provider reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Topology {
    pub cluster: ClusterName,
    pub nodes: Vec<Node>,
}

impl Topology {
    /// Every node that is not terminated.
    pub fn live(&self) -> impl Iterator<Item = &Node> {
        self.nodes.iter().filter(|n| n.state != NodeState::Terminated)
    }

    pub fn with_role(&self, role: Role) -> impl Iterator<Item = &Node> {
        self.live().filter(move |n| n.has_role(role))
    }

    /// Server nodes grouped by shard.
    #[must_use]
    pub fn shards(&self) -> BTreeMap<&str, Vec<&Node>> {
        let mut shards: BTreeMap<&str, Vec<&Node>> = BTreeMap::new();
        for node in self.with_role(Role::Server) {
            if let Some(shard) = &node.shard {
                shards.entry(shard).or_default().push(node);
            }
        }
        shards
    }

    /// Find a node by id, or by name when exactly one live node has that name.
    #[must_use]
    pub fn find(&self, id_or_name: &str) -> Option<&Node> {
        if let Some(node) = self.nodes.iter().find(|n| n.id.as_str() == id_or_name) {
            return Some(node);
        }
        let mut named = self.live().filter(|n| n.name == id_or_name);
        match (named.next(), named.next()) {
            (Some(node), None) => Some(node),
            _ => None,
        }
    }
}
