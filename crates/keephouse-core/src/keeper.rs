//! ClickHouse Keeper: membership, and the few keys keephouse keeps there.
//!
//! Keeper accepts a removal that destroys its quorum, answers `OK` to an add it then drops, and its
//! own health output does not show whether a member has caught up. Callers must pass
//! [`crate::guard::permit_keeper_change`] first and read [`Keeper::members`] back afterwards.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::node::Node;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub id: u32,
    pub host: String,
    pub raft_port: u16,
    /// `false` for a learner, which does not count towards quorum.
    pub votes: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MemberRole {
    Leader,
    Follower,
    Observer,
    /// A leader nobody follows. Normal for one member, stuck for more.
    Alone,
    /// It answers and serves nobody: it waits to be added, or its ensemble has no leader.
    Waiting,
}

/// What one Keeper process says about itself. A removed member still answers `Follower`, and so does a
/// learner: who belongs and who votes is known from [`Keeper::members`] alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberStatus {
    /// The id it runs with. `None` when the server does not say, as while it is [`MemberRole::Waiting`].
    pub server_id: Option<u32>,
    pub role: MemberRole,
    pub last_committed: u64,
    pub version: String,
    /// `None` when the server does not say.
    pub reconfiguration_enabled: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versioned {
    pub data: String,
    pub version: i64,
}

/// `via` is the Keeper node to ask.
#[async_trait]
pub trait Keeper: Send + Sync {
    /// The ensemble's own member list. Needs quorum.
    async fn members(&self, via: &Node) -> Result<Vec<Member>>;

    /// Works without quorum: a member that runs without a leader is [`MemberRole::Waiting`]. An error means the
    /// process did not answer.
    async fn status(&self, node: &Node) -> Result<MemberStatus>;

    /// To be called before a file of the node's Keeper configuration changes while that Keeper goes on running.
    /// Some settings count only when it starts, and nobody can ask it for them. What its files say about these is
    /// written down on the node, so that [`Keeper::status`] still knows them afterwards.
    ///
    /// After an error nothing is written down, and the file has to stay as it is. One that is down has nothing to
    /// remember, because it reads its files anew, and that is no error.
    async fn remember_settings(&self, _node: &Node) -> Result<()> {
        Ok(())
    }

    /// Ask for a member to be added. `joiner` is the machine it runs on. Implementations ask that machine first and
    /// refuse one that is not fit to join: Keeper would accept it, and one that holds data of its own keeps it.
    /// `Ok` means the request was accepted, not that it took effect.
    async fn request_add(&self, via: &Node, member: &Member, joiner: &Node) -> Result<()>;

    /// Ask for a member to be removed. `Ok` means the request was accepted, not that it took effect.
    async fn request_remove(&self, via: &Node, id: u32) -> Result<()>;

    /// Ask this node to become leader. `Ok` means the request was sent, not that it took effect. Keeper can lose every
    /// request of a node until that node is restarted, so wait with a limit.
    async fn request_leadership(&self, node: &Node) -> Result<()>;

    async fn get(&self, via: &Node, path: &str) -> Result<Option<Versioned>>;

    /// Create a persistent key and its parents. `false` when it exists already.
    async fn create(&self, via: &Node, path: &str, data: &str) -> Result<bool>;

    /// Replace a key only at the given version. `false` when the version moved on.
    async fn set(&self, via: &Node, path: &str, data: &str, version: i64) -> Result<bool>;

    /// Delete a key only at the given version. `false` when the version moved on or the key is gone.
    async fn remove(&self, via: &Node, path: &str, version: i64) -> Result<bool>;
}
