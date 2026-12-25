//! Names of the tags that describe a cluster on its machines and disks.
//!
//! Identity tags are set at the first deploy and say what a node is. Operation tags are written by
//! keephouse only. The prefixes differ so that Terraform can own the first kind and be told to
//! ignore the second (`ignore_tags`), and so that IAM can allow keephouse to change only the second.

pub const NAME: &str = "Name";

pub const CLUSTER: &str = "keephouse:cluster";
/// `server`, `keeper`, or both joined with `+`.
pub const ROLES: &str = "keephouse:roles";
pub const SHARD: &str = "keephouse:shard";
pub const REPLICA: &str = "keephouse:replica";
pub const KEEPER_ID: &str = "keephouse:keeper-id";
/// The host name other nodes use for this one.
pub const HOST: &str = "keephouse:host";
/// `data` on every disk of its own that holds ClickHouse or Keeper data, `other` on disks that hold neither. The root
/// disk never carries `data`, although Keeper's data is on it. While any other disk has no such tag, nobody knows what
/// is on it, and the node's data disks are unknown.
/// Disks and load balancer groups carry [`CLUSTER`] too.
pub const DISK: &str = "keephouse:disk";

pub const OP_PREFIX: &str = "keephouse-op:";
/// `joining`, `active` or `retiring`.
pub const OP_PHASE: &str = "keephouse-op:phase";
/// Id of the operation that is working on the node. Launch tokens are derived from it. Empty means that none is.
pub const OP_ID: &str = "keephouse-op:id";
/// Id of the node that this one replaces.
pub const OP_REPLACES: &str = "keephouse-op:replaces";
/// Which launch of an operation made this machine.
pub const OP_LAUNCH: &str = "keephouse-op:launch";
/// Id of the operation that launched this machine. It stays when the operation has ended.
pub const OP_LAUNCHED_BY: &str = "keephouse-op:launched-by";
