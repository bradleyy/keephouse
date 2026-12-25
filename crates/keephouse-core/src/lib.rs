//! The contracts every keephouse crate builds on.
//!
//! Nothing here talks to AWS, Docker or ClickHouse. Providers implement the traits in
//! [`cloud`], [`exec`] and [`sql`]; operations are [`plan::Step`]s; health checks are
//! [`check::Check`]s; and [`guard`] holds the rules that stop an operation from losing data.

pub mod check;
pub mod cloud;
pub mod config;
pub mod error;
pub mod event;
pub mod exec;
pub mod guard;
pub mod identity;
pub mod keeper;
pub mod lease;
pub mod moment;
pub mod node;
pub mod plan;
pub mod sql;
pub mod tags;
pub mod text;

/// The oldest ClickHouse version, year and month, that keephouse changes anything on.
pub const OLDEST_SUPPORTED: (u32, u32) = (26, 3);

pub use error::{Error, ExitCode, Refusal, Result};
pub use moment::Moment;
pub use node::{ClusterName, DataDisk, DiskKind, Node, NodeId, NodeState, Phase, Role, Topology};
