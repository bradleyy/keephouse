//! Reads, compares and copies everything that defines the schema of a ClickHouse node: databases,
//! tables, views, dictionaries, functions, named collections, workloads, users and their rights.
//!
//! - [`Inventory::read`] lists what one node has. It fails when the user may not see everything, or
//!   while the node still loads its tables.
//! - [`diff()`] compares nodes. What is normal between replicas, such as their names, is no drift.
//! - [`Plan::new`] shows the statements that bring one replica up to another, and [`copy()`] runs them.
//!   [`copy_only`] does so for a few objects.
//! - [`prove_complete`] checks that a replica has everything its peers have.
//! - [`observe_removal`] finds what would be lost without a replica.
//!
//! # Secrets
//!
//! Definitions are read with `[HIDDEN]` in place of passwords, and shown that way everywhere. With
//! [`Secrets::Send`], [`copy()`] reads the full text of a definition right before it sends it, and
//! only when it needs it. Both go out as a [`Query::secret`](keephouse_core::sql::Query::secret). A
//! connection that would leave a trace of it refuses, and then nothing is copied, with that reason.

mod copy;
mod definition;
mod diff;
mod inventory;
mod ours;
mod parts;
mod plan;
mod replica;

pub use copy::{Report, copy, copy_only};
pub use diff::{Diff, Difference, Drift, ReplicaSet, Variant, diff};
pub use inventory::{Inventory, Key, Kind, Object, ReplicaId, Secrets, Stored, Table, is_unfinished};
pub use plan::{Left, Plan, Step};
pub use replica::{Completeness, LostParts, Proof, Removal, TableProof, lost_parts, observe_removal, prove_complete};
