//! Back up and restore, with ClickHouse's own `BACKUP` and `RESTORE`. `docs/backups.md` says what a
//! backup promises and what its bucket needs.
//!
//! [`create()`], [`restore()`] and [`prune()`] give back a plan, [`list`] and [`verify()`] only look. One
//! server of each shard writes straight into the bucket with the role of its machine, so no statement
//! has a key in it.

mod catalogue;
mod create;
mod flush;
mod job;
mod machine;
mod missing;
mod place;
mod prune;
mod restore;
mod store;
#[cfg(test)]
mod tests;
mod verify;

pub use catalogue::{Backup, Catalogue, Shard};
pub use create::{create, next_name};
use keephouse_core::Result;
use keephouse_core::plan::OpCx;
pub use place::{Kind, Place};
pub use prune::prune;
pub use restore::{Wanted, restore};
use store::Store;
pub use verify::{NO_PROOF, Report, verify};

/// The kind for [`crate::begin::begin`] that goes with [`create()`]. The subject is from [`next_name`].
pub const CREATE: &str = "backup";
/// The kind that goes with [`restore()`]. The subject is from [`Wanted::subject`].
pub const RESTORE: &str = "restore";
/// The kind that goes with [`prune()`]. The subject is the cluster.
pub const PRUNE: &str = "prune-backups";

/// Every complete backup of the cluster, and the entries that cannot be read.
///
/// It reads the catalogue only. That the objects are there too is what [`verify()`] checks.
///
/// # Errors
/// When no server answers or the bucket cannot be read.
pub async fn list(cx: &OpCx, place: &Place) -> Result<Catalogue> {
    Store::open(cx, place).await?.catalogue().await
}
