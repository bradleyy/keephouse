//! Back up and restore, with ClickHouse's own `BACKUP` and `RESTORE` and nothing else.
//!
//! [`create()`], [`restore()`] and [`prune()`] give back a plan, [`list`] and [`verify()`] only look. One
//! server of each shard writes straight into the bucket with the role of its machine. No key is needed,
//! and none is ever part of a statement.
//!
//! ```no_run
//! # use keephouse_core::{Result, plan::OpCx};
//! # use keephouse_ops::backup::{self, Kind, Place};
//! # use keephouse_ops::begin::{MigrationLock, begin};
//! # async fn example(cx: OpCx, migrations: &'static dyn MigrationLock) -> Result<()> {
//! let place = Place::new("s3://bucket/clickhouse", Some("eu-west-1"), &cx.cluster)?;
//! // Finds the backup that an earlier run did not finish, or thinks of a new name.
//! let name = backup::next_name(&cx, &place, Kind::Full).await?;
//! let begun = begin(cx, backup::CREATE, &name, "host 1", migrations).await?;
//! match backup::create(&begun.cx, &place, &name).await {
//!     Ok(plan) => begun.execute(&plan).await,
//!     Err(error) => {
//!         begun.release().await;
//!         Err(error)
//!     }
//! }
//! # }
//! ```
//!
//! To show a plan before anybody takes the lock, make it from [`next_name`] or, for a restore, from
//! [`preview`](crate::begin::preview).
//!
//! ## What a backup promises
//!
//! Its name is a moment on the clock of a server. Every write that was acknowledged before it is in the
//! backup, except for what its notes name. Of later writes some are, and not the same ones on every
//! shard: ClickHouse cannot stop the clock for a cluster.
//!
//! An incremental backup holds what the newest full one lacks. It is never built on another incremental
//! one, so each needs one other backup at most.
//!
//! ## The bucket
//!
//! ```text
//! <place>/<cluster>/catalogue/<backup>.json
//! <place>/<cluster>/<backup>/<shard>/<attempt>.json
//! <place>/<cluster>/<backup>/<shard>/<attempt>/.backup, data/, metadata/
//! ```
//!
//! An entry in the catalogue is written last, so a backup without one is not complete. Each shard's
//! folder is a backup that plain ClickHouse can restore without keephouse. The file next to it says how
//! it began.
//!
//! The role of the machines needs `s3:ListBucket` on the bucket, and `s3:GetObject`, `s3:PutObject`,
//! `s3:DeleteObject` and `s3:AbortMultipartUpload` on its objects. A backup holds password hashes and
//! every key that is part of a table or a named collection, so nobody else should be able to read it. Do
//! not let the bucket expire objects by their age: an incremental backup needs older ones.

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
