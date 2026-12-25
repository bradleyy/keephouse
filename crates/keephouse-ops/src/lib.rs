//! Replace, add, remove, restart, upgrade and back up ClickHouse nodes.
//!
//! The shared half is here. [`begin`] takes the lock and finds an operation that was interrupted,
//! [`observe`] reads what is true now, and [`steps`] are the parts that operations are made of:
//!
//! ```no_run
//! # use keephouse_core::plan::{OpCx, Plan};
//! # use keephouse_core::Result;
//! # use keephouse_ops::begin::{MigrationLock, begin};
//! # use keephouse_ops::steps::{CheckFit, LeaveTraffic, Mark, Target};
//! # async fn example(cx: OpCx, migrations: &'static dyn MigrationLock) -> Result<()> {
//! let begun = begin(cx, "restart", "s1r1", "host 1", migrations).await?;
//! let Some(node) = begun.topology.find("s1r1") else { return Ok(begun.release().await) };
//! let target = Target::of(node);
//! let plan = Plan {
//!     operation: begun.operation.to_string(),
//!     steps: vec![
//!         Box::new(CheckFit::without(&begun.operation, &target)),
//!         Box::new(LeaveTraffic::new(target.clone(), &begun.operation)),
//!         // ...
//!         Box::new(Mark::finished(target)),
//!     ],
//!     will_not: vec![],
//! };
//! begun.execute(&plan).await
//! # }
//! ```
//!
//! Nothing is written down outside the cluster. An operation leaves its id in the lock, in the tag of
//! every machine it works on, and in a file under `/run/keephouse` on a machine whose service it
//! stopped. That is enough to go on after a crash.

pub mod backup;
pub mod begin;
mod nodes;
pub mod observe;
pub mod replace;
pub mod roll;
pub mod scale;
pub mod steps;
mod version;

#[cfg(test)]
pub(crate) mod testing;
