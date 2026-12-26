//! Replace, add, remove, restart, upgrade and back up ClickHouse nodes.
//!
//! [`begin`] takes the lock and finds an operation that was interrupted, [`observe`] reads what is true
//! now, and [`steps`] are the parts that operations are made of.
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
