//! Read-only health checks for ClickHouse clusters, and what `kh status` shows.
//!
//! [`report::run`] makes checks and gives a [`report::Report`]. [`status::read`] describes the cluster
//! without judging it.
//!
//! # Writing a check
//!
//! - The id is `group/name`, such as `replication/lag`. `about` is one short line.
//! - [`Finding::message`](keephouse_core::check::Finding::message) says what is wrong in words that are the
//!   same for every node and table. Names go into `subject`, numbers into `evidence`. The report puts equal
//!   findings together, so that one cause gives one entry and not a hundred.
//! - Use [`look_at_each`] or [`ask_each`] to go over nodes, and [`Gaps`] for anything else that could not be
//!   looked at. A check that returns `Ok` says that it saw everything it needs. A plain `Err` loses what the
//!   check found on other nodes.
//! - A check that looks twice, or otherwise takes long, calls [`Gaps::so_far`] in between. What it handed
//!   over there is in the report even when its time runs out.
//! - The report already limits every call. A node that keeps us waiting is asked once, not once per check,
//!   and every check that turned to a node without an answer counts as incomplete even when it hides the
//!   error. A check that takes the answer from another check must report the error itself: only the check
//!   that asked is known to the report. Near the end of a check's time its calls fail at once, so that it
//!   can still return what it has.
//! - A row policy hides rows of a system table without an error. A check that asks `shows_all_tables` or `At::tables`
//!   first is safe for the tables that every server has. Any other names the ones it reads to `shows_all_rows`.
//! - An error is a gap, unless its code proves what the check looks for. `if let Ok(..)`, `.ok()` and `unwrap_or` on an
//!   answer turn "nobody knows" into "nothing there", or into a fault that is none.
//! - What a server said may repeat the data of a user. [`keephouse_core::text`] makes it fit for a report: `brief` for an
//!   error, `statement` for SQL. The reason of a gap goes through `brief` by itself. It drops what is in quotes, so put
//!   names into backticks there.
//! - The `Sql`, `NodeExec` and `Keeper` a check gets refuse everything that changes something.

mod ask;
mod gaps;
pub mod node;
pub mod replication;
pub mod report;
pub mod status;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use keephouse_core::check::Check;
use keephouse_core::{NodeId, OLDEST_SUPPORTED, Topology};

pub use gaps::{Gaps, ask_each, look_at_each};

/// Every check there is. `max_backup_age` is how old the newest backup may be. Without it, `node/backups` goes by how
/// often backups came so far.
#[must_use]
pub fn checks(max_backup_age: Option<Duration>) -> Vec<Box<dyn Check>> {
    let mut all = node::checks(max_backup_age);
    all.extend(replication::checks());
    all
}

/// What to tell the reader when no machine belongs to the cluster, which then looks like one without
/// faults.
fn no_machines(topology: &Topology) -> Option<String> {
    let none = topology.live().next().is_none();
    none.then(|| format!("no machine is tagged as part of cluster `{}`; check the name", topology.cluster))
}

/// What to tell the reader when some server or Keeper is older than that. `None` when all are supported.
fn version_note(topology: &Topology, versions: &BTreeMap<NodeId, BTreeSet<String>>) -> Option<String> {
    let old = |version: &str| {
        let mut parts = version.split('.').map(str::parse::<u32>);
        !matches!((parts.next(), parts.next()), (Some(Ok(year)), Some(Ok(month))) if (year, month) >= OLDEST_SUPPORTED)
    };
    let named = topology.nodes.iter().flat_map(|node| {
        let versions = versions.get(&node.id).into_iter().flatten();
        versions.map(|version| (&node.name, version))
    });
    let old: Vec<_> = named.filter(|(_, v)| old(v)).map(|(name, version)| format!("{name} ({version})")).collect();
    (!old.is_empty()).then(|| {
        format!(
            "keephouse supports ClickHouse {}.{} and newer, so what it says about these nodes may be wrong or \
             incomplete: {}",
            OLDEST_SUPPORTED.0,
            OLDEST_SUPPORTED.1,
            old.join(", ")
        )
    })
}
