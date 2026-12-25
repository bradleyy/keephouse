//! Checks of one machine at a time: its disks, limits and logs, and the work ClickHouse does on it.
//!
//! A warning nobody acts on hides the ones that matter, so a check speaks up only when a number crossed a
//! line that has a consequence. What `system.warnings` says about defaults is left out for that reason.

mod backups;
mod disks;
#[cfg(test)]
mod docker;
mod facts;
mod lifecycle;
mod limits;
mod logs;
mod parts;
mod workload;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use keephouse_core::check::{Check, CheckCx, Looked};
use keephouse_core::{Result, Role};

use crate::look_at_each;
use facts::{At, Shared};

/// `max_backup_age` as in [`crate::checks`].
#[must_use]
pub fn checks(max_backup_age: Option<Duration>) -> Vec<Box<dyn Check>> {
    let shared = Arc::new(Shared { max_backup_age, ..Shared::default() });
    let check = |id, about, look| -> Box<dyn Check> { Box::new(Entry { id, about, look, shared: shared.clone() }) };
    use Look::{Cluster, Machine, Server};
    vec![
        check(
            "node/server",
            "servers that do not run or keep failing to start",
            Server(|at| Box::pin(lifecycle::server(at))),
        ),
        check(
            "node/tables-not-loaded",
            "tables that could not be opened at the last start",
            Server(|at| Box::pin(lifecycle::tables_not_loaded(at))),
        ),
        check(
            "node/config",
            "configuration changes that the running server refused",
            Server(|at| Box::pin(lifecycle::config(at))),
        ),
        check(
            "node/shutdown",
            "settings that lose acknowledged rows at the next stop",
            Server(|at| Box::pin(lifecycle::shutdown(at))),
        ),
        check("node/crashes", "servers that crashed or were killed", Server(|at| Box::pin(lifecycle::crashes(at)))),
        check(
            "node/data-disk",
            "data on the root disk, on a disk that failed, or below a late mount",
            Server(|at| Box::pin(disks::data_disk(at))),
        ),
        check("node/disk-space", "data disks that are nearly full", Server(|at| Box::pin(disks::space(at)))),
        check(
            "node/os-disk",
            "root, log and Keeper disks that fill up, and any disk out of inodes",
            Machine(|at| Box::pin(disks::os(at))),
        ),
        check(
            "node/too-many-parts",
            "tables about to slow down or refuse inserts",
            Server(|at| Box::pin(parts::too_many(at))),
        ),
        check("node/broken-parts", "data set aside because it was damaged", Server(|at| Box::pin(parts::detached(at)))),
        check(
            "node/mutations",
            "ALTER UPDATE and DELETE work that fails or takes more than a day",
            Server(|at| Box::pin(parts::mutations(at))),
        ),
        check(
            "node/system-logs",
            "ClickHouse's own log tables that never shrink",
            Server(|at| Box::pin(logs::system_logs(at))),
        ),
        check(
            "node/memory-limit",
            "a memory limit above what the machine has",
            Server(|at| Box::pin(limits::memory(at))),
        ),
        check(
            "node/os-settings",
            "limits on open files and memory mappings that are too low",
            Server(|at| Box::pin(limits::os(at))),
        ),
        check(
            "node/dictionaries",
            "dictionaries that do not load or no longer update",
            Server(|at| Box::pin(workload::dictionaries(at))),
        ),
        check("node/backups", "shards without a recent backup", Cluster(|cx, s| Box::pin(backups::overdue(cx, s)))),
    ]
}

type Found<'a> = BoxFuture<'a, Result<Looked>>;

enum Look {
    /// At each ClickHouse server.
    Server(for<'a> fn(At<'a>) -> Found<'a>),
    /// At each machine, including those that only run Keeper.
    Machine(for<'a> fn(At<'a>) -> Found<'a>),
    /// At all servers together.
    Cluster(for<'a> fn(&'a CheckCx, &'a Shared) -> Found<'a>),
}

struct Entry {
    id: &'static str,
    about: &'static str,
    look: Look,
    shared: Arc<Shared>,
}

#[async_trait]
impl Check for Entry {
    fn id(&self) -> &'static str {
        self.id
    }

    fn about(&self) -> &'static str {
        self.about
    }

    async fn run(&self, cx: &CheckCx) -> Result<Looked> {
        let shared = &*self.shared;
        let at = |node| At { cx, node, shared };
        let mut looked = match self.look {
            Look::Server(look) => look_at_each(cx.topology.with_role(Role::Server), |node| look(at(node))).await,
            Look::Machine(look) => look_at_each(cx.topology.live(), |node| look(at(node))).await,
            Look::Cluster(look) => look(cx, shared).await?,
        };
        for finding in &mut looked.findings {
            self.id.clone_into(&mut finding.check);
        }
        Ok(looked)
    }
}
