//! Rows on their way to a server that is about to leave.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::OnceLock;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::Event;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::{Query, ident};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Role};
use keephouse_server::system;
use serde::Deserialize;
use tokio::time::{Instant, sleep};

/// The folder holds the password of the user when it is named after the addresses. Never print it.
pub(crate) const QUEUES: &str = "SELECT database, table, data_path, sum(data_files) AS files, \
     sum(broken_data_files) AS broken FROM system.distribution_queue \
     WHERE data_files > 0 OR broken_data_files > 0 OR broken_data_compressed_bytes > 0 GROUP BY database, table, data_path";

/// Sends on what other servers hold for the node that goes.
///
/// A `Distributed` table answers an insert before the rows have left, and keeps them in a folder for
/// each destination. With `internal_replication`, as in the lists that keephouse writes, any replica of
/// the shard takes them. Otherwise some folders are for one replica only, and their rows would stay
/// there for ever once it is gone. This has to run while the servers still list the node, because a
/// folder may be named after its place in that list.
pub(super) struct SendQueued {
    id: String,
    node: Node,
    policy: RemovalPolicy,
    warned_of_broken: OnceLock<()>,
    warned_of_loss: OnceLock<()>,
}

#[derive(Debug, Deserialize)]
struct Queue {
    database: String,
    table: String,
    data_path: String,
    files: u64,
    /// ClickHouse has put them aside, and never sends them.
    broken: u64,
}

struct Held {
    on: Node,
    database: String,
    table: String,
    files: u64,
    broken: u64,
}

impl fmt::Display for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{} on {} ({} files)", self.database, self.table, self.on.name, self.files)
    }
}

impl SendQueued {
    pub fn new(node: &Node, policy: RemovalPolicy) -> Self {
        Self {
            id: format!("send-queued:{}", node.name),
            node: node.clone(),
            policy,
            warned_of_broken: OnceLock::new(),
            warned_of_loss: OnceLock::new(),
        }
    }

    async fn held(&self, cx: &OpCx) -> Result<Vec<Held>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let others = topology.with_role(Role::Server).filter(|n| n.id != self.node.id && n.state == NodeState::Running);
        let mut held = Vec::new();
        for other in others {
            let queues = cx.sql.query(other, &Query::new(QUEUES)).await?.decode::<Queue>()?;
            if queues.is_empty() {
                continue;
            }
            let members = system::clusters(cx.sql.as_ref(), other).await?;
            let places = members.iter().filter(|m| m.host_name == self.node.host);
            let places = places.map(|m| (m.shard_num, m.replica_num)).collect();
            let stuck = queues.into_iter().filter(|q| is_only_for(&q.data_path, &self.node.host, &places));
            held.extend(stuck.map(|Queue { database, table, files, broken, .. }| Held {
                on: other.clone(),
                database,
                table,
                files,
                broken,
            }));
        }
        // They stay where they are when the node is gone, so waiting for them would be in vain.
        let broken = held.iter().filter(|held| held.broken > 0);
        let broken: Vec<_> =
            broken.map(|h| format!("{}.{} on {} ({})", h.database, h.table, h.on.name, h.broken)).collect();
        if !broken.is_empty() && self.warned_of_broken.set(()).is_ok() {
            let message = format!(
                "ClickHouse has put aside damaged files with rows for {}, and does not send them. They stay where they \
                 are: {}",
                self.node.name,
                broken.join(", ")
            );
            cx.events.emit(Event::Warning { message });
        }
        held.retain(|held| held.files > 0);
        Ok(held)
    }
}

/// Whether nobody but `host` takes the files in this folder. `places` are its shard and replica numbers in
/// the lists of the server.
fn is_only_for(data_path: &str, host: &str, places: &BTreeSet<(u32, u32)>) -> bool {
    let folder = data_path.trim_end_matches('/').rsplit('/').next().unwrap_or_default();
    let numbers = folder.strip_prefix("shard").and_then(|rest| rest.split_once("_replica"));
    if let Some((shard, replica)) = numbers.and_then(|(s, r)| Some((s.parse().ok()?, r.parse().ok()?))) {
        return places.contains(&(shard, replica));
    }
    // `user:password@host:port#database`, more than one with commas in between, and `%2D` for a `-`.
    let encoded: String = host
        .bytes()
        .map(|b| if b.is_ascii_alphanumeric() || b == b'_' { char::from(b).to_string() } else { format!("%{b:02X}") })
        .collect();
    let is_it = |address: &str| {
        let place = address.rsplit_once('@').map(|(_, place)| place);
        place.and_then(|place| place.split_once(':')).is_some_and(|(host, _)| host == encoded)
    };
    folder.split(',').all(is_it)
}

fn list(held: &[Held]) -> String {
    held.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
}

#[async_trait]
impl Step for SendQueued {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Send on the rows that other servers hold for {}", self.node.name)
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(35 * 60)
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let held = self.held(cx).await?;
        if held.is_empty() {
            return Ok(StepState::Done);
        }
        if system::server(cx.sql.as_ref(), &self.node).await.is_ok() {
            return Ok(StepState::Ready);
        }
        if self.policy.accept_unknown_parts {
            if self.warned_of_loss.set(()).is_ok() {
                let message = format!(
                    "{} does not answer, and only it can take the rows that wait in {}. They stay in these files and \
                     reach no table, unless the cluster is written with internal_replication off",
                    self.node.name,
                    list(&held)
                );
                cx.events.emit(Event::Warning { message });
            }
            return Ok(StepState::Done);
        }
        let reason =
            format!("only {} can take rows that wait in {}, and it does not answer", self.node.name, list(&held));
        Ok(StepState::Blocked(vec![Refusal::new("rows-for-node", reason).with_fix(
            "Bring it back, or accept that unknown data is lost with it, with --accept-unknown-parts. When the cluster is written with \
             internal_replication off, its other replicas have got these rows too",
        )]))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        const PATIENCE: Duration = Duration::from_secs(30 * 60);
        let deadline = Instant::now() + PATIENCE;
        loop {
            // New files may come until the lists no longer have the node.
            let held = self.held(cx).await?;
            if held.is_empty() {
                return Ok(());
            }
            let mut failed = None;
            for Held { on, database, table, .. } in &held {
                let flush = format!("SYSTEM FLUSH DISTRIBUTED {}.{}", ident(database), ident(table));
                let flush = Query::new(flush).with_timeout(Duration::from_secs(20 * 60));
                failed = cx.sql.execute(on, &flush).await.err().or(failed);
            }
            if Instant::now() >= deadline {
                let why = failed.map(|error| format!(": {}", brief(error))).unwrap_or_default();
                let what = format!("{} to take the rows in {}{why}", self.node.name, list(&held));
                return Err(Error::Timeout { what, after: PATIENCE });
            }
            if failed.is_some() {
                sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_is_for_the_node_only_when_nobody_else_can_take_it() {
        let places = BTreeSet::from([(1, 2)]);
        let only = |folder: &str| {
            is_only_for(&format!("/var/lib/clickhouse/store/abc/abcdef/{folder}/"), "ch-1-2.db", &places)
        };
        for folder in [
            "shard1_replica2",
            "default@ch%2D1%2D2%2Edb:9000",
            "app:pass%40word@ch%2D1%2D2%2Edb:9000#logs",
            "a@ch%2D1%2D2%2Edb:9000,a@ch%2D1%2D2%2Edb:9001",
        ] {
            assert!(only(folder), "{folder}");
        }
        for folder in [
            "shard1_all_replicas",
            "shard1_replica1",
            "shard2_replica2",
            "default@ch%2D1%2D1%2Edb:9000,default@ch%2D1%2D2%2Edb:9000",
            "default@ch%2D1%2D22%2Edb:9000",
            "ch%2D1%2D2%2Edb@other:9000",
            "",
        ] {
            assert!(!only(folder), "{folder}");
        }
    }
}
