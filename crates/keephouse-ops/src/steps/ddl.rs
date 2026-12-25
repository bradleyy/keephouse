//! `ON CLUSTER` statements that a new server will never get.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::Query;
use keephouse_core::{NodeState, Refusal, Result, Role};
use serde::Deserialize;

use super::{MINUTE, Target, done_when, wait};

/// An entry in the queue names the hosts that were in the list when the statement was sent. These are the
/// ones without `host`, and where they have not run yet. One that failed on a host is over there.
pub(crate) const PASSED_BY: &str = "SELECT entry, groupArrayIf(on_host, is_open) AS hosts FROM ( \
     SELECT q.entry AS entry, ifNull(q.host, '') AS on_host, \
         ifNull(toString(q.status), 'Unknown') != 'Finished' AND ifNull(q.exception_code, 0) = 0 AS is_open \
     FROM system.distributed_ddl_queue AS q WHERE q.cluster = {cluster:String} \
     ) GROUP BY entry HAVING NOT has(groupArray(on_host), {host:String}) AND notEmpty(hosts) ORDER BY entry";

/// Waits until the other servers have run the statements that passed the new one by.
///
/// They ran one after the other on every host in the list, and one that takes long holds up those behind it.
/// What they make can be copied only when they are through. Statements from now on have the new server in
/// their list, so this comes after the change of the lists, and it ends.
pub struct WaitDdl {
    id: String,
    new: Target,
}

/// A statement that fills a table may take hours. Nobody uses the new server yet, so waiting costs nothing.
const PATIENCE: Duration = Duration::from_secs(24 * 3600);

impl WaitDdl {
    #[must_use]
    pub fn new(new: Target) -> Self {
        Self { id: format!("wait-ddl:{}", new.name()), new }
    }

    async fn open(&self, cx: &OpCx) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Task {
            entry: String,
            hosts: Vec<String>,
        }
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let new = self.new.find(&topology)?.ok_or_else(|| self.new.missing())?;
        let query = Query::new(PASSED_BY).param("cluster", &cx.clickhouse_cluster).param("host", &new.host);
        // Entries for hosts that left stay for days.
        let runs = |host: &String| {
            let mut servers = topology.with_role(Role::Server);
            servers.any(|n| n.host == *host && n.state == NodeState::Running)
        };
        let tasks = cx.sql.query(new, &query).await?.decode::<Task>()?;
        let open = tasks.into_iter().filter_map(|Task { entry, hosts }| {
            let hosts: Vec<_> = hosts.into_iter().filter(runs).collect();
            (!hosts.is_empty()).then(|| format!("the ON CLUSTER statement {entry} runs on {}", hosts.join(", ")))
        });
        Ok(open.collect())
    }
}

#[async_trait]
impl Step for WaitDdl {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Wait for the ON CLUSTER statements that do not know {}", self.new.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        PATIENCE + MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(done_when(self.open(cx).await?.is_empty()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let open = wait(cx, &self.id, PATIENCE, || self.open(cx)).await;
        if open.is_empty() {
            return Ok(());
        }
        let refusal = Refusal::new("ddl-running", open.join("; ")).with_fix(
            "Look into system.distributed_ddl_queue and at the log of that server, then run the command again",
        );
        Err(refusal.into())
    }
}
