//! `BACKUP` and `RESTORE` that run by themselves on a server, whether anybody waits for them or not.

use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::event::Event;
use keephouse_core::plan::OpCx;
use keephouse_core::sql::{Query, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Result};
use serde::Deserialize;
use tokio::time::{Instant, sleep};

use super::catalogue::size;
use super::place::Place;
use super::store::{explain, with_role};

/// `system.backups` is empty after a restart of the server. The log, which may be turned off, still has
/// what ended before, and the start of what the restart has killed. It goes back for ever, and an answer
/// that is too long is cut, so only the newest jobs are asked for.
pub(super) const JOBS: &str = "SELECT id, argMax(status, trust) AS status, argMax(error, trust) AS error,
        max(bytes) AS bytes, toBool(max(is_live)) AS in_memory
    FROM (
        SELECT id, toString(b.status) AS state, substring(b.error, 1, 400) AS error, uncompressed_size AS bytes, start_time,
            state IN ('CREATING_BACKUP', 'RESTORING') AS runs, _table = 'backups' AS is_live,
            if(runs AND NOT is_live, 'DIED', state) AS status, multiIf(is_live, 2, runs, 0, 1) AS trust
        FROM merge('system', '^backup(s|_log)$') AS b
    ) WHERE is_live AND runs OR {prefix:String} != '' AND startsWith(id, {prefix:String})
    GROUP BY id ORDER BY max(is_live AND runs) DESC, max(start_time) DESC, id LIMIT 30";

const EVERY: Duration = Duration::from_secs(5);
/// How long a server may stay silent while its machine runs.
const SILENCE: Duration = Duration::from_secs(600);
/// How long to look for a job whose start was not confirmed.
const LOST_REPLY: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Job {
    pub id: String,
    pub status: String,
    error: String,
    bytes: u64,
    /// The server has not been restarted since, so it still knows every job that came later.
    pub in_memory: bool,
}

impl Job {
    pub fn runs(&self) -> bool {
        ["CREATING_BACKUP", "RESTORING"].contains(&self.status.as_str())
    }

    /// Only the log remembers it: the server was restarted meanwhile.
    fn died(&self) -> bool {
        self.status == "DIED"
    }

    pub fn is_done(&self) -> bool {
        ["BACKUP_CREATED", "RESTORED"].contains(&self.status.as_str())
    }

    /// Why it failed, in the words of the server.
    fn reason(self) -> String {
        if self.error.is_empty() { self.status } else { self.error }
    }

    /// The last part of the id. Every try has another number, because a server never takes an id twice.
    pub fn number(&self) -> u32 {
        self.id.rsplit(':').next().and_then(|number| number.parse().ok()).unwrap_or(0)
    }
}

/// Every job that runs on this server, and those that have ended and have an id with this beginning.
/// With an empty one, only those that run.
pub(super) async fn jobs(cx: &OpCx, node: &Node, prefix: &str) -> Result<Vec<Job>> {
    cx.sql.query(node, &Query::new(JOBS).param("prefix", prefix)).await?.decode()
}

/// [`jobs`] of several servers. One that does not answer has an error.
pub(super) async fn jobs_on(cx: &OpCx, nodes: &[&Node], prefix: &str) -> Vec<(Node, Result<Vec<Job>>)> {
    join_all(nodes.iter().map(async |node| ((*node).clone(), jobs(cx, node, prefix).await))).await
}

/// A profile may end statements that take long. That is meant for clients, and would break off a backup
/// or a restore of any size.
pub(super) fn without_limit(query: Query) -> Query {
    query.setting("max_execution_time", 0)
}

/// `BACKUP ... TO` or `RESTORE ... FROM` a folder, without the settings.
pub(super) struct Statement<'a> {
    /// Up to and with `TO` or `FROM`.
    pub sql: String,
    pub place: &'a Place,
    pub folder: &'a str,
    pub base: Option<&'a str>,
    /// Settings of this kind of statement. They are no secrets and hold nothing from outside.
    pub settings: Vec<&'static str>,
}

/// Start it. It goes on when the connection breaks.
pub(super) async fn start(cx: &OpCx, node: &Node, id: &str, statement: Statement<'_>) -> Result<()> {
    let Statement { sql, place, folder, base, settings } = statement;
    // ClickHouse takes no parameters here. The base is always named, because the address that is
    // written down in the backup is wrong once the bucket has been copied.
    let at = |folder: &str| format!("S3({})", literal(&place.url(folder)));
    let mut all = vec![format!("id = {}", literal(id))];
    all.extend(base.map(|base| format!("base_backup = {}", at(base))));
    all.extend(settings.into_iter().map(ToOwned::to_owned));
    let sql = format!("{sql} {} SETTINGS {} ASYNC", at(folder), all.join(", "));
    // The default is to try 1000 times, which hides a wrong right for hours.
    let query = without_limit(with_role(cx, node, sql).await?).setting("backup_restore_s3_retry_attempts", 100);
    let Err(error) = cx.sql.execute(node, &query).await else { return Ok(()) };
    if matches!(error, Error::Sql { code: Some(_), .. }) {
        return Err(explain(error));
    }
    // The answer was lost. The server knows whether it started.
    let deadline = Instant::now() + LOST_REPLY;
    while Instant::now() < deadline {
        if jobs(cx, node, id).await.is_ok_and(|jobs| jobs.iter().any(|job| job.id == id)) {
            return Ok(());
        }
        sleep(Duration::from_secs(2)).await;
    }
    Err(error)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Ended {
    Well,
    /// In the words of the server, so nobody may see it before [`super::store::failed`] has it.
    Badly(String),
    /// The server was restarted or the machine is gone, and the job with it.
    Vanished,
}

/// Wait until a job has ended.
///
/// # Errors
/// When the operator stops waiting, or the server stays silent. The job may still run then.
pub(super) async fn follow(cx: &OpCx, step: &str, node: &Node, id: &str) -> Result<Ended> {
    let mut heard = Instant::now();
    let mut told = Instant::now();
    loop {
        match jobs(cx, node, id).await {
            Ok(jobs) => {
                heard = Instant::now();
                let job = jobs.into_iter().find(|job| job.id == id && !job.died());
                let Some(job) = job else { return Ok(Ended::Vanished) };
                if !job.runs() {
                    return Ok(if job.is_done() { Ended::Well } else { Ended::Badly(job.reason()) });
                }
                if told.elapsed() >= Duration::from_secs(30) {
                    told = heard;
                    let message = format!("{} has copied {}", node.name, size(job.bytes));
                    cx.events.emit(Event::StepProgress { step: step.to_owned(), message });
                }
            }
            Err(error) if heard.elapsed() < SILENCE => {
                if let Ok(topology) = cx.cloud.topology(&cx.cluster).await
                    && !topology.live().any(|n| n.id == node.id && n.state == NodeState::Running)
                {
                    return Ok(Ended::Vanished);
                }
                let message = format!("{} does not answer: {}", node.name, brief(error));
                cx.events.emit(Event::StepProgress { step: step.to_owned(), message });
            }
            Err(error) => return Err(error),
        }
        if cx.stop.is_stopped() {
            let message = format!("{} goes on by itself; run the same command again to wait for it", node.name);
            cx.events.emit(Event::Warning { message });
            return Err(Error::Stopped { next: step.to_owned() });
        }
        sleep(EVERY).await;
    }
}
