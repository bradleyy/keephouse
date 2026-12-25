//! `ON CLUSTER` statements that did not run everywhere.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::Query;
use keephouse_core::{Error, Node};
use keephouse_server::system::ClusterMember;
use serde::Deserialize;

use super::facts::{Look, Place, array};
use super::{Seen, ago, finding};
use crate::Gaps;
use crate::gaps::shows_all_rows;
use keephouse_core::text::{brief, statement};

/// How long the client that sent the statement waits by default (`distributed_ddl_task_timeout`).
const PATIENCE_SECS: u64 = 180;

/// ClickHouse removes the oldest entries when there are more than a thousand. One that it is removing looks as
/// if no host had run it, but not for this long.
const REMOVAL: Duration = Duration::from_secs(3);

/// The newest attempt at one statement on one host. Repeating a statement that failed settles it.
#[derive(Debug, Clone, Deserialize)]
struct Task {
    host: String,
    entry: String,
    /// With `?` for every literal, because it can hold a password.
    statement: String,
    age_secs: u64,
    finished: bool,
    exception_code: i32,
    exception_text: String,
    /// Hosts on which the same attempt worked.
    worked_on: u64,
}

pub(super) async fn stuck(look: &Look<'_>) -> Seen {
    let mut gaps = Gaps::default();
    let tasks = match read(look).await {
        Ok(tasks) if tasks.iter().any(|task| !task.finished) => {
            tokio::time::sleep(REMOVAL).await;
            read(look).await.map(|now| settled(&tasks, now))
        }
        first => first,
    };
    let tasks = match tasks {
        Ok(tasks) => tasks,
        Err(error) => {
            gaps.add("", format!("no server could read the queue of ON CLUSTER statements: {error}"));
            return (Vec::new(), gaps);
        }
    };

    let mut findings = Vec::new();
    let mut waiting: BTreeMap<&str, Vec<&Task>> = BTreeMap::new();
    for task in &tasks {
        if task.exception_code != 0 && task.worked_on > 0 {
            findings.push(judge_failed(task));
        } else if !task.finished {
            waiting.entry(&task.host).or_default().push(task);
        }
    }
    if waiting.is_empty() {
        return (findings, gaps);
    }
    let known = known_hosts(look).await;
    let listed = |host: &str| known.iter().flatten().find(|h| h.host_name == host);
    let address = |host: &str| listed(host).map_or("", |h| h.host_address.as_str());
    let places = look.places(waiting.keys().map(|host| (*host, address(host)))).await;
    for (host, tasks) in waiting {
        let mut unclear = |place: &str, why: &dyn std::fmt::Display| {
            gaps.add(place, format!("{} ON CLUSTER statement(s) wait for {host}, and {why}", tasks.len()));
        };
        let state = match (places.of(host), &known) {
            (Place::Machine(node), _) => match running(look, node).await {
                Ok(entries) if tasks.iter().any(|t| entries.contains(&t.entry)) => State::Running,
                Ok(_) => match shows_all_rows(&*look.cx.sql, node, &["processes"]).await {
                    Ok(()) => State::Idle,
                    Err(error) => {
                        unclear(&node.name, &error);
                        continue;
                    }
                },
                // The server answers, so it is not silent.
                Err(error @ Error::Sql { code: Some(_), .. }) => {
                    unclear(&node.name, &error);
                    continue;
                }
                Err(_) => State::Silent,
            },
            (_, Err(error)) => {
                unclear("", &format!("no server could list remote_servers: {error}"));
                continue;
            }
            // The host was replaced. Nobody waits for it, and ClickHouse removes the entries after a week.
            (_, Ok(_)) if listed(host).is_none() => continue,
            (Place::Unclear(why), _) => {
                unclear("", &why);
                continue;
            }
            (Place::Elsewhere, _) => State::Unknown,
        };
        findings.push(judge_waiting(host, &tasks, state));
    }
    (findings, gaps)
}

/// The queue is in Keeper, so one server is enough.
async fn read(look: &Look<'_>) -> Result<Vec<Task>, Error> {
    let mut last = Error::Other("there is no server to ask".into());
    let ask = |node| async move {
        shows_all_rows(&*look.cx.sql, node, &["distributed_ddl_queue"]).await?;
        look.rows(node, Query::new(TASKS).param("secs", PATIENCE_SECS)).await
    };
    for node in look.servers() {
        match ask(node).await {
            Ok(tasks) => return Ok(tasks),
            Err(error) => last = error,
        }
    }
    Err(last)
}

/// What the queue shows now, without the entries that wait only since `before`.
fn settled(before: &[Task], mut now: Vec<Task>) -> Vec<Task> {
    let waited = |task: &Task| before.iter().any(|b| !b.finished && (&b.host, &b.entry) == (&task.host, &task.entry));
    now.retain(|task| task.finished || waited(task));
    now
}

const TASKS: &str = r"WITH latest AS (
    SELECT host, max(entry) AS last_entry,
        argMax(query, entry) AS last_query, argMax(query_create_time, entry) AS created,
        argMax(toString(status), entry) = 'Finished' AS done, argMax(exception_code, entry) AS code,
        argMax(exception_text, entry) AS text
    FROM (
        SELECT entry, ifNull(q.host, '') AS host, query, query_create_time, ifNull(q.status, 'Unknown') AS status,
            ifNull(q.exception_code, 0) AS exception_code, ifNull(q.exception_text, '') AS exception_text
        FROM system.distributed_ddl_queue AS q
    )
    GROUP BY host, cityHash64(replaceRegexpAll(query, ' UUID \'[0-9a-f-]+\'', ''))
)
SELECT host, last_entry AS entry, normalizeQuery(last_query) AS statement, toBool(done) AS finished,
    code AS exception_code, text AS exception_text, greatest(dateDiff('second', created, now()), 0) AS age_secs,
    worked_on
FROM (SELECT *, countIf(done AND code = 0) OVER (PARTITION BY last_entry) AS worked_on FROM latest)
WHERE (code != 0 AND created > now() - INTERVAL 1 DAY) OR (NOT done AND created < now() - {secs:UInt32})
ORDER BY entry, host";

/// Takes the alarm out of findings about objects, given by name, that a waiting `ON CLUSTER` statement is about.
/// A server that was down catches up one statement after the other. What waits too long is for [`stuck`].
pub(super) async fn allow_for_queue(look: &Look<'_>, found: Vec<(String, Finding)>) -> Vec<Finding> {
    #[derive(Deserialize)]
    struct Waiting {
        name: String,
        hosts: Vec<String>,
    }
    let alarms: Vec<_> = found.iter().filter(|(_, f)| f.severity > Severity::Info).map(|(n, _)| n.clone()).collect();
    if alarms.is_empty() {
        return found.into_iter().map(|(_, finding)| finding).collect();
    }
    let names = array(alarms);
    let mut waiting = BTreeMap::new();
    for node in look.servers() {
        // The statements stay on the server, because they can hold passwords.
        let query = Query::new(
            r"SELECT name, arraySort(groupUniqArray(ifNull(host, ''))) AS hosts
            FROM system.distributed_ddl_queue ARRAY JOIN {names:Array(String)} AS name
            WHERE ifNull(toString(status), '') != 'Finished' AND query_create_time > now() - {secs:UInt32}
                AND match(query, concat('(^|\\W)', regexpQuoteMeta(name), '(\\W|$)'))
            GROUP BY name",
        );
        let query = query.param("names", &names).param("secs", PATIENCE_SECS);
        if let Ok(rows) = look.rows::<Waiting>(node, query).await {
            waiting = rows.into_iter().map(|w| (w.name, w.hosts)).collect();
            break;
        }
    }
    let allow = |(name, mut finding): (String, Finding)| {
        if let Some(hosts) = waiting.get(&name).filter(|_| finding.severity > Severity::Info) {
            finding.severity = Severity::Info;
            finding.evidence.push(format!("an ON CLUSTER statement about it has yet to run on {}", hosts.join(", ")));
            finding.fix =
                Some("Run the check again in a minute. cluster/stuck-ddl finds statements that do not run".into());
        }
        finding
    };
    found.into_iter().map(allow).collect()
}

/// The hosts in `remote_servers`, from the first server that answers.
async fn known_hosts(look: &Look<'_>) -> Result<Vec<ClusterMember>, Error> {
    let mut last = Error::Other("there is no server to ask".into());
    for node in look.servers() {
        match look.hosts(node).await {
            Ok(hosts) => return Ok((*hosts).clone()),
            Err(error) => last = error,
        }
    }
    Err(last)
}

/// Entries of the queue that the server is working on now. A long ALTER is not stuck.
async fn running(look: &Look<'_>, node: &Node) -> Result<Vec<String>, Error> {
    #[derive(Deserialize)]
    struct Entry {
        entry: String,
    }
    let query = Query::new(
        "SELECT extract(query, '^/\\\\* ddl_entry=([^ ]+) ') AS entry FROM system.processes
        WHERE startsWith(query, '/* ddl_entry=')",
    );
    Ok(look.rows::<Entry>(node, query).await?.into_iter().map(|e| e.entry).collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Running,
    /// The server answers, and is not working on it.
    Idle,
    Silent,
    /// No machine of this cluster has the name.
    Unknown,
}

fn judge_waiting(host: &str, tasks: &[&Task], state: State) -> Finding {
    let oldest = tasks.iter().map(|t| t.age_secs).max().unwrap_or_default();
    let mut evidence = vec![format!("{} statement(s), the oldest from {} ago", tasks.len(), ago(oldest))];
    evidence.extend(tasks.iter().take(3).map(|t| format!("{}: {}", t.entry, statement(&t.statement))));
    let (severity, message, fix) = match state {
        State::Running => (
            Severity::Info,
            "an ON CLUSTER statement is still running on this node",
            "Nothing to do. Later ON CLUSTER statements wait until it is done",
        ),
        State::Idle => (
            Severity::Critical,
            "the server runs, but does not carry out ON CLUSTER statements, so its tables fall behind the others",
            "Its host name in remote_servers must resolve to the server itself: see cluster/remote-servers. If it does, look \
             for DDLWorker in the server's log, and restart the server",
        ),
        State::Silent => (
            Severity::Warning,
            "ON CLUSTER statements wait for a node that does not answer",
            "Bring the node back; it then runs them. If it was replaced under another name, take the old name out of \
             remote_servers",
        ),
        State::Unknown => (
            Severity::Warning,
            "ON CLUSTER statements wait for a host that is not a machine of this cluster",
            "Take the host out of remote_servers on every node, or every ON CLUSTER statement waits for it until it times \
             out",
        ),
    };
    finding(severity, host, message, evidence, fix)
}

/// This is history. Whether the node still lacks the change is for the checks that compare nodes to say.
fn judge_failed(task: &Task) -> Finding {
    finding(
        Severity::Info,
        &task.host,
        "an ON CLUSTER statement failed on this node and worked on others; it is not tried again",
        vec![
            format!("{}, {} ago: {}", task.entry, ago(task.age_secs), statement(&task.statement)),
            format!("code {}: {}", task.exception_code, brief(&task.exception_text)),
            format!("worked on {} other node(s)", task.worked_on),
        ],
        "If schema/drift or access/drift finds that the change is missing on this node, fix the cause and run the \
         statement there without ON CLUSTER. Otherwise there is nothing to do",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(host: &str, entry: &str, finished: bool, exception_code: i32) -> Task {
        Task {
            host: host.into(),
            entry: entry.into(),
            statement: "DROP TABLE t".into(),
            age_secs: 200,
            finished,
            exception_code,
            exception_text: String::new(),
            worked_on: 1,
        }
    }

    #[test]
    fn an_entry_that_is_being_removed_is_not_waiting() {
        let before = [task("a", "query-1", false, 0), task("a", "query-3", false, 0)];
        let now = vec![
            task("a", "query-2", false, 0),
            task("a", "query-3", false, 0),
            task("b", "query-3", false, 0),
            task("b", "query-2", true, 57),
        ];
        let left: Vec<_> = settled(&before, now).into_iter().map(|t| format!("{} {}", t.host, t.entry)).collect();
        assert_eq!(left, ["a query-3", "b query-2"]);
    }
}
