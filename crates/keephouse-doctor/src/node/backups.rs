//! Whether each shard has a recent backup, as far as ClickHouse's own `BACKUP` goes.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::check::{CheckCx, Finding, Looked, Severity};
use keephouse_core::text::brief;
use keephouse_core::{Node, Result};
use serde::Deserialize;

use super::facts::{At, Shared};
use crate::ask_each;
use crate::common::{ago, finding};

const DAY: u64 = 86_400;

/// The last state of one backup in the log of one server.
#[derive(Debug, Clone, Deserialize)]
struct Backup {
    id: String,
    status: String,
    secs_ago: u64,
    error: String,
    /// It is still written down as running, by a server that has been restarted since.
    interrupted: bool,
}

impl Backup {
    fn is_good(&self) -> bool {
        self.status == "BACKUP_CREATED"
    }

    fn has_failed(&self) -> bool {
        self.interrupted || ["BACKUP_FAILED", "BACKUP_CANCELLED"].contains(&&*self.status)
    }

    fn error(&self) -> String {
        if self.interrupted { "the server stopped while it ran".into() } else { brief(&self.error) }
    }
}

struct Seen {
    backups: Vec<Backup>,
    /// Outside of the system's own databases. `None` when a part of them does not show.
    has_data: Option<bool>,
    /// Why, if so.
    hidden: Option<String>,
}

/// How many days of the log count.
fn days(max_age: Option<Duration>) -> u64 {
    const ENOUGH: u64 = 90;
    // A backup that the limit still allows must be among them.
    max_age.map_or(ENOUGH, |max_age| ENOUGH.max(max_age.as_secs() / DAY + 2))
}

pub(super) async fn overdue(cx: &CheckCx, shared: &Shared) -> Result<Looked> {
    let nodes = cx.topology.shards().into_values().flatten();
    let (answers, mut gaps) = ask_each(nodes, |node| ask(At { cx, node, shared })).await;
    for (node, seen) in &answers {
        seen.hidden.iter().for_each(|why| gaps.add(&node.name, why));
    }
    let mut findings = Vec::new();
    for (shard, nodes) in cx.topology.shards() {
        let on_shard: Vec<_> = answers.iter().filter(|(node, _)| nodes.iter().any(|n| n.id == node.id)).collect();
        // One replica may hold the only record, so no verdict of "none" while some of them did not answer.
        if on_shard.len() < nodes.len() {
            continue;
        }
        let parents = parents(&answers);
        let backups: Vec<_> =
            on_shard.iter().flat_map(|(_, seen)| &seen.backups).map(|b| settled(b, &parents)).collect();
        // Where nobody can say whether there is data, a backup shows that there was.
        let may_have_data = on_shard.iter().any(|(_, seen)| seen.has_data.unwrap_or(!backups.is_empty()));
        if may_have_data {
            findings.extend(judge(shard, &once_each(backups), shared.max_backup_age));
        }
    }
    Ok(gaps.finish(findings))
}

async fn ask(at: At<'_>) -> Result<Seen> {
    #[derive(Deserialize)]
    struct Table {
        name: String,
    }
    #[derive(Deserialize)]
    struct Data {
        rows: u64,
    }
    let tables = at.tables().await?;
    if let (Some(missing), true) = (&tables.missing, tables.hides_tables) {
        return at.unclear(missing);
    }
    let data: Vec<Data> = at
        .rows(format!(
            "SELECT sum(rows) AS rows FROM system.parts WHERE active AND database != 'system' AND {}",
            tables.readable
        ))
        .await?;
    // An upgrade renames the log to backup_log_0 and starts a new one.
    let logs: Vec<Table> = at
        .rows("SELECT name FROM system.tables WHERE database = 'system' AND match(name, '^backup_log(_[0-9]+)?$')")
        .await?;
    let has_rows = data.first().is_some_and(|data| data.rows > 0);
    let hidden = tables.missing.clone();
    let has_data = if has_rows || hidden.is_none() { Some(has_rows) } else { None };
    if logs.is_empty() {
        return Ok(Seen { backups: Vec::new(), has_data, hidden });
    }
    at.shows_all_rows(&logs.iter().map(|log| &*log.name).collect::<Vec<_>>()).await?;
    let days = days(at.shared.max_backup_age);
    let union: Vec<_> = logs
        .iter()
        .map(|log| {
            format!(
                "SELECT id, toString(status) AS status, error, start_time, end_time, event_time_microseconds
                FROM system.{} WHERE event_date > today() - {days}",
                log.name
            )
        })
        .collect();
    let backups = at
        .rows(format!(
            "SELECT id, argMax(status, event_time_microseconds) AS status,
                toUInt64(greatest(dateDiff('second', max(if(end_time > start_time, end_time, start_time)), now()), 0)) AS secs_ago,
                substring(argMax(error, event_time_microseconds), 1, 1000) AS error,
                toBool(status = 'CREATING_BACKUP' AND max(start_time) < now() - uptime()) AS interrupted
            FROM ({}) GROUP BY id HAVING status LIKE '%BACKUP%' ORDER BY secs_ago LIMIT 500 BY status",
            union.join(" UNION ALL ")
        ))
        .await?;
    Ok(Seen { backups, has_data, hidden })
}

/// The status of every backup by its own id, from whichever server ran it.
fn parents(answers: &[(&Node, Seen)]) -> BTreeMap<String, String> {
    let all = answers.iter().flat_map(|(_, seen)| &seen.backups);
    all.filter(|b| !b.id.contains(INTERNAL)).map(|b| (b.id.clone(), b.status.clone())).collect()
}

/// `BACKUP ... ON CLUSTER` writes a row `<id>-internal-<host>` on each other host.
const INTERNAL: &str = "-internal-";

/// The part of one host is worth nothing when the backup as a whole failed.
fn settled(backup: &Backup, parents: &BTreeMap<String, String>) -> Backup {
    let id = backup.id.split_once(INTERNAL).map_or(&*backup.id, |(id, _)| id);
    Backup { id: id.into(), status: parents.get(id).unwrap_or(&backup.status).clone(), ..backup.clone() }
}

/// One entry for each backup, however many servers took part, newest first. One failed part is a failed backup.
fn once_each(mut backups: Vec<Backup>) -> Vec<Backup> {
    backups.sort_by_cached_key(|b| (b.id.clone(), b.is_good(), b.error.is_empty()));
    backups.dedup_by(|a, b| a.id == b.id);
    backups.sort_unstable_by_key(|backup| backup.secs_ago);
    backups
}

fn judge(shard: &str, backups: &[Backup], max_age: Option<Duration>) -> Option<Finding> {
    const WITHOUT_A_SETTING: Duration = Duration::from_secs(7 * DAY);
    let newest = backups.iter().find(|b| b.is_good()).map(|b| b.secs_ago);
    let since: Vec<_> =
        backups.iter().filter(|b| b.has_failed() && newest.is_none_or(|newest| b.secs_ago < newest)).collect();
    let limit = max_age.unwrap_or(WITHOUT_A_SETTING).as_secs();
    if newest.is_some_and(|age| age <= limit) {
        return None;
    }

    let mut evidence = Vec::new();
    evidence.push(match newest {
        Some(age) => format!("the last good one ended {} ago", ago(age)),
        None => format!("system.backup_log has no good one in the last {} days", days(max_age)),
    });
    evidence.push(match max_age {
        Some(_) => format!("max_backup_age_hours in kh.toml allows {}", ago(limit)),
        None => format!("the limit is {}; max_backup_age_hours in kh.toml sets another", ago(limit)),
    });
    if let Some(last) = since.first() {
        evidence.push(format!("{} failed since, the last {} ago: {}", since.len(), ago(last.secs_ago), last.error()));
    }
    let subject = format!("shard {shard}");
    if newest.is_none() && since.is_empty() {
        return Some(finding(
            Severity::Warning,
            subject,
            "ClickHouse has no record of a backup",
            evidence,
            "Set up BACKUP DATABASE ... TO S3 on a schedule, and try a restore. Snapshots and other tools leave no \
             record in ClickHouse: if you use one, check it there",
        ));
    }
    let severity = if since.is_empty() { Severity::Warning } else { Severity::Critical };
    let message =
        if since.is_empty() { "the last backup is old" } else { "backups fail, and the last good one is old" };
    let fix = "Repair what the error names, or the job that starts the backups, then run one by hand";
    Some(finding(severity, subject, message, evidence, fix))
}

#[cfg(test)]
mod tests {
    use keephouse_core::sql::Rows;
    use keephouse_testkit::{Fault, Kind, On, SimCluster};
    use serde_json::json;

    use super::super::facts::Desk;
    use super::*;

    fn made(id: &str, status: &str, hours: u64) -> Backup {
        let (id, status) = (id.into(), status.into());
        Backup { id, status, secs_ago: hours * 3600, error: String::new(), interrupted: false }
    }

    #[test]
    fn a_backup_is_late_after_a_week_or_after_the_limit_in_the_configuration() {
        let judge = |age: u64, limit: Option<u64>| {
            let limit = limit.map(|hours| Duration::from_secs(hours * 3600));
            judge("1", &[made("a", "BACKUP_CREATED", age)], limit).map(|finding| finding.evidence)
        };
        assert_eq!((judge(168, None), judge(90, Some(100))), (None, None));
        let limit = "the limit is 7 days; max_backup_age_hours in kh.toml sets another";
        assert_eq!(judge(169, None).unwrap(), ["the last good one ended 7 days ago", limit]);
        let limit = "max_backup_age_hours in kh.toml allows 26 h";
        assert_eq!(judge(30, Some(26)).unwrap(), ["the last good one ended 30 h ago", limit]);
    }

    #[test]
    fn a_part_is_no_backup_when_the_server_that_led_it_failed() {
        let desk = Desk::default();
        // The two servers are in different shards, so the log of each tells only half of it.
        let judge = |status: &str| {
            let seen = Seen { backups: vec![made("a", status, 1)], has_data: Some(true), hidden: None };
            let part = settled(&made("a-internal-ch2", "BACKUP_CREATED", 1), &parents(&[(desk.at().node, seen)]));
            judge("2", &[part], None).map(|finding| finding.severity)
        };
        assert_eq!((judge("BACKUP_CREATED"), judge("BACKUP_FAILED")), (None, Some(Severity::Critical)));
    }

    #[tokio::test]
    async fn a_replica_that_does_not_answer_may_hold_the_only_record() {
        let look = async |silent: Option<&str>| {
            let sim = SimCluster::shape(1, 2).build();
            let one = |columns: &[&str], row: Vec<serde_json::Value>| {
                let rows = Rows { columns: columns.iter().map(ToString::to_string).collect(), rows: vec![row] };
                move |_: &mut keephouse_testkit::Ask, _: &keephouse_core::sql::Query| Ok(rows.clone())
            };
            let databases = one(&["databases"], vec![json!([["app", 1]])]);
            sim.on_sql("SELECT groupArray(...) AS databases FROM system.databases", databases);
            sim.on_sql("CHECK GRANT ...", one(&["result"], vec![json!(1)]));
            sim.on_sql("SELECT sum(rows) ...", one(&["rows"], vec![json!(5)]));
            sim.on_sql("SELECT name FROM system.tables ...", |_, _| {
                Ok(Rows { columns: vec!["name".into()], rows: vec![] })
            });
            if let Some(node) = silent {
                sim.inject(On::next(Kind::Query).matching(node).always(), Fault::Fails("connection refused".into()));
            }
            let (cx, shared) = (sim.check_cx(), Shared::default());
            let Looked { findings, gaps } = overdue(&cx, &shared).await.unwrap();
            (findings.len(), gaps.into_iter().map(|gap| gap.place).collect::<Vec<_>>())
        };
        // Both say that there is no record at all.
        assert_eq!(look(None).await, (1, vec![]));
        assert_eq!(look(Some("s1r2")).await, (0, vec!["s1r2".to_owned()]));
    }
}
