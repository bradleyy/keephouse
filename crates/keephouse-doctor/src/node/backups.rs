//! Whether each shard has a recent backup, as far as ClickHouse's own `BACKUP` goes.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::check::{CheckCx, Finding, Looked, Severity};
use keephouse_core::text::{brief, one_line};
use keephouse_core::{Node, Result};
use serde::Deserialize;

use super::facts::{At, Shared, ago, finding};
use crate::ask_each;

const DAY: u64 = 86_400;

/// The last state of one backup in the log of one server.
#[derive(Debug, Clone, Deserialize)]
struct Backup {
    id: String,
    /// Where it went, for example `S3('https://bucket/app/2026-12-24')`. ClickHouse takes secrets out of it.
    name: String,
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

    /// The name without what a job changes from one time to the next, which is a date or a number.
    fn job(&self) -> String {
        let mut job = self.name.replace(|c: char| c.is_ascii_digit(), "#");
        while job.contains("##") {
            job = job.replace("##", "#");
        }
        job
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
            findings.extend(judge(shard, once_each(backups), shared.max_backup_age));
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
                "SELECT id, name, toString(status) AS status, error, start_time, end_time, event_time_microseconds
                FROM system.{} WHERE event_date > today() - {days}",
                log.name
            )
        })
        .collect();
    let backups = at
        .rows(format!(
            "SELECT id, any(name) AS name, argMax(status, event_time_microseconds) AS status,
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

fn judge(shard: &str, backups: Vec<Backup>, max_age: Option<Duration>) -> Vec<Finding> {
    let days = days(max_age);
    too_old(shard, &backups, max_age).or_else(|| failing_beside_others(shard, &backups, days)).into_iter().collect()
}

/// How old the last backup may get, and the pause that this follows from, when there were enough to show one.
fn patience(good: &[u64]) -> (u64, Option<u64>) {
    const WITHOUT_HABIT: u64 = 7 * DAY;
    /// Nobody needs to hear on the same day that a daily backup is late.
    const SHORTEST: u64 = 26 * 3600;
    const LONGEST: u64 = 35 * DAY;
    // A job that backs up each database or each replica on its own makes several in a row, maybe for hours.
    let mut runs: Vec<u64> = Vec::new();
    for age in good {
        if runs.last().is_none_or(|last| age - last >= DAY / 2) {
            runs.push(*age);
        }
    }
    let mut pauses: Vec<_> = runs.windows(2).map(|pair| pair[1] - pair[0]).collect();
    pauses.sort_unstable();
    if pauses.len() < 2 {
        return (WITHOUT_HABIT, None);
    }
    let usual = pauses[pauses.len() / 2];
    // A job that rests at the weekend has long pauses too. A single gap in a long history is none of these.
    let long = pauses[pauses.len() * 9 / 10];
    ((usual * 2).max(long + DAY / 2).clamp(SHORTEST, LONGEST), Some(usual))
}

fn too_old(shard: &str, backups: &[Backup], max_age: Option<Duration>) -> Option<Finding> {
    let good: Vec<_> = backups.iter().filter(|b| b.is_good()).map(|b| b.secs_ago).collect();
    let newest = good.first().copied();
    let since: Vec<_> =
        backups.iter().filter(|b| b.has_failed() && newest.is_none_or(|newest| b.secs_ago < newest)).collect();
    let (limit, usual) = max_age.map_or_else(|| patience(&good), |max_age| (max_age.as_secs(), None));
    if newest.is_some_and(|age| age <= limit) {
        return None;
    }

    let mut evidence = Vec::new();
    evidence.push(match newest {
        Some(age) => format!("the last good one ended {} ago", ago(age)),
        None => format!("system.backup_log has no good one in the last {} days", days(max_age)),
    });
    evidence.extend(usual.map(|usual| format!("they used to come every {}", ago(usual))));
    evidence.extend(max_age.map(|_| format!("max_backup_age_hours in kh.toml allows {}", ago(limit))));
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

/// The last attempt of some job failed, while other backups work.
fn failing_beside_others(shard: &str, backups: &[Backup], days: u64) -> Option<Finding> {
    /// Long enough for a daily job to show it again, and short enough for one attempt by hand to be forgotten.
    const RECENT: u64 = 2 * DAY;
    let mut jobs = BTreeMap::new();
    for backup in backups {
        jobs.entry(backup.job()).or_insert(backup);
    }
    let mut failing: Vec<_> = jobs.into_values().filter(|b| b.has_failed() && b.secs_ago < RECENT).collect();
    failing.sort_unstable_by_key(|backup| backup.secs_ago);
    let last = failing.first()?;
    let mut evidence: Vec<_> = failing
        .iter()
        .take(3)
        .map(|b| format!("{} failed {} ago: {}", one_line(&b.name), ago(b.secs_ago), b.error()))
        .collect();
    let same = backups.iter().filter(|b| b.has_failed() && b.job() == last.job()).count();
    evidence.push(format!("{same} of the first one failed in the last {days} days"));
    evidence.extend((failing.len() > 3).then(|| format!("and {} others", failing.len() - 3)));
    Some(finding(
        Severity::Warning,
        format!("shard {shard}"),
        "a backup fails while others work, so part of the data may have no recent one",
        evidence,
        "Repair what the error names, then run that backup again. This stays until one with the same name, apart from \
         numbers in it, has worked, or for two days",
    ))
}

#[cfg(test)]
mod tests {
    use keephouse_core::sql::Rows;
    use keephouse_testkit::{Fault, Kind, On, SimCluster};
    use serde_json::json;

    use super::super::facts::Desk;
    use super::*;

    fn made(id: &str, name: &str, status: &str, hours: u64) -> Backup {
        let (id, name, status) = (id.into(), name.into(), status.into());
        Backup { id, name, status, secs_ago: hours * 3600, error: String::new(), interrupted: false }
    }

    #[test]
    fn a_backup_is_late_by_the_habit_of_the_cluster() {
        let late = |minutes: &[u64]| {
            let good: Vec<_> = minutes.iter().map(|age| age * 60).collect();
            good[0] > patience(&good).0
        };
        let hours = |hours: &[u64]| late(&hours.iter().map(|age| age * 60).collect::<Vec<_>>());
        // Too few to show a habit: a week.
        assert!(!hours(&[160]) && hours(&[170]) && !hours(&[160, 184]));
        // Once a day.
        assert!(!hours(&[47, 71, 95]) && hours(&[49, 73, 97]));
        // Once a month is a habit, too, but nobody makes backups every minute for long.
        assert!(!hours(&[800, 1520, 2240]) && !hours(&[5, 6, 7]));
        // Two servers, each once a day at the same time.
        assert!(!hours(&[47, 47, 71, 71, 95, 95]));
        // Every hour, and by hand three times in a row.
        let hourly: Vec<_> = (0..200).collect();
        assert!(!hours(&hourly.iter().map(|age| age + 25).collect::<Vec<_>>()));
        assert!(hours(&hourly.iter().map(|age| age + 27).collect::<Vec<_>>()));
        assert!(!late(&[7 * 60, 7 * 60 + 15, 7 * 60 + 30]));
        // Five databases in turn, 30 minutes each, every night.
        let nightly = |late: u64| {
            let nights = (0..3).flat_map(move |night| (0..5).map(move |n| late * 60 + night * 1440 + n * 30));
            nights.collect::<Vec<_>>()
        };
        assert!(!late(&nightly(7)) && !late(&nightly(40)) && late(&nightly(49)));
        // Not at the weekend.
        let working_days = [0, 1, 2, 3, 4, 7, 8, 9, 10, 11, 14, 15].map(|day| day * 24);
        let since = |late: u64| working_days.map(|age| age + late);
        assert!(!hours(&since(71)) && hours(&since(85)));
        // One outage long ago does not make it patient.
        let mut daily: Vec<_> = (0..40).map(|day| 49 + day * 24).collect();
        daily.iter_mut().skip(30).for_each(|age| *age += 240);
        assert!(hours(&daily));
    }

    #[test]
    fn a_job_that_fails_is_told_although_another_works() {
        let judge = |backups: &[Backup]| judge("1", once_each(backups.to_vec()), None);
        let night = |day: u64, status| made(&format!("b{day}"), &format!("S3('big/2026-12-{day}')"), status, 24 * day);
        let small =
            |day: u64| made(&format!("s{day}"), &format!("S3('small/2026-12-{day}')"), "BACKUP_CREATED", 24 * day);
        let mut nights: Vec<_> = (0..4).flat_map(|day| [night(day, "BACKUP_FAILED"), small(day)]).collect();
        let found = judge(&nights);
        assert_eq!((found.len(), found[0].severity), (1, Severity::Warning));
        assert_eq!(found[0].evidence.len(), 2);
        assert!(found[0].evidence[0].starts_with("S3('big/2026-12-0') failed 0 s ago"), "{found:?}");
        assert!(found[0].evidence[1].starts_with("4 of the first one"), "{found:?}");
        // Tried again, it worked.
        nights.push(Backup { id: "again".into(), ..night(0, "BACKUP_CREATED") });
        nights.iter_mut().filter(|b| b.id == "b0").for_each(|b| b.secs_ago += 600);
        assert_eq!(judge(&nights), []);
        // One that failed by hand some days ago is forgotten.
        assert_eq!(judge(&[small(0), made("x", "File('x')", "BACKUP_FAILED", 50)]), []);
        assert_eq!(judge(&[small(0), made("x", "File('x')", "BACKUP_FAILED", 40)]).len(), 1);
    }

    #[test]
    fn a_part_is_no_backup_when_the_server_that_led_it_failed() {
        let desk = Desk::default();
        // The two servers are in different shards, so the log of each tells only half of it.
        let led = |status: &str| {
            let lead = made("a", "x", status, 1);
            let part = made("a-internal-ch2", "x", "BACKUP_CREATED", 1);
            settled(
                &part,
                &parents(&[(desk.at().node, Seen { backups: vec![lead], has_data: Some(true), hidden: None })]),
            )
        };
        assert_eq!(judge("2", vec![led("BACKUP_CREATED")], None), []);
        assert_eq!(judge("2", vec![led("BACKUP_FAILED")], None)[0].severity, Severity::Critical);
    }

    #[test]
    fn a_limit_in_the_configuration_replaces_the_habit() {
        let nights =
            |late: u64| (0..4).map(|day| made(&day.to_string(), "x", "BACKUP_CREATED", late + 24 * day)).collect();
        let judge = |late, hours: u64| judge("1", nights(late), Some(Duration::from_secs(hours * 3600)));
        // By habit, both would be the other way round.
        let [found] = judge(30, 26).try_into().unwrap();
        assert_eq!(found.severity, Severity::Warning);
        assert_eq!(found.evidence, ["the last good one ended 30 h ago", "max_backup_age_hours in kh.toml allows 26 h"]);
        assert_eq!(judge(90, 100), []);
    }

    #[tokio::test]
    async fn a_replica_that_does_not_answer_may_hold_the_only_record() {
        let look = async |silent: Option<&str>| {
            let sim = SimCluster::shape(1, 2).build();
            let one = |columns: &[&str], row: Vec<serde_json::Value>| {
                let rows = Rows { columns: columns.iter().map(ToString::to_string).collect(), rows: vec![row] };
                move |_: &mut keephouse_testkit::Ask, _: &keephouse_core::sql::Query| Ok(rows.clone())
            };
            let databases = vec![json!(100), json!([["app", 1]])];
            sim.on_sql("SELECT uptime() ... FROM system.databases", one(&["uptime_secs", "databases"], databases));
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
