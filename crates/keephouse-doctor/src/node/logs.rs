//! The tables ClickHouse logs to.

use keephouse_core::Result;
use keephouse_core::check::{Finding, Looked, Severity};
use serde::Deserialize;

use super::facts::{At, percent, size};

#[derive(Debug, Clone, Deserialize)]
struct LogTable {
    name: String,
    bytes: u64,
    has_ttl: bool,
    disks_bytes: u64,
}

pub(super) async fn system_logs(at: At<'_>) -> Result<Looked> {
    let tables = at.tables().await?;
    let logs: Vec<LogTable> = at
        .rows(format!(
            "SELECT name, ifNull(total_bytes, 0) AS bytes, toBool(position(engine_full, ' TTL ') > 0) AS has_ttl,
                (SELECT sum(total_space) FROM system.disks WHERE is_remote = 0) AS disks_bytes
            FROM system.tables
            WHERE database = 'system' AND engine LIKE '%MergeTree' AND match(name, '_log(_[0-9]+)?$') AND {}
            ORDER BY bytes DESC",
            tables.readable
        ))
        .await?;
    Ok(at.seen(&tables, judge_log_tables(&at, &logs)))
}

fn judge_log_tables(at: &At, logs: &[LogTable]) -> Vec<Finding> {
    let left_over = |log: &&LogTable| log.name.ends_with(|c: char| c.is_ascii_digit());
    let judge = |logs: Vec<&LogTable>, message: &str, fix: &str| {
        let total: u64 = logs.iter().map(|log| log.bytes).sum();
        let disks = logs.first().map_or(0, |log| log.disks_bytes);
        let severity = if total > 0 && percent(total, disks) >= 5 {
            Severity::Warning
        } else if total >= 10 << 30 {
            Severity::Info
        } else {
            return None;
        };
        let mut evidence = vec![format!("{} on disks of {}", size(total), size(disks))];
        evidence.extend(logs.iter().take(3).map(|log| format!("system.{}: {}", log.name, size(log.bytes))));
        Some(at.finding(severity, message, evidence, fix))
    };
    let growing = judge(
        logs.iter().filter(|log| !log.has_ttl && !left_over(log)).collect(),
        "ClickHouse's own log tables keep everything for ever",
        "Give each of them a TTL in config.d, for example <query_log><ttl>event_date + INTERVAL 30 DAY \
         DELETE</ttl></query_log>, and restart. ClickHouse then starts new tables and renames these to query_log_0 and \
         so on, for you to drop",
    );
    let old = judge(
        logs.iter().filter(left_over).collect(),
        "log tables from before an upgrade or a changed TTL are still there; nothing writes to them",
        "Drop them when nobody needs their history. Above 50 GB that takes DROP TABLE ... SETTINGS \
         max_table_size_to_drop = 0",
    );
    [growing, old].into_iter().flatten().collect()
}

#[cfg(test)]
mod tests {
    use super::super::facts::Desk;
    use super::*;

    #[test]
    fn log_tables_count_by_their_share_of_the_disk() {
        const GIB: u64 = 1 << 30;
        let desk = Desk::default();
        let judge = |gib: u64, has_ttl, name: &str| {
            let log = LogTable { name: name.into(), bytes: gib * GIB, has_ttl, disks_bytes: 1000 * GIB };
            judge_log_tables(&desk.at(), &[log]).into_iter().map(|finding| finding.severity).collect::<Vec<_>>()
        };
        assert_eq!(judge(9, false, "query_log"), []);
        assert_eq!(judge(10, false, "query_log"), [Severity::Info]);
        assert_eq!(judge(50, false, "query_log"), [Severity::Warning]);
        assert_eq!(judge(500, true, "query_log"), []);
        assert_eq!(judge(50, true, "query_log_0"), [Severity::Warning]);
    }
}
