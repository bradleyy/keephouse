//! Logs without an end: the server's files, and the tables ClickHouse logs to.

use keephouse_core::Result;
use keephouse_core::check::{Finding, Looked, Severity};
use serde::Deserialize;

use super::facts::{At, FIND_SERVER, Facts, percent, size};
use crate::Gaps;

#[derive(Debug, Clone, Deserialize)]
struct Logger {
    log: String,
    error_log: String,
    /// Old files make way at this size, or never.
    log_limit: String,
    error_log_limit: String,
}

/// `$1` is the directory of the logs.
const LOG_FILES: &str = r#"
[ -d "$1" ] && printf 'total\t%s\n' "$(du -sB1 "$1" | cut -f 1)"
find "$1" -maxdepth 1 -type f -printf 'file\t%s\t%f\n' 2>/dev/null | sort -t "$(printf '\t')" -k 2 -nr | head -n 3
readlink "/proc/$pid/fd/1" >/dev/null && printf 'looked\tyes\n'
find "/proc/$pid/fd" -lname "$1/* (deleted)" -exec stat -L --printf 'deleted\t%s\n' {} + 2>/dev/null"#;

pub(super) async fn server_log(at: At<'_>) -> Result<Looked> {
    at.shows_all_rows(&["server_settings"]).await?;
    let rows: Vec<Logger> = at
        .rows(
            // The error log knows `size` only. So does the other one, as long as nobody has set `rotation`.
            "SELECT anyIf(value, name = 'logger.log') AS log, anyIf(value, name = 'logger.errorlog') AS error_log,
                anyIf(value, name = 'logger.size') AS error_log_limit,
                if(anyIf(changed, name = 'logger.rotation'), anyIf(value, name = 'logger.rotation'), error_log_limit) AS log_limit
            FROM system.server_settings
            WHERE name IN ('logger.log', 'logger.errorlog', 'logger.size', 'logger.rotation') HAVING count() = 4",
        )
        .await?;
    let Some(logger) = rows.into_iter().next() else {
        return at.unclear("this version does not show the settings of its log");
    };
    // An empty path means that ClickHouse logs to the console only, and the journal has limits of its own.
    let paths = [&logger.log, &logger.error_log];
    let Some((directory, _)) = paths.into_iter().find_map(|path| path.rsplit_once('/')) else {
        return Ok(Looked::default());
    };
    let facts = at.facts("measure the server logs", &[FIND_SERVER, LOG_FILES].concat(), &[directory]).await?;
    let mut gaps = Gaps::default();
    if facts.text("total").is_none() {
        gaps.add(&at.node.name, format!("cannot read the log directory {directory}"));
    } else if facts.text("looked").is_none() {
        gaps.add(&at.node.name, "cannot see which files the server has open, so not whether it holds deleted logs");
    }
    Ok(gaps.finish(judge_logs(&at, &logger, directory, &facts)))
}

fn judge_logs(at: &At, logger: &Logger, directory: &str, facts: &Facts) -> Vec<Finding> {
    /// The settings ClickHouse comes with keep 11 files of 1000 MB, of the log and of the error log.
    const MORE_THAN_DEFAULT: u64 = 25 << 30;
    const FIX: &str = "Set <size>1000M</size> and <count>10</count> in <logger> in config.d, and remove <rotation> and any % from the \
         file names";
    let holds = facts.number("total").map(|total| format!("{directory} holds {}", size(total)));
    let mut findings = Vec::new();
    let files = [(&logger.log, &logger.log_limit), (&logger.error_log, &logger.error_log_limit)];
    let endless = files.into_iter().filter_map(|(path, limit)| {
        if path.contains('%') {
            Some(format!("{path}: each new date starts a file, and none is ever deleted"))
        } else if !path.is_empty() && limit == "never" {
            Some(format!("{path}: its size limit is never"))
        } else {
            None
        }
    });
    let endless: Vec<_> = endless.collect();
    if !endless.is_empty() {
        let evidence = endless.into_iter().chain(holds).collect();
        findings.push(at.finding(Severity::Warning, "the server log grows without a limit", evidence, FIX));
    } else if facts.number("total").is_some_and(|total| total >= MORE_THAN_DEFAULT) {
        let files =
            facts.all("file").filter_map(|f| Some(format!("{}: {}", f.get(1)?, size(f.first()?.parse().ok()?))));
        let evidence = holds.into_iter().chain(files).collect();
        findings.push(at.finding(Severity::Warning, "the server logs take up much disk space", evidence, FIX));
    }
    let deleted: u64 = facts.all("deleted").filter_map(|values| values.first()?.parse::<u64>().ok()).sum();
    if deleted >= 1 << 30 {
        findings.push(at.finding(
            Severity::Warning,
            "the server still writes to a log file that was deleted, so its space does not come back",
            vec![format!("{} in deleted files", size(deleted))],
            "Make ClickHouse open its logs anew: systemctl kill --signal=HUP clickhouse-server. If logrotate deletes \
             them, let it do the same, or leave the rotation to ClickHouse",
        ));
    }
    findings
}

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
    fn logs_within_the_settings_clickhouse_comes_with_are_fine() {
        let desk = Desk::default();
        let limited = |log: &str, error_log: &str, limits: [&str; 2], text: &str| {
            let [log, error_log, log_limit, error_log_limit] = [log, error_log, limits[0], limits[1]].map(Into::into);
            judge_logs(&desk.at(), &Logger { log, error_log, log_limit, error_log_limit }, "/l", &Facts::parse(text))
        };
        let judge = |limit: &str, text: &str| limited("/l/s.log", "/l/s.err.log", [limit, limit], text);
        // 22 files of 1000 MB.
        assert_eq!(judge("1000M", "total\t23068672000"), []);
        assert_eq!(judge("1000M", "total\t5\ndeleted\t1000000000"), []);
        let large = judge("1000M", "total\t30000000000\nfile\t20000000000\tserver.log.1");
        assert_eq!(large[0].evidence, ["/l holds 27.9 GiB", "server.log.1: 18.6 GiB"]);
        // One message about the same thing, not two.
        let endless = judge("never", "total\t30000000000");
        assert_eq!((endless.len(), endless[0].evidence.len()), (1, 3));
        // Each file by its own setting, and none for a file that is not written.
        assert_eq!(
            limited("/l/s.log", "/l/s.err.log", ["100M", "never"], "")[0].evidence,
            ["/l/s.err.log: its size limit is never"]
        );
        assert_eq!(limited("/l/s.log", "", ["100M", "never"], ""), []);
        assert_eq!(limited("/l/s.log", "/l/s.%F.log", ["100M", "100M"], "").len(), 1);
    }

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
