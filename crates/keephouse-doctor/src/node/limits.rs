//! Limits on what the server may use.

use keephouse_core::Result;
use keephouse_core::check::{Finding, Looked, Severity};
use serde::Deserialize;

use super::facts::{At, FIND_SERVER, Facts, percent, size};

#[derive(Debug, Clone, Deserialize)]
struct Memory {
    limit: u64,
    ratio: f64,
    machine: u64,
    /// 0 when there is no limit on the control group.
    group: u64,
}

pub(super) async fn memory(at: At<'_>) -> Result<Looked> {
    at.shows_all_rows(&["server_settings", "asynchronous_metrics"]).await?;
    let rows: Vec<Memory> = at
        .rows(
            "SELECT toUInt64OrZero(anyIf(value, name = 'max_server_memory_usage')) AS limit,
                toFloat64OrZero(anyIf(value, name = 'max_server_memory_usage_to_ram_ratio')) AS ratio,
                (SELECT toUInt64(max(value)) FROM system.asynchronous_metrics WHERE metric = 'OSMemoryTotal') AS machine,
                (SELECT toUInt64(max(value)) FROM system.asynchronous_metrics WHERE metric = 'CGroupMemoryTotal') AS group
            FROM system.server_settings",
        )
        .await?;
    match rows.first() {
        Some(memory) if memory.machine > 0 => Ok(Vec::from_iter(judge_memory(&at, memory)).into()),
        _ => at.unclear("the server does not say yet how much memory the machine has"),
    }
}

fn judge_memory(at: &At, memory: &Memory) -> Option<Finding> {
    let ram = if memory.group > 0 { memory.machine.min(memory.group) } else { memory.machine };
    let limit = match memory.limit {
        0 => "ClickHouse has no memory limit".to_owned(),
        limit => format!("ClickHouse may use {}, {}% of it", size(limit), percent(limit, ram)),
    };
    // ClickHouse measures the memory of the machine a little differently, so allow one percent.
    let severity = if memory.limit == 0 || percent(memory.limit, ram) > 101 || memory.ratio > 1.0 {
        Severity::Critical
    } else if percent(memory.limit, ram) > 95 {
        Severity::Warning
    } else {
        return None;
    };
    let mut evidence = vec![format!("{} available to it", size(ram)), limit];
    if memory.ratio > 1.0 {
        evidence.push(format!("max_server_memory_usage_to_ram_ratio is {}", memory.ratio));
    }
    Some(at.finding(
        severity,
        "ClickHouse may use more memory than is safe; before it refuses a query, the kernel kills the whole server",
        evidence,
        "Remove max_server_memory_usage from the configuration and set max_server_memory_usage_to_ram_ratio to 0.9",
    ))
}

const OS_SETTINGS: &str = r#"
printf 'max_maps\t%s\n' "$(cat /proc/sys/vm/max_map_count)"
if [ -n "$pid" ]; then
  printf 'files\t%s\n' "$(awk '/^Max open files/ { print $4 }' "/proc/$pid/limits")"
  printf 'maps\t%s\n' "$(wc -l <"/proc/$pid/maps" 2>/dev/null)"
fi"#;

pub(super) async fn os(at: At<'_>) -> Result<Looked> {
    let facts = at.facts("read the limits of the running server", &[FIND_SERVER, OS_SETTINGS].concat(), &[]).await?;
    if facts.text("files").is_none() || facts.number("maps").is_none() || facts.number("max_maps").is_none() {
        return at.unclear("cannot read the limits of the running server in /proc");
    }
    Ok(judge_os(&at, &facts).into())
}

fn judge_os(at: &At, facts: &Facts) -> Vec<Finding> {
    let mut findings = Vec::new();
    let mut add = |severity, message: &str, evidence: String, fix: &str| {
        findings.push(at.finding(severity, message, vec![evidence], fix));
    };
    if let (Some(maps), Some(max)) = (facts.number("maps"), facts.number("max_maps"))
        && percent(maps, max) >= 50
    {
        let severity = if percent(maps, max) >= 80 { Severity::Critical } else { Severity::Warning };
        add(
            severity,
            "the server uses up its memory mappings; at the limit it fails to allocate memory or crashes",
            format!("{maps} of vm.max_map_count = {max}"),
            "Set vm.max_map_count = 1048576 in a file in /etc/sysctl.d, then run sysctl --system",
        );
    }
    // `unlimited` is not a number.
    if let Some(files) = facts.number("files").filter(|files| *files < 262_144) {
        add(
            Severity::Warning,
            "the server may open too few files; under load inserts and merges fail with Too many open files",
            format!("limit of the running server: {files}"),
            "Set LimitNOFILE=1048576 in the [Service] part of clickhouse-server.service, and restart",
        );
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::super::facts::Desk;
    use super::*;

    #[test]
    fn a_memory_limit_is_compared_with_what_the_server_can_get() {
        const GIB: u64 = 1 << 30;
        let desk = Desk::default();
        let judge = |limit: u64, group: u64, ratio: f64| {
            let memory = Memory { limit: limit * GIB / 100, ratio, machine: 64 * GIB, group };
            judge_memory(&desk.at(), &memory).map(|finding| finding.severity)
        };
        assert_eq!(judge(64 * 90, 0, 0.9), None);
        assert_eq!(judge(64 * 95, 0, 0.9), None);
        assert_eq!(judge(64 * 97, 0, 0.9), Some(Severity::Warning));
        assert_eq!(judge(64 * 110, 0, 0.9), Some(Severity::Critical));
        assert_eq!(judge(0, 0, 0.9), Some(Severity::Critical));
        assert_eq!(judge(64 * 90, 0, 1.5), Some(Severity::Critical));
        // The same limit in a control group with half of the memory.
        assert_eq!(judge(64 * 90, 32 * GIB, 0.9), Some(Severity::Critical));
        assert_eq!(judge(32 * 90, 32 * GIB, 0.9), None);
    }

    #[test]
    fn a_usual_machine_has_room_for_files_and_mappings() {
        let desk = Desk::default();
        let judge = |files: &str, maps: u64| {
            let facts = Facts::parse(&format!("max_maps\t65530\nfiles\t{files}\nmaps\t{maps}"));
            judge_os(&desk.at(), &facts).into_iter().map(|finding| finding.severity).collect::<Vec<_>>()
        };
        assert_eq!((judge("1048576", 2000), judge("unlimited", 2000)), (vec![], vec![]));
        assert_eq!(judge("65536", 2000), [Severity::Warning]);
        assert_eq!(judge("1048576", 33000), [Severity::Warning]);
        assert_eq!(judge("1048576", 53000), [Severity::Critical]);
    }
}
