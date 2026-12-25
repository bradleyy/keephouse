//! Parts, and the mutations that rewrite them.

use keephouse_core::Result;
use keephouse_core::check::{Finding, Looked, Severity};
use keephouse_core::sql::literal;
use serde::Deserialize;

use super::facts::{At, many, percent, size};
use crate::common::{ago, finding};
use keephouse_core::text::{brief, statement};

const HOUR: u64 = 3600;
const DAY: u64 = 24 * HOUR;

/// A subquery that lists the MergeTree tables with a column for each named setting: the table's own value,
/// or else the server's. Replicated tables have server settings of their own. A setting that this version
/// does not know is 0.
pub(super) fn with_limits(readable: &str, settings: &[&str]) -> String {
    let names: Vec<_> = settings.iter().map(|name| literal(name)).collect();
    let names = names.join(", ");
    let columns: Vec<_> = settings
        .iter()
        .map(|name| {
            format!(
                "toUInt64OrZero(coalesce(nullIf(extract(engine_full, '(?:^|[ ,]){name} = \\'?([0-9]+)'), ''),
                    if(startsWith(engine, 'Replicated'), replicated['{name}'], plain['{name}']))) AS {name}"
            )
        })
        .collect();
    format!(
        "(WITH (SELECT mapFromArrays(groupArray(name), groupArray(value)) FROM system.merge_tree_settings
                WHERE name IN ({names})) AS plain,
            (SELECT mapFromArrays(groupArray(name), groupArray(value)) FROM system.replicated_merge_tree_settings
                WHERE name IN ({names})) AS replicated
        SELECT database, name, {columns}
        FROM system.tables WHERE engine LIKE '%MergeTree' AND {readable})",
        columns = columns.join(", ")
    )
}

#[derive(Debug, Clone, Deserialize)]
struct Crowded {
    subject: String,
    partition: String,
    parts: u64,
    delay_at: u64,
    fail_at: u64,
    total: u64,
    total_fail_at: u64,
    tables: u64,
}

pub(super) async fn too_many(at: At<'_>) -> Result<Looked> {
    let tables = at.tables().await?;
    // Partitions with large parts are exempt from the limit, however many parts they have.
    let crowded: Vec<Crowded> = at
        .rows(format!(
            "WITH (t.max_avg_part_size_for_too_many_parts = 0 OR p.size <= t.max_avg_part_size_for_too_many_parts) AS small
            SELECT concat(p.database, '.', p.table) AS subject,
                argMaxIf(p.partition_id, p.n, small) AS partition, maxIf(p.n, small) AS parts, sum(p.n) AS total,
                any(t.parts_to_delay_insert) AS delay_at, any(t.parts_to_throw_insert) AS fail_at,
                any(t.max_parts_in_total) AS total_fail_at, count() OVER () AS tables
            FROM (
                SELECT database, table, partition_id, count() AS n, avg(bytes_on_disk) AS size
                FROM system.parts WHERE active AND {readable} GROUP BY database, table, partition_id
            ) AS p
            INNER JOIN {limits} AS t ON t.database = p.database AND t.name = p.table
            GROUP BY p.database, p.table
            HAVING (delay_at > 0 AND parts * 2 >= delay_at) OR (fail_at > 0 AND parts * 2 >= fail_at)
                OR (total_fail_at > 0 AND total * 2 >= total_fail_at)
            ORDER BY parts DESC LIMIT 20",
            readable = tables.readable,
            limits = with_limits(
                &tables.readable,
                &["parts_to_delay_insert", "parts_to_throw_insert", "max_parts_in_total", "max_avg_part_size_for_too_many_parts"]
            ),
        ))
        .await?;
    let mut findings = crowded.iter().flat_map(|table| judge_crowded(&at, table)).collect();
    at.note_more(&mut findings, crowded.len(), crowded.first().map_or(0, |table| table.tables));
    Ok(at.seen(&tables, findings))
}

fn judge_crowded(at: &At, table: &Crowded) -> Vec<Finding> {
    const FIX: &str = "Insert fewer, larger batches, or switch async_insert on. Check that merges run (system.merges) \
        and have room (node/disk-space), and that the partition key has few values per insert";
    let reached = |number: u64, limit: u64| limit > 0 && number >= limit;
    let mut findings = Vec::new();
    let evidence = vec![
        format!("partition {}: {}", table.partition, many(table.parts, "part")),
        format!("inserts slow down at {} and fail at {}", table.delay_at, table.fail_at),
    ];
    let mut add = |severity, message: &str, evidence| {
        findings.push(finding(severity, at.about(&table.subject), message, evidence, FIX));
    };
    if reached(table.parts, table.fail_at) {
        add(Severity::Critical, "inserts fail, because a partition has too many parts", evidence);
    } else if reached(table.parts, table.delay_at) {
        add(Severity::Critical, "ClickHouse slows inserts down, because a partition has too many parts", evidence);
    } else if reached(table.parts * 2, table.delay_at) || reached(table.parts * 2, table.fail_at) {
        add(Severity::Warning, "a partition is halfway to the number of parts at which inserts slow down", evidence);
    }
    if reached(table.total * 2, table.total_fail_at) {
        let full = reached(table.total, table.total_fail_at);
        let evidence = vec![format!("{}, and inserts fail at {}", many(table.total, "part"), table.total_fail_at)];
        add(
            if full { Severity::Critical } else { Severity::Warning },
            if full {
                "inserts fail, because the table has too many parts"
            } else {
                "the table is halfway to the number of parts at which inserts fail"
            },
            evidence,
        );
    }
    findings
}

#[derive(Debug, Clone, Deserialize)]
struct Detached {
    subject: String,
    is_replicated: bool,
    broken: u64,
    broken_bytes: u64,
    examples: Vec<String>,
    other: u64,
    other_bytes: u64,
    disks_bytes: u64,
    /// Of all tables, listed or not.
    tables_with_broken: u64,
    all_other_bytes: u64,
}

pub(super) async fn detached(at: At<'_>) -> Result<Looked> {
    let tables = at.tables().await?;
    let rows: Vec<Detached> = at
        .rows(format!(
            "WITH startsWith(ifNull(d.reason, ''), 'broken') AS is_broken
            SELECT concat(d.database, '.', d.table) AS subject, toBool(any(startsWith(t.engine, 'Replicated'))) AS is_replicated,
                countIf(is_broken) AS broken, sumIf(d.bytes_on_disk, is_broken) AS broken_bytes,
                groupArrayIf(3)(d.name, is_broken) AS examples,
                countIf(NOT is_broken) AS other, sumIf(d.bytes_on_disk, NOT is_broken) AS other_bytes,
                (SELECT sum(total_space) FROM system.disks WHERE is_remote = 0) AS disks_bytes,
                countIf(broken > 0) OVER () AS tables_with_broken, sum(other_bytes) OVER () AS all_other_bytes
            FROM (SELECT * FROM system.detached_parts WHERE {readable}) AS d
            INNER JOIN (SELECT database, name, engine FROM system.tables WHERE {readable}) AS t
                ON t.database = d.database AND t.name = d.table
            GROUP BY d.database, d.table ORDER BY broken > 0 DESC, other_bytes DESC LIMIT 50",
            readable = tables.readable,
        ))
        .await?;
    Ok(at.seen(&tables, judge_detached(&at, &rows)))
}

fn judge_detached(at: &At, tables: &[Detached]) -> Vec<Finding> {
    const LARGE_PERCENT: u64 = 5;
    let broken = tables.iter().filter(|table| table.broken > 0).map(|table| {
        let evidence = vec![
            format!("{}, {}", many(table.broken, "part"), size(table.broken_bytes)),
            format!("such as {}", table.examples.join(", ")),
        ];
        let (severity, message, fix) = if table.is_replicated {
            (
                Severity::Warning,
                "ClickHouse set damaged parts of a replicated table aside; it copies them from another replica",
                "Look for errors of the disk in dmesg. When replication/lost-parts and replication/stuck-queue find \
                 nothing, the copies are there: remove the damaged ones with ALTER TABLE ... DROP DETACHED PART",
            )
        } else {
            (
                Severity::Critical,
                "ClickHouse set damaged parts aside: their rows are missing from the table, and no replica has them",
                "Restore the rows from a backup, and look for errors of the disk in dmesg. Keep the parts, in the \
                 table's directory detached, until the rows are back",
            )
        };
        finding(severity, at.about(&table.subject), message, evidence, fix)
    });
    let mut findings: Vec<_> = broken.collect();
    let Some(Detached { disks_bytes: disks, tables_with_broken, all_other_bytes: total, .. }) = tables.first().cloned()
    else {
        return findings;
    };
    let shown = findings.len();
    at.note_more(&mut findings, shown, tables_with_broken);
    if total > 0 && percent(total, disks) >= LARGE_PERCENT {
        let mut evidence = vec![format!("{} of {}", size(total), size(disks))];
        let largest = tables.iter().filter(|table| table.other > 0).take(3);
        evidence.extend(largest.map(|t| format!("{}: {}, {}", t.subject, many(t.other, "part"), size(t.other_bytes))));
        findings.push(at.finding(
            Severity::Warning,
            "detached parts take up much of the disk; no table shows their rows",
            evidence,
            "See in system.detached_parts why each is there. Attach what is still needed, and drop the rest with ALTER \
             TABLE ... DROP DETACHED PART",
        ));
    }
    findings
}

#[derive(Debug, Clone, Deserialize)]
struct Pending {
    database: String,
    table: String,
    pending: u64,
    oldest_secs: u64,
    /// Oldest of those whose last attempt failed.
    failing_secs: u64,
    failing: u64,
    /// Id and command of up to five that fail, or of the oldest that do not.
    failing_ones: Vec<(String, String)>,
    oldest: (String, String),
    parts_to_do: u64,
    reason: String,
    delay_at: u64,
    tables: u64,
}

pub(super) async fn mutations(at: At<'_>) -> Result<Looked> {
    let tables = at.tables().await?;
    let rows = unfinished(&at, &tables.readable).await?;
    let mut findings: Vec<_> = rows.iter().map(|table| judge_mutations(&at, table)).collect();
    at.note_more(&mut findings, rows.len(), rows.first().map_or(0, |table| table.tables));
    Ok(at.seen(&tables, findings))
}

/// The tables with mutations that fail, are more than a day old, or are many.
async fn unfinished(at: &At<'_>, readable: &str) -> Result<Vec<Pending>> {
    // The reason of a failure goes away when a later attempt succeeds. Code 236, ABORTED, is no failure: a stop
    // of the server or SYSTEM STOP MERGES cut the work short.
    at.rows(format!(
        "SELECT m.database AS database, m.table AS table, count() AS pending, max(m.age) AS oldest_secs,
                maxIf(m.age, m.fails) AS failing_secs, countIf(m.fails) AS failing,
                groupArrayIf(5)((m.mutation_id, m.command), m.fails) AS failing_ones,
                argMax((m.mutation_id, m.command), m.age) AS oldest, max(m.parts_to_do) AS parts_to_do,
                argMaxIf(m.latest_fail_reason, m.latest_fail_time, m.fails) AS reason,
                any(t.number_of_mutations_to_delay) AS delay_at, count() OVER () AS tables
            FROM (
                SELECT database, table, mutation_id, substring(command, 1, 200) AS command,
                    toUInt64(greatest(dateDiff('second', create_time, now()), 0)) AS age,
                    latest_fail_reason != '' AND NOT startsWith(latest_fail_reason, 'Code: 236.') AS fails,
                    substring(latest_fail_reason, 1, 1000) AS latest_fail_reason, latest_fail_time,
                    toUInt64(greatest(parts_to_do, 0)) AS parts_to_do
                FROM system.mutations WHERE NOT is_done AND NOT is_killed AND {readable}
                ORDER BY create_time, mutation_id
            ) AS m
            LEFT JOIN {limits} AS t ON t.database = m.database AND t.name = m.table
            GROUP BY database, table
            HAVING failing > 0 OR oldest_secs >= {DAY} OR (delay_at > 0 AND pending * 10 >= delay_at * 8)
            ORDER BY failing > 0 DESC, oldest_secs DESC LIMIT 50",
        limits = with_limits(readable, &["number_of_mutations_to_delay"]),
    ))
    .await
}

fn judge_mutations(at: &At, table: &Pending) -> Finding {
    let subject = at.about(&format!("{}.{}", table.database, table.table));
    let slows_soon = table.delay_at > 0 && table.pending * 10 >= table.delay_at * 8;
    let waiting = format!("{} not done, the oldest {} old", table.pending, ago(table.oldest_secs));
    let one = |(id, command): &(String, String)| format!("{id}: {}", statement(command));
    if table.failing > 0 {
        let mut evidence = vec![waiting, format!("last error: {}", brief(&table.reason))];
        evidence.extend(table.failing_ones.iter().map(one));
        let fix = match &table.failing_ones[..] {
            [(id, _)] => format!(
                "Repair what the error names. If the change itself is wrong, drop it with KILL MUTATION WHERE database \
                 = {} AND table = {} AND mutation_id = {}",
                literal(&table.database),
                literal(&table.table),
                literal(id)
            ),
            _ => "ClickHouse runs several of them in one go, so each shows the error, whichever is to blame. Do not \
                  kill the oldest on suspicion, or a good change is lost: run each expression in a SELECT, and kill \
                  only the one that fails"
                .to_owned(),
        };
        let severity = if table.failing_secs >= HOUR || slows_soon { Severity::Critical } else { Severity::Warning };
        let message = "a mutation keeps failing; until it is repaired or killed, those after it wait too";
        return finding(severity, subject, message, evidence, fix);
    }
    let evidence = vec![waiting, format!("up to {} to do", many(table.parts_to_do, "part")), one(&table.oldest)];
    let (message, fix) = if slows_soon {
        (
            "mutations pile up; soon ClickHouse slows down or refuses new ones",
            "Send fewer, larger changes: each ALTER UPDATE or DELETE rewrites whole parts",
        )
    } else {
        (
            "a mutation is not done after more than a day",
            "Compare parts_to_do in system.mutations over some minutes. If it goes down, wait. If not, see whether merges \
             were stopped (SYSTEM START MERGES), whether the disk is full, and what system.replication_queue waits for",
        )
    };
    finding(Severity::Warning, subject, message, evidence, fix)
}

#[cfg(test)]
mod tests {
    use super::super::docker::{each_version, lab, subjects};
    use super::super::facts::Desk;
    use super::*;

    #[test]
    fn a_mutation_is_judged_by_errors_number_and_age() {
        let desk = Desk::default();
        let one = ("mutation_2.txt".to_owned(), "UPDATE x = 1".to_owned());
        let old = Pending {
            database: "d'b".into(),
            table: "t".into(),
            pending: 399,
            oldest_secs: DAY,
            failing_secs: 0,
            failing: 0,
            failing_ones: vec![],
            oldest: one.clone(),
            parts_to_do: 5,
            reason: String::new(),
            delay_at: 500,
            tables: 1,
        };
        let judge = |pending: Pending| judge_mutations(&desk.at(), &pending);
        assert!(judge(old.clone()).message.contains("more than a day"));
        assert!(judge(Pending { pending: 400, ..old.clone() }).message.contains("pile up"));
        let failing = Pending { failing: 1, failing_secs: 60, failing_ones: vec![one], ..old };
        let finding = judge(failing.clone());
        assert_eq!(finding.severity, Severity::Warning);
        assert!(
            finding.fix.unwrap().ends_with(r"database = 'd\'b' AND table = 't' AND mutation_id = 'mutation_2.txt'")
        );
        assert_eq!(judge(Pending { failing_secs: HOUR, ..failing }).severity, Severity::Critical);
    }

    #[test]
    fn detached_parts_of_tables_that_are_not_listed_count_too() {
        const GIB: u64 = 1 << 30;
        let desk = Desk::default();
        let table = Detached {
            subject: "a.t".into(),
            is_replicated: false,
            broken: 1,
            broken_bytes: GIB,
            examples: vec!["broken_all_1_1_0".into()],
            other: 1,
            other_bytes: GIB,
            disks_bytes: 100 * GIB,
            tables_with_broken: 1,
            all_other_bytes: GIB,
        };
        let judge = |table: &Detached| judge_detached(&desk.at(), std::slice::from_ref(table)).len();
        assert_eq!(judge(&table), 1);
        assert_eq!(judge(&Detached { all_other_bytes: 5 * GIB, ..table.clone() }), 2);
        assert_eq!(judge(&Detached { tables_with_broken: 2, ..table }), 2);
        assert_eq!(judge_detached(&desk.at(), &[]), []);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn mutations_that_are_old_or_many_are_named() {
        const LONG_SLEEP: &str = "<clickhouse><profiles><default><function_sleep_max_microseconds_per_block>0\
            </function_sleep_max_microseconds_per_block></default></profiles></clickhouse>";
        let files = [("/etc/clickhouse-server/users.d/20-sleep.xml", LONG_SLEEP)];
        each_version("slow", lab::Options { files: &files, ..lab::Options::default() }, async |lab| {
            lab.sql(
                "CREATE TABLE young (n UInt64) ENGINE = MergeTree ORDER BY n;
                CREATE TABLE many (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS number_of_mutations_to_delay = 1;
                CREATE TABLE old (n UInt64) ENGINE = MergeTree ORDER BY n;
                INSERT INTO young SELECT 1; INSERT INTO many SELECT 1; INSERT INTO old SELECT number FROM numbers(600);
                SYSTEM STOP MERGES young; SYSTEM STOP MERGES many; SYSTEM STOP MERGES old;
                ALTER TABLE young DELETE WHERE n = 7;
                ALTER TABLE many DELETE WHERE n = 7;
                ALTER TABLE old DELETE WHERE sleepEachRow(1) = 1;
                DETACH TABLE old",
            )
            .await;
            lab.sh("f=$(grep -l sleepEachRow /var/lib/clickhouse/store/*/*/mutation_*.txt)
                sed -i \"s/^create time: .*/create time: $(date -d '-30 hours' '+%F %T')/\" $f")
                .await;
            lab.sql("ATTACH TABLE old").await;
            let found = lab.findings("node/mutations").await;
            assert_eq!(subjects(&found), ["default.many on ch1", "default.old on ch1"]);
            let old = found.iter().find(|finding| finding.subject.contains(".old")).unwrap();
            assert_eq!(old.evidence[..2], ["1 not done, the oldest 30 h old", "up to 1 part to do"]);
        })
        .await;
    }
}
