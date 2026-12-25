//! Parts, and the mutations and merges that work on them.

use std::time::Duration;

use keephouse_core::Result;
use keephouse_core::check::{Finding, Looked, Severity};
use keephouse_core::sql::literal;
use serde::Deserialize;
use tokio::time::sleep;

use super::facts::{At, ago, finding, many, percent, size};
use crate::Gaps;
use keephouse_core::text::{brief, statement};

const HOUR: u64 = 3600;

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
        SELECT database, name, storage_policy, {columns}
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
    const FIX: &str = "Insert fewer, larger batches, or switch async_insert on. Check that merges run (node/long-merges, \
        node/disk-space), and that the partition key has few values per insert";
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
    /// Merges and mutations that run on this table now.
    running: u64,
    delay_at: u64,
    tables: u64,
}

impl Pending {
    fn is_idle(&self) -> bool {
        self.failing == 0 && self.oldest_secs >= HOUR && self.running == 0
    }

    fn has_moved_since(&self, before: &Self) -> bool {
        self.running > 0 || self.oldest.0 != before.oldest.0 || self.parts_to_do < before.parts_to_do
    }
}

pub(super) async fn mutations(at: At<'_>) -> Result<Looked> {
    /// A mutation works in rounds, and between two of them nothing runs for some seconds.
    const PAUSE: Duration = Duration::from_secs(4);
    const LOOKS: u32 = 5;
    let tables = at.tables().await?;
    let mut rows = unfinished(&at, &tables.readable, HOUR).await?;
    let judge = |rows: &[Pending]| {
        let mut findings: Vec<_> = rows.iter().filter_map(|table| judge_mutations(&at, table)).collect();
        // Some of the rows are old but well, so there can be fewer findings.
        at.note_more(&mut findings, rows.len(), rows.first().map_or(0, |table| table.tables));
        findings
    };
    for _ in 1..LOOKS {
        if !rows.iter().any(Pending::is_idle) {
            break;
        }
        Gaps::default().so_far(&judge(&rows));
        sleep(PAUSE).await;
        let now = unfinished(&at, &tables.readable, HOUR).await?;
        for table in rows.iter_mut().filter(|table| table.is_idle()) {
            let same = now.iter().find(|n| (&n.database, &n.table) == (&table.database, &table.table));
            match same {
                Some(now) if now.has_moved_since(table) => table.running = table.running.max(1),
                Some(_) => {}
                // It is done, or young again.
                None => table.oldest_secs = 0,
            }
        }
    }
    Ok(at.seen(&tables, judge(&rows)))
}

/// The tables with mutations that fail, are older than `old_secs`, or are many.
async fn unfinished(at: &At<'_>, readable: &str, old_secs: u64) -> Result<Vec<Pending>> {
    // The reason of a failure goes away when a later attempt succeeds. Code 236, ABORTED, is no failure: a stop
    // of the server or SYSTEM STOP MERGES cut the work short.
    at.rows(format!(
        "SELECT m.database AS database, m.table AS table, count() AS pending, max(m.age) AS oldest_secs,
                maxIf(m.age, m.fails) AS failing_secs, countIf(m.fails) AS failing,
                groupArrayIf(5)((m.mutation_id, m.command), m.fails) AS failing_ones,
                argMax((m.mutation_id, m.command), m.age) AS oldest, max(m.parts_to_do) AS parts_to_do,
                argMaxIf(m.latest_fail_reason, m.latest_fail_time, m.fails) AS reason,
                any(w.running) AS running, any(t.number_of_mutations_to_delay) AS delay_at, count() OVER () AS tables
            FROM (
                SELECT database, table, mutation_id, substring(command, 1, 200) AS command,
                    toUInt64(greatest(dateDiff('second', create_time, now()), 0)) AS age,
                    latest_fail_reason != '' AND NOT startsWith(latest_fail_reason, 'Code: 236.') AS fails,
                    substring(latest_fail_reason, 1, 1000) AS latest_fail_reason, latest_fail_time,
                    toUInt64(greatest(parts_to_do, 0)) AS parts_to_do
                FROM system.mutations WHERE NOT is_done AND NOT is_killed AND {readable}
                ORDER BY create_time, mutation_id
            ) AS m
            LEFT JOIN (SELECT database, table, count() AS running FROM system.merges GROUP BY database, table) AS w
                ON w.database = m.database AND w.table = m.table
            LEFT JOIN {limits} AS t ON t.database = m.database AND t.name = m.table
            GROUP BY database, table
            HAVING failing > 0 OR oldest_secs >= {old_secs} OR (delay_at > 0 AND pending * 10 >= delay_at * 8)
            ORDER BY failing > 0 DESC, oldest_secs DESC LIMIT 50",
        limits = with_limits(readable, &["number_of_mutations_to_delay"]),
    ))
    .await
}

fn judge_mutations(at: &At, table: &Pending) -> Option<Finding> {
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
        return Some(finding(severity, subject, message, evidence, fix));
    }
    let evidence = vec![waiting, format!("up to {} to do", many(table.parts_to_do, "part")), one(&table.oldest)];
    if slows_soon {
        let message = "mutations pile up; soon ClickHouse slows down or refuses new ones";
        let fix = "Send fewer, larger changes: each ALTER UPDATE or DELETE rewrites whole parts";
        return Some(finding(Severity::Warning, subject, message, evidence, fix));
    }
    if table.is_idle() {
        let message = "a mutation makes no progress, and shows no error";
        let fix = "See whether merges were stopped (SYSTEM START MERGES), whether the disk is full, whether merges of \
                   other tables take all of the pool (system.merges), and, for a replicated table, what \
                   system.replication_queue waits for";
        return Some(finding(Severity::Warning, subject, message, evidence, fix));
    }
    if table.oldest_secs >= 24 * HOUR {
        let message = "a mutation has been running for more than a day";
        let fix = "Compare parts_to_do in system.mutations over some minutes. If it goes down, wait";
        return Some(finding(Severity::Warning, subject, message, evidence, fix));
    }
    None
}

#[derive(Debug, Clone, Deserialize)]
struct Merge {
    subject: String,
    result: String,
    parts: u64,
    bytes: u64,
    secs: u64,
    progress: f64,
}

pub(super) async fn long_merges(at: At<'_>) -> Result<Looked> {
    let tables = at.tables().await?;
    let merges = running(&at, HOUR).await?;
    Ok(at.seen(&tables, merges.iter().filter_map(|merge| judge_merge(&at, merge)).collect()))
}

/// There are never more of them than the pools have threads.
async fn running(at: &At<'_>, for_secs: u64) -> Result<Vec<Merge>> {
    at.rows(format!(
        "SELECT concat(database, '.', table) AS subject, result_part_name AS result, num_parts AS parts,
            total_size_bytes_compressed AS bytes, toUInt64(elapsed) AS secs, toFloat64(progress) AS progress
        FROM system.merges WHERE elapsed >= {for_secs} ORDER BY elapsed DESC"
    ))
    .await
}

fn judge_merge(at: &At, merge: &Merge) -> Option<Finding> {
    /// The slowest EBS volume does 125 MB/s, and a merge that shares it still many times this.
    const SLOW: f64 = 5e6;
    #[expect(clippy::cast_precision_loss, reason = "a rough speed")]
    let speed = merge.bytes as f64 * merge.progress / merge.secs.max(1) as f64;
    if merge.secs < HOUR || (merge.secs < 6 * HOUR && speed >= SLOW) {
        return None;
    }
    let evidence = vec![
        format!("{} so far, {:.0}% done, {:.1} MB/s", ago(merge.secs), merge.progress * 100.0, speed / 1e6),
        format!("{} with {} become {}", many(merge.parts, "part"), size(merge.bytes), merge.result),
    ];
    Some(finding(
        Severity::Warning,
        at.about(&merge.subject),
        "a merge takes unusually long, and small parts pile up behind it",
        evidence,
        "Look at the throughput and the credits of the disk, and at what else uses it. While progress in \
         system.merges grows, wait: a restart starts the merge again from nothing",
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use keephouse_core::sql::Rows;
    use keephouse_testkit::SimCluster;
    use serde_json::{Value, json};

    use super::super::docker::{each_version, lab};
    use super::super::facts::{Desk, Shared};
    use super::*;

    #[test]
    fn a_mutation_is_judged_by_age_errors_and_whether_anything_works_on_it() {
        let desk = Desk::default();
        let one = ("mutation_2.txt".to_owned(), "UPDATE x = 1".to_owned());
        let healthy = Pending {
            database: "d'b".into(),
            table: "t".into(),
            pending: 1,
            oldest_secs: 30,
            failing_secs: 0,
            failing: 0,
            failing_ones: vec![],
            oldest: one.clone(),
            parts_to_do: 5,
            reason: String::new(),
            running: 0,
            delay_at: 500,
            tables: 1,
        };
        let judge = |pending: Pending| judge_mutations(&desk.at(), &pending);
        assert_eq!(judge(healthy.clone()), None);
        assert_eq!(judge(Pending { oldest_secs: 23 * HOUR, running: 1, ..healthy.clone() }), None);
        assert!(judge(Pending { oldest_secs: 25 * HOUR, running: 1, ..healthy.clone() }).is_some());
        assert!(judge(Pending { oldest_secs: HOUR, ..healthy.clone() }).unwrap().message.contains("no progress"));
        assert_eq!(judge(Pending { pending: 399, ..healthy.clone() }), None);
        assert!(judge(Pending { pending: 400, ..healthy.clone() }).unwrap().message.contains("pile up"));
        let failing = Pending { failing: 1, failing_secs: 60, failing_ones: vec![one], ..healthy };
        let finding = judge(failing.clone()).unwrap();
        assert_eq!(finding.severity, Severity::Warning);
        assert!(
            finding.fix.unwrap().ends_with(r"database = 'd\'b' AND table = 't' AND mutation_id = 'mutation_2.txt'")
        );
        assert_eq!(judge(Pending { failing_secs: HOUR, ..failing }).unwrap().severity, Severity::Critical);
    }

    #[tokio::test(start_paused = true)]
    async fn a_mutation_stands_still_only_when_it_did_so_for_a_while() {
        // What is left to do at each look, and how many of its parts are worked on then.
        let judge = async |looks: &'static [(u64, u64)]| {
            let sim = SimCluster::shape(1, 1).build();
            let databases = json!([100, [["app", 1]]]);
            sim.on_sql("SELECT uptime() ... FROM system.databases", move |_, _| Ok(rows(DATABASES, &[&databases])));
            sim.on_sql("CHECK GRANT ...", |_, _| Ok(rows(&["result"], &[&json!([1])])));
            let look = AtomicUsize::new(0);
            sim.on_sql("SELECT m.database ...", move |_, _| {
                let now = looks.get(look.fetch_add(1, Ordering::Relaxed)).or(looks.last());
                let row = now.filter(|(left, _)| *left > 0).map(|(left, running)| {
                    json!(["app", "t", 1, 10_800, 0, 0, [], ["mutation_2.txt", "UPDATE"], left, "", running, 500, 1])
                });
                Ok(rows(PENDING, &row.iter().collect::<Vec<_>>()))
            });
            let (cx, shared) = (sim.check_cx(), Shared::default());
            let found = mutations(At { cx: &cx, node: &cx.topology.nodes[0], shared: &shared }).await.unwrap();
            found.findings.len()
        };
        assert_eq!(judge(&[(92, 0)]).await, 1);
        assert_eq!(judge(&[(92, 1)]).await, 0);
        assert_eq!(judge(&[(92, 0), (92, 0), (92, 0), (92, 1), (92, 0)]).await, 0);
        assert_eq!(judge(&[(92, 0), (92, 0), (84, 0)]).await, 0);
        // It was done at the second look.
        assert_eq!(judge(&[(92, 0), (0, 0)]).await, 0);
    }

    const DATABASES: &[&str] = &["uptime_secs", "databases"];
    const PENDING: &[&str] = &[
        "database",
        "table",
        "pending",
        "oldest_secs",
        "failing_secs",
        "failing",
        "failing_ones",
        "oldest",
        "parts_to_do",
        "reason",
        "running",
        "delay_at",
        "tables",
    ];

    fn rows(columns: &[&str], rows: &[&Value]) -> Rows {
        let rows = rows.iter().filter_map(|row| row.as_array().cloned()).collect();
        Rows { columns: columns.iter().map(ToString::to_string).collect(), rows }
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

    #[test]
    fn a_merge_is_slow_by_its_speed_or_after_six_hours() {
        let desk = Desk::default();
        let judge = |hours: u64, progress| {
            let bytes = 100_000_000_000;
            let merge =
                Merge { subject: "t".into(), result: "p".into(), parts: 5, bytes, secs: hours * HOUR, progress };
            judge_merge(&desk.at(), &merge).is_some()
        };
        assert!(!judge(0, 0.0) && !judge(2, 0.5) && judge(2, 0.1) && judge(6, 0.9));
    }

    /// Hours cannot be waited for here, so this proves the numbers, and the rules have tests of their own.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn work_that_stands_still_and_work_that_runs_are_told_apart() {
        const LONG_SLEEP: &str = "<clickhouse><profiles><default><function_sleep_max_microseconds_per_block>0\
            </function_sleep_max_microseconds_per_block></default></profiles></clickhouse>";
        let files = [("/etc/clickhouse-server/users.d/20-sleep.xml", LONG_SLEEP)];
        each_version("slow", lab::Options { files: &files, ..lab::Options::default() }, async |lab| {
            lab.sql(
                "CREATE TABLE still (n UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS number_of_mutations_to_delay = 7;
                CREATE TABLE sleepy (n UInt64) ENGINE = MergeTree ORDER BY tuple();
                INSERT INTO still SELECT number FROM numbers(10);
                INSERT INTO sleepy SELECT number FROM numbers(200);
                SYSTEM STOP MERGES still;
                ALTER TABLE still UPDATE n = 7 WHERE 1;
                ALTER TABLE sleepy UPDATE n = n + sleepEachRow(1) WHERE 1",
            )
            .await;
            lab.until("SELECT count() FROM system.merges WHERE elapsed > 2", "1").await;
            let (cx, shared) = (lab::cx(vec![lab.node()], "default"), Shared::default());
            let at = At { cx: &cx, node: &cx.topology.nodes[0], shared: &shared };

            let rows = unfinished(&at, "database = 'default'", 0).await.unwrap();
            let [first, second] = &rows[..] else { panic!("{rows:?}") };
            let (still, sleepy) = if first.table == "still" { (first, second) } else { (second, first) };
            assert_eq!((still.pending, still.failing, still.running, still.delay_at), (1, 0, 0, 7), "{still:?}");
            assert!((1..600).contains(&still.oldest_secs) && still.parts_to_do == 1, "{still:?}");
            assert!(still.oldest.1.contains("UPDATE n = 7"), "{still:?}");
            assert_eq!((sleepy.pending, sleepy.running, sleepy.delay_at), (1, 1, 500), "{sleepy:?}");

            let merges = running(&at, 1).await.unwrap();
            assert_eq!((merges.len(), &*merges[0].subject, merges[0].parts), (1, "default.sleepy", 1), "{merges:?}");
            assert!(merges[0].bytes > 0 && merges[0].secs > 0, "{merges:?}");
            assert!(running(&at, HOUR).await.unwrap().is_empty());

            // An old one that still gets on, part by part, and then no more.
            lab.sql(
                "CREATE DATABASE old;
                CREATE TABLE old.t (n UInt64) ENGINE = MergeTree PARTITION BY n % 100 ORDER BY n;
                INSERT INTO old.t SELECT number FROM numbers(1000);
                SYSTEM STOP MERGES old.t;
                ALTER TABLE old.t DELETE WHERE sleepEachRow(0.5) = 1;
                DETACH TABLE old.t",
            )
            .await;
            lab.sh(
                "f=$(grep -l sleepEachRow /var/lib/clickhouse/store/*/*/mutation_*.txt | xargs grep -l DELETE)
                sed -i \"s/^create time: .*/create time: $(date -d '-3 hours' '+%F %T')/\" $f",
            )
            .await;
            lab.sql("ATTACH TABLE old.t; SYSTEM START MERGES old.t").await;
            let on_old = async || {
                let found = lab.findings("node/mutations").await;
                found.into_iter().filter(|finding| finding.subject.contains("old.t")).collect::<Vec<_>>()
            };
            lab.until("SELECT count() > 0 FROM system.merges WHERE database = 'old'", "1").await;
            assert_eq!(on_old().await, []);
            lab.sql("SYSTEM STOP MERGES old.t").await;
            lab.until("SELECT count() FROM system.merges WHERE database = 'old'", "0").await;
            let stuck = on_old().await;
            assert_eq!(stuck.len(), 1, "{stuck:?}");
            assert!(stuck[0].message.contains("makes no progress"), "{stuck:?}");
        })
        .await;
    }
}
