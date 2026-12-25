//! What ClickHouse does by itself: dictionaries, Kafka tables, and the errors it counts.

use keephouse_core::Result;
use keephouse_core::check::{Finding, Looked, Severity};
use serde::Deserialize;

use super::facts::{At, ago, finding, many};
use crate::Gaps;
use keephouse_core::text::brief;

const DAY: u64 = 86_400;

pub(super) async fn dictionaries(at: At<'_>) -> Result<Looked> {
    #[derive(Deserialize)]
    struct Allowed {
        result: u8,
    }
    #[derive(Deserialize)]
    struct Dictionary {
        subject: String,
        usable: bool,
        all: u64,
        /// `None` when it never loaded.
        loaded_secs_ago: Option<u64>,
        error: String,
    }
    let tables = at.tables().await?;
    // SHOW DICTIONARIES is a right of its own: without it the list is empty, and SHOW TABLES does not give it.
    let allowed: Vec<Allowed> = at.rows("CHECK GRANT SHOW DICTIONARIES ON *.*").await?;
    // One that is not loaded and has no error waits for its first use.
    let failing: Vec<Dictionary> = at
        .rows(format!(
            "SELECT if(database = '', name, concat(database, '.', name)) AS subject,
                toBool(status IN ('LOADED', 'LOADED_AND_RELOADING')) AS usable,
                if(last_successful_update_time > 0,
                    toUInt64(greatest(dateDiff('second', last_successful_update_time, now()), 0)), NULL) AS loaded_secs_ago,
                substring(last_exception, 1, 1000) AS error, count() OVER () AS all
            FROM system.dictionaries WHERE last_exception != '' AND (database = '' OR {})
            ORDER BY usable, subject LIMIT 50",
            tables.readable
        ))
        .await?;
    let findings = failing.iter().map(|dictionary| {
        let evidence = vec![
            match dictionary.loaded_secs_ago {
                Some(secs) => format!("last loaded {} ago", ago(secs)),
                None => "never loaded since the server started".into(),
            },
            brief(&dictionary.error),
        ];
        let (severity, message) = if dictionary.usable {
            (Severity::Warning, "a dictionary no longer updates; queries get old values")
        } else {
            (Severity::Critical, "a dictionary does not load; every query that uses it fails")
        };
        let fix = "Repair its source, which the error names, then run SYSTEM RELOAD DICTIONARY for it";
        finding(severity, at.about(&dictionary.subject), message, evidence, fix)
    });
    let mut findings: Vec<_> = findings.collect();
    at.note_more(&mut findings, failing.len(), failing.first().map_or(0, |one| one.all));
    if allowed.first().is_some_and(|allowed| allowed.result == 1) {
        return Ok(at.seen(&tables, findings));
    }
    let mut gaps = Gaps::default();
    let reason = "the ClickHouse user that kh uses may not see dictionaries; run GRANT SHOW ON *.* TO that user";
    gaps.add(&at.node.name, reason);
    Ok(gaps.finish(findings))
}

pub(super) async fn kafka(at: At<'_>) -> Result<Looked> {
    #[derive(Deserialize)]
    struct Stuck {
        subject: String,
        reads: bool,
        /// `None` when no message was ever taken in since the server started.
        progress_secs_ago: Option<u64>,
        error: String,
        all: u64,
    }
    let tables = at.tables().await?;
    // All consumers of a table show the error of any, and by default all stop when one fails. So they are
    // judged together, and one without a partition to read is no problem. They keep their last ten errors
    // for good, which is why only new ones count.
    let stuck: Vec<Stuck> = at
        .rows(format!(
            "SELECT concat(database, '.', table) AS subject, toBool(sum(num_messages_read) > 0) AS reads,
                max(last_commit_time) AS progress,
                if(progress > 0, toUInt64(dateDiff('second', progress, now())), NULL) AS progress_secs_ago,
                substring(argMax(exceptions.text[-1], arrayMax(exceptions.time)), 1, 1000) AS error, count() OVER () AS all
            FROM system.kafka_consumers WHERE {} GROUP BY database, table
            HAVING progress < now() - 600 AND max(length(exceptions.time)) >= 3
                AND max(arrayMax(exceptions.time)) > now() - 120
            ORDER BY reads DESC, subject LIMIT 50",
            tables.readable
        ))
        .await?;
    let findings = stuck.iter().map(|table| {
        let evidence = vec![
            match table.progress_secs_ago {
                Some(secs) => format!("last progress {} ago", ago(secs)),
                None => "no progress since the server started".into(),
            },
            format!("last error: {}", brief(&table.error)),
        ];
        finding(
            if table.reads { Severity::Critical } else { Severity::Warning },
            at.about(&table.subject),
            "a Kafka table takes in no messages; every attempt fails",
            evidence,
            "Repair what the error names: the way to the broker, a message it cannot read, or a materialized view that \
             fails. To set bad messages aside, use kafka_handle_error_mode = 'stream' or kafka_skip_broken_messages",
        )
    });
    let mut findings = findings.collect();
    at.note_more(&mut findings, stuck.len(), stuck.first().map_or(0, |table| table.all));
    Ok(at.seen(&tables, findings))
}

/// Errors that only count when their message, too, has one of the given words. Queries cause the same codes
/// with a broken file or a wrong filter, and nobody but the user can do anything about those.
struct Telling {
    /// Empty means any code.
    codes: &'static [i32],
    words: &'static [&'static str],
    within_secs: u64,
    severity: Severity,
    message: &'static str,
    fix: &'static str,
}

/// The codes of ClickHouse's own file functions. Others must stay out: a client that hangs up is an `I/O error`
/// too (210), and errors of a query repeat its text. When the C++ library fails to make a directory, ClickHouse
/// does not count that at all; node/data-disk and node/os-disk look at the disks themselves.
const FILES: &[i32] = &[74, 75, 76, 77, 87, 88, 172, 204, 214, 274, 275, 294, 400, 424, 425, 458, 521, 531, 586];

const TELLING: [Telling; 8] = [
    Telling {
        codes: FILES,
        // What follows depends on the C library, which is another one in 26.12.
        words: &["errno: 5, strerror: "],
        within_secs: DAY,
        severity: Severity::Critical,
        message: "the disk returned an error",
        fix: "Look at dmesg and at the state of the volume. If the disk is failing, replace the node now",
    },
    Telling {
        // 40 also comes from replicas on different versions, whose merges give different files. Then it says
        // `Checksum mismatch`, and means no damage.
        codes: &[40, 39, 246, 228],
        words: &["corrupted data", "/store/", "from part "],
        within_secs: DAY,
        severity: Severity::Critical,
        message: "ClickHouse read data that is damaged",
        fix: "Look for errors of the disk in dmesg. A replicated table replaces the damaged part with the copy of \
              another replica when it finds it; look at node/broken-parts. For any other table, restore the partition \
              from a backup",
    },
    Telling {
        codes: &[243],
        words: &[""],
        within_secs: 3600,
        severity: Severity::Warning,
        message: "work failed for lack of disk space",
        fix: "Grow the disk, or drop old partitions. See node/disk-space",
    },
    Telling {
        codes: FILES,
        words: &["errno: 28, strerror: "],
        within_secs: 3600,
        severity: Severity::Critical,
        message: "a file could not be written, because the disk has no space or no inodes left",
        fix: "Compare df -h and df -i for the disk of the file. Without space, grow the disk or drop old partitions; \
              without inodes, find the directory with the most files. See node/disk-space and node/os-disk",
    },
    Telling {
        codes: &[252],
        // The code also stands for one insert into too many partitions, which is a mistake of the user.
        words: &["Too many parts", "Too many inactive parts"],
        within_secs: 3600,
        severity: Severity::Warning,
        message: "inserts were refused, because a table had too many parts",
        fix: "Insert fewer, larger batches, or switch async_insert on. See node/too-many-parts",
    },
    Telling {
        codes: &[202],
        words: &[""],
        within_secs: 3600,
        severity: Severity::Warning,
        message: "queries were refused, because too many ran at once",
        fix: "Look in system.processes for queries that pile up. Raise max_concurrent_queries only when the machine has \
              room for more",
    },
    Telling {
        codes: &[241],
        words: &["(total)"],
        within_secs: 3600,
        severity: Severity::Warning,
        message: "queries failed, because the server as a whole ran out of memory",
        fix: "Look in system.query_log for the queries with the highest memory_usage. Limit them with max_memory_usage, \
              or use a larger machine",
    },
    Telling {
        codes: &[173],
        words: &[""],
        within_secs: 3600,
        severity: Severity::Critical,
        message: "the operating system refused memory to ClickHouse",
        fix: "Look at node/memory-limit and node/os-settings, and at what else uses memory on this machine",
    },
];

#[derive(Debug, Clone, Deserialize)]
struct Counted {
    name: String,
    code: i32,
    times: u64,
    secs_ago: u64,
    message: String,
}

pub(super) async fn errors(at: At<'_>) -> Result<Looked> {
    at.shows_all_rows(&["errors"]).await?;
    // The server counts since its start and keeps the last message of each code only.
    let errors: Vec<Counted> = at
        .rows(format!(
            "SELECT name, code, value AS times, substring(last_error_message, 1, 2000) AS message,
                toUInt64(greatest(dateDiff('second', last_error_time, now()), 0)) AS secs_ago
            FROM system.errors WHERE NOT remote AND last_error_time > now() - {DAY} ORDER BY last_error_time DESC"
        ))
        .await?;
    Ok(judge_errors(&at, &errors).into())
}

/// What the message says from this word on. The rest stays out of the report: ClickHouse puts the statement into many
/// errors, with every password in it.
fn telling_part(message: &str, word: &str) -> Option<String> {
    let part = message[message.find(word).filter(|_| !word.is_empty())?..].trim_start_matches('(');
    let end = if word == "/store/" {
        part.find(|c: char| !(c.is_ascii_alphanumeric() || "/_-.".contains(c)))
    } else {
        part.find(['(', '\'', '"', '`', '$', '\n'])
    };
    Some(brief(&part[..end.unwrap_or(part.len())]).chars().take(100).collect())
}

fn judge_errors(at: &At, errors: &[Counted]) -> Vec<Finding> {
    let mut findings = Vec::new();
    for kind in &TELLING {
        let telling = |error: &&Counted| {
            (kind.codes.is_empty() || kind.codes.contains(&error.code))
                && error.secs_ago < kind.within_secs
                && kind.words.iter().any(|word| error.message.contains(word))
        };
        let evidence: Vec<_> = errors
            .iter()
            .filter(telling)
            .take(3)
            .map(|e| {
                let (times, when) = (many(e.times, "time"), ago(e.secs_ago));
                let seen: Vec<_> = kind.words.iter().filter_map(|word| telling_part(&e.message, word)).collect();
                let what = if seen.is_empty() { String::new() } else { format!(": {}", seen.join("; ")) };
                format!("{} {times} since the start, last {when} ago{what}", e.name)
            })
            .collect();
        if !evidence.is_empty() {
            findings.push(at.finding(kind.severity, kind.message, evidence, kind.fix));
        }
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::super::facts::Desk;
    use super::*;

    #[test]
    fn only_errors_that_point_at_the_node_count_and_only_while_they_are_new() {
        let desk = Desk::default();
        let judge = |code, secs_ago, message: &str| {
            let error = Counted { name: "E".into(), code, times: 3, secs_ago, message: message.into() };
            judge_errors(&desk.at(), &[error]).into_iter().map(|finding| finding.severity).collect::<Vec<_>>()
        };
        let (total, query) = ("(total) memory limit exceeded: would use 9 GiB", "Query memory limit exceeded");
        assert_eq!((judge(241, 60, total), judge(241, 60, query)), (vec![Severity::Warning], vec![]));
        assert_eq!(judge(241, 3700, total), []);
        let damaged = "Checksum doesn't match: corrupted data";
        assert_eq!((judge(40, 3700, damaged), judge(40, DAY, damaged)), (vec![Severity::Critical], vec![]));
        assert_eq!(judge(40, 60, "Checksum mismatch for file data.bin in data part all_1_1_0"), []);
        assert_eq!(judge(246, 60, "Unknown version in a file of the user"), []);
        // As the two C libraries word it.
        for (code, text) in [
            (74, "Cannot read from file: /x, errno: 5, strerror: Input/output error"),
            (76, "Cannot open file /x, errno: 5, strerror: I/O error"),
        ] {
            assert_eq!(judge(code, 60, text), [Severity::Critical], "{text}");
        }
        // A client that hung up, and the text of a query.
        assert_eq!(
            judge(210, 60, "I/O error: Broken pipe, while writing to socket (127.0.0.1:8123 -> 127.0.0.1:1)"),
            []
        );
        assert_eq!(judge(46, 60, "Unknown function coutn: WHERE m LIKE '%, errno: 5, strerror: I/O error%'"), []);
        assert_eq!(
            judge(76, 60, "Cannot open file /x, errno: 28, strerror: No space left on device"),
            [Severity::Critical]
        );
        assert_eq!(judge(76, 60, "Cannot open file /x, errno: 2, strerror: No such file or directory"), []);
        assert_eq!(judge(252, 60, "Too many parts (3000) in table"), [Severity::Warning]);
        assert_eq!(judge(252, 60, "Too many partitions for single INSERT block (more than 100)"), []);
        assert_eq!(
            (judge(202, 60, "Too many"), judge(210, 60, "Connection refused")),
            (vec![Severity::Warning], vec![])
        );
    }

    #[test]
    fn an_error_shows_only_the_part_that_tells() {
        let desk = Desk::default();
        let shown = |code, message: &str| {
            let error = Counted { name: "E".into(), code, times: 1, secs_ago: 60, message: message.into() };
            judge_errors(&desk.at(), &[error]).remove(0).evidence.remove(0)
        };
        let since = "E 1 time since the start, last 60 s ago";
        for (code, message, part) in [
            (
                76,
                "Cannot open file /x/key, errno: 28, strerror: No space left on device: SELECT 'key'",
                ": errno: 28, strerror: No space left on device: SELECT",
            ),
            (
                241,
                "(total) memory limit exceeded: would use 9 GiB (attempt of 1 B): SELECT 'key'",
                ": total) memory limit exceeded: would use 9 GiB",
            ),
            (
                40,
                "Checksum doesn't match: corrupted data. Reference: a1 (in file /d/store/ab/all_1_1_0/x.bin): SELECT 'key'",
                ": corrupted data. Reference: a1; /store/ab/all_1_1_0/x.bin",
            ),
            (202, "Too many simultaneous queries: SELECT 'key'", ""),
        ] {
            assert_eq!(shown(code, message), format!("{since}{part}"));
        }
    }
}
