//! Whether the server runs, whether it will start again, and what a stop would cost.

use keephouse_core::Result;
use keephouse_core::check::{Finding, Looked, Severity};
use keephouse_server::system;
use serde::Deserialize;

use super::facts::{At, FIND_SERVER, Facts, first_few, many};
use crate::Gaps;
use crate::common::{ago, finding};
use keephouse_core::text::{brief, one_line};

const DAY: u64 = 86_400;

pub(super) async fn server(at: At<'_>) -> Result<Looked> {
    let body = format!(
        r#"{FIND_SERVER}
printf 'pid\t%s\n' "$pid"
printf 'in_service\t%s\n' "$in_service"
printf 'state\t%s\n' "$(systemctl is-active clickhouse-server 2>/dev/null)"
printf 'restarts\t%s\n' "$(systemctl show clickhouse-server -p NRestarts --value 2>/dev/null)"
printf 'load\t%s\n' "$(systemctl show clickhouse-server -p LoadState --value 2>/dev/null)"
printf 'error\t%s\n' "$(tail -n 2000 /var/log/clickhouse-server/clickhouse-server.err.log 2>/dev/null |
  grep -aE '<(Error|Fatal)> Application' | tail -n 1 | tr '\t' ' ' | cut -c 1-1000)""#
    );
    let facts = at.facts("look at the clickhouse-server service", &body, &[]).await?;
    Ok(Vec::from_iter(judge_server(&at, &facts)).into())
}

fn judge_server(at: &At, facts: &Facts) -> Option<Finding> {
    let state = facts.text("state").unwrap_or("not known to systemd");
    let restarts = facts.number("restarts").unwrap_or(0);
    let runs = facts.text("pid").is_some();
    // Without a unit of that name, the process is all there is to go by.
    let has_unit = facts.text("load") != Some("not-found") && facts.text("state").is_some();
    if ["active", "reloading"].contains(&state) || (runs && !has_unit) {
        return None;
    }
    let mut evidence = vec![format!("the service clickhouse-server is {state}")];
    if let Some(pid) = facts.text("pid").filter(|_| facts.text("in_service").is_none()) {
        evidence.push(format!("process {pid} is a ClickHouse server that systemd did not start"));
        return Some(at.finding(
            Severity::Warning,
            "ClickHouse runs outside of its service: nothing starts it again after a crash or a reboot",
            evidence,
            "Do not start the service while that process runs. Find out who started it and why, stop it with kill (without \
             -9), wait until it is gone, then run systemctl start clickhouse-server",
        ));
    }
    if restarts > 0 {
        evidence.push(format!("systemd has started it again {}", many(restarts, "time")));
    }
    evidence.extend(facts.text("error").map(|error| format!("last error in its log: {}", brief(error))));
    if state == "deactivating" || (state == "activating" && restarts == 0) {
        return Some(at.finding(
            Severity::Warning,
            "ClickHouse is starting or stopping",
            evidence,
            "Wait, and look at /var/log/clickhouse-server/clickhouse-server.log if it takes longer than usual. A stop \
             waits for queries, connections and backups to end",
        ));
    }
    let message = if state == "activating" { "ClickHouse keeps failing to start" } else { "ClickHouse does not run" };
    Some(at.finding(
        Severity::Critical,
        message,
        evidence,
        "Read the last errors in /var/log/clickhouse-server/clickhouse-server.err.log, repair the cause, then run \
         systemctl start clickhouse-server",
    ))
}

pub(super) async fn tables_not_loaded(at: At<'_>) -> Result<Looked> {
    const SHOWN: usize = 20;
    at.shows_all_rows(&["asynchronous_loader"]).await?;
    let loading = system::loading(&*at.cx.sql, at.node).await?;
    let causes: Vec<_> = loading.failures.iter().filter(|failure| !failure.given_up).collect();
    let failed = causes.iter().take(SHOWN).map(|failure| {
        let table = failure.job.trim_start_matches("load table ").trim_start_matches("startup table ");
        finding(
            Severity::Critical,
            at.about(table),
            "the table did not load when the server started: nobody can read it, and ClickHouse hides the tables \
             next to it from its system tables",
            vec![brief(&failure.reason)],
            "Repair the cause and restart ClickHouse. When the cause is broken parts, a higher \
             max_suspicious_broken_parts for this table lets it load with those parts set aside; a replicated table \
             then copies them from its peers, any other table has lost their rows",
        )
    });
    let mut findings: Vec<_> = failed.collect();
    let shown = findings.len();
    at.note_more(&mut findings, shown, causes.len() as u64);
    let mut gaps = Gaps::default();
    if loading.waiting > 0 {
        let to_go = many(loading.waiting, "job");
        gaps.add(&at.node.name, format!("the server is still loading its tables: {to_go} to go"));
    }
    Ok(gaps.finish(findings))
}

/// ClickHouse reads its files again whenever one changes. When that fails it goes on with the old settings, and only a
/// counter and its log show it, until the next start fails.
pub(super) async fn config(at: At<'_>) -> Result<Looked> {
    #[derive(Deserialize)]
    struct Counted {
        path: String,
        /// Time and message of the last one.
        failures: Vec<(u64, String)>,
    }
    at.shows_all_rows(&["errors", "disks"]).await?;
    let counted: Vec<Counted> = at
        .rows(
            "SELECT path, (SELECT groupArray((toUnixTimestamp(last_error_time), last_error_message)) FROM system.errors
                    WHERE name = 'CANNOT_LOAD_CONFIG' AND NOT remote) AS failures
            FROM system.disks WHERE name = 'default'",
        )
        .await?;
    let Some(Counted { path, failures }) = counted.into_iter().next() else {
        return at.unclear("the server does not say where its data is");
    };
    let facts = at.facts("read the configuration files as ClickHouse does", CONFIG, &[&path]).await?;
    Ok(judge_config(&at, &facts, &failures))
}

/// `$1` is the directory of the default disk.
const CONFIG: &str = r#"
extract() { timeout 15 clickhouse extract-from-config --config-file "$@" 2>&1; }
for set in config users; do
  printf 'merged\t%s\t%s\n' "$set" "$(stat -Lc %Y "$1/preprocessed_configs/$set.xml" 2>/dev/null)"
  # To say that a key is in no file, the program must have read them all.
  said=$(extract /etc/clickhouse-server/config.xml --key keephouse_probe $([ $set = users ] && echo --users) | tr '\n\t' '  ')
  case "$said" in
    *'Not found: keephouse_probe'*) ;;
    *) printf 'unread\t%s\t%s\n' "$set" "$(printf %s "${said:-no answer}" | cut -c 1-1000)" ;;
  esac
done"#;

/// Not every message names a file, but the counted ones come with a stack trace.
fn is_about_users(message: &str) -> bool {
    message.contains("/users.") || message.contains("UsersConfigAccessStorage")
}

/// Whether the files could not even be merged. That this user may not open them is worded in other ways.
fn cannot_read(message: &str) -> bool {
    const WORDS: [&str; 5] = [
        "Failed to merge config",
        "Failed to preprocess config",
        "SAXParseException",
        "Unable to parse YAML",
        "there is no embedded config",
    ];
    WORDS.iter().any(|words| message.contains(words))
}

fn judge_config(at: &At, facts: &Facts, failures: &[(u64, String)]) -> Looked {
    let mut findings = Vec::new();
    let mut gaps = Gaps::default();
    let mut broken = |message: &str| {
        // `brief` leaves out what is in quotes, and here one needs the names of the file and of the setting.
        let file = message.split(['\'', '"', ' ']).find(|word| word.starts_with('/') && !word.contains("://"));
        let setting = message.rsplit_once("setting '").and_then(|(_, rest)| rest.split('\'').next());
        let setting = setting.filter(|name| name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
        let evidence = file.map(|file| format!("the message names {}", one_line(file))).into_iter();
        let evidence = evidence.chain(setting.map(|setting| format!("the message names the setting {setting}")));
        findings.push(at.finding(
            Severity::Critical,
            "a configuration file has an error: ClickHouse runs on with the old settings, and will not start again",
            [brief(message)].into_iter().chain(evidence).collect(),
            "Repair the file before anything restarts this server. ClickHouse reads it again by itself within seconds; \
             then run this check once more",
        ));
    };
    for set in ["config", "users"] {
        let about =
            |key| facts.all(key).find(|line| line.first().is_some_and(|s| s == set)).and_then(|line| line.get(1));
        if let Some(said) = about("unread") {
            if cannot_read(said) {
                broken(said);
            } else {
                gaps.add(
                    &at.node.name,
                    format!("cannot tell whether ClickHouse can read its configuration files: {}", brief(said)),
                );
            }
            continue;
        }
        // The server can read what the files say now, so a failure to do so is over.
        let refused = failures.iter().find(|(_, said)| is_about_users(said) == (set == "users") && !cannot_read(said));
        let Some((failed_at, message)) = refused else { continue };
        match about("merged").and_then(|time| time.parse::<u64>().ok()) {
            // It took in a later change of the same files.
            Some(merged) if *failed_at < merged => {}
            Some(_) => broken(message),
            None => gaps.add(
                &at.node.name,
                "a configuration file could not be loaded, and nothing shows whether that is still so",
            ),
        }
    }
    gaps.finish(findings)
}

#[derive(Debug, Clone, Default, Deserialize)]
struct Stopping {
    /// How long a stop waits for connections to close before it drops everything.
    wait_secs: u64,
    keep_alive_secs: u64,
    flushes_async: bool,
    buffers: Vec<String>,
    profiles: Vec<String>,
}

pub(super) async fn shutdown(at: At<'_>) -> Result<Looked> {
    let tables = at.tables().await?;
    let settings: Vec<Stopping> = at
        .rows(format!(
            "WITH (SELECT mapFromArrays(groupArray(name), groupArray(value)) FROM system.server_settings
                WHERE name IN ('shutdown_wait_unfinished', 'keep_alive_timeout', 'async_insert_queue_flush_on_shutdown')
            ) AS s
            SELECT toUInt64(s['shutdown_wait_unfinished']) AS wait_secs, toUInt64(s['keep_alive_timeout']) AS keep_alive_secs,
                toBool(s['async_insert_queue_flush_on_shutdown'] NOT IN ('0', 'false')) AS flushes_async,
                (SELECT groupArray(1000)(concat(database, '.', name)) FROM system.tables
                    WHERE engine = 'Buffer' AND {}) AS buffers,
                (SELECT groupArray(1000)(owner) FROM (
                    SELECT coalesce(profile_name, user_name, role_name, '') AS owner,
                        groupArrayIf(setting_name, value IN ('0', 'false')) AS off
                    FROM system.settings_profile_elements GROUP BY owner
                    HAVING has(off, 'wait_for_async_insert') AND NOT has(off, 'async_insert') ORDER BY owner
                )) AS profiles",
            tables.readable
        ))
        .await?;
    let Some(settings) = settings.into_iter().next() else { return at.unclear("the server did not show its settings") };
    let unit = at
        .facts(
            "see how systemd stops clickhouse-server",
            &format!(
                r#"{FIND_SERVER}
[ -n "$pid" ] && read -r _ _ _ parent _ <"/proc/$pid/stat"
[ -n "$pid" ] && read -r watchdog <"/proc/$parent/comm"
if [ "$watchdog" = ClickHouseWatch ] && [ -r "/proc/$parent/environ" ] && [ -d /run/systemd/system ]; then
  # Only this one variable: the others may be secrets.
  if tr '\0' '\n' <"/proc/$parent/environ" | grep -qx CLICKHOUSE_WATCHDOG_NO_FORWARD=1; then forward=no; else forward=yes; fi
  printf 'forwards\t%s\n' "$forward"
fi
printf 'kill_mode\t%s\n' "$(systemctl show clickhouse-server -p KillMode --value 2>/dev/null)"
printf 'timeout\t%s\n' "$(systemctl show clickhouse-server -p TimeoutStopUSec --value 2>/dev/null)""#
            ),
            &[],
        )
        .await?;
    let causes = unsafe_stop(&settings, &unit);
    if causes.is_empty() {
        return Ok(at.seen(&tables, Vec::new()));
    }
    let mut at_risk = Vec::new();
    if !settings.buffers.is_empty() {
        at_risk.push(format!("rows in Buffer tables: {}", first_few(&settings.buffers)));
    }
    if !settings.profiles.is_empty() {
        at_risk.push(format!("inserts with wait_for_async_insert = 0, set for: {}", first_few(&settings.profiles)));
    }
    if at_risk.is_empty() {
        match unconfirmed_inserts(&at).await? {
            Some(0) => return Ok(at.seen(&tables, Vec::new())),
            Some(count) => {
                at_risk.push(format!("{} with wait_for_async_insert = 0 in the last hour", many(count, "insert")))
            }
            None => {
                return at.unclear(
                    "a stop would drop rows that wait in memory, and without system.query_log nobody can say whether \
                     clients insert with wait_for_async_insert = 0",
                );
            }
        }
    }
    let (evidence, fixes): (Vec<_>, Vec<_>) = causes.into_iter().unzip();
    let evidence = at_risk.into_iter().map(|risk| format!("at risk: {risk}")).chain(evidence).collect();
    let fix = format!(
        "{}. Until that is in place, run SYSTEM FLUSH ASYNC INSERT QUEUE and OPTIMIZE TABLE on each Buffer table before \
         a stop; kh restart does",
        fixes.join(". ")
    );
    let message = "the next stop of ClickHouse can lose rows that clients were told are inserted";
    Ok(at.seen(&tables, vec![at.finding(Severity::Warning, message, evidence, fix)]))
}

/// Each way a normal stop can cut the server off before it wrote what it holds in memory, and its remedy.
fn unsafe_stop(settings: &Stopping, unit: &Facts) -> Vec<(String, String)> {
    // An idle native connection closes itself after 10 s, an idle HTTP connection after this.
    const NATIVE_POLL_SECS: u64 = 10;
    let mut causes = Vec::new();
    let idle = settings.keep_alive_secs.max(NATIVE_POLL_SECS);
    if settings.wait_secs <= idle {
        causes.push((
            format!(
                "shutdown_wait_unfinished is {} s, but one idle connection can stay open for {idle} s, and then the \
                 server exits without writing them",
                settings.wait_secs
            ),
            format!("Set shutdown_wait_unfinished to {} in config.d", (idle * 2).max(60)),
        ));
    }
    if !settings.flushes_async {
        causes.push((
            "async_insert_queue_flush_on_shutdown is off".into(),
            "Set async_insert_queue_flush_on_shutdown to 1 in config.d".into(),
        ));
    }
    if unit.text("forwards") == Some("yes") && unit.text("kill_mode") == Some("control-group") {
        causes.push((
            "ClickHouse's watchdog passes systemd's stop signal on a second time, which means: quit at once".into(),
            "Add Environment=CLICKHOUSE_WATCHDOG_NO_FORWARD=1 to the [Service] part of clickhouse-server.service, as \
             the packaged unit has it"
                .into(),
        ));
    }
    if let Some(limit) = unit.text("timeout").and_then(systemd_secs)
        && limit <= settings.wait_secs
    {
        causes.push((
            format!(
                "systemd kills the server {limit} s after asking it to stop, and it may wait {} s for connections",
                settings.wait_secs
            ),
            "Set TimeoutStopSec=infinity in the [Service] part of clickhouse-server.service".into(),
        ));
    }
    causes
}

/// Reads `1min 30s`. `None` for `infinity` and for anything it does not know.
fn systemd_secs(text: &str) -> Option<u64> {
    text.split_whitespace().try_fold(0, |sum, word| {
        let digits = word.find(|c: char| !c.is_ascii_digit())?;
        let (number, unit) = word.split_at(digits);
        let factor = match unit {
            "us" | "ms" => 0,
            "s" => 1,
            "min" => 60,
            "h" => 3600,
            "d" => DAY,
            _ => return None,
        };
        Some(sum + number.parse::<u64>().ok()? * factor)
    })
}

/// How many inserts of the last hour were told "done" before they were on disk. `None` without a query log.
/// Not every insert with that setting goes through the queue.
async fn unconfirmed_inserts(at: &At<'_>) -> Result<Option<u64>> {
    #[derive(Deserialize)]
    struct Count {
        n: u64,
    }
    let count: Vec<Count> = at
        .rows_if_any(
            "query_log",
            "SELECT count() AS n FROM system.query_log
            WHERE event_date >= yesterday() AND event_time > now() - 3600 AND type = 'QueryFinish'
                AND query_kind = 'Insert' AND is_initial_query AND Settings['wait_for_async_insert'] = '0'
                AND ProfileEvents['AsyncInsertQuery'] > 0",
        )
        .await?;
    Ok(count.first().map(|count| count.n))
}

pub(super) async fn crashes(at: At<'_>) -> Result<Looked> {
    #[derive(Deserialize)]
    struct Signals {
        n: u64,
        secs_ago: u64,
        signal: i64,
        version: String,
    }
    // The table comes into being with the first crash, or with SYSTEM FLUSH LOGS.
    let signals: Vec<Signals> = at
        .rows_if_any(
            "crash_log",
            "SELECT count() AS n, greatest(dateDiff('second', max(event_time), now()), 0) AS secs_ago,
                toInt64(argMax(c.signal, event_time)) AS signal, argMax(c.version, event_time) AS version
            FROM system.crash_log AS c WHERE event_time > now() - INTERVAL 7 DAY HAVING n > 0",
        )
        .await?;
    // systemd's own words are the one record of every kind of end: a signal, the OOM killer, a failed start.
    let facts = at
        .facts(
            "look for crashes in the journal",
            r#"
unit() { journalctl -q -u clickhouse-server --no-pager -o short-unix "$@" 2>/dev/null; }
seen() { awk '{ last = $1 } END { printf "%s\t%d\t%d\n", "'"$1"'", NR, last }'; }
printf 'now\t%s\n' "$(date +%s)"
if [ -n "$(unit -n 1)" ]; then
  unit --since -7d | grep 'systemd\[1\]: clickhouse-server.service: Scheduled restart job' | seen restarts
  # Not `-k`, which shows this boot only. The client and clickhouse-local have names of their own.
  journalctl -q _TRANSPORT=kernel --since -7d --no-pager -o short-unix 2>/dev/null |
    grep -i 'out of memory: killed process [0-9]* (clickhouse-serv)' | seen oom
fi"#,
            &[],
        )
        .await?;
    let ends = signals.first().map(|s| Ended {
        times: s.n,
        secs_ago: s.secs_ago,
        how: format!("signal {} in {}", s.signal, s.version),
    });
    let findings = judge_ends(&at, ends, &facts).into_iter().collect();
    let mut gaps = Gaps::default();
    if facts.all("restarts").next().is_none() {
        gaps.add(&at.node.name, "there is no systemd journal of clickhouse-server that would show a restart");
    }
    Ok(gaps.finish(findings))
}

struct Ended {
    times: u64,
    secs_ago: u64,
    how: String,
}

fn judge_ends(at: &At, crash: Option<Ended>, facts: &Facts) -> Option<Finding> {
    let now = facts.number("now").unwrap_or(0);
    let from_journal = |key: &str, how: &str| {
        let values = facts.all(key).next()?;
        let number = |at: usize| values.get(at).and_then(|v| v.parse::<u64>().ok());
        let (times, last) = (number(0).filter(|n| *n > 0)?, number(1)?);
        Some(Ended { times, secs_ago: now.saturating_sub(last), how: how.into() })
    };
    let oom = from_journal("oom", "killed by the kernel for lack of memory");
    let (crashed, out_of_memory) = (crash.is_some(), oom.is_some());
    let restarted = from_journal("restarts", "started again by systemd after it ended by itself");
    let ends: Vec<_> = [restarted, crash, oom].into_iter().flatten().collect();
    let latest = ends.iter().map(|end| end.secs_ago).min()?;
    let evidence = ends
        .iter()
        .map(|end| format!("{}: {} in the last 7 days, last {} ago", end.how, end.times, ago(end.secs_ago)))
        .collect();
    let fix = if out_of_memory {
        "Lower max_server_memory_usage_to_ram_ratio, or move what else uses memory on this machine away"
    } else if crashed {
        "Read the lines marked <Fatal> in /var/log/clickhouse-server/clickhouse-server.err.log, and upgrade to the \
         newest patch release of this version, which may have the fix"
    } else {
        "Read journalctl -u clickhouse-server and the server log around that time"
    };
    let severity = if latest < DAY { Severity::Critical } else { Severity::Warning };
    Some(at.finding(severity, "ClickHouse ended without having been asked to", evidence, fix))
}

#[cfg(test)]
mod tests {
    use super::super::facts::Desk;
    use super::*;

    #[test]
    fn a_running_process_without_systemd_is_no_problem() {
        let desk = Desk::default();
        let judge = |text: &str| judge_server(&desk.at(), &Facts::parse(text)).map(|f| (f.severity, f.message));
        assert_eq!(judge("pid\t7\nin_service\tyes\nstate\tactive\nload\tloaded"), None);
        assert_eq!(judge("pid\t7\nstate\t\nload\t"), None);
        assert_eq!(judge("pid\t7\nstate\tinactive\nload\tnot-found"), None);
        let bad = |text: &str| judge(text).unwrap();
        assert_eq!(bad("pid\t\nstate\t\nload\t"), (Severity::Critical, "ClickHouse does not run".into()));
        let service = |state: &str| bad(&format!("pid\t7\nin_service\tyes\nload\tloaded\n{state}")).0;
        assert_eq!(service("state\tactivating\nrestarts\t0"), Severity::Warning);
        assert_eq!(service("state\tactivating\nrestarts\t3"), Severity::Critical);
        // Started by hand, it answers, and the service cannot start next to it.
        for state in ["inactive", "failed", "activating\nrestarts\t3"] {
            let (severity, message) = bad(&format!("pid\t7\nin_service\t\nload\tloaded\nstate\t{state}"));
            assert!(severity == Severity::Warning && message.contains("outside of its service"), "{state}: {message}");
        }
    }

    #[test]
    fn a_stop_is_safe_only_when_nothing_can_cut_it_short() {
        let settings = |wait_secs, keep_alive_secs| Stopping {
            wait_secs,
            keep_alive_secs,
            flushes_async: true,
            ..Stopping::default()
        };
        let packaged = "forwards\tno\nkill_mode\tcontrol-group\ntimeout\tinfinity";
        let causes = |settings: &Stopping, unit: &str| unsafe_stop(settings, &Facts::parse(unit)).len();
        // 26.12 and 26.3 as they come.
        assert_eq!((causes(&settings(120, 30), packaged), causes(&settings(5, 10), packaged)), (0, 1));
        assert_eq!((causes(&settings(30, 30), packaged), causes(&settings(10, 3), packaged)), (1, 1));
        let unit = |forwards: &str, mode: &str, timeout: &str| {
            causes(&settings(120, 30), &format!("forwards\t{forwards}\nkill_mode\t{mode}\ntimeout\t{timeout}"))
        };
        assert_eq!((unit("yes", "control-group", "infinity"), unit("yes", "mixed", "infinity")), (1, 0));
        assert_eq!((unit("no", "mixed", "1min 30s"), unit("no", "mixed", "2min 30s")), (1, 0));
        assert_eq!(causes(&Stopping { flushes_async: false, ..settings(120, 30) }, packaged), 1);
    }

    #[test]
    fn a_crash_is_critical_for_a_day() {
        let desk = Desk::default();
        let judge = |text: &str| judge_ends(&desk.at(), None, &Facts::parse(text)).map(|finding| finding.severity);
        assert_eq!(judge("now\t1000000\nrestarts\t0\t0\noom\t0\t0"), None);
        assert_eq!(judge("now\t1000000\nrestarts\t2\t990000"), Some(Severity::Critical));
        assert_eq!(judge("now\t1000000\nrestarts\t2\t900000"), Some(Severity::Warning));
        assert_eq!(judge("now\t1000000\nrestarts\t1\t900000\noom\t1\t999000"), Some(Severity::Critical));
    }

    #[test]
    fn a_refused_configuration_counts_until_the_same_files_are_taken_in() {
        let desk = Desk::default();
        let judge = |text: &str, failure: Option<(u64, &str)>| {
            let failures: Vec<_> = failure.into_iter().map(|(at, message)| (at, message.to_owned())).collect();
            let facts = Facts::parse(&format!("merged\tconfig\t100\nmerged\tusers\t200\n{text}"));
            let Looked { findings, gaps } = judge_config(&desk.at(), &facts, &failures);
            (findings.into_iter().map(|finding| finding.severity).collect::<Vec<_>>(), gaps.len())
        };
        const USERS: &str = "Invalid address: 1.2.3.400, Stack trace: 3. DB::UsersConfigAccessStorage::parse";
        assert_eq!(judge("", None), (vec![], 0));
        assert_eq!(judge("", Some((100, "bad value"))), (vec![Severity::Critical], 0));
        assert_eq!(judge("", Some((99, "bad value"))), (vec![], 0));
        // Each set of files has its own time.
        assert_eq!(judge("", Some((150, USERS))), (vec![], 0));
        assert_eq!(judge("", Some((200, USERS))), (vec![Severity::Critical], 0));
        // A file that nobody can read shows by itself, and what was said about one before is over.
        const UNREAD: &str = "Failed to merge config '/etc/clickhouse-server/users.d/x.xml'";
        assert_eq!(judge("", Some((300, UNREAD))), (vec![], 0));
        assert_eq!(judge(&format!("unread\tusers\t{UNREAD}"), Some((300, USERS))), (vec![Severity::Critical], 0));
        assert_eq!(judge("unread\tconfig\tcommand not found", None), (vec![], 1));
        let nothing_merged = judge_config(&desk.at(), &Facts::parse(""), &[(100, "bad value".into())]);
        assert_eq!((nothing_merged.findings.len(), nothing_merged.gaps.len()), (0, 1));
    }

    #[test]
    fn a_refused_configuration_says_in_which_file() {
        let desk = Desk::default();
        let facts = Facts::parse("merged\tconfig\t100\nmerged\tusers\t200");
        let evidence =
            |message: &str| judge_config(&desk.at(), &facts, &[(300, message.into())]).findings.remove(0).evidence;
        let told = evidence("Cannot parse '/etc/clickhouse-server/config.d/x.xml': 'hunter2' is no number");
        assert_eq!(told[1], "the message names /etc/clickhouse-server/config.d/x.xml");
        assert!(!told.join(" ").contains("hunter2"), "{told:?}");
        assert_eq!(evidence("bad value").len(), 1);
        // 26.3 and 26.12.
        for words in
            ["while parsing setting 'mark_cache_size' value", "while setting 'mark_cache_size' to value 'many'"]
        {
            let told = evidence(&format!("Cannot parse input: expected 'eof' before: 'many': {words}. (CANNOT_PARSE)"));
            assert_eq!(told[1..], ["the message names the setting mark_cache_size"], "{words}");
            assert!(!told[0].contains("many"), "{told:?}");
        }
    }
}
