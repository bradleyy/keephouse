//! What every check of a node uses: asking its server, running a script on it, and wording a finding.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use keephouse_core::check::{CheckCx, Finding, Looked, Severity};
use keephouse_core::exec::Script;
use keephouse_core::sql::{Query, literal};
use keephouse_core::{Error, Node, NodeId, Result};
use keephouse_server::system::{self, Loading};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::sync::OnceCell;

use crate::Gaps;
use crate::gaps::shows_all_rows;

/// How long an answer is good for: long enough for the checks of one run, which start together, and too
/// short for a later run to see it.
const FRESH: Duration = Duration::from_secs(10);

/// The start of a script that needs the server's process: sets `pid`, or leaves it empty. The server's
/// watchdog and a Keeper of its own have other names. The one that systemd started comes first, and then
/// `in_service` is set: another may run in a container or by hand.
pub(super) const FIND_SERVER: &str = r#"
pid= in_service=
for comm in /proc/[0-9]*/comm; do
  if read -r name <"$comm" 2>/dev/null && [ "$name" = clickhouse-serv ]; then
    pid=${comm#/proc/}; pid=${pid%/comm}
    grep -q '/clickhouse-server\.service' "/proc/$pid/cgroup" 2>/dev/null && in_service=yes && break
  fi
done
"#;

/// A server always has a disk.
pub(super) const NO_DISK: &str = "system.disks shows no local disk";

type Answer = Arc<OnceCell<Result<Arc<Tables>, String>>>;

#[derive(Default)]
pub(super) struct Shared {
    pub tables: Mutex<BTreeMap<NodeId, (Instant, Answer)>>,
    /// As in [`crate::checks`].
    pub max_backup_age: Option<Duration>,
}

/// A directory on a local disk that ClickHouse keeps data in.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct Place {
    pub path: String,
    /// The disk that the server cannot do without.
    pub is_default: bool,
    /// Some storage policy puts tables there. Other disks are for backups and the like.
    pub has_tables: bool,
}

/// One check looking at one node.
#[derive(Clone, Copy)]
pub(super) struct At<'a> {
    pub cx: &'a CheckCx,
    pub node: &'a Node,
    pub shared: &'a Shared,
}

/// What must be known about a server before its lists of tables, parts or mutations mean anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Tables {
    /// An SQL condition on the column `database`. It leaves out other systems' databases, which hold no
    /// parts and can take seconds to answer, and those with a table that did not load: ClickHouse refuses
    /// a whole query that touches one.
    pub readable: String,
    /// Why the lists are not complete, if they are not.
    pub missing: Option<String>,
    /// They are not complete because the user lacks a right, and nothing tells how much is missing.
    pub hides_tables: bool,
}

impl At<'_> {
    pub async fn rows<T: DeserializeOwned>(&self, sql: impl Into<String>) -> Result<Vec<T>> {
        const ASYNC_LOAD_WAIT_FAILED: i32 = 722;
        let rows = self.cx.sql.query(self.node, &Query::new(sql)).await.map_err(|error| match error {
            Error::Sql { node, code: code @ Some(ASYNC_LOAD_WAIT_FAILED), .. } => {
                let message = "it refuses to say, because one of its tables did not load".into();
                Error::Sql { node, code, message }
            }
            other => other,
        })?;
        rows.decode()
    }

    /// For a query on a system table that ClickHouse creates when it first has something to write there.
    pub async fn rows_if_any<T: DeserializeOwned>(&self, table: &str, sql: impl Into<String>) -> Result<Vec<T>> {
        const UNKNOWN_TABLE: i32 = 60;
        match self.shows_all_rows(&[table]).await {
            Err(Error::Sql { code: Some(UNKNOWN_TABLE), .. }) => Ok(Vec::new()),
            Err(error) => Err(error),
            Ok(()) => self.rows(sql).await,
        }
    }

    /// See [`crate::gaps::shows_all_rows`].
    pub async fn shows_all_rows(&self, tables: &[&str]) -> Result<()> {
        shows_all_rows(&*self.cx.sql, self.node, tables).await
    }

    pub async fn tables(&self) -> Result<Arc<Tables>> {
        let answer = {
            let mut known = self.shared.tables.lock().unwrap_or_else(PoisonError::into_inner);
            known.retain(|_, (asked, _)| asked.elapsed() < FRESH);
            known.entry(self.node.id.clone()).or_insert_with(|| (Instant::now(), Answer::default())).1.clone()
        };
        let answer = answer.get_or_init(|| async { self.ask_tables().await.map(Arc::new).map_err(|e| e.to_string()) });
        answer.await.clone().map_err(|reason| Error::Other(reason.into()))
    }

    async fn ask_tables(&self) -> Result<Tables> {
        let databases = self.rows(
            "SELECT uptime() AS uptime_secs, groupArray((name, engine IN ('Atomic', 'Ordinary', 'Replicated',
                'Shared', 'Lazy', 'MaterializedPostgreSQL', 'Memory'))) AS databases
            FROM system.databases",
        );
        let (loading, databases) = tokio::try_join!(system::loading(&*self.cx.sql, self.node), databases)?;
        let databases: Databases =
            databases.into_iter().next().ok_or_else(|| Error::Other("the server said nothing".into()))?;
        // A query on `system.parts` now would hang until the last table is there.
        if loading.waiting > 0 {
            let message = format!(
                "the server started {} ago and is still loading its tables: {} to go",
                ago(databases.uptime_secs),
                many(loading.waiting, "job")
            );
            return Err(Error::Other(message.into()));
        }
        let sees_all = system::sees_every_table(&*self.cx.sql, self.node).await?;
        Ok(databases.tables(&loading, sees_all))
    }

    /// Where ClickHouse keeps data, the default disk first, and what the server said when it did not tell. Then
    /// this is only what its configuration says about the default disk. The usual directory is never assumed:
    /// it often exists, empty, on the root disk of a server that has its data elsewhere.
    pub async fn places(&self) -> Result<(Vec<Place>, Option<Error>)> {
        let silent = match self.disks().await {
            Ok(places) => return Ok((places, None)),
            Err(error) => error,
        };
        let body = r#"printf 'path\t%s\n' "$(clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml \
            --key path 2>/dev/null)""#;
        let facts = self.facts("read from the configuration where the data is", body, &[]).await?;
        let Some(path) = facts.text("path") else {
            return self.unclear(format!(
                "the server does not say where its data is, and /etc/clickhouse-server/config.xml does not either: {silent}"
            ));
        };
        Ok((vec![Place { path: path.to_owned(), is_default: true, has_tables: true }], Some(silent)))
    }

    async fn disks(&self) -> Result<Vec<Place>> {
        self.shows_all_rows(&["disks", "storage_policies"]).await?;
        // `system.server_settings` has the path too, but fails on 26.3 while any setting has a wrong value.
        let places: Vec<Place> = self
            .rows(
                "SELECT path, toBool(name = 'default') AS is_default,
                    toBool(name IN (SELECT arrayJoin(disks) FROM system.storage_policies)) AS has_tables
                FROM system.disks WHERE NOT is_remote AND path != '' ORDER BY is_default DESC, name",
            )
            .await?;
        if places.is_empty() { self.unclear(NO_DISK) } else { Ok(places) }
    }

    /// Run a script and read the lines it prints: a key, then values, all separated by tabs. Values that
    /// are not there have an empty text. Give `args` as `$1`, `$2` and so on.
    pub async fn facts(&self, label: &str, body: &str, args: &[&str]) -> Result<Facts> {
        let args: Vec<_> = args.iter().map(|arg| format!(" '{}'", arg.replace('\'', r"'\''"))).collect();
        // The last line proves that the output is whole.
        let body = format!("export LC_ALL=C\nset --{}\n{body}\nprintf 'end\\n'\n", args.concat());
        let output = self.cx.exec.run(self.node, &Script::new(label, body)).await?;
        let fail = |status: String, stderr: String| Error::Exec { node: self.node.name.clone(), status, stderr };
        if output.truncated {
            return Err(fail("output cut short".into(), format!("cannot use a part of the answer to: {label}")));
        }
        let lines: Vec<Vec<String>> =
            output.stdout.lines().map(|line| line.split('\t').map(|v| v.trim().to_owned()).collect()).collect();
        if !lines.last().is_some_and(|line| line == &["end"]) {
            return Err(fail(format!("status {}", output.status), format!("{label}: {}", output.stderr)));
        }
        Ok(Facts(lines))
    }

    pub fn finding(
        &self,
        severity: Severity,
        message: impl Into<String>,
        evidence: Vec<String>,
        fix: impl Into<String>,
    ) -> Finding {
        finding(severity, &self.node.name, message, evidence, fix)
    }

    pub fn about(&self, thing: &str) -> String {
        format!("{thing} on {}", self.node.name)
    }

    /// Say so when `shown` things are listed, worst first, and there are `all` of them.
    pub fn note_more(&self, findings: &mut Vec<Finding>, shown: usize, all: u64) {
        let shown = u64::try_from(shown).unwrap_or(u64::MAX);
        let Some(least) = findings.last().filter(|_| all > shown) else { return };
        let more = self.finding(
            least.severity,
            "there are more of these than the report lists",
            vec![format!("listed: the worst {shown} of {all}")],
            "Repair the listed ones first, then run this check again",
        );
        findings.push(more);
    }

    /// The result of a check that read lists of tables.
    pub fn seen(&self, tables: &Tables, findings: Vec<Finding>) -> Looked {
        let mut gaps = Gaps::default();
        if let Some(missing) = &tables.missing {
            gaps.add(&self.node.name, missing);
        }
        gaps.finish(findings)
    }

    pub fn unclear<T>(&self, message: impl Into<String>) -> Result<T> {
        Err(Error::Other(message.into().into()))
    }
}

#[derive(Debug, Deserialize)]
struct Databases {
    uptime_secs: u64,
    /// Name, and whether ClickHouse keeps its tables itself.
    databases: Vec<(String, u8)>,
}

impl Databases {
    fn tables(self, loading: &Loading, sees_all: bool) -> Tables {
        let jobs: Vec<_> = loading.failures.iter().map(|failure| failure.job.replace('`', "")).collect();
        // A job is called `load table db.name`, so this may take one database too many for broken.
        let broken = |name: &str| jobs.iter().any(|job| job.contains(&format!(" {}.", name.replace('`', ""))));
        let (bad, good): (Vec<_>, Vec<_>) =
            self.databases.iter().filter(|(_, own)| *own == 1).map(|(name, _)| name).partition(|name| broken(name));
        let readable = if good.len() == self.databases.len() {
            "1".to_owned()
        } else {
            let good: Vec<_> = good.iter().map(|name| literal(name)).chain(["''".into()]).collect();
            format!("database IN ({})", good.join(", "))
        };
        let missing = if !sees_all {
            Some("the ClickHouse user that kh uses may not see every table; run GRANT SHOW ON *.* TO that user, and drop row \
                  policies on system tables that apply to it"
                .into())
        } else if !bad.is_empty() {
            let bad: Vec<_> = bad.into_iter().map(String::as_str).collect();
            Some(format!("a table did not load, and ClickHouse hides the rest of its database: {}", bad.join(", ")))
        } else {
            None
        };
        Tables { readable, missing, hides_tables: !sees_all }
    }
}

/// What a script printed.
#[derive(Debug, Default)]
pub(super) struct Facts(Vec<Vec<String>>);

impl Facts {
    /// The first value under `key`. `None` when it is not there or empty.
    pub fn text(&self, key: &str) -> Option<&str> {
        self.all(key).next().and_then(|values| values.first()).map(String::as_str).filter(|v| !v.is_empty())
    }

    pub fn number(&self, key: &str) -> Option<u64> {
        self.text(key)?.parse().ok()
    }

    pub fn all(&self, key: &str) -> impl Iterator<Item = &[String]> {
        self.0.iter().filter_map(move |line| line.split_first().filter(|(k, _)| *k == key).map(|(_, values)| values))
    }

    /// One part for each line with this key: the lines up to the next one, after those that come before the
    /// first, which are about all of them.
    pub fn parts(&self, key: &str) -> Vec<Self> {
        let starts = |line: &Vec<String>| line.first().is_some_and(|k| k == key);
        let mut parts = self.0.chunk_by(|_, next| !starts(next)).peekable();
        let shared = parts.next_if(|part| !part.first().is_some_and(starts)).unwrap_or_default();
        parts.map(|part| Self([shared, part].concat())).collect()
    }

    #[cfg(test)]
    pub fn parse(text: &str) -> Self {
        Self(text.lines().map(|line| line.split('\t').map(|v| v.trim().to_owned()).collect()).collect())
    }
}

/// A finding without its id, which the entry in the list of checks fills in.
pub(super) fn finding(
    severity: Severity,
    subject: impl Into<String>,
    message: impl Into<String>,
    evidence: Vec<String>,
    fix: impl Into<String>,
) -> Finding {
    let fix = Some(fix.into());
    Finding { check: String::new(), severity, subject: subject.into(), message: message.into(), evidence, fix }
}

/// A duration as people say it.
pub(super) fn ago(secs: u64) -> String {
    match secs {
        0..120 => format!("{secs} s"),
        120..7200 => format!("{} min", secs / 60),
        7200..172_800 => format!("{} h", secs / 3600),
        _ => format!("{} days", secs / 86400),
    }
}

/// The first few of a longer list.
pub(super) fn first_few(names: &[String]) -> String {
    const FEW: usize = 5;
    match names.len().checked_sub(FEW) {
        Some(more @ 1..) => format!("{} and {more} more", names[..FEW].join(", ")),
        _ => names.join(", "),
    }
}

/// `1 part`, `2 parts`.
pub(super) fn many(number: u64, word: &str) -> String {
    format!("{number} {word}{}", if number == 1 { "" } else { "s" })
}

#[expect(clippy::cast_precision_loss, reason = "shown with one decimal")]
pub(super) fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    if bytes < 1024 {
        return format!("{bytes} bytes");
    }
    let (mut value, mut unit) = (bytes as f64 / 1024.0, 0);
    while value >= 1023.95 && unit + 1 < UNITS.len() {
        (value, unit) = (value / 1024.0, unit + 1);
    }
    format!("{value:.1} {}", UNITS[unit])
}

/// `part` of `whole` in percent, rounded down.
pub(super) fn percent(part: u64, whole: u64) -> u64 {
    u64::try_from(u128::from(part) * 100 / u128::from(whole.max(1))).unwrap_or(u64::MAX)
}

/// A node to look at in tests of rules, which ask it nothing.
#[cfg(test)]
pub(super) struct Desk {
    cx: CheckCx,
    shared: Shared,
}

#[cfg(test)]
impl Default for Desk {
    fn default() -> Self {
        Self { cx: keephouse_testkit::SimCluster::shape(1, 1).build().check_cx(), shared: Shared::default() }
    }
}

#[cfg(test)]
impl Desk {
    pub fn at(&self) -> At<'_> {
        At { cx: &self.cx, node: &self.cx.topology.nodes[0], shared: &self.shared }
    }
}

#[cfg(test)]
mod tests {
    use keephouse_core::exec::Output;
    use keephouse_core::sql::Rows;
    use keephouse_server::system::FailedLoad;
    use keephouse_testkit::SimCluster;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn a_server_that_still_loads_its_tables_is_not_asked_for_them() {
        let sim = SimCluster::shape(1, 1).build();
        sim.on_sql("SELECT ... FROM system.asynchronous_loader AS l", |_, _| {
            let columns = ["waiting", "failed", "failures"].map(Into::into).into();
            Ok(Rows { columns, rows: vec![vec![json!(12), json!(0), json!([])]] })
        });
        sim.on_sql("SELECT uptime() ... FROM system.databases", |_, _| {
            let columns = ["uptime_secs", "databases"].map(Into::into).into();
            Ok(Rows { columns, rows: vec![vec![json!(130), json!([["system", 1]])]] })
        });
        let cx = sim.check_cx();
        let shared = Shared::default();
        let at = At { cx: &cx, node: &cx.topology.nodes[0], shared: &shared };
        for _ in 0..2 {
            let error = at.tables().await.unwrap_err().to_string();
            assert_eq!(error, "the server started 2 min ago and is still loading its tables: 12 jobs to go");
        }
        // Not even for the right to list them, and the second check used the first one's answer.
        assert_eq!(sim.journal().0.len(), 2);
    }

    #[tokio::test]
    async fn half_an_answer_of_a_script_is_none() {
        for (stdout, truncated, good) in
            [("a\t1\nend\n", false, true), ("a\t1\n", false, false), ("a\t1\nend\n", true, false), ("", false, false)]
        {
            let sim = SimCluster::shape(1, 1).build();
            sim.on_script("look", move |_, _| {
                Ok(Output { status: 0, stdout: stdout.into(), stderr: String::new(), truncated })
            });
            let cx = sim.check_cx();
            let at = At { cx: &cx, node: &cx.topology.nodes[0], shared: &Shared::default() };
            assert_eq!(at.facts("look", "", &[]).await.ok().and_then(|facts| facts.number("a")), good.then_some(1));
        }
    }

    #[test]
    fn a_list_that_was_cut_says_so() {
        let desk = Desk::default();
        let at = desk.at();
        let listed = |all| {
            let mut findings = vec![at.finding(Severity::Critical, "m", vec![], "f")];
            at.note_more(&mut findings, 20, all);
            findings
        };
        assert_eq!((listed(20).len(), listed(31).len()), (1, 2));
        assert_eq!(listed(31)[1].evidence, ["listed: the worst 20 of 31"]);
        assert_eq!(listed(31)[1].severity, Severity::Critical);
        let names = |n: u32| (1..=n).map(|n| n.to_string()).collect::<Vec<_>>();
        assert_eq!([first_few(&names(5)), first_few(&names(7))], ["1, 2, 3, 4, 5", "1, 2, 3, 4, 5 and 2 more"]);
    }

    #[test]
    fn what_a_script_says_first_is_about_every_part() {
        let parts = |text: &str| -> Vec<_> {
            let parts = Facts::parse(text).parts("place");
            parts.iter().map(|part| (part.number("place"), part.number("root"), part.number("x"))).collect()
        };
        assert_eq!(parts("root\t7\nplace\t1\nx\t1\nplace\t2"), [(Some(1), Some(7), Some(1)), (Some(2), Some(7), None)]);
        assert_eq!(parts("place\t1\nplace\t2\nx\t2"), [(Some(1), None, None), (Some(2), None, Some(2))]);
        assert_eq!(parts("root\t7"), []);
    }

    fn tables(databases: &[(&str, u8)], failed: &[&str], sees_all: bool) -> Tables {
        let databases = databases.iter().map(|(name, own)| ((*name).to_owned(), *own)).collect();
        let failure = |job: &&str| FailedLoad { job: (*job).into(), given_up: false, reason: "broken".into() };
        let failures: Vec<_> = failed.iter().map(failure).collect();
        let loading = Loading { waiting: 0, failed: failures.len() as u64, failures };
        Databases { uptime_secs: 1, databases }.tables(&loading, sees_all)
    }

    #[test]
    fn a_healthy_server_is_asked_about_everything() {
        let tables = tables(&[("system", 1), ("app", 1)], &["startup ddl worker"], true);
        assert_eq!(tables, Tables { readable: "1".into(), missing: None, hides_tables: false });
    }

    #[test]
    fn a_database_with_a_table_that_did_not_load_is_left_out_and_named() {
        let databases = [("system", 1), ("it's", 1), ("a-b", 1), ("app", 1), ("pg", 0)];
        let tables = tables(&databases, &["load table `a-b`.t", "startup table app.t"], true);
        assert_eq!(tables.readable, r"database IN ('system', 'it\'s', '')");
        assert!(tables.missing.is_some_and(|m| m.ends_with(": a-b, app")));
        let tables = self::tables(&[("app", 1), ("pg", 0)], &[], true);
        assert_eq!(tables, Tables { readable: "database IN ('app', '')".into(), missing: None, hides_tables: false });
    }

    #[test]
    fn a_user_without_the_right_makes_the_lists_incomplete() {
        assert!(tables(&[("system", 1)], &[], false).missing.is_some_and(|m| m.contains("GRANT SHOW")));
    }

    #[test]
    fn numbers_read_well() {
        assert_eq!(
            [size(0), size(1023), size(1024), size(300 << 30)],
            ["0 bytes", "1023 bytes", "1.0 KiB", "300.0 GiB"]
        );
        assert_eq!(size((1 << 30) - 1), "1.0 GiB");
        assert_eq!(size(u64::MAX), "16384.0 PiB");
        assert_eq!((percent(1, 3), percent(5, 0), percent(u64::MAX, 1)), (33, 500, u64::MAX));
        assert_eq!([ago(119), ago(120), ago(7200), ago(172_800)], ["119 s", "2 min", "2 h", "2 days"]);
    }
}
