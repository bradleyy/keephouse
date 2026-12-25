//! Brings the schema of one node up to that of another.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::time::Duration;

use keephouse_core::sql::{Query, Sql};
use keephouse_core::{Error, Node, Refusal, Result};
use secrecy::{ExposeSecret as _, SecretString};
use serde::{Deserialize, Serialize};
use tokio::try_join;

use crate::definition;
use crate::inventory::{Inventory, Key, Kind, Object, Secrets, dropped_tables, with_secrets};
use crate::ours::Ours;
use crate::plan::{Left, Plan, SET_ASIDE, Step, write_left};

/// Creating a replicated table waits for Keeper, and a Replicated database for all of its tables.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(180);

/// A node that needs longer than this to answer `SELECT 1` is taken to be gone.
pub(crate) const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

/// What [`copy`] or [`copy_only`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub source: String,
    pub target: String,
    /// The statements that ran, secrets hidden.
    pub applied: Vec<String>,
    /// Empty when the target now has everything the source has, and nothing more that acts by itself
    /// or lets somebody in, such as a user, a right or a materialized view.
    pub left: Vec<Left>,
    /// What only the target has, and what does nothing by itself, such as a table.
    pub extra: Vec<Left>,
    /// Tables whose rows are on the source only: their engine does not replicate, and only the
    /// definition was copied.
    pub rows_not_copied: Vec<Key>,
    /// What both nodes have, with a password or another hidden value that nobody could compare. The
    /// one on the target may be another one.
    pub not_compared: Vec<Key>,
}

/// Bring the schema of `target` up to that of `source`, a replica of the same shard.
///
/// Both are read again after every pass, and that comparison decides what is left, not the replies
/// to the statements. It ends when nothing is left to do or a pass changed nothing, so it can be
/// run again at any time.
///
/// # Errors
/// When a node cannot be read, or when [`Plan::new`] refuses. After the first statement this is
/// [`Error::Halted`], which says how far it came. A statement that fails is not an error: it is in
/// [`Report::left`].
pub async fn copy(sql: &dyn Sql, source: &Node, target: &Node, secrets: Secrets) -> Result<Report> {
    run(sql, source, target, secrets, None).await
}

/// [`copy`], but only `chosen` objects, as [`Plan::only`] understands them. The report is about these
/// alone.
///
/// # Errors
/// As for [`copy`].
pub async fn copy_only(
    sql: &dyn Sql,
    source: &Node,
    target: &Node,
    secrets: Secrets,
    chosen: &BTreeSet<Key>,
) -> Result<Report> {
    run(sql, source, target, secrets, Some(chosen)).await
}

async fn run(
    sql: &dyn Sql,
    source: &Node,
    target: &Node,
    secrets: Secrets,
    chosen: Option<&BTreeSet<Key>>,
) -> Result<Report> {
    let sql: &dyn Sql = &Ours(sql);
    let mut report = Report {
        source: source.name.clone(),
        target: target.name.clone(),
        applied: Vec::new(),
        left: Vec::new(),
        extra: Vec::new(),
        rows_not_copied: Vec::new(),
        not_compared: Vec::new(),
    };
    let mut tried: HashSet<(Vec<String>, BTreeSet<Key>)> = HashSet::new();
    let mut failures: HashMap<Key, Failure> = HashMap::new();
    loop {
        let read = try_join!(Inventory::read(sql, source, secrets), Inventory::read(sql, target, secrets));
        let (from, to) = read.map_err(|error| halted(&report, None, error))?;
        let plan = Plan::make(&from, &to, secrets, chosen).map_err(|error| halted(&report, None, error))?;
        let statements: Vec<String> = plan.steps.iter().flat_map(|step| step.statements.clone()).collect();
        if statements.is_empty() || !tried.insert((statements, plan.awaited.clone())) {
            let is_taken =
                |failure: &Failure| [TABLE_ALREADY_EXISTS, REPLICA_ALREADY_EXISTS].map(Some).contains(&failure.code);
            let dropped = if failures.values().any(is_taken) {
                dropped_tables(sql, target).await.map_err(|error| halted(&report, None, error))?
            } else {
                Vec::new()
            };
            let is_dropped = |step: &Step| {
                let id = from.get(&step.key).and_then(|object| object.uuid.as_ref());
                let name = match step.key.kind {
                    Kind::Database => (Some(&step.key.name), None),
                    _ => (step.key.database.as_ref(), Some(&step.key.name)),
                };
                dropped.iter().any(|(uuid, key)| {
                    (id.is_some() && uuid.as_ref() == id)
                        || (key.database.as_ref() == name.0 && name.1.is_none_or(|name| *name == key.name))
                })
            };
            let chosen = || from.objects.iter().filter(|object| plan.wants(&object.key));
            let alone = |o: &&Object| o.keeps_rows_to_itself() && o.table.as_ref().is_some_and(|t| t.rows != Some(0));
            report.rows_not_copied = chosen().filter(alone).map(|o| o.key.clone()).collect();
            let is_unknown = |o: &&Object| {
                let there = to.get(&o.key);
                o.hides_secret && there.is_some_and(|there| o.digest.is_none() || there.digest.is_none())
            };
            report.not_compared = chosen().filter(is_unknown).map(|o| o.key.clone()).collect();
            report.left = plan.left;
            report.left.extend(
                plan.steps
                    .iter()
                    .map(|step| left_over(step, failures.remove(&step.key), &plan.awaited, &to, is_dropped(step))),
            );
            let mut seen = HashSet::new();
            report.left.retain(|left| seen.insert(left.key.clone()));
            report.extra = plan.extra;
            return Ok(report);
        }
        failures.clear();
        let gates = closed_gates(sql, target).await.map_err(|error| halted(&report, None, error))?;
        let runner = Runner { sql, source, target, gates };
        for step in plan.steps {
            // A role may have the name of the user that could not be created, and would get this.
            let who = step.grantee.as_ref().filter(|who| failures.contains_key(who) && !to.grantees.contains(who));
            let done = match who {
                Some(who) => {
                    let first = step.statements.first().map_or("", String::as_str);
                    Err(Failure::unsent(first, format!("{who} could not be created, so it was not sent")))
                }
                None => runner.run(&step, &mut report.applied).await,
            };
            let Err(failure) = done else { continue };
            // Without a reply from the server, find out whether there still is one. Every later
            // statement would wait for its whole timeout.
            if failure.code.is_none() {
                for node in [target, source] {
                    let ping = Query::new("SELECT 1").with_timeout(ANSWER_TIMEOUT);
                    sql.query(node, &ping).await.map_err(|error| halted(&report, Some(&failure), error))?;
                }
            }
            // Later steps for the same object fail because the first one did.
            failures.entry(step.key).or_insert(failure);
        }
    }
}

/// `error`, with what an operator needs to know about the statements before it. `last` is one that
/// got no answer.
fn halted(report: &Report, last: Option<&Failure>, error: Error) -> Error {
    if report.applied.is_empty() && last.is_none() {
        return error;
    }
    let refusals = match error {
        Error::Refused(refusals) => refusals,
        error => {
            let mut reason = format!("{error}. {} statements had run on {}", report.applied.len(), report.target);
            if let Some(done) = report.applied.last() {
                reason.push_str(&format!(", the last one was `{}`", start(done)));
            }
            if let Some(last) = last.filter(|last| last.may_have_run) {
                reason.push_str(&format!(". `{}` may have run or not", start(&last.statement)));
            }
            let fix = "Run the same command again once both nodes answer. It goes on from what is there then";
            vec![Refusal::new("node-silent", reason).with_fix(fix)]
        }
    };
    Error::Halted { next: format!("the next step of the schema of {}", report.target), refusals }
}

const TABLE_ALREADY_EXISTS: i32 = 57;
const REPLICA_ALREADY_EXISTS: i32 = 253;

/// What the server says about a setting that may not be changed.
const NOT_ADJUSTABLE: [i32; 2] = [164, 452];

/// Why a step is still to do after a pass that tried it. `is_dropped` when the target still keeps a
/// table that somebody dropped and that is in the way.
pub(crate) fn left_over(
    step: &Step,
    failure: Option<Failure>,
    awaited: &BTreeSet<Key>,
    target: &Inventory,
    is_dropped: bool,
) -> Left {
    let Some(failure) = failure else {
        let mut reason = "its statements ran without an error, and the nodes still differ".to_owned();
        let mine = awaited
            .iter()
            .filter(|key| step.key.kind == Kind::Database && key.database.as_ref() == Some(&step.key.name));
        let mine: Vec<String> = mine.map(ToString::to_string).collect();
        if !mine.is_empty() {
            reason.push_str(&format!(" in {}", mine.join(", ")));
        }
        return Left { key: step.key.clone(), reason, fix: Some(format!("Look at the server log of {}", target.node)) };
    };
    let name = target.replica.as_deref().unwrap_or_default();
    let fix = match failure.code {
        Some(TABLE_ALREADY_EXISTS | REPLICA_ALREADY_EXISTS) if is_dropped => Some(format!(
            "It was dropped on {} without SYNC, and ClickHouse keeps it for 8 minutes. Wait and run this command again",
            target.node
        )),
        Some(REPLICA_ALREADY_EXISTS) => {
            let what = if step.key.kind == Kind::Database { "DATABASE REPLICA" } else { "REPLICA" };
            Some(format!(
                "Keeper still knows a replica {name} of it. If that was a machine that is gone for good, run SYSTEM \
                 DROP {what} for it on a healthy replica, and then this command again"
            ))
        }
        Some(TABLE_ALREADY_EXISTS) if step.key.name.ends_with(SET_ASIDE) => {
            Some("Run this command again when the queries that use it have ended".to_owned())
        }
        Some(TABLE_ALREADY_EXISTS) => Some(format!(
            "Something else on {} has its name or its UUID. Look in system.tables and system.detached_tables there",
            target.node
        )),
        _ => failure.fix,
    };
    Left { key: step.key.clone(), reason: format!("`{}` failed: {}", start(&failure.statement), failure.message), fix }
}

/// Enough of a statement to recognise it. The plan has all of it.
fn start(statement: &str) -> String {
    const LONGEST: usize = 80;
    match statement.char_indices().nth(LONGEST) {
        Some((end, _)) => format!("{}…", &statement[..end]),
        None => statement.to_owned(),
    }
}

pub(crate) struct Failure {
    /// Secrets hidden.
    statement: String,
    code: Option<i32>,
    message: String,
    fix: Option<String>,
    /// Nobody knows whether the server ran it.
    may_have_run: bool,
}

impl Failure {
    fn unsent(statement: &str, message: impl Into<String>) -> Self {
        Self { statement: statement.into(), code: None, message: message.into(), fix: None, may_have_run: false }
    }

    fn of(statement: &str, error: Error) -> Self {
        let (code, message, may_have_run) = match error {
            Error::Sql { code, message, .. } => (code, message, code.is_none()),
            Error::NotSent { message, .. } => (None, message, false),
            Error::Refused(_) => (None, error.to_string(), false),
            error => (None, error.to_string(), true),
        };
        Self { code, may_have_run, ..Self::unsent(statement, message) }
    }
}

/// Settings that are off, let the server accept a feature it warns about, and may be changed.
async fn closed_gates(sql: &dyn Sql, node: &Node) -> Result<HashSet<String>> {
    #[derive(Deserialize)]
    struct Setting {
        name: String,
    }
    let query = Query::new(
        "SELECT name FROM system.settings
        WHERE type = 'Bool' AND value = '0' AND (startsWith(name, 'allow_') OR startsWith(name, 'enable_'))
            AND NOT readonly AND ifNull(max, '1') != '0'
            AND NOT (toString(tier) IN ('Experimental', 'PrivatePreview') AND (
                SELECT any(value) FROM system.server_settings WHERE name = 'allow_feature_tier') != '0')",
    );
    Ok(sql.query(node, &query).await?.decode::<Setting>()?.into_iter().map(|setting| setting.name).collect())
}

struct Runner<'a> {
    sql: &'a dyn Sql,
    source: &'a Node,
    target: &'a Node,
    gates: HashSet<String>,
}

impl Runner<'_> {
    async fn run(&self, step: &Step, applied: &mut Vec<String>) -> Result<(), Failure> {
        let full: Vec<SecretString> = if step.sends_secret {
            let first = step.statements.first().map_or("", String::as_str);
            let text = with_secrets(self.sql, self.source, &step.key).await;
            let text = text.map_err(|error| Failure::unsent(first, error.to_string()))?;
            step.how.statements(&step.key, text.expose_secret()).into_iter().map(SecretString::from).collect()
        } else {
            step.statements.iter().cloned().map(SecretString::from).collect()
        };
        for (i, (text, shown)) in full.iter().zip(&step.statements).enumerate() {
            // It would replace a password with the word that stands for it.
            if definition::hides_secret(text.expose_secret()) {
                return Err(Failure::unsent(shown, "the source did not show a secret in it, so it was not sent"));
            }
            if let Some(old) = step.how.dropped(&step.key).filter(|_| i + 1 == full.len()) {
                self.check_sent(&old, shown).await?;
            }
            self.execute(text.expose_secret(), shown).await.map_err(|error| {
                let failure = Failure::of(shown, error);
                let is_cut = text.expose_secret() != shown && failure.code.is_some();
                let fix = is_cut.then(|| format!("The server log of {} has the whole message", self.target.name));
                Failure { fix, ..failure }
            })?;
            applied.push(shown.clone());
        }
        Ok(())
    }

    /// Whether a Distributed table has passed on all of its rows. Flushing it succeeds also when it
    /// has files that are damaged.
    async fn check_sent(&self, table: &Key, drop: &str) -> Result<(), Failure> {
        #[derive(Deserialize)]
        struct Unsent {
            files: u64,
            damaged_bytes: u64,
        }
        // 26.3 counts damaged files anew after an ATTACH, and then it knows only their size.
        let query = Query::new(
            "SELECT toUInt64(sum(data_files)) AS files,
                toUInt64(sum(broken_data_files) + sum(broken_data_compressed_bytes)) AS damaged_bytes
            FROM system.distribution_queue WHERE database = {database:String} AND table = {table:String}",
        )
        .param("database", table.database.as_deref().unwrap_or_default())
        .param("table", &table.name);
        let answer = self.sql.query(self.target, &query).await.and_then(|rows| rows.decode::<Unsent>());
        let message = match answer.as_ref().map(|rows| rows.first()) {
            Ok(Some(Unsent { files: 0, damaged_bytes: 0 })) => return Ok(()),
            Ok(Some(Unsent { files: 0, .. })) => "the old table has damaged files with rows it never sent".to_owned(),
            Ok(Some(Unsent { files, .. })) => format!("the old table still has {files} files with rows to send"),
            Ok(None) => "it is not known whether the old table has sent its rows".to_owned(),
            Err(error) => format!("it is not known whether the old table has sent its rows: {error}"),
        };
        let fix = format!(
            "Look at last_exception and data_path for {} in system.distribution_queue on {}. When its files are sent or \
             no longer needed, run this command again",
            table.table(),
            self.target.name
        );
        Err(Failure { fix: Some(fix), ..Failure::unsent(drop, message) })
    }

    async fn execute(&self, text: &str, shown: &str) -> Result<()> {
        // These change what a definition means, or stop a view from being made before its source.
        let mut query = Query::new(text)
            .with_timeout(STATEMENT_TIMEOUT)
            .setting("flatten_nested", 0)
            .setting("data_type_default_nullable", 0)
            .setting("allow_materialized_view_with_bad_select", 1);
        if text != shown {
            query = query.secret();
        }
        let mut before = None;
        loop {
            let Err(error) = self.sql.execute(self.target, &query).await else { return Ok(()) };
            let Error::Sql { code: Some(code), message, .. } = &error else { return Err(error) };
            // This is about the settings that were opened below, and the error before it about the object.
            if NOT_ADJUSTABLE.contains(code)
                && let Some(before) = before
            {
                return Err(before);
            }
            // The object exists on the source, so somebody has decided to allow this feature.
            let open: Vec<&String> = if query.secret {
                // Nobody sees which setting this error asks for.
                self.gates.iter().filter(|name| name.starts_with("allow_")).collect()
            } else {
                gate(message, &self.gates).into_iter().collect()
            };
            let settings = query.settings.len();
            query.settings.extend(open.into_iter().map(|name| (name.clone(), "1".to_owned())));
            if query.settings.len() == settings {
                return Err(error);
            }
            before = Some(error);
        }
    }
}

/// The setting an error message asks for.
fn gate<'a>(message: &str, closed: &'a HashSet<String>) -> Option<&'a String> {
    message.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).find_map(|word| closed.get(word))
}

impl Report {
    /// The target has everything the source has, or all that was chosen of it, and nothing else that
    /// acts by itself or gives somebody a right. It may have more tables: see [`extra`](Self::extra).
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.left.is_empty()
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Ran {} statements on {}.", self.applied.len(), self.target)?;
        if self.is_complete() {
            writeln!(f, "Nothing is left to copy from {}.", self.source)?;
        }
        write_left(f, "Left", &self.left)?;
        write_left(f, "Extra", &self.extra)?;
        for key in &self.rows_not_copied {
            writeln!(f, "Rows not copied: {key} does not replicate, so {} alone has its rows", self.source)?;
        }
        for key in &self.not_compared {
            writeln!(f, "Not compared: the password or other hidden value of {key}, which may differ")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inventory::fixtures::{machine, node, table};

    /// Keeps what it is told to run, and wants `allow_x` for it.
    #[derive(Default)]
    struct Strict(std::sync::Mutex<Vec<Query>>);

    #[async_trait::async_trait]
    impl Sql for Strict {
        async fn query(&self, _: &Node, query: &Query) -> Result<keephouse_core::sql::Rows> {
            panic!("{}", query.sql)
        }

        async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
            self.0.lock().unwrap().push(query.clone());
            if query.settings.contains_key("allow_x") {
                return Ok(());
            }
            let message = if query.secret { "BAD" } else { "enable allow_x first" };
            Err(Error::Sql { node: node.name.clone(), code: Some(36), message: message.into() })
        }
    }

    #[tokio::test]
    async fn a_statement_with_a_secret_is_sent_as_one_and_still_gets_its_settings() {
        let node = machine();
        let shown = "CREATE NAMED COLLECTION nc AS a = '[HIDDEN]'";
        for (text, secret, opened) in [
            (shown.replace("[HIDDEN]", "hunter2"), true, vec!["allow_x", "allow_y"]),
            (shown.to_owned(), false, vec!["allow_x"]),
        ] {
            let sql = Strict::default();
            let gates = ["allow_x", "allow_y", "enable_z"].map(String::from).into();
            let runner = Runner { sql: &sql, source: &node, target: &node, gates };
            runner.execute(&text, shown).await.unwrap();
            let sent = sql.0.lock().unwrap();
            assert!(sent.len() == 2 && sent.iter().all(|query| query.secret == secret), "{sent:?}");
            let gates = ["allow_x", "allow_y", "enable_z"].into_iter();
            assert_eq!(gates.filter(|gate| sent[1].settings.contains_key(*gate)).collect::<Vec<_>>(), opened);
        }
        // Without the setting, the reason is where only the operator can see it.
        let runner = Runner { sql: &Strict::default(), source: &node, target: &node, gates: HashSet::new() };
        assert!(runner.execute("CREATE USER a IDENTIFIED BY 'hunter2'", shown).await.is_err());
    }

    /// The settings that are opened for a statement with a secret are guesses. When one of them may not be
    /// changed, that is not why the object cannot be created.
    #[tokio::test]
    async fn a_setting_that_may_not_be_changed_does_not_hide_the_first_error() {
        /// Wants a setting, and lets nobody change the ones that are offered.
        struct Fixed(i32);

        #[async_trait::async_trait]
        impl Sql for Fixed {
            async fn query(&self, _: &Node, query: &Query) -> Result<keephouse_core::sql::Rows> {
                panic!("{}", query.sql)
            }

            async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
                let code = if query.settings.contains_key("allow_x") { self.0 } else { 455 };
                Err(Error::Sql { node: node.name.clone(), code: Some(code), message: "allow_x".into() })
            }
        }

        let node = machine();
        for (then, reported) in [(452, 455), (164, 455), (60, 60)] {
            for text in ["CREATE USER a IDENTIFIED BY 'hunter2'", "CREATE USER a"] {
                let gates = HashSet::from(["allow_x".to_owned()]);
                let runner = Runner { sql: &Fixed(then), source: &node, target: &node, gates };
                let error = runner.execute(text, "CREATE USER a").await.unwrap_err();
                assert!(matches!(error, Error::Sql { code: Some(code), .. } if code == reported), "{error:?}");
            }
        }
    }

    /// A statement that never got there did not run, and the operator need not look.
    #[test]
    fn only_a_statement_that_was_sent_may_have_run() {
        let node = || "ch1".to_owned();
        let report = Report {
            source: "a".into(),
            target: "b".into(),
            applied: vec![],
            left: vec![],
            extra: vec![],
            rows_not_copied: vec![],
            not_compared: vec![],
        };
        for (error, may_have_run) in [
            (Error::Sql { node: node(), code: None, message: "the connection broke".into() }, true),
            (Error::Timeout { what: "x".into(), after: Duration::from_secs(1) }, true),
            (Error::Sql { node: node(), code: Some(36), message: "no".into() }, false),
            (Error::NotSent { node: node(), message: "cannot connect".into() }, false),
        ] {
            let failure = Failure::of("CREATE TABLE t", error);
            let gone = Error::NotSent { node: node(), message: "cannot connect".into() };
            let Error::Halted { refusals, .. } = halted(&report, Some(&failure), gone) else { panic!() };
            assert_eq!(
                refusals[0].reason.contains("`CREATE TABLE t` may have run or not"),
                may_have_run,
                "{refusals:?}"
            );
        }
    }

    /// Answers one query about unsent rows, and keeps what it is told to run.
    struct Queue(std::sync::Mutex<Vec<String>>, Vec<Vec<serde_json::Value>>);

    #[async_trait::async_trait]
    impl Sql for Queue {
        async fn query(&self, _: &Node, query: &Query) -> Result<keephouse_core::sql::Rows> {
            assert!(query.sql.contains("system.distribution_queue"), "{}", query.sql);
            let columns = vec!["files".into(), "damaged_bytes".into()];
            Ok(keephouse_core::sql::Rows { columns, rows: self.1.clone() })
        }

        async fn execute(&self, _: &Node, query: &Query) -> Result<()> {
            self.0.lock().unwrap().push(query.sql.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn an_old_table_is_dropped_only_when_its_rows_are_sent() {
        let old = table("t.keephouse", "(`a` UInt8) ENGINE = Distributed(main, db, x)", None);
        let plan = Plan::new(&node("a", vec![]), &node("b", vec![old]), Secrets::Avoid).unwrap();
        for (files, damaged, why) in
            [(0, 0, None), (3, 0, Some("still has 3 files with rows to send")), (0, 77, Some("damaged files"))]
        {
            let (sql, node) = (Queue(Default::default(), vec![vec![files.into(), damaged.into()]]), machine());
            let runner = Runner { sql: &sql, source: &node, target: &node, gates: HashSet::new() };
            let result = runner.run(&plan.steps[0], &mut Vec::new()).await;
            let dropped = sql.0.lock().unwrap().iter().any(|statement| statement.starts_with("DROP"));
            assert_eq!(dropped, why.is_none());
            assert_eq!(result.is_ok(), why.is_none());
            if let Err(failure) = result {
                assert!(failure.message.contains(why.unwrap()), "{}", failure.message);
                assert!(failure.fix.unwrap().contains("system.distribution_queue"));
            }
        }
    }

    #[test]
    fn only_a_table_that_was_dropped_is_worth_waiting_for() {
        let source = node("a", vec![table("t", "(`a` UInt8) ENGINE = Null", None)]);
        let target = node("b", vec![]);
        let plan = Plan::new(&source, &target, Secrets::Avoid).unwrap();
        let fix = |code, is_dropped| {
            let failure = Failure { code: Some(code), ..Failure::unsent("CREATE", "no") };
            left_over(&plan.steps[0], Some(failure), &plan.awaited, &target, is_dropped).fix.unwrap()
        };
        for code in [TABLE_ALREADY_EXISTS, REPLICA_ALREADY_EXISTS] {
            assert!(fix(code, true).contains("without SYNC") && fix(code, true).contains("8 minutes"));
            assert!(!fix(code, false).contains("8 minutes"));
        }
    }

    #[test]
    fn only_a_setting_that_is_off_is_turned_on() {
        let closed = HashSet::from(["allow_suspicious_codecs".to_owned()]);
        let ask = |message| gate(message, &closed);
        assert_eq!(
            ask("(Note: you can enable setting 'allow_suspicious_codecs' to skip this check)").map(String::as_str),
            Some("allow_suspicious_codecs")
        );
        assert_eq!(ask("merge tree setting `allow_nullable_key` is disabled"), None);
    }
}
