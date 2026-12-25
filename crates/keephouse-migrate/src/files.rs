//! Migration files, and the order they run in.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use keephouse_core::{Error, Refusal, Result};
use keephouse_sql::{Lexer, SplitError, Statement, TokenKind, split};
use serde::{Deserialize, Serialize};

use crate::action::{self, Action, Rewrites};
use crate::marks::{self, Mark};

/// A folder of migration files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    /// Goes before the names of its migrations, as in `shop/0001_events`.
    pub scope: Option<String>,
    pub folder: PathBuf,
}

/// All migrations of a project, in the order they run.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Set {
    pub migrations: Vec<Migration>,
}

/// One file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migration {
    /// `0001_events`, or `shop/0001_events` with a scope.
    pub id: String,
    pub scope: Option<String>,
    pub number: u64,
    pub file: PathBuf,
    /// Migrations that have to run first, other than earlier ones of the same folder.
    pub requires: Vec<String>,
    /// What has to happen outside ClickHouse first, such as `cot:shop:m_0002_order_sku`.
    pub waits_for: Vec<String>,
    pub up: Vec<Step>,
    pub down: Vec<Step>,
}

/// One statement of a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    /// Counted from 1.
    pub line: usize,
    /// As it is in the file. It may hold a secret, such as the key of an S3 table, so it is never
    /// written to the ledger, a log or a plan.
    pub sql: String,
    /// Stays the same when only comments or layout change.
    pub fingerprint: String,
    /// What it does, in a few words and without any value from the statement.
    pub title: String,
    pub action: Action,
    /// The most it may write again.
    pub rewrites: Rewrites,
    /// Data is gone afterwards, whatever the `down` part says.
    pub destroys: bool,
    /// The user says that running it twice does no harm.
    pub idempotent: bool,
    /// The user's own query that says whether it took effect.
    pub probe: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Direction {
    Up,
    Down,
}

impl Direction {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Up => "up",
            Self::Down => "down",
        }
    }
}

impl Step {
    /// One statement that does not come from a file.
    ///
    /// # Errors
    /// When it is not one statement that a migration may run.
    pub(crate) fn read(sql: &str, line: usize) -> Result<Self, String> {
        match split(sql).map_err(|e| e.kind.to_string())?.as_slice() {
            [statement] => Self::new(statement, line, false),
            other => Err(format!("this is {} statements", other.len())),
        }
    }

    fn new(statement: &Statement<'_>, line: usize, rebuild: bool) -> Result<Self, String> {
        let meaning = action::read(statement, rebuild)?;
        Ok(Self {
            line,
            sql: statement.text.to_owned(),
            fingerprint: statement.fingerprint(),
            title: action::title(&statement.describe(), rebuild),
            action: meaning.action,
            rewrites: meaning.rewrites,
            destroys: meaning.destroys,
            idempotent: false,
            probe: None,
        })
    }
}

impl Migration {
    #[must_use]
    pub fn steps(&self, direction: Direction) -> &[Step] {
        match direction {
            Direction::Up => &self.up,
            Direction::Down => &self.down,
        }
    }
}

impl Set {
    /// Read every file of every folder.
    ///
    /// # Errors
    /// [`Error::Refused`] with everything that is wrong, each with its file and line.
    pub fn read(sources: &[Source]) -> Result<Self> {
        let mut found = Vec::new();
        let mut problems = Vec::new();
        for (place, source) in sources.iter().enumerate() {
            if let Some(scope) = &source.scope
                && (scope.is_empty() || !scope.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b)))
            {
                return Err(Error::Config(format!("`{scope}` is not a usable name for a folder of migrations")));
            }
            for path in listing(&source.folder, &mut problems)? {
                let text = std::fs::read_to_string(&path)
                    .map_err(|e| Error::Config(format!("cannot read {}: {e}", path.display())))?;
                match parse(source.scope.as_deref(), &path, &text) {
                    Ok(migration) => found.push((place, migration)),
                    Err(more) => problems.extend(more),
                }
            }
        }
        let set = sort(found, &mut problems);
        if problems.is_empty() { Ok(set) } else { Err(Error::Refused(problems)) }
    }

    #[must_use]
    pub fn find(&self, id: &str) -> Option<&Migration> {
        self.migrations.iter().find(|m| m.id == id)
    }

    /// The migrations that have to run before this one, not counting those that are not in the set.
    #[must_use]
    pub fn before(&self, migration: &Migration) -> Vec<&Migration> {
        let earlier = self
            .migrations
            .iter()
            .filter(|m| m.scope == migration.scope && m.number < migration.number)
            .max_by_key(|m| m.number);
        let named = migration.requires.iter().filter_map(|id| self.find(id));
        earlier.into_iter().chain(named).collect()
    }
}

/// Write a new, numbered file and return its path. An existing file is never overwritten.
///
/// # Errors
/// When the name is not usable or the file cannot be written.
pub fn create(folder: &Path, name: &str, contents: &str) -> Result<PathBuf> {
    let name = name.trim().to_ascii_lowercase().replace([' ', '-'], "_");
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(Error::Config(format!("`{name}` is not a usable name: use letters, digits and `_`")));
    }
    let failed =
        |what: &str, path: &Path, e: std::io::Error| Error::Config(format!("cannot {what} {}: {e}", path.display()));
    std::fs::create_dir_all(folder).map_err(|e| failed("create", folder, e))?;
    let last = listing(folder, &mut Vec::new())?.iter().filter_map(|p| numbered(p)).map(|(n, _)| n).max();
    let path = folder.join(format!("{:04}_{name}.sql", last.map_or(1, |n| n + 1)));
    let mut file = std::fs::File::create_new(&path).map_err(|e| failed("write", &path, e))?;
    std::io::Write::write_all(&mut file, contents.as_bytes()).map_err(|e| failed("write", &path, e))?;
    Ok(path)
}

/// The migration files of a folder. Anything that was probably meant to be one is a problem.
fn listing(folder: &Path, problems: &mut Vec<Refusal>) -> Result<Vec<PathBuf>> {
    let failed = |e: std::io::Error| Error::Config(format!("cannot read the folder {}: {e}", folder.display()));
    let mut files = Vec::new();
    for entry in std::fs::read_dir(folder).map_err(failed)? {
        let path = entry.map_err(failed)?.path();
        let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let is_sql = |p: &Path| p.extension().is_some_and(|e| e.eq_ignore_ascii_case("sql"));
        if path.is_dir() {
            let inner = std::fs::read_dir(&path).map_err(failed)?;
            if inner.flatten().any(|e| is_sql(&e.path())) {
                let reason = format!("{} holds .sql files, and folders inside a folder are not read", path.display());
                problems.push(Refusal::new("file-name", reason).with_fix("Move the files up, or name that folder too"));
            }
        } else if is_sql(&path) {
            if numbered(&path).is_some() {
                files.push(path);
            } else {
                let reason = format!("{} is not named like a migration", path.display());
                problems.push(Refusal::new("file-name", reason).with_fix("Name it like 0001_add_events.sql"));
            }
        }
    }
    files.sort();
    Ok(files)
}

fn numbered(path: &Path) -> Option<(u64, &str)> {
    let stem = path.file_name()?.to_str()?.strip_suffix(".sql")?;
    let (number, name) = stem.split_once('_')?;
    let usable = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    (usable && number.bytes().all(|b| b.is_ascii_digit())).then(|| Some((number.parse().ok()?, stem)))?
}

/// A comment outside any statement, and the line it is on.
struct Comment<'a> {
    line: usize,
    offset: usize,
    text: &'a str,
}

fn parse(scope: Option<&str>, path: &Path, text: &str) -> Result<Migration, Vec<Refusal>> {
    let mut problems = Vec::new();
    let refuse = |rule: &str, line: usize, reason: &str| {
        Refusal::new(rule, format!("{}, line {line}: {reason}", path.display()))
    };
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let statements = match split(text) {
        Ok(statements) => statements,
        Err(SplitError { kind, line, column }) => {
            let reason = format!("column {column}: {kind}");
            return Err(vec![refuse("file-syntax", line, &reason)]);
        }
    };
    let line_of = |offset: usize| text[..offset].matches('\n').count() + 1;

    let (mut requires, mut waits_for) = (Vec::new(), Vec::new());
    let (mut up, mut down) = (Vec::new(), Vec::new());
    let mut is_down = false;
    let mut outside = 0;
    for index in 0..=statements.len() {
        let statement = statements.get(index);
        let gap = outside..statement.map_or(text.len(), |s| s.span.start);
        let (mut idempotent, mut probe, mut rebuild) = (false, None, false);
        let mut last_mark = None;
        for comment in comments(text, gap) {
            let line = line_of(comment.offset) + comment.line;
            let mark = match marks::read(comment.text) {
                Ok(None) => continue,
                Ok(Some(mark)) => mark,
                Err(reason) => {
                    problems.push(refuse("file-mark", line, &reason));
                    continue;
                }
            };
            match mark {
                Mark::Requires(names) if index == 0 && !is_down => {
                    for name in names {
                        match dependency(scope, &name) {
                            Ok(Dependency::Migration(id)) => requires.push(id),
                            Ok(Dependency::Outside(token)) => waits_for.push(token),
                            Err(reason) => problems.push(refuse("file-mark", line, &reason)),
                        }
                    }
                }
                Mark::Requires(_) => {
                    problems.push(refuse("file-mark", line, "`-- requires:` has to stand above the first statement"));
                }
                Mark::Down if is_down => problems.push(refuse("file-mark", line, "`-- down` is here twice")),
                Mark::Down => is_down = true,
                Mark::Probe(_) if probe.is_some() => {
                    problems.push(refuse("file-mark", line, "one statement has two probes"));
                }
                Mark::Probe(sql) => (probe, last_mark) = (Some(sql), Some(line)),
                Mark::Idempotent => (idempotent, last_mark) = (true, Some(line)),
                Mark::Rebuild => (rebuild, last_mark) = (true, Some(line)),
            }
        }
        let Some(statement) = statement else {
            if let Some(line) = last_mark {
                problems.push(refuse("file-mark", line, "no statement follows this mark"));
            }
            break;
        };
        outside = statement.span.end;

        let sql = statement.inline_data.as_ref().map_or(statement.text, |rows| &statement.text[..rows.start]);
        for comment in comments(sql, 0..sql.len()) {
            if !matches!(marks::read(comment.text), Ok(None)) {
                let line = statement.line + sql[..comment.offset].matches('\n').count() + comment.line;
                let reason = "this looks like a mark, but it is inside a statement. End the statement above it with \
                              `;`, or begin the comment with another word";
                problems.push(refuse("file-mark", line, reason));
            }
        }
        match Step::new(statement, statement.line, rebuild) {
            Ok(step) => {
                if let Some(reason) = step.action.wrong_mark(idempotent, probe.is_some()) {
                    problems.push(refuse("file-mark", last_mark.unwrap_or(statement.line), reason));
                }
                let step = Step { idempotent, probe, ..step };
                if is_down { down.push(step) } else { up.push(step) }
            }
            Err(reason) => problems.push(refuse("unsafe-statement", statement.line, &reason)),
        }
    }
    for (index, step) in up.iter().enumerate().filter(|(index, step)| !is_empty_table(&up[..*index], step)) {
        for column in action::unsteady_columns(&step.sql) {
            let fixed = up[index + 1..].iter().any(|later| {
                later.action.object() == step.action.object()
                    && action::materialized_column(&later.sql).as_ref() == Some(&column)
            });
            if !fixed {
                let reason = format!(
                    "the default of {column} gives old rows another value at each look, and on each host. Let \
                     `ALTER TABLE ... MATERIALIZE COLUMN {column}` follow in this file, which stores one value for each row"
                );
                problems.push(refuse("unsafe-statement", step.line, &reason));
            }
        }
    }
    if up.is_empty() && problems.is_empty() {
        problems.push(refuse("file-syntax", 1, "there is no statement to run"));
    }
    if !problems.is_empty() {
        return Err(problems);
    }
    let (number, stem) = numbered(path).unwrap_or_default();
    let id = scope.map_or_else(|| stem.to_owned(), |s| format!("{s}/{stem}"));
    let scope = scope.map(str::to_owned);
    Ok(Migration { id, scope, number, file: path.to_owned(), requires, waits_for, up, down })
}

/// The comments in a part of the text. `line` counts from the start of the comment's token.
fn comments(text: &str, part: std::ops::Range<usize>) -> Vec<Comment<'_>> {
    let start = part.start;
    let tokens = Lexer::new(&text[part]).filter(|t| t.kind == TokenKind::Comment);
    tokens
        .flat_map(|token| {
            let offset = start + token.start;
            let whole = &text[offset..start + token.end];
            let block = whole.starts_with("/*");
            // Each line of a block comment may look like a mark.
            whole.lines().enumerate().map(move |(line, row)| {
                let row = row.trim();
                let is_plain = block && row.starts_with("--");
                Comment { line, offset, text: if is_plain { row.trim_start_matches('-') } else { row } }
            })
        })
        .collect()
}

enum Dependency {
    Migration(String),
    Outside(String),
}

fn dependency(scope: Option<&str>, name: &str) -> Result<Dependency, String> {
    if let Some((system, rest)) = name.split_once(':') {
        return match (system, rest.is_empty()) {
            ("rustango" | "cot", false) => Ok(Dependency::Outside(name.to_owned())),
            _ => Err(format!(
                "`{name}` is not known: write the name of a ClickHouse migration, or rustango:<app>:<migration> \
                 or cot:<app>:<migration>"
            )),
        };
    }
    let name = name.strip_suffix(".sql").unwrap_or(name);
    Ok(Dependency::Migration(match scope {
        Some(scope) if !name.contains('/') => format!("{scope}/{name}"),
        _ => name.to_owned(),
    }))
}

/// Put the migrations in order: what is required first, then by folder and number.
fn sort(mut found: Vec<(usize, Migration)>, problems: &mut Vec<Refusal>) -> Set {
    found.sort_by_key(|(place, m)| (*place, m.number));
    let mut seen: BTreeMap<(Option<&str>, u64), &Migration> = BTreeMap::new();
    for (_, m) in &found {
        if let Some(other) = seen.insert((m.scope.as_deref(), m.number), m) {
            let reason = format!("{} and {} have the same number", other.file.display(), m.file.display());
            problems.push(Refusal::new("file-name", reason).with_fix("Give the newer one the next free number"));
        }
    }
    let ids: BTreeSet<String> = found.iter().map(|(_, m)| m.id.clone()).collect();
    let mut set = Set::default();
    let mut placed: BTreeSet<String> = BTreeSet::new();
    while !found.is_empty() {
        let ready = found.iter().position(|(_, m)| {
            let earlier = found.iter().any(|(_, o)| o.scope == m.scope && o.number < m.number);
            !earlier && m.requires.iter().all(|id| placed.contains(id) || !ids.contains(id))
        });
        let Some(ready) = ready else {
            let stuck: Vec<&str> = found.iter().map(|(_, m)| m.id.as_str()).collect();
            let reason = format!("these migrations wait for each other: {}", stuck.join(", "));
            problems.push(Refusal::new("circle", reason).with_fix("Remove one of their `-- requires:` lines"));
            break;
        };
        let (_, migration) = found.remove(ready);
        placed.insert(migration.id.clone());
        set.migrations.push(migration);
    }
    set
}

/// Whether the steps before made the table of this one and put no rows into any table.
fn is_empty_table(before: &[Step], step: &Step) -> bool {
    let made = |earlier: &Step| match &earlier.action {
        Action::Create { name, if_absent: false, .. } => Some(name) == step.action.object(),
        _ => false,
    };
    let quiet = |earlier: &Step| matches!(earlier.action, Action::Create { .. } | Action::Alter { .. });
    before.iter().rposition(made).is_some_and(|at| before[at..].iter().all(quiet))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(files: &[(&str, &str)]) -> Result<Set> {
        let root = tempfile::tempdir().unwrap();
        let mut sources: Vec<Source> = Vec::new();
        for (name, text) in files {
            let path = root.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, text).unwrap();
            let scope = name.split_once('/').map(|(scope, _)| scope.to_owned());
            let folder = path.parent().unwrap().to_owned();
            if !sources.iter().any(|s| s.folder == folder) {
                sources.push(Source { scope, folder });
            }
        }
        Set::read(&sources)
    }

    fn ids(set: &Set) -> Vec<&str> {
        set.migrations.iter().map(|m| m.id.as_str()).collect()
    }

    fn refusals(files: &[(&str, &str)]) -> Vec<(String, String)> {
        let Err(Error::Refused(refusals)) = read(files) else { panic!("not refused") };
        // Without the folder, which has another name each time.
        let short = |r: Refusal| {
            let start = files.iter().filter_map(|(name, _)| r.reason.find(name)).min().unwrap_or(0);
            (r.rule, r.reason[start..].to_owned())
        };
        refusals.into_iter().map(short).collect()
    }

    const T: &str = "CREATE TABLE t (a UInt8) ENGINE = Memory";

    #[test]
    fn a_file_is_read_with_its_marks() {
        let text = "\u{feff}-- Events of the shop.\n-- requires: 0001_a, cot:shop:0002_b\n\nCREATE TABLE t (a UInt8) ENGINE = Memory;\n\n\
                    -- probe: SELECT count() > 0 FROM t\nINSERT INTO t VALUES (1), (2);\n-- idempotent: the table is a set\nINSERT INTO t FORMAT CSV\n3\n\n-- down\nDROP TABLE t;\n";
        let set = read(&[("shop/0001_a.sql", T), ("shop/0002_b.sql", text)]).unwrap();
        assert_eq!(ids(&set), ["shop/0001_a", "shop/0002_b"]);
        let b = &set.migrations[1];
        assert_eq!(
            (b.requires.clone(), b.waits_for.clone()),
            (vec!["shop/0001_a".into()], vec!["cot:shop:0002_b".into()])
        );
        assert_eq!(b.up.iter().map(|s| s.line).collect::<Vec<_>>(), [4, 7, 9]);
        assert_eq!(b.up[1].probe.as_deref(), Some("SELECT count() > 0 FROM t"));
        assert!(b.up[2].idempotent && !b.up[1].idempotent);
        assert_eq!((b.down.len(), b.down[0].title.as_str()), (1, "drop table t"));
    }

    #[test]
    fn a_fingerprint_ignores_comments_and_layout() {
        let print = |text: &str| read(&[("0001_a.sql", text)]).unwrap().migrations[0].up[0].fingerprint.clone();
        let first = print("CREATE TABLE t (a UInt8) ENGINE = Memory");
        assert_eq!(first, print("-- requires: cot:a:b\n/* x */ CREATE  TABLE t\n(a UInt8) -- y\nENGINE = Memory;"));
        assert_ne!(first, print("CREATE TABLE t (a UInt16) ENGINE = Memory"));
    }

    #[test]
    fn migrations_run_after_what_they_require() {
        let after = |name: &str| format!("-- requires: {name}\n{T}");
        let set = read(&[
            ("a/0002_x.sql", &after("b/0001_y")),
            ("a/0010_x.sql", T),
            ("a/0001_x.sql", T),
            ("b/0001_y.sql", &after("a/0001_x")),
            ("b/0002_y.sql", &after("a/0010_x.sql")),
        ])
        .unwrap();
        assert_eq!(ids(&set), ["a/0001_x", "b/0001_y", "a/0002_x", "a/0010_x", "b/0002_y"]);
        let circle = refusals(&[("a/0001_x.sql", &after("b/0001_y")), ("b/0001_y.sql", &after("a/0001_x"))]);
        assert_eq!(circle[0], ("circle".into(), "these migrations wait for each other: a/0001_x, b/0001_y".into()));
    }

    #[test]
    fn everything_wrong_is_reported_with_its_line() {
        let text = "-- depends_on: 0001_a\nCREATE TABLE t ON CLUSTER c (a UInt8) ENGINE = Memory;\nSET x = 1;\n-- requires: 0001_a\n\
                    -- probe: SELECT 1\nDROP TABLE t;\nALTER TABLE t\n  -- down\n  ADD COLUMN b UInt8;\n-- idempotent\n";
        let found = refusals(&[("0002_b.sql", text), ("notes.sql", T), ("0002_c.sql", T), ("more/x/0001_a.sql", T)]);
        for (rule, reason) in [
            ("file-mark", "0002_b.sql, line 1: write `-- requires: name`"),
            ("unsafe-statement", "0002_b.sql, line 2: leave out ON CLUSTER"),
            ("unsafe-statement", "0002_b.sql, line 3: each statement has a session"),
            ("file-mark", "0002_b.sql, line 4: `-- requires:` has to stand"),
            ("file-mark", "0002_b.sql, line 5: keephouse can see for itself"),
            ("file-mark", "0002_b.sql, line 8: this looks like a mark, but it is inside"),
            ("file-mark", "0002_b.sql, line 10: no statement follows"),
            ("file-name", "notes.sql is not named like a migration"),
        ] {
            assert!(found.iter().any(|(r, text)| r == rule && text.starts_with(reason)), "{reason}: {found:#?}");
        }
        assert!(refusals(&[("0002_b.sql", T), ("0002_c.sql", T)])[0].1.contains("have the same number"));
        assert!(refusals(&[("0001_b.sql", "SELECT 'x")])[0].1.starts_with("0001_b.sql, line 1: column 8"));
        assert_eq!(
            refusals(&[("0001_b.sql", "-- down\nDROP TABLE t")])[0].1,
            "0001_b.sql, line 1: there is no statement to run"
        );
    }

    #[test]
    fn a_default_that_changes_needs_values_that_do_not() {
        let add = "ALTER TABLE t ADD COLUMN u UUID DEFAULT generateUUIDv4();";
        let refused = |text: &str| refusals(&[("0001_a.sql", text)])[0].1.clone();
        assert!(
            refused(&format!("DROP TABLE x;\n{add}"))
                .starts_with("0001_a.sql, line 2: the default of u gives old rows")
        );
        assert!(refused(&format!("{add}\nALTER TABLE other MATERIALIZE COLUMN u")).contains("the default of u"));
        assert!(refused(&format!("ALTER TABLE t MATERIALIZE COLUMN u;\n{add}")).contains("the default of u"));
        read(&[("0001_a.sql", &format!("{add}\nALTER TABLE t MATERIALIZE COLUMN u"))]).unwrap();
        // A table that this file made has no old rows, until something writes some.
        read(&[("0001_a.sql", &format!("{T};\nALTER TABLE t ADD COLUMN n UInt8;\n{add}"))]).unwrap();
        let written = format!("{T};\nINSERT INTO t VALUES (1);\n{add}");
        assert!(refused(&written).contains("the default of u"));
        assert!(refused(&format!("CREATE TABLE IF NOT EXISTS t (a UInt8) ENGINE = Memory;\n{add}")).contains("of u"));
    }

    #[test]
    fn a_down_part_that_is_not_marked_right_never_runs() {
        for mark in ["-- down ----", "-- ---- down ----", "-- down (drops everything)", "-- down.", "-- === down ==="] {
            let found = refusals(&[("0001_a.sql", &format!("{T};\n{mark}\nDROP TABLE t;"))]);
            assert_eq!(found[0].0, "file-mark", "{mark}: {found:?}");
        }
    }

    #[test]
    fn a_folder_inside_the_folder_is_not_overlooked() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("old")).unwrap();
        std::fs::write(root.path().join("old/0001_a.sql"), T).unwrap();
        let read = Set::read(&[Source { scope: None, folder: root.path().into() }]);
        assert!(matches!(read, Err(Error::Refused(r)) if r[0].rule == "file-name"));
    }

    #[test]
    fn a_new_file_gets_the_next_number() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("migrations");
        let name = |path: PathBuf| path.file_name().unwrap().to_str().unwrap().to_owned();
        assert_eq!(name(create(&folder, "Add events", T).unwrap()), "0001_add_events.sql");
        std::fs::write(folder.join("0041_x.sql"), T).unwrap();
        assert_eq!(name(create(&folder, "y", T).unwrap()), "0042_y.sql");
        assert!(create(&folder, "../y", T).is_err());
    }
}
