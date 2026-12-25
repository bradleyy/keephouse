//! Which replicated tables a statement reads. A replica that lags would give it too few rows, and
//! nothing would say so.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_sql::{Kind, Object, Tokens, split};

use crate::action::{Action, Name, Reach};
use crate::cluster::{Look, Sight};

/// `database.table`
type Table = (String, String);

/// What a statement may read: every table whose name is in its text, also when the word stands for a
/// column there. One too many costs a wait, but one too few loses rows.
#[derive(Debug, Default)]
pub(crate) struct Sources {
    /// All names and strings in the text, cut at their dots.
    words: BTreeSet<String>,
    /// It may also read tables that the text does not name.
    any: bool,
    /// A materialized view without a target has its rows in a table that the server names.
    inner: bool,
    /// Other hosts are asked too.
    elsewhere: bool,
}

/// How functions and engines begin that may read a table which the text does not name.
const UNNAMED: [&str; 7] = ["cluster", "eval", "merge", "prometheus", "remote", "timeseries", "traceview"];

/// How table functions begin that read none, except through a query or name in their arguments. Any other after
/// FROM or JOIN may, also those that a later version adds.
const NAMED: &str = "arrowflight azure bigquery cosn deltalake dict elasticsearch executable file format fuzz gcs \
    generat hdfs hive hudi iceberg input jdbc loop mongodb mssql mysql null numbers obfuscate odbc oracle oss paimon \
    postgresql primes redis s3 sqlite sqlstandardvalues url values view ytsaurus zeros";

/// Without a word like these a statement reads nothing.
fn can_read(word: &str) -> bool {
    let word = word.to_ascii_lowercase();
    // `notIn` and `inIgnoreSet` are functions.
    ["select", "from", "in", "ignoreset"].iter().any(|end| word.ends_with(end))
        || ["dict", "joinget"].iter().any(|start| word.starts_with(start))
}

fn parts(name: &str) -> impl Iterator<Item = String> {
    name.split('.').map(str::to_owned)
}

impl Sources {
    /// Empty when the statement reads no table on the server that is told.
    pub fn of(sql: &str, action: &Action) -> Self {
        // `MOVE PARTITION 1 TO TABLE u` takes what is there.
        let moved = match action {
            Action::Insert { .. } | Action::Mutate { .. } | Action::Run { reach: Reach::Table, .. } => None,
            Action::Run { table, reach: Reach::Parts, harmless: false, .. } => table.as_ref(),
            _ => return Self::default(),
        };
        let mut found = Self::all(sql);
        // There are always words, except in a text that could not be split.
        if !found.words.is_empty() && !found.words.iter().any(|word| can_read(word)) {
            found = Self::default();
        }
        if let Some(table) = moved {
            found.words.extend(table.database.iter().chain([&table.name]).flat_map(|name| parts(name)));
        }
        found
    }

    fn all(sql: &str) -> Self {
        let mut found = Self::default();
        let statements = split(sql).unwrap_or_default();
        let Some(statement) = statements.first() else { return Self { any: true, elsewhere: true, ..found } };
        let rows = statement.inline_data.as_ref().map_or(statement.text.len(), |rows| rows.start);
        let mut words = Vec::new();
        found.read(&statement.text[..rows], &mut words);
        let description = statement.describe();
        // What it writes to is there once more if it is read too.
        for part in description.targets.iter().flat_map(|target| parts(&target.name)) {
            if let Some(at) = words.iter().position(|word| *word == part) {
                words.swap_remove(at);
            }
        }
        found.words = words.into_iter().collect();
        found.inner = description.kind == Kind::Create(Object::MaterializedView) && description.to.is_none();
        // With parallel replicas, each replica counts only the parts that it has.
        let is_shared = ["parallel_replicas", "parallel_reading_from_replicas"].iter().any(|name| sql.contains(name));
        found.elsewhere |= found.any || is_shared;
        found
    }

    fn read(&mut self, sql: &str, words: &mut Vec<String>) {
        let tokens = Tokens::of(sql);
        for at in 0..tokens.len() {
            let string = tokens.string(at);
            if let Some(sql) = &string {
                // The query of a dictionary, or the value of `additional_table_filters`.
                self.read(sql, words);
            }
            let Some(name) = string.or_else(|| tokens.name(at)) else { continue };
            words.extend(parts(&name));
            let (name, next) = (name.to_ascii_lowercase(), tokens.text(at + 1));
            let calls = |starts: &[&str]| next == "(" && starts.iter().any(|start| name.starts_with(start));
            let is_table = at > 0 && ["FROM", "JOIN"].iter().any(|word| tokens.at(at - 1, word));
            self.elsewhere |= calls(&["distributed"]);
            self.any |= if calls(&["dict", "joinget"]) {
                // The name of the dictionary may be an expression.
                tokens.string(at + 2).is_none() || !matches!(tokens.text(at + 3), "," | ")")
            } else if calls(&["clickhouse"]) {
                // The table of a dictionary may be on another server, or in a named collection.
                tokens.find(at + 2, |n| tokens.at(n, "HOST") || tokens.at(n, "NAME")) < tokens.len()
            } else {
                (calls(&UNNAMED) && name != "mergetree")
                    || (is_table && next == "(" && !NAMED.split(' ').any(|start| name.starts_with(start)))
                    || (name == "profile" && next.starts_with('='))
                    || tokens.at(at, "Identifier }")
            };
        }
    }

    pub fn is_empty(&self) -> bool {
        self.words.is_empty() && !self.any
    }

    fn lead_to(&self, database: &str, (of, table): &Table) -> bool {
        let names = |name: &str| name.split('.').all(|part| self.words.contains(part));
        self.any
            || ((of == database || names(of)) && names(table))
            || (self.inner && of == database && table.starts_with(".inner"))
    }
}

/// What each host has still to fetch, and where else a table may lead.
pub(crate) fn look() -> Look {
    const OTHERS: &str = "database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema', 'keephouse')";
    Look::default()
        .select(format!(
            "SELECT 'log', '', toJSONString((database, table, log_max_index, log_pointer)) FROM system.replicas \
             WHERE {OTHERS}"
        ))
        .select(format!(
            "SELECT 'entry', node_name, toJSONString((database, table)) FROM system.replication_queue \
             WHERE {OTHERS} AND type NOT IN ('MERGE_PARTS', 'MUTATE_PART')"
        ))
        .select(format!(
            "SELECT 'way', engine, toJSONString((database, name, create_table_query)) FROM system.tables \
             WHERE {OTHERS} AND engine IN \
             ('Alias', 'Buffer', 'Dictionary', 'Distributed', 'MaterializedView', 'Merge', 'View')"
        ))
}

/// The tables that these sources lead to, and whether other hosts are asked for some of them.
fn reached(sources: &Sources, database: &str, sight: &Sight, tables: &BTreeSet<Table>) -> (BTreeSet<Table>, bool) {
    let ways: Vec<(Table, Sources)> = sight
        .of("way")
        .filter_map(|(_, text)| {
            let (of, name, sql) = serde_json::from_str::<(String, String, String)>(text).ok()?;
            Some(((of, name), Sources::all(&sql)))
        })
        .collect();
    let mut found = BTreeSet::new();
    let mut elsewhere = false;
    let mut seen = BTreeSet::new();
    let mut open = vec![(database, sources)];
    while let Some((database, sources)) = open.pop() {
        elsewhere |= sources.elsewhere;
        found.extend(tables.iter().filter(|table| sources.lead_to(database, table)).cloned());
        let next = ways.iter().filter(|(table, _)| sources.lead_to(database, table) && seen.insert(table));
        open.extend(next.map(|((of, _), sources)| (of.as_str(), sources)));
    }
    (found, elsewhere)
}

/// Waits for a moment that every host has to reach, and not for what comes after it.
#[derive(Default)]
pub(crate) struct CatchingUp {
    /// By host and table: the last entry of the log when it was first asked for.
    goals: BTreeMap<(usize, Table), u64>,
    /// Entries that were in the queue before the goal was reached.
    entries: BTreeMap<(usize, Table), BTreeSet<String>>,
}

impl CatchingUp {
    /// What `host` lacks of the tables that the sources lead to. With `only`, the statement runs on that
    /// host, and others matter if it asks them.
    pub fn lacks(
        &mut self,
        sources: &Sources,
        database: &str,
        sights: &[Option<&Sight>],
        only: Option<usize>,
    ) -> Option<(usize, Name)> {
        type Log = (String, String, u64, u64);
        let logs = |sight: &Sight| -> BTreeMap<Table, (u64, u64)> {
            let rows = sight.of("log").filter_map(|(_, text)| serde_json::from_str::<Log>(text).ok());
            rows.map(|(database, table, last, next)| ((database, table), (last, next))).collect()
        };
        let all: BTreeSet<Table> = sights.iter().flatten().flat_map(|sight| logs(sight).into_keys()).collect();
        let teller = only.and_then(|host| sights[host]).or_else(|| sights.iter().flatten().next().copied())?;
        let (tables, elsewhere) = reached(sources, database, teller, &all);
        let hosts = (0..sights.len()).filter(|host| elsewhere || only.is_none_or(|only| only == *host));
        let mut lacking = None;
        for host in hosts {
            let Some(sight) = sights[host] else { continue };
            for (table, (last, next)) in logs(sight).into_iter().filter(|(table, _)| tables.contains(table)) {
                let key = (host, table.clone());
                let goal = *self.goals.entry(key.clone()).or_insert(last);
                let queued: BTreeSet<String> = sight
                    .of("entry")
                    .filter(|(_, of)| serde_json::from_str::<Table>(of).is_ok_and(|of| of == table))
                    .map(|(entry, _)| entry.to_owned())
                    .collect();
                // An empty log says 0 for both.
                let read = next > goal || (goal == 0 && next == 0);
                let known = self.entries.entry(key.clone());
                let first = matches!(known, std::collections::btree_map::Entry::Vacant(_));
                let known = known.or_default();
                if first || !read {
                    known.extend(queued.iter().cloned());
                }
                if !read || !known.is_disjoint(&queued) {
                    lacking = Some((host, Name { database: Some(table.0), name: table.1 }));
                }
            }
        }
        lacking
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn name(name: &str) -> Name {
        Name { database: Some("d".into()), name: name.into() }
    }

    fn insert(table: &str) -> Action {
        Action::Insert { table: Some(name(table)) }
    }

    /// Logs as `(table, last, next)`, and entries of the queue as `(name, table)`.
    fn sight(logs: &[(&str, u64, u64)], entries: &[(&str, &str)]) -> Sight {
        let logs = logs.iter().map(|(t, last, next)| ("log", String::new(), json!(["d", t, last, next])));
        let entries = entries.iter().map(|(entry, t)| ("entry", (*entry).to_owned(), json!(["d", t])));
        let ways = [
            ("View", "v", "CREATE VIEW d.v AS SELECT a FROM d.`b c`"),
            ("Distributed", "all", "CREATE TABLE d.all (a Int8) ENGINE = Distributed('main', 'd', 'a')"),
            ("Merge", "every", "CREATE TABLE d.every (a Int8) ENGINE = Merge('d', '^x')"),
            ("View", "far", "CREATE VIEW d.far AS SELECT a FROM d.all"),
        ];
        let ways = ways.iter().map(|(engine, t, sql)| ("way", (*engine).to_owned(), json!(["d", t, sql])));
        Sight::fake(logs.chain(entries).chain(ways).map(|(kind, name, value)| (kind, name, value.to_string())))
    }

    #[test]
    fn a_statement_waits_for_what_it_reads_and_nothing_else() {
        let good = || sight(&[("a", 5, 6), ("b c", 5, 6), ("t", 5, 6)], &[]);
        // The first host is behind with one of them.
        let lacks = |sql: &str, action: &Action, table: &str, only| {
            let logs = ["a", "b c", "t"].map(|t| (t, 5, if t == table { 5 } else { 6 }));
            let (late, good) = (sight(&logs, &[]), good());
            let sources = Sources::of(sql, action);
            let found = CatchingUp::default().lacks(&sources, "d", &[Some(&late), Some(&good)], only);
            found.map(|(host, name)| (host, name.name))
        };
        let yes = |table: &str| Some((0, table.to_owned()));
        for (sql, late, only, expected) in [
            ("INSERT INTO t SELECT a FROM a", "a", Some(0), yes("a")),
            ("INSERT INTO t SELECT a FROM a", "a", Some(1), None),
            ("INSERT INTO t SELECT a FROM a", "a", None, yes("a")),
            ("INSERT INTO t SELECT a FROM a", "t", Some(0), None),
            ("INSERT INTO t SELECT a FROM t", "t", Some(0), yes("t")),
            ("INSERT INTO t VALUES (1)", "a", Some(0), None),
            ("INSERT INTO t SELECT x FROM d.`b c`", "b c", Some(0), yes("b c")),
            ("INSERT INTO t SELECT x FROM v", "b c", Some(0), yes("b c")),
            // These ask the other hosts too.
            ("INSERT INTO t SELECT x FROM all", "a", Some(1), yes("a")),
            ("INSERT INTO t SELECT x FROM far", "a", Some(1), yes("a")),
            ("INSERT INTO t SELECT x FROM cluster('main', 'd', 'a')", "a", Some(1), yes("a")),
            ("INSERT INTO t SELECT x FROM every", "a", Some(0), yes("a")),
        ] {
            assert_eq!(lacks(sql, &insert("t"), late, only), expected, "{sql}, {late}, {only:?}");
        }
        let part = Action::Run { table: Some(name("t")), reach: Reach::Parts, harmless: false, known: true };
        assert_eq!(lacks("ALTER TABLE t REPLACE PARTITION 1 FROM a", &part, "a", Some(0)), yes("a"));
        assert_eq!(
            lacks(
                "ALTER TABLE t ADD COLUMN a Int8",
                &Action::Drop { thing: crate::action::Thing::Table, name: name("t"), if_present: false },
                "a",
                None
            ),
            None
        );
    }

    #[test]
    fn every_way_to_a_table_is_known() {
        let tables = ["a", "x1", "x.y", ".inner_id.1", "id"].map(|table| ("d".to_owned(), table.to_owned()));
        let others = ["a", "x1"].map(|table| ("e".to_owned(), table.to_owned()));
        let tables: BTreeSet<Table> = tables.into_iter().chain(others).collect();
        let ways = [
            ("Merge", "other", "CREATE TABLE d.other (a Int8) ENGINE = Merge('e', '^x')"),
            ("MaterializedView", "inner", "CREATE MATERIALIZED VIEW d.inner (a Int8) ENGINE = Memory AS SELECT 1 AS a"),
            ("MaterializedView", "outer", "CREATE MATERIALIZED VIEW d.outer TO e.a (a Int8) AS SELECT 1 AS a"),
            (
                "Dictionary",
                "plain",
                "CREATE DICTIONARY d.plain (a Int8) SOURCE(CLICKHOUSE(USER 'QUERY' TABLE 'a' DB 'e'))",
            ),
            ("Dictionary", "asks", "CREATE DICTIONARY d.asks (a Int8) SOURCE(CLICKHOUSE(QUERY 'SELECT 1 FROM e.a'))"),
        ];
        let way = |(engine, t, sql): (&str, &str, &str)| ("way", engine.to_owned(), json!(["d", t, sql]).to_string());
        let sight = Sight::fake(ways.into_iter().map(way));
        let every = "d..inner_id.1 d.a d.id d.x.y d.x1 e.a e.x1";
        for (sql, expected, asks_others) in [
            ("SELECT 1 FROM a", "d.a", false),
            ("SELECT 1 FROM e.a", "d.a e.a", false),
            ("SELECT 1 WHERE 2 IN a", "d.a", false),
            ("SELECT 1 WHERE notIn(2, a)", "d.a", false),
            ("SELECT 1 FROM x1 WHERE 2 IN (SELECT max(id) FROM id)", "d.id d.x1", false),
            ("SELECT joinGet('e.a', 'b', 1)", "d.a e.a", false),
            ("SELECT joinGet(e.a, 'b', 1)", every, true),
            ("SELECT 1 FROM `x.y`", "d.x.y", false),
            ("SELECT 1 FROM d.x.y", "d.x.y", false),
            ("SELECT 1 FROM numbers(9)", "", false),
            // What it writes to counts if it is there again.
            ("SELECT 1 FROM t", "", false),
            // A column or an alias of the same name counts too.
            ("SELECT id, 'x1' FROM numbers(9) AS a", "d.a d.id d.x1", false),
            (
                "SELECT 1 FROM numbers(9) SETTINGS additional_table_filters = {'x1': 'n IN (SELECT 1 FROM a)'}",
                "d.a d.x1",
                false,
            ),
            // These may find every other object too.
            ("SELECT 1 FROM merge('^x')", every, true),
            ("SELECT 1 FROM merge('e', '^x')", every, true),
            ("SELECT 1 FROM remote('h', e.a)", every, true),
            ("SELECT 1 FROM clusterAllReplicas('c', e.a)", every, true),
            ("SELECT 1 FROM eval('SELECT 1')", every, true),
            ("SELECT 1 FROM numbers(9) JOIN fromTheFuture('x') USING a", every, true),
            ("SELECT 1 FROM s3('https://b/x', 'CSV')", "", false),
            ("SELECT 1 FROM a SETTINGS profile = 'p'", every, true),
            ("SELECT cluster, remote FROM a AS cluster", "d.a", false),
            ("SELECT 1 FROM a SETTINGS max_parallel_replicas = 2", "d.a", true),
            // Through other objects.
            ("SELECT 1 FROM other", every, true),
            ("SELECT 1 FROM inner", "d..inner_id.1 d.a", false),
            ("SELECT 1 FROM outer", "d.a e.a", false),
            ("SELECT dictGet('plain', 'b', 1)", "d.a e.a", false),
            ("SELECT dictGet('d.asks', 'b', 1)", "d.a e.a", false),
            ("SELECT dictGet(concat('pl', 'ain'), 'b', 1)", every, true),
            ("VALUES (1), ((SELECT max(id) FROM id)), (dictGet('plain', 'b', 1))", "d.a d.id e.a", false),
            ("FORMAT Values ((SELECT max(id) FROM id))", "d.id", false),
            ("VALUES (1, 'a')", "", false),
        ] {
            let sources = Sources::of(&format!("INSERT INTO t {sql}"), &insert("t"));
            let (found, elsewhere) = reached(&sources, "d", &sight, &tables);
            let found: Vec<String> = found.iter().map(|(database, table)| format!("{database}.{table}")).collect();
            assert_eq!((found.join(" ").as_str(), elsewhere), (expected, asks_others), "{sql}");
        }
        assert!(Sources::of("INSERT INTO a VALUES (1, 'a')", &insert("a")).is_empty());
        assert!(Sources::of("INSERT INTO a SELECT 'not closed", &insert("a")).any);
        // What it moves away has to be there.
        let part = Action::Run { table: Some(name("a")), reach: Reach::Parts, harmless: false, known: true };
        let sources = Sources::of("ALTER TABLE a MOVE PARTITION 1 TO TABLE id", &part);
        assert!(reached(&sources, "d", &sight, &tables).0.contains(&("d".to_owned(), "a".to_owned())));
    }

    #[test]
    fn it_waits_for_one_moment_and_not_for_ever() {
        let sources = Sources::of("INSERT INTO t SELECT a FROM a", &insert("t"));
        let mut state = CatchingUp::default();
        let mut lacks = |last, next, entries: &[&str]| {
            let entries: Vec<(&str, &str)> = entries.iter().map(|e| (*e, "a")).collect();
            state.lacks(&sources, "d", &[Some(&sight(&[("a", last, next)], &entries))], None).is_some()
        };
        assert!(lacks(5, 5, &["q1"]));
        // It has read the log, but not fetched what that names.
        assert!(lacks(7, 6, &["q1", "q2"]));
        // The rest came after the first look.
        assert!(!lacks(9, 8, &["q3"]));
        let mut state = CatchingUp::default();
        assert!(
            state.lacks(&sources, "d", &[Some(&sight(&[("a", 0, 0)], &[]))], None).is_none(),
            "nothing was written"
        );
    }
}
