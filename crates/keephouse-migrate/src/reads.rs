//! Which replicated tables a statement reads. A replica that lags would give it too few rows, and
//! nothing would say so.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_sql::{Kind, Object, Source, SourceKind, Tokens, split};

use crate::action::{Action, Name, Reach, plain};
use crate::cluster::{Look, Sight};

/// `database.table`
type Table = (String, String);

/// What a statement reads, or what a view or another table without rows of its own leads to. Where no
/// database is named, it is that of the connection or of the view.
#[derive(Debug, Default)]
pub(crate) struct Sources {
    tables: Vec<Name>,
    /// Any table there may be one: `merge('db', '^x')`.
    databases: Vec<Option<String>>,
    /// Nobody can say which tables it reads, so it may be any.
    any: bool,
    /// A materialized view without a target has its rows in a table that the server names.
    inner: bool,
    /// Other hosts are asked too.
    elsewhere: bool,
}

impl Sources {
    /// Empty when the statement reads no table on the server that is told.
    pub fn of(sql: &str, action: &Action) -> Self {
        match action {
            Action::Insert { .. } | Action::Mutate { .. } | Action::Run { reach: Reach::Table, .. } => Self::all(sql),
            // `MOVE PARTITION 1 TO TABLE u` takes what is there.
            Action::Run { table, reach: Reach::Parts, harmless: false, .. } => {
                let mut found = Self::all(sql);
                found.tables.extend(table.clone());
                found
            }
            _ => Self::default(),
        }
    }

    fn all(sql: &str) -> Self {
        let mut found = Self::default();
        let Some(description) = split(sql).ok().and_then(|all| Some(all.first()?.describe())) else {
            return Self { any: true, elsewhere: true, ..found };
        };
        for place in description.reads.unclear {
            if let Some(database) = merged(&sql[place.clone()]) {
                found.databases.push(database);
            } else if let Some(table) = loaded(&sql[place]) {
                found.tables.push(table);
            } else {
                (found.any, found.elsewhere) = (true, true);
            }
        }
        found.inner = description.kind == Kind::Create(Object::MaterializedView) && description.to.is_none();
        let is_remote = |source: &Source| source.kind == SourceKind::RemoteTable;
        // With parallel replicas, each replica counts only the parts that it has.
        let is_shared = ["parallel_replicas", "parallel_reading_from_replicas"].iter().any(|name| sql.contains(name));
        found.elsewhere |= is_shared || description.reads.sources.iter().any(is_remote);
        let names = description.reads.sources.iter().map(|source| &source.name).chain(&description.to);
        for object in names {
            // A parameter has no value here.
            match plain(object) {
                Some(name) => found.tables.push(name),
                None => found.any = true,
            }
        }
        found
    }

    pub fn is_empty(&self) -> bool {
        self.tables.is_empty() && self.databases.is_empty() && !self.any
    }

    fn lead_to(&self, database: &str, (of, table): &Table) -> bool {
        let is_there = |name: &Option<String>| name.as_deref().unwrap_or(database) == of;
        self.any
            || self.databases.iter().any(is_there)
            || self.tables.iter().any(|name| name.name == *table && is_there(&name.database))
            || (self.inner && of == database && table.starts_with(".inner"))
    }
}

/// The database in `merge('db', '^x')` or `ENGINE = Merge(db, '^x')`. The outer `None` stands for one
/// that the text does not tell, and for anything else.
fn merged(place: &str) -> Option<Option<String>> {
    let tokens = Tokens::of(place);
    let open = tokens.find(0, |at| tokens.text(at) == "(");
    if !tokens.at(open.checked_sub(1)?, "MERGE") {
        return None;
    }
    match tokens.list(open + 1..tokens.len() - 1).as_slice() {
        [_] => Some(None),
        [database, _] if tokens.at(database.start, "currentDatabase ( )") => Some(None),
        [database, _] if database.len() == 1 => {
            Some(Some(tokens.string(database.start).or_else(|| tokens.name(database.start))?))
        }
        _ => None,
    }
}

/// The table in `SOURCE(CLICKHOUSE(TABLE 't' DB 'd'))` of a dictionary, unless there is more to it: a query
/// instead, a condition that may hold one, or another server.
fn loaded(place: &str) -> Option<Name> {
    let tokens = Tokens::of(place);
    let value = |key: &str| {
        let at = tokens.find(4, |at| tokens.at(at, key)) + 1;
        tokens.string(at).or_else(|| tokens.name(at))
    };
    let is_plain = tokens.at(0, "SOURCE ( CLICKHOUSE (")
        && value("HOST").is_none_or(|host| ["localhost", "127.0.0.1"].contains(&host.as_str()))
        && ["NAME", "WHERE"].iter().all(|key| value(key).is_none());
    Some(Name { database: value("DB"), name: value("TABLE").filter(|_| is_plain)? })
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
        let every = vec!["d..inner_id.1", "d.a", "d.id", "d.x.y", "d.x1", "e.a", "e.x1"];
        for (sql, expected, asks_others) in [
            ("INSERT INTO t SELECT id, 'a' FROM numbers(9) AS a", vec![], false),
            ("INSERT INTO t WITH a AS (SELECT 1 AS id) SELECT id FROM a", vec![], false),
            ("INSERT INTO t SELECT 1 WHERE 2 IN a", vec!["d.a"], false),
            ("INSERT INTO t SELECT id FROM e.a WHERE id IN (SELECT id FROM id)", vec!["d.id", "e.a"], false),
            ("INSERT INTO t SELECT joinGet('e.a', 'b', 1)", vec!["e.a"], false),
            ("INSERT INTO t SELECT 1 FROM `x.y`", vec!["d.x.y"], false),
            // It may find every other object too.
            ("INSERT INTO t SELECT 1 FROM merge('^x')", every.clone(), true),
            ("INSERT INTO t SELECT 1 FROM merge('e', '^x')", vec!["e.a", "e.x1"], false),
            ("INSERT INTO t SELECT 1 FROM merge(REGEXP('e'), '^x')", every.clone(), true),
            ("INSERT INTO t SELECT 1 FROM other", vec!["e.a", "e.x1"], false),
            ("INSERT INTO t SELECT 1 FROM inner", vec!["d..inner_id.1"], false),
            ("INSERT INTO t SELECT 1 FROM outer", vec!["e.a"], false),
            ("INSERT INTO t SELECT 1 FROM remote('h', e.a)", vec!["e.a"], true),
            ("INSERT INTO t SELECT cluster, remote FROM a AS cluster", vec!["d.a"], false),
            ("INSERT INTO t SELECT 1 FROM a SETTINGS max_parallel_replicas = 2", vec!["d.a"], true),
            ("INSERT INTO t SELECT dictGet('plain', 'a', 1)", vec!["e.a"], false),
            ("INSERT INTO t SELECT dictGet('d.asks', 'a', 1)", every.clone(), true),
            (
                "INSERT INTO t VALUES (1), ((SELECT max(id) FROM id)), (dictGet('plain', 'a', 1))",
                vec!["d.id", "e.a"],
                false,
            ),
            ("INSERT INTO t FORMAT Values ((SELECT max(id) FROM id))", vec!["d.id"], false),
        ] {
            let sources = Sources::of(sql, &insert("t"));
            let (found, elsewhere) = reached(&sources, "d", &sight, &tables);
            let found: Vec<String> = found.iter().map(|(database, table)| format!("{database}.{table}")).collect();
            assert_eq!((found, elsewhere), (expected.iter().map(ToString::to_string).collect(), asks_others), "{sql}");
        }
        assert!(Sources::of("INSERT INTO a VALUES (1, 'a')", &insert("a")).is_empty());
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
