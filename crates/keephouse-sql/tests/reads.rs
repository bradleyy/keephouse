//! What the crate says a statement reads, states and changes, compared with real servers.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "tests")]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use common::script;
use common::server::{NEWEST, Server, VERSIONS, clickhouse, parses};
use keephouse_sql::{Description, Name, ObjectName, Source, SourceKind, Tokens, split};
use serde_json::Value;

fn plain(name: &Name) -> String {
    match name {
        Name::Plain(text) => text.clone(),
        Name::Parameter(text) => format!("{{{text}}}"),
    }
}

/// The name as the server prints it in its trees.
fn dotted(name: &ObjectName) -> String {
    name.database.iter().chain([&name.name]).map(plain).collect::<Vec<_>>().join(".")
}

fn describe(sql: &str) -> Description {
    let statements = split(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(statements.len(), 1, "{sql}");
    statements[0].describe()
}

/// `t`, `t?` if it is not certain, `t@` on other hosts and `t#` for a dictionary. A name with a dot in it
/// is quoted.
fn short(source: &Source) -> String {
    let kind = match source.kind {
        SourceKind::Table => "",
        SourceKind::RemoteTable => "@",
        SourceKind::Dictionary => "#",
    };
    let quoted = |name: &Name| if plain(name).contains('.') { format!("`{}`", plain(name)) } else { plain(name) };
    let name = source.name.database.iter().chain([&source.name.name]).map(quoted).collect::<Vec<_>>().join(".");
    format!("{name}{kind}{}", if source.certain { "" } else { "?" })
}

#[test]
fn reads() {
    let mut out = String::new();
    let script = script("reads");
    for statement in split(&script).unwrap() {
        let reads = statement.describe().reads;
        let sources: Vec<String> = reads.sources.iter().map(short).collect();
        writeln!(out, "{}\n    {}", statement.text, sources.join(", ")).unwrap();
        for place in reads.unclear {
            writeln!(out, "    unclear: {}", &statement.text[place]).unwrap();
        }
    }
    insta::assert_snapshot!(out);
}

/// Names of the queries in a WITH, as they are written.
fn queries(sql: &str) -> BTreeSet<String> {
    let tokens = Tokens::of(sql);
    let is_query = |at: usize| {
        let at = if tokens.text(at) == "(" { tokens.after(at) } else { at };
        let at = if tokens.at(at, "AS MATERIALIZED") { at + 2 } else { at + usize::from(tokens.at(at, "AS")) };
        tokens.text(at) == "("
    };
    (0..tokens.len()).filter(|at| is_query(at + 1)).filter_map(|at| tokens.name(at)).collect()
}

/// The server prints each table of a query as a `TableIdentifier`, but not what a function reads.
#[test]
#[ignore = "needs Docker"]
fn syntax_trees_name_the_same_tables() {
    /// Around these there are tables that the tree has as other nodes or leaves out.
    const NOT_IN_TREES: [&str; 18] = [
        "remote",
        "cluster",
        "loop",
        "mergeTree",
        "joinGet",
        "dictGet",
        "dictionary",
        "pv",
        "Identifier",
        "shop.numbers(",
        "POLICY",
        "INSERT INTO t (a, in) VALUES",
        "CLONE AS",
        "Distributed",
        "Remote(",
        "Buffer(",
        "Alias(",
        "PARTITION 1 FROM",
    ];
    let script = script("reads");
    let statements = split(&script).unwrap();
    for version in VERSIONS {
        let explained: Vec<String> = statements.iter().map(|s| format!("EXPLAIN AST {}", s.text)).collect();
        let good = parses(version, &explained);
        let input: Vec<String> = (0..explained.len())
            .filter(|id| good[*id])
            .flat_map(|id| [format!("SELECT '#{id}' FORMAT TSVRaw"), explained[id].clone()])
            .collect();
        let output = Server::start(version).run_all(&input);
        let mut wrong = Vec::new();
        let mut compared = 0;
        for tree in output.split('#').skip(1) {
            let (id, tree) = tree.split_once('\n').unwrap();
            let sql = statements[id.parse::<usize>().unwrap()].text;
            if tree.is_empty() {
                continue;
            }
            compared += 1;
            let reads = statements[id.parse::<usize>().unwrap()].describe().reads;
            let queries = queries(sql);
            let printed: BTreeSet<String> = tree
                .lines()
                .filter_map(|line| line.trim_start().strip_prefix("TableIdentifier "))
                .map(|name| name.split(" (").next().unwrap().replace("\\'", "'"))
                // A view waits for the ones after `DEPENDS ON`, and does not read them.
                .filter(|name| !queries.contains(name) && !sql.contains(&format!("DEPENDS ON {name}")))
                .collect();
            let ours = |certain: bool| -> BTreeSet<String> {
                let sources = reads.sources.iter().filter(|s| s.certain || !certain);
                sources.map(|s| dotted(&s.name)).filter(|name| !queries.contains(name)).collect()
            };
            if reads.unclear.is_empty() && !printed.is_subset(&ours(false)) {
                wrong.push(format!("missed: {sql}: {printed:?} {:?}", reads.sources));
            }
            if !NOT_IN_TREES.iter().any(|function| sql.contains(function)) && !ours(true).is_subset(&printed) {
                wrong.push(format!("invented: {sql}: {printed:?} {:?}", reads.sources));
            }
        }
        assert!(wrong.is_empty(), "ClickHouse {version}:\n{}", wrong.join("\n"));
        assert!(compared > 250, "only {compared} trees from {version}");
    }
}

/// Numbers that look random and are the same in every run.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % sides as u64).unwrap()
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.roll(items.len())]
    }

    /// The text with other spacing, comments and letter case of keywords.
    fn disguised(&mut self, sql: &str) -> String {
        let tokens = Tokens::of(sql);
        let mut out = String::new();
        for at in 0..tokens.len() {
            let text = tokens.text(at);
            let glued = text == "." || (at > 0 && tokens.text(at - 1) == ".");
            if !glued {
                out += self.pick(&[" ", " ", " ", "\n", "/* FROM t, u */ ", " -- WITH x AS (\n", "\t# )\n"]);
            }
            let is_keyword = text.len() > 1 && text.chars().all(|c| c.is_ascii_uppercase());
            out += &if is_keyword && self.roll(4) == 0 { text.to_lowercase() } else { text.to_owned() };
        }
        out
    }
}

/// Every one of these is a table with the one column `a`, so that it may also stand after IN.
const TABLES: [&str; 9] = ["t", "u", "w", "x", "from", "select", "odd `\"name", "numbers", "Interval"];

fn quoted(dice: &mut Dice, name: &str) -> String {
    let is_word = !["select"].contains(&name) && name.chars().all(char::is_alphanumeric);
    match dice.roll(4) {
        0 => format!("\"{}\"", name.replace('"', "\"\"")),
        1 => format!("\"{}\"", name.replace('"', "\\\"")),
        2 if is_word => name.to_owned(),
        _ => format!("`{}`", name.replace('`', "``")),
    }
}

fn table(dice: &mut Dice) -> String {
    let name = dice.pick(&TABLES);
    let name = quoted(dice, name);
    if dice.roll(4) == 0 { format!("{}.{name}", dice.pick(&["shop", "`shop`", "\"shop\""])) } else { name }
}

/// Something with a column `a` for a FROM.
fn element(dice: &mut Dice, depth: usize) -> String {
    match dice.roll(if depth == 0 { 5 } else { 10 }) {
        5 | 6 => format!("({})", query(dice, depth - 1)),
        7 => format!("view({})", query(dice, depth - 1)),
        8 => format!(
            "remote('localhost', {})",
            dice.pick(&["shop.t", "shop, u", "'shop', 'w'", "\"shop\".`x`", "'shop.t'"])
        ),
        9 => format!("(SELECT number AS a FROM {}(3))", dice.pick(&["numbers", "`numbers`", "zeros"]))
            .replace("number AS a FROM zeros", "zero AS a FROM zeros"),
        _ => table(dice),
    }
}

fn condition(dice: &mut Dice, depth: usize) -> String {
    let one = |dice: &mut Dice| match dice.roll(if depth == 0 { 7 } else { 11 }) {
        0 => format!("a IN {}", table(dice)),
        1 => format!("a NOT IN ({})", table(dice)),
        2 => "a IN (1, 2)".to_owned(),
        3 => "a BETWEEN 1 AND 2".to_owned(),
        4 => "position('t' IN toString(a)) = 0".to_owned(),
        5 => "a + INTERVAL 1 DAY IS NOT DISTINCT FROM NULL".to_owned(),
        6 => "CASE a WHEN 1 THEN 2 ELSE a END = 2".to_owned(),
        7 => format!("a IN ({})", query(dice, depth - 1)),
        8 => format!("(a, 1) IN (SELECT a, 1 FROM ({}))", query(dice, depth - 1)),
        9 => format!("a = (SELECT max(a) FROM ({}))", query(dice, depth - 1)),
        _ => format!("in(a, {})", table(dice)),
    };
    let first = one(dice);
    let joint = dice.pick(&["AND", "OR", "AND NOT"]);
    if dice.roll(2) == 0 { first } else { format!("{first} {joint} {}", one(dice)) }
}

fn query(dice: &mut Dice, depth: usize) -> String {
    let mut sql = String::new();
    if depth > 0 && dice.roll(3) == 0 {
        let count = 1 + dice.roll(3);
        let elements: Vec<String> = (0..count)
            .map(|_| match dice.roll(6) {
                0 => format!("(SELECT max(a) FROM ({})) AS m", query(dice, depth - 1)),
                _ => {
                    let name = dice.pick(&TABLES);
                    let name = quoted(dice, name);
                    format!("{name} AS ({})", query(dice, depth - 1))
                }
            })
            .collect();
        sql += &format!("WITH {} ", elements.join(", "));
    }
    sql += &match dice.roll(5) {
        0 => {
            let (one, other) = (element(dice, depth), element(dice, depth));
            let (left, right) = (dice.pick(&["l", "x", "t"]), dice.pick(&["r", "u", "`from`"]));
            let join =
                dice.pick(&[", {} WHERE 1", "JOIN {} ON {l}.a = {r}.a", "LEFT ANY JOIN {} USING (a)", "CROSS JOIN {}"]);
            let join = join.replace("{}", &format!("{other} AS {right}")).replace("{l}", left).replace("{r}", right);
            format!("SELECT {left}.a AS a FROM {one} AS {left} {join}")
        }
        _ => {
            let columns = dice.pick(&["a", "a", "a,", "DISTINCT a", "a AS a", "* EXCEPT (b), a", "a b"]);
            let columns = if columns.contains("EXCEPT") || columns == "a b" { "a" } else { columns };
            let alias = dice.pick(&["", "", "", "AS q", "q", "AS `from`"]);
            format!("SELECT {columns} FROM {} {alias}", element(dice, depth))
        }
    };
    if dice.roll(2) == 0 && !sql.ends_with("WHERE 1") && !sql.contains(" AS l ") {
        let condition = condition(dice, depth);
        sql += &format!(" WHERE {condition}");
    }
    sql += dice.pick(&["", "", "", " ORDER BY a", " LIMIT 5", " LIMIT 1 BY a"]);
    if depth > 0 && dice.roll(4) == 0 && !sql.contains("ORDER BY") && !sql.contains("LIMIT") {
        let (word, other) =
            (dice.pick(&["UNION ALL", "UNION DISTINCT", "INTERSECT", "EXCEPT"]), query(dice, depth - 1));
        sql += &if dice.roll(2) == 0 { format!(" {word} {other}") } else { format!(" {word} ({other})") };
    }
    sql
}

/// The tables of each query by its number, from the server's own log. What failed is left out.
fn logged(server: &Server, queries: &[String], good: &[bool]) -> BTreeMap<usize, BTreeSet<String>> {
    let input: Vec<String> = (0..queries.len())
        .filter(|id| good[*id])
        .flat_map(|id| [format!("SET log_comment = '{id}'"), queries[id].clone()])
        .collect();
    server.run_all(&input);
    server.run("SYSTEM FLUSH LOGS query_log").unwrap();
    let rows = server
        .run(
            "SELECT log_comment AS id, arrayDistinct(groupArrayArray(tables)) AS tables,
                 arrayDistinct(groupArrayArray(used_dictionaries)) AS dictionaries
             FROM system.query_log
             WHERE type = 'QueryFinish' AND query_kind != 'Set' AND log_comment != ''
             GROUP BY id HAVING max(is_initial_query) FORMAT JSONEachRow",
        )
        .unwrap();
    let mut found = BTreeMap::new();
    for row in rows.lines() {
        let row: Value = serde_json::from_str(row).unwrap();
        let names = |key: &str| -> Vec<String> {
            row[key].as_array().unwrap().iter().map(|name| name.as_str().unwrap().to_owned()).collect()
        };
        // It prints `db`.`table` where it has to.
        let tables = names("tables").into_iter().filter(|name| name.starts_with("shop.")).map(|name| {
            let tokens = Tokens::of(&name);
            format!("shop.{}", tokens.name(2).unwrap())
        });
        let dictionaries = names("dictionaries").into_iter().map(|name| format!("{name}#"));
        found.insert(row["id"].as_str().unwrap().parse().unwrap(), tables.chain(dictionaries).collect());
    }
    found
}

fn in_shop(source: &Source) -> String {
    let name = dotted(&source.name);
    let name = if source.name.database.is_some() { name } else { format!("shop.{name}") };
    format!("{name}{}", if source.kind == SourceKind::Dictionary { "#" } else { "" })
}

#[test]
#[ignore = "needs Docker"]
fn the_query_log_names_the_same_tables() {
    let mut dice = Dice(20_260_731);
    let queries: Vec<String> = (0..1500)
        .map(|_| {
            let depth = dice.roll(4);
            let sql = query(&mut dice, depth);
            dice.disguised(&sql)
        })
        .collect();
    std::thread::scope(|scope| {
        for version in VERSIONS {
            let queries = &queries;
            scope.spawn(move || compare_with_the_log(version, queries));
        }
    });
}

/// A server with all of [`TABLES`] in the database `shop`.
fn shop(version: &str) -> Server {
    let server = Server::start(version);
    let mut dice = Dice(1);
    server.run("CREATE DATABASE shop").unwrap();
    for table in TABLES {
        let name = quoted(&mut dice, table);
        server.run(&format!("CREATE TABLE shop.{name} (a Int64) ENGINE = MergeTree ORDER BY a")).unwrap();
        server.run(&format!("INSERT INTO shop.{name} VALUES (1), (2)")).unwrap();
    }
    server
}

fn compare_with_the_log(version: &str, queries: &[String]) {
    let good = parses(version, queries);
    let logged = logged(&shop(version), queries, &good);
    let mut wrong = Vec::new();
    let (mut exact, mut with) = (0, 0);
    for (id, tables) in &logged {
        let sql = &queries[*id];
        let reads = describe(sql).reads;
        let all: BTreeSet<String> = reads.sources.iter().map(in_shop).collect();
        let certain: BTreeSet<String> = reads.sources.iter().filter(|s| s.certain).map(in_shop).collect();
        let tokens = Tokens::of(sql);
        let has_with = (0..tokens.len()).any(|at| tokens.at(at, "WITH"));
        with += usize::from(has_with);
        exact += usize::from(*tables == certain);
        // A query in a WITH may be there for nothing, and then its tables are not read.
        if !reads.unclear.is_empty() || !tables.is_subset(&all) || (!has_with && !certain.is_subset(tables)) {
            let sql: Vec<&str> = (0..tokens.len()).map(|at| tokens.text(at)).collect();
            wrong.push(format!(
                "{}\n  server: {tables:?}\n  ours: {:?}\n  {:?}",
                sql.join(" "),
                reads.sources.iter().map(short).collect::<Vec<_>>(),
                reads.unclear
            ));
        }
    }
    let count = logged.len();
    assert!(
        wrong.is_empty(),
        "ClickHouse {version}: {} of {count}:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(8)].join("\n")
    );
    assert!(
        count > 700 && with > 100 && exact * 4 > count * 2,
        "ClickHouse {version}: {count} ran, {with} with WITH, {exact} exact"
    );
}

/// The statements in the corpus that run as they are, which the generated ones say nothing about.
#[test]
#[ignore = "needs Docker"]
fn the_query_log_names_no_table_that_we_miss() {
    let script = script("reads");
    let statements: Vec<String> = split(&script).unwrap().iter().map(|s| s.text.to_owned()).collect();
    std::thread::scope(|scope| {
        for version in VERSIONS {
            let statements = &statements;
            scope.spawn(move || {
                let good = parses(version, statements);
                let server = shop(version);
                server.run("CREATE TABLE shop.v (a Int64) ENGINE = MergeTree ORDER BY a").unwrap();
                let logged = logged(&server, statements, &good);
                let mut wrong = Vec::new();
                for (id, tables) in &logged {
                    let d = describe(&statements[*id]);
                    let changed = d.targets.iter().map(|name| match &name.database {
                        Some(_) => dotted(name),
                        None => format!("shop.{}", dotted(name)),
                    });
                    let ours: BTreeSet<String> = d.reads.sources.iter().map(in_shop).chain(changed).collect();
                    if d.reads.unclear.is_empty() && !tables.is_subset(&ours) {
                        wrong.push(format!("{}\n  server: {tables:?}\n  ours: {ours:?}", statements[*id]));
                    }
                }
                assert!(wrong.is_empty(), "ClickHouse {version}:\n{}", wrong.join("\n"));
                assert!(logged.len() > 200, "ClickHouse {version}: only {} ran", logged.len());
            });
        }
    });
}

/// The log does not say what an alias stands for, so the rows have to.
#[test]
#[ignore = "needs Docker"]
fn an_alias_has_the_rows_of_the_table_we_name() {
    const ARGUMENTS: [&str; 10] = [
        "t",
        "'t'",
        "other.t",
        "'other.t'",
        "`other.t`",
        "'other', 't'",
        "currentDatabase(), 't'",
        "'shop.x.y'",
        "shop.`x.y`",
        "shop, `x.y`",
    ];
    for version in VERSIONS {
        let server = Server::start(version);
        // Newer servers have no such setting.
        let allow = if version == VERSIONS[0] { "SET allow_experimental_alias_table_engine = 1;" } else { "" };
        for (n, table) in ["shop.t", "shop.`x.y`", "other.t", "shop.`other.t`"].iter().enumerate() {
            server.run(&format!("CREATE DATABASE IF NOT EXISTS {}", table.split('.').next().unwrap())).unwrap();
            server.run(&format!("CREATE TABLE {table} ENGINE = MergeTree ORDER BY a AS SELECT {n} AS a")).unwrap();
        }
        for (n, arguments) in ARGUMENTS.iter().enumerate() {
            let sql = format!("CREATE TABLE shop.alias{n} ENGINE = Alias({arguments})");
            server.run(&format!("USE shop; {allow} {sql}")).unwrap();
            let stored = server.run(&format!(
                "SELECT create_table_query FROM system.tables WHERE database = 'shop' AND name = 'alias{n}' FORMAT TSVRaw"
            ));
            let rows = server.run(&format!("SELECT a FROM shop.alias{n}")).unwrap();
            for sql in [sql, stored.unwrap()] {
                let sources = describe(&sql).reads.sources;
                let [Source { name, certain: true, .. }] = &sources[..] else { panic!("{sql}: {sources:?}") };
                let database = name.database.as_ref().map_or("shop".to_owned(), plain);
                let found = server.run(&format!("SELECT a FROM `{database}`.`{}`", plain(&name.name)));
                assert_eq!(found.as_ref(), Ok(&rows), "ClickHouse {version}: {sql}");
            }
        }
    }
}

/// Sets everything that can hold text to the name of a table or database, or to an expression with one.
#[test]
#[ignore = "needs Docker"]
fn every_setting_that_reads_a_table_is_known() {
    /// Only this one needs several replicas. Newer servers refuse a table in it.
    const KEY: &str = "parallel_replicas_custom_key";
    std::thread::scope(|scope| {
        for version in VERSIONS {
            scope.spawn(move || {
                let server = shop(version);
                server.run("CREATE DATABASE other").unwrap();
                server.run("CREATE TABLE other.t (a Int64) ENGINE = MergeTree ORDER BY a").unwrap();
                let names = server
                    .run(
                        "SELECT name FROM system.settings WHERE type IN ('String', 'Map') AND name != 'log_comment'
                         ORDER BY name",
                    )
                    .unwrap();
                let mut statements = Vec::new();
                for name in names.lines() {
                    let key = format!(
                        "SELECT a FROM remote('127.0.0.{{1|2}}', shop.t) SETTINGS prefer_localhost_replica = 0,
                         enable_parallel_replicas = 1, max_parallel_replicas = 2,
                         parallel_replicas_mode = 'custom_key_sampling', {name} = 'a IN shop.u'"
                    );
                    let others = [
                        format!("SELECT a FROM t SETTINGS {name} = 'a IN shop.u'"),
                        format!("SELECT a FROM t SETTINGS {name} = {{'t': 'a IN shop.u'}}"),
                        format!("SELECT 1 SETTINGS {name} = 'shop.u'"),
                        format!("SELECT a FROM t SETTINGS {name} = 'other'"),
                    ];
                    statements.extend([key].into_iter().chain(others).map(|sql| (name, sql)));
                }
                // The last SELECT is in the same session.
                server.run("CREATE SETTINGS PROFILE p SETTINGS additional_result_filter = 'a IN shop.u'").unwrap();
                statements.push(("profile", "SET profile = 'p'".to_owned()));
                statements.push(("profile", "SELECT a FROM t".to_owned()));
                let queries: Vec<String> = statements.iter().map(|(_, sql)| sql.clone()).collect();
                let logged = logged(&server, &queries, &vec![true; queries.len()]);
                let (mut known, mut reading) = (BTreeSet::new(), BTreeSet::new());
                for (id, (name, sql)) in statements.iter().enumerate() {
                    let reads = describe(sql).reads;
                    let ours: BTreeSet<String> = reads.sources.iter().map(in_shop).collect();
                    known.extend((!reads.unclear.is_empty()).then_some(*name));
                    reading.extend(logged.get(&id).is_some_and(|tables| *tables != ours).then_some(*name));
                }
                if version == NEWEST {
                    assert!(!reading.contains(KEY));
                    known.remove(KEY);
                }
                assert_eq!(known, reading, "ClickHouse {version}");
                assert!(known.len() > 3 && logged.len() > 150, "ClickHouse {version}: {} ran", logged.len());
            });
        }
    });
}

#[test]
#[ignore = "needs Docker"]
fn every_table_function_and_engine_is_known() {
    /// Only the server knows what these read.
    const UNCLEAR: [&str; 22] = [
        "eval",
        "merge",
        "mergeTreeAnalyzeIndexes",
        "mergeTreeAnalyzeIndexesUUID",
        "prometheusQuery",
        "prometheusQueryRange",
        "timeSeriesData",
        "timeSeriesMetricFamilies",
        "timeSeriesMetrics",
        "timeSeriesSamples",
        "timeSeriesSelector",
        "timeSeriesTags",
        "timeSeriesTimeRanges",
        "traceView",
        "viewIfPermitted",
        "Loop",
        "MaterializedView",
        "Merge",
        "Obfuscate",
        "QueryRunner",
        "TimeSeries",
        "View",
    ];
    const UNCLEAR_DATABASES: [&str; 6] = ["Backup", "Cluster", "Dictionary", "Overlay", "Remote", "RemoteSecure"];
    /// Windows were taken out of newer versions.
    const GONE: [&str; 1] = ["WindowView"];
    let mut wrong = Vec::new();
    for version in VERSIONS {
        let ask = |table: &str| {
            let sql = format!("SELECT 0 AS id, groupArray(name) AS old FROM {table}");
            let rows = clickhouse(version, &["local", "--output-format", "JSONEachRow", "-q", &sql], "");
            serde_json::from_str::<Value>(&rows).unwrap()["old"].clone()
        };
        let name = |value: &Value| value.as_str().unwrap().to_owned();
        let functions = ask("system.table_functions");
        let engines = ask("system.table_engines");
        assert!(functions.as_array().unwrap().len() > 80 && engines.as_array().unwrap().len() > 70);
        for function in functions.as_array().unwrap().iter().map(name) {
            let reads = describe(&format!("SELECT * FROM {function}('a', b, c, 1)")).reads;
            if reads.unclear.is_empty() == UNCLEAR.contains(&function.as_str()) {
                wrong.push(format!("{version}: {function}"));
            }
        }
        for engine in engines.as_array().unwrap().iter().map(name).filter(|name| !GONE.contains(&name.as_str())) {
            let arguments = if engine == "Alias" { "a, b" } else { "a, b, c" };
            let reads = describe(&format!("CREATE TABLE t (a Int8) ENGINE = {engine}({arguments})")).reads;
            if reads.unclear.is_empty() == UNCLEAR.contains(&engine.as_str()) {
                wrong.push(format!("{version}: {engine}"));
            }
        }
        let databases = ask("system.database_engines");
        assert!(databases.as_array().unwrap().len() > 12);
        for engine in databases.as_array().unwrap().iter().map(name) {
            let reads = describe(&format!("CREATE DATABASE d ENGINE = {engine}('a', b, c)")).reads;
            if reads.unclear.is_empty() == UNCLEAR_DATABASES.contains(&engine.as_str()) || !reads.sources.is_empty() {
                wrong.push(format!("{version}: database {engine}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}
