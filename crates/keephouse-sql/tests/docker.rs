//! Checks the crate against real servers: `cargo test -p keephouse-sql -- --ignored --test-threads=1`.
//! One test at a time runs at most three containers.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "tests")]

mod common;

use std::process::Command;

use common::server::{NEWEST, Server, VERSIONS, clickhouse, docker, evaluate, finish};
use common::{BEFORE_ROWS, SCRIPTS, is_known, parse_version, script};
use keephouse_sql::{Kind, Name, RewriteError, Tokens, split};
use serde_json::{Value, json};

#[test]
fn the_oldest_supported_version_is_tested() {
    assert_eq!(parse_version(VERSIONS[0]), keephouse_core::OLDEST_SUPPORTED);
}

/// Runs each text as a script file of its own, all in one session of clickhouse-local.
fn run_files(version: &str, texts: &[&str]) -> String {
    let folder = tempfile::tempdir().unwrap();
    let (mut create, name) = docker(&["create"], version);
    create.args(["local", "--queries-file"]);
    for (i, text) in texts.iter().enumerate() {
        std::fs::write(folder.path().join(format!("{i}.sql")), text).unwrap();
        create.arg(format!("/scripts/{i}.sql"));
    }
    finish(create, "");
    let mut copy = Command::new("docker");
    copy.arg("cp").arg(folder.path()).arg(format!("{name}:/scripts"));
    finish(copy, "");
    let mut start = Command::new("docker");
    start.args(["start", "-a", &name]);
    finish(start, "")
}

/// The statement without `ON CLUSTER c`, as the server prints it.
fn without_cluster(sql: &str) -> String {
    let Some((before, rest)) = sql.split_once(" ON CLUSTER ") else { return sql.to_owned() };
    let end = rest.find(' ').unwrap_or(rest.len());
    [before, &rest[end..]].concat()
}

fn formats_as_expected(version: &str) {
    let scripts = SCRIPTS.map(script);
    let mut statements = Vec::new();
    for script in &scripts {
        for statement in split(script).unwrap() {
            statements.push((is_known(script, statement.span.start, version), statement));
        }
    }
    assert!(statements.len() > 200);
    let rows: Vec<Value> = statements
        .iter()
        .enumerate()
        .map(|(id, (_, s))| json!({"id": id, "old": s.text, "new": s.with_on_cluster("other").unwrap_or_default()}))
        .collect();
    let select = "formatQuerySingleLineOrNull(old) AS old, formatQuerySingleLineOrNull(new) AS new";
    let printed = evaluate(version, select, &rows);
    let mut wrong = Vec::new();
    let mut rewritten = 0;
    for (((known, statement), sent), printed) in statements.iter().zip(&rows).zip(&printed) {
        let (sql, sent) = (statement.text, sent["new"].as_str().unwrap());
        // The server prints what it cannot parse otherwise as SELECT.
        let is_select = statement.describe().kind == Kind::Select;
        let old = printed["old"].as_str().filter(|old| is_select || !old.starts_with("SELECT"));
        match (known, old, printed["new"].as_str()) {
            (false, None, _) => {}
            (false, Some(_), None) if !sent.is_empty() => {}
            // Otherwise a wrong comment would keep a statement out of the test.
            (false, Some(_), _) => wrong.push(format!("the version above it is wrong: {sql}")),
            (true, None, _) => wrong.push(format!("rejected: {sql}")),
            (true, Some(_), _) if sent.is_empty() => {}
            (true, Some(_), None) => wrong.push(format!("rejected: {sent}")),
            (true, Some(old), Some(new)) => {
                if !new.contains(" ON CLUSTER other") || without_cluster(new) != without_cluster(old) {
                    wrong.push(format!("changed: {old} -> {new}"));
                }
                rewritten += 1;
            }
        }
    }
    assert!(wrong.is_empty(), "ClickHouse {version}:\n{}", wrong.join("\n"));
    assert!(rewritten > 130, "only {rewritten} statements were rewritten");
}

#[test]
#[ignore = "needs Docker"]
fn servers_accept_every_rewrite() {
    VERSIONS.into_iter().for_each(formats_as_expected);
}

/// Compares descriptions with the syntax tree of the server, for the kinds it can print as JSON.
#[test]
#[ignore = "needs Docker"]
fn descriptions_match_the_syntax_tree() {
    const CLUSTER: &str = "it's `a` \"b\" \\ {c}";
    let mut described = Vec::new();
    for script in ["alter", "create", "drop", "data", "system"].map(script) {
        for statement in split(&script).unwrap() {
            // The server prints no tree for rows.
            if statement.inline_data.is_some() || !is_known(&script, statement.span.start, NEWEST) {
                continue;
            }
            let description = statement.describe();
            let printable = match description.kind {
                Kind::Create(o) | Kind::Attach(o) | Kind::Drop(o) => {
                    !["Function", "NamedCollection", "Workload", "Resource"].contains(&format!("{o:?}").as_str())
                }
                Kind::Undrop => false,
                Kind::System => !statement.text.contains("INSTRUMENT"),
                Kind::Insert => {
                    !description.targets.is_empty()
                        && statement.text.contains("SELECT")
                        && !statement.text.contains("FORMAT")
                }
                _ => true,
            };
            if printable {
                let new = statement.with_on_cluster(CLUSTER);
                described.push((
                    statement.text.to_owned(),
                    new.is_ok(),
                    new.unwrap_or(statement.text.to_owned()),
                    description,
                ));
            }
        }
    }
    assert!(described.len() > 100);
    let rows: Vec<Value> =
        described.iter().enumerate().map(|(id, (old, _, new, _))| json!({"id": id, "old": old, "new": new})).collect();
    let trees = evaluate(NEWEST, "parseQueryToJSON(old) AS old, parseQueryToJSON(new) AS new", &rows);
    for ((sql, on_cluster, _, description), printed) in described.iter().zip(trees) {
        let tree = |key: &str| serde_json::from_str::<Value>(printed[key].as_str().unwrap()).unwrap();
        let (old, new) = (tree("old"), tree("new"));
        if *on_cluster && !new["cluster"].is_null() {
            assert_eq!(new["cluster"], CLUSTER, "{sql}");
        }
        assert_eq!(old["cluster"].as_str(), description.on_cluster.as_deref(), "{sql}");

        // A name is a string in some trees and an object in others.
        let name = |value: &Value| -> Option<String> {
            let text = value.as_str().or(value["name"].as_str())?;
            Some(text.to_owned()).filter(|t| !t.is_empty())
        };
        let plain = |name: &Name| match name {
            Name::Plain(name) => Some(name.clone()),
            Name::Parameter(_) => None,
        };
        if description.targets.len() == 1 && old["type"] != "RenameQuery" || description.kind == Kind::System {
            let named: Vec<_> = (description.targets.iter())
                .flat_map(|t| t.database.iter().chain([&t.name]))
                .filter_map(plain)
                .collect();
            let mut printed = vec![&old["database"], &old["table"], &old["target_function"]];
            // `SYSTEM FLUSH LOGS a, b.c`
            for table in old["tables"].as_array().into_iter().flatten() {
                printed.extend([&table["database"], &table["table"]]);
            }
            let printed: Vec<_> = printed.into_iter().filter_map(name).collect();
            assert_eq!(printed, named, "{sql}");
        }
        if let Some(exists) = old["if_not_exists"].as_bool().filter(|_| description.commands.is_empty()) {
            assert_eq!(exists, description.if_not_exists, "{sql}");
        }
        if let Some(exists) = old["if_exists"].as_bool().filter(|_| description.commands.is_empty()) {
            assert_eq!(exists, description.if_exists, "{sql}");
        }
        if let Some(commands) = old["command_list"]["children"].as_array() {
            assert_eq!(commands.len(), description.commands.len(), "{sql}");
            for (command, ours) in commands.iter().zip(&description.commands) {
                assert_eq!(command["if_exists"].as_bool().unwrap_or_default(), ours.if_exists, "{sql}");
                assert_eq!(command["if_not_exists"].as_bool().unwrap_or_default(), ours.if_not_exists, "{sql}");
                // `ADD_COLUMN` and `AddColumn`.
                let kind = command["command_type"].as_str().unwrap().replace('_', "").to_lowercase();
                let ours = format!("{:?}", ours.kind).to_lowercase();
                let same = kind == ours
                    || kind.replace("database", "") == ours
                    || ours.replace("clear", "drop") == kind
                    || ours.replace("detach", "drop") == kind
                    || (ours == "attachpartitionfrom" && kind == "replacepartition" && command["replace"] == false)
                    || (ours.ends_with("freeze") && kind.starts_with(&ours));
                assert!(same, "{sql}: {kind} is not {ours}");
            }
        }
    }
}

/// Tries the clause between all words of the SYSTEM commands that are said not to take it.
#[test]
#[ignore = "needs Docker"]
fn servers_refuse_the_clause_where_we_do() {
    let script = script("system");
    for version in VERSIONS {
        let mut rows = Vec::new();
        for statement in split(&script).unwrap() {
            let refused = statement.with_on_cluster("other") == Err(RewriteError::NoSuchClause);
            if refused && is_known(&script, statement.span.start, version) {
                let sql = statement.text;
                let ends = sql.match_indices(' ').map(|(i, _)| i).chain([sql.len()]);
                rows.extend(ends.map(|i| [&sql[..i], " ON CLUSTER other", &sql[i..]].concat()));
            }
        }
        assert!(rows.len() > 30, "only {} on {version}", rows.len());
        let rows: Vec<Value> = rows.iter().enumerate().map(|(id, sql)| json!({"id": id, "old": sql})).collect();
        for (sent, printed) in rows.iter().zip(evaluate(version, "formatQuerySingleLineOrNull(old) AS old", &rows)) {
            assert!(printed["old"].is_null(), "ClickHouse {version} takes {sent}");
        }
    }
}

/// `a;b` is a syntax error unless the server takes it for a row.
#[test]
#[ignore = "needs Docker"]
fn the_server_finds_rows_where_we_do() {
    let insert = |(id, insert): (usize, &&str)| json!({"id": id, "old": format!("{insert} FORMAT TSV\na;b\n")});
    let mut rows: Vec<Value> = BEFORE_ROWS.iter().enumerate().map(insert).collect();
    rows.push(insert((rows.len(), &"INSERT INTO mail SELECT 1")));
    let mut printed = evaluate(NEWEST, "formatQuerySingleLineOrNull(old) AS old", &rows);
    assert!(printed.pop().unwrap()["old"].is_null(), "a query ends at the format");
    for (sent, printed) in rows.iter().zip(printed) {
        assert!(!printed["old"].is_null(), "rejected: {sent}");
    }
}

/// `clickhouse format` cuts scripts itself. It must find the same statements.
#[test]
#[ignore = "needs Docker"]
fn splits_like_the_server() {
    // `data` is left out, since the tool refuses rows.
    for name in ["access", "alter", "create", "drop", "other", "system"] {
        // What the newest server no longer knows is on one line, below such a comment.
        let mut script = script(name);
        while let Some(start) = script.find("-- until ") {
            let end = script[start..].match_indices('\n').nth(1).unwrap().0;
            script.replace_range(start..=start + end, "");
        }
        let format = |sql: &str| clickhouse(NEWEST, &["format", "--multiquery", "--oneline"], sql);
        let whole = format(&script);
        let pieces: String = split(&script).unwrap().iter().map(|s| format!("{}\n;\n", s.text)).collect();
        let pieces = format(&pieces);
        assert_eq!(whole.matches(";\n").count(), split(&script).unwrap().len(), "{name}");
        assert_eq!(whole, pieces, "{name}");
    }
}

/// Runs a script whole, and again cut into statements. Both must store the same rows.
#[test]
#[ignore = "needs Docker"]
fn stores_the_same_rows_whole_and_in_pieces() {
    const SCRIPT: &str = "CREATE TABLE t (n UInt32, s String) ENGINE = Memory;
CREATE TABLE mail (`from` String, to String) ENGINE = Memory;
CREATE TABLE names (`from` String) ENGINE = Memory;
CREATE TABLE blank (a String, b String) ENGINE = Memory;
CREATE TABLE gone (a Int8) ENGINE = Memory;
INSERT INTO t VALUES (1, 'a;b'),
 (2, 'it''s; \\'; --');
INSERT INTO t FORMAT Values (3, ';'), (4, 'x''; y');
INSERT INTO t FORMAT JSONEachRow {\"n\": 5, \"s\": \"a; -- b\"}
{\"n\": 6, \"s\": \"it's /* \"}

INSERT INTO t FORMAT CSV
7,\"a; b\"
8,/* no;x

INSERT INTO t SETTINGS input_format_null_as_default = 1 FORMAT CSV
9,last

INSERT INTO mail (from, to) FORMAT TSV
ann\thi;SHOW TABLES
bob\tx; y

INSERT INTO names (from) FORMAT TSV
ann

DROP TABLE gone;
INSERT INTO blank FORMAT TSV
\t
";
    const ROWS: &str = "SELECT n, s FROM t ORDER BY n FORMAT TSV;
SELECT * FROM mail ORDER BY to FORMAT TSV;
SELECT * FROM names FORMAT TSV;
SELECT 'blank', hex(a), hex(b) FROM blank FORMAT TSV;
SHOW TABLES;";
    let statements = split(SCRIPT).unwrap();
    assert_eq!(statements.len(), 14);
    let mut pieces: Vec<&str> = statements.iter().map(|s| s.text).collect();
    pieces.push(ROWS);
    for version in VERSIONS {
        let whole = run_files(version, &[SCRIPT, ROWS]);
        assert!(whole.contains("ann\thi;SHOW TABLES\nbob\tx; y\nann\nblank\t\t\nblank\n"), "{version}: {whole}");
        assert!(!whole.contains("gone"), "ClickHouse {version}: {whole}");
        assert_eq!(whole.lines().count(), 17, "ClickHouse {version}: {whole}");
        assert_eq!(whole, run_files(version, &pieces), "ClickHouse {version}");
    }
}

/// `RETURNING` holds a query, but the rows still come from the script.
#[test]
#[ignore = "needs Docker"]
fn stores_the_same_rows_with_returning() {
    const SCRIPT: &str = "CREATE TABLE t (s String) ENGINE = Memory;
INSERT INTO t RETURNING (SELECT count() FROM t) FORMAT TSV
a;SHOW TABLES
b

INSERT INTO t VALUES ('c');
SELECT * FROM t ORDER BY s FORMAT TSV;";
    let pieces: Vec<&str> = split(SCRIPT).unwrap().iter().map(|s| s.text).collect();
    assert_eq!(run_files(NEWEST, &[SCRIPT]), "2\na;SHOW TABLES\nb\nc\n");
    assert_eq!(run_files(NEWEST, &pieces), "2\na;SHOW TABLES\nb\nc\n");
}

/// Parsing is not enough: the server may refuse the clause later, or fail to read its own queue.
#[test]
#[ignore = "needs Docker"]
fn rewrites_run_on_a_cluster() {
    let script = script("cluster");
    for version in VERSIONS {
        let server = Server::start(version);
        for statement in split(&script).unwrap() {
            if is_known(&script, statement.span.start, version) {
                let sql = statement.with_on_cluster("c").unwrap();
                // One line for each node.
                let hosts = server.run(&sql).unwrap_or_else(|e| panic!("ClickHouse {version}: {sql}: {e}"));
                assert!(hosts.starts_with("localhost\t9000\t0\t"), "ClickHouse {version}: {sql}: {hosts}");
            }
        }
        assert_eq!(server.run("SELECT count() FROM system.databases WHERE name = 'shop'").unwrap(), "0\n");
    }
}

#[test]
#[ignore = "needs Docker"]
fn the_server_refuses_the_clause_when_it_runs() {
    let server = Server::start(NEWEST);
    server.run("CREATE TABLE t (a Int8) ENGINE = MergeTree PARTITION BY a ORDER BY a").unwrap();
    for (sql, before, reason) in [
        ("ALTER TABLE t ATTACH PARTITION 1", "", "Unsupported type of ALTER"),
        ("ALTER TABLE t FETCH PARTITION 1 FROM '/x'", "", "Unsupported type of ALTER"),
        ("CREATE TABLE u CLONE AS t", "", "CLONE AS is not supported with ON CLUSTER"),
        ("CREATE TEMPORARY TABLE x (a Int8)", "", "Temporary objects"),
        ("CREATE TEMPORARY VIEW x AS SELECT 1", "", "Temporary objects"),
        ("DROP TEMPORARY TABLE x", "CREATE TEMPORARY TABLE x (a Int8);", "Temporary objects"),
        ("TRUNCATE TEMPORARY TABLE x", "CREATE TEMPORARY TABLE x (a Int8);", "Temporary objects"),
        ("ALTER TEMPORARY TABLE x ADD COLUMN b Int8", "CREATE TEMPORARY TABLE x (a Int8);", "does not exist"),
        ("INSERT INTO t VALUES (1)", "", "Syntax error"),
    ] {
        let refused = split(sql).unwrap()[0].with_on_cluster("c");
        assert!(matches!(refused, Err(RewriteError::Refused(_))), "{sql}: {refused:?}");
        // The clause goes after the name, which is the fourth word if there is a `TEMPORARY`.
        let words = if sql.contains("TEMPORARY") { 4 } else { 3 };
        let at = sql.match_indices(' ').nth(words - 1).map_or(sql.len(), |(at, _)| at);
        let sent = [before, &sql[..at], " ON CLUSTER c", &sql[at..]].concat();
        let error = server.run(&sent).unwrap_err();
        assert!(error.contains(reason), "{sent}: {error}");
    }
}

/// Others read names and strings with `Tokens`, so they must get what the server gets.
#[test]
#[ignore = "needs Docker"]
fn quoted_text_means_the_same() {
    const TEXTS: [&str; 22] = [
        "'it''s'",
        r"'it\'s'",
        r"'a\\'",
        r"'\n\t\r\b\f\a\v\e'",
        r"'\x41\x7a'",
        r"'\N'",
        r"'\0'",
        r"'100\%'",
        r"'\_x'",
        r"'\q'",
        r"'\/'",
        "'é日'",
        "'\"`'",
        "''",
        "'''  '''",
        "$$a'b\\n$$",
        "$tag$ $$ 'x' $tag$",
        "'a\nb'",
        "'--x'",
        "'/*'",
        r"'\\\\'",
        r"'\''''",
    ];
    const NAMES: [&str; 10] =
        ["`a``b`", r"`c\`d`", "\"e\"\"f\"", r#""g\"h""#, "`i''j`", r"`k\'l`", r"`m\\`", r"`\x41n`", "`é o`", "from"];
    for version in VERSIONS {
        let strings: Vec<String> = TEXTS.iter().enumerate().map(|(n, text)| format!("{text} AS s{n}")).collect();
        let sql = format!("SELECT {}", strings.join(", "));
        let printed = clickhouse(version, &["local", "--output-format", "JSONEachRow", "--query", &sql], "");
        let printed: Value = serde_json::from_str(&printed).unwrap();
        for (n, text) in TEXTS.iter().enumerate() {
            let ours = Tokens::of(text).string(0);
            assert_eq!(printed[format!("s{n}")].as_str(), ours.as_deref(), "ClickHouse {version}: {text}");
        }
        let sql = format!("SELECT {}", NAMES.map(|name| format!("1 AS {name}")).join(", "));
        let printed = clickhouse(version, &["local", "--output-format", "JSONEachRow", "--query", &sql], "");
        let printed: Value = serde_json::from_str(&printed).unwrap();
        for name in NAMES {
            let ours = Tokens::of(name).name(0).unwrap();
            assert_eq!(printed[&ours], 1, "ClickHouse {version}: {name} is not {ours:?} in {printed}");
        }
    }
}
