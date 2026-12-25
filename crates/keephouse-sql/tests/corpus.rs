//! What the crate says about every statement in `tests/corpus`, and about scripts it must refuse.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "tests")]

mod common;

use std::fmt::Write;

use keephouse_sql::{Description, Kind, LexError, Lexer, Name, ObjectName, Statement, Token, TokenKind, split};

fn name(name: &Name) -> String {
    match name {
        Name::Plain(text) => text.clone(),
        Name::Parameter(text) => format!("{{{text}}}"),
    }
}

fn object(object: &ObjectName) -> String {
    match &object.database {
        Some(database) => format!("[{}].[{}]", name(database), name(&object.name)),
        None => format!("[{}]", name(&object.name)),
    }
}

fn describe(d: &Description) -> String {
    let mut out = format!("{:?}", d.kind);
    d.targets.iter().for_each(|t| out += &format!(" {}", object(t)));
    if !d.new_names.is_empty() {
        out += " ->";
        d.new_names.iter().for_each(|t| out += &format!(" {}", object(t)));
    }
    for (flag, word) in [
        (d.or_replace, "or_replace"),
        (d.temporary, "temporary"),
        (d.if_exists, "if_exists"),
        (d.if_not_exists, "if_not_exists"),
    ] {
        out += &if flag { format!(" {word}") } else { String::new() };
    }
    out += &d.engine.as_ref().map(|e| format!(" engine={e}")).unwrap_or_default();
    out += &d.on_cluster.as_ref().map(|c| format!(" cluster={c}")).unwrap_or_default();
    for c in &d.commands {
        out += &format!("\n    {:?}", c.kind);
        out += &c.name.as_ref().map(|n| format!(" [{}]", name(n))).unwrap_or_default();
        out += &c.new_name.as_ref().map(|n| format!(" -> [{}]", name(n))).unwrap_or_default();
        out += if c.if_exists { " if_exists" } else { "" };
        out += if c.if_not_exists { " if_not_exists" } else { "" };
    }
    if !d.reads.sources.is_empty() || !d.reads.unclear.is_empty() {
        out += "\n    reads";
        d.reads.sources.iter().for_each(|s| out += &format!(" {}", object(&s.name)));
        out += if d.reads.unclear.is_empty() { "" } else { " and what is unclear" };
    }
    out
}

/// The changed part of the text in `<<` and `>>`, with a little of what is around it.
fn rewrite(statement: &Statement<'_>) -> String {
    let new = match statement.with_on_cluster("new") {
        Ok(new) => new,
        Err(error) => return error.to_string(),
    };
    let old = statement.text;
    let start = new.find("ON CLUSTER 'new'").map_or_else(|| new.find("'new'").unwrap(), |n| n - 1);
    let start = if old.starts_with(&new[..start]) { start } else { new.find("'new'").unwrap() };
    let end = start + new[start..].find("'new'").unwrap() + 5;
    let before: String = new[..start].chars().rev().take(20).collect::<Vec<_>>().into_iter().rev().collect();
    let after: String = new[end..].chars().take(20).collect();
    format!("{before}<<{}>>{after}", &new[start..end]).replace('\n', "\\n")
}

fn report(script: &str) -> String {
    let mut out = String::new();
    for statement in split(script).unwrap() {
        let head: String = statement.text.replace('\n', "\\n").chars().take(100).collect();
        writeln!(out, "{}:{} {head}", statement.line, statement.column).unwrap();
        writeln!(out, "  {}", describe(&statement.describe())).unwrap();
        for (name, kind) in statement.parameters() {
            writeln!(out, "  parameter {name}: {kind}").unwrap();
        }
        if let Some(rows) = statement.inline_data.clone() {
            writeln!(out, "  rows {:?}", &statement.text[rows]).unwrap();
        }
        writeln!(out, "  {}\n", rewrite(&statement)).unwrap();
    }
    out
}

#[test]
fn corpus() {
    for name in common::SCRIPTS {
        insta::assert_snapshot!(name, report(&common::script(name)));
    }
}

#[test]
fn refuses_to_guess() {
    let mut out = String::new();
    for script in [
        "SELECT 1;\n  SELECT 'it''s",
        "SELECT `a",
        "SELECT \"a",
        "SELECT \u{2018}a",
        "SELECT 1; /* a /* b */ ; SELECT 2",
        "SELECT $a$ x; $b$",
        "SELECT $$ x",
        "SELECT (1; SELECT 2)",
        "SELECT [1)",
        "SELECT 1)",
        "SELECT (1",
        "SELECT 1.5abc",
        "SELECT 1 # 2\n; SELECT 1 #2",
        "SELECT 1\\G",
        "INSERT INTO t FORMAT CSV;\n1,2\n",
        "INSERT INTO t FORMAT CSV\n\n1,2\n",
        "INSERT INTO t FORMAT JSONEachRow {\"a\":1};\nSELECT 2;",
        "INSERT INTO t FORMAT CSV\n1,2\n3,4 ; \n\nSELECT 2;",
        "EXPLAIN AST INSERT INTO t FORMAT CSV\n1;\n",
        "WITH 1 AS q INSERT INTO t SELECT * FROM input('a Int8') FORMAT CSV\n1;\n",
        "INSERT INTO t FORMAT TSV\nabc; -- seed\nINSERT INTO n VALUES (1)",
        "INSERT INTO t FORMAT TSV\nabc; /* seed */ INSERT INTO n VALUES (1)",
        "INSERT INTO t FORMAT TSV\nabc; # seed\n",
        "INSERT INTO t FORMAT TSV\nabc; // seed\n",
        "INSERT INTO t FORMAT TSV\nabc; #! seed\n",
        "INSERT INTO t FORMAT TSV\nabc;INSERT INTO n VALUES (1)\n",
        "INSERT INTO mail (from, to) FORMAT TSV\nann\thi;drop TABLE keep\n",
        "INSERT INTO t FORMAT CSV\n\"a; b\"; DROP TABLE keep",
        "INSERT INTO t FORMAT CSV\n5\" pipe; -- seed\n",
        "INSERT INTO t FORMAT TSV\n\n\t\t\n",
        "INSERT INTO t FORMAT {f:Identifier}\n1;2\n",
        "INSERT INTO t FUTURE CLAUSE FORMAT CSV\n1;2\n",
        "INSERT INTO t VALUES (1) FORMAT CSV\n1;2\n",
        "EXPLAIN AST EXPLAIN AST INSERT INTO t FORMAT CSV\n1;2\n",
        "EXECUTE AS ann INSERT INTO t FORMAT CSV\n1;2\n",
        "INSERT INTO t SELECT a FROM input('a Int8') and FORMAT CSV\n1;2\n",
        "INSERT INTO FUNCTION file('x') PARTITION BY a AND from FORMAT CSV\n1;2\n",
        "INSERT INTO t SELECT 1 FORMAT CSV\n1;2\n",
        "INSERT INTO t FROM INFILE 'x' FORMAT CSV\n1;2\n",
        "INSERT INTO a SELECT 1 PARALLEL WITH INSERT INTO b FORMAT CSV\n1;2\n",
    ] {
        writeln!(out, "{script:?}\n  {}\n", split(script).unwrap_err()).unwrap();
    }
    insta::assert_snapshot!(out);
}

/// The rows of each statement.
fn rows(script: &str) -> Vec<Option<String>> {
    split(script).unwrap().iter().map(|s| s.inline_data.clone().map(|r| s.text[r].to_owned())).collect()
}

fn some(text: &str) -> Option<String> {
    Some(text.to_owned())
}

/// Rows that were taken for SQL would run as statements.
#[test]
fn rows_are_found_after_names_that_look_like_keywords() {
    for insert in common::BEFORE_ROWS {
        let script = format!("{insert} FORMAT TSV\na;b\n\nSELECT 2");
        assert_eq!(rows(&script), [some("a;b\n"), None], "{insert}");
    }
}

#[test]
fn semicolons_can_be_data() {
    for row in ["a;b", "a; b", ";;a", "{\"a\": \"x; -- y\"}", "1,\"x; DROP TABLE y\"", "x; dropped", "&amp;#1"] {
        let script = format!("INSERT INTO t FORMAT TSV\n{row}\n");
        assert_eq!(rows(&script), [Some(format!("{row}\n"))]);
    }
}

#[test]
fn rows_end_at_a_blank_line() {
    assert_eq!(rows("INSERT INTO t FORMAT CSV\n1\n2\n\nSELECT 2"), [some("1\n2\n"), None]);
    assert_eq!(rows("INSERT INTO t FORMAT CSV\r\n1\r\n\r\nSELECT 2"), [some("1\r\n"), None]);
    assert_eq!(rows("INSERT INTO t FORMAT CSV \t\n 1\n"), [some(" 1\n")]);
    assert_eq!(rows("INSERT INTO t FORMAT CSV 1,'"), [some("1,'")]);
    assert_eq!(rows("INSERT INTO t FORMAT CSV\u{c}\n1\n"), [some("1\n")]);
    // Empty strings are rows too.
    assert_eq!(rows("INSERT INTO t FORMAT TSV\n\t\t\n"), [some("\t\t\n")]);
    assert_eq!(rows("INSERT INTO t FORMAT TSV\n \n\nSELECT 2"), [some(" \n"), None]);
    // The rows can come from elsewhere.
    for end in ["", " ", "\n", " \r\n", "\r\n\r\n", "\n\n\n"] {
        assert_eq!(rows(&format!("INSERT INTO t FORMAT CSV{end}")), [None], "{end:?}");
    }
    // These do not take rows from the script.
    assert_eq!(rows("INSERT INTO t SELECT 1 FORMAT CSV\n; SELECT 2"), [None, None]);
    assert_eq!(rows("INSERT INTO t FROM INFILE 'x' FORMAT CSV\n; SELECT 2"), [None, None]);
    assert_eq!(rows("SELECT * FROM input('a Int8') FORMAT CSV\n; SELECT 2"), [None, None]);
    // Here `format` is a column.
    for query in [
        "SELECT format FROM input('format Int8') WHERE format AND 1",
        "SELECT a, format FROM input('format Int8') WHERE a, format AND 1",
        "SELECT format FROM format WHERE a.format AND 1 ORDER BY format DESC",
        "SELECT * FROM x JOIN format USING a",
        "SELECT a, NOT format AND 1",
        "SELECT a, CASE format WHEN 1 THEN 2 END",
        "SELECT a + INTERVAL format DAY",
        "SELECT a FROM x WHERE (format AND 1)",
    ] {
        assert_eq!(rows(&format!("INSERT INTO t {query}\n; SELECT 2")), [None, None], "{query}");
    }
    // The rows come from a query or a file.
    for query in [
        "SELECT input FROM x FORMAT CSV",
        "(SELECT 1) FORMAT CSV",
        "((WITH 1 AS a SELECT a)) FORMAT CSV",
        "SETTINGS a = 1 SELECT 1 FORMAT CSV",
        "FROM INFILE 'x' SELECT * FROM input('a Int8') FORMAT CSV",
        "FROM INFILE 'x' FORMAT CSV SETTINGS a = 1",
    ] {
        assert_eq!(rows(&format!("INSERT INTO t {query}\n; SELECT 2")), [None, None], "{query}");
    }
    assert_eq!(rows("INSERT INTO FUNCTION f() PARTITION BY a SELECT 1 FORMAT CSV\n; SELECT 2"), [None, None]);
    assert_eq!(rows("EXPLAIN INSERT INTO t SELECT 1 FORMAT Null FORMAT TSV; SELECT 2"), [None, None]);
    assert_eq!(rows("INSERT INTO shop.format VALUES (1); INSERT INTO format VALUES (2)"), [None, None]);
}

/// An operator who does what these say must not end up with rows that are stored twice.
#[test]
fn refusals_give_safe_advice() {
    let refusal = |sql: &str| split(sql).unwrap()[0].with_on_cluster("c").unwrap_err().to_string();
    for sql in ["ALTER TABLE t ATTACH PARTITION 1", "ALTER TABLE t ON CLUSTER d ATTACH PART 'x'"] {
        assert!(refusal(sql).ends_with("run it on one replica of each shard"), "{}", refusal(sql));
    }
    let sql = "ALTER TABLE t FETCH PARTITION 1 FROM '/x', ATTACH PARTITION 1";
    assert!(refusal(sql).ends_with("run it on one replica of each shard"));
    let sql = "ALTER TABLE t FETCH PARTITION 1 FROM '/x'";
    assert!(refusal(sql).ends_with("run it on the one replica that will attach them"));
    let sql = "CREATE TABLE a CLONE AS b";
    assert!(refusal(sql).ends_with("then copy the rows on one replica of each shard"));
    for sql in ["INSERT INTO t SELECT 1", "WITH 1 AS q INSERT INTO t SELECT q"] {
        assert!(refusal(sql).ends_with("run the INSERT on one replica and not on each node"));
    }
    for sql in ["SELECT 1", "SET a = 1", "USE d", "SYSTEM STOP VIEWS"] {
        assert!(!refusal(sql).contains("each node"), "{}", refusal(sql));
    }
}

#[test]
fn places_are_counted_in_characters() {
    let script = "SELECT 'é日', 1;\n/* 日本 */ SELECT 2; SELECT 'ü' + )";
    let error = split(script).unwrap_err();
    assert_eq!((error.line, error.column), (2, 33), "{error}");
    let statements = split(&script[..script.rfind("SELECT").unwrap()]).unwrap();
    assert_eq!((statements[1].line, statements[1].column), (2, 10));
}

#[test]
fn numbers_end_where_the_server_ends_them() {
    let words = |text: &'static str| {
        let tokens = Lexer::new(text).filter(Token::is_significant);
        tokens.map(|t| (&text[t.start..t.end], t.kind)).collect::<Vec<_>>()
    };
    use TokenKind::{BareWord, Dot, Error, Number, Operator};
    // Elements of a tuple, not the number 1.2.
    assert_eq!(words("x.1.2"), [("x", BareWord), (".", Dot), ("1", Number), (".", Dot), ("2", Number)]);
    assert_eq!(words("x.1e2"), [("x", BareWord), (".", Dot), ("1e2", BareWord)]);
    assert_eq!(words("(a).1")[3..], [(".", Dot), ("1", Number)]);
    assert_eq!(words("{a}.1")[3..], [(".1", Number)]);
    assert_eq!(words("1.2"), [("1.2", Number)]);
    assert_eq!(words("-.5e-3"), [("-", Operator), (".5e-3", Number)]);
    assert_eq!(words("1_000 0x1F_f.8p1 0b101"), [("1_000", Number), ("0x1F_f.8p1", Number), ("0b101", Number)]);
    assert_eq!(words("2024_events"), [("2024_events", BareWord)]);
    assert_eq!(words("1.5abc"), [("1.5abc", Error(LexError::BadNumber))]);
}

#[test]
fn empty_statements_are_skipped() {
    let texts = |script| split(script).unwrap().iter().map(|s| s.text).collect::<Vec<_>>();
    assert_eq!(texts(";;SELECT 1;;;\n;SELECT 2 ;; -- the end"), ["SELECT 1", "SELECT 2"]);
    assert!(texts("-- nothing; here\n/* or; here */\n# nor; here\n;;; ;").is_empty());
    assert!(texts("").is_empty());
}

#[test]
fn unknown_syntax_is_other() {
    for sql in [
        "SHOW TABLES",
        "DROP TABLE t FUTURE CLAUSE",
        "DROP SOMETHING t",
        "DROP TABLE 't'",
        "DROP TABLE a ON CLUSTER c ON CLUSTER d",
        "DROP TABLE a ON CLUSTER {c:Identifier}",
        "CREATE SOMETHING t",
        "CREATE TABLE",
        "CREATE TABLE ``",
        r"CREATE TABLE `\xff`",
        "CREATE WINDOW VIEW v AS SELECT 1",
        "CREATE TEMPORARY DATABASE d",
        "REPLACE VIEW v AS SELECT 1",
        "CREATE TABLE a (x Int8) ENGINE = Null PARALLEL WITH CREATE TABLE b (x Int8) ENGINE = Null",
        "TRUNCATE TABLE a, b",
        "DETACH TABLE a, b",
        "CREATE DEFINER = u TABLE t (a Int8) ENGINE = Null",
        "ALTER TABLE t",
        "ALTER TABLE t FUTURE COLUMN a",
        "ALTER TABLE t DROP COLUMN a, FUTURE COLUMN b",
        "ALTER TABLE t DROP COLUMN a,",
        // The server reads the comma as part of the settings and then fails on the rest.
        "ALTER TABLE t MODIFY SETTING a = 1, DROP COLUMN b",
        "ALTER TABLE t (DROP COLUMN a, DROP COLUMN b)",
        "ALTER DATABASE d ADD COLUMN a Int8",
        "ALTER VIEW v DROP COLUMN a",
        "SYSTEM FUTURE COMMAND ON CLUSTER c",
        "RENAME TABLE a TO b, c",
        "KILL SOMETHING WHERE 1",
        "BACKUP TABLE to TO Disk('a', 'b')",
        "EXECUTE AS ann DROP TABLE t",
        "`DROP` TABLE t",
        "DROP `TABLE` t",
        "DROP TABLE t `ON` CLUSTER c",
        "RENAME TABLE a TO b FUTURE",
        "EXCHANGE TABLES a AND b FUTURE",
        "DROP USER u FUTURE",
        "UNDROP TABLE t FUTURE",
        "USE a b",
        "GRANT ON CLUSTER c SELECT ON t TO u ON CLUSTER d",
        "SET DEFAULT ROLE ON CLUSTER c r TO ann ON CLUSTER d",
        "1",
    ] {
        let statements = split(sql).unwrap();
        assert_eq!(statements[0].describe().kind, Kind::Other, "{sql}");
        assert!(statements[0].with_on_cluster("c").is_err(), "{sql}");
    }
}

#[test]
fn cluster_names_are_quoted() {
    let rewrite = |sql: &str, cluster: &str| split(sql).unwrap()[0].with_on_cluster(cluster).unwrap();
    assert_eq!(rewrite("DROP TABLE t", r"it's\"), r"DROP TABLE t ON CLUSTER 'it\'s\\'");
    assert_eq!(rewrite("DROP TABLE t -- x", "{cluster}"), "DROP TABLE t ON CLUSTER '{cluster}'");
    assert_eq!(
        rewrite("DROP TABLE t/**/ON CLUSTER /*a*/ c /*b*/ SYNC", "d"),
        "DROP TABLE t/**/ON CLUSTER /*a*/ 'd' /*b*/ SYNC"
    );
    // Without the space, 'c''r1' would be one string.
    assert_eq!(rewrite("SYSTEM DROP REPLICA'r1'", "c"), "SYSTEM DROP REPLICA ON CLUSTER 'c' 'r1'");
    assert!(split("DROP TABLE t").unwrap()[0].with_on_cluster("").is_err());
}

#[test]
fn fingerprints_do_not_change_between_releases() {
    let fingerprint = |sql: &str| split(sql).unwrap()[0].fingerprint();
    // Migrations that ran are recognised by these. A new value here breaks every install.
    insta::assert_snapshot!(fingerprint("CREATE TABLE t (a Int8) ENGINE = Memory"), @"c04f0f2388af50473e5e8ffc988e8386e46cd141044bc63411166d248f996225");
    insta::assert_snapshot!(fingerprint("INSERT INTO t FORMAT CSV\n1, 2\n"), @"b0a218a8cc2cb4b37f628aab089844b0959e5e0975406f980419dc853328df1d");

    let base = fingerprint("SELECT a <= 'x  y' FROM t");
    assert_eq!(base, fingerprint("/* 1 */ SELECT\ta<='x  y' -- 2\nFROM t;"));
    for other in [
        "SELECT a <= 'x y' FROM t",
        "select a <= 'x  y' FROM t",
        "SELECT a < = 'x  y' FROM t",
        "SELECT a <= 'x  y' FROMt",
        "SELECT `a` <= 'x  y' FROM t",
    ] {
        assert_ne!(base, fingerprint(other), "{other}");
    }
    assert_ne!(fingerprint("INSERT INTO t FORMAT CSV\n1,2\n"), fingerprint("INSERT INTO t FORMAT CSV\n1, 2\n"));
}
