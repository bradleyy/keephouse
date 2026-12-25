//! What the crate says about columns, defaults, TTL rules and the origin of a table, compared with
//! real servers.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "tests")]

mod common;

use std::collections::BTreeMap;
use std::fmt::Write;

use common::script;
use common::server::{Server, VERSIONS, evaluate, parses};
use keephouse_sql::{
    Column, ConditionError, CreateAs, DefaultKind, Description, Kind, Name, Object, ObjectName, TtlKind, TtlRule, split,
};
use serde_json::{Value, json};

fn plain(name: &Name) -> &str {
    match name {
        Name::Plain(text) | Name::Parameter(text) => text,
    }
}

fn dotted(name: &ObjectName) -> String {
    name.database.iter().chain([&name.name]).map(plain).collect::<Vec<_>>().join(".")
}

fn short_column(column: &Column) -> String {
    let mut out = plain(&column.name).to_owned();
    out += &column.type_name.as_ref().map(|name| format!(" <{name}>")).unwrap_or_default();
    out += column.null.map_or("", |null| if null { " null" } else { " not null" });
    if let Some(default) = &column.default {
        out += &format!(" {:?} <{}>", default.kind, default.expression.as_deref().unwrap_or_default());
    }
    out += &column.ttl.as_ref().map(|ttl| format!(" ttl <{ttl}>")).unwrap_or_default();
    out
}

fn short_rules(rules: &[TtlRule]) -> String {
    rules.iter().map(|rule| format!("{:?} <{}>", rule.kind, rule.expression)).collect::<Vec<_>>().join(", ")
}

#[test]
fn states() {
    let mut out = String::new();
    for statement in split(&script("states")).unwrap() {
        let d = statement.describe();
        writeln!(out, "{}", statement.text).unwrap();
        for (flag, word) in [(d.populate, "populate"), (d.refresh, "refresh"), (d.deduplicate, "deduplicate")] {
            out += &if flag { format!("    {word}\n") } else { String::new() };
        }
        out += &d.create_as.map(|from| format!("    as {from:?}\n")).unwrap_or_default();
        out += &d.to.map(|to| format!("    to {}\n", dotted(&to))).unwrap_or_default();
        match d.columns {
            Some(columns) => columns.iter().for_each(|c| out += &format!("    column {}\n", short_column(c))),
            None => out += "    columns unclear\n",
        }
        match d.ttl.as_deref() {
            Some([]) => {}
            Some(rules) => out += &format!("    ttl {}\n", short_rules(rules)),
            None => out += "    ttl unclear\n",
        }
        for command in &d.commands {
            out += &format!("    {:?}", command.kind);
            out += &command.column.as_ref().map(|c| format!(" column {}", short_column(c))).unwrap_or_default();
            out += &command.ttl.as_ref().map(|rules| format!(" ttl {}", short_rules(rules))).unwrap_or_default();
            out += &command.updates.as_ref().map(|names| format!(" updates {names:?}")).unwrap_or_default();
            out += &command.table.as_ref().map(|table| format!(" table {}\n", dotted(table))).unwrap_or("\n".into());
        }
    }
    insta::assert_snapshot!(out);
}

/// `parseQueryToJSON` came after 26.3. So the next version gets what 26.3 prints after it has parsed the text.
fn trees(version: &str, statements: &[String]) -> Vec<Value> {
    let ask = |version: &str, select: &str, statements: &[String]| -> Vec<String> {
        let rows: Vec<Value> = statements.iter().enumerate().map(|(id, sql)| json!({"id": id, "old": sql})).collect();
        let printed = evaluate(version, &format!("{select}(old) AS old"), &rows);
        printed.iter().map(|printed| printed["old"].as_str().unwrap().to_owned()).collect()
    };
    let printed = if version == VERSIONS[0] {
        ask(VERSIONS[1], "parseQueryToJSON", &ask(version, "formatQuerySingleLine", statements))
    } else {
        ask(version, "parseQueryToJSON", statements)
    };
    printed.iter().map(|tree| serde_json::from_str(tree).unwrap()).collect()
}

/// The trees that the server makes of expressions, types and column lists.
struct Trees {
    of: BTreeMap<String, Value>,
}

impl Trees {
    fn new(version: &str, wanted: impl Iterator<Item = String>) -> Self {
        let wanted: Vec<String> = wanted.collect::<std::collections::BTreeSet<_>>().into_iter().collect();
        let good = parses(version, &wanted);
        let bad: Vec<_> = wanted.iter().zip(&good).filter(|(_, good)| !**good).collect();
        assert!(bad.is_empty(), "ClickHouse {version} does not parse what we cut out: {bad:?}");
        let trees = trees(version, &wanted);
        Self { of: wanted.into_iter().zip(trees).collect() }
    }

    fn expression(&self, text: &str) -> &Value {
        &self.of[&expression(text)]["list_of_selects"]["children"][0]["select"]["children"][0]
    }

    fn type_name(&self, text: &str) -> &Value {
        &self.of[&type_name(text)]["columns_list"]["columns"]["children"][0]["data_type"]
    }
}

fn expression(text: &str) -> String {
    format!("SELECT {text}")
}

fn type_name(text: &str) -> String {
    format!("CREATE TABLE t (x {text})")
}

fn columns(d: &Description) -> impl Iterator<Item = &Column> {
    d.columns.iter().flatten().chain(d.commands.iter().filter_map(|command| command.column.as_ref()))
}

/// What the server has to parse to compare with `d`.
fn wanted(d: &Description) -> Vec<String> {
    let rules = d.ttl.iter().chain(d.commands.iter().filter_map(|command| command.ttl.as_ref())).flatten();
    let mut out: Vec<String> = rules.map(|rule| expression(&rule.expression)).collect();
    for column in columns(d) {
        let default = column.default.as_ref().and_then(|default| default.expression.as_ref());
        out.extend(default.into_iter().chain(&column.ttl).map(|text| expression(text)));
        out.extend(column.type_name.iter().map(|text| type_name(text)));
    }
    out
}

fn compare_column(ours: &Column, tree: &Value, trees: &Trees) -> bool {
    let kind = ours.default.as_ref().map(|default| match default.kind {
        DefaultKind::Default => "DEFAULT",
        DefaultKind::Materialized => "MATERIALIZED",
        DefaultKind::Alias => "ALIAS",
        DefaultKind::Ephemeral => "EPHEMERAL",
        DefaultKind::AutoIncrement => "AUTO_INCREMENT",
    });
    let default = ours.default.as_ref().and_then(|default| default.expression.as_deref());
    let stated = |key: &str| Some(&tree[key]).filter(|value| !value.is_null());
    // The server makes up a value for `EPHEMERAL` alone.
    let printed_default = stated("default_expression").filter(|_| tree["ephemeral_default"] != true);
    tree["name"] == plain(&ours.name)
        && tree["default_specifier"].as_str().filter(|kind| !kind.is_empty()) == kind
        && printed_default == default.map(|text| trees.expression(text))
        && stated("data_type") == ours.type_name.as_deref().map(|text| trees.type_name(text))
        && stated("ttl") == ours.ttl.as_deref().map(|text| trees.expression(text))
        && stated("null_modifier").and_then(Value::as_bool) == ours.null
}

fn compare_rules(ours: &[TtlRule], tree: &Value, trees: &Trees) -> bool {
    let printed = tree["children"].as_array().map(Vec::as_slice).unwrap_or_default();
    printed.len() == ours.len()
        && printed.iter().zip(ours).all(|(tree, ours)| {
            let kind = match (tree["mode"].as_str().unwrap(), tree["destination_type"].as_str().unwrap()) {
                ("MOVE", "DISK") => TtlKind::ToDisk,
                ("MOVE", "VOLUME") => TtlKind::ToVolume,
                ("DELETE", _) => TtlKind::Delete,
                ("GROUP_BY", _) => TtlKind::GroupBy,
                ("RECOMPRESS", _) => TtlKind::Recompress,
                other => panic!("{other:?}"),
            };
            ours.kind == kind && tree["ttl_expr"] == *trees.expression(&ours.expression)
        })
}

fn names(tree: &Value) -> Vec<&str> {
    let list = tree["children"].as_array().map(Vec::as_slice).unwrap_or_default();
    list.iter().map(|one| one["column_name"].as_str().unwrap()).collect()
}

fn from_tree(tree: &Value, database: &str, table: &str) -> Option<String> {
    let text = |key: &str| tree[key].as_str().filter(|text| !text.is_empty());
    text(table).map(|name| text(database).map(|db| format!("{db}.")).unwrap_or_default() + name)
}

#[test]
#[ignore = "needs Docker"]
fn syntax_trees_state_the_same() {
    for version in VERSIONS {
        let mut statements = Vec::new();
        for name in ["states", "create", "alter"] {
            let script = script(name);
            let texts: Vec<String> = split(&script).unwrap().iter().map(|s| s.text.to_owned()).collect();
            let good = parses(version, &texts);
            let bad: Vec<_> = texts.iter().zip(&good).filter(|(_, good)| !**good).collect();
            // 26.3 has no COMMENT after a query, and no NULL after a type in an ALTER.
            let most = if version == VERSIONS[0] { 2 } else { 0 };
            assert!(name != "states" || bad.len() <= most, "ClickHouse {version}: {bad:?}");
            statements.extend(texts.into_iter().zip(good).filter(|(_, good)| *good).map(|(text, _)| text));
        }
        let described: Vec<(String, Description)> = statements
            .into_iter()
            .map(|sql| (split(&sql).unwrap()[0].describe(), sql))
            .map(|(d, sql)| (sql, d))
            // The server cannot print the arguments of this type.
            .filter(|(sql, _)| !sql.contains("JSON("))
            .filter(|(_, d)| match d.kind {
                Kind::Create(o) | Kind::Attach(o) => {
                    ["Table", "View", "MaterializedView"].contains(&format!("{o:?}").as_str())
                }
                Kind::Alter(_) | Kind::Update | Kind::Optimize => true,
                _ => false,
            })
            .collect();
        assert!(described.len() > 170, "{}", described.len());
        let trees = Trees::new(version, described.iter().flat_map(|(_, d)| wanted(d)));
        let texts: Vec<String> = described.iter().map(|(sql, _)| sql.clone()).collect();
        let mut wrong = Vec::new();
        for ((sql, d), tree) in described.iter().zip(self::trees(version, &texts)) {
            for problem in differences(d, &tree, &trees) {
                wrong.push(format!("{problem}: {sql}\n  {d:?}\n  {tree}"));
            }
        }
        assert!(wrong.is_empty(), "ClickHouse {version}: {}\n{}", wrong.len(), wrong.join("\n"));
    }
}

fn differences(d: &Description, tree: &Value, trees: &Trees) -> Vec<&'static str> {
    let mut out = Vec::new();
    let mut check = |same: bool, what| out.extend((!same).then_some(what));
    let is = |key: &str| tree[key] == true;
    if tree["type"] == "CreateQuery" {
        // The second is `CREATE VIEW v (a, b)`, without types.
        let list = [&tree["columns_list"]["columns"]["children"], &tree["aliases_list"]["children"]];
        let columns = list.iter().find_map(|list| list.as_array()).map(Vec::as_slice).unwrap_or_default();
        let ours = d.columns.as_deref().unwrap_or_default();
        let same = columns.len() == ours.len()
            && ours.iter().zip(columns).all(|(ours, column)| compare_column(ours, column, trees));
        check(d.columns.is_some() && same, "columns");
        // A materialized view has them with its inner table.
        let storage = tree.get("storage").unwrap_or(&tree["targets"]["targets"][0]["inner_engine"]);
        let rules = d.ttl.as_deref().is_some_and(|ttl| compare_rules(ttl, &storage["ttl_table"], trees));
        check(rules, "ttl");
        let from = match &d.create_as {
            Some(CreateAs::Table(table)) => (Some(dotted(table)), false, false, false),
            Some(CreateAs::Clone(table)) => (Some(dotted(table)), true, false, false),
            Some(CreateAs::Function) => (None, false, true, false),
            Some(CreateAs::EmptyQuery) => (None, false, false, true),
            Some(CreateAs::Query) | None => (None, false, false, false),
        };
        let has_function = !tree["as_table_function"].is_null();
        let printed =
            (from_tree(tree, "as_database", "as_table"), is("is_clone_as"), has_function, is("is_create_empty"));
        check(printed == from, "where the table comes from");
        let has_query = matches!(d.create_as, Some(CreateAs::Query | CreateAs::EmptyQuery));
        check(tree["select"].is_null() != has_query, "query");
        check(is("is_populate") == d.populate, "populate");
        check(tree["refresh_strategy"].is_null() != d.refresh, "refresh");
        let target = tree["targets"]["targets"].as_array().into_iter().flatten().find(|target| target["kind"] == "To");
        let target = target.and_then(|target| from_tree(target, "table_database", "table_name"));
        check(target == d.to.as_ref().map(dotted), "to");
    }
    if tree["type"] == "OptimizeQuery" {
        check(is("deduplicate") == d.deduplicate, "deduplicate");
    }
    // The server only makes an ALTER of it when it runs it.
    if tree["type"] == "CreateIndexQuery" {
        return out;
    }
    let commands = tree["command_list"]["children"].as_array().map(Vec::as_slice).unwrap_or_default();
    check(commands.len() == d.commands.len(), "commands");
    for (command, ours) in commands.iter().zip(&d.commands) {
        match (&ours.column, &command["col_decl"]) {
            (Some(ours), tree) if !tree.is_null() => check(compare_column(ours, tree, trees), "column"),
            (ours, tree) => check(ours.is_none() && tree.is_null(), "a column"),
        }
        let rules =
            ours.ttl.as_ref().map_or(command["ttl"].is_null(), |ttl| compare_rules(ttl, &command["ttl"], trees));
        check(rules, "ttl of a command");
        let updates: Vec<_> = ours.updates.iter().flatten().map(plain).collect();
        check(names(&command["update_assignments"]) == updates, "updates");
        let table = from_tree(command, "from_database", "from_table").or(from_tree(command, "to_database", "to_table"));
        check(table == ours.table.as_ref().map(dotted), "table of a command");
    }
    out
}

/// Runs the statements and compares with `system.columns` and with the table that is there then.
#[test]
#[ignore = "needs Docker"]
fn tables_get_the_same_columns() {
    std::thread::scope(|scope| {
        for version in VERSIONS {
            scope.spawn(move || compare_with_tables(version));
        }
    });
}

fn compare_with_tables(version: &str) {
    const SETTINGS: &str = "SET allow_suspicious_low_cardinality_types = 1, allow_suspicious_ttl_expressions = 1,
        allow_experimental_statistics = 1, allow_statistics = 1, enable_time_time64_type = 1,
        allow_suspicious_codecs = 1;";
    let server = Server::start(version);
    let ask = |sql: String| server.run(&format!("{SETTINGS} {sql}"));
    let (mut wrong, mut columns, mut rules, mut refused) = (Vec::new(), 0, 0, Vec::new());
    for statement in split(&script("states")).unwrap() {
        let d = statement.describe();
        let is_table = d.kind == Kind::Create(Object::Table);
        if !is_table && !d.commands.iter().any(|c| c.column.is_some() || c.ttl.is_some()) || d.on_cluster.is_some() {
            continue;
        }
        server.run("DROP DATABASE IF EXISTS shop SYNC; CREATE DATABASE shop;").unwrap();
        let setup = "USE shop; CREATE TABLE b (x Int8, d Date) ENGINE = MergeTree ORDER BY x;
            CREATE TABLE t (a Int32, b Int32 DEFAULT 7, d Date, s String) ENGINE = MergeTree ORDER BY a";
        if let Err(error) = ask(format!("{setup}; {}", statement.text)) {
            refused.push(format!(
                "{}: {}",
                statement.text,
                error.lines().find(|line| line.starts_with("Code")).unwrap_or_default()
            ));
            continue;
        }
        let table = if is_table { plain(&d.targets[0].name) } else { "t" };
        let rows = ask(format!(
            "SELECT name, type, default_kind, formatQuerySingleLine('SELECT ' || if(default_expression = '', '1', default_expression)) AS expression
             FROM system.columns WHERE database = 'shop' AND table = '{table}' FORMAT JSONEachRow"
        ));
        let rows: Vec<Value> = rows.unwrap().lines().map(|row| serde_json::from_str(row).unwrap()).collect();
        for column in d.columns.iter().flatten().chain(d.commands.iter().filter_map(|c| c.column.as_ref())) {
            // The server makes a column of each part of these.
            if column.type_name.as_ref().is_some_and(|name| name.starts_with("Nested")) {
                continue;
            }
            let row = rows.iter().find(|row| row["name"] == plain(&column.name));
            let Some(row) = row else {
                wrong.push(format!("no column {}: {}", plain(&column.name), statement.text));
                continue;
            };
            columns += 1;
            if let Some(name) = &column.type_name {
                let text = name.replace('\\', "\\\\").replace('\'', "\\'");
                let mut expected = ask(format!("SELECT toTypeName(defaultValueOfTypeName('{text}')) FORMAT TSVRaw"))
                    .unwrap_or_else(|error| panic!("{version}: {name}: {error}"));
                // It prints a long tuple on several lines.
                expected.retain(|c| !c.is_whitespace());
                // `DEFAULT NULL` does the same as `NULL`.
                let default = column.default.as_ref().and_then(|default| default.expression.as_deref());
                if column.null == Some(true) || (default == Some("NULL") && !expected.starts_with("Nullable")) {
                    expected = format!("Nullable({expected})");
                }
                let printed = row["type"].as_str().unwrap().replace(' ', "");
                if printed != expected {
                    wrong.push(format!("type {} is not {expected}: {}", row["type"], statement.text));
                }
            }
            let Some(default) = &column.default else { continue };
            if row["default_kind"].as_str().unwrap() != format!("{:?}", default.kind).to_uppercase() {
                wrong.push(format!("{} is not {:?}: {}", row["default_kind"], default.kind, statement.text));
            }
            if let Some(expression) = &default.expression {
                let text = expression.replace('\\', "\\\\").replace('\'', "\\'");
                let expected = ask(format!("SELECT formatQuerySingleLine('SELECT {text}') FORMAT TSVRaw")).unwrap();
                if row["expression"] != expected.trim_end() {
                    wrong.push(format!("{} is not {expected}: {}", row["expression"], statement.text));
                }
            }
        }
        let ttl: Vec<TtlKind> =
            d.ttl.iter().chain(d.commands.iter().filter_map(|c| c.ttl.as_ref())).flatten().map(|r| r.kind).collect();
        if !ttl.is_empty() {
            let query = format!(
                "SELECT create_table_query FROM system.tables WHERE database = 'shop' AND name = '{table}' FORMAT TSVRaw"
            );
            let stored = split(&ask(query).unwrap()).unwrap()[0].describe().ttl.unwrap();
            rules += ttl.len();
            if stored.iter().map(|rule| rule.kind).collect::<Vec<_>>() != ttl {
                wrong.push(format!("stored {stored:?}: {}", statement.text));
            }
        }
    }
    // One needs another server, one has no type, and 26.3 does not take `NULL` in an ALTER.
    assert!(refused.len() <= 3, "ClickHouse {version}: {refused:?}");
    assert!(wrong.is_empty(), "ClickHouse {version}: {}\n{}", wrong.len(), wrong.join("\n"));
    assert!(columns > 90 && rules > 15, "ClickHouse {version}: {columns} columns, {rules} rules");
}

fn with_condition(sql: &str, condition: &str) -> Result<String, ConditionError> {
    split(sql).unwrap()[0].with_condition(condition)
}

#[test]
fn conditions_are_added() {
    let add = |sql: &str| with_condition(sql, "b = 2").unwrap();
    assert_eq!(add("DELETE FROM t WHERE a = 1 OR c"), "DELETE FROM t WHERE (a = 1 OR c) AND (b = 2)");
    assert_eq!(add("DELETE FROM t WHERE a -- x\n"), "DELETE FROM t WHERE (a) AND (b = 2)");
    assert_eq!(
        add("DELETE FROM `where` ON CLUSTER 'c' IN PARTITION ID 'x' WHERE `where` /* y */ SETTINGS a = 1"),
        "DELETE FROM `where` ON CLUSTER 'c' IN PARTITION ID 'x' WHERE (`where`) AND (b = 2) /* y */ SETTINGS a = 1"
    );
    assert_eq!(
        add("UPDATE t SET a = (SELECT 1 WHERE 2), s = 'WHERE' WHERE s = 'a, WHERE'"),
        "UPDATE t SET a = (SELECT 1 WHERE 2), s = 'WHERE' WHERE (s = 'a, WHERE') AND (b = 2)"
    );
    assert_eq!(
        add("ALTER TABLE t DELETE WHERE a = 1, UPDATE c = 1, d = 2 IN PARTITION 3 WHERE a IN (1, 2), DELETE WHERE 1"),
        "ALTER TABLE t DELETE WHERE (a = 1) AND (b = 2), UPDATE c = 1, d = 2 IN PARTITION 3 WHERE (a IN (1, 2)) AND (b = 2), DELETE WHERE (1) AND (b = 2)"
    );
}

/// A condition that were cut wrongly would delete other rows than the ones it names.
#[test]
fn conditions_are_refused_when_in_doubt() {
    let mut taken = Vec::new();
    for sql in [
        "SELECT 1 WHERE 1",
        "INSERT INTO t SELECT 1 WHERE 1",
        "TRUNCATE TABLE t",
        "ALTER TABLE t DELETE WHERE 1, DROP COLUMN a",
        "ALTER TABLE t DROP PARTITION 1",
        "ALTER TABLE t CLEAR COLUMN a",
        "DELETE FROM t",
        "DELETE FROM t WHERE",
        "DELETE FROM t WHERE a = 1 FUTURE CLAUSE",
        "DELETE FROM t WHERE (a = 1 AS x) = 1 AS y",
        "UPDATE t SET a = 1",
        "EXPLAIN DELETE FROM t WHERE 1",
    ] {
        taken.extend(with_condition(sql, "b").err().is_none_or(|e| e != ConditionError::NoWhere).then_some(sql));
    }
    for condition in [
        "",
        " ",
        "1) OR (1",
        "1)",
        "(1",
        "1 -- x",
        "1 # x",
        "1 /* x */",
        "/* x */ 1",
        "1; DROP TABLE t",
        "1;",
        "1, 2",
        "1 AS a",
        "a b",
        "'",
        "a = 'x",
        "1 SETTINGS a = 1",
        "1 WHERE 2",
    ] {
        let result = with_condition("DELETE FROM t WHERE a", condition);
        taken.extend((result != Err(ConditionError::NotAnExpression)).then_some(condition));
    }
    assert!(taken.is_empty(), "{taken:?}");
    // Half an expression is for the server to refuse. It cannot reach out of its brackets.
    assert_eq!(with_condition("DELETE FROM t WHERE a", "b =").unwrap(), "DELETE FROM t WHERE (a) AND (b =)");
}

/// Runs each kind of change with a condition added, and looks which rows it reached.
#[test]
#[ignore = "needs Docker"]
fn conditions_limit_the_rows() {
    const FORMS: [&str; 6] = [
        "DELETE FROM {t} WHERE {w}",
        "DELETE FROM {t} WHERE {w}\nSETTINGS mutations_sync = 1",
        "ALTER TABLE {t} DELETE WHERE {w}",
        "ALTER TABLE {t} UPDATE b = -1 WHERE {w}",
        "ALTER TABLE {t} UPDATE s = 'q, WHERE', b = (SELECT -1 WHERE 1) IN PARTITION ID 'all' WHERE {w}",
        "UPDATE {t} SET s = s || 'WHERE 1', b = -1 WHERE {w}",
    ];
    const WHERES: [&str; 14] = [
        "a = 1 OR b = 2",
        "NOT a = 1",
        "a = 1 OR a = 40 /* x */ OR b = 2 -- ) OR 1",
        "a # x )\n > 50",
        "a > 50 ? 1 : 0",
        "a IN (1, 2, 3) OR a > 90",
        "a IN (SELECT a FROM shop.u WHERE a < 9) OR b = 3",
        "a NOT IN shop.u",
        "a BETWEEN 3 AND 10 OR b BETWEEN 1 AND 1",
        "CASE WHEN a > 3 THEN 1 ELSE 0 END",
        "s = ') OR (1' OR s LIKE '7%' OR `where` = 5",
        "s IS NOT NULL AND a::Int64 % 3 = 0",
        "exists(SELECT 1 WHERE 0) OR a = 6 OR a = 7",
        "toDate('2020-01-01') + INTERVAL a DAY > '2020-02-01'",
    ];
    const CONDITIONS: [&str; 4] =
        ["a % 2 = 0", "b = 1 OR b = 2", "s != ')' AND a < 60", "a IN (SELECT a FROM shop.u) OR a = 7"];
    std::thread::scope(|scope| {
        for version in VERSIONS {
            scope.spawn(move || {
                let server = Server::start(version);
                let mut script = String::from(
                    "SET mutations_sync = 1, lightweight_deletes_sync = 1, allow_experimental_lightweight_update = 1;
                    CREATE DATABASE shop;
                    CREATE TABLE shop.t (a Int32, b Int32, s String, `where` Int32) ENGINE = MergeTree ORDER BY a
                        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
                    INSERT INTO shop.t SELECT number, number % 5, toString(number), number % 7 FROM numbers(100);
                    CREATE TABLE shop.u ENGINE = MergeTree ORDER BY a AS SELECT a FROM shop.t WHERE a % 4 = 0;\n",
                );
                let mut cases = Vec::new();
                for form in FORMS {
                    for old in WHERES {
                        for condition in CONDITIONS {
                            let table = format!("shop.t{}", cases.len());
                            let sql = with_condition(&form.replace("{t}", &table).replace("{w}", old), condition).unwrap();
                            script += &format!("CREATE TABLE {table} CLONE AS shop.t;\n{sql};\n");
                            script += &format!(
                                "SELECT (SELECT arraySort(groupArray(a)) FROM {table} WHERE b != -1)
                                    = (SELECT arraySort(groupArray(a)) FROM shop.t WHERE NOT ((\n{old}\n) AND (\n{condition}\n)));\n"
                            );
                            cases.push(sql);
                        }
                    }
                }
                let output = server.run(&script).unwrap_or_else(|error| panic!("ClickHouse {version}: {error}"));
                let same: Vec<&str> = output.lines().collect();
                assert_eq!(same.len(), cases.len());
                let wrong: Vec<_> = cases.iter().zip(same).filter(|(_, same)| *same != "1").collect();
                assert!(wrong.is_empty(), "ClickHouse {version}: {wrong:?}");
            });
        }
    });
}
