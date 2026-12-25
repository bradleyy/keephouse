//! `migrate make` writes nothing that loses rows, values or keys without a word.
#![allow(clippy::unwrap_used)]

#[path = "generate/place.rs"]
mod place;

use keephouse_core::Error;
use keephouse_migrate::generate::{Draft, Question};
use place::{Place, dropped, none, one, refusals, renamed, run, schema, table};
use serde_json::{Value, json};

/// A schema with a key in a column and in a view.
fn people(columns: &[(&str, &str)], engine: &str, key: &str) -> (Value, Value) {
    let hash = format!("hex(HMAC('sha256', email, '{key}'))");
    let mut people = table("people", columns, json!({"engine": engine}));
    let mut add = |column: Value| people["columns"].as_array_mut().unwrap().push(column);
    add(json!({"name": "who", "type": "String", "materialized": hash}));
    // The server hides the arguments of this one, not only the key.
    add(json!({"name": "sealed", "type": "String", "default": "encrypt('aes-128-ecb', email, '0123456789abcdef')"}));
    let hashes = table("hashes", &[("who", "String")], json!({}));
    let view = json!([{"name": "mv", "to": "hashes", "query": format!("SELECT id, {hash} AS who FROM people")}]);
    (json!([people, hashes]), view)
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_key_is_compared_and_never_becomes_another_one() {
    let place = Place::new("keys").await;
    let columns = [("email", "String")];
    let (tables, views) = people(&columns, "MergeTree", "K3y-one");
    let first = place.step(&schema(&tables, &views), &none()).await;
    assert_eq!(first.matches("'K3y-one'").count(), 2, "{first}");

    // Nothing about the keys is in the way of another change.
    let mut more = tables.clone();
    more.as_array_mut().unwrap().push(table("other", &[], json!({})));
    let draft = place.make(&schema(&more, &views), &none()).await.unwrap();
    assert_eq!(draft.steps.iter().map(|s| s.title.as_str()).collect::<Vec<_>>(), ["create table other"]);

    // Another key is another column and another view.
    let (tables, views) = people(&columns, "MergeTree", "K3y-two");
    let second = place.step(&schema(&tables, &views), &none()).await;
    let (up, down) = second.split_once("-- down").unwrap();
    for (part, here, gone) in [(up, "'K3y-two'", "'K3y-one'"), (down, "'K3y-one'", "'K3y-two'")] {
        assert!(part.matches(here).count() == 2 && !part.contains(gone), "{second}");
    }
    // A copy writes the whole table, forwards and back.
    let (tables, views) = people(&[("email", "LowCardinality(String)")], "ReplacingMergeTree(id)", "K3y-two");
    let goal = schema(&tables, &views);
    let third = place.step(&goal, &none()).await;
    assert!(third.matches("-- rebuild").count() == 2 && third.matches("'K3y-two'").count() == 2, "{third}");
    // A new name of a column reaches the key's neighbours.
    let text = goal_of(&tables, &views).replace("email", "address");
    let goal = keephouse_migrate::generate::Schema::parse(&text).unwrap();
    let fourth = place.step(&goal, &renamed(&[("people.email", "address")])).await;
    assert!(fourth.contains("RENAME COLUMN `email` TO `address`"), "{fourth}");
    for text in [&first, &second, &third, &fourth] {
        assert!(!text.contains("HIDDEN") && !text.contains("twin") && !text.contains("tupleElement"), "{text}");
    }

    // The key is in no log: neither in one of the server nor in what this program shows of a draft.
    run("SYSTEM FLUSH LOGS");
    let logged = |text: &str| {
        let whole = "concat(query, exception, toString(tables), toString(columns))";
        run(&format!("SELECT count() FROM system.query_log WHERE user = 'keys' AND position({whole}, '{text}') > 0"))
    };
    let seen = ["K3y-", "0123456789abcdef"].map(logged);
    assert_eq!(seen, ["0", "0"]);
    assert_ne!(logged("[HIDDEN]"), "0", "nothing was hidden, so the last line proves nothing");
    let draft = place.make(&schema(&json!([]), &json!([])), &none()).await.unwrap();
    let logged = format!("{draft:?} {goal:?} {}", serde_json::to_string(&draft).unwrap());
    assert!(draft.contents.contains("K3y-two") && !logged.contains("K3y"), "{logged}");

    // Live, the hash is that of the key.
    place.apply().await;
    place.run("INSERT INTO people (id, address) VALUES (1, 'a@b.c')");
    let right = "hex(HMAC('sha256', 'a@b.c', 'K3y-two'))";
    assert_eq!(place.run(&format!("SELECT who = {right} FROM people")), "1");
    assert_eq!(place.run(&format!("SELECT who = {right} FROM hashes")), "1");
    let open = "decrypt('aes-128-ecb', sealed, '0123456789abcdef')";
    assert_eq!(place.run(&format!("SELECT {open} FROM people")), "a@b.c");
    place.end();
}

fn goal_of(tables: &Value, views: &Value) -> String {
    json!({"format": 1, "tables": tables, "materialized_views": views}).to_string()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_the_server_hides_for_another_reason_is_refused() {
    let place = Place::new("hidden").await;
    run("DROP FUNCTION IF EXISTS kh_sign; CREATE FUNCTION kh_sign AS (x) -> HMAC('sha256', x, 'K3y-three')");
    let sums = table("sums", &[("a", "String")], json!({}));
    let signed = |value: &str| {
        let mut signed = table("t", &[("a", "String")], json!({}));
        signed["columns"].as_array_mut().unwrap().push(json!({"name": "b", "type": "String", "materialized": value}));
        signed
    };
    let view = |query: &str| json!([{"name": "mv", "to": "sums", "query": query}]);
    let plain = table("t", &[("a", "String")], json!({}));
    for (tables, views) in [
        (json!([signed("kh_sign(a)"), sums]), json!([])),
        (json!([signed("HMAC('sha256', a, toFixedString('K3y-four', 8))"), sums]), json!([])),
        (json!([plain, sums]), view("SELECT id, kh_sign(a) AS a FROM t")),
    ] {
        let result = place.make(&schema(&tables, &views), &none()).await;
        match result {
            // Either the key is there as it was, or there is no file.
            Ok(draft) => {
                assert!(!draft.contents.contains("HIDDEN") && draft.contents.contains("'K3y-four'"), "{draft:?}");
            }
            Err(Error::Refused(refusals)) => {
                assert!(refusals[0].rule == "hidden" && !refusals[0].reason.contains("K3y"), "{refusals:?}");
            }
            Err(error) => panic!("{error}"),
        }
    }
    // A password of a table function in a view is compared and kept like a key.
    let query = "SELECT id, a FROM remote('localhost', currentDatabase(), 't', 'hidden', 'p4ss-one')";
    let goal = schema(&json!([plain, sums]), &view(query));
    match place.make(&goal, &none()).await {
        Ok(draft) => {
            draft.write(place.folder.path(), None).unwrap();
            assert!(draft.contents.contains("'p4ss-one'"), "{draft:?}");
            assert_eq!(place.make(&goal, &none()).await.unwrap().steps, []);
            let other = schema(&json!([plain, sums]), &view(&query.replace("one", "two")));
            assert!(place.make(&other, &none()).await.unwrap().contents.contains("'p4ss-two'"));
        }
        Err(error) => assert!(!error.to_string().contains("p4ss"), "{error}"),
    }
    run("DROP FUNCTION kh_sign");
    assert_eq!(place.left_over(), "");
    place.end();
}

/// Each function gets texts for arguments. A view stores the call without looking at them, and then shows
/// what the server hides.
#[tokio::test]
#[ignore = "needs Docker"]
async fn every_function_that_hides_a_key_is_known() {
    let place = Place::new("functions").await;
    let names = run(
        "SELECT name FROM system.functions WHERE origin = 'System' AND match(name, '^[a-zA-Z_0-9]+$') ORDER BY name",
    );
    let names: Vec<&str> = names.lines().collect();
    assert!(names.len() > 1000, "only {} functions", names.len());
    let mut parts: Vec<&[&str]> = names.chunks(100).collect();
    let mut hiding = std::collections::BTreeSet::new();
    while let Some(part) = parts.pop() {
        let calls: Vec<String> = part.iter().map(|name| format!("{name}('a', 'b', 'c', 'd', 'e')")).collect();
        let create = format!("CREATE OR REPLACE VIEW {}.v (x UInt8) AS SELECT {}", place.name, calls.join(", "));
        if place::try_run(&create).is_err() {
            // Some are no functions for the parser.
            if part.len() > 1 {
                let (a, b) = part.split_at(part.len() / 2);
                parts.extend([a, b]);
            }
            continue;
        }
        let text = place.run("SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v'");
        for (at, _) in text.match_indices("[HIDDEN]") {
            let open = text[..at].rfind('(').unwrap();
            hiding.insert(text[..open].rsplit([' ', '(', ',']).next().unwrap().to_owned());
        }
    }
    let source = include_str!("../src/generate/secrets.rs");
    let known = source.split_once("KEYED: [&str;").unwrap().1.split_once("];").unwrap().0;
    let unknown: Vec<&String> = hiding.iter().filter(|name| !known.contains(&format!("\"{name}\""))).collect();
    assert!(hiding.contains("HMAC") && hiding.contains("encrypt"), "{hiding:?}");
    assert_eq!(unknown, Vec::<&String>::new());
    place.end();
}

fn marks(draft: &Draft) -> (bool, String) {
    (draft.steps.iter().any(|step| step.destroys), draft.contents.split("-- down").next().unwrap().to_owned())
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_deletes_rows_or_values_is_marked() {
    let place = Place::new("marks").await;
    let columns = [("day", "Date"), ("n", "UInt32"), ("note", "Nullable(String)")];
    let base = table("t", &columns, json!({"ttl": "day + INTERVAL 10 YEAR"}));
    place.step(&one(&base), &none()).await;
    place.apply().await;
    place.run("INSERT INTO t SELECT number, today() - 100, 300, NULL FROM numbers(1000)");
    let with = |edit: &dyn Fn(&mut Value)| {
        let mut to = base.clone();
        edit(&mut to);
        one(&to)
    };
    let rows = "This deletes every row for which the new TTL has run out.";
    let expired = |to: &mut Value| to["columns"][2]["ttl"] = json!("day + INTERVAL 1 DAY");
    for (goal, says) in [
        (with(&expired), "This deletes the values of `n` in every row for which the new TTL has run out."),
        (with(&|to| to["ttl"] = json!("day + INTERVAL 1 DAY")), rows),
        (with(&|to| to["ttl"] = json!("day + INTERVAL 10 YEAR, day + INTERVAL 1 DAY DELETE WHERE n = 300")), rows),
        (with(&|to| to["columns"][2]["type"] = json!("UInt8")), "`n` may lose values."),
        (with(&|to| to["columns"][3]["type"] = json!("String")), "NULL becomes the default of its type in `note`."),
        (
            with(&|to| {
                to["order_by"] = json!(["n", "id"]);
                to["ttl"] = json!("day + INTERVAL 1 DAY");
            }),
            rows,
        ),
        (
            with(&|to| {
                to["order_by"] = json!(["day", "id"]);
                expired(to);
            }),
            "This deletes the values of `n`",
        ),
        (
            with(&|to| {
                to["order_by"] = json!(["n", "id"]);
                to["columns"][3]["type"] = json!("String");
            }),
            "NULL becomes the default of its type in `note`.",
        ),
    ] {
        let draft = place.make(&goal, &none()).await.unwrap();
        let (is_marked, up) = marks(&draft);
        assert!(is_marked && up.contains(says), "{says}: {draft:?}\n{up}");
        assert!(!up.contains("copies every row"), "{up}");
    }
    // What deletes nothing is not marked, or nobody would look at the marks.
    let longer = place.make(&with(&|to| to["ttl"] = json!("day + INTERVAL 11 YEAR")), &none()).await.unwrap();
    assert!(marks(&longer).1.contains("MODIFY TTL") && !marks(&longer).1.contains("This deletes"), "{longer:?}");
    for goal in [
        with(&|to| to["ttl"] = Value::Null),
        with(&|to| to["columns"][2]["type"] = json!("UInt64")),
        with(&|to| to["order_by"] = json!(["n", "id"])),
    ] {
        let draft = place.make(&goal, &none()).await.unwrap();
        assert!(!draft.steps.is_empty() && !marks(&draft).0, "{draft:?}");
    }

    // The server does what the mark says.
    place.step(&with(&|to| to["ttl"] = json!("day + INTERVAL 1 DAY")), &none()).await;
    place.apply().await;
    place.run("OPTIMIZE TABLE t FINAL");
    assert_eq!(place.run("SELECT count() FROM t"), "0");
    place.end();
}

/// The server would start a mutation that fails for ever: a default with a TTL reads another column.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_ttl_that_no_mutation_can_apply_waits_for_a_merge() {
    let place = Place::new("ttls").await;
    // Large tables have wide parts. In a compact one nothing goes wrong.
    let base = |more: Value| {
        let mut table = table("t", &[("at", "DateTime"), ("c", "String"), ("e", "String")], more);
        table["columns"][2]["default"] = json!("concat('x', toString(id))");
        table["settings"] = json!({"min_bytes_for_wide_part": 0, "min_rows_for_wide_part": 0});
        table
    };
    let ttl = |table: &Value, column: usize| {
        let mut table = table.clone();
        table["columns"][column]["ttl"] = json!("at + INTERVAL 5 DAY");
        table
    };
    let own =
        || place.run("SELECT countIf(c = 'own'), countIf(c = concat('x', toString(id))), countIf(e = 'e') FROM t");
    let setting = "SETTINGS materialize_ttl_after_modify = 0;";
    place.step(&one(&base(json!({}))), &none()).await;
    place.apply().await;
    place
        .run("INSERT INTO t SELECT number, now() - INTERVAL number DAY - INTERVAL 1 HOUR, 'own', 'e' FROM numbers(20)");

    let first = ttl(&base(json!({})), 2);
    let text = place.step(&one(&first), &none()).await;
    assert!(text.contains(setting) && text.contains("goes when ClickHouse merges its part"), "{text}");
    place.apply().await;
    assert_eq!(own(), "20\t0\t20");
    place.run("OPTIMIZE TABLE t FINAL");
    assert_eq!(own(), "5\t15\t20");
    // It is the same for the TTL of another column, and for one that moves or compresses rows.
    let text = place.step(&one(&ttl(&first, 3)), &none()).await;
    assert!(text.contains(setting), "{text}");
    place.apply().await;
    let mut packed = ttl(&first, 3);
    packed["ttl"] = json!("at + INTERVAL 9 YEAR RECOMPRESS CODEC(ZSTD(9))");
    let text = place.step(&one(&packed), &none()).await;
    assert!(text.contains(setting), "{text}");
    place.apply().await;
    // One that deletes rows makes the server read all columns, so it can do all of it now.
    packed["ttl"] = json!("at + INTERVAL 9 YEAR");
    let text = place.step(&one(&packed), &none()).await;
    assert!(!text.split("-- down").next().unwrap().contains("SETTINGS"), "{text}");
    place.apply().await;
    assert_eq!(own(), "5\t15\t5");
    assert_eq!(
        place.run("SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done"),
        "0"
    );
    place.revert("0005_change_t").await;
    place.revert("0004_change_t").await;
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_default_that_moves_is_stored_where_a_table_can() {
    let place = Place::new("moving").await;
    let tables = |created: bool| {
        let table = |name: &str, engine: &str| {
            let is_sorted = engine == "MergeTree";
            let mut table = table(name, &[("a", "UInt8")], json!({"engine": engine}));
            if !is_sorted {
                table["order_by"] = Value::Null;
            }
            if created {
                let column = json!({"name": "created", "type": "DateTime64(6)", "default": "now64(6)"});
                table["columns"].as_array_mut().unwrap().push(column);
            }
            table
        };
        let wide = "Distributed('default', currentDatabase(), 'local', rand())";
        json!([table("local", "MergeTree"), table("mem", "Memory"), table("nil", "Null"), table("wide", wide)])
    };
    place.step(&schema(&tables(false), &json!([])), &none()).await;
    place.apply().await;
    place.run("INSERT INTO local VALUES (1, 1), (2, 2); INSERT INTO mem VALUES (1, 1)");
    let text = place.step(&schema(&tables(true), &json!([])), &none()).await;
    assert_eq!(text.matches("MATERIALIZE COLUMN").count(), 1, "{text}");
    assert!(text.contains("ALTER TABLE `local` MATERIALIZE COLUMN `created`;"), "{text}");
    place.apply().await;
    let seen = "SELECT toString(groupArray(created)) FROM (SELECT created FROM wide ORDER BY id)";
    let first = place.run(seen);
    assert!(first.starts_with("['20") && first == place.run(seen), "{first}");
    // New rows have it everywhere.
    place.run(
        "SET distributed_foreground_insert = 1; INSERT INTO wide (id) VALUES (3); INSERT INTO mem (id) VALUES (3)",
    );
    for table in ["local", "mem"] {
        assert_eq!(place.run(&format!("SELECT created > now() - 600 FROM {table} WHERE id = 3")), "1", "{table}");
    }
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_copy_that_cannot_work_is_refused_and_one_that_can_works() {
    let place = Place::new("conversions").await;
    let columns = [("a", "UInt64"), ("note", "Nullable(String)"), ("at", "Nullable(DateTime)")];
    place.step(&one(&table("t", &columns, json!({}))), &none()).await;
    place.apply().await;
    place.run("INSERT INTO t VALUES (1, 5, NULL, NULL), (2, 6, 'x', '2026-01-01 00:00:00')");
    for kind in ["UUID", "Array(UInt64)", "Map(String, UInt64)", "IPv6"] {
        let goal = one(&table("t", &[("a", kind), columns[1], columns[2]], json!({})));
        let refusal = refusals(place.make(&goal, &none()).await).remove(0);
        assert!(refusal.rule == "by-hand" && refusal.reason.contains("cannot copy the rows"), "{kind}: {refusal:?}");
    }

    // NULL becomes something else while the key changes. The new default needs another column.
    let mut goal = table("t", &[("a", "UInt64"), ("note", "String"), ("at", "DateTime")], json!({"order_by": ["a"]}));
    goal["columns"][2]["default"] = json!("concat('row ', toString(id))");
    goal["columns"][3]["materialized"] = json!("now()");
    let text = place.step(&one(&goal), &none()).await;
    assert!(text.contains("-- rebuild"), "{text}");
    place.apply().await;
    let rows = "SELECT id, a, note, toUnixTimestamp(at) = 0 FROM t ORDER BY id";
    assert_eq!(place.run(rows), "1\t5\t\t1\n2\t6\tx\t0", "{text}");
    place.run("INSERT INTO t (id, a) VALUES (3, 7)");
    assert_eq!(place.run("SELECT note FROM t WHERE id = 3"), "row 3");

    // There is no version, so the order of the rows says which one stays.
    place.write(
        "0003_more.sql",
        "CREATE TABLE u (id UInt64, b UInt64, a SimpleAggregateFunction(anyLast, UInt64)) ENGINE = AggregatingMergeTree ORDER BY (id, b);",
    );
    let last = [("b", "UInt64"), ("a", "SimpleAggregateFunction(anyLast, UInt64)")];
    let u = table("u", &last, json!({"engine": "AggregatingMergeTree", "order_by": ["b", "id"]}));
    let refusal = refusals(place.make(&schema(&json!([goal, u]), &json!([])), &none()).await).remove(0);
    assert!(refusal.rule == "by-hand" && refusal.reason.contains("came last"), "{refusal:?}");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_error_of_the_moment_is_no_verdict() {
    let place = Place::new("tired").await;
    place.step(&one(&table("t", &[], json!({}))), &none()).await;
    let goal = one(&table("t", &[("n", "UInt8")], json!({})));
    // While it looks for the statements, reads the files, and creates what is declared.
    for text in ["ADD COLUMN", "CREATE TABLE"] {
        let engine = place.tired(text).await;
        match engine.make(&place.set(), None, &goal, &none()).await {
            Err(Error::Sql { code: Some(241), .. }) => {}
            other => panic!("{text}: {other:?}"),
        }
        let draft = engine.make(&place.set(), None, &goal, &none()).await.unwrap();
        assert_eq!(
            draft.steps.iter().map(|s| s.sql.as_str()).collect::<Vec<_>>(),
            ["ALTER TABLE `t` ADD COLUMN `n` UInt8"]
        );
    }
    assert_eq!(place.left_over(), "");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_wait_in_a_distributed_table_are_sent_before_it_goes() {
    let place = Place::new("waiting").await;
    let local = table("local", &[], json!({}));
    let wide = |key: &str| {
        let engine = format!("Distributed('default', currentDatabase(), 'local', {key})");
        table("wide", &[], json!({"engine": engine, "order_by": null}))
    };
    place.step(&schema(&json!([local, wide("rand()")]), &json!([])), &none()).await;
    place.apply().await;
    let wait = |from: usize| {
        place.run(&format!(
            "SYSTEM STOP DISTRIBUTED SENDS wide; SET prefer_localhost_replica = 0, distributed_foreground_insert = 0;
             INSERT INTO wide SELECT number FROM numbers({from}, 500);"
        ));
        assert_eq!(place.run("SELECT sum(data_files) > 0 FROM system.distribution_queue WHERE table = 'wide'"), "1");
        place.run("SELECT count() FROM local")
    };
    assert_eq!(wait(0), "0");
    let text = place.step(&schema(&json!([local, wide("id")]), &json!([])), &none()).await;
    let flush = "-- Rows that wait in `wide` for a shard out of reach are lost. Stop the inserts into it and send them first, \
                 on every host:\n--     SYSTEM FLUSH DISTRIBUTED `wide`;\n";
    assert!(text.contains(&format!("{flush}CREATE OR REPLACE TABLE `wide`")), "{text}");
    assert!(!text.contains("holds no rows"), "{text}");
    place.apply().await;
    assert_eq!(place.run("SELECT count(), uniqExact(id) FROM local"), "500\t500");

    // The table that sends goes before the one that gets the rows.
    assert_eq!(wait(500), "500");
    let draft = place.make(&schema(&json!([local]), &json!([])), &none()).await.unwrap();
    assert!(draft.steps[0].destroys, "{draft:?}");
    let text = place.step(&schema(&json!([local]), &json!([])), &none()).await;
    assert!(text.contains(&format!("{flush}DROP TABLE `wide`;")), "{text}");
    place.apply().await;
    assert_eq!(place.run("SELECT count() FROM local"), "1000");
    place.write(
        "0004_again.sql",
        "CREATE TABLE a_wide AS local ENGINE = Distributed('default', currentDatabase(), 'local', id);",
    );
    let draft = place.make(&schema(&json!([]), &json!([])), &dropped(&["a_wide"])).await.unwrap();
    let order: Vec<&str> = draft.steps.iter().map(|s| s.title.as_str()).filter(|t| t.starts_with("drop")).collect();
    assert_eq!(order, ["drop table a_wide", "drop table local"]);
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_answer_that_fits_nothing_is_refused() {
    let place = Place::new("answers").await;
    let other = table("other", &[], json!({}));
    let old = table("t", &[("price", "UInt64")], json!({}));
    place.step(&schema(&json!([old, other]), &json!([])), &none()).await;
    let goal =
        schema(&json!([table("t", &[("old_price", "UInt64"), ("price", "UInt64")], json!({})), other]), &json!([]));
    let renames = |old: &str, new: &str| renamed(&[(old, new)]);
    for (goal, answers, rule, says) in [
        (&goal, renames("t.price", "old_price"), "rename", "`t.price` cannot be renamed: it is still in the schema"),
        (
            &goal,
            renames("tt.price", "old_price"),
            "rename",
            "`tt.price` cannot be renamed: the migrations have nothing",
        ),
        (&goal, renames("t.prise", "old_price"), "rename", "`t.prise` cannot be renamed: the migrations have nothing"),
        (&goal, renames("other", "x"), "rename", "`other` cannot be renamed: it is still in the schema"),
        (&goal, dropped(&["nothing"]), "drop", "`nothing` cannot be dropped: the migrations have nothing"),
        (&goal, dropped(&["t.price"]), "drop", "`t.price` cannot be dropped: it is still in the schema"),
        (&goal, dropped(&["t"]), "drop", "`t` cannot be dropped: it is still in the schema"),
        (&one(&other), renames("t.price", "cost"), "rename", "`t.price` cannot be renamed: its table goes too"),
        (&one(&other), renames("t", "cost"), "rename", "no new `cost`"),
    ] {
        let refusal = refusals(place.make(goal, &answers).await).remove(0);
        assert!(refusal.rule == rule && refusal.reason.contains(says), "{says}: {refusal:?}");
    }
    // It says so even while something else is open.
    let goal = schema(&json!([table("t", &[("cost", "UInt64")], json!({})), other]), &json!([]));
    assert_eq!(refusals(place.make(&goal, &dropped(&["t.prise"])).await)[0].rule, "drop");
    // These answers are of use.
    for answers in [renames("t.price", "cost"), dropped(&["t.price"])] {
        assert!(!place.make(&goal, &answers).await.unwrap().steps.is_empty());
    }
    place.make(&one(&other), &dropped(&["t", "t.price"])).await.unwrap();
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_view_with_a_new_name_misses_no_row() {
    let place = Place::new("view_names").await;
    let tables =
        |kind: &str| json!([table("t", &[("n", kind)], json!({})), table("sums", &[("n", "UInt64")], json!({}))]);
    let view = |name: &str, query: &str| json!([{"name": name, "to": "sums", "query": query}]);
    place.step(&schema(&tables("UInt32"), &view("old_mv", "SELECT id, n FROM t")), &none()).await;
    place.apply().await;
    let before = place.live();

    let goal = schema(&tables("UInt64"), &view("new_mv", "SELECT id, n + 1 AS n FROM t"));
    let draft = place.make(&goal, &none()).await.unwrap();
    assert_eq!(draft.questions, [Question { gone: "old_mv".into(), candidates: vec!["new_mv".into()] }]);
    let text = place.step(&goal, &renamed(&[("old_mv", "new_mv")])).await;
    assert!(text.contains("RENAME TABLE `old_mv` TO `new_mv`;") && !text.contains("DROP VIEW"), "{text}");
    assert!(text.contains("ALTER TABLE `new_mv` MODIFY QUERY\nSELECT id, n + 1 AS n FROM t;"), "{text}");
    place.apply().await;
    place.run("INSERT INTO t VALUES (1, 5)");
    assert_eq!(place.run("SELECT id, n FROM sums"), "1\t6");
    place.revert(&place.set().migrations[1].id).await;
    assert_eq!(place.live(), before);
    place.run("INSERT INTO t VALUES (2, 5)");
    assert_eq!(place.run("SELECT id, n FROM sums ORDER BY id"), "1\t6\n2\t5");

    std::fs::remove_file(&place.set().migrations[1].file).unwrap();
    let draft = place.make(&goal, &dropped(&["old_mv"])).await.unwrap();
    assert!(draft.contents.contains("DROP VIEW `old_mv`"), "{}", draft.contents);
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn what_a_person_made_stays_theirs() {
    let place = Place::new("owners").await;
    place.write(
        "0001_mine.sql",
        "CREATE TABLE mine (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE sums (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE TABLE more (id UInt64) ENGINE = MergeTree ORDER BY id;
         CREATE MATERIALIZED VIEW mv TO sums AS SELECT id FROM mine;",
    );
    let mine = table("mine", &[("a", "UInt64")], json!({"order_by": ["a"]}));
    let view = json!([{"name": "mv", "to": "more", "query": "SELECT id FROM mine"}]);
    // A copy of the table and a second view, both under the old name.
    let text = place.step(&schema(&json!([mine]), &view), &none()).await;
    assert!(text.contains("-- rebuild") && text.contains("DROP VIEW `mv`"), "{text}");
    let nothing = schema(&json!([]), &json!([]));
    let draft = place.make(&nothing, &none()).await.unwrap();
    assert_eq!(draft.steps, []);
    assert!(draft.notes[0].ends_with(": mine, more, mv, sums"), "{:?}", draft.notes);
    let draft = place.make(&nothing, &dropped(&["mine", "mv"])).await.unwrap();
    assert_eq!(draft.steps.len(), 2, "{draft:?}");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_dictionary_uses_a_table_and_a_table_uses_a_dictionary() {
    let place = Place::new("lookups").await;
    let database = &place.name;
    place.write(
        "0001_all.sql",
        &format!(
            "CREATE TABLE prices (id UInt64, price UInt64, note String) ENGINE = MergeTree ORDER BY id;
             CREATE DICTIONARY d (id UInt64, price UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'prices' DB '{database}'))
                 LAYOUT(FLAT()) LIFETIME(0);
             CREATE TABLE t (id UInt64, price UInt64 DEFAULT dictGet('{database}.d', 'price', id)) ENGINE = MergeTree ORDER BY id;"
        ),
    );
    place.apply().await;
    place.run("INSERT INTO prices VALUES (1, 7, 'x'); INSERT INTO t (id) VALUES (1)");
    let mut t = table("t", &[("price", "UInt64")], json!({}));
    t["columns"][1]["default"] = json!("dictGet('d', 'price', id)");
    let prices =
        |name: &str, columns: &[(&str, &str)]| schema(&json!([table(name, columns, json!({})), t]), &json!([]));

    // The dictionary would find nothing any more.
    for (goal, answers) in [
        (prices("prices", &[("cost", "UInt64"), ("note", "String")]), renamed(&[("prices.price", "cost")])),
        (prices("costs", &[("price", "UInt64"), ("note", "String")]), renamed(&[("prices", "costs")])),
        (prices("prices", &[("note", "String")]), dropped(&["prices.price"])),
        (one(&t), dropped(&["prices"])),
    ] {
        let refusal = refusals(place.make(&goal, &answers).await).remove(0);
        assert!(refusal.rule == "breaks" && refusal.reason.contains("`d` is not in the schema"), "{refusal:?}");
        assert!(!refusal.reason.contains("keephouse_"), "{refusal:?}");
    }
    // What it does not read may go.
    place.step(&prices("prices", &[("price", "UInt64")]), &dropped(&["prices.note"])).await;
    place.apply().await;
    place.run("SYSTEM RELOAD DICTIONARY d; INSERT INTO t (id) VALUES (1)");
    assert_eq!(place.run("SELECT price FROM t"), "7\n7");

    // Live, the server refuses to drop what something else uses.
    let text = place.step(&schema(&json!([]), &json!([])), &dropped(&["d", "t", "prices"])).await;
    let at = |part: &str| text.find(part).unwrap_or_else(|| panic!("{part} is not in\n{text}"));
    assert!(
        at("DROP TABLE `t`") < at("DROP DICTIONARY `d`") && at("DROP DICTIONARY `d`") < at("DROP TABLE `prices`"),
        "{text}"
    );
    place.apply().await;
    assert_eq!(place.live(), Vec::<String>::new());
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_database_may_have_the_name_of_its_table() {
    let place = Place::new("events").await;
    let tables = json!([table("events", &[("n", "UInt64")], json!({})), table("sums", &[("n", "UInt64")], json!({}))]);
    let view = |query: &str| schema(&tables, &json!([{"name": "mv", "to": "sums", "query": query}]));
    place.step(&view("SELECT events.id, events.n FROM events"), &none()).await;
    place.apply().await;
    let query = "SELECT events.id, events.events.n + 1 AS n FROM events.events WHERE events.id IN (SELECT id FROM events.events)";
    place.step(&view(query), &none()).await;
    place.apply().await;
    place.run("INSERT INTO events VALUES (1, 5)");
    assert_eq!(place.run("SELECT id, n FROM sums"), "1\t6");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_order_in_the_schema_does_not_matter() {
    let place = Place::new("order").await;
    let join = table("zj", &[("v", "UInt64")], json!({"engine": "Join(ANY, LEFT, id)", "order_by": null}));
    let mut reads = table("a", &[("v", "UInt64")], json!({}));
    reads["columns"][1]["default"] = json!("joinGet('zj', 'v', id)");
    let sums = |name: &str| table(name, &[], json!({}));
    let views = [
        json!({"name": "a_mv", "to": "one", "query": "SELECT id FROM z_mv WHERE id > 0"}),
        json!({"name": "z_mv", "to": "two", "query": "SELECT id FROM a"}),
    ];
    let mut tables = [join, reads, sums("one"), sums("two")];
    let mut turned = views.clone();
    let goal = schema(&json!(tables), &json!(views));
    tables.reverse();
    turned.reverse();
    let same = schema(&json!(tables), &json!(turned));
    let text = place.step(&goal, &none()).await;
    assert_eq!(place.make(&same, &none()).await.unwrap().steps, []);
    let up = text.split("-- down").next().unwrap();
    let at = |part: &str| up.find(part).unwrap();
    assert!(at("TABLE `zj`") < at("TABLE `a`") && at("VIEW `z_mv`") < at("VIEW `a_mv`"), "{text}");
    place.apply().await;
    // An insert that waits looks for `zj` in the database `default`.
    place.run("SET async_insert = 0; INSERT INTO a (id) VALUES (1)");
    assert_eq!(place.run("SELECT * FROM two"), "1");
    // All of it goes in an order that works too.
    place.step(&schema(&json!([]), &json!([])), &none()).await;
    place.apply().await;
    assert_eq!(place.live(), Vec::<String>::new());

    let wrong = json!({"name": "z_mv", "to": "one", "query": "SELECT id FROM nothing"});
    let refusal = refusals(place.make(&schema(&json!([sums("one")]), &json!([wrong])), &none()).await).remove(0);
    assert!(refusal.reason.contains("nothing") && !refusal.reason.contains("keephouse_"), "{refusal:?}");
    place.end();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_wait_have_the_old_columns_and_the_old_names() {
    let place = Place::new("columns").await;
    let both = |local: &str, sharding: &str, columns: &[(&str, &str)]| {
        let engine = format!("Distributed('default', currentDatabase(), '{local}', {sharding})");
        let wide = table("a_wide", columns, json!({"engine": engine, "order_by": null}));
        schema(&json!([table(local, columns, json!({})), wide]), &json!([]))
    };
    let mut from = 0;
    let mut wait = || {
        place.run(&format!(
            "SYSTEM STOP DISTRIBUTED SENDS a_wide; SET prefer_localhost_replica = 0, distributed_foreground_insert = 0;
             INSERT INTO a_wide SELECT number, 5 FROM numbers({from}, 100);"
        ));
        from += 100;
    };
    let arrived = |local: &str, column: &str| {
        let waiting = "SELECT sum(data_files) FROM system.distribution_queue WHERE database = currentDatabase()";
        assert_eq!(place.run(waiting), "0");
        place.run(&format!("SELECT count(), sum({column}) FROM {local}"))
    };
    // Do what the file asks for before it runs.
    let send = |text: &str| {
        let up = text.split("-- down").next().unwrap();
        let ask = "--     SYSTEM FLUSH DISTRIBUTED `a_wide`;\n";
        assert!(up.matches(ask).count() == 1, "{text}");
        place.run("SYSTEM FLUSH DISTRIBUTED a_wide");
    };
    let old = [("n", "UInt64")];
    place.step(&both("z_local", "id", &old), &none()).await;
    place.apply().await;

    // Another name for the column. What sends the rows gets it first.
    wait();
    let answers = renamed(&[("a_wide.n", "m"), ("z_local.n", "m")]);
    let text = place.step(&both("z_local", "id", &[("m", "UInt64")]), &answers).await;
    let at = |text: &str, part: &str| text.find(part).unwrap_or_else(|| panic!("{part} is not in\n{text}"));
    assert!(at(&text, "TABLE `a_wide` RENAME") < at(&text, "TABLE `z_local` RENAME"), "{text}");
    send(&text);
    place.apply().await;
    assert_eq!(arrived("z_local", "m"), "100\t500");

    // The column goes, once by ALTER and once while the other table is replaced.
    wait();
    let text = place.step(&both("z_local", "id", &[]), &dropped(&["a_wide.m", "z_local.m"])).await;
    send(&text);
    place.apply().await;
    assert_eq!(arrived("z_local", "id > 0"), "200\t199");
    place.step(&both("z_local", "id", &old), &none()).await;
    place.apply().await;
    wait();
    let text = place.step(&both("z_local", "id + 1", &[]), &dropped(&["a_wide.n", "z_local.n"])).await;
    assert!(at(&text, "REPLACE TABLE `a_wide`") < at(&text, "TABLE `z_local` DROP COLUMN"), "{text}");
    send(&text);
    wait();
    // The server sends what it can when it replaces the table, and that comes first.
    place.apply().await;
    assert_eq!(arrived("z_local", "id > 0"), "400\t399");
    place.end();
}
