//! One suite that every implementation of [`Sql`] must pass against a real server, so that they
//! behave alike.
#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::time::{Duration, Instant};

use common::{IMAGES, PASSWORD, Server, ops, soon};
use keephouse_core::sql::{Query, Rows, Sql, ident, literal};
use keephouse_core::{Error, Node};
use serde_json::{Value, json};

/// For statements that are not about time. The machine that runs the tests may be busy.
const PATIENCE: Duration = Duration::from_secs(120);

struct Case<'a> {
    client: String,
    sql: &'a dyn Sql,
    node: &'a Node,
}

impl Case<'_> {
    async fn query(&self, query: Query) -> Rows {
        let shown: String = query.sql.chars().take(200).collect();
        let query = query.with_timeout(PATIENCE);
        self.sql.query(self.node, &query).await.unwrap_or_else(|e| panic!("{}: {shown}: {e}", self.client))
    }

    async fn value(&self, query: Query) -> Value {
        self.query(query).await.rows[0][0].clone()
    }

    async fn execute(&self, query: Query) {
        let shown: String = query.sql.chars().take(200).collect();
        let query = query.with_timeout(PATIENCE);
        self.sql.execute(self.node, &query).await.unwrap_or_else(|e| panic!("{}: {shown}: {e}", self.client));
    }

    async fn query_error(&self, sql: &str) -> (Option<i32>, String) {
        self.error(self.sql.query(self.node, &Query::new(sql).with_timeout(PATIENCE)).await.map(|_| ()), sql)
    }

    async fn execute_error(&self, sql: &str) -> (Option<i32>, String) {
        self.error(self.sql.execute(self.node, &Query::new(sql).with_timeout(PATIENCE)).await, sql)
    }

    /// The statement is not even sent, for this reason.
    async fn not_sent(&self, sql: &str) -> String {
        let query = Query::new(sql).with_timeout(PATIENCE);
        let mut reasons = Vec::new();
        for result in [self.sql.query(self.node, &query).await.map(drop), self.sql.execute(self.node, &query).await] {
            match result {
                Err(Error::NotSent { node, message }) if node == "ch1" => reasons.push(message),
                other => panic!("{}: {sql}: it should not be sent: {other:?}", self.client),
            }
        }
        reasons.concat()
    }

    fn error(&self, result: Result<(), Error>, sql: &str) -> (Option<i32>, String) {
        match result {
            Err(Error::Sql { node, code, message }) => {
                assert_eq!(node, "ch1");
                (code, message)
            }
            other => panic!("{}: {sql}: expected a ClickHouse error, got {other:?}", self.client),
        }
    }
}

const NASTY: [&str; 16] = [
    "",
    " it's \"quoted\" `like` \\'this\\ ",
    "tab\tnewline\ncarriage\rreturn\r\n",
    "\n\n",
    "$(touch /tmp/pwned) `touch /tmp/pwned` ${HOME} $HOME",
    "'; touch /tmp/pwned; echo '",
    "x\nEOF\ntouch /tmp/pwned\n",
    "\\",
    "\\\\' OR 1 -- ",
    "%s %d %n \\n \\t \\N \\0",
    "{{ssm:secret}} {a:String} {b}",
    "a; DROP TABLE x; -- /* { serverError 60 } */",
    "🎉 naïve ‘curly’ “quotes” \u{a0}",
    "a=1&param_a=2&readonly=0#x?%27+%2B",
    "-n --user=x",
    "\u{1}\u{7f}\u{1b}[31m",
];

async fn whatever_the_text_it_arrives_unchanged(case: &Case<'_>) {
    let long = "é'\\\n".repeat(12_000);
    for text in NASTY.into_iter().chain([long.as_str()]) {
        let shown: String = text.chars().take(60).collect();
        let bound = case.value(Query::new("SELECT {a:String}").param("a", text)).await;
        assert_eq!(bound, json!(text), "{}: parameter {shown:?}", case.client);
        let array = format!("[{}, 'x']", literal(text));
        let bound = case.value(Query::new("SELECT {a:Array(String)}").param("a", array)).await;
        assert_eq!(bound, json!([text, "x"]), "{}: array {shown:?}", case.client);
        let inline = case.value(Query::new(format!("SELECT {}", literal(text)))).await;
        assert_eq!(inline, json!(text), "{}: literal {shown:?}", case.client);
        if text.len() > 1000 {
            continue;
        }
        let setting = case.value(Query::new("SELECT getSetting('SQL_text')").setting("SQL_text", text)).await;
        assert_eq!(setting, json!(text), "{}: setting {shown:?}", case.client);
    }
    assert_eq!(case.value(Query::new("SELECT hex({a:String})").param("a", "a\0b")).await, json!("610062"));

    let name = "it's `a`\\b\tc";
    case.execute(Query::new(format!("CREATE TABLE suite.{} (s String) ENGINE = Memory", ident(name)))).await;
    // A form has fields with such names of its own.
    let format = Query::new("SELECT {a:String}, {b:Array(String)}, getSetting('date_time_output_format')")
        .setting("date_time_output_format", "iso");
    for text in NASTY {
        let format = format.clone().param("a", text).param("b", format!("[{}]", literal(text)));
        let expected = json!([text, [text], "iso"]);
        assert_eq!(Value::Array(case.query(format).await.rows[0].clone()), expected, "{}: {text:?}", case.client);
    }
    let types = Query::new("CREATE TABLE suite.{t:Identifier} (a LowCardinality(UInt8)) ENGINE = Memory");
    case.execute(types.param("t", "types").setting("allow_suspicious_low_cardinality_types", 1)).await;

    let insert = Query::new("INSERT INTO suite.{t:Identifier} VALUES ({s:String}), ('b;')").param("t", name);
    case.execute(insert.param("s", NASTY[2])).await;
    let rows = case.query(Query::new("SELECT s FROM suite.{t:Identifier} ORDER BY s").param("t", name)).await.rows;
    assert_eq!(rows, [[json!("b;")], [json!(NASTY[2])]], "{}", case.client);
}

async fn numbers_are_exact(case: &Case<'_>) {
    let sql = "SELECT 18446744073709551615 AS a, toInt64('-9223372036854775808') AS b,
        toInt128('170141183460469231731687303715884105727') AS c, toUInt256(7) AS d, toDecimal64('1.25', 2) AS e,
        nan AS f, 0.5 AS g, NULL AS h, map('k', 18446744073709551615) AS i, true AS j, unhex('ff41') AS k";
    let rows = case.query(Query::new(sql)).await;
    assert_eq!(rows.columns, ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"]);
    let expected = json!([
        u64::MAX, i64::MIN, "170141183460469231731687303715884105727", 7, "1.25",
        "nan", 0.5, null, {"k": u64::MAX}, true, "\u{fffd}A"
    ]);
    assert_eq!(Value::Array(rows.rows[0].clone()), expected, "{}", case.client);

    let none = case.query(Query::new("SELECT 1 AS a, 'x' AS b WHERE 0")).await;
    assert_eq!((none.columns.len(), none.rows.len()), (2, 0));
    let many = case.query(Query::new("SELECT number, toString(number) FROM numbers(200000)")).await.rows;
    assert_eq!((many.len(), &many[199_999][0]), (200_000, &json!(199_999)));
}

async fn a_query_changes_nothing(case: &Case<'_>) {
    case.execute(Query::new("CREATE TABLE suite.kept (a UInt8) ENGINE = MergeTree ORDER BY a")).await;
    case.execute(Query::new("INSERT INTO suite.kept VALUES (1)")).await;
    for sql in [
        "INSERT INTO suite.kept VALUES (2)",
        "INSERT INTO suite.kept SELECT 2",
        "ALTER TABLE suite.kept DELETE WHERE 1",
        "TRUNCATE TABLE suite.kept",
        "DROP TABLE suite.kept",
        "DROP DATABASE suite",
        "OPTIMIZE TABLE suite.kept FINAL",
        "CREATE TABLE suite.other (a UInt8) ENGINE = Memory",
        "SYSTEM FLUSH LOGS",
        "CREATE USER other",
        "GRANT SELECT ON *.* TO ops",
        "SET readonly = 0",
        "SELECT 1 SETTINGS readonly = 0",
    ] {
        let (code, message) = case.query_error(sql).await;
        assert_eq!(code, Some(164), "{}: {sql}: {message}", case.client);
    }
    // A caller cannot turn it off either.
    let query = Query::new("INSERT INTO suite.kept VALUES (2)").setting("readonly", 0);
    assert!(case.sql.query(case.node, &query).await.is_err());
    assert_eq!(case.value(Query::new("SELECT groupArray(a) FROM suite.kept")).await, json!([1]));
    // What the user may do outside of a query.
    assert_eq!(
        case.value(Query::new("CHECK GRANT DROP TABLE, INSERT ON suite.kept, SYSTEM MERGES ON *.*")).await,
        json!(1)
    );
}

async fn errors_are_named_and_keep_secrets(case: &Case<'_>) {
    let (code, message) = case.query_error("SELECT * FROM suite.missing").await;
    assert_eq!(code, Some(60), "{message}");
    assert!(message.contains("(UNKNOWN_TABLE) [code 60, query "), "{}: {message}", case.client);
    assert_eq!(case.query_error("SELEC 1").await.0, Some(62));
    assert_eq!(case.execute_error("SELEC 1").await.0, Some(62));
    assert_eq!(case.execute_error("DROP TABLE suite.missing").await.0, Some(60));

    // The client's test comments must not turn an error into success.
    for sql in
        ["DROP TABLE suite.missing -- { serverError 60 }", "DROP TABLE suite.missing /* { error UNKNOWN_TABLE } */"]
    {
        assert_eq!(case.execute_error(sql).await.0, Some(60), "{}: {sql}", case.client);
    }
    let (code, message) = case.execute_error("CREATE USER ops IDENTIFIED BY 'hunter2'").await;
    assert_eq!(code, Some(493), "{message}");
    assert!(!message.contains("hunter2"), "{}: {message}", case.client);
    // The server repeats the statement from a mistake on, and the mistake may be the secret.
    for (sql, expected) in [
        ("CREATE USER x IDENTIFIED WITHH sha256_password BY 'hunter2'", "position 26. Expected one of: "),
        ("CREATE USER x\nIDENTIFIED BY 'hunter2' 'hunter2'", "position 39 (line 2, column 25). Expected one of: "),
        ("CREATE USER x IDENTIFIED BY hunter2", "position 29. Expected one of: "),
        ("CREATE USER x IDENTIFIED BY 'hunter2", "position 29. Single quoted string is not closed."),
        ("CREATE USER x (IDENTIFIED BY 'hunter2'", "Unmatched parentheses."),
        ("CREATE USER x IDENTIFIED BY 'a' FOO ' Expected one of: hunter2'", "position 33. Expected one of: "),
    ] {
        let (code, message) = case.execute_error(sql).await;
        assert_eq!(code, Some(62), "{}: {message}", case.client);
        assert!(message.contains(expected), "{}: {sql}: {message}", case.client);
        assert!(!message.contains("hunter2"), "{}: {message}", case.client);
    }

    let query = Query::new("SELECT 1").setting("no_such_setting", 1);
    let (code, _) = case.error(case.sql.query(case.node, &query).await.map(|_| ()), "unknown setting");
    assert_eq!(code, Some(115), "{}", case.client);
    for name in ["session_timeout", "stacktrace"] {
        let query = Query::new("SELECT 1").setting(name, 1);
        let result = case.sql.query(case.node, &query).await;
        assert!(matches!(result, Err(Error::NotSent { .. })), "{}: {name}: {result:?}", case.client);
    }
    for (query, expected) in [
        (Query::new("SELECT * FROM suite.{t:Identifier}").param("t", "missing"), 60),
        (Query::new("SELECT {b:String}"), 456),
        (Query::new("SELECT {a:String}, {b:String}").param("a", 1), 456),
        (Query::new("SELECT {b:UInt8}").param("b", "x"), 457),
    ] {
        let (code, message) = case.error(case.sql.query(case.node, &query).await.map(|_| ()), &query.sql);
        assert_eq!(code, Some(expected), "{}: {}: {message}", case.client, query.sql);
        let (code, message) = case.error(case.sql.execute(case.node, &query).await, &query.sql);
        assert_eq!(code, Some(expected), "{}: {}: {message}", case.client, query.sql);
    }
}

async fn an_error_after_the_first_rows_is_an_error(case: &Case<'_>) {
    for (fail_at, rows) in [(5, 10), (2_000_000, 3_000_000)] {
        let sql = format!(
            "SELECT number, throwIf(number = {fail_at}, 'boom') FROM numbers({rows}) SETTINGS max_block_size = 1000"
        );
        // A parameter makes HTTP answer in another way.
        let bound = Query::new(sql.replace(&format!("= {fail_at}"), "= {n:UInt64}")).param("n", fail_at);
        let bound = case.sql.query(case.node, &bound).await.map(|_| ());
        // This puts the error next to the rows, in a document that is whole.
        let inside = format!("{sql}, http_write_exception_in_output_format = 1");
        for (code, message) in [
            case.query_error(&sql).await,
            case.execute_error(&sql).await,
            case.error(bound, "with a parameter"),
            case.query_error(&inside).await,
            case.execute_error(&format!("{inside} FORMAT JSON")).await,
        ] {
            assert_eq!(code, Some(395), "{}: {message}", case.client);
            assert!(message.starts_with("boom"), "{}: {message}", case.client);
        }
    }
}

async fn one_call_runs_one_statement(case: &Case<'_>) {
    case.execute(Query::new("CREATE TABLE suite.one (a UInt64, s String) ENGINE = MergeTree ORDER BY a")).await;
    for sql in ["INSERT INTO suite.one VALUES (1, ''); DROP TABLE suite.one", "SELECT 1; SELECT 2", "", "-- nothing"] {
        case.not_sent(sql).await;
    }
    // The client has words of its own.
    for word in ["exit", "quit", "q", ":q", "quit;"] {
        assert_eq!(case.execute_error(word).await.0, Some(62), "{}: {word}", case.client);
    }
    // This is no string to the server either, so the `;` in it would end the statement.
    case.not_sent("SELECT $x y$ ; DROP TABLE suite.one -- $x y$").await;
    assert_eq!(case.execute_error("SELECT $x y$ ' $x y$ ; DROP TABLE suite.one -- '").await.0, Some(62));
    case.execute(Query::new("INSERT INTO suite.one VALUES\n(1, 'a;b'),\n\n(2, 'x;');\n-- done; {ok}")).await;
    case.execute(Query::new(
        "INSERT INTO suite.one FORMAT JSONEachRow {\"a\": 3, \"s\": \";\"}\n{\"a\": 4, \"s\": \"'\"}\n",
    ))
    .await;
    let rows = case.query(Query::new("SELECT a, s FROM suite.one ORDER BY a;")).await.rows;
    assert_eq!(json!(rows), json!([[1, "a;b"], [2, "x;"], [3, ";"], [4, "'"]]), "{}", case.client);
}

async fn data_is_only_data(case: &Case<'_>) {
    // What a client takes for an expected error, the end of the data or a comment is part of a row.
    let data = "1 -- { serverError 60 }\n\n/* { error 60 } */ DROP TABLE suite.data;\n# { it's \"one\"\n";
    for sql in [
        format!("INSERT INTO suite.missing FORMAT TSV\n{data}"),
        "INSERT INTO suite.missing FORMAT JSONEachRow {\"s\": \"1\"} -- { serverError 60 }".into(),
        "INSERT INTO suite.missing VALUES ('1') -- { serverError 60 }".into(),
    ] {
        assert_eq!(case.execute_error(&sql).await.0, Some(60), "{}: {sql}", case.client);
    }
    case.execute(Query::new("CREATE TABLE suite.data (s String) ENGINE = Memory")).await;
    for head in [
        "INSERT INTO suite.data FORMAT TSV\n",
        "INSERT INTO suite.data (s) SELECT * FROM input('s String') FORMAT TSV \t\n",
    ] {
        case.execute(Query::new(format!("{head}{data}"))).await;
        let rows = case.query(Query::new("SELECT s FROM suite.data")).await.rows;
        let expected: Vec<Vec<Value>> = data.lines().map(|line| vec![json!(line)]).collect();
        assert_eq!(rows, expected, "{}: {head}", case.client);
        case.execute(Query::new("TRUNCATE TABLE suite.data")).await;
    }
    case.not_sent("INSERT INTO suite.data FORMAT TSV;\n1").await;
}

/// `clickhouse-client` would answer these itself, and store an empty user name.
async fn the_server_works_out_what_is_stored(case: &Case<'_>) {
    case.execute(Query::new("CREATE TABLE suite.who (a String, b String) ENGINE = Memory")).await;
    let expected = [[json!("ops"), json!("default")]];
    let stored = async || {
        let rows = case.query(Query::new("SELECT * FROM suite.who")).await.rows;
        case.execute(Query::new("TRUNCATE TABLE suite.who")).await;
        rows
    };
    for async_insert in [0, 1] {
        for values in ["(currentUser(), currentDatabase())", "(currentUser(), (SELECT currentDatabase()))"] {
            let insert = format!("INSERT INTO suite.who VALUES {values}");
            let query = Query::new(&insert).setting("async_insert", async_insert).with_timeout(PATIENCE);
            let result = case.sql.execute(case.node, &query).await;
            if case.client.starts_with("exec") {
                let Err(Error::Config(message)) = result else { panic!("{insert}: {result:?}") };
                assert!(message.contains("use INSERT ... SELECT"), "{message}");
                assert_eq!(stored().await, Vec::<Vec<Value>>::new());
            } else {
                result.unwrap();
                assert_eq!(stored().await, expected, "{}: {insert}, async_insert = {async_insert}", case.client);
            }
        }
    }
    case.execute(Query::new("INSERT INTO suite.who SELECT currentUser(), currentDatabase()")).await;
    assert_eq!(stored().await, expected, "{}", case.client);
}

async fn cluster_wide_statements_report_what_happened(case: &Case<'_>) {
    let create = "CREATE TABLE suite.r ON CLUSTER main (a UInt8) ENGINE = ReplicatedMergeTree('/t/{uuid}', '{replica}') ORDER BY a";
    case.execute(Query::new(create).setting("distributed_ddl_task_timeout", 30)).await;
    assert_eq!(case.value(Query::new("EXISTS TABLE suite.r")).await, json!(1));
    let (code, message) = case.execute_error("ALTER TABLE suite.r ON CLUSTER main DROP COLUMN nope").await;
    assert_eq!(code, Some(10), "{}: {message}", case.client);

    // Keeper would hold the password for a week.
    let secret = Query::new("CREATE USER everywhere ON CLUSTER main IDENTIFIED BY 'hunter2'").secret();
    let refused = case.sql.execute(case.node, &secret).await.unwrap_err();
    assert!(matches!(&refused, Error::Refused(why) if why[0].rule == "secret-in-transit"), "{refused:?}");
    let made = Query::new("SELECT count() FROM system.users WHERE name = 'everywhere'");
    assert_eq!(case.value(made).await, json!(0), "{}", case.client);
}

async fn a_timeout_stops_the_statement_on_the_server(case: &Case<'_>) {
    case.execute(Query::new("CREATE TABLE suite.slow (a UInt64) ENGINE = MergeTree ORDER BY a")).await;
    let slow = "SELECT sum(sleepEachRow(0.1)) AS marker FROM numbers(600) SETTINGS max_block_size = 1";
    let timeout = Duration::from_secs(2);
    let read = Query::new(slow).with_timeout(timeout);
    let write = Query::new(format!("INSERT INTO suite.slow {slow}")).with_timeout(timeout);
    let started = Instant::now();
    let results = [case.sql.query(case.node, &read).await.map(|_| ()), case.sql.execute(case.node, &write).await];
    assert!(started.elapsed() < Duration::from_secs(20), "{}: {:?}", case.client, started.elapsed());
    for result in results {
        let Err(Error::Timeout { what, after }) = result else { panic!("{}: {result:?}", case.client) };
        assert_eq!(after, timeout);
        assert!(what.contains("told to cancel it") || what.contains("no longer running"), "{}: {what}", case.client);
    }
    let running = "SELECT count() FROM system.processes WHERE query LIKE '%marker%' AND query_id != queryID()";
    for attempt in 0.. {
        if case.value(Query::new(running)).await == json!(0) {
            break;
        }
        assert!(attempt < 20, "{}: still running", case.client);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(case.value(Query::new("SELECT count() FROM suite.slow")).await, json!(0), "{}", case.client);
}

/// Cancelling stops the wait and not the work, so the error must not sound as if nothing happened.
async fn a_timed_out_change_may_still_happen(case: &Case<'_>) {
    case.execute(Query::new("CREATE TABLE suite.changed (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a")).await;
    case.execute(Query::new("INSERT INTO suite.changed SELECT number, 0 FROM numbers(25)")).await;
    // It takes more than 5 seconds. ClickHouse lets one call sleep for 3 at most.
    let mutation = "ALTER TABLE suite.changed UPDATE b = 1 + sleepEachRow(0.1) + sleepEachRow(0.11) WHERE 1
        SETTINGS mutations_sync = 1";
    let mutation = Query::new(mutation).setting("allow_nondeterministic_mutations", 1);
    let create = Query::new("CREATE TABLE suite.half ON CLUSTER half_away (a UInt8) ENGINE = Memory");
    // Time enough for the client to start and send the statement on a busy machine.
    for query in [mutation.with_timeout(Duration::from_secs(3)), create.with_timeout(Duration::from_secs(4))] {
        let result = case.sql.execute(case.node, &query).await;
        let Err(Error::Timeout { what, .. }) = result else { panic!("{}: {result:?}", case.client) };
        assert!(what.contains("goes on by itself: look at the cluster"), "{}: {what}", case.client);
    }
    soon("the mutation", async || {
        let changed = case.value(Query::new("SELECT countIf(b = 1) FROM suite.changed")).await;
        (changed == json!(25)).then_some(())
    })
    .await;
    soon("the table", async || (case.value(Query::new("EXISTS TABLE suite.half")).await == json!(1)).then_some(()))
        .await;
}

async fn a_timeout_may_mean_never(case: &Case<'_>) {
    let query = Query::new("SELECT 1").with_timeout(Duration::MAX);
    assert_eq!(case.sql.query(case.node, &query).await.unwrap().rows, [[json!(1)]], "{}", case.client);
    case.sql.execute(case.node, &query).await.unwrap_or_else(|e| panic!("{}: {e}", case.client));
}

/// A profile may tell the server to stop early and call that success.
async fn a_profile_cannot_cut_a_result_short(server: &Server) {
    let ops = server.clients("ops").remove(0).1;
    let run =
        async |sql: String| ops.execute(&server.node, &Query::new(&sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows = async |table: &str| {
        let count = Query::new("SELECT count() FROM {t:Identifier}").param("t", table);
        ops.query(&server.node, &count).await.unwrap().rows[0][0].clone()
    };
    run("CREATE TABLE full (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1".into()).await;
    run("CREATE TABLE copy (a UInt64) ENGINE = MergeTree ORDER BY a".into()).await;
    run("INSERT INTO full SELECT number FROM numbers(100)".into()).await;
    for (user, profile, error) in [
        ("few_rows", "limit = 1", None),
        (
            "filtered",
            "additional_result_filter = 'a = 1', additional_table_filters = '{''default.full'': ''a = 1''}'",
            None,
        ),
        ("cut_read", "max_rows_to_read = 5, read_overflow_mode = 'break', max_block_size = 1", Some(158)),
        ("cut_result", "max_result_rows = 1, result_overflow_mode = 'break', max_block_size = 1", Some(396)),
    ] {
        run(format!("CREATE USER {user} IDENTIFIED BY {} SETTINGS {profile}", literal(PASSWORD))).await;
        run(format!("GRANT CURRENT GRANTS ON *.* TO {user}")).await;
        for (client, sql) in server.clients(user) {
            let context = format!("{client} {user}");
            let refused = |failed: Error| match (failed, error) {
                (Error::Sql { code: Some(code), .. }, Some(expected)) => assert_eq!(code, expected, "{context}"),
                (other, _) => panic!("{context}: {other}"),
            };
            match sql.query(&server.node, &Query::new("SELECT a FROM full").with_timeout(PATIENCE)).await {
                Ok(rows) => assert_eq!((rows.rows.len(), error), (100, None), "{context}"),
                Err(failed) => refused(failed),
            }
            let insert = Query::new("INSERT INTO copy SELECT a FROM full").with_timeout(PATIENCE);
            match sql.execute(&server.node, &insert).await {
                Ok(()) => assert_eq!(rows("copy").await, json!(100), "{context}"),
                Err(failed) => refused(failed),
            }
            run("TRUNCATE TABLE copy".into()).await;
        }
        run(format!("DROP USER {user}")).await;
    }
    // Who asks for a few rows gets them.
    let few = Query::new("SELECT a FROM full").setting("limit", 3);
    assert_eq!(ops.query(&server.node, &few).await.unwrap().rows.len(), 3);
}

/// A profile may ask for progress in the headers of an answer, and then the server says 200 before it knows how the
/// statement ends.
async fn a_profile_cannot_hide_a_failure(server: &Server) {
    let ops = server.clients("ops").remove(0).1;
    let run =
        async |sql: String| ops.execute(&server.node, &Query::new(&sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    run("CREATE TABLE late (a UInt64) ENGINE = MergeTree ORDER BY a".into()).await;
    let password = literal(PASSWORD);
    run(format!("CREATE USER loud IDENTIFIED BY {password} SETTINGS send_progress_in_http_headers = 1")).await;
    run("GRANT CURRENT GRANTS ON *.* TO loud".into()).await;
    let late = "INSERT INTO late SELECT throwIf(number = 9, 'boom') + sleepEachRow(0.1) FROM numbers(10)
        SETTINGS max_block_size = 1";
    for (client, sql) in server.clients("loud") {
        let case = Case { client: format!("{} {client}", server.image), sql: &*sql, node: &server.node };
        let (code, message) = case.execute_error(late).await;
        assert!(code == Some(395) && message.starts_with("boom"), "{}: {code:?} {message}", case.client);
    }
    run("DROP USER loud".into()).await;
}

/// Nobody can say then how far the statement got, whoever carried it.
async fn when_the_server_dies_the_end_of_a_change_is_unknown(server: &Server) {
    let admin = server.default_user();
    let table = "CREATE TABLE cut (a UInt64) ENGINE = MergeTree ORDER BY a";
    admin.execute(&server.node, &Query::new(table)).await.unwrap();
    let clients = server.clients("ops");
    let slow =
        Query::new("INSERT INTO cut SELECT number + sleepEachRow(0.5) FROM numbers(200) SETTINGS max_block_size = 1");
    let slow = slow.with_timeout(PATIENCE);
    let kill = async {
        soon("the statements", async || {
            let running = Query::new("SELECT count() FROM system.processes WHERE query LIKE 'INSERT INTO cut SELECT%'");
            let running = admin.query(&server.node, &running).await.unwrap().rows;
            (running == [[json!(clients.len())]]).then_some(())
        })
        .await;
        server.shell("kill -9 $(cat /run/server.pid)").await;
    };
    let changes = clients.iter().map(|(_, sql)| sql.execute(&server.node, &slow));
    let (results, ()) = tokio::join!(futures_util::future::join_all(changes), kill);
    for ((client, _), result) in clients.iter().zip(results) {
        let Err(Error::Sql { code: None, message, .. }) = result else { panic!("{client}: {result:?}") };
        let expected = "the connection broke before the server answered";
        assert!(message.contains(expected) && message.contains("may or may not have run"), "{client}: {message}");
    }
}

/// A login can start in another database than the user's own. Names without a database belong there.
async fn statements_run_in_the_chosen_database(server: &Server) {
    let name = "it's `a` \"db\" & $(id) é";
    let admin = server.default_user();
    admin.execute(&server.node, &Query::new(format!("CREATE DATABASE {}", ident(name)))).await.unwrap();
    for (client, sql) in server.clients_as(&ops().in_database(name).unwrap()) {
        let case = Case { client: format!("{} {client}", server.image), sql: &*sql, node: &server.node };
        assert_eq!(case.value(Query::new("SELECT currentDatabase()")).await, json!(name), "{}", case.client);
        case.execute(Query::new("CREATE TABLE t (a String, b String DEFAULT currentDatabase()) ENGINE = Memory")).await;
        case.execute(Query::new("INSERT INTO t (a) SELECT {a:String}").param("a", client)).await;
        let found = case.query(Query::new("SELECT a, b FROM {db:Identifier}.t").param("db", name)).await.rows;
        assert_eq!(found, [[json!(client), json!(name)]], "{}", case.client);
        case.execute(Query::new("DROP TABLE t SYNC")).await;
    }
    admin.execute(&server.node, &Query::new(format!("DROP DATABASE {}", ident(name)))).await.unwrap();
    // It must not fall back to the user's own database.
    for (client, sql) in server.clients_as(&ops().in_database("missing").unwrap()) {
        let case = Case { client: format!("{} {client}", server.image), sql: &*sql, node: &server.node };
        for (code, message) in [case.query_error("SELECT 1").await, case.execute_error("CREATE DATABASE missing").await]
        {
            assert!(code == Some(81) && message.contains("missing"), "{}: {code:?} {message}", case.client);
        }
    }
}

async fn suite(image: &'static str) {
    let server = Server::start(image).await;
    statements_run_in_the_chosen_database(&server).await;
    a_profile_cannot_cut_a_result_short(&server).await;
    a_profile_cannot_hide_a_failure(&server).await;
    for (client, sql) in server.clients("ops") {
        let case = Case { client: format!("{client} on {image}"), sql: sql.as_ref(), node: &server.node };
        case.execute(Query::new("CREATE DATABASE suite")).await;
        whatever_the_text_it_arrives_unchanged(&case).await;
        numbers_are_exact(&case).await;
        a_query_changes_nothing(&case).await;
        errors_are_named_and_keep_secrets(&case).await;
        an_error_after_the_first_rows_is_an_error(&case).await;
        one_call_runs_one_statement(&case).await;
        data_is_only_data(&case).await;
        the_server_works_out_what_is_stored(&case).await;
        cluster_wide_statements_report_what_happened(&case).await;
        a_timeout_stops_the_statement_on_the_server(&case).await;
        a_timed_out_change_may_still_happen(&case).await;
        a_timeout_may_mean_never(&case).await;
        case.execute(Query::new("DROP DATABASE suite SYNC")).await;
        keephouse_testkit::contract::sql::all(case.sql, case.node).await;
    }
    assert_eq!(server.shell("ls -d /tmp/pwned || true").await, "", "a value was run by a shell");
    when_the_server_dies_the_end_of_a_change_is_unknown(&server).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn oldest_version() {
    suite(IMAGES[0]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn long_support_version() {
    suite(IMAGES[1]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn newest_version() {
    suite(IMAGES[2]).await;
}
