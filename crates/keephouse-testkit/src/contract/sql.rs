//! Promises of [`Sql`]. The user needs the rights to create and drop databases.

use std::time::Duration;

use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node};
use serde_json::json;

use super::{fails_soon, nobody};

/// Run the suite on a node that is up. It creates and drops databases named `keephouse_contract_*`.
pub async fn all(sql: &dyn Sql, node: &Node) {
    rows_have_names_and_values(sql, node).await;
    parameters_arrive_unchanged(sql, node).await;
    large_integers_stay_exact(sql, node).await;
    settings_reach_the_server(sql, node).await;
    a_query_cannot_change_anything(sql, node).await;
    a_change_is_visible_afterwards(sql, node).await;
    an_error_carries_node_and_code(sql, node).await;
    an_error_after_the_first_rows_is_an_error(sql, node).await;
    a_large_result_is_whole_or_an_error(sql, node).await;
    a_slow_query_times_out(sql, node).await;
    a_secret_leaves_no_trace_in_errors(sql, node).await;
    an_unknown_node_is_an_error(sql, node).await;
}

async fn query(sql: &dyn Sql, node: &Node, query: &Query) -> Rows {
    sql.query(node, query).await.unwrap_or_else(|e| panic!("{}: {e}", query.sql))
}

async fn databases_named(sql: &dyn Sql, node: &Node, name: &str) -> usize {
    let list = Query::new("SELECT name FROM system.databases WHERE name = {name:String}").param("name", name);
    let rows = query(sql, node, &list).await;
    assert_eq!(rows.columns, ["name"], "a result has its column names even without rows");
    rows.rows.len()
}

pub async fn rows_have_names_and_values(sql: &dyn Sql, node: &Node) {
    let rows = query(sql, node, &Query::new("SELECT version() AS version, 'x' AS text, 1 AS one")).await;
    assert_eq!(rows.columns, ["version", "text", "one"]);
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.rows[0][1..], [json!("x"), json!(1)]);
    assert!(rows.rows[0][0].as_str().is_some_and(|v| v.split('.').count() >= 3), "{:?}", rows.rows);
}

pub async fn parameters_arrive_unchanged(sql: &dyn Sql, node: &Node) {
    for value in [
        "",
        "plain",
        "it's; DROP TABLE x --",
        r"back\slash \n \' \\",
        "tab\tand\nnew line\r",
        "50% & a=b? #é 日本 {x:String}",
        "NULL",
        r"\N",
        "\n\n",
        "$(id) `id` ${HOME}",
        "\u{1}\u{7f}\u{1b}[31m",
    ] {
        let rows = query(sql, node, &Query::new("SELECT {v:String} AS v").param("v", value)).await;
        assert_eq!(rows.rows, [[json!(value)]]);
    }
    let unset = sql.query(node, &Query::new("SELECT {v:String} AS v")).await;
    assert!(unset.is_err(), "a parameter without a value: {unset:?}");
}

/// Above 2^53 a JSON reader that uses floating point changes the number.
pub async fn large_integers_stay_exact(sql: &dyn Sql, node: &Node) {
    for value in [u64::MAX, (1 << 53) + 1] {
        let rows = query(sql, node, &Query::new("SELECT {v:UInt64} AS v").param("v", value)).await;
        assert_eq!(rows.rows, [[json!(value)]], "a 64-bit integer must be a JSON number");
    }
}

pub async fn settings_reach_the_server(sql: &dyn Sql, node: &Node) {
    let ask = Query::new("SELECT getSetting('max_block_size') AS v").setting("max_block_size", 12_345);
    assert_eq!(query(sql, node, &ask).await.rows, [[json!(12_345)]]);
}

pub async fn a_query_cannot_change_anything(sql: &dyn Sql, node: &Node) {
    let name = "keephouse_contract_readonly";
    let result = sql.query(node, &Query::new(format!("CREATE DATABASE {name}"))).await;
    let created = databases_named(sql, node, name).await;
    if created > 0 {
        let _ = sql.execute(node, &Query::new(format!("DROP DATABASE {name}"))).await;
    }
    assert!(result.is_err() && created == 0, "`query` created a database: {result:?}");
}

pub async fn a_change_is_visible_afterwards(sql: &dyn Sql, node: &Node) {
    let name = "keephouse_contract_change";
    let run = async |statement: String| {
        sql.execute(node, &Query::new(&statement)).await.unwrap_or_else(|e| panic!("{statement}: {e}"));
    };
    run(format!("CREATE DATABASE IF NOT EXISTS {name}")).await;
    assert_eq!(databases_named(sql, node, name).await, 1);
    run(format!("DROP DATABASE {name}")).await;
    assert_eq!(databases_named(sql, node, name).await, 0);
    let again = sql.execute(node, &Query::new(format!("DROP DATABASE {name}"))).await;
    assert!(again.is_err(), "`execute` hides errors: dropping a missing database gave {again:?}");
}

/// [`Error::NotSent`] would say that the server never saw the statement, and callers send it again after that. So this
/// asks for [`Error::Sql`].
pub async fn an_error_carries_node_and_code(sql: &dyn Sql, node: &Node) {
    let missing = Query::new("SELECT x FROM default.keephouse_contract_missing");
    match sql.query(node, &missing).await {
        Err(Error::Sql { node: at, code: Some(60), message }) => {
            assert_eq!(at, node.name);
            assert!(message.contains("keephouse_contract_missing"), "the message hides the cause: {message}");
        }
        other => panic!("a missing table should be `Error::Sql` with code 60, not {other:?}"),
    }
}

/// Over HTTP the status is already 200 when this error happens.
pub async fn an_error_after_the_first_rows_is_an_error(sql: &dyn Sql, node: &Node) {
    let late = Query::new("SELECT number, throwIf(number = 3000000) FROM system.numbers LIMIT 3000001");
    let result = sql.query(node, &late).await.map(|rows| rows.rows.len());
    assert!(result.is_err(), "a query that failed half way gave {result:?} rows");
}

pub async fn a_large_result_is_whole_or_an_error(sql: &dyn Sql, node: &Node) {
    if let Ok(rows) = sql.query(node, &Query::new("SELECT number FROM system.numbers LIMIT 100000")).await {
        assert_eq!(rows.rows.len(), 100_000, "rows are missing");
        assert_eq!(rows.rows.last(), Some(&vec![json!(99_999)]));
    }
}

/// A caller that gets a timeout has to assume that the statement ran, so the error must not be [`Error::NotSent`].
pub async fn a_slow_query_times_out(sql: &dyn Sql, node: &Node) {
    let slow = Query::new("SELECT sleep(3)").with_timeout(Duration::from_secs(1));
    for error in [
        fails_soon("a query slower than its timeout", sql.query(node, &slow)).await,
        fails_soon("a change slower than its timeout", sql.execute(node, &slow)).await,
    ] {
        assert!(!matches!(error, Error::NotSent { .. }), "the statement ran, and the error says: {error}");
    }
}

/// The server repeats statements, parameters and computed values in its errors. A provider that cannot keep a secret
/// refuses the statement with `secret-in-transit`. One that can says what went wrong without the secret.
pub async fn a_secret_leaves_no_trace_in_errors(sql: &dyn Sql, node: &Node) {
    const SECRET: &str = "Keephouse-Contract-Secret";
    const BACKWARDS: &str = "terceS-tcartnoC-esuohpeeK";
    let ask = |statement: &str| Query::new(statement.replace("SECRET", SECRET)).secret();
    let refused =
        |error: &Error| matches!(error, Error::Refused(all) if all.iter().any(|r| r.rule == "secret-in-transit"));
    match sql.query(node, &ask("SELECT 'SECRET' AS v")).await {
        Ok(rows) => assert!(rows.rows == [[json!(SECRET)]], "the answer to a secret statement arrives like any other"),
        Err(error) => assert!(
            refused(&error),
            "a secret statement works or is refused: {}",
            error.to_string().replace(SECRET, "***")
        ),
    }
    let missing = "SELECT 'SECRET' FROM default.keephouse_contract_missing";
    for (query, code) in [
        (ask(missing), Some(60)),
        (ask("SELECT {v:String} FROM default.keephouse_contract_missing").param("v", SECRET), Some(60)),
        // The server's message has a text that the statement does not have, so it is not enough to look for that.
        (ask(&format!("SELECT toUInt8(reverse('{BACKWARDS}'))")), Some(6)),
        (ask("SELECT toUInt8({v:String})").param("v", SECRET), None),
        (ask("SELECT {v:UInt8}").param("v", SECRET), None),
        (ask("SELEC 'SECRET'"), Some(62)),
        (ask("SELECT sleep(3), 'SECRET'").with_timeout(Duration::from_secs(1)), None),
    ] {
        let results = [sql.query(node, &query).await.map(drop), sql.execute(node, &query).await];
        for (call, result) in ["query", "execute"].into_iter().zip(results) {
            // The test's own messages must not show it either.
            let what = format!("`{call}` of {}", query.sql.replace(SECRET, "***").replace(BACKWARDS, "***"));
            let Err(error) = result else { panic!("{what} should be an error") };
            let printed = [error.to_string(), format!("{error:?}")];
            let leaks = printed.iter().any(|text| text.contains(SECRET) || text.contains(BACKWARDS));
            assert!(!leaks, "{what}: the error holds the secret");
            match error {
                Error::Sql { node: at, code: seen, .. } if at == node.name && (code.is_none() || seen == code) => {}
                Error::Timeout { .. } if query.sql.contains("sleep") => {}
                error if refused(&error) => {}
                error => panic!("{what}: should name the node and the code {code:?}: {error:?}"),
            }
        }
    }
}

pub async fn an_unknown_node_is_an_error(sql: &dyn Sql, node: &Node) {
    let version = Query::new("SELECT version()").with_timeout(Duration::from_secs(5));
    fails_soon("a query on an unknown node", sql.query(&nobody(node), &version)).await;
    fails_soon("a change on an unknown node", sql.execute(&nobody(node), &version)).await;
}
