//! Running SQL on one node.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::node::Node;

/// One statement. Parameters and settings are not secret: ClickHouse writes them to its query log.
#[derive(Clone, PartialEq, Eq)]
pub struct Query {
    pub sql: String,
    /// Bound server-side as `{name:Type}`. Never format a value into `sql`.
    pub params: BTreeMap<String, String>,
    pub settings: BTreeMap<String, String>,
    pub timeout: Duration,
    /// The statement or its answer holds a secret, such as a password in a table definition.
    pub secret: bool,
}

impl fmt::Debug for Query {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.secret {
            return f.write_str("Query(secret)");
        }
        let Self { sql, params, settings, timeout, secret: _ } = self;
        f.debug_struct("Query")
            .field("sql", sql)
            .field("params", params)
            .field("settings", settings)
            .field("timeout", timeout)
            .finish()
    }
}

impl Query {
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: BTreeMap::new(),
            settings: BTreeMap::new(),
            timeout: Duration::from_secs(30),
            secret: false,
        }
    }

    /// What no implementation can prevent: the server's own log, `system.processes` while the statement runs, and, when it
    /// fails, `system.text_log` and `system.errors`.
    ///
    /// Neither the statement nor its answer may end up in a log, an error, a process list, or a command history that
    /// the provider keeps. An implementation that cannot promise that refuses with `secret-in-transit`, as every one does for
    /// a statement with `ON CLUSTER`, which goes through Keeper in clear text.
    #[must_use]
    pub fn secret(mut self) -> Self {
        self.secret = true;
        self
    }

    #[must_use]
    pub fn param(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.params.insert(name.into(), value.to_string());
        self
    }

    #[must_use]
    pub fn setting(mut self, name: impl Into<String>, value: impl ToString) -> Self {
        self.settings.insert(name.into(), value.to_string());
        self
    }

    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

/// A result set. 64-bit integers arrive as JSON numbers, not strings.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

impl Rows {
    /// Decode each row into `T` by column name. The error names what did not fit and never repeats a value, because the
    /// answer may be secret.
    ///
    /// # Errors
    /// When a row does not fit `T`. A missing column is an error, never a default, unless `T`
    /// says otherwise.
    pub fn decode<T: DeserializeOwned>(self) -> Result<Vec<T>> {
        let Self { columns, rows } = self;
        rows.into_iter()
            .map(|row| {
                let object: Map<String, Value> = columns.iter().cloned().zip(row).collect();
                serde_json::from_value(Value::Object(object)).map_err(|e| {
                    let what = without_values(&e.to_string());
                    Error::Other(format!("an answer of ClickHouse has another form than expected: {what}").into())
                })
            })
            .collect()
    }
}

/// serde quotes the value it did not like: `invalid type: string "hunter2", expected u64`. Names of fields may stay.
fn without_values(message: &str) -> String {
    if message.starts_with("missing field `") || message.starts_with("duplicate field `") {
        return message.to_owned();
    }
    match message.rsplit_once(", expected ") {
        Some((_, expected)) => format!("expected {expected}"),
        None => "a value does not fit".to_owned(),
    }
}

/// ClickHouse repeats statement text and bound values in its error messages, so implementations take
/// them out before an error leaves the crate.
#[async_trait]
pub trait Sql: Send + Sync {
    /// Run a statement that returns rows. Implementations send `readonly = 2`, which makes the server
    /// refuse writes to tables, DDL, `SYSTEM` and `GRANT`. Only `CHECK GRANT` goes without it. It still allows `KILL QUERY`, `BACKUP` and
    /// temporary tables, so it is no protection against SQL from outside.
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows>;

    /// Run a statement that changes something. Write computed values as `INSERT ... SELECT now()`:
    /// `VALUES (now())` may be worked out by the client, on the wrong machine, and is refused.
    async fn execute(&self, node: &Node, query: &Query) -> Result<()>;
}

/// Quote an identifier for ClickHouse.
#[must_use]
pub fn ident(name: &str) -> String {
    format!("`{}`", escape(name, '`'))
}

/// A line break is escaped too: raw, it could end a here-document or a comment in the text around it.
fn escape(text: &str, quote: char) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\0' => out.push_str("\\0"),
            c => {
                if c == '\\' || c == quote {
                    out.push('\\');
                }
                out.push(c);
            }
        }
    }
    out
}

/// Quote a string literal for the few places ClickHouse takes no bound parameter, such as
/// `SYSTEM DROP REPLICA '...'`.
#[must_use]
pub fn literal(value: &str) -> String {
    format!("'{}'", escape(value, '\''))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoting_cannot_be_escaped() {
        assert_eq!(ident("a`b"), r"`a\`b`");
        assert_eq!(literal(r"x\' OR 1"), r"'x\\\' OR 1'");
        assert_eq!(ident("a\nEOF\r\0"), r"`a\nEOF\r\0`");
        assert_eq!(literal("a\n`"), r"'a\n`'");
    }

    #[test]
    fn a_secret_statement_is_not_printed() {
        let query = Query::new("CREATE USER a IDENTIFIED BY 'hunter2'").param("p", "hunter2").secret();
        assert_eq!(format!("{query:?}"), "Query(secret)");
        assert!(format!("{:?}", Query::new("SELECT 1")).contains("SELECT 1"));
    }

    #[test]
    fn a_missing_column_is_an_error() {
        #[derive(Debug, serde::Deserialize)]
        struct Row {
            #[allow(dead_code)]
            name: String,
        }
        let rows = Rows { columns: vec!["other".into()], rows: vec![vec!["x".into()]] };
        let error = rows.decode::<Row>().unwrap_err().to_string();
        assert!(error.contains("`name`"), "{error}");
        for value in [serde_json::json!(7001), serde_json::json!(["hunter2"]), serde_json::json!({ "hunter2": 1 })] {
            let rows = Rows { columns: vec!["name".into()], rows: vec![vec![value]] };
            let error = rows.decode::<Row>().unwrap_err().to_string();
            assert!(error.contains("a string") && !error.contains("hunter2") && !error.contains("7001"), "{error}");
        }
    }
}
