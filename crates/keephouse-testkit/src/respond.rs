//! How the simulator answers SQL and scripts: a list of responders, newest first, then the built-in
//! ones. What nobody answers is an error that prints the statement.

use std::sync::Arc;
use std::time::Duration;

use keephouse_core::error::{Error, Result};
use keephouse_core::exec::{Output, Script};
use keephouse_core::sql::{Query, Rows, ident, literal};
use keephouse_core::{Node, NodeId};
use tokio::time::Instant;

use crate::state::{Machine, State};

/// What a responder works with: the whole cluster, and the node that was asked.
pub struct Ask<'a> {
    pub state: &'a mut State,
    pub node: NodeId,
    pub now: Instant,
    /// How long the caller waits for the answer, also when it is an error. The timeout of the call still holds.
    pub takes: Duration,
    /// There is no answer yet: ask again after `takes`.
    pub(crate) again: bool,
    /// When the call began.
    pub(crate) began: Instant,
}

impl<'a> Ask<'a> {
    pub(crate) fn new(state: &'a mut State, node: NodeId, now: Instant) -> Self {
        Self { state, node, now, takes: Duration::ZERO, again: false, began: now }
    }

    /// The machine that was asked.
    #[must_use]
    pub fn machine(&self) -> &Machine {
        self.state.machine(self.node.as_str())
    }

    /// The machine that was asked.
    pub fn machine_mut(&mut self) -> &mut Machine {
        self.state.machine_mut(self.node.as_str())
    }

    /// An error as ClickHouse on this node would send it.
    #[must_use]
    pub fn sql_error(&self, code: i32, message: impl Into<String>) -> Error {
        Error::Sql { node: self.machine().name().to_owned(), code: Some(code), message: message.into() }
    }
}

type SqlReply = dyn Fn(&mut Ask, &Query) -> Result<Rows> + Send + Sync;
type ScriptReply = dyn Fn(&mut Ask, &Script) -> Result<Output> + Send + Sync;

#[derive(Default)]
pub(crate) struct Responders {
    sql: Vec<(String, Arc<SqlReply>)>,
    scripts: Vec<(String, Arc<ScriptReply>)>,
}

impl Responders {
    pub fn add_sql(&mut self, pattern: &str, reply: Arc<SqlReply>) {
        self.sql.push((normalise(pattern), reply));
    }

    pub fn add_script(&mut self, pattern: &str, reply: Arc<ScriptReply>) {
        self.scripts.push((normalise(pattern), reply));
    }

    pub fn sql_for(&self, query: &Query) -> Option<Arc<SqlReply>> {
        let sent = normalise(&query.sql);
        self.sql.iter().rev().find(|(pattern, _)| matches(pattern, &sent)).map(|(_, reply)| reply.clone())
    }

    pub fn script_for(&self, script: &Script) -> Option<Arc<ScriptReply>> {
        let body = normalise(&script.body);
        let hit = |pattern: &str| matches(pattern, &script.label) || matches(pattern, &body);
        self.scripts.iter().rev().find(|(pattern, _)| hit(pattern)).map(|(_, reply)| reply.clone())
    }
}

/// `...` in a pattern stands for any text. Everything else must match exactly.
pub(crate) fn matches(pattern: &str, text: &str) -> bool {
    let mut pieces = pattern.split("...");
    let first = pieces.next().unwrap_or_default();
    let Some(mut rest) = text.strip_prefix(first) else { return false };
    let mut last = None;
    for piece in pieces {
        if let Some(middle) = last.replace(piece) {
            let Some(at) = str::find(rest, middle) else { return false };
            rest = &rest[at + middle.len()..];
        }
    }
    last.map_or(rest.is_empty(), |end| rest.ends_with(end))
}

/// One space between words, no comments, no final semicolon. Quoted text stays as it is.
pub(crate) fn normalise(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut gap = false;
    while let Some(c) = chars.next() {
        match c {
            c if c.is_whitespace() => gap = true,
            '-' if chars.peek() == Some(&'-') => {
                while chars.next_if(|c| *c != '\n').is_some() {}
                gap = true;
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut before = ' ';
                for c in chars.by_ref() {
                    if before == '*' && c == '/' {
                        break;
                    }
                    before = c;
                }
                gap = true;
            }
            c => {
                if std::mem::take(&mut gap) && !out.is_empty() {
                    out.push(' ');
                }
                out.push(c);
                if matches!(c, '\'' | '"' | '`') {
                    copy_quoted(&mut chars, c, &mut out);
                }
            }
        }
    }
    out.trim_end_matches([';', ' ']).to_owned()
}

fn copy_quoted(chars: &mut std::iter::Peekable<std::str::Chars>, quote: char, out: &mut String) {
    while let Some(c) = chars.next() {
        out.push(c);
        if c == '\\' {
            out.extend(chars.next());
        } else if c == quote {
            return;
        }
    }
}

/// Fill `{name:Type}` placeholders in, as the server would. Whether a value fits its type is not checked.
pub(crate) fn expand(node: &Node, query: &Query) -> Result<String> {
    let sql = normalise(&query.sql);
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if matches!(c, '\'' | '"' | '`') {
            out.push(c);
            copy_quoted(&mut chars, c, &mut out);
            continue;
        }
        if c != '{' {
            out.push(c);
            continue;
        }
        let inside: String = chars.clone().take_while(|c| *c != '}').collect();
        let is_name = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_alphanumeric() || c == '_');
        let Some((name, kind)) = inside.split_once(':').filter(|(name, _)| is_name(name.trim())) else {
            // Something else with a brace, such as a map.
            out.push(c);
            continue;
        };
        chars.by_ref().take_while(|c| *c != '}').for_each(drop);
        let (name, kind) = (name.trim(), kind.trim());
        let value = query.params.get(name).ok_or_else(|| Error::Sql {
            node: node.name.clone(),
            code: Some(456),
            message: format!("Query parameter `{name}` was not set (UNKNOWN_QUERY_PARAMETER)"),
        })?;
        out.push_str(&match kind {
            "Identifier" => ident(value),
            "String" | "UUID" => literal(value),
            _ if kind.starts_with("Date") => literal(value),
            _ => value.clone(),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_statement_is_normalised_outside_quotes_only() {
        assert_eq!(normalise("SELECT  1 -- why\n , 'a  -- b\\' ;' /* x */ ;\n"), r"SELECT 1 , 'a  -- b\' ;'");
        assert_eq!(normalise("DROP TABLE `a  b`"), "DROP TABLE `a  b`");
    }

    #[test]
    fn dots_match_any_text_and_nothing_else_does() {
        assert!(matches("SYSTEM SYNC REPLICA ...", "SYSTEM SYNC REPLICA a.b"));
        assert!(matches("SELECT ... FROM ... LIMIT 1", "SELECT a FROM b LIMIT 1"));
        assert!(!matches("SELECT ... FROM ... LIMIT 1", "SELECT a FROM b LIMIT 10"));
        assert!(!matches("SELECT 1", "SELECT 10"));
        assert!(!matches("SELECT 1", "EXPLAIN SELECT 1"));
        assert!(!matches("ab...ba", "aba"));
    }

    fn expanded(query: &Query) -> Result<String> {
        expand(&crate::SimCluster::shape(1, 1).build().node("s1r1"), query)
    }

    #[test]
    fn parameters_are_quoted_by_type() {
        let query = Query::new("SELECT {t:Identifier}, {s:String}, {n:UInt64}, '{not:Param}', {'a': 1}")
            .param("t", "a`b")
            .param("s", "it's")
            .param("n", 7);
        assert_eq!(expanded(&query).unwrap(), r"SELECT `a\`b`, 'it\'s', 7, '{not:Param}', {'a': 1}");
    }

    #[test]
    fn a_parameter_must_be_set() {
        let unset = expanded(&Query::new("SELECT {x:String}, {y:String}").param("x", "s3cret")).unwrap_err();
        assert!(matches!(unset, Error::Sql { code: Some(456), .. }), "{unset}");
        assert!(!unset.to_string().contains("s3cret"));
    }
}
