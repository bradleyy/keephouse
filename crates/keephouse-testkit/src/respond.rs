//! How the simulator answers SQL and scripts: a list of responders, newest first, then the built-in
//! ones. What nobody answers is an error that prints the statement.

use std::sync::Arc;
use std::time::Duration;

use keephouse_core::error::{Error, Result};
use keephouse_core::exec::{Output, Script};
use keephouse_core::sql::{Query, Rows, ident, literal};
use keephouse_core::{Node, NodeId};
use tokio::time::Instant;

use crate::select::{Unsupported, unquote};
use crate::state::{Machine, State};

/// What a responder works with: the whole cluster, and the node that was asked.
pub struct Ask<'a> {
    pub state: &'a mut State,
    pub node: NodeId,
    pub now: Instant,
    /// How long the caller waits for the answer, also when it is an error. On tokio's clock. When this
    /// is longer than the timeout of the call, the caller gets a timeout instead, and when the node
    /// is gone by then, an error.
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

    /// Whether the call begins now. One that waits is looked at again and again.
    pub(crate) fn is_first_look(&self) -> bool {
        self.now == self.began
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
type TableRows = dyn Fn(&State, &Machine) -> Rows + Send + Sync;

#[derive(Default)]
pub(crate) struct Responders {
    sql: Vec<(String, Arc<SqlReply>)>,
    scripts: Vec<(String, Arc<ScriptReply>)>,
    tables: Vec<(String, Arc<TableRows>)>,
}

impl Responders {
    pub fn add_sql(&mut self, pattern: &str, reply: Arc<SqlReply>) {
        self.sql.push((normalise(pattern), reply));
    }

    pub fn add_script(&mut self, pattern: &str, reply: Arc<ScriptReply>) {
        self.scripts.push((normalise(pattern), reply));
    }

    pub fn add_table(&mut self, name: &str, rows: Arc<TableRows>) {
        self.tables.push((name.to_owned(), rows));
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

    pub fn table(&self, name: &str) -> Option<Arc<TableRows>> {
        self.tables.iter().rev().find(|(n, _)| n == name).map(|(_, rows)| rows.clone())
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

/// Fill `{name:Type}` placeholders in, as the server would. The inner error names a type or a way to
/// write a value that the simulator does not know.
pub(crate) fn expand(node: &Node, query: &Query) -> Result<Result<String, Unsupported>> {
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
        // A real server repeats the value in this error. It may be a secret, so the simulator does not.
        let fail = |code, message| Error::Sql { node: node.name.clone(), code: Some(code), message };
        let value = query
            .params
            .get(name)
            .ok_or_else(|| fail(456, format!("Query parameter `{name}` was not set (UNKNOWN_QUERY_PARAMETER)")))?;
        match written(kind, value) {
            Ok(text) => out.push_str(&text),
            Err(Misfit::Refused(code)) => {
                return Err(fail(code, format!("Value of parameter `{name}` cannot be parsed as {kind}")));
            }
            Err(Misfit::Unknown) => return Ok(Err(format!("this value of the parameter `{name}` of type {kind}"))),
        }
    }
    Ok(Ok(out))
}

/// Why a value is not taken for a parameter.
enum Misfit {
    /// The server answers with this error code.
    Refused(i32),
    /// The server may take it, perhaps as another value: it wraps numbers that are too large, and
    /// reads the 40th of a month as 1970.
    Unknown,
}

/// The value as it would stand in the statement.
fn written(kind: &str, value: &str) -> Result<String, Misfit> {
    let digit = value.starts_with(|c: char| c.is_ascii_digit());
    // One way to write a date is known. Others that start with a digit may be fine.
    let moment = |fits: bool, code| match fits {
        true => Ok(literal(value)),
        false if digit => Err(Misfit::Unknown),
        false => Err(Misfit::Refused(code)),
    };
    match kind {
        "String" => Ok(literal(value)),
        "Identifier" if value.is_empty() => Err(Misfit::Refused(457)),
        "Identifier" => Ok(ident(value)),
        "Bool" => match value.to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "y" | "on" | "enable" | "enabled" | "1" => Ok("true".into()),
            "false" | "f" | "no" | "n" | "off" | "disable" | "disabled" | "0" => Ok("false".into()),
            _ => Err(Misfit::Refused(467)),
        },
        "Float32" | "Float64" => match value.parse::<f64>() {
            Ok(number) if number.is_finite() => Ok(value.to_owned()),
            Ok(_) => Err(Misfit::Unknown),
            Err(_) => Err(Misfit::Refused(if digit { 457 } else { 72 })),
        },
        "UUID" => match uuid::Uuid::parse_str(value) {
            Ok(_) if value.len() == 36 => Ok(literal(value)),
            Ok(_) => Err(Misfit::Unknown),
            Err(_) => Err(Misfit::Refused(376)),
        },
        "Date" => moment(value.len() == 10 && jiff::civil::Date::strptime("%Y-%m-%d", value).is_ok(), 38),
        "DateTime" => moment(is_datetime(value), 41),
        _ if kind.starts_with("DateTime64(") => {
            let (seconds, fraction) = value.split_once('.').unwrap_or((value, "0"));
            moment(is_datetime(seconds) && fraction.chars().all(|c| c.is_ascii_digit()), 41)
        }
        _ => match kind.strip_prefix("Array(").and_then(|rest| rest.strip_suffix(')')) {
            Some(_) if !value.starts_with('[') => Err(Misfit::Refused(130)),
            Some(inner) if is_array(inner, value) => Ok(value.to_owned()),
            Some(_) => Err(Misfit::Unknown),
            None => integer(kind, value).map(|()| value.to_owned()),
        },
    }
}

fn is_datetime(value: &str) -> bool {
    value.len() == 19 && jiff::civil::DateTime::strptime("%Y-%m-%d %H:%M:%S", value).is_ok()
}

fn integer(kind: &str, value: &str) -> Result<(), Misfit> {
    let unsigned = kind.strip_prefix('U').unwrap_or(kind);
    let bits = match unsigned {
        "Int8" => 8,
        "Int16" => 16,
        "Int32" => 32,
        "Int64" => 64,
        _ => return Err(Misfit::Unknown),
    };
    let digits = if unsigned == kind { value.strip_prefix('-').unwrap_or(value) } else { value };
    let plain = digits.chars().all(|c| c.is_ascii_digit()) && (digits == "0" || !digits.starts_with('0'));
    if value.is_empty() {
        return Err(Misfit::Refused(32));
    }
    if digits.is_empty() || !plain {
        return Err(Misfit::Refused(457));
    }
    let range = if unsigned == kind { -(1_i128 << (bits - 1))..1_i128 << (bits - 1) } else { 0..1_i128 << bits };
    if value.parse().is_ok_and(|number| range.contains(&number)) { Ok(()) } else { Err(Misfit::Unknown) }
}

/// Whether this is a list of quoted strings, or of integers that fit.
fn is_array(inner: &str, value: &str) -> bool {
    let Some(items) = value.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')) else { return false };
    if items.trim().is_empty() {
        return true;
    }
    if inner != "String" {
        return items.split(',').all(|item| integer(inner, item.trim()).is_ok());
    }
    let mut chars = items.chars().peekable();
    loop {
        while chars.next_if_eq(&' ').is_some() {}
        if chars.next() != Some('\'') || unquote(&mut chars, '\'').is_err() {
            return false;
        }
        while chars.next_if_eq(&' ').is_some() {}
        match chars.next() {
            None => return true,
            Some(',') => {}
            Some(_) => return false,
        }
    }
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
        assert!(!matches("ab...ba", "aba"), "the two ends must not overlap");
    }

    fn expanded(query: &Query) -> Result<Result<String, Unsupported>> {
        expand(&crate::SimCluster::shape(1, 1).build().node("s1r1"), query)
    }

    #[test]
    fn parameters_are_quoted_by_type() {
        let query = Query::new("SELECT {t:Identifier}, {s:String}, {n:UInt64}, '{not:Param}', {'a': 1}")
            .param("t", "a`b")
            .param("s", "it's")
            .param("n", 7);
        assert_eq!(expanded(&query).unwrap().unwrap(), r"SELECT `a\`b`, 'it\'s', 7, '{not:Param}', {'a': 1}");
    }

    /// `tests/common/mod.rs` lists which value fits which type.
    #[test]
    fn a_parameter_must_be_set_and_its_value_stays_out_of_the_error() {
        let unset = expanded(&Query::new("SELECT {x:String}"));
        assert!(matches!(unset, Err(Error::Sql { code: Some(456), .. })), "{unset:?}");
        let refused = expanded(&Query::new("SELECT {x:UInt8}").param("x", "s3cret")).unwrap_err().to_string();
        let unknown =
            expanded(&Query::new("SELECT {x:Map(String, String)}").param("x", "s3cret")).unwrap().unwrap_err();
        assert!(!refused.contains("s3cret") && !unknown.contains("s3cret"), "{refused} {unknown}");
    }
}
