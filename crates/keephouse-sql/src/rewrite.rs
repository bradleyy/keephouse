//! Adds or replaces the `ON CLUSTER` clause, and adds conditions to a `WHERE`.

use std::ops::Range;

use keephouse_core::sql::literal;

use crate::alter::AlterKind;
use crate::column::{assignments, value};
use crate::cursor::Cursor;
use crate::describe::{Cluster, Kind, Object, describe};
use crate::lexer::{Lexer, Token, TokenKind};
use crate::split::split;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RewriteError {
    #[error("cannot add ON CLUSTER: the cluster name is empty")]
    EmptyCluster,
    #[error("cannot add ON CLUSTER: keephouse does not know this kind of statement; write the clause yourself")]
    NotUnderstood,
    #[error(
        "cannot add ON CLUSTER: ClickHouse does not take it in this kind of statement; send the statement without it"
    )]
    NoSuchClause,
    #[error("cannot add ON CLUSTER: {0}")]
    Refused(&'static str),
}

pub(crate) fn with_on_cluster(text: &str, tokens: &[Token], cluster: &str) -> Result<String, RewriteError> {
    if cluster.is_empty() {
        return Err(RewriteError::EmptyCluster);
    }
    let (description, place) = describe(text, tokens);
    let (before, mut clause, after) = match place {
        Some(Cluster::Named(token)) => (&text[..token.start], literal(cluster), &text[token.end..]),
        Some(Cluster::Missing(at)) => (&text[..at], format!(" ON CLUSTER {}", literal(cluster)), &text[at..]),
        Some(Cluster::Refused(reason)) => return Err(RewriteError::Refused(reason)),
        None if description.kind == Kind::Other => return Err(RewriteError::NotUnderstood),
        None if description.kind == Kind::Insert => {
            return Err(RewriteError::Refused(
                "ClickHouse does not take it in an INSERT; a replicated table copies the rows itself, so run the INSERT on one replica and not on each node",
            ));
        }
        None => return Err(RewriteError::NoSuchClause),
    };
    // Two strings side by side would read as one string with a quote in it.
    if after.starts_with('\'') {
        clause.push(' ');
    }
    Ok([before, clause.as_str(), after].concat())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConditionError {
    #[error(
        "cannot add a condition: keephouse finds no WHERE of a DELETE or UPDATE here; write the condition into the statement yourself"
    )]
    NoWhere,
    #[error("cannot add this condition: it must be one expression, with every bracket closed and no comments")]
    NotAnExpression,
}

pub(crate) fn with_condition(text: &str, tokens: &[Token], condition: &str) -> Result<String, ConditionError> {
    if !is_expression(condition) {
        return Err(ConditionError::NotAnExpression);
    }
    let mut out = String::new();
    let mut done = 0;
    for old in conditions(text, tokens).ok_or(ConditionError::NoWhere)? {
        out += &text[done..old.start];
        out += &format!("({}) AND ({condition})", &text[old.clone()]);
        done = old.end;
    }
    Ok(out + &text[done..])
}

fn is_expression(text: &str) -> bool {
    let tokens: Vec<Token> = Lexer::new(text).filter(|t| t.kind != TokenKind::Whitespace).collect();
    let is_one = split(text).is_ok_and(|parts| parts.len() == 1 && parts[0].inline_data.is_none());
    let mut cursor = Cursor::new(text, &tokens);
    is_one
        && !tokens.iter().any(|t| matches!(t.kind, TokenKind::Comment | TokenKind::Semicolon))
        && value(&mut cursor).is_some()
        && cursor.peek().is_none()
}

/// Where the conditions of a statement are that only updates or deletes rows.
fn conditions(text: &str, tokens: &[Token]) -> Option<Vec<Range<usize>>> {
    let (description, _) = describe(text, tokens);
    let mut c = Cursor::new(text, tokens);
    let start: &[&str] = match description.kind {
        Kind::Delete => &["DELETE FROM"],
        Kind::Update => &["UPDATE"],
        Kind::Alter(Object::Table) => &["ALTER TABLE", "ALTER TEMPORARY TABLE"],
        _ => return None,
    };
    start.iter().any(|words| c.keywords(words)).then_some(())?;
    c.object_name()?;
    if c.keywords("ON CLUSTER") {
        c.bump();
    }
    let mut found = Vec::new();
    if description.commands.is_empty() {
        let updates = c.keywords("SET");
        found.push(condition(&mut c, updates)?);
    }
    for command in &description.commands {
        let mut inside = if c.at_sign("(") { c.group() } else { c };
        let updates = command.kind == AlterKind::Update && inside.keywords("UPDATE");
        if !updates && !(command.kind == AlterKind::Delete && inside.keywords("DELETE")) {
            return None;
        }
        found.push(condition(&mut inside, updates)?);
        if c.at_sign("(") {
            c.skip();
        } else {
            c = inside;
        }
        c.sign(",");
    }
    // Anything else would mean that a part was misread.
    c.at_end_clauses().then_some(found)
}

/// `a = 1 IN PARTITION 2 WHERE …`, where only an update has the first part.
fn condition(c: &mut Cursor<'_>, updates: bool) -> Option<Range<usize>> {
    if updates {
        assignments(c)?;
    }
    if c.keywords("IN PARTITION") {
        c.keywords("ID");
        value(c)?;
    }
    c.keywords("WHERE").then_some(())?;
    let start = *c;
    value(c)?;
    Some(c.since(&start))
}
