//! Definitions of columns, TTL rules and assignments.

use crate::cursor::Cursor;
use crate::expression::value;
use crate::lexer::TokenKind;

/// A column as CREATE TABLE, ADD COLUMN or MODIFY COLUMN states it. Texts are as they are written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// The parts of a nested column are joined by dots.
    pub name: String,
    /// `None` if the statement does not say, as in `MODIFY COLUMN a DEFAULT 1`. The column can still
    /// become `Nullable` through [`Self::null`] or a `DEFAULT NULL`.
    pub type_name: Option<String>,
    /// `NULL` is `Some(true)`, and `NOT NULL` is `Some(false)`. They stand next to the type.
    pub null: Option<bool>,
    pub default: Option<ColumnDefault>,
    pub ttl: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDefault {
    pub kind: DefaultKind,
    /// `None` for `AUTO_INCREMENT`, and for `EPHEMERAL` without a value.
    pub expression: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DefaultKind {
    Default,
    Materialized,
    Alias,
    Ephemeral,
    AutoIncrement,
}

fn at_clause(c: &Cursor<'_>) -> bool {
    c.at_any(&[
        "DEFAULT",
        "MATERIALIZED",
        "ALIAS",
        "EPHEMERAL",
        "AUTO_INCREMENT",
        "NULL",
        "NOT NULL",
        "COMMENT",
        "CODEC",
        "STATISTICS",
        "TTL",
        "PRIMARY KEY",
        "SETTINGS",
        "COLLATE",
        "FIRST",
        "AFTER",
        "REMOVE",
        "MODIFY SETTING",
        "RESET SETTING",
    ])
}

/// Moves past a type and returns its text.
fn type_name(c: &mut Cursor<'_>) -> Option<String> {
    /// The second and third words of types such as `CHAR LARGE OBJECT (10)`.
    const MORE_WORDS: [&str; 10] = [
        "PRECISION",
        "VARYING",
        "LARGE OBJECT VARYING",
        "LARGE OBJECT",
        "CHAR VARYING",
        "CHAR LARGE OBJECT",
        "CHARACTER VARYING",
        "CHARACTER LARGE OBJECT",
        "CHAR",
        "CHARACTER",
    ];
    let start = *c;
    c.identifier()?;
    MORE_WORDS.iter().any(|words| c.keywords(words));
    if c.at_sign("(") {
        c.skip();
    }
    // `INT(11) UNSIGNED`
    let _ = c.keywords("UNSIGNED") || c.keywords("SIGNED");
    Some(c.slice(c.since(&start)).to_owned())
}

/// Moves past the definition of a column. `None` if a part of it is not understood.
pub(crate) fn column(c: &mut Cursor<'_>) -> Option<Column> {
    const DEFAULTS: [(&str, DefaultKind); 5] = [
        ("DEFAULT", DefaultKind::Default),
        ("MATERIALIZED", DefaultKind::Materialized),
        ("ALIAS", DefaultKind::Alias),
        ("EPHEMERAL", DefaultKind::Ephemeral),
        ("AUTO_INCREMENT", DefaultKind::AutoIncrement),
    ];
    let mut found = Column { name: c.dotted_name()?, type_name: None, null: None, default: None, ttl: None };
    // `ALTER COLUMN a TYPE String`, but `TYPE` may also be the type's own name.
    let mut ahead = *c;
    if ahead.keywords("TYPE") && ahead.peek().is_some_and(|t| t.kind != TokenKind::Comma) && !at_clause(&ahead) {
        *c = ahead;
    }
    if c.peek().is_some_and(|t| matches!(t.kind, TokenKind::BareWord | TokenKind::QuotedName)) && !at_clause(c) {
        found.type_name = type_name(c);
    }
    while c.peek().is_some_and(|t| t.kind != TokenKind::Comma && t.kind != TokenKind::Close) && !c.at_end_clauses() {
        if let Some((_, kind)) = DEFAULTS.iter().find(|(word, _)| c.keywords(word)) {
            let expression = match kind {
                DefaultKind::AutoIncrement => None,
                // Its value may be missing.
                DefaultKind::Ephemeral if at_clause(c) => None,
                DefaultKind::Ephemeral => value(c),
                _ => Some(value(c)?),
            };
            found.default = Some(ColumnDefault { kind: *kind, expression });
        } else if c.keywords("NULL") {
            found.null = Some(true);
        } else if c.keywords("NOT NULL") {
            found.null = Some(false);
        } else if c.keywords("TTL") {
            found.ttl = Some(value(c)?);
        } else if c.keywords("COMMENT") {
            c.string()?;
        } else if c.keywords("CODEC") || c.keywords("STATISTICS") || c.keywords("SETTINGS") {
            if !c.at_sign("(") {
                return None;
            }
            c.skip();
        } else if c.keywords("COLLATE") {
            c.identifier_or_string()?;
        } else if c.keywords("AFTER") {
            c.dotted_name()?;
        } else if c.keywords("REMOVE") {
            c.identifier()?;
        } else if c.keywords("MODIFY SETTING") || c.keywords("RESET SETTING") {
            // The rest of the statement: every comma is a part of it.
            while c.peek().is_some_and(|t| t.kind != TokenKind::Close) && !c.at_end_clauses() {
                c.skip();
            }
        } else if !c.keywords("FIRST") && !c.keywords("PRIMARY KEY") {
            return None;
        }
    }
    Some(found)
}

/// The columns in the brackets of a CREATE TABLE. `None` if one of them is not understood.
pub(crate) fn columns(group: &Cursor<'_>) -> Option<Vec<Column>> {
    const OTHERS: [&str; 5] = ["INDEX", "CONSTRAINT", "PROJECTION", "PRIMARY KEY", "FOREIGN KEY"];
    let is_column = |item: &Cursor<'_>| !item.at_any(&OTHERS);
    let read = |mut item: Cursor<'_>| column(&mut item).filter(|_| item.peek().is_none());
    group.list().into_iter().filter(is_column).map(read).collect()
}

/// Whether a rule after MODIFY TTL deletes rows. The others take them to another disk or pack them better.
/// Also true if one is not understood.
pub(crate) fn ttl_deletes(mut c: Cursor<'_>) -> bool {
    loop {
        value(&mut c);
        if c.keywords("TO DISK") || c.keywords("TO VOLUME") {
            c.keywords("IF EXISTS");
        } else if !c.keywords("RECOMPRESS CODEC") {
            return true;
        }
        c.skip();
        if !c.sign(",") {
            return c.peek().is_some();
        }
    }
}

/// Moves past `a = 1, b = 2` and returns the names.
pub(crate) fn assignments(c: &mut Cursor<'_>) -> Option<Vec<String>> {
    let mut names = Vec::new();
    loop {
        let mut ahead = *c;
        // After the first, anything else belongs to whatever comes next.
        if !names.is_empty() && !ahead.sign(",") {
            return Some(names);
        }
        let name = ahead.dotted_name();
        match name.filter(|_| ahead.sign("=")) {
            Some(name) => names.push(name),
            None if names.is_empty() => return None,
            None => return Some(names),
        }
        value(&mut ahead)?;
        *c = ahead;
    }
}
