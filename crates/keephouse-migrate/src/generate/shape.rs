//! Tables and views as the server spells them, taken apart.

use std::collections::BTreeMap;

use keephouse_core::sql::literal;
use keephouse_sql::{Tokens, split};

use super::text::{called, canonical, key, says, skip};
use crate::action::plain;

/// A table. The texts are the server's own.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Shape {
    pub columns: Vec<Column>,
    pub indexes: Vec<Part>,
    pub projections: Vec<Part>,
    /// The name of the engine, and its arguments with their brackets. The path in Keeper is not one
    /// of them.
    pub engine: (String, String),
    pub path: Option<String>,
    pub partition_by: Option<String>,
    /// Only if a statement had it. Else it is the sorting key.
    pub primary_key: Option<String>,
    pub order_by: Option<String>,
    pub ttl: Option<String>,
    pub settings: BTreeMap<String, String>,
    pub comment: Option<String>,
    /// What the JSON has no word for, such as constraints. It is left as it is.
    pub rest: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Column {
    pub name: String,
    pub kind: String,
    /// `DEFAULT` or another word, and the expression.
    pub value: Option<(String, String)>,
    pub comment: Option<String>,
    pub codec: Option<String>,
    pub ttl: Option<String>,
}

/// An index or a projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Part {
    pub name: String,
    pub expression: String,
    /// `TYPE minmax GRANULARITY 1`
    pub kind: String,
}

/// A materialized view, or a plain one that stands for it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct View {
    pub to: Option<String>,
    pub query: String,
}

/// In the order in which the server writes them.
const CLAUSES: [&str; 7] = ["PARTITION BY", "PRIMARY KEY", "ORDER BY", "SAMPLE BY", "TTL", "SETTINGS", "COMMENT"];

impl Shape {
    /// `None` when the text holds something this code does not know.
    pub fn read(text: &str) -> Option<Self> {
        let words = Tokens::of(text);
        let list = words.find(0, |i| words.text(i) == "(");
        let mut shape = Self::default();
        for part in words.list(list + 1..words.after(list) - 1) {
            shape.entry(&Tokens::of(words.slice(part)))?;
        }
        let mut at = words.after(list);
        if !skip(&words, &mut at, "ENGINE =") {
            return None;
        }
        // The server puts some names in backticks, such as `Null`.
        let name = words.name(at)?;
        let arguments = if words.text(at + 1) == "(" { at + 1..words.after(at + 1) } else { at + 1..at + 1 };
        at = arguments.end;
        shape.engine = (name, words.slice(arguments).to_owned());
        while at < words.len() {
            let clause = CLAUSES.iter().position(|c| says(&words, at, c))?;
            let start = at + CLAUSES[clause].split(' ').count();
            let next = |i: usize| CLAUSES[clause + 1..].iter().any(|c| says(&words, i, c));
            // The first word belongs to the clause even if it is a column named TTL.
            at = words.find(words.after(start), next);
            let text = words.slice(start..at).to_owned();
            match CLAUSES[clause] {
                "PARTITION BY" => shape.partition_by = Some(text).filter(|t| !key(t).is_empty()),
                "PRIMARY KEY" => shape.primary_key = Some(text),
                "ORDER BY" => shape.order_by = Some(text),
                "TTL" => shape.ttl = Some(text),
                "SETTINGS" => {
                    for part in words.list(start..at) {
                        let (name, value) = words.slice(part).split_once('=')?;
                        shape.settings.insert(name.trim().to_owned(), value.trim().to_owned());
                    }
                }
                "COMMENT" => shape.comment = Some(text).filter(|t| t != "''"),
                other => shape.rest.push(format!("{other} {text}")),
            }
        }
        // ClickHouse 26.3 keeps this word as it came, and then no mutation can compute the default.
        let word = "CURRENT_TIMESTAMP";
        if !shape.columns.iter().any(|c| c.name.eq_ignore_ascii_case(word)) {
            for (_, text) in shape.columns.iter_mut().filter_map(|c| c.value.as_mut()) {
                *text = called(text, word, "now()");
            }
        }
        Some(shape)
    }

    fn entry(&mut self, words: &Tokens<'_>) -> Option<()> {
        if words.text(0).starts_with('`') {
            let (column, rest) = Column::read(words)?;
            self.columns.push(column);
            self.rest.extend(rest);
            return Some(());
        }
        let name = words.name(1)?;
        let all = words.len();
        match words.text(0) {
            "INDEX" => {
                let kind = words.find(words.after(2), |i| says(words, i, "TYPE"));
                self.indexes.push(Part {
                    name,
                    expression: words.slice(2..kind).to_owned(),
                    kind: words.slice(kind..all).to_owned(),
                });
            }
            "PROJECTION" => {
                self.projections.push(Part { name, expression: words.slice(2..all).to_owned(), kind: String::new() });
            }
            _ => self.rest.push(words.slice(0..all).to_owned()),
        }
        Some(())
    }

    /// The setting's value without the ways to write it: `'1'`, `1` and `true` mean the same.
    pub fn setting(&self, name: &str) -> Option<String> {
        let value = self.settings.get(name)?;
        Some(match value.as_str() {
            "true" => "1".to_owned(),
            "false" => "0".to_owned(),
            _ => Tokens::of(value).string(0).unwrap_or_else(|| value.clone()),
        })
    }
}

impl Column {
    /// The column, and what the JSON has no word for.
    fn read(words: &Tokens<'_>) -> Option<(Self, Vec<String>)> {
        let mut at = if words.text(2) == "(" { words.after(2) } else { 2 };
        let mut column = Self { name: words.name(0)?, kind: words.slice(1..at).to_owned(), ..Self::default() };
        let mut rest = Vec::new();
        let next = |i: usize| {
            matches!((words.text(i), words.text(i + 1)), ("CODEC" | "STATISTICS" | "SETTINGS", "(") | ("TTL", _))
                || says(words, i, "COMMENT") && words.string(i + 1).is_some()
        };
        while at < words.len() {
            let start = at + 1;
            let word = words.text(at);
            // Only EPHEMERAL may come without an expression.
            let empty = word == "EPHEMERAL" && (start == words.len() || next(start));
            at = if empty { start } else { words.find(words.after(start), next) };
            let text = words.slice(start..at).to_owned();
            // An ALTER writes this where a CREATE writes nothing.
            let text = if empty { format!("defaultValueOfTypeName({})", literal(&column.kind)) } else { text };
            match word {
                "DEFAULT" | "MATERIALIZED" | "ALIAS" | "EPHEMERAL" => {
                    column.value = Some((word.to_owned(), text));
                }
                "COMMENT" => column.comment = Some(text).filter(|t| t != "''"),
                "CODEC" => column.codec = Some(text),
                "TTL" => column.ttl = Some(text),
                "STATISTICS" | "SETTINGS" => rest.push(format!("{word} {text} of {}", words.text(0))),
                _ => return None,
            }
        }
        Some((column, rest))
    }
}

impl Part {
    pub fn is(&self, other: &Self) -> bool {
        same(&self.expression, &other.expression) && same(&self.kind, &other.kind)
    }
}

impl View {
    pub fn read(text: &str) -> Option<Self> {
        let words = Tokens::of(text);
        let start = words.find(0, |i| says(&words, i, "AS")) + 1;
        let to = split(text).ok()?.first()?.describe().to.and_then(|to| Some(plain(&to)?.name));
        let query = words.slice(start..words.len()).to_owned();
        (!query.is_empty()).then_some(Self { to, query })
    }

    pub fn is(&self, other: &Self) -> bool {
        self.to == other.to && same(&self.query, &other.query)
    }
}

pub(super) fn same(a: &str, b: &str) -> bool {
    canonical(a) == canonical(b)
}

pub(super) fn both(a: Option<&String>, b: Option<&String>) -> bool {
    a.map(|a| canonical(a)) == b.map(|b| canonical(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_is_taken_apart() {
        let read = |columns: &str| {
            let shape = Shape::read(&format!("CREATE TABLE db.t ({columns}) ENGINE = Null")).unwrap();
            shape.columns.into_iter().filter_map(|c| c.value).map(|(_, text)| text).collect::<Vec<_>>()
        };
        assert_eq!(
            read("`a` DateTime DEFAULT CURRENT_TIMESTAMP, `b` Date DEFAULT toDate(current_timestamp) + 1"),
            ["now()", "toDate(now()) + 1"]
        );
        let kept = ["CURRENT_TIMESTAMP()", "concat('CURRENT_TIMESTAMP', x)"];
        assert_eq!(read(&format!("`a` String DEFAULT {}, `b` String DEFAULT {}", kept[0], kept[1])), kept);
        // Here it is a column.
        assert_eq!(read("`current_timestamp` UInt8, `a` UInt8 ALIAS current_timestamp"), ["current_timestamp"]);

        // As ClickHouse 26.12 writes it.
        let text = "CREATE TABLE db.t (`id` UInt64, `odd ``name` LowCardinality(String) DEFAULT concat('a, (', s) COMMENT 'c' \
                    CODEC(ZSTD(2)) TTL d + toIntervalWeek(1), `COMMENT` UInt8 MATERIALIZED TTL + 1, `e` Int64 EPHEMERAL, \
                    `x` String STATISTICS(uniq) SETTINGS (min_compress_block_size = 100000), \
                    INDEX a (id) TYPE minmax GRANULARITY 1, INDEX b lower(s) TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 4, \
                    CONSTRAINT q CHECK id > 1, PROJECTION p (SELECT s, count() GROUP BY s)) \
                    ENGINE = ReplacingMergeTree(v) PARTITION BY toYYYYMM(d) PRIMARY KEY id ORDER BY (id, TTL) SAMPLE BY id \
                    TTL d + toIntervalDay(1), d + toIntervalDay(2) TO DISK 'default' \
                    SETTINGS index_granularity = 8192, storage_policy = 'default', a = true COMMENT 'all'";
        let shape = Shape::read(text).unwrap();
        let column = |name: &str, kind: &str| Column { name: name.into(), kind: kind.into(), ..Column::default() };
        let value = |word: &str, text: &str| Some((word.to_owned(), text.to_owned()));
        assert_eq!(
            shape.columns,
            [
                column("id", "UInt64"),
                Column {
                    value: value("DEFAULT", "concat('a, (', s)"),
                    comment: Some("'c'".into()),
                    codec: Some("(ZSTD(2))".into()),
                    ttl: Some("d + toIntervalWeek(1)".into()),
                    ..column("odd `name", "LowCardinality(String)")
                },
                Column { value: value("MATERIALIZED", "TTL + 1"), ..column("COMMENT", "UInt8") },
                Column { value: value("EPHEMERAL", "defaultValueOfTypeName('Int64')"), ..column("e", "Int64") },
                column("x", "String"),
            ]
        );
        assert_eq!(shape.indexes[0].expression, "(id)");
        assert_eq!(shape.indexes[1].kind, "TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 4");
        assert_eq!(shape.projections[0].expression, "(SELECT s, count() GROUP BY s)");
        assert_eq!(shape.engine, ("ReplacingMergeTree".into(), "(v)".into()));
        assert_eq!(shape.order_by.as_deref(), Some("(id, TTL)"));
        assert_eq!(shape.primary_key.as_deref(), Some("id"));
        assert_eq!(shape.ttl.as_deref(), Some("d + toIntervalDay(1), d + toIntervalDay(2) TO DISK 'default'"));
        assert_eq!((shape.setting("a"), shape.setting("storage_policy")), (Some("1".into()), Some("default".into())));
        assert_eq!(shape.comment.as_deref(), Some("'all'"));
        assert_eq!(
            shape.rest,
            [
                "STATISTICS (uniq) of `x`",
                "SETTINGS (min_compress_block_size = 100000) of `x`",
                "CONSTRAINT q CHECK id > 1",
                "SAMPLE BY id"
            ]
        );
        assert_eq!(Shape::read("CREATE TABLE t (`a` UInt8 SPARSE yes) ENGINE = Null"), None);
        assert_eq!(Shape::read("CREATE TABLE t (`a` UInt8) ENGINE = `Null` WITH LOVE"), None);
    }

    #[test]
    fn a_view_is_taken_apart() {
        let read = |text: &str| View::read(text).unwrap();
        let view = |to: Option<&str>, query: &str| View { to: to.map(str::to_owned), query: query.into() };
        for (text, expected) in [
            ("CREATE MATERIALIZED VIEW db.v TO db.t (`a` UInt8) AS SELECT 1 AS a", view(Some("t"), "SELECT 1 AS a")),
            ("CREATE VIEW db.v (`a` UInt8) AS WITH x AS (SELECT 1) SELECT * FROM x", {
                view(None, "WITH x AS (SELECT 1) SELECT * FROM x")
            }),
            ("CREATE MATERIALIZED VIEW db.v TO db.t (`a` UInt8) COMMENT 'x' AS SELECT 1 AS a", {
                view(Some("t"), "SELECT 1 AS a")
            }),
        ] {
            assert_eq!(read(text), expected);
        }
    }
}
