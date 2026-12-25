//! The JSON that says what the tables should look like.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use keephouse_core::sql::{ident, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal, Result};
use keephouse_sql::{TokenKind, Tokens};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The version of the format that this crate reads.
pub const FORMAT: u32 = 1;

/// Every table and materialized view of one folder of migrations. [`crate::generate`] describes the
/// JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    pub format: u32,
    #[serde(default)]
    pub tables: Vec<Table>,
    #[serde(default)]
    pub materialized_views: Vec<MaterializedView>,
}

#[derive(Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    /// `ReplacingMergeTree(version)`
    pub engine: String,
    /// Tables of the MergeTree family need it. Empty for rows in no order.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub order_by: Option<Vec<String>>,
    /// Only if it is shorter than `order_by`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub primary_key: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub partition_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ttl: Option<String>,
    #[serde(default)]
    pub settings: BTreeMap<String, Value>,
    #[serde(default)]
    pub indexes: Vec<Index>,
    #[serde(default)]
    pub projections: Vec<Projection>,
    #[serde(default)]
    pub comment: String,
}

#[derive(Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    /// At most one of `default`, `materialized`, `alias` and `ephemeral`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub default: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub materialized: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub alias: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ephemeral: Option<String>,
    /// `Delta, ZSTD(3)`
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub codec: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ttl: Option<String>,
    #[serde(default)]
    pub comment: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Index {
    pub name: String,
    pub expression: String,
    /// `bloom_filter(0.01)`
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub granularity: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Projection {
    pub name: String,
    /// `SELECT * ORDER BY customer`
    pub query: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializedView {
    pub name: String,
    /// The table that gets the rows.
    pub to: String,
    pub query: String,
}

/// Any expression may hold a key, as in `HMAC('sha256', email, 'key')`, so only the names are shown.
macro_rules! shows_its_name {
    ($($part:ident),*) => {$(
        impl fmt::Debug for $part {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($part)).field("name", &self.name).finish_non_exhaustive()
            }
        }
    )*};
}
shows_its_name!(Table, Column, Index, Projection, MaterializedView);

impl Schema {
    /// Read the JSON and check what can be checked without a server.
    ///
    /// # Errors
    /// When it is not such a JSON, or [`Error::Refused`] with everything that is wrong in it.
    pub fn parse(json: &str) -> Result<Self> {
        let schema: Self =
            serde_json::from_str(json).map_err(|e| Error::Config(format!("cannot read the schema: {}", brief(e))))?;
        schema.check()?;
        Ok(schema)
    }

    pub(super) fn check(&self) -> Result<()> {
        if self.format != FORMAT {
            let reason = format!("the schema has format {}, and this version of keephouse reads {FORMAT}", self.format);
            return Err(Refusal::new("schema", reason).into());
        }
        let mut problems = Vec::new();
        let names = self.tables.iter().map(|t| &t.name).chain(self.materialized_views.iter().map(|v| &v.name));
        problems.extend(repeated(names));
        for table in &self.tables {
            problems.extend(table.problems().into_iter().map(|p| format!("table `{}`: {p}", table.name)));
        }
        for view in &self.materialized_views {
            let found = usable(&view.name).err().into_iter().chain(sound("query", &view.query, true).err());
            problems.extend(found.map(|p| format!("materialized view `{}`: {p}", view.name)));
        }
        if problems.is_empty() {
            return Ok(());
        }
        Err(Error::Refused(problems.into_iter().map(|p| Refusal::new("schema", p)).collect()))
    }
}

impl Table {
    fn problems(&self) -> Vec<String> {
        let mut checks = vec![usable(&self.name), sound("engine", &self.engine, false)];
        let engine = Tokens::of(&self.engine);
        let name = engine.text(0);
        if engine.text(1) != "(" && engine.len() > 1 || engine.len() > 1 && engine.after(1) != engine.len() {
            checks.push(Err("`engine` is one engine, such as ReplacingMergeTree(version)".into()));
        }
        if name.ends_with("MergeTree") && self.order_by.is_none() {
            checks.push(Err(format!("{name} needs `order_by`; [] stands for no order")));
        }
        for column in &self.columns {
            checks.push(usable(&column.name));
            checks.push(sound("type", &column.kind, false));
            let expressions = column.expressions().map(|(_, value)| value);
            if expressions.iter().filter(|e| e.is_some()).count() > 1 {
                let name = &column.name;
                checks.push(Err(format!(
                    "`{name}` can have only one of `default`, `materialized`, `alias` and `ephemeral`"
                )));
            }
            checks.extend(expressions.into_iter().flatten().map(|e| sound(&column.name, e, false)));
            checks.extend(column.codec.iter().map(|codec| sound("codec", codec, true)));
            checks.extend(column.ttl.iter().map(|ttl| sound("ttl", ttl, false)));
        }
        let keys = self.order_by.iter().chain(&self.primary_key).flatten();
        checks.extend(keys.map(|key| sound("order_by", key, false)));
        checks.extend(self.partition_by.iter().map(|key| sound("partition_by", key, false)));
        checks.extend(self.ttl.iter().map(|ttl| sound("ttl", ttl, true)));
        for (name, value) in &self.settings {
            checks.push(usable(name));
            if !matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_)) {
                checks.push(Err(format!("the setting `{name}` has to be a text, a number, true or false")));
            }
        }
        for index in &self.indexes {
            checks.push(usable(&index.name));
            checks.push(sound(&index.name, &index.expression, false));
            checks.push(sound(&index.name, &index.kind, false));
        }
        for projection in &self.projections {
            checks.push(usable(&projection.name));
            checks.push(sound(&projection.name, &projection.query, true));
        }
        let mut problems: Vec<String> = checks.into_iter().filter_map(std::result::Result::err).collect();
        problems.extend(repeated(self.columns.iter().map(|c| &c.name)));
        problems.extend(repeated(self.indexes.iter().map(|i| &i.name)));
        problems.extend(repeated(self.projections.iter().map(|p| &p.name)));
        problems
    }

    pub(super) fn create(&self) -> String {
        let columns = self.columns.iter().map(Column::definition);
        let indexes = self.indexes.iter().map(|i| {
            let granularity = i.granularity.map_or_else(String::new, |g| format!(" GRANULARITY {g}"));
            format!("INDEX {} {} TYPE {}{granularity}", ident(&i.name), i.expression, i.kind)
        });
        let projections = self.projections.iter().map(|p| format!("PROJECTION {} ({})", ident(&p.name), p.query));
        let key = |parts: &Vec<String>| match parts.as_slice() {
            [] => "tuple()".to_owned(),
            [one] => one.clone(),
            _ => format!("({})", parts.join(", ")),
        };
        let settings = self.settings.iter().map(|(name, value)| {
            let value = value.as_str().map_or_else(|| value.to_string(), literal);
            format!("{name} = {value}")
        });
        let settings = settings.collect::<Vec<_>>().join(", ");
        let clauses = [
            ("PARTITION BY", self.partition_by.clone()),
            ("PRIMARY KEY", self.primary_key.as_ref().map(key)),
            ("ORDER BY", self.order_by.as_ref().map(key)),
            ("TTL", self.ttl.clone()),
            ("SETTINGS", Some(settings).filter(|s| !s.is_empty())),
            ("COMMENT", (!self.comment.is_empty()).then(|| literal(&self.comment))),
        ];
        create_table(&self.name, columns.chain(indexes).chain(projections).collect(), &self.engine, &clauses)
    }
}

impl Column {
    fn expressions(&self) -> [(&'static str, &Option<String>); 4] {
        [
            ("DEFAULT", &self.default),
            ("MATERIALIZED", &self.materialized),
            ("ALIAS", &self.alias),
            ("EPHEMERAL", &self.ephemeral),
        ]
    }

    fn definition(&self) -> String {
        let mut text = format!("{} {}", ident(&self.name), self.kind);
        // The oldest servers want them in this order.
        for (word, value) in self.expressions() {
            text.extend(value.iter().map(|v| format!(" {word} {v}")));
        }
        if !self.comment.is_empty() {
            text.push_str(&format!(" COMMENT {}", literal(&self.comment)));
        }
        text.extend(self.codec.iter().map(|codec| format!(" CODEC({codec})")));
        text.extend(self.ttl.iter().map(|ttl| format!(" TTL {ttl}")));
        text
    }
}

impl MaterializedView {
    pub(super) fn create(&self) -> String {
        create_view(&self.name, &self.to, &self.query)
    }
}

pub(super) fn create_view(name: &str, to: &str, query: &str) -> String {
    format!("CREATE MATERIALIZED VIEW {} TO {} AS\n{}", ident(name), ident(to), query.trim())
}

/// A CREATE TABLE as a person would lay it out.
pub(super) fn create_table(name: &str, parts: Vec<String>, engine: &str, clauses: &[(&str, Option<String>)]) -> String {
    let mut text = format!("CREATE TABLE {}\n(\n    {}\n)\nENGINE = {engine}", ident(name), parts.join(",\n    "));
    for (word, value) in clauses {
        text.extend(value.iter().map(|value| format!("\n{word} {value}")));
    }
    text
}

fn repeated<'a>(names: impl Iterator<Item = &'a String>) -> Vec<String> {
    let mut seen = BTreeSet::new();
    names.filter(|name| !seen.insert(*name)).map(|name| format!("`{name}` is there twice")).collect()
}

fn usable(name: &str) -> Result<(), String> {
    if name.trim().is_empty() || name.contains(char::is_control) {
        return Err(format!("{name:?} is not a usable name"));
    }
    Ok(())
}

/// The text can stand inside a statement and end where it ends here.
fn sound(what: &str, text: &str, list: bool) -> Result<(), String> {
    let mut open = Vec::new();
    let mut empty = true;
    for token in keephouse_sql::Lexer::new(text) {
        let word = &text[token.start..token.end];
        empty &= !token.is_significant();
        match token.kind {
            TokenKind::Open => open.push(match word {
                "(" => ")",
                "[" => "]",
                _ => "}",
            }),
            TokenKind::Close if open.pop() != Some(word) => {
                return Err(format!("the brackets of `{what}` do not fit together"));
            }
            TokenKind::Comma if open.is_empty() && !list => {
                return Err(format!("`{what}` has a comma outside brackets"));
            }
            TokenKind::Comment => return Err(format!("`{what}` holds a comment; leave it out")),
            TokenKind::Semicolon | TokenKind::VerticalDelimiter => return Err(format!("`{what}` holds a `;`")),
            TokenKind::Error(error) => return Err(format!("`{what}`: {error}")),
            _ => {}
        }
    }
    if empty {
        return Err(format!("`{what}` is empty"));
    }
    if open.is_empty() { Ok(()) } else { Err(format!("the brackets of `{what}` do not fit together")) }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVENTS: &str = r#"{"format": 1, "tables": [{
        "name": "events", "engine": "ReplacingMergeTree(version)", "order_by": ["shop", "id", "abs(1)"], "primary_key": ["shop"],
        "partition_by": "toYYYYMM(at)", "ttl": "at + INTERVAL 1 YEAR", "comment": "it's all",
        "settings": {"ttl_only_drop_parts": true, "storage_policy": "hot", "merge_max_block_size": 1000},
        "columns": [
            {"name": "shop", "type": "LowCardinality(String)"},
            {"name": "id", "type": "UInt64", "codec": "Delta, ZSTD(3)", "comment": "b`c"},
            {"name": "at", "type": "DateTime", "default": "now()", "ttl": "at + INTERVAL 1 DAY"},
            {"name": "version", "type": "UInt64", "materialized": "id + 1"}
        ],
        "indexes": [{"name": "by_id", "expression": "id", "type": "minmax", "granularity": 4}],
        "projections": [{"name": "days", "query": "SELECT toDate(at), count() GROUP BY toDate(at)"}]
    }], "materialized_views": [{"name": "mv", "to": "totals", "query": "SELECT 1"}]}"#;

    #[test]
    fn a_table_becomes_a_statement() {
        let schema = Schema::parse(EVENTS).unwrap();
        assert_eq!(
            schema.tables[0].create(),
            "CREATE TABLE `events`
(
    `shop` LowCardinality(String),
    `id` UInt64 COMMENT 'b`c' CODEC(Delta, ZSTD(3)),
    `at` DateTime DEFAULT now() TTL at + INTERVAL 1 DAY,
    `version` UInt64 MATERIALIZED id + 1,
    INDEX `by_id` id TYPE minmax GRANULARITY 4,
    PROJECTION `days` (SELECT toDate(at), count() GROUP BY toDate(at))
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(at)
PRIMARY KEY shop
ORDER BY (shop, id, abs(1))
TTL at + INTERVAL 1 YEAR
SETTINGS merge_max_block_size = 1000, storage_policy = 'hot', ttl_only_drop_parts = true
COMMENT 'it\\'s all'"
        );
        assert_eq!(schema.materialized_views[0].create(), "CREATE MATERIALIZED VIEW `mv` TO `totals` AS\nSELECT 1");
        let again = serde_json::to_string(&schema).unwrap();
        assert_eq!(Schema::parse(&again).unwrap(), schema);
    }

    #[test]
    fn everything_wrong_is_reported() {
        let schema = r#"{"format": 1, "tables": [
            {"name": "a", "engine": "MergeTree ORDER BY x", "columns": [
                {"name": "x", "type": "UInt8, y UInt8"},
                {"name": "x", "type": "UInt8", "default": "1", "alias": "2"},
                {"name": "c", "type": "String", "default": "1) ENGINE = Memory; DROP TABLE b"},
                {"name": "d", "type": "String", "default": "'a"},
                {"name": "e", "type": "String", "default": "1 -- one"},
                {"name": "f", "type": ""}
            ]},
            {"name": "a", "engine": "MergeTree", "columns": [], "settings": {"s": [1]}}
        ]}"#;
        let Err(Error::Refused(found)) = Schema::parse(schema) else { panic!("not refused") };
        for expected in [
            "`a` is there twice",
            "table `a`: `engine` is one engine",
            "table `a`: `type` has a comma",
            "table `a`: `x` can have only one of",
            "table `a`: `x` is there twice",
            "table `a`: the brackets of `c`",
            "table `a`: `d`: this string is never closed",
            "table `a`: `e` holds a comment",
            "table `a`: `type` is empty",
            "table `a`: MergeTree needs `order_by`",
            "table `a`: the setting `s` has to be",
        ] {
            assert!(found.iter().any(|r| r.reason.starts_with(expected)), "{expected}: {found:#?}");
        }
        for json in [
            r#"{"format": 2}"#,
            r#"{"format": 1, "views": []}"#,
            r#"{"format": 1, "tables": [{"name": "a", "engine": "Null", "columns": [], "orderby": "x"}]}"#,
            "{}",
        ] {
            assert!(Schema::parse(json).is_err(), "{json}");
        }
    }
}
