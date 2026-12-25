//! The parts of a table's definition that ClickHouse keeps on each host by itself, also for a table
//! that replicates: settings and comments.

use std::collections::BTreeMap;

use keephouse_core::sql::ident;
use keephouse_sql::{Lexer, Token, TokenKind};

/// What may come after the type of a column.
const AFTER_TYPE: [&str; 10] =
    ["DEFAULT", "MATERIALIZED", "ALIAS", "EPHEMERAL", "COMMENT", "CODEC", "STATISTICS", "TTL", "PRIMARY", "SETTINGS"];

/// A definition, taken apart. Names and values are as ClickHouse prints them, with their quotes.
#[derive(Debug, Default, PartialEq, Eq)]
struct Local {
    /// Everything else.
    rest: String,
    settings: BTreeMap<String, String>,
    comment: String,
    columns: BTreeMap<String, String>,
    /// The name and the type of all columns, in their order.
    order: Vec<(String, String)>,
}

/// The commands that give the table of the first definition what the second has. `None` when they
/// differ in more than settings and comments.
pub(super) fn changes(have: &str, want: &str) -> Option<Vec<String>> {
    let (have, want) = (Local::of(have), Local::of(want));
    if have.rest != want.rest {
        return None;
    }
    let mut commands = Vec::new();
    let differ = want.settings.iter().filter(|(name, value)| have.settings.get(*name) != Some(value));
    let set: Vec<String> = differ.map(|(name, value)| format!("{name} = {value}")).collect();
    if !set.is_empty() {
        commands.push(format!("MODIFY SETTING {}", set.join(", ")));
    }
    let reset: Vec<&str> =
        have.settings.keys().filter(|name| !want.settings.contains_key(*name)).map(String::as_str).collect();
    if !reset.is_empty() {
        commands.push(format!("RESET SETTING {}", reset.join(", ")));
    }
    let text = |comment: &str| if comment.is_empty() { "''".to_owned() } else { comment.to_owned() };
    if have.comment != want.comment {
        commands.push(format!("MODIFY COMMENT {}", text(&want.comment)));
    }
    let mut names: Vec<&String> = have.columns.keys().chain(want.columns.keys()).collect();
    names.sort_unstable();
    names.dedup();
    for name in names {
        let of = |local: &Local| local.columns.get(name).cloned().unwrap_or_default();
        if of(&have) != of(&want) {
            commands.push(format!("COMMENT COLUMN {name} {}", text(&of(&want))));
        }
    }
    Some(commands)
}

/// The commands that put these columns where a definition has them. No rows are touched by that.
pub(super) fn places(want: &str, added: &[&String]) -> Vec<String> {
    let order = Local::of(want).order;
    let mut before = None;
    let mut commands = Vec::new();
    for (name, kind) in &order {
        if added.iter().any(|added| ident(added) == *name) {
            let place = before.map_or_else(|| "FIRST".to_owned(), |before| format!("AFTER {before}"));
            // The server takes no place without a type.
            commands.push(format!("MODIFY COLUMN {name} {kind} {place}"));
        }
        before = Some(name);
    }
    commands
}

impl Local {
    fn of(definition: &str) -> Self {
        let mut depth = 0usize;
        let tokens: Vec<(Token, usize)> = Lexer::new(definition)
            .filter(Token::is_significant)
            .map(|token| {
                if token.kind == TokenKind::Close {
                    depth = depth.saturating_sub(1);
                }
                let around = depth;
                if token.kind == TokenKind::Open {
                    depth += 1;
                }
                (token, around)
            })
            .collect();
        let text = |i: usize| tokens.get(i).map_or("", |(t, _)| &definition[t.start..t.end]);
        let is =
            |i: usize, around: usize, word: &str| tokens.get(i).is_some_and(|(_, d)| *d == around) && text(i) == word;
        let is_string = |i: usize| tokens.get(i).is_some_and(|(t, _)| t.kind == TokenKind::String);

        let mut local = Self::default();
        let mut rest: Vec<&str> = Vec::new();
        let engine = (0..tokens.len()).find(|&i| is(i, 0, "ENGINE")).unwrap_or(tokens.len());
        // The name of the column whose definition this is.
        let mut column = None;
        let mut starts = false;
        let mut i = 0;
        while i < tokens.len() {
            let (token, around) = tokens[i];
            if i < engine && around <= 1 {
                if starts {
                    let other = ["INDEX", "PROJECTION", "CONSTRAINT", "PRIMARY"].contains(&text(i));
                    column = (!other).then(|| text(i).to_owned());
                    if let Some(name) = &column {
                        let ends = |i: usize| {
                            // The list of columns ends outside of it, and a type may have brackets of its own.
                            let is_next = is(i, 1, ",") || is(i, 0, ")");
                            i >= tokens.len() || is_next || tokens[i].1 == 1 && AFTER_TYPE.contains(&text(i))
                        };
                        let to = (i + 1..).find(|&i| ends(i)).unwrap_or(tokens.len());
                        let kind = tokens.get(i + 1).zip(tokens.get(to.saturating_sub(1)));
                        let kind = kind.and_then(|((a, _), (b, _))| definition.get(a.start..b.end)).unwrap_or_default();
                        local.order.push((name.clone(), kind.to_owned()));
                    }
                }
                starts =
                    (around == 0 && token.kind == TokenKind::Open) || (around == 1 && token.kind == TokenKind::Comma);
                if let Some(name) = &column
                    && is(i, 1, "COMMENT")
                    && is_string(i + 1)
                {
                    local.columns.insert(name.clone(), text(i + 1).to_owned());
                    i += 2;
                    continue;
                }
            }
            if i > engine && is(i, 0, "COMMENT") && is_string(i + 1) {
                text(i + 1).clone_into(&mut local.comment);
                i += 2;
                continue;
            }
            if i > engine && is(i, 0, "SETTINGS") {
                i += 1;
                while i < tokens.len() && !is(i, 0, "COMMENT") {
                    let name = text(i).to_owned();
                    let from = i + 2;
                    let ends = |i: usize| i >= tokens.len() || is(i, 0, ",") || is(i, 0, "COMMENT");
                    let to = (from..).find(|&i| ends(i)).unwrap_or(from);
                    let value = (from..to).map(text).collect::<Vec<_>>().concat();
                    local.settings.insert(name, value);
                    i = if is(to, 0, ",") { to + 1 } else { to };
                }
                continue;
            }
            rest.push(text(i));
            i += 1;
        }
        local.rest = rest.join(" ");
        local
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: &str = "CREATE TABLE d.t (`id` UInt64 COMMENT 'key, first', `s` String DEFAULT concat('COMMENT', 'x') \
                         CODEC(ZSTD(1)), INDEX i s TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id \
                         TTL toDate(id) + 1 SETTINGS index_granularity = 8192, storage_policy = 'a,b' COMMENT 'SETTINGS x = 1'";

    #[test]
    fn only_settings_and_comments_change() {
        let want = TABLE
            .replace("COMMENT 'key, first'", "COMMENT 'it''s'")
            .replace("'a,b'", "'a,b', old_parts_lifetime = 10")
            .replace("SETTINGS x = 1", "y");
        assert_eq!(
            changes(TABLE, &want).unwrap(),
            ["MODIFY SETTING old_parts_lifetime = 10", "MODIFY COMMENT 'y'", "COMMENT COLUMN `id` 'it''s'"]
        );
        assert_eq!(
            changes(&want, TABLE).unwrap(),
            ["RESET SETTING old_parts_lifetime", "MODIFY COMMENT 'SETTINGS x = 1'", "COMMENT COLUMN `id` 'key, first'"]
        );
        let bare = TABLE.replace(" COMMENT 'key, first'", "").replace(" COMMENT 'SETTINGS x = 1'", "");
        assert_eq!(changes(TABLE, &bare).unwrap(), ["MODIFY COMMENT ''", "COMMENT COLUMN `id` ''"]);
        assert_eq!(changes(TABLE, TABLE).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn columns_find_their_places() {
        let more = TABLE.replace("`s` String", "`a b` UInt8, `n` Tuple(`x` UInt8, `y` UInt8), `s` String");
        let names = ["n", "a b", "id", "x", "s"].map(ToOwned::to_owned);
        let added: Vec<&String> = names.iter().collect();
        let places = places(&more, &added);
        assert_eq!(
            places,
            [
                "MODIFY COLUMN `id` UInt64 FIRST",
                "MODIFY COLUMN `a b` UInt8 AFTER `id`",
                "MODIFY COLUMN `n` Tuple(`x` UInt8, `y` UInt8) AFTER `a b`",
                "MODIFY COLUMN `s` String AFTER `n`"
            ]
        );
    }

    #[test]
    fn anything_else_is_not_ours() {
        for (from, to) in
            [("`s` String", "`s` UInt8"), ("ORDER BY id", "ORDER BY s"), ("+ 1", "+ 2"), ("ZSTD(1)", "ZSTD(3)")]
        {
            assert_eq!(changes(TABLE, &TABLE.replace(from, to)), None, "{to}");
        }
    }
}
