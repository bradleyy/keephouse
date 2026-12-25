//! Reads and rewrites the statements ClickHouse prints for its objects.
//!
//! ClickHouse prints every definition in one fixed style: keywords in capitals, names that could be
//! mistaken for keywords in backticks. That is what these functions rely on. They are not for SQL
//! that a person wrote.

use std::ops::Range;

use keephouse_core::sql::ident;
use keephouse_sql::{Lexer, Token, TokenKind};

/// What ClickHouse prints in place of a secret. Of a URL or a connection string it replaces only the
/// part with the password: `'https://[HIDDEN]@host/'`.
const HIDDEN: &str = "[HIDDEN]";

/// The macro each node replaces with its own replica name.
const REPLICA_MACRO: &str = "'{replica}'";

/// The significant tokens of a statement, each with how many brackets are open around it.
struct Tokens<'a> {
    text: &'a str,
    list: Vec<(Token, usize)>,
}

impl<'a> Tokens<'a> {
    fn of(text: &'a str) -> Self {
        let mut depth = 0usize;
        let list = Lexer::new(text)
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
        Self { text, list }
    }

    fn text(&self, i: usize) -> &'a str {
        self.list.get(i).map_or("", |(token, _)| &self.text[token.start..token.end])
    }

    fn kind(&self, i: usize) -> Option<TokenKind> {
        self.list.get(i).map(|(token, _)| token.kind)
    }

    fn start(&self, i: usize) -> usize {
        self.list.get(i).map_or(self.text.len(), |(token, _)| token.start)
    }

    fn end(&self, i: usize) -> usize {
        self.list.get(i).map_or(self.text.len(), |(token, _)| token.end)
    }

    fn at(&self, i: usize, words: &[&str]) -> bool {
        words.iter().enumerate().all(|(n, word)| self.text(i + n) == *word)
    }

    /// Where these words stand outside all brackets, at or after `from`.
    fn find(&self, from: usize, words: &[&str]) -> Option<usize> {
        (from..self.list.len()).find(|&i| self.list[i].1 == 0 && self.at(i, words))
    }

    /// Where the query of a view starts: its `AS`.
    fn query(&self) -> Option<usize> {
        (0..self.list.len()).find(|&i| {
            self.list[i].1 == 0 && self.text(i) == "AS" && ["SELECT", "WITH", "("].contains(&self.text(i + 1))
        })
    }

    /// The bracket that closes the one at `open`.
    fn closing(&self, open: usize) -> usize {
        let depth = self.list[open].1;
        (open + 1..self.list.len())
            .find(|&i| self.list[i].1 == depth && self.kind(i) == Some(TokenKind::Close))
            .unwrap_or(self.list.len())
    }

    /// For each `Replicated*` engine, its path and replica name with the comma after them, if any.
    fn replica_arguments(&self) -> Vec<ReplicaArguments> {
        let mut found = Vec::new();
        let mut i = 0;
        while let Some(at) = self.find(i, &["ENGINE", "="]) {
            i = at + 2;
            let first = i + 2;
            let is_replicated = self.text(i).starts_with("Replicated") && self.text(i + 1) == "(";
            let strings = self.kind(first) == Some(TokenKind::String)
                && self.text(first + 1) == ","
                && self.kind(first + 2) == Some(TokenKind::String);
            if is_replicated && strings {
                found.push(ReplicaArguments { engine: i, path: first, second: first + 2 });
            }
        }
        found
    }
}

struct ReplicaArguments {
    engine: usize,
    path: usize,
    /// The replica name of a table, or the shard name of a database, where the replica name is third.
    second: usize,
}

impl ReplicaArguments {
    fn is_database(&self, tokens: &Tokens<'_>) -> bool {
        tokens.text(self.engine) == "Replicated"
    }

    fn replica(&self, tokens: &Tokens<'_>) -> usize {
        if self.is_database(tokens) { self.second + 2 } else { self.second }
    }
}

/// `text` with each range replaced. The ranges must be in order and must not overlap.
fn edit(text: &str, changes: &[(Range<usize>, &str)]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    for (range, new) in changes {
        out.push_str(&text[at..range.start]);
        out.push_str(new);
        at = range.end;
    }
    out.push_str(&text[at..]);
    out
}

fn uuids(tokens: &Tokens<'_>) -> Vec<(Range<usize>, &'static str)> {
    (0..tokens.list.len())
        .filter(|&i| tokens.text(i) == "UUID" && tokens.kind(i + 1) == Some(TokenKind::String))
        .map(|i| (tokens.start(i)..tokens.start(i + 2), ""))
        .collect()
}

pub fn without_uuids(text: &str) -> String {
    edit(text, &uuids(&Tokens::of(text)))
}

/// The definition without what is normally different on each replica: UUIDs, the replica name, and
/// the names of inner tables, which contain a UUID. A replicated table's Keeper path goes too,
/// because only the server knows what the macros in it stand for. Compare that separately.
pub fn comparable(text: &str) -> String {
    let tokens = Tokens::of(text);
    let mut changes = uuids(&tokens);
    for arguments in tokens.replica_arguments() {
        let last = arguments.replica(&tokens);
        let from = if arguments.is_database(&tokens) { arguments.second } else { arguments.path };
        let next = if tokens.text(last + 1) == "," { last + 2 } else { last + 1 };
        changes.push((tokens.start(from)..tokens.start(next), ""));
    }
    for i in 0..tokens.list.len() {
        if tokens.at(i, &["kafka_replica_name", "="]) {
            changes.push((tokens.start(i + 2)..tokens.end(i + 2), ""));
        } else if tokens.kind(i) == Some(TokenKind::QuotedName) && tokens.text(i).starts_with("`.inner") {
            changes.push((tokens.start(i)..tokens.end(i), ""));
        }
    }
    changes.sort_by_key(|(range, _)| range.start);
    edit(text, &changes)
}

/// A replica name written into the definition instead of the `{replica}` macro. Another node must
/// not take it over.
pub fn with_replica_macro(text: &str) -> String {
    let tokens = Tokens::of(text);
    let mut places: Vec<usize> = tokens.replica_arguments().iter().map(|a| a.replica(&tokens)).collect();
    places.extend((0..tokens.list.len()).filter(|&i| tokens.at(i, &["kafka_replica_name", "="])).map(|i| i + 2));
    places.retain(|&i| tokens.kind(i) == Some(TokenKind::String) && !tokens.text(i).contains('{'));
    places.sort_unstable();
    let changes: Vec<_> = places.into_iter().map(|i| (tokens.start(i)..tokens.end(i), REPLICA_MACRO)).collect();
    edit(text, &changes)
}

/// Whether ClickHouse left a secret out. For a user it prints `IDENTIFIED WITH sha256_password`
/// without the hash, and no `[HIDDEN]`.
pub fn hides_secret(text: &str) -> bool {
    let tokens = Tokens::of(text);
    let is_user = tokens.text(1) == "USER";
    // After `CREATE USER name`: a user may be called anything.
    (3..tokens.list.len()).any(|i| {
        let word = tokens.text(i);
        (tokens.kind(i) == Some(TokenKind::String) && word.contains(HIDDEN))
            || (is_user
                && tokens.kind(i) == Some(TokenKind::BareWord)
                && word.ends_with("_password")
                && word != "no_password"
                && tokens.text(i + 1) != "BY")
    })
}

/// The words that name the kind of object in `CREATE … name`.
fn name_at(tokens: &Tokens<'_>) -> usize {
    match tokens.text(1) {
        "ROW" | "SETTINGS" | "NAMED" | "MATERIALIZED" => 3,
        _ => 2,
    }
}

/// `CREATE USER name …` with the access storage it should be kept in.
pub fn in_storage(text: &str, storage: &str) -> String {
    let tokens = Tokens::of(text);
    let name = name_at(&tokens);
    // A row policy's name goes on: `name ON database.table`.
    let after = if tokens.text(name + 1) == "ON" { name + 5 } else { name + 1 };
    let at = tokens.start(after);
    let end = tokens.end(after - 1);
    edit(text, &[(end..at, &format!(" IN {} ", ident(storage)))]).trim_end().to_owned()
}

/// A role or profile without settings and members. Roles, profiles and users can refer to each
/// other in a circle, so they must exist before anything about them is set.
pub fn bare(text: &str) -> String {
    let tokens = Tokens::of(text);
    let name = name_at(&tokens);
    let end = ["SETTINGS", "TO"].iter().filter_map(|word| tokens.find(name + 1, &[word])).min();
    text[..end.map_or(text.len(), |i| tokens.start(i))].trim_end().to_owned()
}

/// `CREATE USER …` as the `ALTER USER …` with the same result. `CREATE … OR REPLACE` would give the
/// object a new id, and whatever refers to the old one, such as a grant or a row policy, would lose
/// it. An `ALTER` leaves alone what it does not mention, so absent clauses are spelled out.
pub fn altered(text: &str) -> String {
    let tokens = Tokens::of(text);
    let name = name_at(&tokens);
    let clauses: &[(&[&str], &str)] = match tokens.text(1) {
        "USER" => &[
            (&["HOST"], "HOST ANY"),
            (&["DEFAULT", "DATABASE"], "DEFAULT DATABASE NONE"),
            (&["DEFAULT", "ROLE"], "DEFAULT ROLE ALL"),
            (&["SETTINGS"], "SETTINGS NONE"),
            (&["GRANTEES"], "GRANTEES ANY"),
        ],
        "ROLE" => &[(&["SETTINGS"], "SETTINGS NONE")],
        "SETTINGS" => &[(&["SETTINGS"], "SETTINGS NONE"), (&["TO"], "TO NONE")],
        "ROW" => &[(&["TO"], "TO NONE")],
        _ => &[],
    };
    let mut changes = vec![(0..tokens.end(0), "ALTER".to_owned())];
    if tokens.text(1) == "ROW" {
        // These two have their place between `name ON database.table` and the rest.
        let kind = tokens.find(name + 1, &["AS"]);
        let mut defaults = String::new();
        if kind.is_none() {
            defaults.push_str(" AS PERMISSIVE");
        }
        if tokens.find(name + 1, &["USING"]).is_none() {
            defaults.push_str(" USING NONE");
        }
        let at = tokens.end(kind.map_or(name + 4, |i| i + 1));
        changes.push((at..at, defaults));
    }
    let changes: Vec<_> = changes.iter().map(|(range, new)| (range.clone(), new.as_str())).collect();
    let mut out = edit(text, &changes);
    for (words, default) in clauses {
        if tokens.find(name + 1, words).is_none() {
            out.push(' ');
            out.push_str(default);
        }
    }
    out
}

pub fn or_replace(text: &str) -> String {
    let text = without_uuids(text);
    let end = Tokens::of(&text).end(0);
    edit(&text, &[(end..end, " OR REPLACE")])
}

/// `CREATE TABLE db.name …` under another name, and without its UUID.
pub fn renamed(text: &str, database: &str, name: &str) -> String {
    let text = without_uuids(text);
    let tokens = Tokens::of(&text);
    let at = name_at(&tokens);
    let new = format!("{}.{}", ident(database), ident(name));
    edit(&text, &[(tokens.start(at)..tokens.end(at + 2), &new)])
}

/// A view that appends on a schedule runs as soon as it is created, and would add rows the source
/// has already added. `EMPTY` makes it wait for its next turn.
pub fn without_first_append(text: &str) -> String {
    let tokens = Tokens::of(text);
    let Some(query) = tokens.query() else { return text.to_owned() };
    let refreshes = tokens.find(0, &["REFRESH"]).is_some_and(|i| i < query);
    let appends = tokens.find(0, &["APPEND"]).is_some_and(|i| i < query);
    if !(refreshes && appends) {
        return text.to_owned();
    }
    let at = tokens.start(query);
    edit(text, &[(at..at, "EMPTY ")])
}

pub fn is_refreshable(text: &str) -> bool {
    let tokens = Tokens::of(text);
    tokens.find(0, &["REFRESH"]).is_some_and(|i| tokens.query().is_none_or(|query| i < query))
}

/// The query of a view.
pub fn query(text: &str) -> &str {
    let tokens = Tokens::of(text);
    tokens.query().map_or("", |at| &text[tokens.start(at + 1)..])
}

/// Whether `ALTER TABLE … MODIFY QUERY` is enough to turn one materialized view into the other. It
/// takes care of the columns too, but not of the table that already holds the view's rows.
pub fn only_queries_differ(a: &str, b: &str) -> bool {
    let (Some((a, columns_a)), Some((b, columns_b))) = (view_head(a), view_head(b)) else { return false };
    let tokens = Tokens::of(&a);
    let has_target = tokens.find(0, &["TO"]).is_some_and(|i| tokens.text(i + 1) != "INNER");
    a == b && (has_target || columns_a == columns_b)
}

/// The definition of a materialized view up to its query, without its columns, and those.
fn view_head(text: &str) -> Option<(String, &str)> {
    let tokens = Tokens::of(text);
    let query = tokens.query()?;
    let open = tokens.find(0, &["("]).filter(|&i| i < query)?;
    let columns = tokens.start(open)..tokens.end(tokens.closing(open));
    let head = edit(&text[..tokens.start(query)], &[(columns.clone(), "")]);
    Some((comparable(&head), &text[columns]))
}

/// The keys of `CREATE NAMED COLLECTION name AS key = 'value', …`, and where that list starts.
fn collection(tokens: &Tokens<'_>) -> (Vec<String>, usize) {
    let Some(at) = tokens.find(0, &["AS"]) else { return (Vec::new(), tokens.text.len()) };
    let mut keys = Vec::new();
    for i in at + 1..tokens.list.len() {
        if (i == at + 1 || tokens.text(i - 1) == ",") && tokens.text(i + 1) == "=" {
            keys.push(tokens.text(i).to_owned());
        }
    }
    (keys, tokens.start(at + 1))
}

/// `ALTER NAMED COLLECTION` that turns `old` into `new`. 26.3 cannot replace a collection.
pub fn altered_collection(new: &str, old: &str) -> String {
    let tokens = Tokens::of(new);
    let (keys, list) = collection(&tokens);
    let mut out = format!("ALTER NAMED COLLECTION {} SET {}", tokens.text(name_at(&tokens)), &new[list..]);
    let gone: Vec<String> = collection(&Tokens::of(old)).0.into_iter().filter(|key| !keys.contains(key)).collect();
    if !gone.is_empty() {
        out.push_str(" DELETE ");
        out.push_str(&gone.join(", "));
    }
    out
}

/// Where the name stands in `GRANT … TO name` and `REVOKE … FROM name`.
///
/// It is read from the end: roles and users may themselves be called `TO` or `FROM`, and ClickHouse
/// does not quote them.
fn grantee_at(tokens: &Tokens<'_>) -> Option<usize> {
    let word = match tokens.text(0) {
        "GRANT" => "TO",
        "REVOKE" => "FROM",
        _ => return None,
    };
    let len = tokens.list.len();
    let option = len
        .checked_sub(3)
        .filter(|&i| tokens.at(i, &["WITH", "GRANT", "OPTION"]) || tokens.at(i, &["WITH", "ADMIN", "OPTION"]));
    let at = option.unwrap_or(len).checked_sub(1)?;
    (tokens.text(at.checked_sub(1)?) == word).then_some(at)
}

/// Who a `GRANT … TO name` or `REVOKE … FROM name` is about.
pub fn grantee(text: &str) -> Option<String> {
    let tokens = Tokens::of(text);
    name(&tokens, grantee_at(&tokens)?)
}

/// One right out of a line of `SHOW ACCESS`: `GRANT SELECT(a, b), INSERT ON db.t TO u` has three.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Right {
    pub revoked: bool,
    /// A privilege, or a role.
    pub what: String,
    pub column: Option<String>,
    /// Where it applies, such as `db.*`. `None` for a role.
    pub place: Option<String>,
    /// With the right to pass it on. A `REVOKE` with it takes away only that.
    pub option: bool,
}

pub fn rights(line: &str) -> Vec<Right> {
    let tokens = Tokens::of(line);
    let Some(name) = grantee_at(&tokens) else { return Vec::new() };
    let revoked = tokens.text(0) == "REVOKE";
    let only_option = revoked && tokens.at(2, &["OPTION", "FOR"]);
    let first = if only_option { 4 } else { 1 };
    // A role called `ON` is not quoted either, but it stands first or after a comma.
    let on = tokens.find(first + 1, &["ON"]).filter(|&i| i < name - 1);
    let on = on.filter(|&i| tokens.text(i - 1) != ",");
    let place = on.map(|on| line[tokens.start(on + 1)..tokens.end(name - 2)].to_owned());
    let right = |what: Range<usize>, column: Option<String>| Right {
        revoked,
        what: line[tokens.start(what.start)..tokens.end(what.end - 1)].to_owned(),
        column,
        place: place.clone(),
        option: only_option || name + 1 < tokens.list.len(),
    };
    let mut found = Vec::new();
    let mut from = first;
    let end = on.unwrap_or(name - 1);
    while from < end {
        let next = tokens.find(from, &[","]).filter(|&i| i < end).unwrap_or(end);
        match tokens.find(from, &["("]).filter(|&i| i < next) {
            Some(open) => found.extend(
                (open + 1..tokens.closing(open))
                    .filter(|&i| tokens.text(i) != ",")
                    .map(|i| right(from..open, Some(tokens.text(i).to_owned()))),
            ),
            None => found.push(right(from..next, None)),
        }
        from = next + 1;
    }
    found
}

impl Right {
    /// The statement for this right alone. `line` is one that `SHOW ACCESS` prints for the same user.
    pub fn statement(&self, line: &str) -> String {
        let tokens = Tokens::of(line);
        let name = grantee_at(&tokens).map_or("", |i| tokens.text(i));
        let column = self.column.as_ref().map_or(String::new(), |column| format!("({column})"));
        let place = self.place.as_ref().map_or(String::new(), |place| format!(" ON {place}"));
        let right = format!("{}{column}{place}", self.what);
        let kind = if self.place.is_some() { "GRANT" } else { "ADMIN" };
        match (self.revoked, self.option) {
            (false, false) => format!("GRANT {right} TO {name}"),
            (false, true) => format!("GRANT {right} TO {name} WITH {kind} OPTION"),
            (true, false) => format!("REVOKE {right} FROM {name}"),
            (true, true) => format!("REVOKE {kind} OPTION FOR {right} FROM {name}"),
        }
    }

    /// Whoever has this one needs no `other`: they are the same, or this one can also be passed on.
    pub fn gives(&self, other: &Self) -> bool {
        let is_enough = self.option == other.option || (self.option && !self.revoked);
        is_enough
            && (self.revoked, &self.what, &self.column, &self.place)
                == (other.revoked, &other.what, &other.column, &other.place)
    }

    /// Everywhere `other` applies, this one does too.
    pub fn reaches(&self, other: &Self) -> bool {
        let ((start, open), (inner, inner_open)) = (place(self.place.as_deref()), place(other.place.as_deref()));
        let is_within = if open { inner.starts_with(&start) } else { !inner_open && start == inner };
        is_within && (self.column.is_none() || self.column == other.column)
    }

    /// How much of the place and column is spelled out. Of two rights that reach the same table,
    /// the more exact one counts.
    pub fn exactness(&self) -> (usize, bool, bool) {
        let (start, open) = place(self.place.as_deref());
        (start.len(), !open, self.column.is_some())
    }
}

/// How the names at a place start, and whether anything may follow. `db.*` is every table of `db`,
/// `lo*.*` every database that starts with `lo`, and `lo\*` just the one called `lo*`.
fn place(text: Option<&str>) -> (String, bool) {
    let tokens = Tokens::of(text.unwrap_or_default());
    let mut start = String::new();
    for i in 0..tokens.list.len() {
        match tokens.text(i) {
            "*" => return (start, true),
            // No name contains it.
            "." => start.push('\0'),
            word => {
                let word = name(&tokens, i).unwrap_or_else(|| word.to_owned());
                match word.strip_suffix('*').filter(|word| !word.ends_with('\\')) {
                    Some(word) => return (start + word, true),
                    None => start.push_str(&word),
                }
            }
        }
    }
    (start, false)
}

/// Whether a policy, quota or profile lists `name` among those it applies to.
pub fn applies_to(text: &str, name: &str) -> bool {
    let tokens = Tokens::of(text);
    let last = (0..tokens.list.len()).rev().find(|&i| tokens.list[i].1 == 0 && tokens.text(i) == "TO");
    last.is_some_and(|to| (to + 1..tokens.list.len()).any(|i| self::name(&tokens, i).as_deref() == Some(name)))
}

/// The name in `CREATE USER name …`, unquoted.
pub fn created_name(text: &str) -> Option<String> {
    let tokens = Tokens::of(text);
    name(&tokens, name_at(&tokens))
}

/// Database and table of `CREATE ROW POLICY name ON database.table`. `*` stands for every table.
pub fn policy_place(text: &str) -> Option<(String, String)> {
    let tokens = Tokens::of(text);
    let on = name_at(&tokens) + 1;
    if tokens.text(on) != "ON" || tokens.text(on + 2) != "." {
        return None;
    }
    let table = if tokens.text(on + 3) == "*" { "*".to_owned() } else { name(&tokens, on + 3)? };
    Some((name(&tokens, on + 1)?, table))
}

fn name(tokens: &Tokens<'_>, i: usize) -> Option<String> {
    match tokens.kind(i)? {
        TokenKind::BareWord => Some(tokens.text(i).to_owned()),
        TokenKind::QuotedName => unquoted(tokens.text(i)),
        _ => None,
    }
}

/// The text between the quotes, or `None` when it has an escape that ClickHouse does not print.
fn unquoted(quoted: &str) -> Option<String> {
    let mut chars = quoted.get(1..quoted.len().checked_sub(1)?)?.chars();
    let mut out = String::new();
    while let Some(c) = chars.next() {
        out.push(match c {
            '\\' => match chars.next()? {
                c @ ('\\' | '`' | '\'' | '"') => c,
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '0' => '\0',
                _ => return None,
            },
            c => c,
        });
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLE: &str = "CREATE TABLE db.t UUID '2a7a72e5-bfc8-4c00-bc3b-a114263cec9c' (`id` UInt64, `n` String DEFAULT \
         'UUID') ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', id) ORDER BY id";

    #[test]
    fn what_differs_between_replicas_is_not_compared() {
        assert_eq!(
            comparable(TABLE),
            "CREATE TABLE db.t (`id` UInt64, `n` String DEFAULT 'UUID') ENGINE = ReplicatedReplacingMergeTree(id) ORDER BY id"
        );
        for (a, b) in [
            // A replica name written out.
            (
                "ENGINE = ReplicatedMergeTree('/t', 'r1') ORDER BY a",
                "ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY a",
            ),
            ("ENGINE = Replicated('/d', '{shard}', 'r1')", "ENGINE = Replicated('/d', '01', '{replica}')"),
            ("SETTINGS kafka_replica_name = 'r1', x = 1", "SETTINGS kafka_replica_name = 'r2', x = 1"),
            // Names and ids of inner tables.
            ("CREATE TABLE db.`.inner_id.1` (`a` UInt8)", "CREATE TABLE db.`.inner_id.2` (`a` UInt8)"),
            (
                "CREATE MATERIALIZED VIEW a TO INNER UUID '1' (`a` UInt8)",
                "CREATE MATERIALIZED VIEW a TO INNER UUID '2' (`a` UInt8)",
            ),
        ] {
            assert_eq!(comparable(a), comparable(b));
        }
        for (a, b) in [
            ("ENGINE = ReplicatedMergeTree('/t', 'r1') ORDER BY a", "ENGINE = MergeTree ORDER BY a"),
            (
                "ENGINE = ReplicatedReplacingMergeTree('/t', 'r1', v)",
                "ENGINE = ReplicatedReplacingMergeTree('/t', 'r1')",
            ),
            ("ENGINE = Replicated('/d', '{shard}', 'r1')", "ENGINE = Replicated('/e', '{shard}', 'r1')"),
            ("(`a` String DEFAULT 'r1')", "(`a` String DEFAULT 'r2')"),
        ] {
            assert_ne!(comparable(a), comparable(b));
        }
    }

    #[test]
    fn a_new_node_does_not_take_over_a_replica_name() {
        assert_eq!(
            with_replica_macro("ENGINE = ReplicatedMergeTree('/t/r1', 'r1', v) SETTINGS s = 'r1'"),
            "ENGINE = ReplicatedMergeTree('/t/r1', '{replica}', v) SETTINGS s = 'r1'"
        );
        assert_eq!(
            with_replica_macro("CREATE DATABASE d ENGINE = Replicated('/d', '01', 'r1') COMMENT 'r1'"),
            "CREATE DATABASE d ENGINE = Replicated('/d', '01', '{replica}') COMMENT 'r1'"
        );
        assert_eq!(with_replica_macro(TABLE), TABLE);
        let kept = "ENGINE = ReplicatedMergeTree('/t', '{shard}-{replica}')";
        assert_eq!(with_replica_macro(kept), kept);
    }

    #[test]
    fn hidden_secrets_are_noticed() {
        for text in [
            "CREATE NAMED COLLECTION nc AS a = '[HIDDEN]'",
            "CREATE TABLE db.t (`a` UInt8) ENGINE = URL('https://[HIDDEN]@h/x', 'CSV')",
            "CREATE VIEW db.v (`a` UInt8) AS SELECT * FROM url('https://[HIDDEN]@h/x')",
            "CREATE TABLE db.t (`a` UInt8) ENGINE = AzureBlobStorage('AccountName=n;AccountKey=[HIDDEN];X=y', 'c')",
            "CREATE USER u IDENTIFIED WITH sha256_password",
            "CREATE USER u IDENTIFIED WITH plaintext_password, bcrypt_password HOST LOCAL",
        ] {
            assert!(hides_secret(text), "{text}");
        }
        for text in [
            "CREATE USER u IDENTIFIED WITH no_password",
            "CREATE USER u IDENTIFIED WITH plaintext_password BY 'x'",
            "CREATE USER u IDENTIFIED WITH sha256_hash BY 'x' SALT 'y'",
            "CREATE USER sha256_password IDENTIFIED WITH ssl_certificate CN 'x'",
            "CREATE TABLE t (`a_password` String, `b` String DEFAULT '[hidden]')",
        ] {
            assert!(!hides_secret(text), "{text}");
        }
    }

    #[test]
    fn new_access_objects_go_to_a_storage() {
        for (text, expected) in [
            ("CREATE USER u IDENTIFIED WITH no_password", "CREATE USER u IN `disk` IDENTIFIED WITH no_password"),
            ("CREATE ROLE `a b`", "CREATE ROLE `a b` IN `disk`"),
            ("CREATE SETTINGS PROFILE `p` SETTINGS a = 1", "CREATE SETTINGS PROFILE `p` IN `disk` SETTINGS a = 1"),
            (
                "CREATE ROW POLICY p ON db.* FOR SELECT USING 1",
                "CREATE ROW POLICY p ON db.* IN `disk` FOR SELECT USING 1",
            ),
            ("CREATE QUOTA q FOR INTERVAL 1 hour", "CREATE QUOTA q IN `disk` FOR INTERVAL 1 hour"),
        ] {
            assert_eq!(in_storage(text, "disk"), expected);
        }
    }

    #[test]
    fn an_alter_also_clears_what_is_gone() {
        for (text, expected) in [
            ("CREATE ROLE r", "ALTER ROLE r SETTINGS NONE"),
            ("CREATE ROLE r SETTINGS a = 1", "ALTER ROLE r SETTINGS a = 1"),
            ("CREATE SETTINGS PROFILE `p` SETTINGS a = 1", "ALTER SETTINGS PROFILE `p` SETTINGS a = 1 TO NONE"),
            (
                "CREATE ROW POLICY p ON db.t FOR SELECT USING 1 TO r",
                "ALTER ROW POLICY p ON db.t AS PERMISSIVE FOR SELECT USING 1 TO r",
            ),
            (
                "CREATE ROW POLICY p ON db.* AS restrictive FOR SELECT USING 1",
                "ALTER ROW POLICY p ON db.* AS restrictive FOR SELECT USING 1 TO NONE",
            ),
            ("CREATE ROW POLICY p ON db.t TO r", "ALTER ROW POLICY p ON db.t AS PERMISSIVE USING NONE TO r"),
            (
                "CREATE USER u IDENTIFIED WITH no_password DEFAULT ROLE r GRANTEES a",
                "ALTER USER u IDENTIFIED WITH no_password DEFAULT ROLE r GRANTEES a HOST ANY DEFAULT DATABASE NONE \
                 SETTINGS NONE",
            ),
        ] {
            assert_eq!(altered(text), expected);
        }
        assert_eq!(bare("CREATE SETTINGS PROFILE `p` SETTINGS a = 1 TO r"), "CREATE SETTINGS PROFILE `p`");
        assert_eq!(bare("CREATE SETTINGS PROFILE `p` TO r"), "CREATE SETTINGS PROFILE `p`");
        assert_eq!(bare("CREATE ROLE r"), "CREATE ROLE r");
        assert_eq!(
            altered_collection(
                "CREATE NAMED COLLECTION nc AS a = 'x, b = 1', c = '2' NOT OVERRIDABLE",
                "CREATE NAMED COLLECTION nc AS a = '1', b = '2', d = '3'"
            ),
            "ALTER NAMED COLLECTION nc SET a = 'x, b = 1', c = '2' NOT OVERRIDABLE DELETE b, d"
        );
    }

    #[test]
    fn a_replacement_gets_an_id_of_its_own() {
        let view = "CREATE VIEW db.v UUID '1' (`a` UInt8) AS SELECT 1 AS a";
        assert_eq!(or_replace(view), "CREATE OR REPLACE VIEW db.v (`a` UInt8) AS SELECT 1 AS a");
        let table = "CREATE TABLE db.`a.b` UUID '1' (`a` UInt8) ENGINE = Distributed(main, db, t)";
        assert_eq!(
            renamed(table, "db", "x`y"),
            "CREATE TABLE `db`.`x\\`y` (`a` UInt8) ENGINE = Distributed(main, db, t)"
        );
    }

    #[test]
    fn a_view_that_appends_waits_for_its_turn() {
        let head = "CREATE MATERIALIZED VIEW db.v REFRESH EVERY 1 YEAR";
        let appends = format!("{head} APPEND TO db.t (`a` UInt8) AS SELECT 1 AS a");
        assert_eq!(without_first_append(&appends), format!("{head} APPEND TO db.t (`a` UInt8) EMPTY AS SELECT 1 AS a"));
        assert!(is_refreshable(&appends));
        // This one replaces its rows, so it needs its first run.
        let replaces = format!("{head} TO db.t (`a` UInt8) AS SELECT 1 AS a");
        assert_eq!(without_first_append(&replaces), replaces);
        let plain = "CREATE MATERIALIZED VIEW db.v TO db.t (`a` UInt8) AS SELECT REFRESH, APPEND FROM db.s";
        assert_eq!(without_first_append(plain), plain);
        assert!(!is_refreshable(plain));
    }

    #[test]
    fn only_a_changed_query_can_be_changed_in_place() {
        let to = |target: &str, columns: &str, query: &str| {
            format!("CREATE MATERIALIZED VIEW db.v UUID '1' {target} ({columns}) AS {query}")
        };
        let old = to("TO db.t", "`a` UInt8", "SELECT 1 AS a");
        let new = to("TO db.t", "`a` UInt8, `b` UInt8", "WITH 2 AS x SELECT 1 AS a, x AS b");
        assert!(only_queries_differ(&new, &old));
        assert_eq!(query(&new), "WITH 2 AS x SELECT 1 AS a, x AS b");
        assert!(!only_queries_differ(&to("TO db.t2", "`a` UInt8", "SELECT 1 AS a"), &old));

        // The rows are in an inner table, whose columns an ALTER of the view does not change.
        let inner = |columns: &str| {
            format!(
                "CREATE MATERIALIZED VIEW db.v TO INNER UUID '1' ({columns}) ENGINE = MergeTree ORDER BY (a) AS SELECT 1 AS a"
            )
        };
        assert!(only_queries_differ(&inner("`a` UInt8"), &inner("`a` UInt8")));
        assert!(!only_queries_differ(&inner("`a` UInt8"), &inner("`a` UInt8, `b` UInt8")));
    }

    #[test]
    fn grants_are_matched_to_whom_they_are_for() {
        for (text, name) in [
            ("GRANT SELECT ON *.* TO u", Some("u")),
            ("GRANT SELECT ON `a TO b`.* TO `TO x` WITH GRANT OPTION", Some("TO x")),
            ("REVOKE SELECT ON db.t FROM `a\\`b`", Some("a`b")),
            ("GRANT r TO `line\\nbreak`", Some("line\nbreak")),
            ("GRANT r TO `\\b\\f\\r\\t\\0\\\\`", Some("\u{8}\u{c}\r\t\0\\")),
            // Roles and users called TO, FROM, ON, WITH and OPTION, just as ClickHouse prints them.
            ("GRANT SELECT ON *.* TO TO", Some("TO")),
            ("GRANT r TO TO WITH ADMIN OPTION", Some("TO")),
            ("GRANT INSERT ON *.* TO TO WITH GRANT OPTION", Some("TO")),
            ("GRANT ON TO WITH", Some("WITH")),
            ("GRANT r TO WITH WITH ADMIN OPTION", Some("WITH")),
            ("GRANT r TO OPTION", Some("OPTION")),
            ("REVOKE SELECT ON x.* FROM FROM", Some("FROM")),
            ("GRANT r TO `what\\x`", None),
            ("GRANT", None),
            ("CREATE USER u", None),
        ] {
            assert_eq!(grantee(text).as_deref(), name, "{text}");
        }
        let policy = "CREATE ROW POLICY `a ON b` ON `my db`.* FOR SELECT USING 1 TO ALL";
        assert_eq!(created_name(policy).as_deref(), Some("a ON b"));
        assert_eq!(policy_place(policy), Some(("my db".into(), "*".into())));
    }

    #[test]
    fn a_line_is_taken_apart_and_put_together_again() {
        for (line, parts) in [
            (
                "GRANT INSERT, SELECT(a, `b c`), ALTER UPDATE ON db.t TO u WITH GRANT OPTION",
                vec![
                    "GRANT INSERT ON db.t TO u WITH GRANT OPTION",
                    "GRANT SELECT(a) ON db.t TO u WITH GRANT OPTION",
                    "GRANT SELECT(`b c`) ON db.t TO u WITH GRANT OPTION",
                    "GRANT ALTER UPDATE ON db.t TO u WITH GRANT OPTION",
                ],
            ),
            ("REVOKE SELECT, INSERT ON a.* FROM u", vec!["REVOKE SELECT ON a.* FROM u", "REVOKE INSERT ON a.* FROM u"]),
            ("REVOKE GRANT OPTION FOR SELECT ON a.* FROM u", vec!["REVOKE GRANT OPTION FOR SELECT ON a.* FROM u"]),
            ("GRANT CREATE USER ON `x*` TO u", vec!["GRANT CREATE USER ON `x*` TO u"]),
            // Roles, two of them called ON and GRANT.
            (
                "GRANT r, ON TO u WITH ADMIN OPTION",
                vec!["GRANT r TO u WITH ADMIN OPTION", "GRANT ON TO u WITH ADMIN OPTION"],
            ),
            ("GRANT ON, GRANT TO TO", vec!["GRANT ON TO TO", "GRANT GRANT TO TO"]),
        ] {
            let found: Vec<String> = rights(line).iter().map(|right| right.statement(line)).collect();
            assert_eq!(found, parts);
        }
        let right = |text: &str| rights(&format!("GRANT {text} TO u")).remove(0);
        for (wide, narrow) in [
            ("SELECT ON *.*", "SELECT ON db.t"),
            ("SELECT ON db.*", "SELECT(a) ON db.t"),
            ("SELECT ON db.t", "SELECT(a) ON db.t"),
            ("SELECT ON lo*.*", "SELECT ON logs.*"),
            ("SELECT ON `my-d*`.*", "SELECT ON `my-db`.t"),
            ("SELECT ON db.lo*", "SELECT ON db.logs"),
            ("SELECT ON *", "SELECT ON nc"),
        ] {
            assert!(right(wide).reaches(&right(narrow)), "{wide} and {narrow}");
            assert!(!right(narrow).reaches(&right(wide)), "{narrow} and {wide}");
            assert!(right(narrow).exactness() > right(wide).exactness(), "{narrow} and {wide}");
        }
        for (one, other) in [
            ("SELECT ON db.*", "SELECT ON db2.t"),
            ("SELECT ON db.t", "SELECT ON db.t2"),
            ("SELECT ON `a.b`.c", "SELECT ON a.`b.c`"),
            ("SELECT(a) ON db.t", "SELECT(b) ON db.t"),
            // This star belongs to the name.
            (r"SELECT ON db.`lo\\*`", "SELECT ON db.logs"),
        ] {
            assert!(!right(one).reaches(&right(other)), "{one} and {other}");
        }
    }

    #[test]
    fn those_a_policy_applies_to_are_found() {
        let policy = "CREATE ROW POLICY p ON db.t FOR SELECT USING x = 'admin' TO admin, `b c`";
        assert!(applies_to(policy, "admin") && applies_to(policy, "b c") && !applies_to(policy, "p"));
        assert!(!applies_to("CREATE SETTINGS PROFILE admin SETTINGS a = 1", "admin"));
    }
}
