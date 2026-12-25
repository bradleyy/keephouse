//! Reads what `keephouse-sql` says nothing of: the arguments and settings of an engine, also in the text of
//! `engine_full`, and which names stand in an expression.

use keephouse_sql::{TokenKind, Tokens, split};

use crate::action::plain;

pub(crate) struct Scan<'a> {
    text: &'a str,
    tokens: Tokens<'a>,
}

impl<'a> Scan<'a> {
    pub fn new(text: &'a str) -> Self {
        Self { text, tokens: Tokens::of(text) }
    }

    /// Where these words first stand outside of brackets. Quoted names are no words.
    fn find(&self, phrase: &str) -> Option<usize> {
        let at = self.tokens.find(0, |at| self.tokens.at(at, phrase));
        (at < self.tokens.len()).then_some(at)
    }

    pub fn has(&self, phrase: &str) -> bool {
        self.find(phrase).is_some()
    }

    /// Whether the text names this column anywhere. A function of that name counts too.
    pub fn mentions(&self, column: &str) -> bool {
        let first = column.split('.').next();
        (0..self.tokens.len()).any(|at| {
            self.tokens.name(at).is_some_and(|name| {
                name == column
                    || (Some(name.as_str()) == first && self.dotted(at).is_some_and(|(all, _)| all == column))
            })
        })
    }

    /// The name that starts here, with the parts of a nested column, and where it ends.
    fn dotted(&self, mut at: usize) -> Option<(String, usize)> {
        let mut name = self.tokens.name(at)?;
        while let (".", Some(part)) = (self.tokens.text(at + 1), self.tokens.name(at + 2)) {
            name = format!("{name}.{part}");
            at += 2;
        }
        Some((name, at + 1))
    }

    /// `PARTITION`, `PARTITION ID` or `PART` in `MOVE ... TO DISK`, and the value behind it. `None` when
    /// that is more than strings, numbers and commas in brackets.
    pub fn moved(&self) -> Option<(&'static str, &'a str)> {
        let kinds = [("PARTITION ID", 3), ("PARTITION", 2), ("PART", 2)];
        let (word, first) =
            kinds.into_iter().find_map(|(word, length)| Some((word, self.find(&format!("MOVE {word}"))? + length)))?;
        let end = self.tokens.find(first, |at| self.tokens.at(at, "TO"));
        let is_plain = |at: usize| {
            use TokenKind as K;
            matches!(self.tokens.kind(at), Some(K::Number | K::String | K::Comma | K::Open | K::Close))
                || self.tokens.at(at, "tuple")
        };
        (first < end && (first..end).all(is_plain)).then(|| (word, self.tokens.slice(first..end)))
    }

    /// The text with the table's name, or `database.table`, replaced wherever a name may stand.
    pub fn with_table(&self, database: &str, table: &str, new: &str) -> String {
        let is = |at: usize, name: &str| self.tokens.name(at).as_deref() == Some(name);
        let mut out = String::new();
        let (mut at, mut done) = (0, 0);
        while at < self.tokens.len() {
            if is(at, database) && self.tokens.text(at + 1) == "." && is(at + 2, table) {
                let place = self.tokens.span(at..at + 3);
                out += &self.text[done..place.start];
                out += new;
                done = place.end;
                at += 2;
            }
            at += 1;
        }
        out + &self.text[done..]
    }

    /// A CREATE TABLE with another name for the table.
    pub fn renamed(&self, new: &str) -> Option<String> {
        let mut at = self.find("TABLE")? + 1;
        if self.tokens.at(at, "IF NOT EXISTS") {
            at += 3;
        }
        let (_, end) = self.dotted(at)?;
        let place = self.tokens.span(at..end);
        Some(format!("{}{new}{}", &self.text[..place.start], &self.text[place.end..]))
    }

    /// The name and the arguments of the engine, in a CREATE TABLE or in `engine_full`.
    pub fn engine(&self) -> Option<(&'a str, Vec<&'a str>)> {
        let word = self.find("ENGINE");
        if word.is_none() && self.tokens.at(0, "CREATE") {
            return None;
        }
        let mut name = word.map_or(0, |word| word + 1);
        name += usize::from(self.tokens.text(name) == "=");
        self.tokens.name(name)?;
        let open = name + 1;
        let arguments = if self.tokens.text(open) == "(" { open + 1..self.tokens.after(open) - 1 } else { open..open };
        let arguments = self.tokens.list(arguments).into_iter().map(|part| self.tokens.slice(part));
        Some((self.tokens.text(name), arguments.collect()))
    }

    /// The table that a materialized view writes to, and whether the view is refreshed. From the
    /// server's own text, which names the database.
    pub fn view_target(&self) -> Option<(String, bool)> {
        let view = split(self.text).ok()?.first()?.describe();
        Some((plain(view.to.as_ref()?)?.to_string(), view.refresh))
    }

    /// The settings at the end of an engine's definition, by name, with their values as written.
    pub fn settings(&self) -> Vec<(String, String)> {
        let tokens = &self.tokens;
        let start = tokens.find(0, |at| tokens.at(at, "SETTINGS") && tokens.text(at + 2) == "=") + 1;
        let parts = tokens.list(start..tokens.len()).into_iter();
        let settings = parts.map_while(|part| {
            let name = tokens.name(part.start).filter(|_| tokens.text(part.start + 1) == "=")?;
            Some((name, tokens.slice(part.start + 2..part.end).to_owned()))
        });
        settings.collect()
    }

    /// Where the first of these words stands outside of brackets, in bytes.
    pub fn place_of(&self, words: &[&[&str]]) -> Option<usize> {
        let places = words.iter().filter_map(|words| self.find(&words.join(" ")));
        places.min().map(|at| self.tokens.span(at..at + 1).start)
    }

    /// The tokens as text, so that layout makes no difference.
    pub fn words(&self) -> Vec<&'a str> {
        (0..self.tokens.len()).map(|at| self.tokens.text(at)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_gets_another_name() {
        let sql = "CREATE TABLE IF NOT EXISTS shop.t (id UInt64, `b c` LowCardinality(String) DEFAULT concat('a', 'b'), \
                   INDEX i (id) TYPE minmax, d DateTime('UTC') TTL d + INTERVAL 1 DAY, PROJECTION p (SELECT id ORDER BY d), \
                   m UInt8 MATERIALIZED id % 2, n MATERIALIZED f(id, 'CODEC') + 1 CODEC(ZSTD), PRIMARY KEY (id)) \
                   ENGINE = MergeTree ORDER BY (id, d)";
        let renamed = Scan::new(sql).renamed("`shop`.`t2`").unwrap();
        assert!(renamed.starts_with("CREATE TABLE IF NOT EXISTS `shop`.`t2` (id UInt64,"), "{renamed}");
        assert_eq!(Scan::new("CREATE TABLE t (a UInt8)").renamed("x").unwrap(), "CREATE TABLE x (a UInt8)");
    }

    #[test]
    fn a_moved_partition_is_a_plain_value() {
        let moved = |rest: &str| {
            let sql = format!("ALTER TABLE t MOVE {rest}");
            Scan::new(&sql).moved().map(|(word, value)| (word, value.to_owned()))
        };
        for (sql, expected) in [
            ("PARTITION 202601 TO DISK 'a'", Some(("PARTITION", "202601"))),
            ("partition ('x', 2) TO VOLUME 'a'", Some(("PARTITION", "('x', 2)"))),
            ("PARTITION tuple() TO DISK 'a'", Some(("PARTITION", "tuple()"))),
            ("PARTITION ID 'all' TO DISK 'a'", Some(("PARTITION ID", "'all'"))),
            ("PART 'all_1_1_0' TO DISK 'a'", Some(("PART", "'all_1_1_0'"))),
            ("PARTITION (SELECT 1) TO DISK 'a'", None),
            ("PARTITION today() TO DISK 'a'", None),
            ("PARTITION TO DISK 'a'", None),
        ] {
            assert_eq!(moved(sql), expected.map(|(word, value)| (word, value.to_owned())), "{sql}");
        }
    }

    #[test]
    fn a_table_is_replaced_only_where_it_is_named_in_full() {
        let sql = "SELECT t.a, shop.t.b FROM shop.t AS t JOIN shop.`t` x JOIN other.t WHERE s = 'shop.t'";
        assert_eq!(
            Scan::new(sql).with_table("shop", "t", "shop.new"),
            "SELECT t.a, shop.new.b FROM shop.new AS t JOIN shop.new x JOIN other.t WHERE s = 'shop.t'"
        );
    }

    #[test]
    fn engines_and_targets_are_found() {
        let engine = |sql| Scan::new(sql).engine();
        assert_eq!(engine("CREATE TABLE t (engine UInt8) ENGINE = MergeTree ORDER BY id"), Some(("MergeTree", vec![])));
        assert_eq!(
            engine("ReplicatedReplacingMergeTree('/a', '{replica}', tuple(a, b)) ORDER BY f(a, b)"),
            Some(("ReplicatedReplacingMergeTree", vec!["'/a'", "'{replica}'", "tuple(a, b)"]))
        );
        assert_eq!(engine("CREATE TABLE t (a UInt8) ENGINE MergeTree() ORDER BY a"), Some(("MergeTree", vec![])));
        let target = |sql| Scan::new(sql).view_target();
        assert_eq!(
            target("CREATE MATERIALIZED VIEW a.v TO b.`x.y` (`to` UInt8) AS SELECT 1 AS to"),
            Some(("b.x.y".into(), false))
        );
        assert_eq!(
            target("CREATE MATERIALIZED VIEW a.v REFRESH EVERY 1 DAY APPEND TO b.c (`id` UInt8) AS SELECT 1 AS id"),
            Some(("b.c".into(), true))
        );
        assert_eq!(target("CREATE MATERIALIZED VIEW a.v (`id` UInt8) ENGINE = MergeTree AS SELECT 1 AS to"), None);
    }

    #[test]
    fn settings_are_read_with_their_values() {
        let engine = "ReplicatedMergeTree('/a/{uuid}', '{replica}') PARTITION BY d ORDER BY id TTL d + toIntervalDay(1) \
                      SETTINGS index_granularity = 8192, storage_policy = 'a, b'";
        let scan = Scan::new(engine);
        assert_eq!(
            scan.settings(),
            [("index_granularity".into(), "8192".into()), ("storage_policy".into(), "'a, b'".into())]
        );
        let place = scan.place_of(&[&["ORDER", "BY"], &["PARTITION", "BY"]]).unwrap();
        assert!(engine[place..].starts_with("PARTITION BY d"));
        assert!(Scan::new("MergeTree ORDER BY id").settings().is_empty());
    }

    #[test]
    fn a_mentioned_column_is_found_however_it_is_quoted() {
        let scan = Scan::new("SELECT `sku`, count() AS c, n.x FROM shop.t WHERE \"we ird\" = 'price'");
        for (column, expected) in [("sku", true), ("we ird", true), ("n.x", true), ("price", false), ("n.y", false)] {
            assert_eq!(scan.mentions(column), expected, "{column}");
        }
    }
}
