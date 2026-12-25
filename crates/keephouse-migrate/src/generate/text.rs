//! Reading and changing SQL by its tokens.

use std::collections::BTreeMap;
use std::ops::Range;

use keephouse_core::sql::literal;
use keephouse_sql::{TokenKind, Tokens};

/// These words stand here in this very case. The server writes its keywords in capitals, so `ttl` is a
/// column.
pub(super) fn says(words: &Tokens<'_>, at: usize, phrase: &str) -> bool {
    phrase.split(' ').enumerate().all(|(n, word)| words.text(at + n) == word)
}

/// Moves past the phrase if it is there.
pub(super) fn skip(words: &Tokens<'_>, at: &mut usize, phrase: &str) -> bool {
    let found = words.at(*at, phrase);
    *at += if found { phrase.split(' ').count() } else { 0 };
    found
}

/// Replace some parts of a text. They must not overlap.
pub(super) fn edited(text: &str, mut edits: Vec<(Range<usize>, String)>) -> String {
    edits.sort_by_key(|(span, _)| span.start);
    let mut out = String::new();
    let mut at = 0;
    for (span, new) in edits {
        out.push_str(&text[at..span.start]);
        out.push_str(&new);
        at = span.end;
    }
    out.push_str(&text[at..]);
    out
}

/// Two texts that the server wrote mean the same if this is the same for both.
///
/// Newer servers keep a pair of brackets around a whole expression, older ones drop it.
pub(super) fn canonical(text: &str) -> String {
    let words = Tokens::of(text);
    let mut idle = vec![false; words.len()];
    for open in 0..words.len() {
        if words.text(open) != "(" {
            continue;
        }
        let end = words.after(open);
        let starts = open == 0 || matches!(words.text(open - 1), "(" | ",");
        let ends = end >= words.len() || matches!(words.text(end), ")" | ",");
        if starts && ends && words.list(open + 1..end - 1).len() == 1 {
            idle[open] = true;
            idle[end - 1] = true;
        }
    }
    (0..words.len()).filter(|i| !idle[*i]).map(|i| words.text(i)).collect::<Vec<_>>().join(" ")
}

/// The expressions of a sorting, primary or partition key: `(a, b)`, `tuple(a)` and `a` are all
/// written.
pub(super) fn key(text: &str) -> Vec<String> {
    let words = Tokens::of(text);
    let open = usize::from(words.at(0, "tuple ("));
    if words.text(open) == "(" && words.after(open) == words.len() {
        let parts = words.list(open + 1..words.len() - 1);
        if let [only] = parts.as_slice() {
            return key(words.slice(only.clone()));
        }
        return parts.into_iter().map(|part| canonical(words.slice(part))).collect();
    }
    vec![canonical(text)]
}

/// Move everything that names one database to another, or to none. Its name has to be one that means
/// nothing else, because strings such as `'shop.prices'` are moved too: that is how `dictGet` names a
/// dictionary.
pub(super) fn moved(text: &str, from: &str, to: Option<&str>) -> String {
    let words = Tokens::of(text);
    let strings = (0..words.len()).filter_map(|at| {
        let string = words.string(at)?;
        let rest = string.strip_prefix(from)?.strip_prefix('.')?;
        let name = to.map_or_else(|| rest.to_owned(), |to| format!("{to}.{rest}"));
        Some((words.span(at..at + 1), literal(&name)))
    });
    edited(text, names(&words, from, to).into_iter().chain(strings).collect())
}

/// Where a table may stand in a query that the server printed, and whether it may also be a column, as
/// after IN.
fn table_places(words: &Tokens<'_>) -> Vec<(usize, bool)> {
    let before = |at: usize, by: usize| at.checked_sub(by).map_or("", |at| words.text(at));
    let mut found = Vec::new();
    // Whether the last clause is a FROM or JOIN: here, and around each open bracket.
    let mut in_from = vec![false];
    for at in 0..words.len() {
        let previous = before(at, 1);
        let here = in_from.last().copied().unwrap_or_default();
        let clause = match words.text(at) {
            "FROM" | "JOIN" => Some(!matches!(previous, "ARRAY" | "DISTINCT" | "FILL")),
            "SELECT" | "ON" | "USING" | "PREWHERE" | "WHERE" | "GROUP" | "HAVING" | "WINDOW" | "QUALIFY" | "ORDER"
            | "LIMIT" | "SETTINGS" => Some(false),
            _ => None,
        };
        match (words.text(at), clause) {
            ("(", _) => in_from.push(here),
            (")", _) => drop(in_from.pop()),
            (_, Some(clause)) => {
                in_from.pop();
                in_from.push(clause);
            }
            _ if previous == "IN" => found.push((at, true)),
            _ if previous == "(" && before(at, 2) == "IN" => {
                // `IN (a.b, 1)` holds values.
                found.extend((words.text(at + 3) == ")").then_some((at, true)));
            }
            _ if here && matches!(previous, "FROM" | "JOIN" | "," | "(") => found.push((at, false)),
            _ => {}
        }
    }
    found
}

/// The edits that move the tables that a query reads. `from` may be any name, also that of a table or an
/// alias, so only its place says that a word is the database.
pub(super) fn tables(query: &str, from: &str, to: &str) -> Vec<(Range<usize>, String)> {
    let words = Tokens::of(query);
    let is_from = |at: usize| words.name(at).as_deref() == Some(from);
    let is_pair = |at: usize| is_from(at) && words.text(at + 1) == ".";
    // Something else has the same name, a table or an alias. Then `id IN (ev.b)` may mean its column.
    let has_twin = (0..words.len()).any(|at| is_from(at) && words.text(at + 1) != ".");
    let found: Vec<(usize, String)> = table_places(&words)
        .into_iter()
        .filter(|(at, may_be_column)| is_pair(*at) && !(*may_be_column && has_twin))
        .filter_map(|(at, _)| Some((at, words.name(at + 2)?)))
        .collect();
    // `database.table.column` means the same without the database, and a file is written without it.
    let columns = (0..words.len()).filter(|at| {
        is_pair(*at)
            && (*at == 0 || words.text(at - 1) != ".")
            && words.text(at + 3) == "."
            && words.name(at + 2).is_some_and(|name| found.iter().any(|(_, table)| *table == name))
    });
    let columns = columns.map(|at| (at, String::new()));
    let edits: BTreeMap<usize, String> = found.iter().map(|(at, _)| (*at, format!("{to}."))).chain(columns).collect();
    edits.into_iter().map(|(at, text)| (words.span(at..at + 2), text)).collect()
}

/// The edits that move `from.table` and `from.table.column`.
fn names(words: &Tokens<'_>, from: &str, to: Option<&str>) -> Vec<(Range<usize>, String)> {
    let qualifies = |at: &usize| {
        words.name(*at).is_some_and(|name| name == from)
            && words.text(at + 1) == "."
            && (*at == 0 || words.text(at - 1) != ".")
            && words.name(at + 2).is_some()
    };
    let to = to.map_or_else(String::new, |to| format!("{to}."));
    (0..words.len()).filter(qualifies).map(|at| (words.span(at..at + 2), to.clone())).collect()
}

/// The expression with `call` in place of a word that stands for it.
pub(super) fn called(text: &str, word: &str, call: &str) -> String {
    let words = Tokens::of(text);
    let stands = |at: &usize| {
        words.kind(*at) == Some(TokenKind::BareWord)
            && words.text(*at).eq_ignore_ascii_case(word)
            && words.text(at + 1) != "("
    };
    let edits = (0..words.len()).filter(stands).map(|at| (words.span(at..at + 1), call.to_owned())).collect();
    edited(text, edits)
}

/// The edits that make functions such as `dictGet` look in the database `to`. A name without a
/// database stands for one in `live`.
pub(super) fn dictionaries(words: &Tokens<'_>, live: &str, to: &str) -> Vec<(Range<usize>, String)> {
    let looks = |at: &usize| {
        let name = words.text(*at);
        ["dictGet", "dictHas", "dictIsIn", "joinGet"].iter().any(|f| name.starts_with(f)) && words.text(at + 1) == "("
    };
    let edit = |at: usize| {
        let argument = at + 2..words.find(at + 2, |i| matches!(words.text(i), "," | ")"));
        let name = match (argument.len(), words.text(argument.start + 1)) {
            (1, _) => words.string(argument.start).or_else(|| words.name(argument.start))?,
            (3, ".") => format!("{}.{}", words.name(argument.start)?, words.name(argument.start + 2)?),
            _ => return None,
        };
        let name = match name.split_once('.') {
            None => name.as_str(),
            Some((database, name)) if database == live => name,
            Some(_) => return None,
        };
        Some((words.span(argument), literal(&format!("{to}.{name}"))))
    };
    (0..words.len()).filter(looks).filter_map(edit).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn brackets_around_a_whole_expression_say_nothing() {
        for (one, other) in [
            ("(n)", "n"),
            ("((n + 1))", "n + 1"),
            ("CAST((n + 1), 'UInt32')", "CAST(n + 1, 'UInt32')"),
            ("arrayMap(y -> (y + 1), (a))", "arrayMap(y -> (y + 1), a)"),
        ] {
            assert_eq!(canonical(one), canonical(other));
        }
        for (one, other) in [
            ("(n + 1) * 2", "n + (1 * 2)"),
            ("n IN ((1, 2))", "n IN (1, 2)"),
            ("f((1, 2))", "f(1, 2)"),
            ("tuple(1)", "1"),
            ("'(a)'", "'a'"),
        ] {
            assert_ne!(canonical(one), canonical(other));
        }
    }

    #[test]
    fn a_key_is_read_however_it_is_written() {
        for text in ["a", "(a)", "tuple(a)", "((a))"] {
            assert_eq!(key(text), ["a"], "{text}");
        }
        assert_eq!(key("(a, toDate(b))"), ["a", "toDate ( b )"]);
        assert_eq!(key("tuple()"), Vec::<String>::new());
        assert_eq!(key("(a) + (b)"), ["( a ) + ( b )"]);
        assert_eq!(key("f(a, b)"), ["f ( a , b )"]);
    }

    #[test]
    fn a_text_moves_to_another_database() {
        let text = "SELECT dictGet('old.d', 'old', old.t.x), a.old.b FROM `old`.t, other.old, 'x old.t'";
        assert_eq!(
            moved(text, "old", Some("new")),
            "SELECT dictGet('new.d', 'old', new.t.x), a.old.b FROM new.t, other.old, 'x old.t'"
        );
        assert_eq!(moved("dictGet('old.d', 1) + old.t.x", "old", None), "dictGet('d', 1) + t.x");
    }

    #[test]
    fn only_a_table_is_moved_when_the_database_shares_its_name() {
        let to = |text: &str| edited(text, tables(text, "ev", "new"));
        for (text, expected) in [
            ("SELECT ev.id, ev.a.b FROM ev.ev WHERE ev.n IN (1)", "SELECT ev.id, ev.a.b FROM new.ev WHERE ev.n IN (1)"),
            ("SELECT ev.ev.id FROM ev.ev", "SELECT ev.id FROM new.ev"),
            ("SELECT 1 FROM ev.a AS ev, ev.b, other.ev WHERE f(ev.x, ev.y)", {
                "SELECT 1 FROM new.a AS ev, new.b, other.ev WHERE f(ev.x, ev.y)"
            }),
            (
                "SELECT x FROM ev.a INNER JOIN ev.b ON ev.id = f(1, ev.n) ARRAY JOIN ev.list, ev.more",
                "SELECT x FROM new.a INNER JOIN new.b ON ev.id = f(1, ev.n) ARRAY JOIN ev.list, ev.more",
            ),
            (
                "SELECT (SELECT max(ev.n) FROM ev.b), ev.n FROM (SELECT ev.n, ev.m FROM ev.a) AS ev GROUP BY 1, ev.n",
                "SELECT (SELECT max(ev.n) FROM new.b), ev.n FROM (SELECT ev.n, ev.m FROM new.a) AS ev GROUP BY 1, ev.n",
            ),
            ("SELECT 1 FROM ev.a WHERE id IN ev.b UNION ALL SELECT ev.id FROM ev.c", {
                "SELECT 1 FROM new.a WHERE id IN new.b UNION ALL SELECT ev.id FROM new.c"
            }),
            (
                "SELECT 1 FROM cluster('c', ev.a) AS x, remote('ev.b', 'ev.c') JOIN ev.d USING (id)",
                "SELECT 1 FROM cluster('c', new.a) AS x, remote('ev.b', 'ev.c') JOIN new.d USING (id)",
            ),
            // The server puts brackets around the name.
            ("SELECT id IN (ev.b), ev.n FROM ev.a WHERE id IN (ev.b)", {
                "SELECT id IN (new.b), ev.n FROM new.a WHERE id IN (new.b)"
            }),
            ("SELECT id FROM ev.a AS ev WHERE id IN (ev.list)", "SELECT id FROM new.a AS ev WHERE id IN (ev.list)"),
            ("SELECT id FROM ev.ev WHERE id IN (ev.list)", "SELECT id FROM new.ev WHERE id IN (ev.list)"),
            (
                "WITH ev AS (SELECT 1 AS id, [1] AS list) SELECT id FROM ev WHERE id IN (ev.list)",
                "WITH ev AS (SELECT 1 AS id, [1] AS list) SELECT id FROM ev WHERE id IN (ev.list)",
            ),
            (
                "SELECT 1 FROM ev.a SAMPLE 1 / 10 OFFSET 1 / 2, ev.b",
                "SELECT 1 FROM new.a SAMPLE 1 / 10 OFFSET 1 / 2, new.b",
            ),
        ] {
            assert_eq!(to(text), expected);
        }
    }

    #[test]
    fn dictionaries_are_looked_up_in_the_other_database() {
        let look = |text: &str| edited(text, dictionaries(&Tokens::of(text), "live", "new"));
        for (text, expected) in [
            ("dictGet('d', 'a', id)", "dictGet('new.d', 'a', id)"),
            ("dictGetOrDefault('live.d', 'live.d', id)", "dictGetOrDefault('new.d', 'live.d', id)"),
            ("dictHas(d, id) + dictHas(live.d, id)", "dictHas('new.d', id) + dictHas('new.d', id)"),
            ("joinGet('other.j', 'a', id)", "joinGet('other.j', 'a', id)"),
            ("concat('d', 'live.d')", "concat('d', 'live.d')"),
        ] {
            assert_eq!(look(text), expected);
        }
    }
}
