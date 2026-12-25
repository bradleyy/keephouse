//! Properties that must hold for any text, not only for the statements someone thought of.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "tests")]

mod common;

use keephouse_sql::{Column, Description, Lexer, Statement, TokenKind, Tokens, split};
use proptest::prelude::*;
use proptest::sample::select;

/// Text made of the pieces that lexers trip over.
fn nasty() -> impl Strategy<Value = String> {
    const PIECES: [&str; 74] = [
        "'",
        "\"",
        "`",
        "\\",
        "\n",
        " ",
        "\t",
        "\r\n",
        "\u{b}",
        "$",
        "$$",
        "$a$",
        "$t",
        "/*",
        "*/",
        "--",
        "//",
        "#",
        "# ",
        "#!",
        ".",
        "0x",
        "0b",
        "0",
        "1",
        "_",
        "e",
        "p",
        "+",
        "-",
        "x'",
        "b'",
        "a",
        "é",
        "(",
        ")",
        "[",
        "]",
        "{",
        "}",
        ";",
        ",",
        "<",
        ">",
        "=",
        "!",
        "~",
        "|",
        "@",
        ":",
        "\u{2018}",
        "\u{2019}",
        "\u{201c}",
        "\u{201d}",
        "\u{2212}",
        "\u{a0}",
        "\\G",
        "CREATE",
        "ALTER",
        "DROP",
        "TABLE",
        "ON CLUSTER",
        "INSERT INTO",
        "FORMAT",
        "VALUES",
        "SELECT",
        "SYSTEM",
        "GRANT",
        "TO",
        "ADD COLUMN",
        "BACKUP",
        "POLICY",
        "\0",
        "MODIFY SETTING",
    ];
    let piece =
        prop_oneof![9 => select(&PIECES[..]).prop_map(str::to_owned), 1 => any::<char>().prop_map(String::from)];
    prop::collection::vec((piece, select(&["", " "][..])), 0..40)
        .prop_map(|pieces| pieces.into_iter().map(|(piece, space)| piece + space).collect())
}

/// Whitespace and comments, which may hold anything that looks like the end of a statement.
fn gap() -> impl Strategy<Value = &'static str> {
    select(
        &[" ", "\n", "\t ", " /* ; ' */ ", " /* a /* ; */ ; */ ", "\n-- it's; x\n", " # \"; y\n", " // `;\n", "\u{a0}"]
            [..],
    )
}

/// One token that a statement can hold anywhere.
fn word() -> impl Strategy<Value = &'static str> {
    select(
        &[
            "a",
            "1",
            "2.5e-3",
            "','",
            "';'",
            "'it''s; -- x'",
            r"'\'; /* '",
            "`;`",
            "\"a;\"\"b\"",
            "$$; ' $$",
            "$t$ $$; $t$",
            "\u{2018};'\u{2019}",
            "(1, 2)",
            "[';']",
            "{p:String}",
            "<=",
            "x'3B'",
            "FORMAT",
            "INSERT",
        ][..],
    )
}

fn statement() -> impl Strategy<Value = String> {
    prop::collection::vec((gap(), word()), 0..12)
        .prop_map(|words| words.into_iter().fold("SELECT".to_owned(), |sql, (gap, word)| sql + gap + word))
}

/// The statements of the corpus.
fn known() -> impl Strategy<Value = String> {
    let all: Vec<String> = common::SCRIPTS
        .iter()
        .chain(&["reads", "states"])
        .flat_map(|name| split(&common::script(name)).unwrap().iter().map(|s| s.text.to_owned()).collect::<Vec<_>>())
        .collect();
    select(all)
}

fn only(sql: &str) -> Statement<'_> {
    let mut statements = split(sql).unwrap();
    assert_eq!(statements.len(), 1, "{sql:?}");
    statements.remove(0)
}

/// The tokens of a text, without what is between them.
fn words(text: &str) -> String {
    let tokens = Tokens::of(text);
    (0..tokens.len()).map(|at| tokens.text(at)).collect::<Vec<_>>().join(" ")
}

/// A description without places and spacing, and next to it what is at the places.
fn comparable(statement: &Statement<'_>) -> (Description, Vec<String>) {
    let mut d = statement.describe();
    let mut places = Vec::new();
    let mut take = |place: &mut std::ops::Range<usize>| {
        places.push(words(&statement.text[std::mem::take(place)]));
    };
    d.reads.sources.iter_mut().for_each(|source| take(&mut source.at));
    d.reads.unclear.iter_mut().for_each(take);
    let shorten = |column: &mut Column| {
        let default = column.default.as_mut().and_then(|default| default.expression.as_mut());
        for text in default.into_iter().chain(&mut column.type_name).chain(&mut column.ttl) {
            *text = words(text);
        }
    };
    d.columns.iter_mut().flatten().chain(d.commands.iter_mut().filter_map(|c| c.column.as_mut())).for_each(shorten);
    for rule in d.ttl.iter_mut().chain(d.commands.iter_mut().filter_map(|c| c.ttl.as_mut())).flatten() {
        rule.expression = words(&rule.expression);
    }
    (d, places)
}

fn check_tokens(text: &str) {
    let mut end = 0;
    for token in Lexer::new(text) {
        assert_eq!(token.start, end, "a gap or an overlap in {text:?}");
        assert!(token.end > token.start, "an empty token in {text:?}");
        end = token.end;
    }
    assert_eq!(end, text.len(), "bytes missing at the end of {text:?}");
}

fn use_everything(text: &str) {
    check_tokens(text);
    for statement in split(text).unwrap_or_default() {
        assert_eq!(&text[statement.span.clone()], statement.text);
        let _ = (comparable(&statement), statement.parameters());
        if let Ok(limited) = statement.with_condition("limited = 1") {
            assert_eq!(only(&limited).describe().kind, statement.describe().kind, "{limited:?}");
        }
        // What was cut out is one statement, and stays the same when it is cut again.
        if let Ok(rewritten) = statement.with_on_cluster("it's") {
            assert_eq!(only(&rewritten).describe().on_cluster.as_deref(), Some("it's"), "{rewritten:?}");
        }
        let again = only(statement.text);
        assert_eq!((again.text, &again.inline_data), (statement.text, &statement.inline_data));
        assert_eq!(again.fingerprint(), statement.fingerprint());
    }
}

/// Recursion must end before the stack does.
#[test]
fn deep_nesting_is_safe() {
    for (open, close) in
        [("(", ")"), ("(SELECT ", ")"), ("f(", ")"), ("[", "]"), ("CASE WHEN ", " END"), ("NOT ", ""), ("a IN (", ")")]
    {
        for before in [
            "SELECT ",
            "SELECT * FROM ",
            "DELETE FROM t WHERE ",
            "CREATE TABLE t (a Int8 DEFAULT ",
            "WITH x AS (SELECT ",
            "INSERT INTO t SELECT ",
        ] {
            let after = if before.contains(" (") { ")" } else { "" };
            use_everything(&format!("{before}{}1{}{after}", open.repeat(5_000), close.repeat(5_000)));
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn any_text_is_safe(text in any::<String>()) {
        use_everything(&text);
    }

    #[test]
    fn nasty_text_is_safe(text in nasty()) {
        use_everything(&text);
    }

    /// A known statement with one piece of it cut out or replaced.
    #[test]
    fn damaged_statements_are_safe(sql in known(), at in any::<prop::sample::Index>(), piece in nasty()) {
        let tokens: Vec<_> = Lexer::new(&sql).collect();
        let token = tokens[at.index(tokens.len())];
        use_everything(&[&sql[..token.start], &piece, &sql[token.end..]].concat());
    }

    #[test]
    fn splits_only_between_statements(parts in prop::collection::vec((gap(), statement(), gap()), 0..6)) {
        let script: String = parts.iter().map(|(before, sql, after)| [before, sql.as_str(), after, ";"].concat()).collect();
        let statements = split(&script).unwrap();
        prop_assert_eq!(statements.iter().map(|s| s.text).collect::<Vec<_>>(), parts.iter().map(|p| &p.1).collect::<Vec<_>>());
    }

    /// Comments and spacing change neither the fingerprint nor the description. Any other byte does
    /// change the fingerprint.
    #[test]
    fn only_spacing_and_comments_are_ignored(sql in known(), gaps in prop::collection::vec(gap(), 1..9), at in any::<prop::sample::Index>()) {
        let statement = only(&sql);
        let end = statement.inline_data.as_ref().map_or(sql.len(), |rows| rows.start);
        let mut spaced = String::new();
        for (i, token) in Lexer::new(&sql[..end]).filter(|t| t.is_significant()).enumerate() {
            // Nothing may go between the parts of a number such as `t.1.1`, or after a dot.
            let glued = i == 0 || spaced.ends_with('.') || sql[token.start..].starts_with('.');
            spaced += if glued { "" } else { gaps[i % gaps.len()] };
            spaced += &sql[token.start..token.end];
        }
        if end < sql.len() {
            spaced += "\n";
            spaced += &sql[end..];
        }
        let other = only(&spaced);
        prop_assert_eq!(other.fingerprint(), statement.fingerprint());
        prop_assert_eq!(comparable(&other), comparable(&statement));

        let tokens: Vec<_> = Lexer::new(&sql[..end]).filter(|t| t.is_significant() && t.kind == TokenKind::BareWord).collect();
        let token = tokens[at.index(tokens.len())];
        let changed = [&sql[..token.end], "x", &sql[token.end..]].concat();
        if let Ok(changed) = split(&changed) {
            prop_assert_ne!(changed[0].fingerprint(), statement.fingerprint());
        }
    }

    /// The new cluster is read back as given, whatever is in it, and nothing else changes.
    #[test]
    fn rewriting_changes_only_the_cluster(sql in known(), cluster in "[^\0]{1,12}", other in nasty()) {
        let cluster = if other.is_empty() { cluster } else { other };
        let statement = only(&sql);
        let Ok(rewritten) = statement.with_on_cluster(&cluster) else { return Ok(()) };
        let new = only(&rewritten);
        let (mut expected, places) = comparable(&statement);
        expected.on_cluster = Some(cluster.clone());
        let (found, new_places) = comparable(&new);
        prop_assert_eq!(found, expected);
        // Only what is unclear as a whole has the clause in it.
        let has_clause = |place: &String| place.contains("ON CLUSTER");
        for (place, new_place) in places.iter().zip(&new_places) {
            prop_assert!(place == new_place || has_clause(new_place), "{} {}", place, new_place);
        }
        prop_assert_eq!(places.len(), new_places.len());
        prop_assert_eq!(new.with_on_cluster(&cluster).unwrap(), rewritten.clone());

        // Take the clause out again, or put the old name back.
        let quoted = keephouse_core::sql::literal(&cluster);
        let restored = match statement.describe().on_cluster {
            Some(_) => {
                let (before, after) = rewritten.split_once(&quoted).unwrap();
                prop_assert!(sql.starts_with(before) && sql.ends_with(after));
                sql.clone()
            }
            None => rewritten.replacen(&format!(" ON CLUSTER {quoted}"), "", 1),
        };
        prop_assert_eq!(restored, sql);
    }
}
