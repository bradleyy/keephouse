//! Moves over expressions. Only the server knows whether they are valid.

use crate::cursor::Cursor;
use crate::insert;
use crate::lexer::TokenKind;

/// Deeper brackets than this are not read. The server itself gives up at 1000.
const DEEPEST: usize = 200;

/// Moves past one value and returns its text. An alias or keyword ends it.
pub(crate) fn value(c: &mut Cursor<'_>) -> Option<String> {
    /// A value follows each of these.
    const OPERATORS: [&str; 21] = [
        "IN",
        "NOT IN",
        "GLOBAL IN",
        "GLOBAL NOT IN",
        "AND",
        "OR",
        "LIKE",
        "NOT LIKE",
        "ILIKE",
        "NOT ILIKE",
        "BETWEEN",
        "NOT BETWEEN",
        "DIV",
        "MOD",
        "REGEXP",
        "NOT REGEXP",
        "SIMILAR TO",
        "NOT SIMILAR TO",
        "AT TIME ZONE",
        "IS DISTINCT FROM",
        "IS NOT DISTINCT FROM",
    ];
    const TESTS: [&str; 8] = [
        "IS NULL",
        "IS NOT NULL",
        "IS TRUE",
        "IS NOT TRUE",
        "IS FALSE",
        "IS NOT FALSE",
        "IS UNKNOWN",
        "IS NOT UNKNOWN",
    ];
    let any = |c: &mut Cursor<'_>, words: &[&str]| words.iter().any(|word| c.keywords(word));
    let start = *c;
    // What stands here is a value, or else an operator or the end.
    let mut is_value = true;
    let (mut cases, mut intervals) = (0_usize, 0_usize);
    while let Some(token) = c.peek() {
        match token.kind {
            TokenKind::Comma => break,
            TokenKind::Open => {
                c.skip();
                is_value = false;
            }
            TokenKind::BareWord if is_value && c.keywords("NOT") => {}
            TokenKind::BareWord if is_value && at_case(c) => {
                c.bump();
                c.keywords("WHEN");
                cases += 1;
            }
            TokenKind::BareWord if is_value && at_interval(c) => {
                c.bump();
                c.sign("-");
                intervals += 1;
            }
            TokenKind::Operator => {
                // `count(*)` is over at the star, and `a * b` is not.
                is_value = !(is_value && c.at_sign("*"));
                c.bump();
            }
            TokenKind::Dot => {
                c.bump();
                // Also a name such as `not`.
                if c.peek().is_some_and(|t| matches!(t.kind, TokenKind::BareWord | TokenKind::QuotedName)) {
                    c.bump();
                }
                is_value = false;
            }
            _ if is_value => {
                c.bump();
                is_value = false;
            }
            TokenKind::BareWord if at_partition(c) => break,
            TokenKind::BareWord if any(c, &OPERATORS) => is_value = true,
            TokenKind::BareWord if any(c, &TESTS) => {}
            TokenKind::BareWord if cases > 0 && any(c, &["WHEN", "THEN", "ELSE"]) => is_value = true,
            TokenKind::BareWord if cases > 0 && c.keywords("END") => cases -= 1,
            TokenKind::BareWord if intervals > 0 && at_unit(c) => {
                c.bump();
                intervals -= 1;
            }
            TokenKind::BareWord | TokenKind::QuotedName if !c.keywords("ESCAPE") => break,
            TokenKind::BareWord | TokenKind::QuotedName => {}
            _ => c.bump(),
        }
    }
    let text = c.slice(c.since(&start));
    (!text.is_empty()).then(|| text.to_owned())
}

/// The inside of brackets is a query and not a list of values.
pub(crate) fn is_query(c: &Cursor<'_>) -> bool {
    let mut c = *c;
    // Saves the search for the ends of brackets that hold something else.
    let mut first = c;
    while first.sign("(") {}
    if !first.at_query() && !first.at_keywords("EXPLAIN") {
        return false;
    }
    for _ in 0..DEEPEST {
        if !c.at_sign("(") {
            if c.keywords("EXPLAIN") {
                insert::explain_options(&mut c);
            }
            return c.at_query();
        }
        // `(SELECT 1) UNION ALL …`, but not `(SELECT 1) + 1`.
        let mut after = c;
        after.skip();
        if after.peek().is_some() && !after.at_any(&["UNION", "EXCEPT", "INTERSECT"]) {
            return false;
        }
        c = c.group();
    }
    false
}

/// `DAY` or `DAYS`, as in `INTERVAL 1 DAY`.
fn at_unit(c: &Cursor<'_>) -> bool {
    const UNITS: [&str; 11] = [
        "NANOSECOND",
        "MICROSECOND",
        "MILLISECOND",
        "SECOND",
        "MINUTE",
        "HOUR",
        "DAY",
        "WEEK",
        "MONTH",
        "QUARTER",
        "YEAR",
    ];
    let word = c.peek().map_or("", |t| c.text(t));
    let word = word.strip_suffix(['s', 'S']).unwrap_or(word);
    UNITS.iter().any(|unit| word.eq_ignore_ascii_case(unit))
}

/// `INTERVAL` as in `INTERVAL a DAY`, and not a column of that name.
fn at_interval(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    if !ahead.keywords("INTERVAL") {
        return false;
    }
    ahead.sign("-");
    match ahead.peek().map(|t| t.kind) {
        Some(TokenKind::String | TokenKind::Number) => return true,
        Some(TokenKind::Open) => ahead.skip(),
        _ if ahead.at_keywords("AS") || ahead.object_name().is_none() => return false,
        _ if ahead.at_sign("(") => ahead.skip(),
        _ => {}
    }
    at_unit(&ahead)
}

/// `CASE` as in `CASE a WHEN 1 THEN 2 END`, and not a column of that name.
fn at_case(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    if !ahead.keywords("CASE") {
        return false;
    }
    while ahead.peek().is_some_and(|t| t.kind != TokenKind::Comma) {
        if ahead.at_keywords("WHEN") {
            return true;
        }
        ahead.skip();
    }
    false
}

/// The `IN PARTITION 'x'` of a DELETE, UPDATE or ALTER.
fn at_partition(c: &Cursor<'_>) -> bool {
    let mut ahead = *c;
    ahead.keywords("IN PARTITION")
        && (ahead.at_any(&["ID", "ALL"])
            || ahead.peek().is_some_and(|t| matches!(t.kind, TokenKind::String | TokenKind::Number | TokenKind::Open)))
}
