//! Finds out whether rows follow an INSERT in the script itself.

use crate::cursor::Cursor;
use crate::lexer::TokenKind;
use crate::name::ObjectName;

/// What the next word can be, judged by what comes before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// A name, even if it looks like a keyword: `a + format`, `x.format` or `AS format`.
    Name,
    /// A name, or one more keyword: `WHERE format` or `WHERE NOT`.
    Operand,
    /// Anything else.
    Keyword,
    /// `Operand` or `Keyword`. In `FROM t by FORMAT CSV` the word `by` is an alias.
    Unclear,
}

/// Goes over a statement, each group in brackets in one step.
struct Walk<'a> {
    cursor: Cursor<'a>,
    next: Next,
}

impl Walk<'_> {
    fn step(&mut self) -> Option<()> {
        /// `AS` is needed to make an alias of these.
        const NO_ALIAS: [&str; 16] = [
            "BETWEEN", "ELSE", "FROM", "HAVING", "ILIKE", "JOIN", "LIKE", "LIMIT", "NOT", "OFFSET", "ON", "PREWHERE",
            "QUALIFY", "USING", "WHERE", "WITH",
        ];
        const OTHERS: [&str; 13] =
            ["AND", "BY", "CASE", "DISTINCT", "DIV", "IN", "INTERVAL", "IS", "MOD", "OR", "SELECT", "THEN", "WHEN"];
        let token = self.cursor.peek()?;
        let text = self.cursor.text(token);
        let is_any = |words: &[&str]| words.iter().any(|word| text.eq_ignore_ascii_case(word));
        self.next = match token.kind {
            TokenKind::Comma | TokenKind::Dot => Next::Name,
            // All columns, as in `SELECT *` and `t.*`, and not `a * b`.
            TokenKind::Operator if text == "*" && self.next != Next::Keyword => Next::Keyword,
            TokenKind::Operator => Next::Name,
            TokenKind::BareWord if is_any(&["AS"]) && self.next == Next::Keyword => Next::Name,
            TokenKind::BareWord if is_any(&NO_ALIAS) || is_any(&OTHERS) => match self.next {
                Next::Name if !is_any(&["CASE", "INTERVAL", "NOT"]) => Next::Keyword,
                Next::Keyword if is_any(&NO_ALIAS) => Next::Operand,
                _ => Next::Unclear,
            },
            _ => Next::Keyword,
        };
        self.cursor.skip();
        Some(())
    }
}

/// Moves past `[WITH …] INSERT INTO <target>`. `None` if this is no INSERT. The inner value is
/// `None` for a table function.
pub(crate) fn head(cursor: &mut Cursor<'_>) -> Option<Option<ObjectName>> {
    if cursor.keywords("WITH") {
        while !cursor.at_keywords("INSERT INTO") {
            cursor.peek()?;
            cursor.skip();
        }
    }
    if !cursor.keywords("INSERT INTO") {
        return None;
    }
    cursor.keywords("TABLE");
    if cursor.keywords("FUNCTION") {
        cursor.identifier()?;
        cursor.peek().filter(|_| cursor.at_sign("("))?;
        cursor.skip();
        return Some(None);
    }
    let target = cursor.object_name()?;
    // `SELECT insert INTO OUTFILE 'x'` inserts nothing.
    cursor.string().is_none().then_some(Some(target))
}

/// What a word `FORMAT` outside brackets means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Format {
    /// It names the format of rows that follow in the script.
    Rows,
    /// It ends an INSERT that takes its rows from a query or a file.
    End,
    /// It is a name, or belongs to some other kind of statement.
    Other,
    /// Rows may follow, or not.
    Unclear,
}

/// The cursor holds the start of a statement, up to the word `FORMAT`.
pub(crate) fn format(mut cursor: Cursor<'_>) -> Format {
    if cursor.keywords("EXPLAIN") {
        explain_options(&mut cursor);
    }
    let mut start = cursor;
    if head(&mut cursor).is_none() {
        // `EXECUTE AS ann INSERT INTO t FORMAT …`
        while start.peek().is_some() {
            if head(&mut { start }).is_some() {
                return Format::Unclear;
            }
            start.skip();
        }
        return Format::Other;
    }
    if cursor.keywords("PARTITION BY") {
        let mut walk = Walk { cursor, next: Next::Name };
        loop {
            cursor = walk.cursor;
            // Any other clause has nothing in it that looks like a query.
            let ends_here = cursor.at_query() || cursor.at_keywords("RETURNING");
            if (walk.next == Next::Keyword && ends_here) || walk.step().is_none() {
                break;
            }
        }
        match walk.next {
            Next::Keyword => {}
            Next::Name | Next::Operand => return Format::Other,
            Next::Unclear => return Format::Unclear,
        }
    }
    // The columns.
    if cursor.at_sign("(") && !cursor.at_query() {
        cursor.skip();
    }
    if cursor.keywords("RETURNING") {
        cursor.skip();
    }
    if cursor.at_keywords("FROM INFILE") {
        return Format::End;
    }
    if cursor.keywords("SETTINGS") {
        while cursor.peek().is_some() && !cursor.at_query() {
            cursor.skip();
        }
    }
    if cursor.at_query() {
        return after_query(cursor);
    }
    if cursor.peek().is_none() { Format::Rows } else { Format::Unclear }
}

/// Moves past what stands between EXPLAIN and the statement.
pub(crate) fn explain_options(cursor: &mut Cursor<'_>) {
    const KINDS: [&str; 9] =
        ["AST", "SYNTAX", "QUERY TREE", "PIPELINE", "PLAN", "ESTIMATE", "TABLE OVERRIDE", "ANALYZE", "WHATIF"];
    KINDS.iter().any(|kind| cursor.keywords(kind));
    loop {
        let mut setting = *cursor;
        if setting.identifier().is_none() || !setting.sign("=") {
            return;
        }
        setting.skip();
        setting.sign(",");
        *cursor = setting;
    }
}

/// `INSERT … SELECT` takes rows from the script only through the `input` table function.
fn after_query(cursor: Cursor<'_>) -> Format {
    let mut walk = Walk { cursor, next: Next::Keyword };
    while walk.step().is_some() {}
    let mut inside = cursor;
    let mut reads_input = false;
    while inside.peek().is_some() {
        match inside.identifier() {
            Some(name) => reads_input |= name.eq_ignore_ascii_case("input") && inside.at_sign("("),
            None => inside.bump(),
        }
    }
    match walk.next {
        Next::Keyword if reads_input => Format::Rows,
        Next::Keyword => Format::End,
        Next::Unclear if reads_input => Format::Unclear,
        _ => Format::Other,
    }
}
