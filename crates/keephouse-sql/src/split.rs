//! Cuts a script into statements.

use std::ops::Range;

use sha2::{Digest, Sha256};

use crate::cursor::Cursor;
use crate::describe::{Description, describe};
use crate::insert::{self, Format};
use crate::lexer::{LexError, Lexer, Token, TokenKind};
use crate::name::unquote;
use crate::rewrite::{ConditionError, RewriteError, with_condition, with_on_cluster};

/// One statement of a script, without its `;` and without the comments around it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement<'a> {
    /// What to send to the server, rows of an INSERT included.
    pub text: &'a str,
    /// Where `text` is in the script, in bytes.
    pub span: Range<usize>,
    /// Counted from 1.
    pub line: usize,
    /// Counted from 1, in characters.
    pub column: usize,
    /// The part of `text` that is rows in some input format and not SQL. `None` for `VALUES`, which
    /// is SQL.
    pub inline_data: Option<Range<usize>>,
    /// The significant tokens before the rows, with positions in `text`.
    pub(crate) tokens: Vec<Token>,
}

/// A place in a script that cannot be cut safely.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("line {line}, column {column}: {kind}")]
pub struct SplitError {
    pub kind: SplitErrorKind,
    /// Counted from 1.
    pub line: usize,
    /// Counted from 1, in characters.
    pub column: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SplitErrorKind {
    #[error(transparent)]
    Token(#[from] LexError),
    #[error("this bracket is never closed")]
    UnclosedBracket,
    #[error("this bracket closes nothing")]
    UnmatchedBracket,
    #[error("this bracket is still open at the next `;`")]
    SemicolonInBrackets,
    #[error("`\\G` only works in clickhouse-client; end the statement with `;`")]
    VerticalDelimiter,
    #[error("`;` comes before the rows; put the rows on the lines after the format name, then a blank line")]
    SemicolonBeforeRows,
    #[error("a blank line ends the rows before the first one; remove it")]
    BlankLineBeforeRows,
    #[error(
        "only a blank line ends the rows, so this `;` and the text after it would be stored; put a blank line here, or if the `;` is data, write the rows with VALUES"
    )]
    SemicolonAfterRow,
    #[error(
        "cannot tell whether rows follow this FORMAT; if it is a name, put it in backticks, or else write the rows with VALUES"
    )]
    UnclearFormat,
    #[error(
        "only `;` can follow here, since the rows come from a query or a file; if `format` is a name, put it in backticks"
    )]
    TextAfterFormat,
}

/// Cut a script into statements.
///
/// Statements end with `;`. ClickHouse has no `BEGIN … END` bodies. Rows after `INSERT … FORMAT x`
/// run up to a blank line, as in clickhouse-client. An unfinished string, comment, heredoc or
/// bracket is an error. So is a `;` in the rows, outside double quotes, that ends a line or comes
/// before a comment or statement: those would be stored as rows. Without the blank line and without
/// a `;`, a statement after the rows does become part of them.
///
/// # Errors
///
/// The first place that cannot be cut safely.
pub fn split(script: &str) -> Result<Vec<Statement<'_>>, SplitError> {
    let mut lexer = Lexer::new(script);
    let mut place = Place { script, offset: 0, line: 1, column: 1 };
    let mut statements = Vec::new();
    while let Some(first) = lexer.next() {
        if !first.is_significant() || first.kind == TokenKind::Semicolon {
            continue;
        }
        let (line, column) = place.of(first.start);
        match statement(script, first, &mut lexer) {
            Ok((tokens, rows)) => {
                let start = first.start;
                let end = rows.as_ref().map(|r| r.end).or(tokens.last().map(|t| start + t.end)).unwrap_or(start);
                statements.push(Statement {
                    text: &script[start..end],
                    span: start..end,
                    line,
                    column,
                    inline_data: rows.map(|r| r.start - start..r.end - start),
                    tokens,
                });
            }
            Err((kind, at)) => {
                let (line, column) = place.of(at);
                return Err(SplitError { kind, line, column });
            }
        }
    }
    Ok(statements)
}

type Found = (Vec<Token>, Option<Range<usize>>);

/// Reads one statement: its tokens, with positions counted from the first one, and its rows.
fn statement(script: &str, first: Token, lexer: &mut Lexer<'_>) -> Result<Found, (SplitErrorKind, usize)> {
    let text = &script[first.start..];
    let mut tokens: Vec<Token> = Vec::new();
    let mut brackets: Vec<Token> = Vec::new();
    // The number of tokens before a FORMAT that may introduce rows.
    let mut format: Option<usize> = None;
    // The statement is complete.
    let mut complete = false;
    let mut next = Some(first);
    while let Some(token) = next {
        let fail = |kind| Err((kind, token.start));
        let word = &script[token.start..token.end];
        match token.kind {
            TokenKind::Whitespace | TokenKind::Comment => {
                next = lexer.next();
                continue;
            }
            TokenKind::Error(error) => return fail(error.into()),
            TokenKind::VerticalDelimiter => return fail(SplitErrorKind::VerticalDelimiter),
            TokenKind::Open => brackets.push(token),
            TokenKind::Close => {
                let open = brackets.pop().map(|t| &script[t.start..t.end]);
                if !matches!((open, word), (Some("("), ")") | (Some("["), "]") | (Some("{"), "}")) {
                    return fail(SplitErrorKind::UnmatchedBracket);
                }
            }
            TokenKind::Semicolon => match brackets.last() {
                Some(open) => return Err((SplitErrorKind::SemicolonInBrackets, open.start)),
                None => return Ok((tokens, None)),
            },
            _ => {}
        }
        let is_format = token.kind == TokenKind::BareWord && word.eq_ignore_ascii_case("FORMAT");
        // `EXPLAIN INSERT INTO t SELECT 1 FORMAT Null FORMAT TSV`, and settings for older servers.
        if complete && !is_format && !word.eq_ignore_ascii_case("SETTINGS") {
            return fail(SplitErrorKind::TextAfterFormat);
        }
        complete = false;
        tokens.push(Token { kind: token.kind, start: token.start - first.start, end: token.end - first.start });

        // The name may also be a parameter, `{f:Identifier}`.
        let is_name = matches!(token.kind, TokenKind::BareWord | TokenKind::QuotedName);
        if let Some(before) = format.filter(|_| is_name || word == "{") {
            match insert::format(Cursor::new(text, &tokens[..before])) {
                Format::Rows if is_values(word) => {}
                Format::Rows if is_name => {
                    let rows = rows(script, token.end)?;
                    lexer.resume(rows.end);
                    return Ok((tokens, Some(rows).filter(|r| !r.is_empty())));
                }
                Format::Rows | Format::Unclear => {
                    return Err((SplitErrorKind::UnclearFormat, first.start + tokens[before].start));
                }
                Format::End => complete = is_name,
                Format::Other => {}
            }
        }
        format = (is_format && brackets.is_empty()).then(|| tokens.len() - 1);
        next = lexer.next();
    }
    match brackets.last() {
        Some(open) => Err((SplitErrorKind::UnclosedBracket, open.start)),
        None => Ok((tokens, None)),
    }
}

/// The server reads `FORMAT Values` rows as SQL, as it does after the VALUES keyword.
fn is_values(format: &str) -> bool {
    unquote(format).as_deref().unwrap_or(format).eq_ignore_ascii_case("Values")
}

/// The bytes of the rows after a format name that ends at `at`.
fn rows(script: &str, at: usize) -> Result<Range<usize>, (SplitErrorKind, usize)> {
    let line_break = |i: usize| {
        let rest = &script[i..];
        if rest.starts_with("\r\n") { 2 } else { usize::from(rest.starts_with('\n')) }
    };
    if script[at..].starts_with(';') {
        return Err((SplitErrorKind::SemicolonBeforeRows, at));
    }
    let mut start = script.len() - script[at..].trim_start_matches([' ', '\t', '\u{c}']).len();
    start += line_break(start);
    // Spaces and tabs would be rows of empty strings.
    if script[start..].bytes().all(|b| matches!(b, b'\r' | b'\n')) {
        return Ok(start..start);
    }
    if line_break(start) > 0 {
        return Err((SplitErrorKind::BlankLineBeforeRows, start));
    }
    let mut end = start;
    while end < script.len() && line_break(end) == 0 {
        let line = script[end..].split_inclusive('\n').next().unwrap_or_default();
        if let Some(at) = end_of_statement(line) {
            return Err((SplitErrorKind::SemicolonAfterRow, end + at));
        }
        end += line.len();
    }
    Ok(start..end)
}

/// Finds a `;` that was most likely meant to end the statement and is no part of the row.
fn end_of_statement(row: &str) -> Option<usize> {
    const FIRST_WORDS: [&str; 26] = [
        "ALTER", "ATTACH", "BACKUP", "CREATE", "DELETE", "DETACH", "DROP", "EXCHANGE", "EXECUTE", "GRANT", "INSERT",
        "KILL", "MOVE", "OPTIMIZE", "RENAME", "REPLACE", "RESTORE", "REVOKE", "SELECT", "SET", "SYSTEM", "TRUNCATE",
        "UNDROP", "UPDATE", "USE", "WITH",
    ];
    let quotes = row.matches('"').count();
    let (mut quotes_before, mut counted) = (0, 0);
    for (at, _) in row.match_indices(';') {
        quotes_before += row[counted..at].matches('"').count();
        counted = at;
        // As in `{"a": "x; -- y"}`. A quote that is never closed says nothing.
        let is_quoted = !quotes_before.is_multiple_of(2) && quotes.is_multiple_of(2);
        let rest = row[at + 1..].trim_start();
        let word = rest.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').next().unwrap_or_default();
        let ends_here = rest.is_empty()
            || ["--", "//", "/*", "# ", "#!"].iter().any(|comment| rest.starts_with(comment))
            || FIRST_WORDS.iter().any(|first| word.eq_ignore_ascii_case(first));
        if ends_here && !is_quoted {
            return Some(at);
        }
    }
    None
}

/// Turns offsets, which must not go down, into lines and columns.
struct Place<'a> {
    script: &'a str,
    offset: usize,
    line: usize,
    column: usize,
}

impl Place<'_> {
    fn of(&mut self, offset: usize) -> (usize, usize) {
        for c in self.script[self.offset..offset].chars() {
            if c == '\n' {
                self.line += 1;
                self.column = 1;
            } else {
                self.column += 1;
            }
        }
        self.offset = offset;
        (self.line, self.column)
    }
}

impl Statement<'_> {
    /// What the statement does, and to which objects.
    #[must_use]
    pub fn describe(&self) -> Description {
        describe(self.text, &self.tokens).0
    }

    /// The statement with `ON CLUSTER '<cluster>'` added, or with the cluster it names replaced.
    /// Every other byte stays as it is.
    ///
    /// The result is right for the newest ClickHouse. An older server may know the statement without
    /// the clause only, and then rejects it as a syntax error: 26.3 and 26.8 do for `SET DEFAULT ROLE`.
    ///
    /// # Errors
    ///
    /// When ClickHouse has no `ON CLUSTER` for this statement, or when the statement is not
    /// understood well enough to know where it goes.
    pub fn with_on_cluster(&self, cluster: &str) -> Result<String, RewriteError> {
        with_on_cluster(self.text, &self.tokens, cluster)
    }

    /// The statement with `WHERE (…) AND (<condition>)` in place of each `WHERE …`. For DELETE, for
    /// UPDATE, and for an ALTER TABLE that does nothing else. The condition cannot reach out of its
    /// brackets, but only the server can say whether it makes sense.
    ///
    /// # Errors
    ///
    /// When the statement is another one or not understood, and when `condition` is no expression.
    pub fn with_condition(&self, condition: &str) -> Result<String, ConditionError> {
        with_condition(self.text, &self.tokens, condition)
    }

    /// The SHA-256 of the statement, in hex. Comments, and whitespace outside strings, quoted names
    /// and rows, do not change it. Everything else does, letter case included.
    #[must_use]
    pub fn fingerprint(&self) -> String {
        let mut hash = Sha256::new();
        // Lengths keep `a b` apart from `ab`.
        for token in &self.tokens {
            hash.update(((token.end - token.start) as u64).to_le_bytes());
            hash.update(&self.text[token.start..token.end]);
        }
        if let Some(rows) = &self.inline_data {
            hash.update(u64::MAX.to_le_bytes());
            hash.update(&self.text[rows.clone()]);
        }
        hex::encode(hash.finalize())
    }

    /// The name and type of each bound parameter, such as `{day:Date}`, in the order they are used.
    #[must_use]
    pub fn parameters(&self) -> Vec<(&str, &str)> {
        let mut cursor = Cursor::new(self.text, &self.tokens);
        let mut found = Vec::new();
        while cursor.peek().is_some() {
            match cursor.parameter() {
                Some(parameter) => found.push(parameter),
                None => cursor.bump(),
            }
        }
        found
    }
}
