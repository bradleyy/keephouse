//! Tokens, by the rules of ClickHouse's own lexer (`src/Parsers/Lexer.cpp`).

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LexError {
    #[error("this /* comment is never closed")]
    UnclosedComment,
    #[error("this string is never closed")]
    UnclosedString,
    #[error("this quoted name is never closed")]
    UnclosedName,
    /// ClickHouse would read the tag as an ordinary name. A missing end is far more likely.
    #[error("this heredoc has no closing tag; if it is a name, put it in backticks")]
    UnclosedHeredoc,
    #[error("this is not a number ClickHouse can read")]
    BadNumber,
    #[error("ClickHouse does not accept this character here")]
    UnexpectedCharacter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenKind {
    Whitespace,
    /// `-- x`, `// x`, `# x`, `#! x` or `/* x */`, which may be nested.
    Comment,
    /// A keyword or an unquoted name.
    BareWord,
    Number,
    /// `'x'`, `x'41'`, `b'01'` or `‘x’`.
    String,
    /// `` `x` ``, `"x"` or `“x”`.
    QuotedName,
    /// `$tag$ x $tag$`.
    Heredoc,
    /// `(`, `[` or `{`. A bound parameter `{name:Type}` is several tokens.
    Open,
    /// `)`, `]` or `}`.
    Close,
    Comma,
    Dot,
    Semicolon,
    /// `\G`, which only clickhouse-client understands.
    VerticalDelimiter,
    /// Any other sign, such as `->`, `::` or `<=`. The text says which.
    Operator,
    Error(LexError),
}

/// A token and the bytes it covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Token {
    pub kind: TokenKind,
    pub start: usize,
    pub end: usize,
}

impl Token {
    /// Neither whitespace nor a comment.
    #[must_use]
    pub fn is_significant(&self) -> bool {
        !matches!(self.kind, TokenKind::Whitespace | TokenKind::Comment)
    }
}

/// Iterates over the tokens of a text. Together they cover every byte, so the text can be rebuilt.
#[derive(Debug, Clone)]
pub struct Lexer<'a> {
    text: &'a str,
    at: usize,
    /// The last significant token. It decides whether `.1` is a number or a tuple element.
    previous: Option<Token>,
}

fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// The Unicode spaces ClickHouse skips, so that text pasted from a word processor works.
fn is_unicode_space(c: char) -> bool {
    matches!(
        c,
        '\u{85}' | '\u{a0}' | '\u{180e}' | '\u{2000}'
            ..='\u{200d}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{2060}' | '\u{3000}' | '\u{feff}'
    )
}

/// Longest first, so that a prefix never wins.
const OPERATORS: [&str; 30] = [
    "!~*", "<=>", "->", "==", "!=", "!~", "~*", "<=", "<>", ">=", "::", "||", "|>", "@@", "+", "-", "*", "/", "%", "=",
    "~", "<", ">", "?", "^", ":", "|", "@", "$", "\u{2212}",
];

impl<'a> Lexer<'a> {
    #[must_use]
    pub fn new(text: &'a str) -> Self {
        Self { text, at: 0, previous: None }
    }

    /// Start a new statement at `at`, which must be a character boundary.
    pub(crate) fn resume(&mut self, at: usize) {
        self.at = at;
        self.previous = None;
    }

    fn byte(&self, i: usize) -> Option<u8> {
        self.text.as_bytes().get(i).copied()
    }

    fn skip(&self, mut i: usize, accept: impl Fn(u8) -> bool) -> usize {
        while self.byte(i).is_some_and(&accept) {
            i += 1;
        }
        i
    }

    fn line_end(&self) -> usize {
        self.text[self.at..].find('\n').map_or(self.text.len(), |n| self.at + n)
    }

    /// A doubled quote and a backslash both keep the string going.
    fn quoted(&self, quote: u8, kind: TokenKind, error: LexError) -> (TokenKind, usize) {
        let mut i = self.at + 1;
        while let Some(b) = self.byte(i) {
            if b == b'\\' || (b == quote && self.byte(i + 1) == Some(quote)) {
                i += 2;
            } else if b == quote {
                return (kind, i + 1);
            } else {
                i += 1;
            }
        }
        (TokenKind::Error(error), self.text.len())
    }

    fn block_comment(&self) -> (TokenKind, usize) {
        let bytes = self.text.as_bytes();
        let mut i = self.at + 2;
        let mut depth = 1_usize;
        while let Some(pair) = bytes.get(i..i + 2) {
            match pair {
                b"/*" => depth += 1,
                b"*/" => depth -= 1,
                _ => {
                    i += 1;
                    continue;
                }
            }
            i += 2;
            if depth == 0 {
                return (TokenKind::Comment, i);
            }
        }
        (TokenKind::Error(LexError::UnclosedComment), self.text.len())
    }

    fn dollar(&self) -> (TokenKind, usize) {
        let name_end = self.skip(self.at + 1, is_word);
        if self.byte(name_end) == Some(b'$') {
            let tag = &self.text[self.at..=name_end];
            let body = name_end + 1;
            return match self.text[body..].find(tag) {
                Some(n) => (TokenKind::Heredoc, body + n + tag.len()),
                None => (TokenKind::Error(LexError::UnclosedHeredoc), self.text.len()),
            };
        }
        if name_end > self.at + 1 {
            return (TokenKind::BareWord, self.word_end(name_end));
        }
        (TokenKind::Operator, self.at + 1)
    }

    fn word_end(&self, from: usize) -> usize {
        self.skip(from, |b| is_word(b) || b == b'$')
    }

    /// Digits with `_` between them. `first` is true where a leading `_` would start the block.
    fn digits(&self, mut i: usize, hex: bool, mut first: bool) -> usize {
        let is_digit = |b: u8| if hex { b.is_ascii_hexdigit() } else { b.is_ascii_digit() };
        while let Some(b) = self.byte(i) {
            let separator = b == b'_' && !first && self.byte(i + 1).is_some_and(is_digit);
            if !is_digit(b) && !separator {
                break;
            }
            first = false;
            i += 1;
        }
        i
    }

    fn exponent(&self, i: usize, hex: bool) -> usize {
        let marker = if hex { b'p' } else { b'e' };
        if self.byte(i).is_none_or(|b| b.to_ascii_lowercase() != marker) || self.byte(i + 1).is_none() {
            return i;
        }
        let signed = matches!(self.byte(i + 1), Some(b'+' | b'-')) && self.byte(i + 2).is_some();
        self.digits(i + 1 + usize::from(signed), false, true)
    }

    fn number(&self) -> (TokenKind, usize) {
        let start = self.at;
        let mut i = if self.previous.is_some_and(|t| t.kind == TokenKind::Dot) {
            // `x.1.2` is element 2 of element 1, not element 1.2.
            self.digits(start + 1, false, false)
        } else {
            let prefix = self.byte(start + 1).map(|b| b.to_ascii_lowercase());
            let digit = self.byte(start + 2);
            let hex = prefix == Some(b'x') && digit.is_some_and(|b| b.is_ascii_hexdigit());
            let binary = prefix == Some(b'b') && matches!(digit, Some(b'0' | b'1'));
            let mut i = if self.byte(start) == Some(b'0') && (hex || binary) {
                self.digits(start + 2, hex, true)
            } else {
                self.digits(start + 1, false, false)
            };
            let hex = hex && self.byte(start) == Some(b'0');
            if self.byte(i) == Some(b'.') {
                i = self.digits(i + 1, hex, true);
            }
            self.exponent(i, hex)
        };
        if !self.byte(i).is_some_and(is_word) {
            return (TokenKind::Number, i);
        }
        // An unquoted name may start with a digit.
        i = self.skip(i, is_word);
        if self.text[start..i].bytes().all(is_word) {
            (TokenKind::BareWord, i)
        } else {
            (TokenKind::Error(LexError::BadNumber), i)
        }
    }

    fn dot(&self) -> (TokenKind, usize) {
        let after_value = self.previous.is_some_and(|t| match t.kind {
            TokenKind::BareWord | TokenKind::QuotedName | TokenKind::Number => true,
            TokenKind::Close => self.byte(t.start) != Some(b'}'),
            _ => false,
        });
        if after_value || !self.byte(self.at + 1).is_some_and(|b| b.is_ascii_digit()) {
            return (TokenKind::Dot, self.at + 1);
        }
        (TokenKind::Number, self.exponent(self.digits(self.at + 1, false, true), false))
    }

    /// `x'41'` or `b'01'`.
    fn byte_string(&self, accept: impl Fn(u8) -> bool) -> (TokenKind, usize) {
        let end = self.skip(self.at + 2, accept);
        if self.byte(end) == Some(b'\'') {
            (TokenKind::String, end + 1)
        } else {
            (TokenKind::Error(LexError::UnclosedString), self.text.len())
        }
    }

    fn token(&self, first: u8) -> (TokenKind, usize) {
        let at = self.at;
        let next = self.byte(at + 1);
        match first {
            b if is_space(b) => (TokenKind::Whitespace, self.skip(at, is_space)),
            b'0'..=b'9' => self.number(),
            b'\'' => self.quoted(first, TokenKind::String, LexError::UnclosedString),
            b'"' | b'`' => self.quoted(first, TokenKind::QuotedName, LexError::UnclosedName),
            b'(' | b'[' | b'{' => (TokenKind::Open, at + 1),
            b')' | b']' | b'}' => (TokenKind::Close, at + 1),
            b',' => (TokenKind::Comma, at + 1),
            b';' => (TokenKind::Semicolon, at + 1),
            b'.' => self.dot(),
            b'-' if next == Some(b'-') => (TokenKind::Comment, self.line_end()),
            b'/' if next == Some(b'/') => (TokenKind::Comment, self.line_end()),
            b'/' if next == Some(b'*') => self.block_comment(),
            // `#x` is not a comment.
            b'#' if matches!(next, Some(b' ' | b'!')) => (TokenKind::Comment, self.line_end()),
            b'\\' if next == Some(b'G') => (TokenKind::VerticalDelimiter, at + 2),
            b'$' => self.dollar(),
            b'x' | b'X' if next == Some(b'\'') => self.byte_string(|b| b.is_ascii_hexdigit()),
            b'b' | b'B' if next == Some(b'\'') => self.byte_string(|b| matches!(b, b'0' | b'1')),
            _ if is_word(first) => (TokenKind::BareWord, self.word_end(at)),
            _ => self.operator_or_unicode(),
        }
    }

    fn operator_or_unicode(&self) -> (TokenKind, usize) {
        let rest = &self.text[self.at..];
        if let Some(operator) = OPERATORS.iter().find(|o| rest.starts_with(**o)) {
            return (TokenKind::Operator, self.at + operator.len());
        }
        let first = rest.chars().next().unwrap_or_default();
        let after = self.at + first.len_utf8();
        let until = |close: char, kind, error| match self.text[after..].find(close) {
            Some(n) => (kind, after + n + close.len_utf8()),
            None => (TokenKind::Error(error), self.text.len()),
        };
        match first {
            '\u{2018}' => until('\u{2019}', TokenKind::String, LexError::UnclosedString),
            '\u{201c}' => until('\u{201d}', TokenKind::QuotedName, LexError::UnclosedName),
            c if is_unicode_space(c) => {
                let more =
                    rest.trim_start_matches(|c: char| is_unicode_space(c) || (c.is_ascii() && is_space(c as u8)));
                (TokenKind::Whitespace, self.text.len() - more.len())
            }
            _ => (TokenKind::Error(LexError::UnexpectedCharacter), after),
        }
    }
}

impl Iterator for Lexer<'_> {
    type Item = Token;

    fn next(&mut self) -> Option<Token> {
        let start = self.at;
        let (kind, end) = self.token(self.byte(start)?);
        let token = Token { kind, start, end };
        self.at = end;
        if token.is_significant() {
            self.previous = Some(token);
        }
        Some(token)
    }
}
