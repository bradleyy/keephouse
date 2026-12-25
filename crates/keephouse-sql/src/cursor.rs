//! Walks over the significant tokens of one statement.

use std::ops::Range;

use crate::lexer::{Token, TokenKind};
use crate::name::{Name, ObjectName, unquote};

#[derive(Clone, Copy)]
pub(crate) struct Cursor<'a> {
    text: &'a str,
    tokens: &'a [Token],
    at: usize,
}

/// Every method that reads something moves past it only when it is there.
impl<'a> Cursor<'a> {
    pub fn new(text: &'a str, tokens: &'a [Token]) -> Self {
        Self { text, tokens, at: 0 }
    }

    pub fn peek(&self) -> Option<Token> {
        self.tokens.get(self.at).copied()
    }

    pub fn previous(&self) -> Option<Token> {
        self.tokens.get(self.at.checked_sub(1)?).copied()
    }

    pub fn text(&self, token: Token) -> &'a str {
        &self.text[token.start..token.end]
    }

    pub fn bump(&mut self) {
        self.at += 1;
    }

    pub fn back(&mut self) {
        self.at = self.at.saturating_sub(1);
    }

    /// Without the `COMMENT 'x'` that ends some statements.
    pub fn without_comment(self) -> Self {
        let [.., before, last] = self.tokens else { return self };
        let is_comment = last.kind == TokenKind::String && self.text(*before).eq_ignore_ascii_case("COMMENT");
        self.until(self.tokens.len() - if is_comment { 2 } else { 0 })
    }

    /// Move past one token, or past a whole bracketed group.
    pub fn skip(&mut self) {
        let mut depth = 0_usize;
        while let Some(token) = self.peek() {
            self.bump();
            match token.kind {
                TokenKind::Open => depth += 1,
                TokenKind::Close => depth = depth.saturating_sub(1),
                _ => {}
            }
            if depth == 0 {
                return;
            }
        }
    }

    pub fn at_keywords(&self, phrase: &str) -> bool {
        let mut ahead = *self;
        ahead.keywords(phrase)
    }

    /// Keywords are never quoted, and their case does not matter.
    pub fn keywords(&mut self, phrase: &str) -> bool {
        let mut count = 0;
        for word in phrase.split(' ') {
            let matches = self
                .tokens
                .get(self.at + count)
                .is_some_and(|t| t.kind == TokenKind::BareWord && self.text[t.start..t.end].eq_ignore_ascii_case(word));
            if !matches {
                return false;
            }
            count += 1;
        }
        self.at += count;
        true
    }

    pub fn at_sign(&self, sign: &str) -> bool {
        self.peek().is_some_and(|t| self.text(t) == sign)
    }

    pub fn sign(&mut self, sign: &str) -> bool {
        let found = self.at_sign(sign);
        self.at += usize::from(found);
        found
    }

    /// The inside of the brackets at this position, as if there were nothing after it.
    pub fn group(&self) -> Self {
        let mut after = *self;
        after.skip();
        let is_closed = after.previous().is_some_and(|t| t.kind == TokenKind::Close);
        Self { at: self.at + 1, ..*self }.until(after.at - usize::from(is_closed && after.at > self.at + 1))
    }

    /// From here to where `end` is.
    pub fn up_to(&self, end: &Self) -> Self {
        self.until(end.at)
    }

    fn until(self, end: usize) -> Self {
        Self { tokens: &self.tokens[..end.min(self.tokens.len())], ..self }
    }

    /// The parts between commas outside brackets. A comma at the end adds none.
    pub fn list(&self) -> Vec<Self> {
        let mut parts = Vec::new();
        let mut cursor = *self;
        while cursor.peek().is_some() {
            let start = cursor;
            while cursor.peek().is_some_and(|t| t.kind != TokenKind::Comma) {
                cursor.skip();
            }
            parts.push(start.up_to(&cursor));
            cursor.bump();
        }
        parts
    }

    /// The bytes from `start` to the last token before this position.
    pub fn since(&self, start: &Self) -> Range<usize> {
        let first = start.peek().map_or(self.text.len(), |t| t.start);
        first..self.tokens[..self.at.min(self.tokens.len())].last().map_or(first, |t| t.end.max(first))
    }

    /// The bytes of everything that is left.
    pub fn rest(&self) -> Range<usize> {
        Self { at: self.tokens.len(), ..*self }.since(self)
    }

    pub fn slice(&self, bytes: Range<usize>) -> &'a str {
        &self.text[bytes]
    }

    /// Any of these words, or phrases, comes next.
    pub fn at_any(&self, phrases: &[&str]) -> bool {
        phrases.iter().any(|phrase| self.at_keywords(phrase))
    }

    /// `SELECT`, or anything else a query can start with. In `(from, to)`, `from.t` and `SETTINGS select = 'a'`
    /// it is a name.
    pub fn at_query(&self) -> bool {
        let mut start = *self;
        while start.sign("(") {}
        if start.at_from() {
            return true;
        }
        ["SELECT", "WITH"].iter().any(|word| start.keywords(word))
            && start.peek().is_none_or(|t| !matches!(t.kind, TokenKind::Comma | TokenKind::Close | TokenKind::Dot))
            && !["=", "=="].iter().any(|sign| start.at_sign(sign))
    }

    /// `FROM` with a table after it. A column called `from` has an operator, a comma or nothing there.
    pub fn at_from(&self) -> bool {
        const OPERATORS: [&str; 13] =
            ["AND", "BETWEEN", "DIV", "FROM", "GLOBAL", "ILIKE", "IN", "IS", "LIKE", "MOD", "NOT", "OR", "REGEXP"];
        let mut ahead = *self;
        if !ahead.keywords("FROM") {
            return false;
        }
        match ahead.peek().map(|t| t.kind) {
            Some(TokenKind::Open) => !ahead.at_sign("["),
            Some(TokenKind::QuotedName | TokenKind::String) => true,
            // `from AS x`, but also a table called `as`.
            Some(TokenKind::BareWord) if ahead.keywords("AS") => ahead.identifier().is_none(),
            Some(TokenKind::BareWord) => !ahead.at_any(&OPERATORS),
            _ => false,
        }
    }

    /// The end, or the clauses that may follow any statement.
    pub fn at_end_clauses(&self) -> bool {
        let mut ahead = *self;
        if ahead.keywords("SETTINGS") {
            return ahead.identifier().is_some() && ahead.sign("=");
        }
        if ahead.keywords("FORMAT") {
            // `format` may also be a column.
            return ahead.identifier().is_some() && (ahead.peek().is_none() || ahead.at_keywords("SETTINGS"));
        }
        ahead.peek().is_none() || ahead.keywords("INTO OUTFILE")
    }

    pub fn identifier(&mut self) -> Option<String> {
        let token = self.peek()?;
        let name = match token.kind {
            TokenKind::BareWord => self.text(token).to_owned(),
            TokenKind::QuotedName => unquote(self.text(token)).filter(|name| !name.is_empty())?,
            _ => return None,
        };
        self.bump();
        Some(name)
    }

    pub fn string(&mut self) -> Option<String> {
        let token = self.peek().filter(|t| matches!(t.kind, TokenKind::String | TokenKind::Heredoc))?;
        let value = unquote(self.text(token))?;
        self.bump();
        Some(value)
    }

    pub fn identifier_or_string(&mut self) -> Option<String> {
        self.identifier().or_else(|| self.string())
    }

    /// `{name:Type}`: the name, and the type as written.
    pub fn parameter(&mut self) -> Option<(&'a str, &'a str)> {
        let mut ahead = *self;
        if !ahead.sign("{") {
            return None;
        }
        let name = ahead.peek().filter(|t| t.kind == TokenKind::BareWord)?;
        ahead.bump();
        if !ahead.sign(":") {
            return None;
        }
        let start = ahead.peek().filter(|t| t.kind != TokenKind::Close)?.start;
        while !ahead.at_sign("}") {
            ahead.peek()?;
            ahead.skip();
        }
        let kind = &self.text[start..ahead.previous()?.end];
        ahead.bump();
        *self = ahead;
        Some((self.text(name), kind))
    }

    pub fn name(&mut self) -> Option<Name> {
        if let Some((name, _)) = self.parameter() {
            return Some(Name::Parameter(name.to_owned()));
        }
        self.identifier().map(Name::Plain)
    }

    /// `[database.]name`. Data lakes have dots in table names, so in `a.b.c` the table is `b.c`.
    pub fn object_name(&mut self) -> Option<ObjectName> {
        let first = self.name()?;
        if !self.sign(".") {
            return Some(ObjectName { database: None, name: first });
        }
        let mut name = self.name()?;
        while self.sign(".") {
            name = match (name, self.name()?) {
                (Name::Plain(a), Name::Plain(b)) => Name::Plain(format!("{a}.{b}")),
                _ => return None,
            };
        }
        Some(ObjectName { database: Some(first), name })
    }

    /// The name of a column, index or projection. The parts of a nested column are joined by dots.
    pub fn column_name(&mut self) -> Option<Name> {
        let mut name = self.name()?;
        while self.sign(".") {
            name = match (name, self.name()?) {
                (Name::Plain(a), Name::Plain(b)) => Name::Plain(format!("{a}.{b}")),
                _ => return None,
            };
        }
        Some(name)
    }
}
