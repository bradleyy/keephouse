//! Tokens by number, for those who read a part of a statement that [`crate::Description`] leaves out.

use std::ops::Range;

use crate::lexer::{Lexer, Token, TokenKind};
use crate::name::unquote;

/// The tokens of a text, without whitespace and comments. A number past the end is no error: there is
/// just nothing there.
#[derive(Debug, Clone)]
pub struct Tokens<'a> {
    text: &'a str,
    tokens: Vec<Token>,
}

impl<'a> Tokens<'a> {
    #[must_use]
    pub fn of(text: &'a str) -> Self {
        Self { text, tokens: Lexer::new(text).filter(Token::is_significant).collect() }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.tokens.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }

    #[must_use]
    pub fn kind(&self, at: usize) -> Option<TokenKind> {
        self.tokens.get(at).map(|t| t.kind)
    }

    /// The token as it is written, or nothing past the end.
    #[must_use]
    pub fn text(&self, at: usize) -> &'a str {
        self.tokens.get(at).map_or("", |t| &self.text[t.start..t.end])
    }

    /// These keywords or signs, with one space between them, stand here. Case does not matter, and a
    /// quoted name is no keyword.
    #[must_use]
    pub fn at(&self, at: usize, phrase: &str) -> bool {
        phrase.split(' ').enumerate().all(|(n, word)| self.text(at + n).eq_ignore_ascii_case(word))
    }

    /// The first token after this one, or after the whole group if this one opens brackets.
    #[must_use]
    pub fn after(&self, at: usize) -> usize {
        let mut depth = 0_usize;
        for (n, token) in self.tokens.iter().enumerate().skip(at) {
            match token.kind {
                TokenKind::Open => depth += 1,
                TokenKind::Close => depth = depth.saturating_sub(1),
                _ => {}
            }
            if depth == 0 {
                return n + 1;
            }
        }
        self.len()
    }

    /// The first place from `at` on that fits and is in no further brackets, or the end.
    pub fn find(&self, mut at: usize, fits: impl Fn(usize) -> bool) -> usize {
        while at < self.len() && !fits(at) {
            at = self.after(at);
        }
        at.min(self.len())
    }

    /// The parts of `part` between commas outside brackets.
    #[must_use]
    pub fn list(&self, part: Range<usize>) -> Vec<Range<usize>> {
        let mut parts = Vec::new();
        let mut start = part.start;
        while start < part.end {
            let end = self.find(start, |n| n >= part.end || self.kind(n) == Some(TokenKind::Comma));
            parts.push(start..end);
            start = end + 1;
        }
        parts
    }

    /// The bytes that these tokens cover, with what is between them.
    #[must_use]
    pub fn span(&self, part: Range<usize>) -> Range<usize> {
        let tokens = self.tokens.get(part.start..part.end.min(self.len())).unwrap_or_default();
        match (tokens.first(), tokens.last()) {
            (Some(first), Some(last)) => first.start..last.end,
            _ => self.text.len()..self.text.len(),
        }
    }

    /// The text of these tokens, with what is between them.
    #[must_use]
    pub fn slice(&self, part: Range<usize>) -> &'a str {
        &self.text[self.span(part)]
    }

    /// The name here, without its quotes. A keyword is a name too.
    #[must_use]
    pub fn name(&self, at: usize) -> Option<String> {
        match self.kind(at)? {
            TokenKind::BareWord => Some(self.text(at).to_owned()),
            TokenKind::QuotedName => unquote(self.text(at)),
            _ => None,
        }
    }

    /// The value of the string here. `None` as well if it is not text, such as `x'ff'`.
    #[must_use]
    pub fn string(&self, at: usize) -> Option<String> {
        self.kind(at).filter(|kind| matches!(kind, TokenKind::String | TokenKind::Heredoc))?;
        unquote(self.text(at))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_found_by_number() {
        let text = "f(a, (b, c)) /* x */ + `d``e`, 'it''s' -- end";
        let tokens = Tokens::of(text);
        assert_eq!(tokens.len(), 14);
        assert!(tokens.at(0, "F ( A") && !tokens.at(0, "f ( b"));
        assert_eq!((tokens.after(1), tokens.after(0), tokens.after(13), tokens.after(99)), (10, 1, 14, 14));
        assert_eq!(tokens.list(2..9), [2..3, 4..9]);
        assert_eq!(tokens.find(0, |n| tokens.text(n) == ","), 12);
        assert_eq!(&text[tokens.span(0..12)], "f(a, (b, c)) /* x */ + `d``e`");
        assert_eq!((tokens.slice(4..9), tokens.slice(4..4), tokens.slice(12..99)), ("(b, c)", "", ", 'it''s'"));
        assert_eq!((tokens.span(3..3), tokens.span(50..60)), (text.len()..text.len(), text.len()..text.len()));
        assert_eq!((tokens.name(11).as_deref(), tokens.name(13), tokens.name(99)), (Some("d`e"), None, None));
        assert_eq!((tokens.string(13).as_deref(), tokens.string(0)), (Some("it's"), None));
        assert_eq!((tokens.text(99), tokens.kind(99)), ("", None));
    }
}
