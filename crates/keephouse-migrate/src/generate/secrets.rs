//! Keys in expressions. The server takes them and never shows them again: in all of its texts
//! `HMAC('sha256', email, 'key')` is `HMAC('sha256', email, '[HIDDEN]')`, and `encrypt` loses every argument
//! after the first. A migration with such a text would store wrong hashes without a word.
//!
//! So a table gets each of these calls with a twin beside it, which has the same arguments and is no
//! secret: random numbers stand for the keys. What the server says about the twin is turned back into
//! the call. Nothing renames a column in the query of a view, so there the hidden calls are taken from the
//! text that the view was made of.

use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use keephouse_core::sql::literal;
use keephouse_sql::{TokenKind, Tokens};

use super::text::edited;

/// Stands for a secret in every text of the server.
const HIDDEN: &str = "[HIDDEN]";
/// The first argument of a twin begins with it.
const TWIN: &str = "twin of ";

/// Functions with a key, as the server spells them. A test asks each version whether there are more.
pub(super) const KEYED: [&str; 13] = [
    "HMAC",
    "aes_decrypt_mysql",
    "aes_encrypt_mysql",
    "decrypt",
    "encrypt",
    "ipcryptDecrypt",
    "ipcryptEncrypt",
    "ipcryptPrefixDecrypt",
    "ipcryptPrefixEncrypt",
    "sipHash128Keyed",
    "sipHash128ReferenceKeyed",
    "sipHash64Keyed",
    "tryDecrypt",
];

/// The keys that went to the throwaway databases, each with a number of its own.
pub(super) struct Secrets {
    first: u64,
    known: Mutex<Vec<String>>,
}

/// The server hides a part of this text.
pub(super) fn hides(text: &str) -> bool {
    text.contains(HIDDEN) && {
        let words = Tokens::of(text);
        (0..words.len()).any(|at| words.kind(at) == Some(TokenKind::String) && words.text(at).contains(HIDDEN))
    }
}

/// Put back what the server hides in a query, from the text that it was given. `None` if that cannot be
/// told for sure.
pub(super) fn restored(shown: &str, given: &str) -> Option<String> {
    let (shown_words, given_words) = (Tokens::of(shown), Tokens::of(given));
    let is_call =
        |words: &Tokens<'_>, at: usize| words.kind(at) == Some(TokenKind::BareWord) && words.text(at + 1) == "(";
    // The innermost call around each hidden part.
    let mut open = Vec::new();
    let mut names = Vec::new();
    for at in 0..shown_words.len() {
        match shown_words.kind(at)? {
            TokenKind::Open => open.push(at.checked_sub(1).filter(|before| is_call(&shown_words, *before))),
            TokenKind::Close => drop(open.pop()),
            TokenKind::String if shown_words.text(at).contains(HIDDEN) => {
                names.push(shown_words.text(open.iter().rev().find_map(|call| *call)?).to_ascii_lowercase());
            }
            _ => {}
        }
    }
    // All calls of these functions, but not those inside another one.
    let calls = |words: &Tokens<'_>| {
        let mut found: Vec<(String, Range<usize>)> = Vec::new();
        let mut at = 0;
        while at < words.len() {
            let name = words.text(at).to_ascii_lowercase();
            if is_call(words, at) && names.contains(&name) {
                let end = words.after(at + 1);
                found.push((name, at + 1..end));
                at = end;
            } else {
                at += 1;
            }
        }
        found
    };
    let (there, here) = (calls(&shown_words), calls(&given_words));
    if there.len() != here.len() || there.iter().zip(&here).any(|((a, _), (b, _))| a != b) {
        return None;
    }
    let mut edits = Vec::new();
    for ((_, arguments), (_, original)) in there.into_iter().zip(here) {
        if !hides(shown_words.slice(arguments.clone())) {
            continue;
        }
        // The server says of which database a table is, but not where it hides it.
        if original.clone().any(|at| given_words.at(at, "SELECT")) {
            return None;
        }
        edits.push((shown_words.span(arguments), given_words.slice(original).to_owned()));
    }
    Some(edited(shown, edits))
}

impl Secrets {
    pub fn new() -> Self {
        // 20 digits each: a number, but also text that `unhex` and `base64Decode` take.
        let (random, _) = uuid::Uuid::new_v4().as_u64_pair();
        Self { first: 10_000_000_000_000_000_000 + random % 8_000_000_000_000_000_000, known: Mutex::default() }
    }

    /// The statement with a twin for each call that has a key.
    pub fn veil(&self, text: &str) -> String {
        let words = Tokens::of(text);
        let mut edits = Vec::new();
        let mut at = 0;
        while at < words.len() {
            let Some(name) = keyed(&words, at) else {
                at += 1;
                continue;
            };
            let call = at..words.after(at + 1);
            at = call.end;
            let twin = self.twin(&words, name, call.start, false);
            edits.push((words.span(call.clone()), format!("tupleElement(({}, {twin}), 1)", words.slice(call))));
        }
        edited(text, edits)
    }

    /// The text without twins. The keys come back only if it is not for people.
    pub fn unveil(&self, text: &str, with_keys: bool) -> String {
        let words = Tokens::of(text);
        let mut edits = Vec::new();
        let mut at = 0;
        while at < words.len() {
            let end = words.after(at + 1);
            let pair =
                if words.at(at, "tupleElement ( (") { words.list(at + 3..words.after(at + 2) - 1) } else { vec![] };
            match pair.as_slice() {
                [_, twin] if is_twin(&words, twin.start) => {
                    edits.push((words.span(at..end), self.original(&words, twin.clone(), with_keys)));
                    at = end;
                }
                _ => at += 1,
            }
        }
        edited(text, edits)
    }

    /// `concat('twin of HMAC', 'sha256', email, '12345')`
    fn twin(&self, words: &Tokens<'_>, name: &str, at: usize, all: bool) -> String {
        let mut text = format!("concat({}", literal(&format!("{TWIN}{name}")));
        for (i, argument) in words.list(at + 2..words.after(at + 1) - 1).into_iter().enumerate() {
            // Behind the name of the method is what gets a hash, then the key and more like it.
            let is_key = if name.starts_with("sipHash") { i == 0 } else { i > 1 || i == 1 && argument.len() == 1 };
            text.push_str(", ");
            text.push_str(&self.without_keys(words, argument, all || is_key));
        }
        text + ")"
    }

    fn without_keys(&self, words: &Tokens<'_>, part: Range<usize>, all: bool) -> String {
        let mut edits = Vec::new();
        let mut at = part.start;
        while at < part.end {
            let mut end = at + 1;
            if let Some(name) = keyed(words, at) {
                end = words.after(at + 1);
                edits.push((words.span(at..end), self.twin(words, name, at, all)));
            } else if all && matches!(words.kind(at), Some(TokenKind::String | TokenKind::Heredoc)) {
                edits.push((words.span(at..end), literal(&self.number(words.text(at)))));
            } else if all && words.kind(at) == Some(TokenKind::Number) {
                edits.push((words.span(at..end), self.number(words.text(at))));
            }
            at = end;
        }
        within(words, part, edits)
    }

    /// The same number each time, so that equal expressions stay equal.
    fn number(&self, key: &str) -> String {
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let at = known.iter().position(|k| k == key).unwrap_or_else(|| {
            known.push(key.to_owned());
            known.len() - 1
        });
        (self.first + at as u64).to_string()
    }

    fn original(&self, words: &Tokens<'_>, twin: Range<usize>, with_keys: bool) -> String {
        let known = self.known.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let mut edits = Vec::new();
        for at in twin.clone() {
            if is_twin(words, at) {
                let name = words.string(at + 2).unwrap_or_default();
                // Up to the first real argument, which may be missing.
                let next = if words.text(at + 3) == "," { at + 4 } else { at + 3 };
                let head = words.span(at..next).start..words.span(next..next + 1).start;
                edits.push((head, format!("{}(", name.trim_start_matches(TWIN))));
            }
            let number = words.string(at).unwrap_or_else(|| words.text(at).to_owned());
            let key =
                number.parse::<u64>().ok().and_then(|n| known.get(usize::try_from(n.checked_sub(self.first)?).ok()?));
            if let Some(key) = key {
                edits.push((words.span(at..at + 1), if with_keys { key.clone() } else { literal(HIDDEN) }));
            }
        }
        within(words, twin, edits)
    }
}

/// The part of the text with these edits.
fn within(words: &Tokens<'_>, part: Range<usize>, edits: Vec<(Range<usize>, String)>) -> String {
    let start = words.span(part.clone()).start;
    let edits = edits.into_iter().map(|(span, new)| (span.start - start..span.end - start, new));
    edited(words.slice(part), edits.collect())
}

fn is_twin(words: &Tokens<'_>, at: usize) -> bool {
    words.at(at, "concat (") && words.string(at + 2).is_some_and(|name| name.starts_with(TWIN))
}

/// A call of a function with a key begins here.
fn keyed(words: &Tokens<'_>, at: usize) -> Option<&'static str> {
    // A table, an index or a projection may have such a name.
    let is_name = at > 0 && [".", "TABLE", "INDEX", "PROJECTION", "EXISTS"].iter().any(|word| words.at(at - 1, word));
    let is_call = words.kind(at) == Some(TokenKind::BareWord) && words.text(at + 1) == "(" && !is_name;
    KEYED.into_iter().find(|name| is_call && words.at(at, name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_leaves_a_twin_and_comes_back() {
        let secrets = Secrets::new();
        for (text, shown) in [
            ("`a` String MATERIALIZED hex(HMAC('sha256', email, 'KEY'))", {
                "`a` String MATERIALIZED hex(HMAC('sha256', email, '[HIDDEN]'))"
            }),
            ("encrypt('aes', CAST(id, 'String'), unhex('KEY'), 'KEY2')", {
                "encrypt('aes', CAST(id, 'String'), unhex('[HIDDEN]'), '[HIDDEN]')"
            }),
            ("sipHash64Keyed((123456, 78), a, 'x') % 4", "sipHash64Keyed(('[HIDDEN]', '[HIDDEN]'), a, 'x') % 4"),
            ("encrypt('aes', HMAC('sha256', a, 'KEY'), 'KEY')", {
                "encrypt('aes', HMAC('sha256', a, '[HIDDEN]'), '[HIDDEN]')"
            }),
            ("encrypt('aes', 'KEY', b)", "encrypt('aes', '[HIDDEN]', b)"),
            ("decrypt()", "decrypt()"),
        ] {
            let veiled = secrets.veil(text);
            assert_ne!(veiled, text);
            // As the server would show the call itself.
            let masked = veiled.replace("KEY", HIDDEN);
            assert_eq!(secrets.unveil(&masked, true), text);
            assert_eq!(secrets.unveil(&masked, false), shown);
        }
        // Equal calls stay equal, because the server compares the expressions of a key.
        assert_eq!(secrets.veil("HMAC('a', b, 'KEY')"), secrets.veil("HMAC('a', b, 'KEY')"));
        assert_ne!(secrets.veil("HMAC('a', b, 'KEY')"), secrets.veil("HMAC('a', b, 'KEY2')"));
        // Names are no calls, and other functions keep what they say.
        for text in [
            "CREATE TABLE db.encrypt (`hmac` String, INDEX decrypt (a) TYPE minmax) ENGINE = Null",
            "tupleElement((a, concat('x', 'y')), 1)",
            "lower('KEY')",
        ] {
            assert_eq!(secrets.veil(text), text);
            assert_eq!(secrets.unveil(text, true), text);
        }
    }

    #[test]
    fn hidden_calls_of_a_view_come_from_its_own_text() {
        for (shown, given, expected) in [
            ("SELECT hex(HMAC('sha256', a, '[HIDDEN]')) FROM d.t", "SELECT hex(hmac('sha256',a,'KEY')) FROM t", {
                Some("SELECT hex(HMAC('sha256',a,'KEY')) FROM d.t")
            }),
            (
                "SELECT encrypt('m', '[HIDDEN]'), HMAC('x', b, k) FROM remote('h', d.t, 'u', '[HIDDEN]') WHERE (a = 1)",
                "SELECT encrypt('m', HMAC('x', a, 'K1'), 'K2'), HMAC('x', b, k) FROM remote('h', d.t, 'u', 'K3') WHERE a=1",
                Some(
                    "SELECT encrypt('m', HMAC('x', a, 'K1'), 'K2'), HMAC('x', b, k) FROM remote('h', d.t, 'u', 'K3') WHERE (a = 1)",
                ),
            ),
            ("SELECT * FROM url('http://[HIDDEN]@h/', CSV)", "SELECT * FROM url('http://u:p@h/', CSV)", {
                Some("SELECT * FROM url('http://u:p@h/', CSV)")
            }),
            ("SELECT a FROM t", "select a from t", Some("SELECT a FROM t")),
            // A function of the user, which the server has replaced by what it does.
            ("SELECT HMAC('sha256', a, '[HIDDEN]')", "SELECT signed(a)", None),
            ("SELECT encrypt('m', '[HIDDEN]')", "SELECT encrypt('m', (SELECT a FROM t), 'K')", None),
            ("SELECT '[HIDDEN]'", "SELECT 'x'", None),
        ] {
            assert_eq!(restored(shown, given).as_deref(), expected, "{shown}");
        }
        assert!(hides("f(1, '[HIDDEN]')") && !hides("a AS `[HIDDEN]`"));
    }
}
