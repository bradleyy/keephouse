//! Names of objects, as the server sees them.

/// A name without its quotes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Name {
    Plain(String),
    /// The parameter in `{table:Identifier}`. The real name is only known when the statement runs.
    Parameter(String),
}

/// The name of a table, view, database, user or any other object.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObjectName {
    /// `None` when the statement does not say, and for objects that do not live in a database.
    pub database: Option<Name>,
    pub name: Name,
}

impl ObjectName {
    /// A name in a string, such as the `'db.name'` of a dictionary or a SYSTEM command.
    pub(crate) fn in_string(text: String) -> Self {
        match text.split_once('.') {
            Some((database, name)) if !name.contains('.') => {
                Self { database: Some(Name::Plain(database.to_owned())), name: Name::Plain(name.to_owned()) }
            }
            _ => Self { database: None, name: Name::Plain(text) },
        }
    }

    /// The name as `ENGINE = Alias` and `loop` take it: they cut it at the first dot, whatever the quotes say.
    pub(crate) fn cut_at_first_dot(self) -> Self {
        let text = match self {
            Self { database: Some(Name::Plain(database)), name: Name::Plain(name) } => format!("{database}.{name}"),
            Self { database: None, name: Name::Plain(name) } => name,
            _ => return self,
        };
        let (database, name) = text.split_once('.').map_or((None, text.as_str()), |(db, name)| (Some(db), name));
        Self { database: database.map(|db| Name::Plain(db.to_owned())), name: Name::Plain(name.to_owned()) }
    }
}

/// The value of a string or quoted name. `None` for `x'41'` and `b'01'`, and for bytes that are not
/// UTF-8.
pub(crate) fn unquote(text: &str) -> Option<String> {
    let first = text.chars().next()?;
    match first {
        '\u{2018}' | '\u{201c}' => {
            let mut inside = text.chars();
            inside.next();
            inside.next_back();
            Some(inside.as_str().to_owned())
        }
        '$' => {
            let tag = text.get(1..)?.find('$')? + 2;
            text.get(tag..text.len().checked_sub(tag)?).map(str::to_owned)
        }
        '\'' | '"' | '`' => unescape(text.get(1..text.len().checked_sub(1)?)?.as_bytes(), first as u8),
        _ => None,
    }
}

fn unescape(inside: &[u8], quote: u8) -> Option<String> {
    let mut out = Vec::with_capacity(inside.len());
    let mut bytes = inside.iter().copied();
    while let Some(b) = bytes.next() {
        if b == quote {
            // The lexer only lets a quote through when it is doubled.
            bytes.next();
        }
        if b != b'\\' {
            out.push(b);
            continue;
        }
        match bytes.next()? {
            b'a' => out.push(0x07),
            b'b' => out.push(0x08),
            b'e' => out.push(0x1b),
            b'f' => out.push(0x0c),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(0x0b),
            b'0' => out.push(0),
            b'N' => {}
            b'x' => {
                let digits = [bytes.next()?, bytes.next()?];
                out.extend(hex::decode(digits).ok()?);
            }
            c @ (b'\\' | b'\'' | b'"' | b'`' | b'/' | b'=') => out.push(c),
            // ClickHouse keeps the backslash of an escape it does not know, as in 'a\d'.
            c => out.extend([b'\\', c]),
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_match_the_server() {
        // Each checked with `SELECT hex(...)` on ClickHouse 26.12.
        for (text, value) in [
            ("'it''s'", "it's"),
            (r"'it\'s'", "it's"),
            ("`a``b`", "a`b"),
            (r"`a\`b`", "a`b"),
            ("\"a\"\"b\"", "a\"b"),
            ("'a\"\"b'", "a\"\"b"),
            (r"'a\nb\x41\\'", "a\nbA\\"),
            (r"'a\Nb'", "ab"),
            (r"'\d+\.'", r"\d+\."),
            ("$$it's$$", "it's"),
            ("$t$a$$b$t$", "a$$b"),
            ("\u{2018}it's\u{2019}", "it's"),
            ("\u{201c}a b\u{201d}", "a b"),
            ("''", ""),
        ] {
            assert_eq!(unquote(text).as_deref(), Some(value), "{text}");
        }
        for text in [r"'\xff'", r"'\xzz'", "x'41'", "b'01'"] {
            assert_eq!(unquote(text), None, "{text}");
        }
    }
}
