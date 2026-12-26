//! Text from a server, made fit to be shown. People paste what kh prints into tickets, and what a server says may repeat
//! a row, a statement or a password.
//!
//! - [`brief`] is for an error, or any other prose that a server wrote.
//! - [`statement`] is for SQL.
//! - [`one_line`] is for a name.

use std::fmt::Display;

/// In characters.
const LONGEST: usize = 300;

/// What an error says, on one line. `?` takes the place of what is in quotes, because it may be a value. Names in
/// backticks stay, and those that the text calls a setting or a table. Where ClickHouse starts to quote a statement or a
/// row, the text stops. After that come only the name and the code of the error, which stand at its end.
///
/// Words of kh itself may be part of the text. They put names into backticks, so nothing of them is lost.
pub fn brief(error: impl Display) -> String {
    let text = error.to_string();
    let text = &text[..find(&text, "stack trace").unwrap_or(text.len())];
    let end = quotation(text).unwrap_or(text.len());
    let (words, whole) = without_quoted(&text[..end]);
    let words = one_line(words);
    let words = words.trim_end_matches([',', ' ', ':', '(']);
    if words.is_empty() && end < text.len() {
        return format!("an error whose text quotes a statement{}", name_and_code(text));
    }
    if whole && end == text.len() && !words.ends_with("...") {
        return words.into();
    }
    format!("{words}{}", name_and_code(text))
}

/// A statement on one line, with `?` for each value in it. The end of a value may have been cut off.
#[must_use]
pub fn statement(text: &str) -> String {
    one_line(without_values(text))
}

/// The whole statement with `?` for each value in it.
#[must_use]
pub fn without_values(text: &str) -> String {
    let mut shown = String::new();
    // For each open bracket, whether the numbers in it belong to a type.
    let mut brackets = Vec::new();
    let mut rest = text;
    while let Some(first) = rest.chars().next() {
        let is_name = |c: char| c.is_alphanumeric() || c == '_';
        let len = match first {
            '\'' => closing(rest, first),
            // Names, which may hold a quote themselves.
            '`' | '"' => {
                let len = closing(rest, first);
                shown += &rest[..len];
                rest = &rest[len..];
                continue;
            }
            '$' if let Some(len) = heredoc(rest) => len,
            '0'..='9' if !brackets.last().is_some_and(|is_type| *is_type) => {
                rest.find(|c| !is_name(c) && c != '.').unwrap_or(rest.len())
            }
            first => {
                // As one piece, so that the numbers in it stay: `t1`, `UInt64`, `$1`.
                let len = if is_name(first) || first == '$' {
                    let len = first.len_utf8();
                    len + rest[len..].find(|c| !is_name(c)).unwrap_or(rest.len() - len)
                } else {
                    first.len_utf8()
                };
                match first {
                    '(' => brackets.push(ends_with_sized_type(&shown)),
                    ')' => drop(brackets.pop()),
                    _ => {}
                }
                shown += &rest[..len];
                rest = &rest[len..];
                continue;
            }
        };
        shown.push('?');
        rest = &rest[len..];
    }
    shown
}

/// A name that a person chose, such as that of a backup: on one line, not too long, and without passwords.
pub fn one_line(text: impl Display) -> String {
    let text = text.to_string();
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    // First, because a password may look like a login too.
    let line = without_password(&line);
    let line = line.split(' ').map(without_login).collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(LONGEST) {
        Some((end, _)) => format!("{}...", &line[..end]),
        None => line,
    }
}

/// Where `words`, in small letters, begin. Not as the end of another word: `within scope`.
fn find(text: &str, words: &str) -> Option<usize> {
    let small = text.to_ascii_lowercase();
    let mut places = small.match_indices(words).map(|(at, _)| at);
    places.find(|at| !small[..*at].ends_with(char::is_alphanumeric))
}

/// Where ClickHouse starts to quote a statement or a row.
fn quotation(text: &str) -> Option<usize> {
    const STARTS: [&str; 8] = [
        "in scope ",
        "in query: ",
        "in query ",
        "while processing ",
        "while executing",
        "before: ",
        "here: ",
        "error: text",
    ];
    let digits = |from: usize| from + text[from..].bytes().take_while(u8::is_ascii_digit).count();
    let syntax = "failed at position ";
    let after_position = find(text, syntax).map(|at| digits(at + syntax.len()));
    let row = "row ";
    let rows = text.to_ascii_lowercase();
    let mut rows = rows.match_indices(row).map(|(at, _)| at);
    // `Row 1:`, and not `(at row 1)`.
    let row = rows.find(|at| {
        let number = at + row.len();
        digits(number) > number && text[digits(number)..].starts_with(':')
    });
    STARTS.iter().filter_map(|start| find(text, start)).chain(after_position).chain(row).min()
}

/// The text with `?` for everything in quotes, and whether each quote had an end.
fn without_quoted(text: &str) -> (String, bool) {
    let mut shown = String::new();
    let mut rest = text;
    while let Some(at) = rest.find(['\'', '"', '`']) {
        let (before, quoted) = rest.split_at(at);
        shown += before;
        let quote = quoted.chars().next().unwrap_or_default();
        let inside = &quoted[1..];
        let kept = match quote {
            '`' => Some(inside.find('`').map_or(1, |end| end + 2)),
            '\'' if before.ends_with(char::is_alphanumeric) && is_apostrophe(inside) => Some(1),
            _ => None,
        };
        if let Some(len) = kept {
            shown += &quoted[..len];
            rest = &quoted[len..];
            continue;
        }
        // ClickHouse does not escape every value, so a quote within a word does not end it.
        let mut ends = inside.match_indices(quote).map(|(at, _)| at);
        let is_end =
            |at: &usize| !inside[..*at].ends_with('\\') && !inside[at + 1..].starts_with(char::is_alphanumeric);
        let Some(end) = ends.find(is_end) else { return (shown + "?", false) };
        let (value, after) = (&inside[..end], &inside[end + 1..]);
        shown += if names_setting_or_table(before, value, after) { value } else { "?" };
        rest = after;
    }
    (shown + rest, true)
}

/// ClickHouse puts some names in quotes too, and says what they are: `Cannot modify 'readonly' setting`.
fn names_setting_or_table(before: &str, name: &str, after: &str) -> bool {
    let before = before.to_ascii_lowercase();
    let is_said = ["setting ", "table ", "table expression identifier "].iter().any(|word| before.ends_with(word));
    (is_said || after.starts_with(" setting")) && name.chars().all(|c| c.is_ascii_alphanumeric() || "_.".contains(c))
}

/// Whether `'` with this behind it belongs to a word, as in `doesn't` or `Keeper's`.
fn is_apostrophe(after: &str) -> bool {
    let end = after.find(|c: char| !c.is_alphanumeric()).unwrap_or(after.len());
    !after[end..].starts_with('\'') && ["s", "t", "re", "ll", "ve", "d", "m"].contains(&&after[..end])
}

/// ` (UNKNOWN_TABLE) [code 60, query kh-1]`, as far as the end of an error has them.
fn name_and_code(text: &str) -> String {
    let is_code = |c: char| c.is_ascii_alphanumeric() || ", -_".contains(c);
    let code = text.rfind(" [code ").map(|at| &text[at..]);
    let code = code.filter(|code| code.strip_suffix(']').is_some_and(|code| code[2..].chars().all(is_code)));
    let is_name = |c: char| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_';
    let mut names = text.rmatch_indices(" (").filter_map(|(at, _)| {
        let (name, after) = text[at + 2..].split_once(')')?;
        // Capitals alone could be a value.
        let is_last =
            after.is_empty() || [" (version ", " [code ", ".", ","].iter().any(|next| after.starts_with(next));
        (is_last && name.contains('_') && name.chars().all(is_name)).then(|| format!(" ({name})"))
    });
    names.next().unwrap_or_default() + code.unwrap_or_default()
}

/// Whether what comes in brackets now is the size of a type, as in `Decimal(9, 2)`.
fn ends_with_sized_type(text: &str) -> bool {
    let start = text.rfind(|c: char| !c.is_alphanumeric()).map_or(0, |at| at + 1);
    let word = text.get(start..).unwrap_or_default();
    word.starts_with("Decimal") || ["FixedString", "DateTime64", "Time64", "QBit"].contains(&word)
}

/// Where the quoted text ends that begins here. `\'` and `''` do not end it.
fn closing(text: &str, quote: char) -> usize {
    let mut chars = text.char_indices().skip(1).peekable();
    while let Some((at, c)) = chars.next() {
        if c == '\\' || (c == quote && chars.peek().is_some_and(|(_, next)| *next == quote)) {
            chars.next();
        } else if c == quote {
            return at + c.len_utf8();
        }
    }
    text.len()
}

/// Where `$name$...$name$` ends that begins here, if it is one.
fn heredoc(text: &str) -> Option<usize> {
    let tag = 2 + text[1..].find(|c: char| !c.is_alphanumeric() && c != '_')?;
    let mark = text.get(..tag).filter(|mark| mark.ends_with('$'))?;
    Some(text[tag..].find(mark).map_or(text.len(), |at| tag + at + tag))
}

/// `http://user:password@host/path?token=1` keeps only `http://host/path?...`, and `user:password@host` only `host`.
fn without_login(word: &str) -> String {
    let mut shown = String::new();
    let mut rest = word;
    while let Some(scheme) = rest.find("://") {
        shown += &rest[..scheme + 3];
        rest = &rest[scheme + 3..];
        // More addresses may follow. A comma with an `@` before the next `://` is part of a password.
        let begins = |scheme| rest[..scheme].rfind(',').filter(|comma| !rest[*comma..scheme].contains('@'));
        let next = rest.match_indices("://").find_map(|(scheme, _)| begins(scheme));
        let (address, others) = rest.split_at(next.unwrap_or(rest.len()));
        // A password may hold any sign, also those that end the name of a host.
        let address = address.rfind('@').map_or(address, |at| &address[at + 1..]);
        shown += address.find(['?', '#']).map_or(address, |query| &address[..query]);
        if address.contains(['?', '#']) {
            shown += "?...";
        }
        rest = others;
    }
    let host = rest.rfind('@').filter(|at| rest[..*at].contains(':')).map_or(rest, |at| &rest[at + 1..]);
    shown + host
}

/// `password=hunter2` becomes `password=?`.
fn without_password(line: &str) -> String {
    const PASSWORD: &str = "password";
    let small = line.to_ascii_lowercase();
    let mut shown = String::new();
    let mut from = 0;
    while let Some(at) = small[from..].find(PASSWORD) {
        let name = from + at + PASSWORD.len();
        let value = small[name..].trim_start().strip_prefix('=').map(str::trim_start);
        let Some(value) = value.filter(|value| !value.starts_with('{')) else {
            shown += &line[from..name];
            from = name;
            continue;
        };
        let start = line.len() - value.len();
        shown += &line[from..start];
        shown.push('?');
        from = start
            + match value.chars().next() {
                Some(quote @ ('\'' | '"')) => closing(value, quote),
                // It may hold any of these signs. At its end they belong to the text around it.
                _ => value.split(' ').next().unwrap_or(value).trim_end_matches([',', ';', '&', ')']).len(),
            };
    }
    shown + &line[from..]
}

/// `a, b and 3 more`.
#[must_use]
pub fn few(names: &[String]) -> String {
    const SHOWN: usize = 5;
    let more = names.len().saturating_sub(SHOWN);
    let shown = names.iter().take(SHOWN).cloned().collect::<Vec<_>>().join(", ");
    if more == 0 { shown } else { format!("{shown} and {more} more") }
}

/// `84.2 MB`.
#[must_use]
pub fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "kB", "MB", "GB", "TB"];
    let mut unit = 0;
    let (mut whole, mut tenth) = (bytes, 0);
    while whole >= 1000 && unit + 1 < UNITS.len() {
        (whole, tenth) = (whole / 1000, whole % 1000 / 100);
        unit += 1;
    }
    if unit == 0 { format!("{whole} B") } else { format!("{whole}.{tenth} {}", UNITS[unit]) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_keeps_what_helps_and_loses_what_may_be_data() {
        for (error, said) in [
            (
                "Code: 86. Received error from remote server http://u:p@w@host/x?token=1#s status 404, Stack trace: 0. f",
                "Code: 86. Received error from remote server http://host/x?... status 404",
            ),
            ("Unknown identifier x: In scope SELECT encrypt('aes', x, 'key').", "Unknown identifier x"),
            ("Bad size: While processing encrypt('aes', x, 'key')", "Bad size"),
            ("No such table (in query: SELECT 'key')", "No such table"),
            (
                "Syntax error: failed at position 31 ('key') (line 1, col 31): 'key'",
                "Syntax error: failed at position 31",
            ),
            ("In scope SELECT 'key'", "an error whose text quotes a statement"),
            // As 26.8.74.6 words them.
            (
                "Code: 27. DB::Exception: Cannot parse input: expected '\\t' before: 'carol@example.com\\t4111111111111111\\n': \
                 (at row 1)\n: \nRow 1:\nColumn 0,   name: id,   type: UInt64, ERROR: text \"carol@exam\" is not like UInt64. \
                 (CANNOT_PARSE_INPUT_ASSERTION_FAILED) (version 26.8.74.6 (official build))",
                "Code: 27. DB::Exception: Cannot parse input: expected ? (CANNOT_PARSE_INPUT_ASSERTION_FAILED)",
            ),
            (
                "Cannot parse string 'alice@example.com' as UInt8: syntax error at begin of string: while executing \
                 'FUNCTION if(equals(id, 1_UInt8 :: 0), toUInt8(name))'. (CANNOT_PARSE_TEXT) [code 6, query kh-1f]",
                "Cannot parse string ? as UInt8: syntax error at begin of string (CANNOT_PARSE_TEXT) [code 6, query kh-1f]",
            ),
            (
                "Column a is not under aggregate function and not in GROUP BY keys. In query SELECT a WHERE b = 'k3y'. \
                 (NOT_AN_AGGREGATE) (version 26.8.74.6 (official build)), Stack trace (when copying): 0. f(A_B)",
                "Column a is not under aggregate function and not in GROUP BY keys. (NOT_AN_AGGREGATE)",
            ),
            (
                "Unknown element 'O'Neill' for enum. (UNKNOWN_ELEMENT_OF_ENUM)",
                "Unknown element ? for enum. (UNKNOWN_ELEMENT_OF_ENUM)",
            ),
            ("Unknown element 'cut off", "Unknown element ?"),
            (
                "Cannot modify 'max_threads' setting in readonly mode",
                "Cannot modify max_threads setting in readonly mode",
            ),
            (
                "Unknown table expression identifier 'app.t' in scope SELECT 1",
                "Unknown table expression identifier app.t",
            ),
            ("Bad value of setting 'log_comment': 'a@b.c'", "Bad value of setting log_comment: ?"),
            ("Bad setting 'a@b.c'", "Bad setting ?"),
            ("Bad 'cut off. (BAD_ARGUMENTS) [code 36, query kh-1]", "Bad ? (BAD_ARGUMENTS) [code 36, query kh-1]"),
            ("Cannot parse date here: 2024-13-01 secret. (CANNOT_PARSE_DATE)", "Cannot parse date (CANNOT_PARSE_DATE)"),
            ("Row 17: 4111111111111111", "an error whose text quotes a statement"),
            ("Bad {\"a\\\"b\": \"c\"} at row 3", "Bad {?: ?} at row 3"),
            // A name in capitals that no error has.
            ("Bad value before: x (HUNTER2)", "Bad value"),
        ] {
            assert_eq!(brief(error), said);
        }
    }

    #[test]
    fn an_error_without_data_stays_as_it_is() {
        for error in [
            "Unknown table `app`.`it's` in Keeper's list; it doesn't exist. (UNKNOWN_TABLE) [code 60, query kh-1]",
            "Cannot write to file: /var/lib/clickhouse/x, errno: 28, strerror: No space left on device. (CANNOT_WRITE)",
            "the ClickHouse user that kh uses may not see every table; run GRANT SHOW ON *.* TO that user",
            "Setting max_threads is within scope of the profile",
            "one backtick ` alone",
        ] {
            assert_eq!(brief(error), error);
        }
    }

    #[test]
    fn a_long_error_keeps_its_name() {
        let long = brief(format!("{}. (TOO_LONG) [code 1, query kh-1]", "ä".repeat(400)));
        assert_eq!(long, format!("{}... (TOO_LONG) [code 1, query kh-1]", "ä".repeat(300)));
        assert_eq!(one_line("ä".repeat(400)).chars().count(), 303);
    }

    #[test]
    fn statements_lose_their_values() {
        for (sql, shown) in [
            ("DELETE WHERE name = 'it\\'s' AND x IN ('a''b', 'c')", "DELETE WHERE name = ? AND x IN (?, ?)"),
            ("SELECT encrypt('aes', x, $k$ my ' key $k$), $1", "SELECT encrypt(?, x, ?), $1"),
            ("UPDATE a = 'the end is cut o", "UPDATE a = ?"),
            ("SELECT $$the end is cut o", "SELECT ?"),
            ("SELECT `it's 5`, \"a'b 5\", 'key'", "SELECT `it's 5`, \"a'b 5\", ?"),
            ("SELECT 'ends with \\\\', b, 'ä'", "SELECT ?, b, ?"),
            ("CREATE TABLE t\n  (a Int8)", "CREATE TABLE t (a Int8)"),
            ("DELETE WHERE ssn = 123456789 AND x IN (-1.5e3,0x1F, 7)", "DELETE WHERE ssn = ? AND x IN (-?,?, ?)"),
            ("SELECT t1.a_2, ä1 FROM db2.t1 LIMIT 5", "SELECT t1.a_2, ä1 FROM db2.t1 LIMIT ?"),
            (
                "(a Array(Decimal(9, 2)), b DateTime64(3, 'UTC'), c UInt64 DEFAULT f(4), d FixedString(16))",
                "(a Array(Decimal(9, 2)), b DateTime64(3, ?), c UInt64 DEFAULT f(?), d FixedString(16))",
            ),
            ("CREATE USER a SETTINGS password = hunter2, b", "CREATE USER a SETTINGS password = ?, b"),
        ] {
            assert_eq!(statement(sql), shown);
        }
    }

    #[test]
    fn passwords_go_from_addresses() {
        for (text, shown) in [
            ("http://h/x,http://u:hunter2@h2/", "http://h/x,http://h2/"),
            ("http://h/x?a=1,b=2,http://u:hunter2@h2/?c", "http://h/x?...,http://h2/?..."),
            ("see http://u:hun/ter2@h2/x now", "see http://h2/x now"),
            ("http://u:hun?ter2@h2/x", "http://h2/x"),
            ("http://u:hun,ter2@h2/x", "http://h2/x"),
            ("http://u:hun,ter2@h/,http://u:hun,ter2@h2/", "http://h/,http://h2/"),
            ("jump(http://u:hun,ter2@proxy/http://h2/)", "jump(http://proxy/http://h2/)"),
            ("jump(http://proxy/http://u:hunter2@h2/)", "jump(http://h2/)"),
            ("cannot reach admin:hunter2@db:9000, sorry", "cannot reach db:9000, sorry"),
            ("a:1,admin:hun@ter2@db", "db"),
            ("password=hunter2 user=a", "password=? user=a"),
            ("(Password = hunter2) passwords: 2, PASSWORD=a", "(Password = ?) passwords: 2, PASSWORD=?"),
            ("password=hunter;2secret, b", "password=?, b"),
            ("password='hunter;2 sec''ret' user=a", "password=? user=a"),
            ("password=hun:t@er2 password='hun:t@er 2'", "password=? password=?"),
            ("password = { env = \"A\" }", "password = { env = \"A\" }"),
            ("alice@example.com 10:30 S3('s3://b/k', 'x')", "alice@example.com 10:30 S3('s3://b/k', 'x')"),
        ] {
            assert_eq!(one_line(text), shown);
        }
    }

    #[test]
    fn sizes_are_short() {
        for (bytes, text) in
            [(0, "0 B"), (999, "999 B"), (1234, "1.2 kB"), (84_200_000, "84.2 MB"), (u64::MAX, "18446744.0 TB")]
        {
            assert_eq!(size(bytes), text);
        }
    }
}
