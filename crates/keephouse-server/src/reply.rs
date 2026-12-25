//! Reads what the server sent back: rows, or the error that took their place.

use std::borrow::Cow;

use keephouse_core::sql::Rows;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::Value;

use crate::transport::Failure;

const SYNTAX_ERROR: i32 = 62;

#[derive(Deserialize)]
struct Document {
    meta: Vec<Column>,
    data: Vec<Vec<Value>>,
    exception: Option<IgnoredAny>,
}

#[derive(Deserialize)]
struct Column {
    name: String,
}

/// The text without the stack trace that ClickHouse puts into some of its messages, and without what follows it.
pub(crate) fn without_stack_trace(text: &str) -> &str {
    match ["Stack trace (when copying", "Stack trace:"].iter().filter_map(|start| text.find(start)).min() {
        Some(at) => text[..at].trim_end_matches([' ', ',', '.']),
        None => text,
    }
}

/// Decode a `JSONCompact` document.
pub(crate) fn rows(body: &[u8]) -> Result<Rows, Failure> {
    match serde_json::from_str::<Document>(&quote_big_integers(&String::from_utf8_lossy(body))) {
        Ok(Document { meta, data, exception: None }) => {
            Ok(Rows { columns: meta.into_iter().map(|c| c.name).collect(), rows: data })
        }
        _ if body.trim_ascii().is_empty() => Err(Failure::Unclear {
            what: "the answer is empty".into(),
            said: "the settings profile of the user may have run_query_in_background = 1".into(),
        }),
        broken => Err(exception(body).unwrap_or_else(|| Failure::Unclear {
            what: format!("the answer is not complete ({} bytes)", body.len()),
            said: broken.err().map_or("it holds an error".into(), |e| e.to_string()),
        })),
    }
}

/// The server error in an HTTP body: all of it, or what follows the rows that were already sent.
///
/// It can also be a whole document with the error in it, next to the rows. A statement gets that when it sets
/// `http_write_exception_in_output_format`.
pub(crate) fn exception(body: &[u8]) -> Option<Failure> {
    let text = String::from_utf8_lossy(body);
    if !text.trim_start().starts_with('{') {
        return server_error(&text);
    }
    #[derive(Deserialize)]
    struct Failed {
        exception: String,
    }
    if let Ok(Failed { exception }) = serde_json::from_str(&text) {
        return server_error(&exception);
    }
    // A value may quote an error message too, so only text the JSON parser stops at counts.
    let stop = serde_json::from_str::<IgnoredAny>(&text).err()?;
    let line_start: usize = text.split_inclusive('\n').take(stop.line().saturating_sub(1)).map(str::len).sum();
    server_error(text.get(line_start + stop.column().saturating_sub(2)..)?)
}

/// Parse `Code: 60. DB::Exception: ...`, as the server and `clickhouse-client` write it.
pub(crate) fn server_error(text: &str) -> Option<Failure> {
    let (_, rest) = text.split_once("Code: ")?;
    let (code, rest) = rest.split_at(rest.find(|c: char| !c.is_ascii_digit())?);
    let code = code.parse().ok()?;
    // The client repeats the whole statement here, with any secret in it.
    let message = without_stack_trace(rest.split("\n(query: ").next()?);
    let message = message.rfind(" (version ").map_or(message, |at| &message[..at]);
    let message = without_origin(message.trim_start_matches(['.', ',', ' ']));
    let message = message.strip_prefix("Received from ").and_then(|m| m.split_once(". ")).map_or(message, |(_, m)| m);
    let message = without_origin(message).trim();
    let message = if code == SYNTAX_ERROR { without_statement(message) } else { message.into() };
    Some(Failure::Server { code, message: message.chars().take(2000).collect() })
}

/// A syntax error repeats the statement from the mistake on, with any password in it, and the
/// mistake may be the password itself. What stays is the place and what was wrong there.
fn without_statement(message: &str) -> String {
    const REASONS: [&str; 9] = [
        "Max query size exceeded",
        "Exclamation mark can only occur in !=",
        "Multi-statements are not allowed",
        "Unmatched parentheses",
        "Unrecognized token",
        "Single quoted string is not closed",
        "Double quoted string is not closed",
        "Back quoted string is not closed",
        "Multiline comment is not closed",
    ];
    const PLACE: &str = "failed at position ";
    let place = message.find(PLACE).unwrap_or(message.len());
    // `Cannot parse expression of type String here: 'hunter2' 5`, for a row after `VALUES`.
    if let Some((what, _)) = message[..place].split_once(" here: ") {
        return format!("{what} (SYNTAX_ERROR)");
    }
    let Some(rest) = message[place..].strip_prefix(PLACE) else { return message.into() };
    let number = |text: &str| -> String { text.chars().take_while(char::is_ascii_digit).collect() };
    let mut place = number(rest);
    if let Some((line, column)) = rest.split_once(" (line ").and_then(|(_, rest)| rest.split_once(", col ")) {
        place += &format!(" (line {}, column {})", number(line), number(column));
    }
    let reason = match REASONS.iter().find(|reason| message.contains(**reason)) {
        Some(reason) => format!("{reason}."),
        None => {
            let Some((_, expected)) = rest.rsplit_once("Expected one of: ") else {
                return format!("Syntax error: failed at position {place} (SYNTAX_ERROR)");
            };
            let expected = expected.trim_end_matches("(SYNTAX_ERROR)").trim_end_matches([' ', '.']);
            match expected.char_indices().nth(300) {
                Some((end, _)) => format!("Expected one of: {}...", &expected[..end]),
                None => format!("Expected one of: {expected}."),
            }
        }
    };
    format!("Syntax error: failed at position {place}. {reason} (SYNTAX_ERROR)")
}

fn without_origin(message: &str) -> &str {
    ["DB::Exception: ", "DB::NetException: ", "e.code() = 0, "]
        .iter()
        .find_map(|o| message.strip_prefix(o))
        .unwrap_or(message)
}

/// `serde_json` turns an integer beyond 64 bits into a float. As a string it keeps every digit.
fn quote_big_integers(json: &str) -> Cow<'_, str> {
    let bytes = json.as_bytes();
    let (mut out, mut copied, mut at) = (String::new(), 0, 0);
    let mut in_string = false;
    while at < bytes.len() {
        match bytes[at] {
            b'\\' if in_string => at += 2,
            b'"' => (in_string, at) = (!in_string, at + 1),
            b'-' | b'0'..=b'9' if !in_string => {
                let len =
                    bytes[at..].iter().take_while(|b| matches!(b, b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E'));
                let end = at + len.count();
                let number = &json[at..end];
                let integer = number.trim_start_matches('-').bytes().all(|b| b.is_ascii_digit());
                if integer && number.parse::<i64>().is_err() && number.parse::<u64>().is_err() {
                    out.push_str(&json[copied..at]);
                    out.extend(["\"", number, "\""]);
                    copied = end;
                }
                at = end;
            }
            _ => at += 1,
        }
    }
    if copied == 0 {
        return Cow::Borrowed(json);
    }
    out.push_str(&json[copied..]);
    Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(failure: Option<Failure>) -> (i32, String) {
        match failure {
            Some(Failure::Server { code, message }) => (code, message),
            other => panic!("expected a server error, got {other:?}"),
        }
    }

    #[test]
    fn numbers_keep_every_digit() {
        let body = br#"{"meta":[{"name":"a","type":"UInt64"}],"data":[[18446744073709551615, -9223372036854775808,
            170141183460469231731687303715884105727, -9223372036854775809, 1.5, 1e30, "99999999999999999999 \" 5", true]]}"#;
        let rows = rows(body).unwrap();
        assert_eq!(rows.columns, ["a"]);
        let expected = serde_json::json!([
            18_446_744_073_709_551_615_u64,
            -9_223_372_036_854_775_808_i64,
            "170141183460469231731687303715884105727",
            "-9223372036854775809",
            1.5,
            1e30,
            "99999999999999999999 \" 5",
            true
        ]);
        assert_eq!(Value::Array(rows.rows[0].clone()), expected);
    }

    #[test]
    fn a_cut_answer_is_never_a_short_result() {
        let whole = r#"{"meta":[{"name":"a","type":"UInt8"}],"data":[[1],[2]],"rows":2}"#;
        assert_eq!(rows(whole.as_bytes()).unwrap().rows.len(), 2);
        for end in 0..whole.len() {
            assert!(matches!(rows(&whole.as_bytes()[..end]), Err(Failure::Unclear { .. })), "{}", &whole[..end]);
        }
    }

    #[test]
    fn an_error_after_the_rows_is_the_error() {
        // As ClickHouse sends it. The rows quote another error, which must not be taken for this one.
        let rows_so_far =
            "{\n\t\"meta\": [{\"name\": \"a\"}],\n\t\"data\":\n\t[\n\t\t[\"Code: 1. DB::Exception: old\"]";
        let message = "Code: 395. DB::Exception: boom: Code: 7. x (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 26.12.5.12 (official build))";
        let tagged =
            format!("\r\n__exception__\r\nabcdefghijklmnop\r\n{message}\n99 abcdefghijklmnop\r\n__exception__\r\n");
        let inside = format!("{rows_so_far}\n\t],\n\t\"rows\": 1,\n\t\"exception\": \"{message}\"\n}}\n");
        for body in [format!("{rows_so_far}{message}\n"), format!("{rows_so_far}{tagged}"), inside] {
            let Err(failure) = rows(body.as_bytes()) else { panic!("{body}") };
            let expected = (395, "boom: Code: 7. x (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)".to_owned());
            assert_eq!(server(Some(failure)), expected);
        }
        let unreadable = br#"{"meta":[{"name":"a"}],"data":[[1]],"exception":"?"}"#;
        assert!(matches!(rows(unreadable), Err(Failure::Unclear { .. })));
    }

    #[test]
    fn a_syntax_error_does_not_repeat_the_statement() {
        // As ClickHouse sends them.
        for (said, expected) in [
            (
                "Syntax error: failed at position 40 ('WITHH') (line 2, col 12): WITHH x BY 'hunter2'. Expected one of: WITH, BY. (SYNTAX_ERROR)",
                "Syntax error: failed at position 40 (line 2, column 12). Expected one of: WITH, BY. (SYNTAX_ERROR)",
            ),
            (
                "Syntax error: failed at position 26 (FOO): FOO 'Expected one of: hunter2'. Maybe you meant: FOR. Expected one of: IN. (SYNTAX_ERROR)",
                "Syntax error: failed at position 26. Expected one of: IN. (SYNTAX_ERROR)",
            ),
            (
                "Syntax error: failed at position 50 (''hunter2'): 'hunter2. Single quoted string is not closed: ''hunter2'. (SYNTAX_ERROR)",
                "Syntax error: failed at position 50. Single quoted string is not closed. (SYNTAX_ERROR)",
            ),
            (
                "Single quoted string is not closed: Syntax error: failed at position 50 ('hunter2): 'hunter2. . (SYNTAX_ERROR)",
                "Syntax error: failed at position 50. Single quoted string is not closed. (SYNTAX_ERROR)",
            ),
            (
                "Max query size exceeded (can be increased with the `max_query_size` setting): Syntax error: failed at position 30 ('hunter2'): 'hunter2'. . (SYNTAX_ERROR)",
                "Syntax error: failed at position 30. Max query size exceeded. (SYNTAX_ERROR)",
            ),
            (
                "Something new: Syntax error: failed at position 30 ('hunter2'): 'hunter2'. . (SYNTAX_ERROR)",
                "Syntax error: failed at position 30 (SYNTAX_ERROR)",
            ),
            (
                "Cannot parse expression of type String here: 'hunter2' failed at position 5, 6): While executing ValuesBlockInputFormat. (SYNTAX_ERROR)",
                "Cannot parse expression of type String (SYNTAX_ERROR)",
            ),
        ] {
            assert_eq!(server(server_error(&format!("Code: 62. DB::Exception: {said}"))), (62, expected.to_owned()));
        }
        let said = format!("Syntax error: failed at position 1 (x): x. Expected one of: {}", "é, ".repeat(999));
        let expected =
            format!("Syntax error: failed at position 1. Expected one of: {}... (SYNTAX_ERROR)", "é, ".repeat(100));
        assert_eq!(server(server_error(&format!("Code: 62. DB::Exception: {said}"))), (62, expected));
    }

    #[test]
    fn the_client_and_the_server_word_an_error_alike() {
        let from_server =
            "Code: 60. DB::Exception: Unknown table 'a'. (UNKNOWN_TABLE) (version 26.3.84.3 (official build))\n";
        let from_client = "Received exception from server (version 26.3.84):\nCode: 60. DB::Exception: Received from \
             ch1.internal:9000. DB::Exception: Unknown table 'a'. (UNKNOWN_TABLE)\n(query: CREATE USER x IDENTIFIED BY 'hunter2')\n";
        let expected = (60, "Unknown table 'a'. (UNKNOWN_TABLE)".to_owned());
        assert_eq!(server(server_error(from_server)), expected);
        assert_eq!(server(server_error(from_client)), expected);
        assert!(server_error("sh: 1: clickhouse-client: not found").is_none());
    }

    #[test]
    fn a_stack_trace_is_not_part_of_an_error() {
        let traced = "Code: 695. DB::Exception: DNS error: no address of host ch2. (DNS_ERROR), Stack trace (when copying \
             this message, always include the lines below):\n\n0. DB::Exception::Exception() @ 0x14\n (version 26.3.84.3)";
        let expected = "DNS error: no address of host ch2. (DNS_ERROR)";
        assert_eq!(server(server_error(traced)), (695, expected.to_owned()));
        // As in `system.errors`, for an error of another server.
        assert_eq!(without_stack_trace("boom. Stack trace:\n\n0. DB::Exception::Exception() @ 0x14"), "boom");
        for whole in ["", "no address, sorry.", "Stack traces are off."] {
            assert_eq!(without_stack_trace(whole), whole);
        }
    }
}
