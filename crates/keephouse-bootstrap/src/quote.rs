//! Getting values into XML and shell text unchanged.

use keephouse_core::{Error, Result};

/// Escape a value for the text of an XML element.
///
/// Values that ClickHouse would read back differently are refused: it trims spaces, expands `${...}`,
/// and XML cannot hold control characters.
pub(crate) fn xml(what: &str, value: &str) -> Result<String> {
    let bad = if value.is_empty() {
        "is empty"
    } else if value.trim() != value {
        "starts or ends with a space"
    } else if value.chars().any(|c| c.is_control() || matches!(c, '\u{fffe}' | '\u{ffff}')) {
        "contains a control character"
    } else if value.contains("${") {
        "contains `${`"
    } else {
        let mut escaped = String::with_capacity(value.len());
        for c in value.chars() {
            match c {
                '&' => escaped.push_str("&amp;"),
                '<' => escaped.push_str("&lt;"),
                '>' => escaped.push_str("&gt;"),
                '"' => escaped.push_str("&quot;"),
                '\'' => escaped.push_str("&#39;"),
                _ => escaped.push(c),
            }
        }
        return Ok(escaped);
    };
    Err(Error::Config(format!("the {what} {bad}")))
}

/// Quote a value for a shell assignment.
pub(crate) fn shell(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

/// Accept a value only if it is not empty and made of ASCII letters, digits and `also`.
pub(crate) fn plain<'a>(what: &str, value: &'a str, also: &str) -> Result<&'a str> {
    if !value.is_empty() && value.chars().all(|c| c.is_ascii_alphanumeric() || also.contains(c)) {
        return Ok(value);
    }
    let also = also.chars().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(" ");
    Err(Error::Config(format!("the {what} {value:?} may contain only letters, digits and {also}, and not be empty")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xml_values_cannot_leave_their_element() {
        assert_eq!(xml("shard", r#"</a>&"'é"#).unwrap(), "&lt;/a&gt;&amp;&quot;&#39;é");
        for bad in ["", " a", "a\t", "a\nb", "a\0", "${path}", "\u{ffff}"] {
            assert!(xml("shard", bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn shell_values_cannot_leave_their_quotes() {
        assert_eq!(shell("a'; rm -rf / #$(id)"), r"'a'\''; rm -rf / #$(id)'");
    }

    #[test]
    fn plain_values() {
        assert_eq!(plain("host", "ch-1.example", "-.").unwrap(), "ch-1.example");
        for bad in ["", "a b", "a;b", "ä", "a\n"] {
            assert!(plain("host", bad, "-.").is_err(), "{bad:?}");
        }
    }
}
