//! The comments that mean something: `-- requires:`, `-- idempotent`, `-- rebuild` and `-- down`.
//!
//! One that is written wrong is an error. If a missed `-- down` were ignored, the part that undoes the migration
//! would run with the rest. So no other comment may begin with the word `down`, whatever stands around it.

/// What a comment asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mark {
    Requires(Vec<String>),
    Idempotent,
    Rebuild,
    Down,
}

/// Reads one comment, with its `--` or other signs.
///
/// # Errors
/// When the comment looks like a mark and is not one. The text says what to write.
pub(crate) fn read(comment: &str) -> Result<Option<Mark>, String> {
    let inside = comment.strip_prefix("--").map(str::trim);
    let text = inside.unwrap_or_else(|| comment.trim_matches(|c: char| "/*#!".contains(c) || c.is_whitespace()));
    let text = text.trim_start_matches(['-', '+', '@', ' ', '\t']);
    let end = text.find(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-').unwrap_or(text.len());
    let word = text[..end].to_ascii_lowercase();
    let rest = text[end..].trim();
    // `Some` with what follows the colon, if there is one.
    let value = rest.strip_prefix(':').map(str::trim);
    let ends = rest.is_empty() || value == Some("");

    // `=== Down ===` and `(down) remove it all` too.
    let mut words = comment.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).map(str::to_lowercase);
    let first = words.next().unwrap_or_default();
    let second = words.next().unwrap_or_default();
    let is_undo = |word: &str| ["down", "rollback", "undo", "revert"].contains(&word);
    if (first == "down" && !(word == "down" && ends)) || (is_undo(&second) && words.next().is_none()) {
        return Err("write `-- down` and nothing else on the line, or word the comment differently".into());
    }

    let mark = match word.as_str() {
        "requires" => match value {
            Some(names) => {
                let names: Vec<String> = names.split(',').map(|n| n.trim().to_owned()).collect();
                if names.iter().any(|n| n.is_empty() || n.contains(char::is_whitespace)) {
                    return Err("write `-- requires: name`, or several names with commas between them".into());
                }
                Mark::Requires(names)
            }
            None => {
                return Err("write `-- requires: name`, with a colon, or begin the comment with another word".into());
            }
        },
        // What follows the colon is the reason, for whoever reads the file.
        "idempotent" if rest.is_empty() || value.is_some() => Mark::Idempotent,
        "idempotent" => return Err("write `-- idempotent`, or `-- idempotent: why it is`".into()),
        "rebuild" if rest.is_empty() => Mark::Rebuild,
        "rebuild" if value.is_some() => return Err("write `-- rebuild` and nothing after it".into()),
        "down" if ends => Mark::Down,
        _ if is_undo(&first) && second.is_empty() => return Err("write `-- down`".into()),
        _ => return Ok(None),
    };
    if inside.is_none() {
        return Err("a mark has to stand in a `--` comment".into());
    }
    Ok(Some(mark))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_are_read_whatever_their_case_and_spacing() {
        let names = |n: &[&str]| Some(Mark::Requires(n.iter().map(ToString::to_string).collect()));
        for (text, mark) in [
            ("-- requires: 0001_a", names(&["0001_a"])),
            ("--requires:shop/0001_a", names(&["shop/0001_a"])),
            ("-- Requires : cot:shop:0002_b, 0001_a", names(&["cot:shop:0002_b", "0001_a"])),
            ("-- idempotent", Some(Mark::Idempotent)),
            ("-- idempotent: the table is emptied first", Some(Mark::Idempotent)),
            ("-- rebuild", Some(Mark::Rebuild)),
            ("-- down", Some(Mark::Down)),
            ("-- DOWN:", Some(Mark::Down)),
            ("-- Daily totals for each host.", None),
            ("-- What goes down must come up", None),
            ("-- undo the change of last week", None),
            ("-- downloads by host", None),
            ("-- rebuild the totals", None),
            ("-- after the summer", None),
            ("-- required by the report of last week", None),
            ("-- result: one row for each host", None),
            ("-- written for django and for cot", None),
            ("/* what the table is for */", None),
            ("----------", None),
        ] {
            assert_eq!(read(text), Ok(mark), "{text}");
        }
    }

    #[test]
    fn a_near_miss_is_an_error() {
        for text in [
            "-- requires 0001_a",
            "-- requires:",
            "-- requires: a b",
            "/* requires: 0001_a */",
            "# requires: 0001_a",
            "-- idempotent insert",
            "/* idempotent */",
            "-- rebuild: t",
            "-- rollback",
            "-- down migration",
            "-- down ----",
            "-- ---- down ----",
            "-- down (drops everything)",
            "-- down.",
            "-- down - remove it",
            "-- === down ===",
            "-- (Down)",
            "-- « down »",
            "-- down the road this will be faster",
            "-- migration down",
            "-- == rollback ==",
            "/* down */",
            "-- migrate:down",
            "-- +goose Down",
        ] {
            assert!(read(text).is_err(), "{text}: {:?}", read(text));
        }
    }
}
