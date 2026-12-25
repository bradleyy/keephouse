//! The comments that mean something: `-- requires:`, `-- probe:`, `-- idempotent`, `-- rebuild` and
//! `-- down`.
//!
//! A comment that looks like a mark but is not one is an error. If it were ignored, a file would run
//! too early, or its `down` part would run with the rest. For that reason no comment may begin with the
//! word `down`, whatever stands around it, unless it is the mark.

/// What a comment asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mark {
    Requires(Vec<String>),
    Probe(String),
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
        "require" | "needs" | "after" | "dependency" | "dependencies" | "depends" if value.is_some() => {
            return Err("write `-- requires: name`".into());
        }
        "depends_on" | "depends-on" => return Err("write `-- requires: name`".into()),
        "probe" => match value {
            Some(sql) if !sql.is_empty() => Mark::Probe(sql.trim_end_matches(';').trim().to_owned()),
            _ => return Err("write `-- probe: SELECT ...`, on one line".into()),
        },
        // What follows the colon is the reason, for whoever reads the file.
        "idempotent" if rest.is_empty() || value.is_some() => Mark::Idempotent,
        "idempotent" => return Err("write `-- idempotent`, or `-- idempotent: why it is`".into()),
        "rebuild" if rest.is_empty() => Mark::Rebuild,
        "rebuild" if value.is_some() => return Err("write `-- rebuild` and nothing after it".into()),
        "down" if ends => Mark::Down,
        "up" if ends => {
            return Err("there is no `-- up` mark: everything above `-- down` runs. Remove this line".into());
        }
        _ if is_undo(&first) && second.is_empty() => return Err("write `-- down`".into()),
        "goose" | "migrate" | "micrate" | "dbmate" if is_direction(value.unwrap_or(rest)) => {
            return Err("this mark belongs to another migration tool. The part that undoes a migration follows \
                        `-- down`, and nothing marks the other part"
                .into());
        }
        _ if value.is_some() && (word.starts_with("requir") || distance(&word, "requires") <= 2) => {
            return Err("write `-- requires: name`".into());
        }
        _ if names_another_tool(comment) => {
            return Err("this names a migration of the application, and only `-- requires: name` waits for one. \
                        Write that, or word the comment without the colon"
                .into());
        }
        _ => return Ok(None),
    };
    if inside.is_none() {
        return Err("a mark has to stand in a `--` comment".into());
    }
    Ok(Some(mark))
}

/// Whether a word begins with the sign of another tool's migration, as in `cot:shop:m_0001_initial`.
fn names_another_tool(comment: &str) -> bool {
    comment
        .split(|c: char| c.is_whitespace() || "(,;`'\"".contains(c))
        .any(|word| ["cot:", "rustango:"].iter().any(|tool| word.to_ascii_lowercase().starts_with(tool)))
}

/// How many letters have to be added, removed or replaced to make one word of the other.
fn distance(a: &str, b: &str) -> usize {
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.bytes().enumerate() {
        let mut corner = std::mem::replace(&mut row[0], i + 1);
        for (j, y) in b.bytes().enumerate() {
            let next = (corner + usize::from(x != y)).min(row[j] + 1).min(row[j + 1] + 1);
            corner = std::mem::replace(&mut row[j + 1], next);
        }
    }
    row[b.len()]
}

fn is_direction(text: &str) -> bool {
    let word = text.split(|c: char| !c.is_ascii_alphanumeric()).next().unwrap_or_default();
    ["up", "down", "statementbegin", "statementend", "no"].iter().any(|w| word.eq_ignore_ascii_case(w))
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
            ("-- probe: SELECT 1;", Some(Mark::Probe("SELECT 1".into()))),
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
            "-- require: 0001_a",
            "-- requires 0001_a",
            "-- requires:",
            "-- requires: a b",
            "-- requries: 0001_a",
            "-- requiers: 0001_a",
            "-- required: 0001_a",
            "-- requirement: 0001_a",
            "-- cot: shop:m_0001_initial",
            "-- cot:shop:m_0001_initial",
            "-- needs cot:shop:m_0001_initial",
            "-- run after (cot:shop:0001_initial)",
            "-- depends_on: 0001_a",
            "-- depends-on 0001_a",
            "/* requires: 0001_a */",
            "# requires: 0001_a",
            "-- probe SELECT 1",
            "-- probe:",
            "-- idempotent insert",
            "/* idempotent */",
            "-- rebuild: t",
            "-- up",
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
            "-- +goose StatementBegin",
        ] {
            assert!(read(text).is_err(), "{text}: {:?}", read(text));
        }
    }
}
