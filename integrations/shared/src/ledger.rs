//! The ledger of the framework in PostgreSQL, which says that a table does not exist when a user only may not see it.

/// Why the ledger is not where this user looks. `here` is the schema that the user looks in, or empty if there is none
/// that it may use, and `other` is one that has the ledger. `anew` says how the framework makes a new one.
#[must_use]
pub fn elsewhere(here: &str, other: Option<&str>, anew: &str) -> String {
    match other {
        None => "this user may not use any schema of its search_path".into(),
        Some(other) if here.is_empty() => {
            format!("it is in the schema `{other}`, and this user may not use that. Give it USAGE on that schema")
        }
        Some(other) => format!(
            "it is in the schema `{other}`, and this user looks in `{here}`. Put `{other}` first into the search_path, \
             which only works with USAGE on it. If `{here}` is right, {anew}"
        ),
    }
}
