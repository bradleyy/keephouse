//! What a new type does to the values that a column has.

use keephouse_core::sql::{ident, literal};
use keephouse_sql::Tokens;

use super::scan::Scan;

/// A column that gets another type. Both types are as the server prints them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Conversion {
    pub column: String,
    pub old: String,
    pub new: String,
    /// The statement says what takes the place of NULL.
    pub default: bool,
}

/// Types that ClickHouse stores in the same bytes. Measured on 26.3, 26.8 and 26.12. `UInt8` to `Bool` is missing here,
/// because a copy would make 1 of a 2.
const SAME_BYTES: [(&str, &str); 3] = [("Enum8", "Int8"), ("Enum16", "Int16"), ("Bool", "UInt8")];
/// And these in both directions.
const SAME_BOTH_WAYS: [(&str, &str); 2] = [("DateTime", "UInt32"), ("Date", "UInt16")];

impl Conversion {
    /// The files on the disk stay as they are.
    pub fn only_definition(&self) -> bool {
        same_bytes(&self.old, &self.new)
    }

    pub fn loses_null(&self) -> bool {
        core(&self.old).1 && !core(&self.new).1
    }

    /// The old type for a value that is not NULL.
    pub fn old_without_null(&self) -> &str {
        core(&self.old).0
    }

    /// True for a row whose value the new type cannot hold. ClickHouse fails on some of them, and
    /// silently stores another value for the rest. `None` when no query can tell.
    pub fn unfit(&self) -> Option<String> {
        let column = ident(&self.column);
        let value = format!("assumeNotNull({column})");
        let ((old, nullable), (new, _)) = (core(&self.old), core(&self.new));
        let from_time = ["Date", "Date32", "DateTime", "DateTime64"].contains(&name(old));
        let bad = match (name(new), enum_values(old), enum_values(new)) {
            // The number stays and gets the new name.
            (_, Some(_), Some(values)) => format!("NOT has([{}], toInt16({value}))", numbers(&values)),
            // Versions before 26.12 fail here instead of saying NULL.
            (_, None, Some(values)) if ["String", "FixedString"].contains(&name(old)) => {
                format!("NOT has([{}], toString({value}))", names(&values))
            }
            (_, _, Some(_)) => return None,
            // For a time out of range the server says another time, not NULL.
            ("Date", ..) if from_time => {
                let day = format!("toDate32({value})");
                format!("({day} < toDate32('1970-01-01') OR {day} > toDate32('2149-06-06'))")
            }
            ("DateTime", ..) if from_time => format!(
                "({value} < toDateTime64('1970-01-01 00:00:00', 0, 'UTC') OR \
                 {value} >= toDateTime64('2106-02-07 06:28:16', 0, 'UTC'))"
            ),
            ("Date32" | "DateTime64", ..) if from_time => "0".into(),
            (new_name, ..) if holds_others(name(old)) || holds_others(new_name) => return None,
            _ => format!("isNull(accurateCastOrNull({value}, {}))", literal(new)),
        };
        Some(if nullable { format!("(isNotNull({column}) AND {bad})") } else { bad })
    }

    /// True for a row that a rebuild does not copy. Where no query can tell whether the new type holds a
    /// value, one that would become another value counts too.
    pub fn wrong(&self) -> String {
        self.unfit().unwrap_or_else(|| self.differs())
    }

    /// True for a row whose value does not come back when the old type is restored, such as `007` as a
    /// number.
    pub fn differs(&self) -> String {
        let column = ident(&self.column);
        let value = format!("assumeNotNull({column})");
        let ((old, nullable), (new, _)) = (core(&self.old), core(&self.new));
        let changed = match (enum_values(old), enum_values(new)) {
            (Some(_), Some(values)) => format!("NOT has([{}], toString({value}))", names(&values)),
            (_, Some(_)) => "0".into(),
            _ if holds_others(name(old)) || holds_others(name(new)) => {
                let (old, new) = (literal(&self.old), literal(&self.new));
                return format!("toString(CAST(CAST({column}, {new}), {old})) != toString({column})");
            }
            _ => {
                let there = format!("accurateCastOrNull({value}, {})", literal(new));
                let back = format!("toString(accurateCastOrNull({there}, {}))", literal(old));
                format!("(isNotNull({there}) AND ifNull({back}, '') != toString({value}))")
            }
        };
        match (nullable, self.loses_null()) {
            (false, _) => changed,
            (true, false) => format!("(isNotNull({column}) AND {changed})"),
            (true, true) => format!("(isNull({column}) OR {changed})"),
        }
    }
}

/// The type inside `Nullable` and `LowCardinality`, and whether it takes NULL.
fn core(type_name: &str) -> (&str, bool) {
    let mut inner = type_name;
    let mut nullable = false;
    loop {
        match wrapped(inner) {
            Some(("Nullable", more)) => (inner, nullable) = (more, true),
            Some(("LowCardinality", more)) => inner = more,
            _ => return (inner, nullable),
        }
    }
}

/// `Array` and `X` for `Array(X)`.
fn wrapped(type_name: &str) -> Option<(&str, &str)> {
    let (name, rest) = type_name.split_once('(')?;
    Some((name, rest.strip_suffix(')')?))
}

fn name(type_name: &str) -> &str {
    type_name.split('(').next().unwrap_or(type_name)
}

/// The server cannot say NULL for a value of these.
fn holds_others(name: &str) -> bool {
    const TYPES: [&str; 10] = [
        "Array",
        "Map",
        "Tuple",
        "Nested",
        "JSON",
        "Object",
        "Dynamic",
        "Variant",
        "AggregateFunction",
        "SimpleAggregateFunction",
    ];
    TYPES.contains(&name)
}

/// As `isMetadataOnlyConversion` in ClickHouse's `AlterCommands.cpp`.
fn same_bytes(old: &str, new: &str) -> bool {
    if without_zones(old) == without_zones(new) {
        return true;
    }
    if let (Some(("Array", old)), Some(("Array", new))) | (Some(("Nullable", old)), Some(("Nullable", new))) =
        (wrapped(old), wrapped(new))
    {
        return same_bytes(old, new);
    }
    let (a, b) = (name(old), name(new));
    if a == b
        && let (Some(old), Some(new)) = (enum_values(old), enum_values(new))
    {
        return old.iter().all(|value| new.contains(value));
    }
    SAME_BYTES.contains(&(a, b)) || SAME_BOTH_WAYS.contains(&(a, b)) || SAME_BOTH_WAYS.contains(&(b, a))
}

/// The words of a type. Two that differ only in time zones are equal to ClickHouse, inside of any other type too.
fn without_zones(type_name: &str) -> Vec<&str> {
    let mut kept = Vec::new();
    let mut words = Scan::new(type_name).words().into_iter();
    while let Some(word) = words.next() {
        match kept[..] {
            // The brackets go too.
            [.., "DateTime", "("] => {
                kept.pop();
                words.next();
            }
            [.., "DateTime64", "(", _, ","] => {
                kept.pop();
            }
            _ => kept.push(word),
        }
    }
    kept
}

/// The names, with their quotes, and numbers of an Enum.
fn enum_values(type_name: &str) -> Option<Vec<(&str, String)>> {
    if !["Enum8", "Enum16"].contains(&name(type_name)) {
        return None;
    }
    let (_, inside) = wrapped(type_name)?;
    let tokens = Tokens::of(inside);
    let values = tokens.list(0..tokens.len()).into_iter().map(|value| {
        let number = (value.start + 2..value.end).map(|at| tokens.text(at)).collect();
        (value.len() > 2).then(|| (tokens.text(value.start), number))
    });
    values.collect()
}

fn names(values: &[(&str, String)]) -> String {
    values.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(", ")
}

fn numbers(values: &[(&str, String)]) -> String {
    values.iter().map(|(_, number)| number.as_str()).collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(old: &str, new: &str) -> Conversion {
        Conversion { column: "c".into(), old: old.into(), new: new.into(), default: false }
    }

    #[test]
    fn types_with_the_same_bytes_change_only_the_definition() {
        for (old, new, expected) in [
            ("UInt32", "UInt32", true),
            ("Tuple(a UInt8, b String)", "Tuple(\n    a UInt8,\n    b String)", true),
            ("UInt32", "DateTime", true),
            ("DateTime", "UInt32", true),
            ("Enum8('a' = 1)", "Enum8('a' = 1, 'b' = -2)", true),
            ("Enum8('a' = 1)", "Int8", true),
            ("DateTime", "DateTime('UTC')", true),
            ("DateTime64(3, 'Europe/Berlin')", "DateTime64(3)", true),
            ("DateTime64(3)", "DateTime64(6, 'UTC')", false),
            ("Map(String, DateTime('UTC'))", "Map(String, DateTime)", true),
            ("Array(Nullable(Enum8('a' = 1)))", "Array(Nullable(Enum8('a' = 1, 'b' = 2)))", true),
            ("Map(String, Enum8('a' = 1))", "Map(String, Enum8('a' = 1, 'b' = 2))", false),
            ("Array(DateTime)", "Nullable(DateTime)", false),
            ("Int8", "Enum8('a' = 1)", false),
            ("Enum8('a' = 1, 'b' = 2)", "Enum8('a' = 1)", false),
            ("Enum8('a' = 1)", "Enum8('b' = 1)", false),
            ("Enum8('a' = 1)", "Enum16('a' = 1)", false),
            ("UInt32", "UInt64", false),
            ("UInt32", "Nullable(UInt32)", false),
            ("String", "LowCardinality(String)", false),
        ] {
            assert_eq!(change(old, new).only_definition(), expected, "{old} -> {new}");
        }
    }

    #[test]
    fn values_that_do_not_fit_are_found_in_the_way_their_type_needs() {
        for (old, new, expected) in [
            ("String", "UInt8", Some("isNull(accurateCastOrNull(assumeNotNull(`c`), 'UInt8'))")),
            (
                "LowCardinality(Nullable(String))",
                "UInt8",
                Some("(isNotNull(`c`) AND isNull(accurateCastOrNull(assumeNotNull(`c`), 'UInt8')))"),
            ),
            ("String", "Enum8('a' = 1, 'b\\'' = 2)", Some("NOT has(['a', 'b\\''], toString(assumeNotNull(`c`)))")),
            ("Enum8('a' = 1)", "Enum8('b' = -2)", Some("NOT has([-2], toInt16(assumeNotNull(`c`)))")),
            ("Int8", "Enum8('a' = 1)", None),
            ("Array(String)", "Array(UInt8)", None),
        ] {
            assert_eq!(change(old, new).unfit().as_deref(), expected, "{old} -> {new}");
        }
        assert!(change("Nullable(UInt8)", "UInt8").loses_null());
        assert!(!change("Nullable(UInt8)", "LowCardinality(Nullable(UInt8))").loses_null());
    }
}
