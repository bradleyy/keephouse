//! The statements of a rebuild, and which tables can have one.

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash as _, Hasher as _};

use keephouse_core::Refusal;
use keephouse_core::sql::{ident, literal};
use keephouse_sql::split;

use super::look::{Column, Seen};
use crate::action::Name;
use crate::cost::{Conversion, Scan, ident_of};
use crate::files::Step;

/// What keeps merges from parts above a size. They are the only settings of a table that do.
const MERGES: [&str; 2] = ["max_bytes_to_merge_at_max_space_in_pool", "max_bytes_to_merge_at_min_space_in_pool"];

/// With 0, nothing is removed because its TTL has passed. A part in which everything has expired is
/// replaced whatever its size, and the new part has another UUID.
const EXPIRY: &str = "max_number_of_merges_with_ttl_in_pool";

/// With 0, a table refuses every INSERT that begins. Parts can still be attached.
const PARTS: &str = "max_parts_in_total";

/// True in `system.tables` for a table that [`close`] has changed.
pub(crate) const CLOSED: &str = "match(engine_full, 'max_parts_in_total = 0\\\\b')";

fn is_limit(name: &str) -> bool {
    MERGES.contains(&name) || [EXPIRY, PARTS].contains(&name)
}

/// How a table had these settings before, as written.
pub(crate) type Limits = BTreeMap<String, String>;

/// The names of the tables that a rebuild makes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Names {
    pub table: Name,
    /// The new table until the exchange.
    pub shadow: Name,
    /// The old table from then on.
    pub old: Name,
}

impl Names {
    /// The old table stays until somebody drops it. So when the same step runs again after a way back, its first names
    /// may be taken, and `round` counts on.
    pub fn new(fingerprint: &str, round: u32, table: &Name) -> Self {
        let mut id: String = fingerprint.chars().take(8).collect();
        if round > 1 {
            id += &format!("_{round}");
        }
        let with = |word: &str| Name { database: table.database.clone(), name: format!("{}__{word}_{id}", table.name) };
        Self { shadow: with("rebuild"), old: with("before"), table: table.clone() }
    }
}

/// The CREATE TABLE of the file, for a table of another name.
pub(crate) fn create(step: &Step, name: &Name) -> Option<String> {
    Scan::new(&step.sql).renamed(&ident_of(name))
}

/// The settings that a rebuild changes for a while, from an engine's definition or a CREATE TABLE.
pub(crate) fn limits(text: &str) -> Limits {
    Scan::new(text).settings().into_iter().filter(|(name, _)| is_limit(name)).collect()
}

/// The size above which merges leave parts alone.
pub(crate) fn largest_merge(limits: &Limits) -> Option<u64> {
    MERGES.iter().filter_map(|name| limits.get(*name)?.parse().ok()).min()
}

/// Refuse every INSERT that begins from now on.
pub(crate) fn close(table: &Name) -> String {
    format!("ALTER TABLE {} MODIFY SETTING {PARTS} = 0", ident_of(table))
}

/// Take them again, as the table did before.
pub(crate) fn open(table: &Name, before: &Limits) -> String {
    let table = ident_of(table);
    match before.get(PARTS) {
        Some(parts) => format!("ALTER TABLE {table} MODIFY SETTING {PARTS} = {parts}"),
        None => format!("ALTER TABLE {table} RESET SETTING {PARTS}"),
    }
}

/// Leave parts above this size alone, and what has expired. 1 stops merges for good.
pub(crate) fn limit(table: &Name, bytes: u64) -> String {
    format!("ALTER TABLE {} MODIFY SETTING {}", ident_of(table), held_back(bytes))
}

fn held_back(bytes: u64) -> String {
    let [max, min] = MERGES;
    format!("{max} = {bytes}, {min} = {bytes}, {EXPIRY} = 0")
}

/// Bring the settings back to what they were.
pub(crate) fn unlimit(table: &Name, now: &Limits, before: &Limits) -> Vec<String> {
    let table = ident_of(table);
    let set: Vec<String> = before
        .iter()
        .filter(|(name, value)| now.get(*name) != Some(value))
        .map(|(name, value)| format!("{name} = {value}"))
        .collect();
    let reset: Vec<&str> = now.keys().filter(|name| !before.contains_key(*name)).map(String::as_str).collect();
    let mut statements = Vec::new();
    if !set.is_empty() {
        statements.push(format!("ALTER TABLE {table} MODIFY SETTING {}", set.join(", ")));
    }
    if !reset.is_empty() {
        statements.push(format!("ALTER TABLE {table} RESET SETTING {}", reset.join(", ")));
    }
    statements
}

/// The definition of an engine without the settings that a rebuild changes for a while.
fn lasting(engine_full: &str) -> (&str, Vec<String>) {
    let scan = Scan::new(engine_full);
    let settings = scan.settings().into_iter().filter(|(name, _)| !is_limit(name));
    let settings = settings.map(|(name, value)| format!("{name} = {value}")).collect();
    let end = scan.place_of(&[&["SETTINGS"]]).unwrap_or(engine_full.len());
    (engine_full[..end].trim(), settings)
}

/// The clauses behind an engine, from PARTITION BY on.
fn clauses(engine: &str) -> &str {
    let clauses: [&[&str]; 5] =
        [&["PARTITION", "BY"], &["PRIMARY", "KEY"], &["ORDER", "BY"], &["SAMPLE", "BY"], &["TTL"]];
    Scan::new(engine).place_of(&clauses).map_or("ORDER BY tuple()", |start| &engine[start..])
}

/// Tells whether somebody has changed a table, and whether two hosts have the same one.
pub(crate) fn digest(table: &Seen) -> String {
    let (engine, settings) = lasting(&table.engine_full);
    // The path in Keeper and the replica may be written out, and then they differ between hosts.
    let (name, mut arguments) = Scan::new(engine).engine().unwrap_or_default();
    arguments.retain(|argument| !argument.starts_with('\''));
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("{} {} {} ({})", ident(&c.name), c.type_name, c.kind, c.expression))
        .collect();
    let text = format!(
        "CREATE TABLE t ({}) ENGINE = {name}({}) {} SETTINGS {}",
        columns.join(", "),
        arguments.join(", "),
        clauses(engine),
        settings.join(", ")
    );
    // Expressions may hold values that are nobody's business, so only the sum is kept.
    split(&text).ok().and_then(|s| Some(s.first()?.fingerprint())).unwrap_or_else(|| {
        let mut hasher = DefaultHasher::new();
        text.hash(&mut hasher);
        hasher.finish().to_string()
    })
}

/// A table for rows on their way, with the parts of the new table. ClickHouse can then attach the
/// parts as they are. Each part has a UUID, or else two with the same rows would count as one.
pub(crate) fn staging(staging: &str, shadow: &Name, engine_full: &str) -> String {
    let (engine, mut settings) = lasting(engine_full);
    settings.push("assign_part_uuids = 1".into());
    settings.push(held_back(1));
    format!(
        "CREATE TABLE IF NOT EXISTS {staging} AS {} ENGINE = MergeTree {} SETTINGS {}",
        ident_of(shadow),
        clauses(engine),
        settings.join(", ")
    )
}

/// A stored column of the new table.
struct Value {
    name: String,
    /// From a row of the old table.
    value: String,
    /// True for a value that does not fit.
    wrong: Option<(String, String)>,
    /// Computed twice, it is the same. That is not so for the states of aggregate functions, which can be
    /// written in more than one way, and maybe not for a DEFAULT.
    repeats: bool,
}

fn values(old: &Seen, new: &Seen) -> Vec<Value> {
    let one = |column: &Column| {
        let name = ident(&column.name);
        let before = old.columns.iter().find(|c| c.name == column.name).map_or("", |c| c.type_name.as_str());
        let mut value = name.clone();
        let mut wrong = None;
        let mut repeats = !Scan::new(&column.type_name).mentions("AggregateFunction");
        if Scan::new(before).words() != Scan::new(&column.type_name).words() {
            let conversion = conversion(before, column);
            if conversion.loses_null() && !column.expression.is_empty() {
                let inner = literal(conversion.old_without_null());
                value = format!("ifNull({name}, CAST(({}), {inner}))", column.expression);
                repeats = false;
            }
            value = format!("CAST({value}, {})", literal(&column.type_name));
            if !conversion.only_definition() {
                let says = format!("a value of {} does not fit into {}", column.name, column.type_name);
                wrong = Some((conversion.wrong(), says));
            }
        }
        Value { name, value, wrong, repeats }
    };
    new.columns.iter().filter(|c| c.is_stored()).map(one).collect()
}

fn list(items: impl Iterator<Item = String>) -> String {
    items.collect::<Vec<_>>().join(", ")
}

/// Read parts of the old table and write them as the new one wants them.
pub(crate) fn copy(staging: &str, source: &Name, old: &Seen, new: &Seen, parts: &[&str]) -> String {
    let columns = values(old, new);
    let checks: String = columns
        .iter()
        .filter_map(|column| column.wrong.as_ref())
        .map(|(test, message)| format!(" AND NOT throwIf({test}, {})", literal(message)))
        .collect();
    let names = list(columns.iter().map(|column| column.name.clone()));
    let rows =
        format!("FROM {} WHERE _part IN ({}){checks}", ident_of(source), list(parts.iter().map(|part| literal(part))));
    if old.partition_key == new.partition_key || new.partition_key.is_empty() {
        let values = list(columns.into_iter().map(|column| column.value));
        return format!("INSERT INTO {staging} ({names}) SELECT {values} {rows}");
    }
    // One block for each partition would make far too many parts out of a chunk. The new key needs the new values
    // under their names, and there the checks would read them too. So each has a SELECT of its own.
    let before = list(old.columns.iter().filter(|c| c.kind != "EPHEMERAL").map(|c| ident(&c.name)));
    let values = list(columns.into_iter().map(|column| format!("{} AS {}", column.value, column.name)));
    format!(
        "INSERT INTO {staging} ({names}) SELECT {names} FROM (SELECT {values} FROM (SELECT {before} {rows})) ORDER BY {}",
        new.partition_key
    )
}

/// What a server says when a value does not fit in [`copy`], or the rows differ in [`same`].
pub(crate) const THROWN: i32 = 395;

/// Read both again, and fail unless they have the same rows, in any order.
pub(crate) fn same(staging: &str, source: &Name, old: &Seen, new: &Seen, parts: &[&str]) -> String {
    let columns = values(old, new);
    // In a tuple, because the hash of NULL is NULL, and a sum leaves that out.
    let sum = |of: fn(&Value) -> &String| {
        let columns = list(columns.iter().filter(|column| column.repeats).map(|column| of(column).clone()));
        format!("SELECT (count(), sum(cityHash64(tuple({columns}))))")
    };
    format!(
        "SELECT throwIf(({} FROM {} WHERE _part IN ({})) != ({} FROM {staging}), 'the copy has other rows') FORMAT Null",
        sum(|column| &column.value),
        ident_of(source),
        list(parts.iter().map(|part| literal(part))),
        sum(|column| &column.name)
    )
}

fn conversion(before: &str, column: &Column) -> Conversion {
    Conversion {
        column: column.name.clone(),
        old: before.to_owned(),
        new: column.type_name.clone(),
        default: !column.expression.is_empty(),
    }
}

/// Why a table cannot have this engine by a rebuild.
///
/// The rows that arrive during the exchange are added after newer ones. For an engine that keeps
/// the row that came last, an old row would win.
pub(crate) fn engine_refusal(text: &str) -> Option<Refusal> {
    let (name, arguments) = Scan::new(text).engine().unwrap_or(("MergeTree", Vec::new()));
    let family = name.strip_suffix("MergeTree").map(|name| name.strip_prefix("Replicated").unwrap_or(name));
    let refuse = |rule: &str, reason: String, fix: &str| Some(Refusal::new(rule, reason).with_fix(fix));
    match family {
        Some("" | "Summing" | "Aggregating" | "VersionedCollapsing") => None,
        // Strings are the path and the replica.
        Some("Replacing") if arguments.iter().any(|argument| !argument.starts_with('\'')) => None,
        Some("Replacing") => refuse(
            "order-matters",
            format!("{name} without a version keeps the row that came last, and a rebuild does not keep that order"),
            "Name a column with the version, as in ReplacingMergeTree(updated_at)",
        ),
        Some(_) => refuse(
            "order-matters",
            format!("what {name} keeps depends on the order of the rows, and a rebuild does not keep that"),
            "Create the table under another name and fill it with an INSERT while nobody writes",
        ),
        None => refuse(
            "not-a-mergetree",
            format!("a rebuild makes MergeTree tables, not {name}"),
            "Create the table under another name and fill it with an INSERT while nobody writes",
        ),
    }
}

/// Which inserts and merges a table with these settings holds back, if they are as a rebuild leaves them.
pub(crate) fn holds(limits: &Limits) -> Option<Holds> {
    if limits.get(PARTS).is_some_and(|value| value == "0") {
        return Some(Holds::Inserts);
    }
    let [max, min] = MERGES.map(|name| limits.get(name));
    let merges = max.is_some() && max == min && limits.get(EXPIRY).is_some_and(|value| value == "0");
    merges.then_some(Holds::Merges)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Holds {
    Merges,
    Inserts,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(name: &str) -> Name {
        Name { database: Some("shop".into()), name: name.into() }
    }

    fn column(name: &str, type_name: &str, kind: &str, expression: &str) -> Column {
        Column { name: name.into(), type_name: type_name.into(), kind: kind.into(), expression: expression.into() }
    }

    #[test]
    fn a_staging_table_has_the_clauses_of_the_new_one() {
        let engine = "ReplicatedReplacingMergeTree('/a/{uuid}', '{replica}', v) PARTITION BY d ORDER BY (id, d) \
                      SETTINGS index_granularity = 8192, max_bytes_to_merge_at_max_space_in_pool = 1";
        assert_eq!(
            staging("k.s", &name("t"), engine),
            "CREATE TABLE IF NOT EXISTS k.s AS `shop`.`t` ENGINE = MergeTree PARTITION BY d ORDER BY (id, d) SETTINGS \
             index_granularity = 8192, assign_part_uuids = 1, max_bytes_to_merge_at_max_space_in_pool = 1, \
             max_bytes_to_merge_at_min_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0"
        );
        assert!(staging("k.s", &name("t"), "MergeTree ORDER BY id").contains("MergeTree ORDER BY id SETTINGS assign"));
    }

    #[test]
    fn limits_go_back_to_what_they_were() {
        let [max, min] = MERGES;
        let limits = |all: &[(&str, &str)]| -> Limits {
            all.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect()
        };
        let now = limits(&[(max, "1"), (min, "1")]);
        assert_eq!(super::limits(&format!("MergeTree ORDER BY a SETTINGS x = 2, {max} = 1, {min} = 1")), now);
        assert_eq!(
            unlimit(&name("t"), &now, &limits(&[(max, "500")])),
            [
                format!("ALTER TABLE `shop`.`t` MODIFY SETTING {max} = 500"),
                format!("ALTER TABLE `shop`.`t` RESET SETTING {min}")
            ]
        );
        assert!(unlimit(&name("t"), &now, &now).is_empty());
        assert_eq!(largest_merge(&limits(&[(max, "500"), (min, "7"), (PARTS, "0")])), Some(7));
        assert_eq!(largest_merge(&limits(&[(PARTS, "0")])), None);

        assert_eq!(open(&name("t"), &now), "ALTER TABLE `shop`.`t` RESET SETTING max_parts_in_total");
        assert_eq!(
            open(&name("t"), &limits(&[(PARTS, "7")])),
            "ALTER TABLE `shop`.`t` MODIFY SETTING max_parts_in_total = 7"
        );
    }

    #[test]
    fn a_digest_leaves_out_what_a_rebuild_changes() {
        let table = |engine_full: &str, type_name: &str| Seen {
            engine_full: engine_full.into(),
            columns: vec![column("a", type_name, "", "")],
            ..Seen::default()
        };
        let plain = digest(&table("MergeTree ORDER BY a SETTINGS x = 1", "UInt8"));
        let limited = format!("MergeTree ORDER BY a SETTINGS x = 1, {} = 1", MERGES[0]);
        assert_eq!(digest(&table(&limited, "UInt8")), plain);
        assert_ne!(digest(&table("MergeTree ORDER BY a SETTINGS x = 2", "UInt8")), plain);
        assert_ne!(digest(&table("MergeTree ORDER BY a SETTINGS x = 1", "UInt16")), plain);
        assert_eq!(plain.len(), 64);
        let at =
            |path: &str| digest(&table(&format!("ReplicatedReplacingMergeTree('{path}', 'r', v) ORDER BY a"), "UInt8"));
        assert_eq!(at("/one"), at("/two"));
        assert_ne!(digest(&table("ReplicatedReplacingMergeTree('/one', 'r', w) ORDER BY a", "UInt8")), at("/one"));
    }

    #[test]
    fn a_copy_names_what_is_stored_and_checks_what_changes() {
        let old = Seen {
            columns: vec![
                column("id", "UInt32", "", ""),
                column("s", "String", "", ""),
                column("n", "Nullable(String)", "", ""),
                column("m", "UInt64", "MATERIALIZED", "id * 2"),
            ],
            partition_key: "d".into(),
            ..Seen::default()
        };
        let mut new = Seen { partition_key: "d".into(), ..old.clone() };
        new.columns[1].type_name = "UInt8".into();
        new.columns[2] = column("n", "UInt8", "DEFAULT", "7");
        new.columns.push(column("x", "String", "ALIAS", "upper(s)"));
        let sql = copy("k.s", &name("t"), &old, &new, &["all_1_1_0", "all_2_2_0"]);
        assert_eq!(
            sql,
            "INSERT INTO k.s (`id`, `s`, `n`, `m`) SELECT `id`, CAST(`s`, 'UInt8'), CAST(ifNull(`n`, CAST((7), 'String')), \
             'UInt8'), `m` FROM `shop`.`t` WHERE _part IN ('all_1_1_0', 'all_2_2_0') AND NOT \
             throwIf(isNull(accurateCastOrNull(assumeNotNull(`s`), 'UInt8')), 'a value of s does not fit into UInt8') \
             AND NOT throwIf((isNotNull(`n`) AND isNull(accurateCastOrNull(assumeNotNull(`n`), 'UInt8'))), \
             'a value of n does not fit into UInt8')"
        );
        new.columns.push(column("u", "AggregateFunction(uniq, UInt8)", "", ""));
        assert_eq!(
            same("k.s", &name("t"), &old, &new, &["all_1_1_0"]),
            "SELECT throwIf((SELECT (count(), sum(cityHash64(tuple(`id`, CAST(`s`, 'UInt8'), `m`)))) FROM `shop`.`t` \
             WHERE _part IN ('all_1_1_0')) != (SELECT (count(), sum(cityHash64(tuple(`id`, `s`, `m`)))) FROM k.s), \
             'the copy has other rows') FORMAT Null"
        );
        let old = Seen { columns: vec![column("d", "String", "", ""), column("a", "Date", "ALIAS", "d")], ..old };
        let new = Seen { columns: vec![column("d", "Date", "", "")], partition_key: "toYYYYMM(d)".into(), ..new };
        assert_eq!(
            copy("k.s", &name("t"), &old, &new, &["x"]),
            "INSERT INTO k.s (`d`) SELECT `d` FROM (SELECT CAST(`d`, 'Date') AS `d` FROM (SELECT `d`, `a` FROM `shop`.`t` \
             WHERE _part IN ('x') AND NOT throwIf(isNull(accurateCastOrNull(assumeNotNull(`d`), 'Date')), \
             'a value of d does not fit into Date'))) ORDER BY toYYYYMM(d)"
        );
    }

    #[test]
    fn engines_that_depend_on_the_order_of_rows_are_refused() {
        let rule =
            |engine: &str| engine_refusal(&format!("CREATE TABLE t (a UInt8) {engine} ORDER BY a")).map(|r| r.rule);
        for engine in [
            "",
            "ENGINE = MergeTree",
            "ENGINE = ReplicatedReplacingMergeTree('/a', '{replica}', v)",
            "ENGINE = ReplacingMergeTree(v, deleted)",
            "ENGINE = SummingMergeTree((a, b))",
            "ENGINE = ReplicatedAggregatingMergeTree",
        ] {
            assert_eq!(rule(engine), None, "{engine}");
        }
        for engine in
            ["ReplacingMergeTree", "ReplicatedReplacingMergeTree('/a', '{replica}')", "CollapsingMergeTree(s)"]
        {
            assert_eq!(rule(&format!("ENGINE = {engine}")).as_deref(), Some("order-matters"), "{engine}");
        }
        assert_eq!(rule("ENGINE = Log").as_deref(), Some("not-a-mergetree"));
    }

    #[test]
    fn a_table_that_was_left_held_back_shows_it() {
        let of = |settings: &str| holds(&super::limits(&format!("MergeTree ORDER BY a SETTINGS {settings}")));
        assert_eq!(of(&held_back(1)), Some(Holds::Merges));
        assert_eq!(of(&held_back(8 << 30)), Some(Holds::Merges));
        assert_eq!(of(&format!("{}, {PARTS} = 0", held_back(1))), Some(Holds::Inserts));
        // Somebody has reasons of their own.
        assert_eq!(of(&format!("{} = 5, {EXPIRY} = 0", MERGES[0])), None);
        assert_eq!(of(&format!("{PARTS} = 10")), None);
        assert_eq!(of("index_granularity = 8192"), None);
    }

    #[test]
    fn names_are_those_of_the_step() {
        let names = |round| Names::new("0123456789abcdef", round, &name("t"));
        assert_eq!((names(1).shadow, names(1).old), (name("t__rebuild_01234567"), name("t__before_01234567")));
        assert_eq!((names(2).shadow, names(2).old), (name("t__rebuild_01234567_2"), name("t__before_01234567_2")));
    }
}
