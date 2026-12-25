//! ClickHouse tables, declared next to the code that uses them. Nothing here is about Cot.

use keephouse_app::table::{Pairs, Storage, has, same, views};
use keephouse_migrate::generate::{FORMAT, Schema, Table};

/// A ClickHouse table, for `clickhouse make`. Register it with [`clickhouse_table!`](crate::clickhouse_table).
///
/// ```
/// use cot_keephouse::{ClickHouseTable, clickhouse_table};
///
/// clickhouse_table!(
///     ClickHouseTable::new("page_view", &[("id", "UUID"), ("path", "String"), ("at", "DateTime64(6, 'UTC')")])
///         .order_by(&["path", "at"])
///         .partition_by("toYYYYMM(at)")
///         .ttl("at + INTERVAL 90 DAY")
///         .codecs(&[("at", "Delta, ZSTD")])
/// );
/// # fn main() {}
/// ```
///
/// Types and expressions are ClickHouse SQL, as they would stand in `CREATE TABLE`. A column that does not exist does
/// not compile:
///
/// ```compile_fail,E0080
/// use cot_keephouse::{ClickHouseTable, clickhouse_table};
/// clickhouse_table!(ClickHouseTable::new("hit", &[("id", "UInt64")]).order_by(&["idd"]));
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy)]
pub struct ClickHouseTable {
    name: &'static str,
    columns: Pairs,
    storage: Storage,
    comment: &'static str,
}

inventory::collect!(ClickHouseTable);

impl ClickHouseTable {
    /// A `MergeTree` table. Each column is a name and a ClickHouse type.
    #[must_use]
    pub const fn new(name: &'static str, columns: &'static [(&'static str, &'static str)]) -> Self {
        Self { name, columns, storage: Storage::PLAIN, comment: "" }
    }

    keephouse_app::storage_methods!();
    keephouse_app::storage_methods! {
        /// `EPHEMERAL`, by column.
        ephemeral;
        /// `COMMENT` of single columns.
        column_comments;
    }

    const fn has_column(&self, name: &str) -> bool {
        has(self.columns, name)
    }

    /// Does not compile unless the struct fits the table: each field has a column, and each column without a value of
    /// its own (default, materialized, alias) has a field. So it stands after those.
    ///
    /// # Panics
    /// When it does not fit. In [`clickhouse_table!`](crate::clickhouse_table) that is a compile error.
    #[must_use]
    pub const fn row<R: clickhouse::Row>(self) -> Self {
        // The crate does not promise to keep this. Without it, this would not compile, and nothing worse.
        let fields = R::COLUMN_NAMES;
        let mut i = 0;
        while i < fields.len() {
            assert!(self.has_column(fields[i]), "the row has a field that is no column of the table");
            i += 1;
        }
        let mut i = 0;
        while i < self.columns.len() {
            let column = self.columns[i].0;
            let Storage { defaults, materialized, aliases, .. } = self.storage;
            let has_value = has(defaults, column) || has(materialized, column) || has(aliases, column);
            assert!(has_value || contains(fields, column), "the table has a column that is no field of the row");
            i += 1;
        }
        self
    }

    /// The sorting key, as column names.
    ///
    /// # Panics
    /// When there is no such column. In [`clickhouse_table!`](crate::clickhouse_table) that is a compile error.
    #[must_use]
    pub const fn order_by(mut self, columns: &'static [&'static str]) -> Self {
        let mut i = 0;
        while i < columns.len() {
            assert!(self.has_column(columns[i]), "order_by names a column that the table does not have");
            i += 1;
        }
        self.storage.order_by = columns;
        self
    }

    #[must_use]
    pub const fn comment(mut self, comment: &'static str) -> Self {
        self.comment = comment;
        self
    }

    fn describe(&self) -> Table {
        let column = |(name, kind): &(&str, &str)| self.storage.column(name, (*kind).to_owned());
        self.storage.table(self.name, self.columns.iter().map(column).collect(), self.comment)
    }
}

const fn contains(names: &[&str], name: &str) -> bool {
    let mut i = 0;
    while i < names.len() {
        if same(names[i], name) {
            return true;
        }
        i += 1;
    }
    false
}

/// Everything that the program declares, by name: the order of linking is not stable.
pub(crate) fn declared() -> Schema {
    let mut tables: Vec<Table> =
        inventory::iter::<ClickHouseTable>.into_iter().map(ClickHouseTable::describe).collect();
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    Schema { format: FORMAT, tables, materialized_views: views() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ClickHouseView;

    #[derive(clickhouse::Row, serde::Serialize)]
    #[allow(dead_code)]
    struct Hit {
        id: u64,
        at: u32,
    }

    crate::clickhouse_table!(
        ClickHouseTable::new("hit", &[("id", "UInt64"), ("at", "DateTime"), ("day", "Date"), ("ip", "IPv4")])
            .engine("ReplacingMergeTree(at)")
            .order_by(&["id", "at"])
            .primary_key(&["id"])
            .partition_by("toYYYYMM(at)")
            .ttl("at + INTERVAL 1 YEAR")
            .defaults(&[("ip", "'0.0.0.0'")])
            .materialized(&[("day", "toDate(at)")])
            .codecs(&[("id", "Delta, ZSTD(3)")])
            .column_ttls(&[("ip", "at + INTERVAL 30 DAY")])
            .column_comments(&[("ip", "of the visitor")])
            .settings(&[("ttl_only_drop_parts", "1"), ("storage_policy", "hot")])
            .indexes(&[("by_ip", "ip", "bloom_filter(0.01)", 4)])
            .projections(&[("by_day", "SELECT day, count() GROUP BY day")])
            .comment("One row for each click")
            .row::<Hit>()
    );
    crate::clickhouse_table!(ClickHouseTable::new("days", &[("day", "Date")]).order_by(&["day"]));
    crate::clickhouse_table!(ClickHouseTable::new("aside", &[("day", "Date")]).engine("Null"));
    crate::clickhouse_view!(ClickHouseView::new("days_mv", "days", "SELECT day FROM hit"));

    #[test]
    fn the_description_is_what_the_generator_reads() {
        let json = serde_json::to_string(&declared()).unwrap();
        let schema = Schema::parse(&json).unwrap();
        let expected = r#"{"format":1,
            "tables":[
              {"name":"aside","columns":[{"name":"day","type":"Date"}],"engine":"Null"},
              {"name":"days","columns":[{"name":"day","type":"Date"}],"engine":"MergeTree","order_by":["day"]},
              {"name":"hit","engine":"ReplacingMergeTree(at)","order_by":["id","at"],"primary_key":["id"],
               "partition_by":"toYYYYMM(at)","ttl":"at + INTERVAL 1 YEAR","comment":"One row for each click",
               "columns":[
                 {"name":"id","type":"UInt64","codec":"Delta, ZSTD(3)"},
                 {"name":"at","type":"DateTime"},
                 {"name":"day","type":"Date","materialized":"toDate(at)"},
                 {"name":"ip","type":"IPv4","default":"'0.0.0.0'","ttl":"at + INTERVAL 30 DAY","comment":"of the visitor"}],
               "settings":{"storage_policy":"hot","ttl_only_drop_parts":1},
               "indexes":[{"name":"by_ip","expression":"ip","type":"bloom_filter(0.01)","granularity":4}],
               "projections":[{"name":"by_day","query":"SELECT day, count() GROUP BY day"}]}],
            "materialized_views":[{"name":"days_mv","to":"days","query":"SELECT day FROM hit"}]}"#;
        assert!(schema == Schema::parse(expected).unwrap(), "{json}");
    }

    #[test]
    #[should_panic(expected = "a field that is no column")]
    fn a_field_without_a_column_does_not_fit() {
        let _ = ClickHouseTable::new("t", &[("id", "UInt64")]).row::<Hit>();
    }

    #[test]
    #[should_panic(expected = "a column that is no field")]
    fn a_column_without_a_field_does_not_fit() {
        let _ = ClickHouseTable::new("t", &[("id", "UInt64"), ("at", "DateTime"), ("x", "UInt8")]).row::<Hit>();
    }

    #[test]
    #[should_panic(expected = "codecs names a column")]
    fn a_codec_needs_its_column() {
        let _ = ClickHouseTable::new("t", &[("id", "UInt64")]).codecs(&[("idd", "ZSTD")]);
    }
}
