//! ClickHouse tables that a program declares, as far as that has nothing to do with where the columns come from.

use keephouse_migrate::generate::{Column, Index, MaterializedView, Projection, Table};
use serde_json::Value;

/// Names and what belongs to them.
pub type Pairs = &'static [(&'static str, &'static str)];

/// How ClickHouse stores a table. [`storage_methods!`](crate::storage_methods) fills it in.
#[derive(Debug, Clone, Copy)]
pub struct Storage {
    pub engine: &'static str,
    pub order_by: &'static [&'static str],
    pub primary_key: Option<&'static [&'static str]>,
    pub partition_by: Option<&'static str>,
    pub ttl: Option<&'static str>,
    pub defaults: Pairs,
    pub materialized: Pairs,
    pub aliases: Pairs,
    pub codecs: Pairs,
    pub column_ttls: Pairs,
    // Only for a table whose columns stand beside it. A model has its own comments, and no field that is not stored.
    pub ephemeral: Pairs,
    pub column_comments: Pairs,
    pub settings: Pairs,
    pub indexes: &'static [(&'static str, &'static str, &'static str, u64)],
    pub projections: Pairs,
}

impl Storage {
    pub const PLAIN: Self = Self {
        engine: "MergeTree",
        order_by: &[],
        primary_key: None,
        partition_by: None,
        ttl: None,
        defaults: &[],
        materialized: &[],
        aliases: &[],
        codecs: &[],
        column_ttls: &[],
        ephemeral: &[],
        column_comments: &[],
        settings: &[],
        indexes: &[],
        projections: &[],
    };

    /// What is said here about one column.
    #[must_use]
    pub fn column(&self, name: &str, kind: String) -> Column {
        Column {
            name: name.to_owned(),
            kind,
            default: of(self.defaults, name),
            materialized: of(self.materialized, name),
            alias: of(self.aliases, name),
            codec: of(self.codecs, name),
            ttl: of(self.column_ttls, name),
            ephemeral: of(self.ephemeral, name),
            comment: of(self.column_comments, name).unwrap_or_default(),
        }
    }

    #[must_use]
    pub fn table(&self, name: &str, columns: Vec<Column>, comment: &str) -> Table {
        let texts = |values: &[&str]| values.iter().map(ToString::to_string).collect::<Vec<String>>();
        let index = |(name, expression, kind, granularity): &(&str, &str, &str, u64)| Index {
            name: (*name).to_owned(),
            expression: (*expression).to_owned(),
            kind: (*kind).to_owned(),
            granularity: Some(*granularity),
        };
        let projection = |(name, query): &(&str, &str)| Projection { name: (*name).into(), query: (*query).into() };
        Table {
            name: name.to_owned(),
            columns,
            engine: self.engine.to_owned(),
            // Only the MergeTree family has a sorting key.
            order_by: (self.engine.contains("MergeTree") || !self.order_by.is_empty()).then(|| texts(self.order_by)),
            primary_key: self.primary_key.map(texts),
            partition_by: self.partition_by.map(str::to_owned),
            ttl: self.ttl.map(str::to_owned),
            settings: self.settings.iter().map(|(name, value)| ((*name).to_owned(), setting(value))).collect(),
            indexes: self.indexes.iter().map(index).collect(),
            projections: self.projections.iter().map(projection).collect(),
            comment: comment.to_owned(),
        }
    }
}

/// What belongs to `name`.
#[must_use]
pub fn of(pairs: Pairs, name: &str) -> Option<String> {
    pairs.iter().find(|(n, _)| *n == name).map(|(_, value)| (*value).to_owned())
}

/// ClickHouse takes `'1'` for some numbers and refuses it for others.
fn setting(value: &str) -> Value {
    match serde_json::from_str(value) {
        Ok(plain @ (Value::Number(_) | Value::Bool(_))) => plain,
        _ => Value::String(value.to_owned()),
    }
}

/// `==` for constants.
#[must_use]
pub const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[must_use]
pub const fn has(pairs: &[(&str, &str)], name: &str) -> bool {
    let mut i = 0;
    while i < pairs.len() {
        if same(pairs[i].0, name) {
            return true;
        }
        i += 1;
    }
    false
}

/// The methods of a `ClickHouseTable` that fill in its field `storage`. The type itself says with `has_column` which
/// columns there are, and is registered with its own `clickhouse_table!`.
#[doc(hidden)]
#[macro_export]
macro_rules! storage_methods {
    () => {
        /// The engine and its arguments, with `Replicated` if the tables replicate:
        /// `ReplicatedReplacingMergeTree(version)`.
        #[must_use]
        pub const fn engine(mut self, engine: &'static str) -> Self {
            self.storage.engine = engine;
            self
        }

        /// Only if it is shorter than the sorting key.
        ///
        /// # Panics
        /// When there is no such column. In [`clickhouse_table!`](crate::clickhouse_table) that is a compile error.
        #[must_use]
        pub const fn primary_key(mut self, columns: &'static [&'static str]) -> Self {
            let mut i = 0;
            while i < columns.len() {
                assert!(self.has_column(columns[i]), "primary_key names a column that the table does not have");
                i += 1;
            }
            self.storage.primary_key = Some(columns);
            self
        }

        /// An expression, such as `toYYYYMM(at)`.
        #[must_use]
        pub const fn partition_by(mut self, expression: &'static str) -> Self {
            self.storage.partition_by = Some(expression);
            self
        }

        /// When rows go, such as `at + INTERVAL 90 DAY`.
        #[must_use]
        pub const fn ttl(mut self, expression: &'static str) -> Self {
            self.storage.ttl = Some(expression);
            self
        }

        $crate::storage_methods! {
            /// `DEFAULT`, by column: `&[("at", "now64(6)")]`.
            defaults;
            /// `MATERIALIZED`, by column: `&[("day", "toDate(at)")]`.
            materialized;
            /// `ALIAS`, by column.
            aliases;
            /// `CODEC`, by column: `&[("at", "Delta, ZSTD(3)")]`.
            codecs;
            /// `TTL` of single columns: `&[("ip", "at + INTERVAL 30 DAY")]`.
            column_ttls;
        }

        /// `SETTINGS`, such as `&[("ttl_only_drop_parts", "1")]`.
        #[must_use]
        pub const fn settings(mut self, settings: &'static [(&'static str, &'static str)]) -> Self {
            self.storage.settings = settings;
            self
        }

        /// Data skipping indexes: name, expression, type and granularity, as in
        /// `("by_ip", "ip", "bloom_filter(0.01)", 4)`.
        #[must_use]
        pub const fn indexes(mut self, indexes: &'static [(&'static str, &'static str, &'static str, u64)]) -> Self {
            self.storage.indexes = indexes;
            self
        }

        /// Projections: name and query, as in `("by_day", "SELECT day, count() GROUP BY day")`.
        #[must_use]
        pub const fn projections(mut self, projections: &'static [(&'static str, &'static str)]) -> Self {
            self.storage.projections = projections;
            self
        }
    };
    ($($(#[$doc:meta])* $field:ident;)+) => {$(
        $(#[$doc])*
        ///
        /// # Panics
        /// When there is no such column. In [`clickhouse_table!`](crate::clickhouse_table) that is a compile error.
        #[must_use]
        pub const fn $field(mut self, values: &'static [(&'static str, &'static str)]) -> Self {
            let mut i = 0;
            while i < values.len() {
                assert!(
                    self.has_column(values[i].0),
                    concat!(stringify!($field), " names a column that the table does not have")
                );
                i += 1;
            }
            self.storage.$field = values;
            self
        }
    )+};
}

/// A materialized view that fills a table. Register it with [`clickhouse_view!`](crate::clickhouse_view).
///
/// ```
/// # use keephouse_app::{clickhouse_view, table::ClickHouseView};
/// clickhouse_view!(ClickHouseView::new(
///     "views_by_day_mv",
///     "views_by_day",
///     "SELECT toDate(at) AS day, count() AS views FROM page_view GROUP BY day",
/// ));
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy)]
pub struct ClickHouseView {
    name: &'static str,
    to: &'static str,
    query: &'static str,
}

inventory::collect!(ClickHouseView);

impl ClickHouseView {
    /// `to` is the table that gets the rows.
    #[must_use]
    pub const fn new(name: &'static str, to: &'static str, query: &'static str) -> Self {
        Self { name, to, query }
    }
}

/// Every view that the program declares, by name: the order of linking is not stable.
#[must_use]
pub fn views() -> Vec<MaterializedView> {
    let view =
        |v: &ClickHouseView| MaterializedView { name: v.name.into(), to: v.to.into(), query: v.query.to_owned() };
    let mut all: Vec<MaterializedView> = inventory::iter::<ClickHouseView>.into_iter().map(view).collect();
    all.sort_by(|a, b| a.name.cmp(&b.name));
    all
}

/// Register a `ClickHouseTable`, in any crate of the program.
///
/// The linker drops a library crate that nothing in the program names, and its tables with it. `use my_crate as _;` in
/// `main.rs` keeps it.
#[macro_export]
macro_rules! clickhouse_table {
    ($table:expr $(,)?) => {
        $crate::__private::inventory::submit! { $table }
    };
}

/// Register a `ClickHouseView`, in any crate of the program.
#[macro_export]
macro_rules! clickhouse_view {
    ($view:expr $(,)?) => {
        $crate::__private::inventory::submit! { $view }
    };
}
