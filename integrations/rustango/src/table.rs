//! How ClickHouse stores a model.

use std::collections::BTreeMap;

use keephouse_app::table::{Pairs, Storage, has, of, views};
use keephouse_core::sql::literal;
use keephouse_core::{Error, Refusal, Result};
use keephouse_migrate::generate::{Column, FORMAT, Schema, Table};
use rustango::core::{FieldSchema, Model, ModelSchema, ModelScope};

use crate::types::clickhouse_type;

/// The ClickHouse table of a model, for `clickhouse make`. Register it with
/// [`clickhouse_table!`](crate::clickhouse_table).
///
/// ```
/// use chrono::{DateTime, Utc};
/// use rustango::Model;
/// use rustango_keephouse::{ClickHouseTable, clickhouse_table};
///
/// // `managed = false`: it is in ClickHouse only, so `dbmigrate make` leaves it alone.
/// #[derive(Model)]
/// #[rustango(table = "page_view", app = "shop", managed = false)]
/// pub struct PageView {
///     #[rustango(primary_key)]
///     pub id: uuid::Uuid,
///     pub path: String,
///     pub at: DateTime<Utc>,
/// }
///
/// clickhouse_table!(
///     ClickHouseTable::of::<PageView>()
///         .order_by(&["path", "at"])
///         .partition_by("toYYYYMM(at)")
///         .ttl("at + INTERVAL 90 DAY")
///         .codecs(&[("at", "Delta, ZSTD")])
/// );
/// # fn main() {}
/// ```
///
/// Columns, their types and their comments come from the model, which has to be `pub`. What stands here is ClickHouse
/// SQL, as in `CREATE TABLE`. A column that does not exist does not compile:
///
/// ```compile_fail,E0080
/// use rustango::Model;
/// use rustango_keephouse::{ClickHouseTable, clickhouse_table};
///
/// #[derive(Model)]
/// #[rustango(table = "hit", managed = false)]
/// pub struct Hit {
///     #[rustango(primary_key)]
///     pub id: i64,
/// }
/// clickhouse_table!(ClickHouseTable::of::<Hit>().order_by(&["idd"]));
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy)]
pub struct ClickHouseTable {
    model: &'static ModelSchema,
    storage: Storage,
    types: Pairs,
    allow_credentials: &'static [&'static str],
}

inventory::collect!(ClickHouseTable);

impl ClickHouseTable {
    /// The table of `M`: a `MergeTree`, sorted by the primary key of the model.
    #[must_use]
    pub const fn of<M: Model>() -> Self {
        Self { model: M::SCHEMA, storage: Storage::PLAIN, types: &[], allow_credentials: &[] }
    }

    keephouse_app::storage_methods!();

    const fn has_column(&self, name: &str) -> bool {
        self.model.field_by_column(name).is_some()
    }

    /// Another type than the one that belongs to the field, by column: `&[("host", "LowCardinality(String)")]`.
    ///
    /// # Panics
    /// When there is no such column. In [`clickhouse_table!`](crate::clickhouse_table) that is a compile error.
    #[must_use]
    pub const fn types(mut self, types: &'static [(&'static str, &'static str)]) -> Self {
        let mut i = 0;
        while i < types.len() {
            assert!(self.has_column(types[i].0), "types names a column that the table does not have");
            i += 1;
        }
        self.types = types;
        self
    }

    /// The sorting key, as column names.
    ///
    /// # Panics
    /// When there is no such column, or it can be NULL, which ClickHouse does not sort by. In
    /// [`clickhouse_table!`](crate::clickhouse_table) that is a compile error. If [`types`](Self::types) gives the column
    /// a type without NULL, that has to stand first.
    #[must_use]
    pub const fn order_by(mut self, columns: &'static [&'static str]) -> Self {
        let mut i = 0;
        while i < columns.len() {
            match self.model.field_by_column(columns[i]) {
                None => panic!("order_by names a column that the table does not have"),
                Some(field) => {
                    assert!(!field.nullable || has(self.types, columns[i]), "order_by names a column that can be NULL")
                }
            }
            i += 1;
        }
        self.storage.order_by = columns;
        self
    }

    /// Columns that hold passwords or tokens, and shall be in ClickHouse all the same. Without this they are refused.
    ///
    /// # Panics
    /// When there is no such column. In [`clickhouse_table!`](crate::clickhouse_table) that is a compile error.
    #[must_use]
    pub const fn allow_credentials(mut self, columns: &'static [&'static str]) -> Self {
        let mut i = 0;
        while i < columns.len() {
            assert!(self.has_column(columns[i]), "allow_credentials names a column that the table does not have");
            i += 1;
        }
        self.allow_credentials = columns;
        self
    }

    fn describe(&self) -> Result<Table, Vec<Refusal>> {
        let mut refusals = Vec::new();
        let mut columns = Vec::new();
        for field in self.model.fields {
            match self.column(field) {
                Ok(column) => columns.push(column),
                Err(reason) => refusals.push(self.unfit(format!("`{}` {reason}", field.column))),
            }
        }
        let mut table = self.storage.table(self.model.table, columns, self.model.db_table_comment.unwrap_or_default());
        if let Some(order_by) = table.order_by.as_mut().filter(|columns| columns.is_empty()) {
            order_by.extend(self.model.fields.iter().filter(|f| f.primary_key).map(|f| f.column.to_owned()));
            if order_by.is_empty() {
                refusals.push(self.unfit("has no sorting key. Add .order_by(&[...])".into()));
            }
        }
        if refusals.is_empty() { Ok(table) } else { Err(refusals) }
    }

    fn unfit(&self, reason: String) -> Refusal {
        Refusal::new("unfit-model", format!("the model {}: {reason}", self.model.name))
    }

    fn column(&self, field: &FieldSchema) -> Result<Column, String> {
        let name = field.column;
        if field.is_credential() && !self.allow_credentials.contains(&name) {
            return Err(format!(
                "holds a credential, which many more people can read in ClickHouse. Declare a model without it, or say \
                 .allow_credentials(&[\"{name}\"])"
            ));
        }
        let storage = &self.storage;
        let mut default = None;
        if !has(storage.defaults, name) && !has(storage.materialized, name) && !has(storage.aliases, name) {
            if let Some(expression) = field.generated_as {
                return Err(format!(
                    "is computed by the SQL database, as `{expression}`. Say the same in ClickHouse's SQL with \
                     .materialized(&[(\"{name}\", \"...\")])"
                ));
            }
            if let Some(theirs) = field.default {
                default = Some(translated(theirs).ok_or_else(|| {
                    format!(
                        "has the default `{theirs}`, which is SQL for the SQL database. Say it in ClickHouse's SQL with \
                         .defaults(&[(\"{name}\", \"...\")])"
                    )
                })?);
            }
        }
        let kind = of(self.types, name).map_or_else(|| clickhouse_type(field), Ok)?;
        let mut column = storage.column(name, kind);
        column.default = column.default.or(default);
        column.comment = field.db_comment.unwrap_or_default().to_owned();
        Ok(column)
    }
}

/// The default of a model, if ClickHouse surely reads it in the same way.
fn translated(sql: &str) -> Option<String> {
    let sql = sql.trim();
    if sql.parse::<i64>().is_ok() {
        return Some(sql.to_owned());
    }
    if let Some(text) = sql.strip_prefix('\'').and_then(|rest| rest.strip_suffix('\'')) {
        // A single quote would end the text, and databases differ about `\`.
        let is_plain = !text.replace("''", "").contains(['\'', '\\']);
        return is_plain.then(|| literal(&text.replace("''", "'")).to_string());
    }
    match sql.to_ascii_lowercase().as_str() {
        "true" => Some("true".to_owned()),
        "false" => Some("false".to_owned()),
        "now()" | "current_timestamp" => Some("now64(6, 'UTC')".to_owned()),
        _ => None,
    }
}

/// Everything that the program declares, by name: the order of linking is not stable.
///
/// # Errors
/// [`Error::Refused`] with every model that does not fit into ClickHouse, and with names that two tables have.
pub(crate) fn declared() -> Result<Schema> {
    schema(inventory::iter::<ClickHouseTable>)
}

/// Models of the registry, which have no place where each tenant has a database of its own.
pub(crate) fn of_the_registry() -> Vec<Refusal> {
    let all = inventory::iter::<ClickHouseTable>.into_iter();
    all.filter(|table| table.model.scope == ModelScope::Registry)
        .map(|table| {
            table.unfit(
                "belongs to the registry, and the setting `database` has one database for each tenant. Take its \
                 clickhouse_table! away"
                    .into(),
            )
        })
        .collect()
}

fn schema<'a>(tables: impl IntoIterator<Item = &'a ClickHouseTable>) -> Result<Schema> {
    let mut refusals = Vec::new();
    let mut models: BTreeMap<&str, &str> = BTreeMap::new();
    let mut found = Vec::new();
    for table in tables {
        // Two apps, or two schemas of PostgreSQL, may each have an `event`.
        if let Some(other) = models.insert(table.model.table, table.model.name) {
            let reason = format!("has the same table `{}` as the model {other}", table.model.table);
            refusals.push(table.unfit(reason).with_fix("ClickHouse has only one of each name. Rename one of them"));
        }
        match table.describe() {
            Ok(table) => found.push(table),
            Err(more) => refusals.extend(more),
        }
    }
    if !refusals.is_empty() {
        refusals.sort_by(|a, b| a.reason.cmp(&b.reason));
        return Err(Error::Refused(refusals));
    }
    found.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Schema { format: FORMAT, tables: found, materialized_views: views() })
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
    use rust_decimal::Decimal;
    use rustango::sql::{Array, Auto, HStore, Vector};

    use super::*;
    use crate::ClickHouseView;

    #[derive(rustango::Model)]
    #[rustango(table = "hit", app = "shop", managed = false, db_table_comment = "One row for each click")]
    #[allow(dead_code)]
    pub struct Hit {
        #[rustango(primary_key)]
        pub id: Auto<i64>,
        #[rustango(max_length = 8, choices = "web:Web, app:App", default = "'it''s'")]
        pub source: String,
        #[rustango(db_comment = "of the visitor")]
        pub ip: Option<String>,
        pub at: DateTime<Utc>,
        #[rustango(generated_as = "date(at)")]
        pub day: NaiveDate,
    }

    const HIT: ClickHouseTable = ClickHouseTable::of::<Hit>()
        .engine("ReplacingMergeTree(at)")
        .types(&[("ip", "IPv4")])
        .order_by(&["id", "ip"])
        .primary_key(&["id"])
        .partition_by("toYYYYMM(at)")
        .ttl("at + INTERVAL 1 YEAR")
        .materialized(&[("day", "toDate(at)")])
        .codecs(&[("id", "Delta, ZSTD(3)")])
        .column_ttls(&[("ip", "at + INTERVAL 30 DAY")])
        .settings(&[("ttl_only_drop_parts", "1"), ("storage_policy", "hot")])
        .indexes(&[("by_ip", "ip", "bloom_filter(0.01)", 4)])
        .projections(&[("by_day", "SELECT day, count() GROUP BY day")]);
    crate::clickhouse_table!(HIT);

    #[derive(rustango::Model)]
    #[rustango(table = "aside", app = "shop", managed = false)]
    #[allow(dead_code)]
    pub struct Aside {
        #[rustango(primary_key)]
        pub id: i64,
    }

    crate::clickhouse_table!(ClickHouseTable::of::<Aside>().engine("Null"));
    crate::clickhouse_view!(ClickHouseView::new("aside_mv", "aside", "SELECT id FROM hit"));

    #[test]
    fn the_description_is_what_the_generator_reads() {
        let json = serde_json::to_string(&declared().unwrap()).unwrap();
        let expected = r#"{"format":1,
            "tables":[
              {"name":"aside","columns":[{"name":"id","type":"Int64"}],"engine":"Null"},
              {"name":"hit","engine":"ReplacingMergeTree(at)","order_by":["id","ip"],"primary_key":["id"],
               "partition_by":"toYYYYMM(at)","ttl":"at + INTERVAL 1 YEAR","comment":"One row for each click",
               "columns":[
                 {"name":"id","type":"Int64","codec":"Delta, ZSTD(3)"},
                 {"name":"source","type":"LowCardinality(String)","default":"'it\\'s'"},
                 {"name":"ip","type":"IPv4","ttl":"at + INTERVAL 30 DAY","comment":"of the visitor"},
                 {"name":"at","type":"DateTime64(6, 'UTC')"},
                 {"name":"day","type":"Date32","materialized":"toDate(at)"}],
               "settings":{"storage_policy":"hot","ttl_only_drop_parts":1},
               "indexes":[{"name":"by_ip","expression":"ip","type":"bloom_filter(0.01)","granularity":4}],
               "projections":[{"name":"by_day","query":"SELECT day, count() GROUP BY day"}]}],
            "materialized_views":[{"name":"aside_mv","to":"aside","query":"SELECT id FROM hit"}]}"#;
        assert!(Schema::parse(&json).unwrap() == Schema::parse(expected).unwrap(), "{json}");
    }

    #[derive(rustango::Model)]
    #[rustango(table = "every_type", app = "shop", managed = false)]
    #[allow(dead_code)]
    pub struct EveryType {
        #[rustango(primary_key)]
        pub id: i64,
        pub small: i16,
        pub int: Option<i32>,
        pub single: f32,
        pub double: Option<f64>,
        pub flag: bool,
        pub text: Option<String>,
        #[rustango(max_length = 8, choices = "a:A, b:B")]
        pub choice: Option<String>,
        pub day: Option<NaiveDate>,
        pub clock: Option<NaiveTime>,
        pub at: Option<DateTime<Utc>>,
        pub uid: Option<uuid::Uuid>,
        pub doc: serde_json::Value,
        pub sized: Option<Decimal>,
        #[rustango(max_digits = 12, decimal_places = 2)]
        pub price: Decimal,
        pub blob: Vec<u8>,
        pub tags: Array<String>,
        pub ints: Array<i32>,
        pub bigs: Array<i64>,
        pub attrs: HStore,
        #[rustango(vector(dims = 3))]
        pub embedding: Vector,
    }

    #[test]
    fn every_type_has_its_match() {
        let table = ClickHouseTable::of::<EveryType>().describe().unwrap();
        let types: Vec<String> = table.columns.iter().map(|c| format!("{} {}", c.name, c.kind)).collect();
        let expected = [
            "id Int64",
            "small Int16",
            "int Nullable(Int32)",
            "single Float32",
            "double Nullable(Float64)",
            "flag Bool",
            "text Nullable(String)",
            "choice LowCardinality(Nullable(String))",
            "day Nullable(Date32)",
            "clock Nullable(Time64(6))",
            "at Nullable(DateTime64(6, 'UTC'))",
            "uid Nullable(UUID)",
            "doc String",
            "sized Nullable(Decimal(57, 28))",
            "price Decimal(12, 2)",
            "blob String",
            "tags Array(String)",
            "ints Array(Int32)",
            "bigs Array(Int64)",
            "attrs Map(String, Nullable(String))",
            "embedding Array(Float32)",
        ];
        assert_eq!(types, expected);
        assert_eq!(table.order_by.unwrap(), ["id"], "the primary key of the model");
    }

    #[derive(rustango::Model)]
    #[rustango(table = "aside", app = "other", managed = false)]
    #[allow(dead_code)]
    pub struct Unfit {
        #[rustango(primary_key)]
        pub id: i64,
        pub api_token: String,
        pub tags: Option<Array<String>>,
        pub span: rustango::sql::Range<i32>,
        #[rustango(default = "gen_random_uuid()")]
        pub key: uuid::Uuid,
        #[rustango(generated_as = "id * 2")]
        pub twice: i64,
    }

    #[test]
    fn what_does_not_fit_is_refused_all_at_once_and_can_be_overridden() {
        const PLAIN: ClickHouseTable = ClickHouseTable::of::<Unfit>();
        let other = ClickHouseTable::of::<Aside>();
        let Err(Error::Refused(refusals)) = schema([&other, &PLAIN]) else { panic!() };
        let all: Vec<String> = refusals.iter().map(ToString::to_string).collect();
        assert_eq!(all.len(), 6, "{all:#?}");
        for (reason, says) in [
            ("`api_token` holds a credential", ".allow_credentials(&[\"api_token\"])"),
            ("`tags` can be NULL", "Make the field required"),
            ("`span` is a ", ".types(&[(\"span\", \"...\")])"),
            ("`key` has the default `gen_random_uuid()`", ".defaults(&[(\"key\", \"...\")])"),
            ("`twice` is computed by the SQL database, as `id * 2`", ".materialized(&[(\"twice\", \"...\")])"),
            ("the same table `aside` as the model Aside", "Rename one of them"),
        ] {
            assert!(all.iter().any(|text| text.contains(reason) && text.contains(says)), "{reason}: {all:#?}");
        }

        const FIXED: ClickHouseTable = PLAIN
            .allow_credentials(&["api_token"])
            .types(&[("tags", "Array(String)"), ("span", "Tuple(Int32, Int32)")])
            .defaults(&[("key", "generateUUIDv4()")])
            .materialized(&[("twice", "id * 2")]);
        assert!(FIXED.describe().is_ok());
    }

    #[test]
    #[should_panic(expected = "can be NULL")]
    fn a_column_that_can_be_null_is_no_key() {
        let _ = ClickHouseTable::of::<Hit>().order_by(&["ip"]);
    }

    #[test]
    #[should_panic(expected = "codecs names a column")]
    fn a_codec_needs_its_column() {
        let _ = ClickHouseTable::of::<Hit>().codecs(&[("idd", "ZSTD")]);
    }

    #[test]
    fn a_default_is_taken_over_only_if_both_databases_read_it_alike() {
        for (theirs, ours) in [
            ("0", Some("0")),
            ("'open'", Some("'open'")),
            ("NOW()", Some("now64(6, 'UTC')")),
            ("TRUE", Some("true")),
            ("'{}'::jsonb", None),
            (r"'a\b'", None),
            ("'a' || 'b'", None),
            ("random()", None),
        ] {
            assert_eq!(translated(theirs).as_deref(), ours, "{theirs}");
        }
    }
}
