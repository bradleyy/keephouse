//! `Product` is in the SQL database, `PageView` in ClickHouse.

use chrono::{DateTime, Utc};
use clickhouse::Row;
use cot::db::{Auto, LimitedString, model};
use cot_keephouse::{ClickHouseTable, clickhouse_table};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[model]
pub struct Product {
    #[model(primary_key)]
    pub id: Auto<i64>,
    pub name: LimitedString<120>,
}

/// One row for each request.
#[derive(Debug, Row, Serialize, Deserialize)]
pub struct PageView {
    #[serde(with = "clickhouse::serde::uuid")]
    pub id: Uuid,
    pub path: String,
    /// Of [`Product`], if the page is about one.
    pub product_id: Option<i64>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::micros")]
    pub at: DateTime<Utc>,
}

clickhouse_table!(
    ClickHouseTable::new(
        "page_view",
        &[("id", "UUID"), ("path", "String"), ("product_id", "Nullable(Int64)"), ("at", "DateTime64(6, 'UTC')")]
    )
    .order_by(&["path", "at"])
    .partition_by("toYYYYMM(at)")
    .ttl("at + INTERVAL 90 DAY")
    .row::<PageView>()
);
