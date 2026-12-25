//! What the shop knows, in both databases.

use chrono::{DateTime, Utc};
use rustango::Model;
use rustango::sql::Auto;
use rustango_keephouse::{ClickHouseTable, after_clickhouse, clickhouse_table};

#[derive(Model)]
#[rustango(table = "product")]
pub struct Product {
    #[rustango(primary_key)]
    pub id: Auto<i64>,
    #[rustango(max_length = 100)]
    pub name: String,
}

/// `managed = false` keeps it out of the SQL database, and `access = "never"` out of the admin.
#[derive(Model)]
#[rustango(table = "page_view", managed = false, access = "never")]
pub struct PageView {
    #[rustango(primary_key)]
    pub id: uuid::Uuid,
    pub path: String,
    pub product_id: Option<i64>,
    pub at: DateTime<Utc>,
}

clickhouse_table!(
    ClickHouseTable::of::<PageView>()
        .order_by(&["path", "at"])
        .partition_by("toYYYYMM(at)")
        .ttl("at + INTERVAL 90 DAY")
        .defaults(&[("id", "generateUUIDv4()"), ("at", "now64(6)")])
);

// The old table with the views may only go once the new one is there.
after_clickhouse!("project", "0002_views_moved", ["0001_page_view"]);
