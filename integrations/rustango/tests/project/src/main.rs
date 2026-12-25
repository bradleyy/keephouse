//! A project with awkward migrations, for our own tests. The folder it runs in has those of rustango, and chooses with
//! them which of the gates below count. With `TENANTS` in its environment it has tenants, and `MIGRATIONS` says where
//! those of rustango are.
#![allow(clippy::print_stderr, reason = "every main of a rustango project says it so")]

use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use rust_decimal::Decimal;
use rustango::Model;
use rustango::sql::{Array, Auto, HStore, Vector};
use rustango_keephouse::{ClickHouseTable, after_clickhouse, clickhouse_table};

#[derive(Model)]
#[rustango(table = "shop_order", app = "shop")]
pub struct Order {
    #[rustango(primary_key)]
    pub id: Auto<i64>,
}

#[derive(Model)]
#[rustango(table = "shop_report", app = "shop")]
pub struct Report {
    #[rustango(primary_key)]
    pub id: Auto<i64>,
}

#[derive(Model)]
#[rustango(table = "hit", app = "shop", managed = false)]
pub struct Hit {
    #[rustango(primary_key)]
    pub id: i64,
    pub path: String,
}

clickhouse_table!(ClickHouseTable::of::<Hit>());

/// One table for the whole registry, which has no place where each tenant has a database of its own.
#[derive(Model)]
#[rustango(table = "signup", app = "shop", managed = false, scope = "registry")]
pub struct Signup {
    #[rustango(primary_key)]
    pub id: i64,
}

clickhouse_table!(ClickHouseTable::of::<Signup>());

/// Whatever a model can hold, so that a server sees each type that we choose.
#[derive(Model)]
#[rustango(table = "every_type", app = "shop", managed = false, db_table_comment = "it's all \\ here")]
pub struct EveryType {
    #[rustango(primary_key)]
    pub id: i64,
    pub small: i16,
    pub int: Option<i32>,
    pub single: Option<f32>,
    pub double: f64,
    #[rustango(default = "true")]
    pub flag: bool,
    #[rustango(default = "'it''s'", db_comment = "said by `them`")]
    pub text: Option<String>,
    #[rustango(max_length = 8, choices = "a:A, b:B")]
    pub choice: Option<String>,
    pub day: Option<NaiveDate>,
    pub clock: Option<NaiveTime>,
    pub plain_clock: NaiveTime,
    #[rustango(default = "now()")]
    pub at: DateTime<Utc>,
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

clickhouse_table!(
    ClickHouseTable::of::<EveryType>()
        .engine("ReplacingMergeTree(at)")
        .order_by(&["id", "at"])
        .primary_key(&["id"])
        .partition_by("toYYYYMM(at)")
        .ttl("at + INTERVAL 90 DAY")
        .codecs(&[("at", "Delta, ZSTD(3)")])
        .column_ttls(&[("text", "at + INTERVAL 30 DAY")])
        .settings(&[("ttl_only_drop_parts", "1"), ("index_granularity", "4096")])
        .indexes(&[("by_text", "text", "bloom_filter(0.01)", 4)])
);

after_clickhouse!("shop", "0002_report", ["0001_view"]);
after_clickhouse!("circle", "0001_initial", ["0002_after_circle"]);
after_clickhouse!("lost", "0001_initial", ["0009_no_such_file"]);
after_clickhouse!("unpasted", "0001_initial", ["0001_view"]);
after_clickhouse!("relay", "0002_moved", ["0001_view"]);
after_clickhouse!("relay", "0003_done", ["0002_after_moved"]);
after_clickhouse!("fork", "0002_right", ["0001_view"]);

#[rustango::main]
async fn main() -> std::process::ExitCode {
    let cli = rustango::manage::Cli::new().with_settings_from_env();
    let cli = match std::env::var("MIGRATIONS") {
        Ok(folder) => cli.migrations_dir(folder),
        Err(_) => cli,
    };
    #[cfg(any(feature = "tenancy", feature = "half-tenancy"))]
    let cli = match std::env::var("TENANTS").as_deref() {
        // All tenants log in as the user of the registry, and not each as its own.
        Ok("one login") => {
            let mut pools = rustango::tenancy::TenantPoolsConfig::default();
            pools.schema_tenant_roles = false;
            cli.with_tenant_pools(pools).tenancy()
        }
        Ok(_) => cli.tenancy(),
        Err(_) => cli,
    };
    if let Err(error) = cli.run().await {
        eprintln!("Error: {error}");
        return rustango::manage::exit_code(&*error);
    }
    std::process::ExitCode::SUCCESS
}
