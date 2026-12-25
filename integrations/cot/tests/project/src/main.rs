//! A project with awkward migrations, for our own tests. `APPS` chooses its apps.

use std::path::{Path, PathBuf};
use std::time::Duration;

use cot::cli::{Cli, CliMetadata};
use cot::db::migrations::{
    Field, MigrationContext, MigrationDependency, MigrationEngineError, Operation, SyncDynMigration, migration_op,
    wrap_migrations,
};
use cot::db::{Auto, DatabaseField, Identifier};
use cot::project::{MiddlewareContext, RegisterAppsContext, RootHandler, RootHandlerBuilder};
use cot::router::{Route, Router};
use cot::{App, AppBuilder, Project};
use cot_keephouse::{ClickHouse, ClickHouseMiddleware, ClickHouseTable, after_clickhouse, clickhouse_table};

clickhouse_table!(ClickHouseTable::new("hit", &[("id", "UInt64"), ("path", "String")]).order_by(&["id"]));

const fn create(table: &'static str) -> Operation {
    const ID: &[Field] = &[Field::new(Identifier::new("id"), <Auto<i64> as DatabaseField>::TYPE).auto().primary_key()];
    Operation::create_model().table_name(Identifier::new(table)).fields(ID).build()
}

/// Says when it begins and ends. In between it waits for the file that `UNTIL` names, or as many seconds as `SLOW` says.
#[migration_op]
async fn slow(_: MigrationContext<'_>) -> cot::db::Result<()> {
    say("slow begins");
    if let Some(file) = std::env::var_os("UNTIL").map(PathBuf::from) {
        // A test that fails takes the folder with it.
        while !file.exists() && file.parent().is_some_and(Path::exists) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    } else {
        let seconds = std::env::var("SLOW").ok().and_then(|seconds| seconds.parse().ok()).unwrap_or(1);
        tokio::time::sleep(Duration::from_secs(seconds)).await;
    }
    say("slow ends");
    Ok(())
}

fn say(text: &str) {
    use std::io::Write as _;
    let _ = writeln!(std::io::stderr(), "{text}");
}

#[migration_op]
async fn fail(_: MigrationContext<'_>) -> cot::db::Result<()> {
    Err(MigrationEngineError::Custom("this always fails".into()).into())
}

macro_rules! migrations {
    ($($module:ident: $app:literal $name:literal after [$($before:literal)?] $operations:expr;)*) => {$(
        mod $module {
            use super::*;

            #[derive(Debug, Copy, Clone)]
            pub struct Migration;

            impl cot::db::migrations::Migration for Migration {
                const APP_NAME: &'static str = $app;
                const MIGRATION_NAME: &'static str = $name;
                const DEPENDENCIES: &'static [MigrationDependency] =
                    &[$(MigrationDependency::migration($app, $before))?];
                const OPERATIONS: &'static [Operation] = $operations;
            }
        }
    )*};
}

migrations! {
    shop_1: "shop" "m_0001_initial" after [] &[create("shop__order")];
    shop_2: "shop" "m_0002_report" after ["m_0001_initial"] after_clickhouse!("0001_view", [create("shop__report")]);
    // Before `shop` in Cot's order, and needs what needs `shop`.
    audit_1: "audit" "m_0001_initial" after [] after_clickhouse!("0002_order_id", [create("audit__entry")]);
    // The gate is open when it begins, and it is not applied for a while.
    late_1: "late" "m_0001_initial" after []
        after_clickhouse!("0001_view", [Operation::custom(slow).build(), create("late__thing")]);
    slow_1: "slow" "m_0001_initial" after [] &[Operation::custom(slow).build(), create("slow__thing")];
    slow_2: "slow" "m_0002_next" after ["m_0001_initial"] &[create("slow__next")];
    // Two after the same one. Cot puts them in the order of their names.
    fork_1: "fork" "m_0001_initial" after [] &[create("fork__start")];
    fork_2a: "fork" "m_0002_a" after ["m_0001_initial"] &[create("fork__a")];
    fork_2b: "fork" "m_0002_b" after ["m_0001_initial"] after_clickhouse!("0001_view", [create("fork__b")]);
    // Both sides wait for each other more than once.
    relay_1: "relay" "m_0001_initial" after [] &[create("relay__start")];
    relay_2: "relay" "m_0002_moved" after ["m_0001_initial"]
        after_clickhouse!("0001_view", [create("relay__moved")]);
    relay_3: "relay" "m_0003_done" after ["m_0002_moved"]
        after_clickhouse!("0002_after_moved", [create("relay__done")]);
    broken_1: "broken" "m_0001_initial" after [] &[create("broken__thing"), Operation::custom(fail).build()];
    circle_1: "circle" "m_0001_initial" after [] after_clickhouse!("0001_needs_circle", []);
    lost_1: "lost" "m_0001_initial" after [] after_clickhouse!("0009_no_such_file", []);
}

struct Named(&'static str);

impl App for Named {
    fn name(&self) -> &'static str {
        self.0
    }

    fn migrations(&self) -> Vec<Box<SyncDynMigration>> {
        const ALL: &[&SyncDynMigration] = &[
            &shop_1::Migration,
            &shop_2::Migration,
            &audit_1::Migration,
            &late_1::Migration,
            &slow_1::Migration,
            &slow_2::Migration,
            &fork_1::Migration,
            &fork_2a::Migration,
            &fork_2b::Migration,
            &relay_1::Migration,
            &relay_2::Migration,
            &relay_3::Migration,
            &broken_1::Migration,
            &circle_1::Migration,
            &lost_1::Migration,
        ];
        wrap_migrations(ALL).into_iter().filter(|migration| migration.app_name() == self.0).collect()
    }
}

async fn count(ClickHouse(client): ClickHouse) -> cot::Result<String> {
    let count: u64 = client.query("SELECT count() FROM hit").fetch_one().await.map_err(cot::Error::internal)?;
    Ok(format!("{count} hits"))
}

struct Views;

impl App for Views {
    fn name(&self) -> &'static str {
        "views"
    }

    fn router(&self) -> Router {
        Router::with_urls([Route::with_handler("/", count)])
    }
}

struct Awkward;

impl Project for Awkward {
    fn cli_metadata(&self) -> CliMetadata {
        cot::cli::metadata!()
    }

    fn register_tasks(&self, cli: &mut Cli) {
        cli.add_task(cot_keephouse::commands());
    }

    fn register_apps(&self, apps: &mut AppBuilder, _: &RegisterAppsContext) {
        let chosen = std::env::var("APPS").unwrap_or_default();
        for name in ["audit", "broken", "circle", "fork", "late", "lost", "relay", "shop", "slow"] {
            if chosen.split(' ').any(|app| app == name) {
                apps.register(Named(name));
            }
        }
        apps.register_with_views(Views, "");
    }

    fn middlewares(&self, handler: RootHandlerBuilder, context: &MiddlewareContext) -> RootHandler {
        if std::env::var_os("NO_MIDDLEWARE").is_some() {
            return handler.build();
        }
        handler.main_handler_middleware(ClickHouseMiddleware::from_context(context)).build()
    }
}

#[cot::main]
fn main() -> impl Project {
    Awkward
}
