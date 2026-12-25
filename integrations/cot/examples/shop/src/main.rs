//! A shop whose page views are in ClickHouse.

mod migrations;
mod models;
#[cfg(test)]
mod tests;

use cot::cli::{Cli, CliMetadata};
use cot::db::migrations::{SyncDynMigration, wrap_migrations};
use cot::html::Html;
use cot::project::{MiddlewareContext, RegisterAppsContext, RootHandler, RootHandlerBuilder};
use cot::router::{Route, Router};
use cot::{App, AppBuilder, Project};
use cot_keephouse::{ClickHouse, ClickHouseMiddleware};

use crate::models::PageView;

async fn index(ClickHouse(client): ClickHouse) -> cot::Result<Html> {
    let view = PageView { id: uuid::Uuid::now_v7(), path: "/".into(), product_id: None, at: chrono::Utc::now() };
    let mut insert = client.insert::<PageView>("page_view").await.map_err(cot::Error::internal)?;
    insert.write(&view).await.map_err(cot::Error::internal)?;
    insert.end().await.map_err(cot::Error::internal)?;

    let query = client.query("SELECT count() FROM page_view WHERE path = ?").bind("/");
    let views: u64 = query.fetch_one().await.map_err(cot::Error::internal)?;
    Ok(Html::new(format!("This page was seen {views} times")))
}

struct Shop;

impl App for Shop {
    fn name(&self) -> &'static str {
        env!("CARGO_PKG_NAME")
    }

    fn migrations(&self) -> Vec<Box<SyncDynMigration>> {
        wrap_migrations(migrations::MIGRATIONS)
    }

    fn router(&self) -> Router {
        Router::with_urls([Route::with_handler("/", index)])
    }
}

struct ShopProject;

impl Project for ShopProject {
    fn cli_metadata(&self) -> CliMetadata {
        cot::cli::metadata!()
    }

    fn register_tasks(&self, cli: &mut Cli) {
        cli.add_task(cot_keephouse::commands());
    }

    fn register_apps(&self, apps: &mut AppBuilder, _: &RegisterAppsContext) {
        apps.register_with_views(Shop, "");
    }

    fn middlewares(&self, handler: RootHandlerBuilder, context: &MiddlewareContext) -> RootHandler {
        handler.main_handler_middleware(ClickHouseMiddleware::from_context(context)).build()
    }
}

#[cot::main]
fn main() -> impl Project {
    ShopProject
}
