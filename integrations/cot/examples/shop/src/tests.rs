//! How to test a project that uses both databases.

use cot::config::ProjectConfig;
use cot::db::{Auto, LimitedString, Model as _};
use cot::project::{MiddlewareContext, RegisterAppsContext, RootHandler, RootHandlerBuilder};
use cot::test::{Client, TestDatabase, TestServerBuilder};
use cot::{AppBuilder, Project};
use cot_keephouse::ClickHouse;
use cot_keephouse::test::{TestClickHouse, open_gates};

use crate::models::Product;
use crate::{ShopProject, index, migrations};

/// The project with a configuration of its own, because Cot's `Client` asks the project for it.
struct TestProject(ProjectConfig);

impl Project for TestProject {
    fn config(&self, _: &str) -> cot::Result<ProjectConfig> {
        Ok(self.0.clone())
    }

    fn register_apps(&self, apps: &mut AppBuilder, context: &RegisterAppsContext) {
        ShopProject.register_apps(apps, context);
    }

    fn middlewares(&self, handler: RootHandlerBuilder, context: &MiddlewareContext) -> RootHandler {
        ShopProject.middlewares(handler, context)
    }
}

/// A database for one test, with all migrations.
async fn clickhouse() -> (ProjectConfig, TestClickHouse) {
    let mut config = ShopProject.config("test").unwrap();
    // These tests start a server of their own. Yours can use the one that `config/test.toml` names.
    config.extra["clickhouse"]["urls"] = vec![test_docker::clickhouse().url()].into();
    let clickhouse = TestClickHouse::new(&mut config).await.unwrap();
    (config, clickhouse)
}

async fn count(clickhouse: &TestClickHouse) -> u64 {
    clickhouse.client().unwrap().query("SELECT count() FROM page_view").fetch_one().await.unwrap()
}

#[cot::test]
#[ignore = "needs Docker"]
async fn a_handler_by_itself() {
    let (_, clickhouse) = clickhouse().await;
    index(ClickHouse(clickhouse.client().unwrap())).await.unwrap();
    assert_eq!(count(&clickhouse).await, 1);
    clickhouse.cleanup().await.unwrap();
}

#[cot::test]
#[ignore = "needs Docker"]
async fn the_whole_project() {
    let (config, clickhouse) = clickhouse().await;
    let mut client = Client::new(TestProject(config)).await;
    for views in 1..=2 {
        let response = client.get("/").await.unwrap();
        let text = String::from_utf8(response.into_body().into_bytes().await.unwrap().to_vec()).unwrap();
        assert_eq!(text, format!("This page was seen {views} times"));
    }
    assert_eq!(count(&clickhouse).await, 2);
    clickhouse.cleanup().await.unwrap();
}

#[cot::test]
async fn the_sql_database_without_clickhouse() {
    open_gates();
    let mut database = TestDatabase::new_sqlite().await.unwrap();
    database.add_migrations(migrations::MIGRATIONS.to_vec()).run_migrations().await;
    let mut product = Product { id: Auto::auto(), name: LimitedString::new("Lamp").unwrap() };
    product.insert(&database.database()).await.unwrap();
    database.cleanup().await.unwrap();
}

#[cot::e2e_test]
#[ignore = "needs Docker"]
async fn a_real_server_with_its_migrations() {
    let (config, clickhouse) = clickhouse().await;
    let server = TestServerBuilder::new(TestProject(config)).start().await;
    let address = server.address();
    let answer = tokio::task::spawn_blocking(move || {
        use std::io::{Read as _, Write as _};
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).unwrap();
        text
    });
    assert!(answer.await.unwrap().contains("seen 1 times"));
    server.close().await;
    clickhouse.cleanup().await.unwrap();
}
