//! A ClickHouse database for one test. Needs the feature `test`.

use std::sync::Arc;

use cot::config::ProjectConfig;
use keephouse_app::verbs;
use keephouse_core::sql::{Query, ident, literal};
use keephouse_core::{Error, Result};
use keephouse_migrate::{Engine, Options, Request, Set};

use crate::settings::{Settings, from_test_config};
use crate::{client, gate};

/// Let every [`after_clickhouse!`](crate::after_clickhouse) of this process pass, for tests that build only the SQL
/// database.
pub fn open_gates() {
    gate::open();
}

/// A new database on the server of the `[clickhouse]` section, with every migration applied.
///
/// ```no_run
/// use cot::config::ProjectConfig;
/// use cot_keephouse::test::TestClickHouse;
///
/// # async fn example() -> cot::Result<()> {
/// let mut config = ProjectConfig::from_toml("[clickhouse]\nurls = [\"http://localhost:8123\"]")?;
/// let clickhouse = TestClickHouse::new(&mut config).await?;
/// // A project that starts with `config` uses the new database now.
/// clickhouse.client()?.query("INSERT INTO page_view (path) VALUES ('/')").execute().await.map_err(cot::Error::internal)?;
/// clickhouse.cleanup().await
/// # }
/// ```
#[derive(Debug)]
pub struct TestClickHouse {
    server: Settings,
    settings: Settings,
}

impl TestClickHouse {
    /// Changes `config` so that a project that starts with it uses the new database. Opens all gates, because a test
    /// does not build the two databases in the order of a deployment.
    ///
    /// # Errors
    /// When ClickHouse does not answer or a migration fails. Also when `CLICKHOUSE_URL` or `CLICKHOUSE_USER` is set and
    /// says something else than `config`: they win, and the test would run on another server.
    pub async fn new(config: &mut ProjectConfig) -> cot::Result<Self> {
        gate::open();
        Self::create(config).await.map_err(cot::Error::internal)
    }

    async fn create(config: &mut ProjectConfig) -> Result<Self> {
        let server = from_test_config(config)?;
        let name = format!("test_{}_{}", server.database, uuid::Uuid::new_v4().simple());
        let mut settings = server.clone();
        settings.database.clone_from(&name);
        let this = Self { server, settings };
        let set = verbs::read(&this.settings)?;
        this.on_server("CREATE DATABASE", "").await?;
        if let Err(error) = this.migrate(&set).await {
            // The caller gets nothing that it could clean up with.
            return Err(match this.remove().await {
                Ok(()) => error,
                Err(left) => Error::Other(format!("{error}. The database {name} is still there: {left}").into()),
            });
        }
        let section = config.extra.get_mut("clickhouse").and_then(|section| section.as_table_mut());
        section.ok_or_else(|| Error::Config("[clickhouse] is gone".into()))?.insert("database".into(), name.into());
        Ok(this)
    }

    async fn migrate(&self, set: &Set) -> Result<()> {
        let satisfied = set.migrations.iter().flat_map(|m| m.waits_for.clone()).collect();
        self.engine().await?.apply(set, &Request { satisfied, ..Request::default() }, None).await.map(|_| ())
    }

    async fn engine(&self) -> Result<Engine> {
        Engine::connect(self.settings.target()?, Options::default(), Arc::new(|_| ())).await
    }

    /// Say `what` about the test's database, on every host.
    async fn on_server(&self, what: &str, end: &str) -> Result<()> {
        let target = self.server.target()?;
        let cluster = target.cluster.as_ref().map_or_else(String::new, |name| format!(" ON CLUSTER {}", literal(name)));
        let sql = format!("{what} {}{cluster}{end}", ident(&self.settings.database));
        target.sql.execute(&target.nodes[0], &Query::new(sql)).await
    }

    async fn remove(&self) -> Result<()> {
        let forget = async { self.engine().await?.forget().await };
        let forgotten = forget.await;
        self.on_server("DROP DATABASE", " SYNC").await?;
        forgotten
    }

    /// # Errors
    /// When the `[clickhouse]` section is not usable.
    pub fn client(&self) -> cot::Result<clickhouse::Client> {
        client::build(&self.settings).map_err(cot::Error::internal)
    }

    /// Drop the database. A test that fails before this leaves it, to look at. Its name starts with `test_`.
    ///
    /// # Errors
    /// When ClickHouse does not answer.
    pub async fn cleanup(self) -> cot::Result<()> {
        self.remove().await.map_err(cot::Error::internal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A process cannot change its own environment safely, so this runs itself again in another one.
    #[test]
    fn a_shell_that_names_another_server_stops_the_test() {
        if std::env::var_os("CLICKHOUSE_URL").is_none() {
            let run = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "test::tests::a_shell_that_names_another_server_stops_the_test"])
                .env("CLICKHOUSE_URL", "http://127.0.0.1:2")
                .output()
                .unwrap();
            let out = String::from_utf8_lossy(&run.stdout);
            assert!(run.status.success() && out.contains("1 passed"), "{out}");
            return;
        }
        let mut config = ProjectConfig::from_toml("[clickhouse]\nurls = [\"http://127.0.0.1:1\"]").unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let error = runtime.block_on(TestClickHouse::new(&mut config)).unwrap_err().to_string();
        assert!(error.contains("Unset CLICKHOUSE_URL"), "{error}");
    }
}
