//! A folder with a configuration and migrations, a database on each side, and the program that works on them.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use rustango::sql::{Pool, raw_execute_pool, raw_query_pool};
use serde_json::Value;
use tempfile::TempDir;
use test_docker::{ClickHouse, Done, end};

#[derive(Debug, Clone, Copy)]
pub enum Sql {
    Sqlite,
    Postgres,
}

pub const BOTH: [Sql; 2] = [Sql::Sqlite, Sql::Postgres];

pub struct Project {
    pub folder: TempDir,
    pub clickhouse: &'static ClickHouse,
    /// On ClickHouse.
    pub database: String,
    pub sql: String,
    pub env: Vec<(&'static str, String)>,
}

/// The commands that it tells people to run, without `manage`.
pub fn commands(run: &Done) -> Vec<String> {
    run.quoted().filter_map(|text| text.strip_prefix("manage ")).map(str::to_owned).collect()
}

/// `view`, which a migration of rustango needs, and a column of it, which needs one of rustango's.
pub const VIEW: (&str, &str) =
    ("0001_view", "CREATE TABLE view (id UInt64) ENGINE = MergeTree ORDER BY id;\n-- down\nDROP TABLE view;");
pub const ORDER_ID: (&str, &str) = (
    "0002_order_id",
    "-- requires: rustango:shop:0001_initial\nALTER TABLE view ADD COLUMN order_id Nullable(Int64);\n\
     -- down\nALTER TABLE view DROP COLUMN order_id;",
);

impl Project {
    /// `apps` are folders of `tests/project/apps`, with rustango's migrations.
    pub fn new(sql: Sql, apps: &[&str], files: &[(&str, &str)]) -> Self {
        let clickhouse = test_docker::clickhouse();
        Self::on(clickhouse, clickhouse.database(), sql, apps, files)
    }

    pub fn on(
        clickhouse: &'static ClickHouse,
        database: String,
        sql: Sql,
        apps: &[&str],
        files: &[(&str, &str)],
    ) -> Self {
        let folder = tempfile::tempdir().unwrap();
        for name in ["config", "clickhouse"] {
            std::fs::create_dir(folder.path().join(name)).unwrap();
        }
        // Without it rustango logs a warning, to the standard output.
        std::fs::write(folder.path().join("config/default.toml"), "").unwrap();
        let sql = match sql {
            Sql::Sqlite => sqlite(folder.path(), "db"),
            Sql::Postgres => test_docker::postgres(),
        };
        let this = Self { folder, clickhouse, database, sql, env: Vec::new() };
        for app in apps {
            this.app(app);
        }
        this.configure(&format!("urls = [\"{}\"]", clickhouse.url()));
        for (name, text) in files {
            this.file(name, text);
        }
        this
    }

    fn app(&self, name: &str) {
        let to = self.folder.path().join(name).join("migrations");
        std::fs::create_dir_all(&to).unwrap();
        let from = Path::new(env!("CARGO_MANIFEST_DIR")).join("apps").join(name);
        for file in std::fs::read_dir(from).unwrap().map(Result::unwrap) {
            std::fs::copy(file.path(), to.join(file.file_name())).unwrap();
        }
    }

    pub fn configure(&self, text: &str) {
        let text = format!("database = \"{}\"\n{text}\n", self.database);
        std::fs::write(self.folder.path().join("config/clickhouse.toml"), text).unwrap();
    }

    /// Change a migration of rustango.
    pub fn edit(&self, file: &str, change: impl FnOnce(&mut Value)) {
        let path = self.folder.path().join(file);
        let mut json: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        change(&mut json);
        std::fs::write(&path, json.to_string()).unwrap();
    }

    /// Move or rename something in the folder.
    pub fn rename(&self, from: &str, to: &str) {
        let (from, to) = (self.folder.path().join(from), self.folder.path().join(to));
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::rename(from, to).unwrap();
    }

    pub fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.folder.path().join(format!("clickhouse/{name}.sql"));
        std::fs::write(&path, text).unwrap();
        path
    }

    pub fn command(&self, args: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_test-project"));
        command.args(args.split(' ').filter(|arg| !arg.is_empty())).current_dir(self.folder.path());
        for name in ["CLICKHOUSE_URL", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD", "RUSTANGO_ENV", "RUST_LOG"] {
            command.env_remove(name);
        }
        command.env("DATABASE_URL", &self.sql).envs(self.env.iter().map(|(name, value)| (name, value)));
        command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        command
    }

    #[track_caller]
    pub fn start(&self, args: &str) -> Child {
        self.command(args).spawn().unwrap()
    }

    pub fn run(&self, args: &str) -> Done {
        end(self.start(args))
    }

    /// The command that takes a migration back, with the consent that it needs.
    pub fn down(&self, migration: &str) -> String {
        format!("clickhouse down {migration} --yes --confirm {}", self.database)
    }

    /// Take the lock as another run would. It says what it came for: `up`, `down`, or nothing.
    pub fn lock_as(&self, place: &str, direction: Option<&str>) {
        self.clickhouse.lock_as(&self.database, place, direction, 120);
    }

    pub fn unlock(&self) {
        self.clickhouse.unlock(&self.database);
    }

    /// rustango's ledger, in the order in which it was written, with the state of those that are not applied.
    pub fn ledger(&self) -> Vec<String> {
        let sql = "SELECT app, id, state FROM __rustango_migrations_v2 WHERE app <> 'rustango' ORDER BY seq";
        let rows: Vec<(String, String, String)> = block_on(async {
            let pool = Pool::connect(&self.sql).await.unwrap();
            match raw_query_pool(sql, Vec::new(), &pool).await {
                Ok(rows) => rows,
                Err(error) if error.to_string().contains("__rustango_migrations_v2") => Vec::new(),
                Err(error) => panic!("{error}"),
            }
        });
        let row = |(app, id, state): (String, String, String)| {
            if state == "applied" { format!("{app}:{id}") } else { format!("{app}:{id} {state}") }
        };
        rows.into_iter().map(row).collect()
    }

    #[track_caller]
    pub fn change_sql(&self, statements: &[&str]) {
        block_on(async {
            let pool = Pool::connect(&self.sql).await.unwrap();
            for sql in statements {
                raw_execute_pool(sql, Vec::new(), &pool).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
            }
        });
    }

    pub fn ask(&self, sql: &str) -> String {
        self.clickhouse.sql(&self.database, sql)
    }

    pub fn tables(&self) -> String {
        self.clickhouse.tables(&self.database)
    }

    /// The rights that the README has below this title.
    pub fn rights(&self, title: &str, user: &str) -> Vec<String> {
        test_docker::rights(include_str!("../../../../README.md"), title, &self.database, user)
    }

    pub fn applied(&self) -> Vec<String> {
        let status = self.run("clickhouse status --json").json();
        let all = status["migrations"].as_array().unwrap().iter().filter(|m| m["state"] == "applied");
        all.map(|m| m["id"].as_str().unwrap().to_owned()).collect()
    }
}

pub fn sqlite(folder: &Path, name: &str) -> String {
    format!("sqlite://{}/{name}.sqlite3?mode=rwc", folder.display())
}

pub fn block_on<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(work)
}
