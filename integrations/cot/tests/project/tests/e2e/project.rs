//! A folder with a configuration and migrations, a database on each side, and the program that works on them.

use std::io::{BufRead as _, BufReader, Read as _};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::thread::JoinHandle;
use std::time::Duration;

use cot::db::{Database, model};
use tempfile::TempDir;
use test_docker::{ClickHouse, Done, end, ended, wait_until_it_says};

#[derive(Debug, Clone, Copy)]
pub enum Sql {
    Sqlite,
    Postgres,
}

pub const BOTH: [Sql; 2] = [Sql::Sqlite, Sql::Postgres];

#[model(model_type = "internal")]
struct Row {
    #[model(primary_key)]
    id: i32,
    app: String,
    name: String,
}

pub struct Project {
    pub folder: TempDir,
    pub apps: &'static str,
    pub clickhouse: &'static ClickHouse,
    /// On ClickHouse.
    pub database: String,
    pub sql: String,
    pub env: Vec<(&'static str, String)>,
}

/// The commands that it tells people to run.
pub fn commands(run: &Done) -> Vec<String> {
    let is_one = |text: &&str| ["clickhouse ", "migration "].iter().any(|start| text.starts_with(start));
    run.quoted().filter(is_one).map(str::to_owned).collect()
}

/// `view`, which a migration of Cot needs, and a column of it, which needs one of Cot's.
pub const VIEW: (&str, &str) =
    ("0001_view", "CREATE TABLE view (id UInt64) ENGINE = MergeTree ORDER BY id;\n-- down\nDROP TABLE view;");
pub const ORDER_ID: (&str, &str) = (
    "0002_order_id",
    "-- requires: cot:shop:m_0001_initial\nALTER TABLE view ADD COLUMN order_id Nullable(Int64);\n\
     -- down\nALTER TABLE view DROP COLUMN order_id;",
);

impl Project {
    pub fn new(sql: Sql, apps: &'static str, files: &[(&str, &str)]) -> Self {
        let clickhouse = test_docker::clickhouse();
        Self::on(clickhouse, clickhouse.database(), sql, apps, files)
    }

    pub fn on(
        clickhouse: &'static ClickHouse,
        database: String,
        sql: Sql,
        apps: &'static str,
        files: &[(&str, &str)],
    ) -> Self {
        let folder = tempfile::tempdir().unwrap();
        std::fs::create_dir(folder.path().join("config")).unwrap();
        std::fs::create_dir(folder.path().join("clickhouse")).unwrap();
        let sql = match sql {
            Sql::Sqlite => format!("sqlite://{}/db.sqlite3?mode=rwc", folder.path().display()),
            Sql::Postgres => test_docker::postgres(),
        };
        let this = Self { folder, apps, clickhouse, database, sql, env: Vec::new() };
        this.configure(&format!("urls = [\"{}\"]", clickhouse.url()));
        for (name, text) in files {
            this.file(name, text);
        }
        this
    }

    pub fn configure(&self, clickhouse: &str) {
        let text = format!(
            "[database]\nurl = \"{}\"\n[clickhouse]\ndatabase = \"{}\"\n{clickhouse}\n",
            self.sql, self.database
        );
        std::fs::write(self.folder.path().join("config/dev.toml"), text).unwrap();
    }

    pub fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.folder.path().join(format!("clickhouse/{name}.sql"));
        std::fs::write(&path, text).unwrap();
        path
    }

    pub fn command(&self, args: &str) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_test-project"));
        command.args(args.split(' ').filter(|arg| !arg.is_empty())).current_dir(self.folder.path());
        for name in ["CLICKHOUSE_URL", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD"] {
            command.env_remove(name);
        }
        command.env("APPS", self.apps).envs(self.env.iter().map(|(name, value)| (name, value)));
        command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        command
    }

    pub fn run(&self, args: &str) -> Done {
        end(self.command(args).spawn().unwrap())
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

    /// Cot's slow migration takes until [`Self::go_on`], however slow this machine is.
    pub fn wait_for_us(&mut self) {
        self.env.push(("UNTIL", self.signal().display().to_string()));
    }

    pub fn go_on(&self) {
        std::fs::write(self.signal(), "").unwrap();
    }

    fn signal(&self) -> PathBuf {
        self.folder.path().join("go-on")
    }

    /// Start a run for both databases, and come back when Cot's slow migration is at work.
    pub fn in_the_middle(&self) -> Child {
        let mut child = self.command("clickhouse apply --with-cot --yes --json").spawn().unwrap();
        wait_until_it_says(child.stderr.as_mut().unwrap(), "slow begins");
        child
    }

    /// Start its web server, and wait until it is ready or gives up. Cot listens before it migrates, and says where only
    /// after that.
    pub fn serve(&self) -> Result<Server, Done> {
        let mut child = self.command("-l 127.0.0.1:0").spawn().unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap());
        let (found, port) = channel();
        let err = std::thread::spawn(move || {
            let (mut text, mut before) = (String::new(), 0);
            while lines.read_line(&mut text).unwrap() > 0 {
                if let Some(port) = text[before..].strip_prefix("Starting the server at http://127.0.0.1:") {
                    let _ = found.send(port.trim().parse().unwrap());
                }
                before = text.len();
            }
            text
        });
        match port.recv_timeout(Duration::from_secs(180)) {
            Ok(port) => Ok(Server { running: Some((child, err)), port }),
            Err(RecvTimeoutError::Disconnected) => Err(ended(child, err)),
            Err(RecvTimeoutError::Timeout) => {
                child.kill().unwrap();
                panic!("neither starts nor stops: {:?}", ended(child, err));
            }
        }
    }

    /// Cot's ledger, in the order in which it was written.
    pub fn ledger(&self) -> Vec<String> {
        self.on_sql(async |database| {
            match database.raw_as::<Row>("SELECT id, app, name FROM cot__migrations ORDER BY id").await {
                Ok(rows) => rows.iter().map(|row| format!("cot:{}:{}", row.app, row.name)).collect(),
                Err(error) if error.to_string().contains("cot__migrations") => Vec::new(),
                Err(error) => panic!("{error}"),
            }
        })
    }

    fn on_sql<T>(&self, work: impl AsyncFnOnce(&Database) -> T) -> T {
        block_on(async {
            let database = Database::new(self.sql.clone()).await.unwrap();
            let result = work(&database).await;
            database.close().await.unwrap();
            result
        })
    }

    #[track_caller]
    pub fn change_sql(&self, statements: &[&str]) {
        self.on_sql(async |database| {
            for statement in statements {
                database.raw(statement).await.unwrap_or_else(|error| panic!("{statement}: {error}"));
            }
        });
    }

    pub fn ask(&self, sql: &str) -> String {
        self.clickhouse.sql(&self.database, sql)
    }

    /// The rights that the README has below this title.
    pub fn rights(&self, title: &str, user: &str) -> Vec<String> {
        test_docker::rights(include_str!("../../../../README.md"), title, &self.database, user)
    }

    pub fn tables(&self) -> String {
        self.clickhouse.tables(&self.database)
    }

    pub fn applied(&self) -> Vec<String> {
        let status = self.run("clickhouse status --json").json();
        let all = status["migrations"].as_array().unwrap().iter().filter(|m| m["state"] == "applied");
        all.map(|m| m["id"].as_str().unwrap().to_owned()).collect()
    }
}

pub fn block_on<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(work)
}

pub struct Server {
    running: Option<(Child, JoinHandle<String>)>,
    port: u16,
}

impl Server {
    pub fn get(&self) -> String {
        get(self.port).unwrap()
    }

    /// End it, and return what it has said.
    pub fn stop(mut self) -> Done {
        let (mut child, err) = self.running.take().unwrap();
        child.kill().unwrap();
        ended(child, err)
    }
}

fn get(port: u16) -> std::io::Result<String> {
    use std::io::Write as _;
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(20)))?;
    stream.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut text = String::new();
    stream.read_to_string(&mut text)?;
    Ok(text)
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some((child, _)) = &mut self.running {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
