//! One server for all tests of the binary. Each test has a database, a user and a folder of its own.
//!
//! `KH_CLICKHOUSE` chooses the version.
#![allow(dead_code, reason = "shared by two test binaries")]

use std::io::{Read as _, Write as _};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Refusal, Result};
use keephouse_migrate::cluster::Target;
use keephouse_migrate::connect::by_address;
use keephouse_migrate::generate::{Answers, Draft, Schema};
use keephouse_migrate::{Engine, Goal, Options, Request, Set, Source};
use keephouse_server::Credentials;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, SemaphorePermit};

static SERVER: LazyLock<Server> = LazyLock::new(|| {
    let version = std::env::var("KH_CLICKHOUSE").unwrap_or_else(|_| "26.12.5.12".into());
    Server::start(&version)
});

/// The first user may make others.
const USERS: &str =
    "<clickhouse><users><default><access_management>1</access_management></default></users></clickhouse>";

/// For replicated tables with a single replica. The usual path needs ON CLUSTER, which one server does
/// not get.
const KEEPER: &str = "<clickhouse><keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>
<log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
<snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
<raft_configuration><server><id>1</id><hostname>localhost</hostname><port>9234</port></server></raft_configuration>
</keeper_server><zookeeper><node><host>localhost</host><port>9181</port></node></zookeeper>
<default_replica_path>/tables/{database}/{table}</default_replica_path>
<macros><replica>a</replica></macros></clickhouse>";

pub struct Server {
    container: String,
    port: u16,
}

/// The server is small, so only so many tests use it at a time.
static SEATS: Semaphore = Semaphore::const_new(5);

pub struct Place {
    /// Of the database and of the user.
    pub name: String,
    pub folder: tempfile::TempDir,
    pub engine: Engine,
    _seat: Option<SemaphorePermit<'static>>,
}

impl Server {
    pub fn start(version: &str) -> Self {
        let base = std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-migrate".into());
        let container = format!("{base}-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        // Removes the container when this process ends, however it ends: its input closes then.
        let mut reaper = Command::new("sh");
        std::os::unix::process::CommandExt::process_group(&mut reaper, 0);
        reaper.args(["-c", &format!("cat; docker rm -f -v {container}")]);
        std::mem::forget(reaper.stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap());
        // In memory, because hundreds of tables are made and dropped, and each waits for the disk.
        let disk = "--tmpfs=/var/lib/clickhouse:uid=101,gid=101,size=700m";
        let limits =
            ["--memory=1500m", "--cpus=2", "-p", "127.0.0.1::8123", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1", disk];
        let image = format!("clickhouse/clickhouse-server:{version}");
        docker(&[&["create", "--name", &container], &limits[..], &[&image]].concat());
        for (folder, text) in [("users.d", USERS), ("config.d", KEEPER)] {
            let mut file = tempfile::NamedTempFile::new().unwrap();
            file.write_all(text.as_bytes()).unwrap();
            std::fs::set_permissions(file.path(), std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
            let place = format!("{container}:/etc/clickhouse-server/{folder}/zz.xml");
            docker(&["cp", "-q", file.path().to_str().unwrap(), &place]);
        }
        docker(&["start", &container]);
        let port = docker(&["port", &container, "8123/tcp"]);
        let port = port.lines().next().unwrap().rsplit(':').next().unwrap().parse().unwrap();
        let this = Self { container, port };
        let start = Instant::now();
        while !this.answers() {
            assert!(start.elapsed() < Duration::from_secs(120), "the server does not start");
            std::thread::sleep(Duration::from_millis(300));
        }
        this
    }

    fn target(&self, user: &str) -> Target {
        let address = format!("http://127.0.0.1:{}", self.port);
        by_address(&[address], None, None, &Credentials::new(user, None).unwrap()).unwrap()
    }

    pub async fn connect(&self, user: &str) -> Engine {
        engine(self.target(user)).await
    }

    fn answers(&self) -> bool {
        let answer = std::net::TcpStream::connect(("127.0.0.1", self.port)).and_then(|mut stream| {
            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
            stream.write_all(b"GET /ping HTTP/1.0\r\n\r\n")?;
            let mut text = String::new();
            stream.read_to_string(&mut text).map(|_| text.starts_with("HTTP/1.0 200"))
        });
        answer.unwrap_or(false)
    }

    /// Statements as `default`, straight to the server.
    fn try_run(&self, sql: &str) -> Result<String, String> {
        let mut client = Command::new("docker");
        client.args(["exec", "-i", &self.container, "clickhouse", "client", "--multiquery", "--format", "TSVRaw"]);
        let mut client = client.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        client.stdin.take().unwrap().write_all(sql.as_bytes()).unwrap();
        let output = client.wait_with_output().unwrap();
        if output.status.success() {
            Ok(String::from_utf8(output.stdout).unwrap().trim_end().to_owned())
        } else {
            Err(String::from_utf8_lossy(&output.stderr).into_owned())
        }
    }
}

async fn engine(target: Target) -> Engine {
    let options = Options { lease: Duration::from_secs(15), ..Options::default() };
    Engine::connect(target, options, Arc::new(|_| {})).await.unwrap()
}

/// Answers the first statement with this text as a server does that is short of memory.
struct Tired {
    sql: Arc<dyn Sql>,
    text: String,
    is_done: AtomicBool,
}

#[async_trait::async_trait]
impl Sql for Tired {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.sql.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        if query.sql.contains(&self.text) && !self.is_done.swap(true, Ordering::SeqCst) {
            let message = "(total) memory limit exceeded: would use 747.88 MiB. (MEMORY_LIMIT_EXCEEDED)";
            return Err(Error::Sql { node: node.name.clone(), code: Some(241), message: message.into() });
        }
        self.sql.execute(node, query).await
    }
}

pub fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    assert!(output.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

/// Statements as `default`, straight to the server.
pub fn run(sql: &str) -> String {
    SERVER.try_run(sql).unwrap_or_else(|error| {
        let short = |text: &str| text.chars().take(1500).collect::<String>();
        panic!("{}: {}", short(sql), short(&error))
    })
}

pub fn try_run(sql: &str) -> Result<String, String> {
    SERVER.try_run(sql)
}

pub fn renamed(pairs: &[(&str, &str)]) -> Answers {
    Answers { renamed: pairs.iter().map(|(a, b)| ((*a).into(), (*b).into())).collect(), ..Answers::default() }
}

pub fn dropped(names: &[&str]) -> Answers {
    Answers { dropped: names.iter().map(ToString::to_string).collect(), ..Answers::default() }
}

pub fn none() -> Answers {
    Answers::default()
}

/// A MergeTree table sorted by `id`, from its other columns as `name type` and more keys.
pub fn table(name: &str, columns: &[(&str, &str)], more: Value) -> Value {
    let columns = std::iter::once(&("id", "UInt64")).chain(columns);
    let columns: Vec<Value> = columns.map(|(name, kind)| json!({"name": name, "type": kind})).collect();
    let mut table = json!({"name": name, "engine": "MergeTree", "order_by": ["id"], "columns": columns});
    for (key, value) in more.as_object().unwrap() {
        table[key] = value.clone();
    }
    table
}

pub fn one(table: &Value) -> Schema {
    schema(&json!([table]), &json!([]))
}

/// What a refusal says.
pub fn refusals<T: std::fmt::Debug>(result: Result<T>) -> Vec<Refusal> {
    match result {
        Err(Error::Refused(refusals)) => refusals,
        other => panic!("not refused: {other:?}"),
    }
}

pub fn schema(tables: &Value, views: &Value) -> Schema {
    let json = json!({"format": 1, "tables": tables, "materialized_views": views});
    Schema::parse(&json.to_string()).unwrap()
}

impl Place {
    pub async fn new(name: &str) -> Self {
        Self::with_rights(name, "CURRENT GRANTS(ALL ON *.*)").await
    }

    pub async fn with_rights(name: &str, rights: &str) -> Self {
        let seat = SEATS.acquire().await.unwrap();
        Self { _seat: Some(seat), ..Self::open(name, rights).await }
    }

    /// Another one for the same test.
    pub async fn beside(&self, name: &str) -> Self {
        Self::open(name, "CURRENT GRANTS(ALL ON *.*)").await
    }

    async fn open(name: &str, rights: &str) -> Self {
        let setup = format!(
            "DROP DATABASE IF EXISTS {name}; CREATE DATABASE {name};
             DROP USER IF EXISTS {name}; CREATE USER {name} IDENTIFIED WITH no_password DEFAULT DATABASE {name};
             GRANT {rights} TO {name};"
        );
        tokio::task::spawn_blocking(move || run(&setup)).await.unwrap();
        Self {
            name: name.into(),
            folder: tempfile::tempdir().unwrap(),
            engine: SERVER.connect(name).await,
            _seat: None,
        }
    }

    /// Through a server that fails once, at a statement with this text.
    pub async fn tired(&self, text: &str) -> Engine {
        let target = SERVER.target(&self.name);
        let tired = Tired { sql: target.sql.clone(), text: text.into(), is_done: AtomicBool::new(false) };
        engine(Target { sql: Arc::new(tired), ..target }).await
    }

    pub fn write(&self, file: &str, sql: &str) {
        std::fs::write(self.folder.path().join(file), sql).unwrap();
    }

    pub fn set(&self) -> Set {
        Set::read(&[Source { scope: None, folder: self.folder.path().into() }]).unwrap()
    }

    pub async fn make(&self, schema: &Schema, answers: &Answers) -> Result<Draft> {
        self.engine.make(&self.set(), None, schema, answers).await
    }

    /// Make the file, and make sure that nothing is missing after it. Returns its text.
    pub async fn step(&self, schema: &Schema, answers: &Answers) -> String {
        let draft = self.make(schema, answers).await.unwrap();
        assert_eq!(draft.questions, []);
        let path = draft.write(self.folder.path(), None).unwrap().unwrap();
        let text = std::fs::read_to_string(path).unwrap();
        let again = self.make(schema, &Answers::default()).await.unwrap();
        assert_eq!(again.steps, [], "after\n{text}");
        again.check().unwrap();
        text
    }

    pub async fn apply(&self) {
        self.engine.apply(&self.set(), &Request::default(), None).await.unwrap();
        assert_eq!(self.engine.check(&self.set()).await.unwrap().findings, []);
    }

    pub async fn revert(&self, migration: &str) {
        let back = Request { goal: Goal::Revert(migration.into()), ..Request::default() };
        self.engine.apply(&self.set(), &back, None).await.unwrap();
    }

    /// Statements in the live database.
    pub fn run(&self, sql: &str) -> String {
        run(&format!("USE {}; {sql}", self.name))
    }

    /// The live tables and views as the server spells them, without the name of the database.
    pub fn live(&self) -> Vec<String> {
        tables(&self.name)
    }

    /// The databases that this user has made for a while and that are still there.
    pub fn left_over(&self) -> String {
        run(&format!(
            "SYSTEM FLUSH LOGS;
             SELECT name FROM system.databases WHERE name IN (
                 SELECT extract(query, 'keephouse_make_[0-9a-z_]+') FROM system.query_log
                 WHERE user = '{}' AND query_kind = 'Create' AND query LIKE 'CREATE DATABASE%')",
            self.name
        ))
    }

    pub fn end(self) {
        run(&format!("DROP DATABASE {0}; DROP USER {0};", self.name));
    }
}

pub fn tables(database: &str) -> Vec<String> {
    let text = run(&format!(
        "SELECT create_table_query FROM system.tables WHERE database = '{database}' AND name NOT LIKE '.%' ORDER BY name"
    ));
    text.replace(&format!("{database}."), "").lines().map(str::to_owned).collect()
}
