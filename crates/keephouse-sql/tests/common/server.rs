//! Real servers in Docker, shared by the test programs.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use keephouse_core::exec::Output;
use keephouse_testkit::docker::Cleanup;
use keephouse_testkit::docker::blocking::{self, docker_ok, put};
use serde_json::{Value, json};

/// The oldest version that keephouse supports, the last long-term one, and the newest.
pub const VERSIONS: [&str; 3] = ["26.3", "26.8", "26.12"];
pub const NEWEST: &str = VERSIONS[2];

/// `docker` with a fresh container name, and with the limits every container here has. Returns the name, and what it
/// printed.
pub fn docker(action: &[&str], version: &str, args: &[&str], input: &str) -> (String, String) {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let name = format!("kh-test-sql-{}-{}", std::process::id(), COUNT.fetch_add(1, Ordering::Relaxed));
    let limits = ["--rm", "--name", &name, "--memory=1500m", "--cpus=2", "--entrypoint", "clickhouse"];
    let image = format!("clickhouse/clickhouse-server:{version}");
    let done = blocking::docker(&[action, &limits, &[&image], args].concat(), input);
    assert!(done.success(), "{action:?} {args:?}: {}", done.stderr);
    (name, done.stdout)
}

/// Runs the `clickhouse` program in a throwaway container. The newest images have no shell.
pub fn clickhouse(version: &str, args: &[&str], input: &str) -> String {
    // A `create` with `-i` would wait for rows that never come.
    docker(&["run", "-i"], version, args, input).1
}

/// Evaluates `select` for each input row, which has the columns `id`, `old` and `new`.
pub fn evaluate(version: &str, select: &str, rows: &[Value]) -> Vec<Value> {
    let input: String = rows.iter().map(|row| format!("{row}\n")).collect();
    let query = format!("SELECT {select} FROM table ORDER BY id");
    let structure = "id UInt32, old String, new String";
    let args = ["local", "--input-format", "JSONEachRow", "--structure", structure, "--output-format", "JSONEachRow"];
    let output = clickhouse(version, &[&args[..], &["-q", &query]].concat(), &input);
    let results: Vec<Value> = output.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    assert_eq!(results.len(), rows.len());
    results
}

/// Which of these the server's parser takes. The client drops everything after one that it does not.
pub fn parses(version: &str, statements: &[String]) -> Vec<bool> {
    let rows: Vec<Value> =
        statements.iter().enumerate().map(|(id, sql)| json!({"id": id, "old": sql, "new": ""})).collect();
    let answers = evaluate(version, "formatQueryOrNull(old) IS NOT NULL AS good", &rows);
    answers.iter().map(|answer| answer["good"] == 1).collect()
}

/// A server that is its own Keeper and the only node of the cluster `c`.
pub struct Server {
    container: String,
    _cleanup: Cleanup,
}

impl Server {
    pub fn start(version: &str) -> Self {
        const CONFIG: &str = "<clickhouse>
            <keeper_server>
                <tcp_port>9181</tcp_port>
                <server_id>1</server_id>
                <raft_configuration>
                    <server><id>1</id><hostname>localhost</hostname><port>9234</port></server>
                </raft_configuration>
            </keeper_server>
            <zookeeper><node><host>localhost</host><port>9181</port></node></zookeeper>
            <macros><replica>r1</replica></macros>
            <distributed_ddl><path>/ddl</path></distributed_ddl>
            <remote_servers replace=\"1\">
                <c><shard><replica><host>localhost</host><port>9000</port></replica></shard></c>
            </remote_servers>
        </clickhouse>";
        // The server must own its data.
        let create = ["create", "--user", "clickhouse"];
        let command = ["server", "--config-file=/etc/clickhouse-server/config.xml"];
        let container = docker(&create, version, &command, "").0;
        let server = Self { _cleanup: Cleanup::of(&container), container };
        put(&server.container, "/etc/clickhouse-server/config.d/cluster.xml", CONFIG);
        docker_ok(&["start", &server.container]);
        let mut last = String::new();
        for _ in 0..240 {
            match server.run("SELECT count() FROM system.zookeeper WHERE path = '/'") {
                Ok(_) => return server,
                Err(error) => last = error,
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        panic!("ClickHouse {version} does not start: {last}");
    }

    /// Runs each of these in the database `shop`, if there is one, and goes on after an error. Returns
    /// what they print together. All of them have to parse.
    pub fn run_all(&self, statements: &[String]) -> String {
        let has_shop = self.run("EXISTS DATABASE shop").unwrap() == "1\n";
        let database = if has_shop { "shop" } else { "default" };
        let input: String = statements.iter().map(|sql| format!("{sql}\n;\n")).collect();
        let client = ["clickhouse", "client", "--ignore-error", "--database", database];
        self.exec(&client, &input).stdout
    }

    pub fn run(&self, sql: &str) -> Result<String, String> {
        let done = self.exec(&["clickhouse", "client", "--distributed_ddl_task_timeout=170"], sql);
        if done.success() { Ok(done.stdout) } else { Err(done.stderr) }
    }

    fn exec(&self, command: &[&str], input: &str) -> Output {
        blocking::docker(&[&["exec", "-i", &self.container], command].concat(), input)
    }
}
