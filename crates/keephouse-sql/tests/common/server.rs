//! Real servers in Docker, shared by the test programs.

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde_json::{Value, json};

/// The oldest version that keephouse supports, the last long-term one, and the newest.
pub const VERSIONS: [&str; 3] = ["26.3", "26.8", "26.12"];
pub const NEWEST: &str = VERSIONS[2];

/// `docker` with a fresh container name, and with the limits every container here has.
pub fn docker(action: &[&str], version: &str) -> (Command, String) {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let name = format!("kh-test-sql-{}-{}", std::process::id(), COUNT.fetch_add(1, Ordering::Relaxed));
    let mut command = Command::new("docker");
    command.args(action);
    command.args(["--rm", "--name", &name, "--memory=1500m", "--cpus=2", "--entrypoint", "clickhouse"]);
    // Only `run` gets input. A `create` with input would wait for rows that never come.
    command.args((action == ["run"]).then_some("-i"));
    command.arg(format!("clickhouse/clickhouse-server:{version}"));
    (command, name)
}

pub fn finish(command: Command, input: &str) -> String {
    let shown = format!("{command:?}");
    try_finish(command, input).unwrap_or_else(|error| panic!("{shown}: {error}"))
}

/// The output, or what the program wrote as its error.
pub fn try_finish(mut command: Command, input: &str) -> Result<String, String> {
    command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().expect("docker runs");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    if output.status.success() { Ok(text(output.stdout)) } else { Err(text(output.stderr)) }
}

/// Runs the `clickhouse` program in a throwaway container. The newest images have no shell.
pub fn clickhouse(version: &str, args: &[&str], input: &str) -> String {
    let (mut command, _) = docker(&["run"], version);
    command.args(args);
    finish(command, input)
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
        let folder = tempfile::tempdir().unwrap();
        let config = folder.path().join("cluster.xml");
        std::fs::write(&config, CONFIG).unwrap();
        // The server must own its data.
        let (mut create, container) = docker(&["create", "--user", "clickhouse"], version);
        create.args(["server", "--config-file=/etc/clickhouse-server/config.xml"]);
        finish(create, "");
        let server = Self { container };
        let mut copy = Command::new("docker");
        copy.arg("cp").arg(&config).arg(format!("{}:/etc/clickhouse-server/config.d/", server.container));
        finish(copy, "");
        let mut start = Command::new("docker");
        start.args(["start", &server.container]);
        finish(start, "");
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
        let mut client = Command::new("docker");
        client.args(["exec", "-i", &self.container, "clickhouse", "client", "--ignore-error"]);
        client.args(["--database", if has_shop { "shop" } else { "default" }]);
        let input: String = statements.iter().map(|sql| format!("{sql}\n;\n")).collect();
        client.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
        let mut child = client.spawn().expect("docker runs");
        let mut stdin = child.stdin.take().unwrap();
        std::thread::scope(|scope| {
            // It prints while it still reads.
            scope.spawn(move || stdin.write_all(input.as_bytes()).unwrap());
            String::from_utf8(child.wait_with_output().unwrap().stdout).unwrap()
        })
    }

    pub fn run(&self, sql: &str) -> Result<String, String> {
        let mut client = Command::new("docker");
        client.args(["exec", "-i", &self.container, "clickhouse", "client", "--distributed_ddl_task_timeout=170"]);
        try_finish(client, sql)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container]).output();
    }
}
