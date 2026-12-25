//! A real ClickHouse in a container keeps the contract, and the simulator answers as it does.
//!
//! The container is the reference: when a test here fails, the simulator or the contract is wrong.

#![allow(clippy::unwrap_used)]

mod common;

use std::process::{Output as Finished, Stdio};
use std::time::Duration;

use async_trait::async_trait;
use common::{Fits, VALUES};
use futures_util::StreamExt;
use keephouse_core::error::{Error, Result};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::keeper::Keeper;
use keephouse_core::lease::lock_path;
use keephouse_core::sql::{Query, Rows, Sql, literal};
use keephouse_core::{Node, tags};
use keephouse_server::system;
use keephouse_testkit::state::State;
use keephouse_testkit::{SimCluster, VERSION, contract};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::time::Instant;

/// Keeper is a process of its own in the same container, so that a test can stop it.
const KEEPER: &str = r"<clickhouse>
    <logger><level>warning</level><console>1</console></logger>
    <keeper_server>
        <tcp_port>9181</tcp_port>
        <server_id>1</server_id>
        <storage_path>/var/lib/clickhouse-keeper</storage_path>
        <raft_configuration><server><id>1</id><hostname>localhost</hostname><port>9234</port></server></raft_configuration>
    </keeper_server>
</clickhouse>";

/// The macros and the cluster are the ones that `sim()` has on `s1r1`.
const SERVER: &str = r#"<clickhouse>
    <zookeeper>
        <node><host>localhost</host><port>9181</port></node>
        <session_timeout_ms>SESSION</session_timeout_ms>
        <operation_timeout_ms>OPERATION</operation_timeout_ms>
    </zookeeper>
    <macros><cluster>sim</cluster><shard>1</shard><replica>s1r1</replica></macros>
    <remote_servers replace="1"><sim><shard>
        <internal_replication>true</internal_replication>
        <replica><host>localhost</host><port>9000</port></replica>
    </shard></sim></remote_servers>
    <max_server_memory_usage>1000000000</max_server_memory_usage>
    <!-- more -->
</clickhouse>"#;

async fn docker(args: &[&str], stdin: &[u8]) -> Finished {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut pipe = child.stdin.take().unwrap();
    // A command that does not read its input closes the pipe early. That is fine.
    let feed = async {
        let _ = pipe.write_all(stdin).await;
        drop(pipe);
    };
    tokio::join!(feed, child.wait_with_output()).1.unwrap()
}

async fn docker_ok(args: &[&str]) -> String {
    let done = docker(args, b"").await;
    assert!(done.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&done.stderr));
    String::from_utf8(done.stdout).unwrap().trim().to_owned()
}

/// One ClickHouse server, removed at the end also when the test fails. A call may take the given time
/// even when its own timeout is shorter: a busy Docker stalls now and then, and most tests here
/// compare answers, not speed.
struct Container(Node, Duration);

const PATIENCE: Duration = Duration::from_secs(180);

impl Container {
    /// `more` goes into the server's configuration.
    async fn start(what: &str, more: &str) -> Self {
        Self::start_with(what, VERSION, more, Duration::from_secs(3)).await
    }

    /// A Keeper session outlives the connection by `session`.
    async fn start_with(what: &str, version: &str, more: &str, session: Duration) -> Self {
        let name = format!("kh-test-testkit-{what}-{version}-{}", std::process::id());
        let image = format!("clickhouse/clickhouse-server:{version}");
        docker_ok(&[
            "create",
            "--name",
            &name,
            "--memory=1500m",
            "--cpus=2",
            "-e",
            "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
            &image,
        ])
        .await;
        let node = Node { name: "s1r1".into(), id: keephouse_core::NodeId::new(&name), ..sim().node("s1r1") };
        let container = Self(node, PATIENCE);
        // The server gives up a session when one answer of Keeper takes longer than an operation may,
        // so a short session does not survive a stall of Docker. The defaults are 30 s and 10 s.
        let millis = |time: Duration| time.as_millis().to_string();
        let server = SERVER.replace("<!-- more -->", more).replace("SESSION", &millis(session));
        let server = server.replace("OPERATION", &millis(session / 3));
        for (config, path) in [(&*server, "/etc/clickhouse-server/config.d/testkit.xml"), (KEEPER, "/etc/keeper.xml")] {
            let local = format!("{}/{name}.xml", env!("CARGO_TARGET_TMPDIR"));
            std::fs::write(&local, config).unwrap();
            docker_ok(&["cp", "-q", &local, &format!("{name}:{path}")]).await;
            std::fs::remove_file(&local).unwrap();
        }
        docker_ok(&["start", &name]).await;
        docker_ok(&["exec", "-d", &name, "clickhouse-keeper", "--config-file=/etc/keeper.xml"]).await;
        let up = Query::new("SELECT count() FROM system.zookeeper WHERE path = '/'");
        for _ in 0..240 {
            if container.query(&container.0, &up).await.is_ok() {
                return container;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        panic!("{name} did not start: {}", docker_ok(&["logs", "--tail", "50", &name]).await);
    }

    async fn sql(&self, node: &Node, query: &Query, readonly: bool) -> Result<Rows> {
        let mut args: Vec<String> = ["exec", "-i", node.id.as_str(), "clickhouse-client"].map(Into::into).into();
        args.extend(["--format=JSONCompact".into(), "--output_format_json_quote_64bit_integers=0".into()]);
        // Parameter values are read in ClickHouse's escaped text format.
        let escape = |v: &str| v.replace('\\', "\\\\").replace('\t', "\\t").replace('\n', "\\n").replace('\r', "\\r");
        // Except for arrays, which are read as they are.
        let as_is = |k: &str| query.sql.contains(&format!("{{{k}:Array"));
        let value = |k: &str, v: &str| if as_is(k) { v.to_owned() } else { escape(v) };
        args.extend(query.params.iter().map(|(k, v)| format!("--param_{k}={}", value(k, v))));
        args.extend(query.settings.iter().map(|(k, v)| format!("--{k}={v}")));
        if readonly {
            args.push("--readonly=2".into());
        }
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let done = tokio::time::timeout(query.timeout.max(self.1), docker(&args, query.sql.as_bytes())).await.map_err(
            |_| Error::Timeout {
                what: if query.secret { "a secret statement".into() } else { query.sql.clone() },
                after: query.timeout,
            },
        )?;
        if !done.status.success() {
            let mut message = String::from_utf8_lossy(&done.stderr).into_owned();
            let code = message.split_once("Code: ").and_then(|(_, rest)| rest.split('.').next()?.parse().ok());
            if query.secret {
                message = "the statement is secret".into();
            }
            return Err(Error::Sql { node: node.name.clone(), code, message });
        }
        if done.stdout.is_empty() {
            return Ok(Rows::default());
        }
        let mut body: Value = serde_json::from_slice(&done.stdout).unwrap();
        let columns = body["meta"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap().into()).collect();
        Ok(Rows { columns, rows: serde_json::from_value(body["data"].take()).unwrap() })
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker").args(["rm", "-f", "-v", self.0.id.as_str()]).output();
    }
}

#[async_trait]
impl Sql for Container {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.sql(node, query, true).await
    }
    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.sql(node, query, false).await.map(drop)
    }
}

#[async_trait]
impl NodeExec for Container {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        if !docker(&["inspect", node.id.as_str()], b"").await.status.success() {
            return Err(Error::NotSent { node: node.name.clone(), message: "no such container".into() });
        }
        let killed = || Error::Exec { node: node.name.clone(), status: "killed".into(), stderr: String::new() };
        let args = ["exec", "-i", node.id.as_str(), "bash"];
        let done = tokio::time::timeout(script.timeout, docker(&args, script.body.as_bytes()))
            .await
            .map_err(|_| Error::Timeout { what: script.label.clone(), after: script.timeout })?;
        Ok(Output {
            status: done.status.code().ok_or_else(killed)?,
            stdout: String::from_utf8(done.stdout).unwrap(),
            stderr: String::from_utf8_lossy(&done.stderr).into_owned(),
            truncated: false,
        })
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let script = r#"mkdir -p "$(dirname "$1")" && t=$(mktemp "$1.XXXXXX") && cat >"$t" && chmod "$2" "$t" \
            && chown "$3" "$t" && mv "$t" "$1""#;
        let mode = format!("{mode:o}");
        let done =
            docker(&["exec", "-i", node.id.as_str(), "sh", "-c", script, "sh", path, &mode, owner], contents).await;
        if done.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&done.stderr).into_owned();
        Err(Error::Exec { node: node.name.clone(), status: done.status.to_string(), stderr })
    }
}

fn sim() -> SimCluster {
    sim_with_replicas(1)
}

/// `s1r1` is set up as the server in the container is.
fn sim_with_replicas(replicas: u32) -> SimCluster {
    let sim = SimCluster::shape(1, replicas).colocated_keepers(1).build();
    sim.with(|s| {
        let machine = s.machine_mut("s1r1");
        machine.tags.insert(tags::HOST.into(), "localhost".into());
        machine.clickhouse.remote_servers = vec![vec!["localhost".into()]];
        let id = machine.id.clone();
        s.names.insert("localhost".into(), id);
        s.keeper.members.get_mut(&1).unwrap().host = "localhost".into();
    });
    sim
}

/// The oldest version that is supported, and the newest, whose plain image has no shell.
const OTHERS: [&str; 2] = ["26.3.84.3", "26.12.5.12-ubuntu"];

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_real_node_keeps_the_exec_contract() {
    let mut real = Container::start("exec", "").await;
    real.1 = Duration::ZERO;
    contract::exec::all(&real, &real.0).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_real_server_keeps_the_sql_contract() {
    for version in [OTHERS[0], VERSION, OTHERS[1]] {
        let mut real = Container::start_with("sql", version, "", Duration::from_secs(3)).await;
        real.1 = Duration::ZERO;
        contract::sql::all(&real, &real.0).await;
    }
}

const REPLICAS: &str = "SELECT database, table, engine, is_readonly, is_session_expired, zookeeper_path, \
    replica_name, replica_path, queue_size, inserts_in_queue, absolute_delay, total_replicas, active_replicas, \
    replica_is_active FROM system.replicas ORDER BY table";

/// Sends the same statements to both, and collects where the answers differ.
struct Both {
    sim: SimCluster,
    real: Container,
    differences: Vec<String>,
}

impl Both {
    fn compare(&mut self, sql: &str, sim: Result<Rows>, real: Result<Rows>) {
        // One line per row, so that a difference is easy to find.
        let lines = |result: &Result<Rows>| match result {
            Ok(rows) => std::iter::once(rows.columns.join(", "))
                .chain(rows.rows.iter().map(|row| {
                    // `absolute_delay` is the time since 1970 for a replica that never synced.
                    let stable = |v: &Value| {
                        let mut v = if v.as_u64() > Some(1_700_000_000) { "since 1970".into() } else { v.clone() };
                        // The order of the keys in a map means nothing.
                        v.sort_all_objects();
                        v
                    };
                    Value::from(row.iter().map(stable).collect::<Vec<_>>()).to_string()
                }))
                .collect(),
            Err(Error::Sql { code: Some(code), .. }) => vec![format!("error {code}")],
            Err(Error::Timeout { after, .. }) => vec![format!("no answer after {after:?}")],
            Err(other) => vec![other.to_string()],
        };
        let (left, right) = (lines(&sim), lines(&real));
        if left != right {
            let only = |a: &[String], b: &[String]| a.iter().filter(|l| !b.contains(l)).cloned().collect::<Vec<_>>();
            let why = |result: &Result<Rows>| result.as_ref().err().map(|e| format!(" ({e})")).unwrap_or_default();
            let (left, right) = (only(&left, &right).join("\n        "), only(&right, &left).join("\n        "));
            let (sim, real) = (why(&sim), why(&real));
            self.differences.push(format!("{sql}\n   sim: {left}{sim}\n  real: {right}{real}"));
        }
    }

    async fn query(&mut self, query: impl Into<String>) {
        self.query_with(Query::new(query)).await;
    }

    async fn query_with(&mut self, query: Query) {
        let sim = self.sim.query(&self.sim.node("s1r1"), &query).await;
        let real = self.real.query(&self.real.0, &query).await;
        self.compare(&query.sql, sim, real);
    }

    async fn execute(&mut self, sql: impl Into<String>) {
        self.execute_with(Query::new(sql)).await;
    }

    async fn execute_with(&mut self, query: Query) {
        let sim = self.sim.execute(&self.sim.node("s1r1"), &query).await.map(|()| Rows::default());
        let real = self.real.execute(&self.real.0, &query).await.map(|()| Rows::default());
        self.compare(&query.sql, sim, real);
    }

    async fn only_real(&self, sql: &str) {
        self.real.execute(&self.real.0, &Query::new(sql)).await.unwrap();
    }

    /// Users and roles only, because the simulator has no grants, quotas and profiles.
    async fn compare_access(&mut self) {
        for secrets in [0, 1] {
            let show = Query::new("SHOW ACCESS").setting("format_display_secrets_in_show_and_select", secrets);
            let mut seen = Vec::new();
            for (sql, node) in [(&self.sim as &dyn Sql, self.sim.node("s1r1")), (&self.real, self.real.0.clone())] {
                let mut rows = sql.query(&node, &show).await.unwrap();
                rows.rows.retain(|row| {
                    ["CREATE USER", "CREATE ROLE"].iter().any(|k| row[0].as_str().unwrap().starts_with(k))
                });
                // A salt is random, and the hash with it.
                for row in rows.rows.iter_mut().filter(|row| row[0].as_str().unwrap().starts_with("CREATE USER salted"))
                {
                    let words = row[0].as_str().unwrap().split(' ');
                    let shown = words.map(|w| if w.starts_with('\'') { "'random'" } else { w }).collect::<Vec<_>>();
                    row[0] = shown.join(" ").into();
                }
                seen.push(Ok(rows));
            }
            let real = seen.pop().unwrap();
            self.compare(&format!("SHOW ACCESS, secrets = {secrets}"), seen.pop().unwrap(), real);
        }
    }

    /// The project's own queries, read into its own structs.
    async fn compare_typed(&mut self) {
        self.sim.clear_journal();
        let mut seen = Vec::new();
        for (sql, node) in [(&self.sim as &dyn Sql, self.sim.node("s1r1")), (&self.real, self.real.0.clone())] {
            let mut replicas = system::replicas(sql, &node).await.unwrap();
            for replica in &mut replicas {
                // The simulator knows that Keeper or the keys are lost, but not in which words it is reported.
                if !replica.zookeeper_exception.is_empty() {
                    replica.zookeeper_exception = "some".into();
                }
                replica.last_queue_update_exception.clear();
                replica.readonly_secs = None;
            }
            let mut tables = system::tables(sql, &node).await.unwrap();
            tables.iter_mut().for_each(|t| t.bytes = t.bytes.map(|b| b.min(1)));
            let mut parts = system::parts(sql, &node).await.unwrap();
            parts.retain(|p| p.database != "system");
            parts.iter_mut().for_each(|p| p.bytes_on_disk = p.bytes_on_disk.min(1));
            let mut clusters = system::clusters(sql, &node).await.unwrap();
            for member in clusters.iter_mut().filter(|m| !m.host_address.is_empty()) {
                member.host_address = "some".into();
            }
            let keeper = system::keeper_connections(sql, &node).await;
            seen.push([
                format!("{replicas:#?}"),
                format!("{tables:#?}"),
                format!("{parts:#?}"),
                format!("{:#?}", system::replication_queue(sql, &node).await.unwrap()),
                system::server(sql, &node).await.unwrap().version,
                system::sees_every_table(sql, &node).await.unwrap().to_string(),
                format!("{clusters:#?}"),
                format!("{:?}", system::loading(sql, &node).await.unwrap()),
                keeper.map_or_else(
                    |_| "no Keeper".into(),
                    |k| format!("{} {} {}", k[0].name, k[0].port, k[0].is_expired),
                ),
            ]);
        }
        for (sim, real) in seen[0].iter().zip(&seen[1]).filter(|(sim, real)| sim != real) {
            self.differences.push(format!("typed query\n   sim: {sim}\n  real: {real}"));
        }
        // The same names in the same order, also when there are no rows.
        for call in self.sim.journal().0 {
            let query = Query::new(&call.text);
            let sim = self.sim.query(&self.sim.node("s1r1"), &query).await;
            let real = self.real.query(&self.real.0, &query).await;
            let columns = |rows: Rows| Rows { rows: vec![], ..rows };
            self.compare(&call.text, sim.map(columns), real.map(columns));
        }
    }

    async fn look(&mut self) {
        let mine = "database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')";
        for sql in [
            "SELECT name, engine FROM system.databases ORDER BY name".into(),
            "SELECT name, uuid FROM system.databases WHERE name = 'app'".into(),
            format!(
                "SELECT database, name, uuid, engine, is_temporary, create_table_query, total_rows \
                 FROM system.tables WHERE {mine} ORDER BY name"
            ),
            format!(
                "SELECT database, table, engine, name, partition_id, active, rows \
                 FROM system.parts WHERE active AND {mine} ORDER BY table, name"
            ),
            REPLICAS.into(),
            "SELECT database, table, replica_name, type, new_part_name FROM system.replication_queue".into(),
            "SELECT count() FROM system.tables WHERE engine LIKE 'Replicated%'".into(),
            "SELECT database, table, uuid, engine FROM system.dropped_tables ORDER BY table".into(),
            format!("SELECT count(), sum(rows), max(rows) AS m FROM system.parts WHERE {mine}"),
            "SELECT name FROM system.users ORDER BY name".into(),
            "SELECT name FROM system.roles ORDER BY name".into(),
            "SELECT cluster, shard_num, replica_num, host_name, port, is_local, internal_replication \
             FROM system.clusters"
                .into(),
        ] {
            self.query(sql).await;
        }
        let with_uuid = Query::new("SELECT create_table_query FROM system.tables WHERE database = 'app' ORDER BY name")
            .setting("show_table_uuid_in_table_create_query_if_not_nil", 1);
        self.query_with(with_uuid).await;
    }
}

/// Migrations read the lock of the node operations with SQL.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_simulator_shows_the_lock_like_a_real_server() {
    let mut both = Both { sim: sim(), real: Container::start("lock", "").await, differences: vec![] };
    let node = both.sim.node("s1r1");
    let lock = lock_path("sim");
    let read = |key: &str| {
        let (path, name) = key.rsplit_once('/').unwrap();
        let sql =
            "SELECT name, value, version FROM system.zookeeper WHERE path = {path:String} AND name = {name:String}";
        Query::new(sql).param("path", path).param("name", name)
    };
    // Before keephouse ever ran here, not even the parent exists.
    both.query_with(read(&lock)).await;

    let holder = r#"{"run":"1","operation":"it's","step":"a\"b"}"#;
    both.sim.create(&node, &lock, "x").await.unwrap();
    both.sim.set(&node, &lock, holder, 0).await.unwrap();
    let client = async |command: String| {
        let name = both.real.0.id.as_str();
        docker_ok(&["exec", name, "clickhouse-keeper-client", "-h", "localhost", "-p", "9181", "-q", &command]).await
    };
    for (at, _) in lock.match_indices('/').filter(|(at, _)| *at > 0) {
        client(format!("create '{}' 'x'", &lock[..at])).await;
    }
    client(format!("create '{lock}' 'x'")).await;
    client(format!("set '{lock}' {} 0", literal(holder))).await;
    both.query_with(read(&lock)).await;
    let shown = both.real.query(&both.real.0, &read(&lock)).await.unwrap();
    assert_eq!(shown.rows, [[Value::from("lock"), holder.into(), 1.into()]]);
    both.query_with(read("/keephouse/other/lock")).await;
    both.query("SELECT name FROM system.zookeeper WHERE path = '/keephouse'").await;
    both.query("SELECT name FROM system.zookeeper WHERE path IN ('/keephouse/sim', '/keephouse')").await;
    both.query("SELECT value FROM system.zookeeper WHERE name = 'lock'").await;
    both.query("SELECT value FROM system.zookeeper").await;

    docker_ok(&["exec", both.real.0.id.as_str(), "pkill", "-9", "-f", "keeper.xml"]).await;
    both.sim.with(|s| s.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), false));
    // Both take more than two minutes to say so. The usual timeout is over long before, so it must count here.
    both.real.1 = Duration::ZERO;
    both.query_with(read(&lock)).await;
    both.query_with(read(&lock).with_timeout(Duration::from_secs(300))).await;
    assert!(both.differences.is_empty(), "{}", both.differences.join("\n\n"));
}

/// A second server in the same container dies without a goodbye, and then Keeper falls silent.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_simulator_misses_a_loss_for_as_long_as_a_real_server() {
    const TWIN: &str = r"mkdir -p /twin && cp -r /etc/clickhouse-server /twin/etc && cat > /twin/etc/config.d/zz.xml <<'E'
        <clickhouse><path>/twin/data/</path><tmp_path>/twin/tmp/</tmp_path><user_files_path>/twin/files/</user_files_path>
        <http_port>8223</http_port><tcp_port>9100</tcp_port><interserver_http_port>9109</interserver_http_port>
        <mysql_port remove='1'/><postgresql_port remove='1'/><macros><replica>s1r2</replica></macros></clickhouse>
E
        chown -R clickhouse:clickhouse /twin";
    // The default of ClickHouse.
    let session = Duration::from_secs(30);
    let sim = sim_with_replicas(2);
    sim.with(|s| s.timing.keeper_session = session);
    let mut both =
        Both { sim, real: Container::start_with("session", VERSION, "", session).await, differences: vec![] };
    let name = both.real.0.id.to_string();
    let twin = "clickhouse-server --config-file=/twin/etc/config.xml --pid-file=/twin/pid";
    docker_ok(&["exec", &name, "bash", "-c", TWIN]).await;
    let watchdog = "CLICKHOUSE_WATCHDOG_ENABLE=0";
    docker_ok(&["exec", "-d", "-u", "clickhouse", "-e", watchdog, &name, "bash", "-c", twin]).await;
    let create = |replica: &str| {
        format!(
            "CREATE TABLE default.events UUID '66666666-6666-4666-8666-666666666666' (`id` UInt64)              ENGINE = ReplicatedMergeTree('/clickhouse/events', '{replica}') ORDER BY id"
        )
    };
    both.execute(create("s1r1")).await;
    both.sim.execute(&both.sim.node("s1r2"), &Query::new(create("s1r2"))).await.unwrap();
    let on_twin = ["exec", &name, "clickhouse-client", "--port", "9100", "-q", &create("s1r2")];
    let mut tries = 0..120;
    while !docker(&on_twin, b"").await.status.success() {
        assert!(tries.next().is_some(), "the second server does not start");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let replicas = REPLICAS.replace("absolute_delay, ", "");
    both.query(&replicas).await;

    docker_ok(&["exec", &name, "bash", "-c", "kill -9 $(cat /twin/pid)"]).await;
    both.sim.with(|s| s.stop_machine("s1r2"));
    let died = Instant::now();
    let forget = "SYSTEM DROP REPLICA 's1r2' FROM TABLE default.events";
    both.execute(forget).await;
    both.query(&replicas).await;
    // The server sends its last sign of life up to ten seconds before it dies.
    tokio::time::sleep_until(died + session / 2).await;
    both.query(&replicas).await;
    both.compare_typed().await;
    both.execute(forget).await;
    tokio::time::sleep_until(died + session + Duration::from_secs(5)).await;
    both.query(&replicas).await;
    both.compare_typed().await;
    both.execute(forget).await;
    both.query(&replicas).await;

    docker_ok(&["exec", &name, "pkill", "-STOP", "-f", "keeper.xml"]).await;
    both.sim.with(|s| s.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), false));
    let silent = Instant::now();
    let answer = async |sql: &str| {
        let (query, node) = (Query::new(sql), both.sim.node("s1r1"));
        let (sim, real) = tokio::join!(both.sim.execute(&node, &query), both.real.execute(&both.real.0, &query));
        (sql.to_owned(), sim.map(|()| Rows::default()), real.map(|()| Rows::default()))
    };
    // Both answer only when the session is over.
    let answers = futures_util::future::join_all(["SYSTEM SYNC REPLICA default.events", forget].map(answer)).await;
    let waited = silent.elapsed();
    assert!(waited > session / 2, "{waited:?}");
    for (sql, sim, real) in answers {
        both.compare(&sql, sim, real);
    }
    assert!(both.differences.is_empty(), "{}", both.differences.join("\n\n"));
}

/// `tests/sim.rs` compares the simulator with the same table.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_real_server_takes_the_same_parameter_values() {
    let real = &Container::start("values", "").await;
    let ask = async |(kind, value, expected): &(&str, &str, Fits)| {
        let query = Query::new(format!("SELECT {{x:{kind}}} AS x")).param("x", value);
        let result = real.query(&real.0, &query).await;
        let same = match (expected, &result) {
            // Unknown means that the server decides, so it says nothing about what the server does.
            (Fits::Unknown, _) | (Fits::Yes, Ok(_)) => true,
            (Fits::Refused(expected), Err(Error::Sql { code: Some(code), .. })) => code == expected,
            _ => false,
        };
        (!same).then(|| format!("{kind} {value:?}: expected {expected:?}, but got {result:?}"))
    };
    let wrong: Vec<_> = futures_util::stream::iter(VALUES).map(ask).buffer_unordered(6).collect().await;
    let wrong: Vec<_> = wrong.into_iter().flatten().collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_simulator_loses_keeper_like_a_real_server() {
    let mut both = Both { sim: sim(), real: Container::start("keeper", "").await, differences: vec![] };
    let create = |name: &str, digit: char| {
        let uuid = "77777777-7777-4777-8777-777777777777".replace('7', &digit.to_string());
        format!(
            "CREATE TABLE default.{name} UUID '{uuid}' (`id` UInt64) \
             ENGINE = ReplicatedMergeTree('/clickhouse/{name}', '{{replica}}') ORDER BY id"
        )
    };
    both.execute(create("events", '6')).await;
    both.execute(create("lost", '8')).await;
    both.execute("CREATE USER ops IDENTIFIED BY 'topsecret'").await;
    // This server does not allow secrets to be shown, so asking for them changes nothing.
    both.compare_access().await;
    let name = both.real.0.id.to_string();
    let until_readonly = async |both: &Both, tables: u32| {
        let count = Query::new("SELECT count() AS n FROM system.replicas WHERE is_readonly");
        for _ in 0..120 {
            if both.real.query(&both.real.0, &count).await.unwrap().rows[0][0] == tables {
                return;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        panic!("it does not say that {tables} tables are read-only");
    };
    // It depends on the moment how far the delay has counted up.
    let replicas = REPLICAS.replace("absolute_delay, ", "");

    // The keys of one table go. The server says nothing until it has a new session.
    let client = ["clickhouse-keeper-client", "-h", "localhost", "-p", "9181", "-q", "rmr '/clickhouse/lost'"];
    docker_ok(&[&["exec", &name], &client[..]].concat()).await;
    both.sim.with(|s| s.keeper.replicas.remove("/clickhouse/lost").unwrap());
    let looks = async |both: &mut Both| {
        both.query(&replicas).await;
        both.compare_typed().await;
        both.execute("SYSTEM SYNC REPLICA default.lost").await;
        both.execute("SYSTEM SYNC REPLICA default.events").await;
        both.execute("SYSTEM DROP REPLICA 'nobody' FROM TABLE default.lost").await;
    };
    looks(&mut both).await;
    let keeper = |state: &mut State, on: bool| {
        state.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), on);
    };
    docker_ok(&["exec", &name, "pkill", "-9", "-f", "keeper.xml"]).await;
    both.sim.with(|s| keeper(s, false));
    until_readonly(&both, 2).await;
    docker_ok(&["exec", "-d", &name, "clickhouse-keeper", "--config-file=/etc/keeper.xml"]).await;
    both.sim.with(|s| keeper(s, true));
    until_readonly(&both, 1).await;
    looks(&mut both).await;

    docker_ok(&["exec", &name, "pkill", "-9", "-f", "keeper.xml"]).await;
    both.sim.with(|s| keeper(s, false));
    until_readonly(&both, 2).await;
    both.query(&replicas).await;
    both.compare_typed().await;
    both.query("SELECT count() FROM system.databases WHERE name = 'default'").await;
    both.execute(create("more", '5')).await;
    both.execute("SYSTEM SYNC REPLICA default.events").await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM TABLE default.events").await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM ZKPATH '/clickhouse/events'").await;
    assert!(both.differences.is_empty(), "{}", both.differences.join("\n\n"));
}

/// Without `SYNC` a dropped table stays for a while, and with it the server waits for Keeper.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_simulator_drops_tables_like_a_real_server() {
    let versions = [OTHERS[0], VERSION, OTHERS[1]];
    futures_util::future::join_all(versions.map(drops_like_a_real_server)).await;
}

async fn drops_like_a_real_server(version: &str) {
    const DROPPED: &str = "SELECT database, table, uuid, engine FROM system.dropped_tables ORDER BY table";
    const TABLES: &str = "SELECT database, name FROM system.tables \
        WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY database, name";
    let delay = "<database_atomic_delay_before_drop_table_sec>60</database_atomic_delay_before_drop_table_sec>";
    let real = Container::start_with("drop", version, delay, Duration::from_secs(30)).await;
    let mut both = Both { sim: sim(), real, differences: vec![] };
    let create = |name: &str, digit: char, path: &str| {
        let uuid = "77777777-7777-4777-8777-777777777777".replace('7', &digit.to_string());
        let engine = if path.is_empty() {
            "MergeTree".to_owned()
        } else {
            format!("ReplicatedMergeTree('/clickhouse/{path}', '{{replica}}')")
        };
        format!("CREATE TABLE {name} UUID '{uuid}' (`id` UInt64) ENGINE = {engine} ORDER BY id")
    };
    for sql in [
        &create("default.a", '1', "a"),
        "DROP TABLE default.a",
        "CREATE DATABASE d",
        &create("d.t", '2', "d"),
        "DROP DATABASE d",
        "DROP TABLE IF EXISTS default.a SYNC",
        "DROP TABLE default.a SYNC",
        "CREATE DATABASE d",
        // The place in Keeper is taken, and so is the UUID.
        &create("default.a", '3', "a"),
        &create("d.t", '3', "d"),
        &create("default.a", '1', "a"),
        &create("default.other", '1', ""),
        // This makes room.
        "SYSTEM DROP REPLICA 's1r1' FROM ZKPATH '/clickhouse/a'",
        &create("default.a", '3', "a"),
    ] {
        both.execute(sql).await;
    }
    both.query(DROPPED).await;
    both.query(TABLES).await;
    let registered = "SELECT table, total_replicas FROM system.replicas ORDER BY table";
    both.query(registered).await;

    // Their time comes. The first one takes the keys of the new `default.a` along.
    let name = both.real.0.id.to_string();
    // It is the last thing to go. `system.dropped_tables` leaves a table out already while it is being deleted.
    let until_deleted = async |both: &mut Both| {
        let started = Instant::now();
        loop {
            let left = docker_ok(&["exec", &name, "ls", "/var/lib/clickhouse/metadata_dropped"]).await;
            if left.is_empty() {
                break;
            }
            if started.elapsed() > PATIENCE {
                both.differences.push(format!("the real server still has {left}"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        both.sim.with(|s| s.machine_mut("s1r1").clickhouse.dropped.iter_mut().for_each(|d| d.goes_at = Instant::now()));
    };
    until_deleted(&mut both).await;
    both.query(DROPPED).await;
    both.query(registered).await;
    both.execute(create("d.t", '2', "d")).await;

    for sql in [
        &create("default.b", '4', "b"),
        &create("default.c", '5', "c"),
        &create("default.e", '6', "e"),
        &create("default.plain", '8', ""),
    ] {
        both.execute(sql).await;
    }
    docker_ok(&["exec", &name, "pkill", "-9", "-f", "keeper.xml"]).await;
    both.sim.with(|s| s.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), false));
    both.execute("DROP TABLE default.c").await;
    both.execute("DROP TABLE default.plain SYNC").await;
    both.real.1 = Duration::ZERO;
    for sql in ["DROP TABLE default.b SYNC", "DROP DATABASE d SYNC"] {
        both.execute_with(Query::new(sql).with_timeout(Duration::from_secs(20))).await;
    }
    both.real.1 = PATIENCE;
    // Nobody waits any more, and still they are no tables, and there is room for a new database.
    both.query(TABLES).await;
    both.execute("CREATE DATABASE d").await;
    let state = both.sim.clone();
    let keeper_returns = async {
        // Each side gets it back a while into its own call, which comes one after the other.
        tokio::time::sleep(Duration::from_secs(3)).await;
        state.with(|s| s.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), true));
        tokio::time::sleep(Duration::from_secs(5)).await;
        docker_ok(&["exec", "-d", &name, "clickhouse-keeper", "--config-file=/etc/keeper.xml"]).await;
    };
    let wait = Query::new("DROP TABLE default.e SYNC").with_timeout(PATIENCE);
    tokio::join!(both.execute_with(wait), keeper_returns);
    until_deleted(&mut both).await;
    for (table, digit, path) in
        [("default.b", '4', "b"), ("default.c", '5', "c"), ("d.t", '2', "d"), ("default.e", '6', "e")]
    {
        both.execute(create(table, digit, path)).await;
    }
    both.query(TABLES).await;
    assert!(both.differences.is_empty(), "{version}: {}", both.differences.join("\n\n"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_simulator_answers_like_a_real_server() {
    const EVENTS: &str = "/clickhouse/tables/11111111-1111-4111-8111-111111111111/1";
    let show_secrets = "<display_secrets_in_show_and_select>1</display_secrets_in_show_and_select>";
    let real = Container::start("both", show_secrets).await;
    let mut both = Both { sim: sim(), real, differences: vec![] };
    both.sim.with(|s| s.machine_mut("s1r1").clickhouse.display_secrets = true);

    both.query("SELECT version()").await;
    both.query("SELECT version() AS v, 'it\\'s' AS s, 1 AS n").await;
    both.query("SELECT macro, substitution FROM system.macros ORDER BY macro").await;
    both.query("SELECT number FROM system.numbers LIMIT 3").await;
    both.query_with(Query::new("SELECT {x:String}")).await;
    for (kind, value, _) in VALUES.iter().filter(|(kind, _, fits)| !kind.contains('(') && *fits == Fits::Yes) {
        both.query_with(Query::new(format!("SELECT {{x:{kind}}} AS x")).param("x", value)).await;
    }
    both.query("SELECT x FROM nowhere.nothing").await;
    both.query("SELECT x FROM default.nothing").await;
    both.query("SELECT number, throwIf(number = 3) FROM system.numbers LIMIT 5").await;

    both.execute("CREATE DATABASE app UUID '22222222-2222-4222-8222-222222222222' ENGINE = Atomic").await;
    both.execute("CREATE DATABASE app").await;
    both.execute("CREATE DATABASE IF NOT EXISTS app").await;
    both.query("CREATE DATABASE other").await;
    both.query("DROP DATABASE app").await;

    // The simulator keeps a statement as it was sent, so these are written as the server prints them.
    let tail = "ORDER BY id SETTINGS index_granularity = 8192";
    let local = format!(
        "CREATE TABLE app.local UUID '33333333-3333-4333-8333-333333333333' (`id` UInt64) ENGINE = MergeTree {tail}"
    );
    both.execute(&local).await;
    both.execute(&local).await;
    both.execute(local.replace("TABLE", "TABLE IF NOT EXISTS")).await;
    both.execute("CREATE TABLE nowhere.t (`id` UInt64) ENGINE = MergeTree ORDER BY id").await;
    both.execute(
        "CREATE TABLE app.clauses UUID '99999999-9999-4999-8999-999999999999' (`id` UInt64, `b` String) \
         ENGINE = MergeTree PARTITION BY intDiv(id, 10) PRIMARY KEY id ORDER BY (id, b) \
         SETTINGS index_granularity = 8192, merge_with_ttl_timeout = 3600 COMMENT 'it\\'s'",
    )
    .await;
    // The path needs the UUID of the statement, whether it is written there or comes from the server.
    for engine in [
        "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')",
        "ReplicatedMergeTree",
        "ReplicatedMergeTree()",
        "ReplicatedReplacingMergeTree(id)",
        "ReplicatedMergeTree('/clickhouse/one')",
    ] {
        both.execute(format!("CREATE TABLE app.no_uuid (`id` UInt64) ENGINE = {engine} ORDER BY id")).await;
    }

    // Two replicas of one table on one server.
    let replicated = |name: &str, uuid: &str, engine: &str| {
        format!("CREATE TABLE app.{name} UUID '{uuid}' (`id` UInt64) ENGINE = {engine} {tail}")
    };
    let engine = "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')";
    both.execute(replicated("events", "11111111-1111-4111-8111-111111111111", engine)).await;
    let twin = format!("ReplicatedMergeTree('{EVENTS}', 'twin')");
    both.execute(replicated("twin", "44444444-4444-4444-8444-444444444444", &twin)).await;
    both.execute(replicated("third", "55555555-5555-4555-8555-555555555555", &twin)).await;
    // The same UUID twice.
    both.execute(replicated("third", "44444444-4444-4444-8444-444444444444", "MergeTree")).await;
    let engine = "ReplicatedMergeTree('/clickhouse/{nope}', '{replica}')";
    both.execute(replicated("fourth", "66666666-6666-4666-8666-666666666666", engine)).await;
    both.look().await;

    both.only_real("INSERT INTO app.events SELECT number FROM numbers(1000)").await;
    both.only_real("INSERT INTO app.events SELECT number FROM numbers(1000, 500)").await;
    both.sim.with(|state| {
        state.insert("s1r1", "app.events", 1000);
        state.insert("s1r1", "app.events", 500);
    });
    for table in ["app.twin", "app.events", "app.local", "app.nothing", "nowhere.t"] {
        both.execute(format!("SYSTEM SYNC REPLICA {table}")).await;
    }
    both.look().await;
    both.compare_typed().await;

    // A replica that is active cannot be dropped, one that never was can.
    both.execute("SYSTEM DROP REPLICA 'twin' FROM TABLE app.events").await;
    both.execute(format!("SYSTEM DROP REPLICA 'twin' FROM ZKPATH '{EVENTS}'")).await;
    both.execute("SYSTEM DROP REPLICA 's1r1'").await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM TABLE app.events").await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM TABLE app.nothing").await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM DATABASE app").await;
    both.execute("SYSTEM DROP REPLICA 'twin' FROM DATABASE app").await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM DATABASE nowhere").await;
    both.look().await;

    // The twin goes away without a goodbye, its registration is dropped, and it comes back.
    both.only_real("DETACH TABLE app.twin").await;
    let twin = both.sim.with(|s| s.machine_mut("s1r1").clickhouse.database("app").tables.remove("twin").unwrap());
    both.look().await;
    both.execute("SYSTEM DROP REPLICA 'twin' FROM TABLE app.events").await;
    both.look().await;
    both.only_real("ATTACH TABLE app.twin").await;
    both.sim.with(|s| s.machine_mut("s1r1").clickhouse.database("app").tables.insert("twin".into(), twin));
    both.look().await;
    both.compare_typed().await;
    both.execute("SYSTEM SYNC REPLICA app.twin").await;

    both.execute("DROP TABLE app.nothing").await;
    both.execute("DROP TABLE nowhere.nothing").await;
    both.execute("DROP TABLE IF EXISTS app.nothing").await;
    both.execute("DROP TABLE app.events SYNC").await;
    both.look().await;

    let hash = "53336A676C64C1396553B2B7C92F38126768827C93B64D9142069C10EDA7A721";
    for sql in [
        "CREATE USER ops IDENTIFIED WITH no_password",
        "CREATE USER ops IDENTIFIED WITH no_password",
        "CREATE USER IF NOT EXISTS ops IDENTIFIED WITH no_password",
        "CREATE USER default",
        "CREATE USER IF NOT EXISTS default",
        "DROP USER default",
        "DROP USER IF EXISTS default",
        "CREATE ROLE reader",
        "CREATE ROLE reader",
        "CREATE ROLE IF NOT EXISTS reader",
        "CREATE USER reader NOT IDENTIFIED",
        "CREATE ROLE ops",
        "CREATE USER `a-b`",
        "CREATE USER hashed IDENTIFIED BY 'topsecret'",
        "CREATE USER salted IDENTIFIED WITH sha256_password BY 'topsecret'",
        &format!("CREATE USER same IDENTIFIED WITH sha256_hash BY '{hash}'"),
        &format!("CREATE USER lower IDENTIFIED WITH sha256_hash BY '{}' SALT 'ab'", hash.to_lowercase()),
        "CREATE USER bad IDENTIFIED WITH sha256_hash BY 'zz'",
        &format!("CREATE USER bad IDENTIFIED WITH sha256_hash BY '{}'", &hash[2..]),
    ] {
        both.execute(sql).await;
    }
    both.look().await;
    both.compare_access().await;
    for name in ["ops", "ops", "reader", "nobody"] {
        both.execute(format!("DROP USER {name}")).await;
        both.execute(format!("DROP USER IF EXISTS {name}")).await;
    }
    both.compare_access().await;
    for name in ["reader", "reader", "hashed"] {
        both.execute(format!("DROP ROLE {name}")).await;
        both.execute(format!("DROP ROLE IF EXISTS {name}")).await;
    }
    both.look().await;

    both.execute("DROP DATABASE app").await;
    both.execute("DROP DATABASE app").await;
    both.execute("DROP DATABASE IF EXISTS app").await;
    both.look().await;

    // One replica cannot fetch what the other one has.
    for (name, digit) in [("one", 'a'), ("two", 'b')] {
        let uuid = "00000000-0000-4000-8000-000000000000".replace('0', &digit.to_string());
        both.execute(format!(
            "CREATE TABLE default.{name} UUID '{uuid}' (`id` UInt64) \
             ENGINE = ReplicatedMergeTree('/clickhouse/sync', '{name}') ORDER BY id"
        ))
        .await;
    }
    both.only_real("SYSTEM STOP FETCHES default.two").await;
    both.only_real("INSERT INTO default.one SELECT number FROM numbers(1000)").await;
    both.sim.with(|s| {
        s.lag("s1r1", Duration::from_secs(60), None);
        s.machine_mut("s1r1").clickhouse.table_mut("default.one").unwrap().replica.as_mut().unwrap().backlog = None;
    });
    for how in ["", " PULL", " LIGHTWEIGHT", " STRICT"] {
        let sync = Query::new(format!("SYSTEM SYNC REPLICA default.two{how}")).setting("receive_timeout", 2);
        both.execute_with(sync).await;
    }
    // Keeper goes away while a replica waits.
    let keeper = both.real.0.id.to_string();
    let state = both.sim.clone();
    let lose_keeper = async move {
        // Each side gets the loss two seconds into its own call.
        tokio::time::sleep(Duration::from_secs(2)).await;
        state.with(|s| s.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), false));
        tokio::time::sleep(Duration::from_secs(3)).await;
        docker_ok(&["exec", &keeper, "pkill", "-9", "-f", "keeper.xml"]).await;
    };
    tokio::join!(both.execute("SYSTEM SYNC REPLICA default.two"), lose_keeper);

    assert!(both.differences.is_empty(), "{}", both.differences.join("\n\n"));
}
