//! A real ClickHouse in a container keeps the contract, and the simulator answers as it does.
//!
//! The container is the reference: when a test here fails, the simulator or the contract is wrong.

#![allow(clippy::unwrap_used)]

use std::process::{Output as Finished, Stdio};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::error::{Error, Result};
use keephouse_core::keeper::Keeper;
use keephouse_core::lease::lock_path;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Node, tags};
use keephouse_server::system;
use keephouse_testkit::{SimCluster, VERSION, contract};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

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
        <session_timeout_ms>3000</session_timeout_ms>
        <operation_timeout_ms>1000</operation_timeout_ms>
    </zookeeper>
    <macros><cluster>sim</cluster><shard>1</shard><replica>s1r1</replica></macros>
    <remote_servers replace="1"><sim><shard>
        <internal_replication>true</internal_replication>
        <replica><host>localhost</host><port>9000</port></replica>
    </shard></sim></remote_servers>
    <max_server_memory_usage>1000000000</max_server_memory_usage>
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
/// even when its own timeout is shorter: a busy Docker stalls now and then.
struct Container(Node, Duration);

impl Container {
    async fn start(what: &str) -> Self {
        let name = format!("kh-test-testkit-{what}-{}", std::process::id());
        let image = format!("clickhouse/clickhouse-server:{VERSION}");
        docker_ok(&["create", "--name", &name, "--memory=1500m", "--cpus=2", &image]).await;
        let node = Node { name: "s1r1".into(), id: keephouse_core::NodeId::new(&name), ..sim().node("s1r1") };
        let container = Self(node, Duration::from_secs(180));
        for (config, path) in [(SERVER, "/etc/clickhouse-server/config.d/testkit.xml"), (KEEPER, "/etc/keeper.xml")] {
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

/// `s1r1` is set up as the server in the container is.
fn sim() -> SimCluster {
    let sim = SimCluster::shape(1, 1).colocated_keepers(1).build();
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

/// The suite that all providers share. `keephouse-server` runs it on more versions.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_real_server_keeps_the_sql_contract() {
    let mut real = Container::start("sql").await;
    real.1 = Duration::ZERO;
    contract::sql::all(&real, &real.0).await;
}

/// Sends the same statements to both, and collects where the answers differ.
struct Both {
    sim: SimCluster,
    real: Container,
    differences: Vec<String>,
}

impl Both {
    async fn start(what: &str) -> Self {
        Self { sim: sim(), real: Container::start(what).await, differences: vec![] }
    }

    fn compare(&mut self, sql: &str, sim: Result<Rows>, real: Result<Rows>) {
        let shown = |result: Result<Rows>| match result {
            Ok(rows) => format!("{rows:?}"),
            Err(Error::Sql { code: Some(code), .. }) => format!("error {code}"),
            Err(Error::Timeout { after, .. }) => format!("no answer after {after:?}"),
            Err(other) => other.to_string(),
        };
        let (sim, real) = (shown(sim), shown(real));
        if sim != real {
            self.differences.push(format!("{sql}\n   sim: {sim}\n  real: {real}"));
        }
    }

    async fn query(&mut self, query: Query) {
        let sim = self.sim.query(&self.sim.node("s1r1"), &query).await;
        let real = self.real.query(&self.real.0, &query).await;
        self.compare(&query.sql, sim, real);
    }

    async fn execute(&mut self, sql: &str) {
        let query = Query::new(sql);
        let sim = self.sim.execute(&self.sim.node("s1r1"), &query).await.map(|()| Rows::default());
        let real = self.real.execute(&self.real.0, &query).await.map(|()| Rows::default());
        self.compare(sql, sim, real);
    }

    async fn only_real(&self, sql: &str) {
        self.real.execute(&self.real.0, &Query::new(sql)).await.unwrap();
    }

    /// The project's own queries, read into its own structs.
    async fn compare_typed(&mut self) {
        self.sim.clear_journal();
        let mut seen = Vec::new();
        for (sql, node) in [(&self.sim as &dyn Sql, self.sim.node("s1r1")), (&self.real, self.real.0.clone())] {
            let mut replicas = system::replicas(sql, &node).await.unwrap();
            for replica in &mut replicas {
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
            let keeper = system::keeper_connections(sql, &node).await.unwrap().remove(0);
            seen.push([
                format!("{replicas:#?}"),
                format!("{tables:#?}"),
                format!("{parts:#?}"),
                format!("{:#?}", system::replication_queue(sql, &node).await.unwrap()),
                system::server(sql, &node).await.unwrap().version,
                system::sees_every_table(sql, &node).await.unwrap().to_string(),
                format!("{clusters:#?}"),
                format!("{:?}", system::loading(sql, &node).await.unwrap()),
                format!("{} {} {}", keeper.name, keeper.port, keeper.is_expired),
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

    fn assert_same(&self) {
        assert!(self.differences.is_empty(), "{}", self.differences.join("\n\n"));
    }
}

/// Every command looks for the lock of the last one with SQL.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_lock_shows_like_on_a_real_server() {
    let mut both = Both::start("lock").await;
    let read = Query::new("SELECT name FROM system.zookeeper WHERE path = {folder:String} AND name = {name:String}")
        .param("folder", "/keephouse/sim")
        .param("name", "lock");
    // Before keephouse ever ran here, not even the parent exists.
    both.query(read.clone()).await;

    let lock = lock_path("sim");
    both.sim.create(&both.sim.node("s1r1"), &lock, "held").await.unwrap();
    let name = both.real.0.id.to_string();
    for path in ["/keephouse", "/keephouse/sim", &lock] {
        let create = format!("create '{path}' 'held'");
        let client = ["clickhouse-keeper-client", "-h", "localhost", "-p", "9181", "-q", &create];
        docker_ok(&[&["exec", &name], &client[..]].concat()).await;
    }
    both.query(read.clone()).await;

    docker_ok(&["exec", &name, "pkill", "-9", "-f", "keeper.xml"]).await;
    both.sim.with(|s| s.machine_mut("s1r1").services.insert("clickhouse-keeper".into(), false));
    // Both take more than two minutes to say so. The usual timeout is over long before, so it must count here.
    both.real.1 = Duration::ZERO;
    both.query(read.clone()).await;
    both.query(read.with_timeout(Duration::from_secs(300))).await;
    both.assert_same();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_simulator_answers_like_a_real_server() {
    let mut both = Both::start("both").await;
    for sql in ["SELECT version()", "SELECT macro, substitution FROM system.macros", "SELECT {x:String}"] {
        both.query(Query::new(sql)).await;
    }
    let database = "CREATE DATABASE app UUID '22222222-2222-4222-8222-222222222222' ENGINE = Atomic";
    both.query(Query::new(database)).await;
    both.execute(database).await;
    both.execute(database).await;

    // Two replicas of one table on one server. The others are refused, each for another reason.
    let path = "/clickhouse/tables/11111111-1111-4111-8111-111111111111/1";
    for (table, digit, engine) in [
        ("app.local", '3', "MergeTree".to_owned()),
        ("app.local", '4', "MergeTree".into()),
        ("nowhere.t", '4', "MergeTree".into()),
        ("app.same", '3', "MergeTree".into()),
        ("app.events", '1', "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')".into()),
        ("app.twin", '5', format!("ReplicatedMergeTree('{path}', 'twin')")),
        ("app.third", '6', format!("ReplicatedMergeTree('{path}', 'twin')")),
        ("app.fourth", '7', "ReplicatedMergeTree('/clickhouse/{nope}', '{replica}')".into()),
    ] {
        let uuid = "nnnnnnnn-nnnn-4nnn-8nnn-nnnnnnnnnnnn".replace('n', &digit.to_string());
        both.execute(&format!("CREATE TABLE {table} UUID '{uuid}' (`id` UInt64) ENGINE = {engine} ORDER BY id")).await;
    }
    both.only_real("INSERT INTO app.events SELECT number FROM numbers(1000)").await;
    both.sim.with(|state| state.insert("s1r1", "app.events", 1000));
    for table in ["app.twin", "app.events", "app.local", "app.nothing", "nowhere.t"] {
        both.execute(&format!("SYSTEM SYNC REPLICA {table} LIGHTWEIGHT")).await;
    }
    both.compare_typed().await;

    // A replica that is active cannot be dropped, one that never was can.
    let forget = "SYSTEM DROP REPLICA 'twin' FROM TABLE app.events";
    both.execute(forget).await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM TABLE app.events").await;
    both.execute("SYSTEM DROP REPLICA 'nobody' FROM TABLE app.nothing").await;
    both.only_real("DETACH TABLE app.twin").await;
    both.sim.with(|s| s.machine_mut("s1r1").clickhouse.database("app").tables.remove("twin"));
    both.execute(forget).await;
    both.compare_typed().await;
    both.assert_same();
}
