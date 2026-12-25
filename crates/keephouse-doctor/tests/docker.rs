//! `kh status` and a doctor run against real servers: with work that waits, with one server dead, one
//! frozen and one without Keeper, with one that is a copy of another, and with Keeper out of order.

// What a run prints shows how the lines read.
#![allow(clippy::unwrap_used, clippy::print_stdout)]

use std::collections::{BTreeMap, BTreeSet};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::check::{Check, CheckCx, Looked, Severity};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::sql::Query;
use keephouse_core::{ClusterName, Error, ExitCode, Node, NodeId, NodeState, Phase, Result, Role, Topology};
use keephouse_doctor::look_at_each;
use keephouse_doctor::report::{Limits, Outcome, Report, run, select};
use keephouse_doctor::status::{ClusterStatus, Health, NodeStatus, Probe, TableStatus, read};
use keephouse_keeper::KeeperClient;
use keephouse_server::{Credentials, ExecSql};
use keephouse_testkit::SimCluster;
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;
use tokio::sync::Mutex;

/// Name, shard and Keeper id.
const NODES: [(&str, u32, Option<u32>); 5] =
    [("ch1", 1, Some(1)), ("ch2", 1, None), ("ch3", 2, Some(2)), ("ch4", 2, None), ("ch5", 2, Some(3))];

async fn docker(args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    // The command may end without reading everything.
    let _ = stdin.write_all(input).await;
    drop(stdin);
    let output = child.wait_with_output().await.unwrap();
    Output {
        status: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        truncated: false,
    }
}

async fn docker_ok(args: &[&str]) -> String {
    let output = docker(args, b"").await;
    assert!(output.success(), "docker {args:?}: {}", output.stderr);
    output.stdout.trim().to_owned()
}

/// Containers on a network of their own. Dropping it removes them.
struct Cluster {
    prefix: String,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let docker = |args: &[&str]| drop(std::process::Command::new("docker").args(args).output());
        for (name, ..) in NODES {
            docker(&["rm", "-f", "-v", &self.id(name)]);
        }
        docker(&["network", "rm", &self.prefix]);
    }
}

impl Cluster {
    fn id(&self, node: &str) -> String {
        format!("{}-{node}", self.prefix)
    }

    async fn start(image: &str) -> Self {
        let unique = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis();
        let cluster = Self { prefix: format!("c-doctor-lead-{unique}") };
        docker_ok(&["network", "create", &cluster.prefix]).await;
        join_all(NODES.map(|(name, shard, keeper)| cluster.launch(image, name, shard, keeper))).await;
        cluster
    }

    async fn launch(&self, image: &str, name: &str, shard: u32, keeper: Option<u32>) {
        let id = self.id(name);
        let host = format!("--hostname={name}");
        let args = ["create", "--name", &id, &host, "--network", &self.prefix, "--network-alias", name];
        let limits = ["--memory=1500m", "--cpus=2", "-e", "CLICKHOUSE_SKIP_USER_SETUP=1", image];
        docker_ok(&[args.as_slice(), limits.as_slice()].concat()).await;
        self.configure(name, &config(name, name, shard, keeper)).await;
        docker_ok(&["start", &id]).await;
    }

    async fn configure(&self, name: &str, config: &str) {
        let id = self.id(name);
        let file = std::env::temp_dir().join(format!("{id}.xml"));
        std::fs::write(&file, config).unwrap();
        docker_ok(&["cp", file.to_str().unwrap(), &format!("{id}:/etc/clickhouse-server/config.d/test.xml")]).await;
        std::fs::remove_file(file).unwrap();
    }

    /// What starting ch2 from an image of ch1's disk gives, with the tags and macros that came along.
    async fn ch2_from_a_copy_of_ch1(&self) {
        let (from, to) = (self.id("ch1"), self.id("ch2"));
        docker_ok(&["stop", "-t", "30", &to]).await;
        let copy = format!(
            "docker exec {from} tar -C /var/lib --exclude=coordination -cf - clickhouse | docker cp - {to}:/var/lib"
        );
        let copied = Command::new("bash").args(["-c", &copy]).output().await.unwrap();
        assert!(copied.status.success(), "{}", String::from_utf8_lossy(&copied.stderr));
        self.configure("ch2", &config("ch2", "ch1", 1, None)).await;
        docker_ok(&["network", "connect", "--alias", "ch2", &self.prefix, &to]).await;
        docker_ok(&["start", &to]).await;
    }

    fn topology(&self) -> Topology {
        let nodes = NODES.map(|(name, shard, keeper)| Node {
            id: NodeId::new(self.id(name)),
            cluster: ClusterName::new("test"),
            name: name.into(),
            roles: [Some(Role::Server), keeper.map(|_| Role::Keeper)].into_iter().flatten().collect::<BTreeSet<_>>(),
            shard: Some(shard.to_string()),
            replica: Some(name.into()),
            keeper_id: keeper,
            host: name.into(),
            address: None,
            phase: Phase::Active,
            operation: None,
            data_disks: None,
            zone: None,
            machine_type: None,
            image: None,
            state: NodeState::Running,
            launched_at: None,
            tags: BTreeMap::new(),
        });
        Topology { cluster: ClusterName::new("test"), nodes: nodes.into() }
    }

    fn cx(&self) -> CheckCx {
        let exec = Arc::new(DockerExec);
        let sql = ExecSql::new(exec.clone(), Credentials::new("default", None).unwrap());
        CheckCx {
            topology: self.topology(),
            clickhouse_cluster: "test".into(),
            sql: Arc::new(sql),
            exec: exec.clone(),
            keeper: Arc::new(KeeperClient::new(exec)),
        }
    }
}

fn config(name: &str, replica: &str, shard: u32, keeper: Option<u32>) -> String {
    let voters = || NODES.iter().filter_map(|(name, _, id)| Some((name, (*id)?)));
    let clients: String = voters().map(|(n, _)| format!("<node><host>{n}</host><port>9181</port></node>")).collect();
    let raft: String = voters()
        .map(|(n, id)| format!("<server><id>{id}</id><hostname>{n}</hostname><port>9234</port></server>"))
        .collect();
    let keeper = keeper.map_or_else(String::new, |id| {
        format!(
            "<keeper_server><tcp_port>9181</tcp_port><server_id>{id}</server_id>
            <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
            <enable_reconfiguration>true</enable_reconfiguration>
            <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
            <raft_configuration>{raft}</raft_configuration></keeper_server>"
        )
    });
    let shards = NODES.iter().fold(BTreeMap::<u32, String>::new(), |mut shards, (name, shard, _)| {
        *shards.entry(*shard).or_default() += &format!("<replica><host>{name}</host><port>9000</port></replica>");
        shards
    });
    let shards: String = shards
        .values()
        .map(|replicas| format!("<shard><internal_replication>true</internal_replication>{replicas}</shard>"))
        .collect();
    // The configuration that ClickHouse comes with has a cluster of its own, made of localhost.
    format!(
        "<clickhouse><listen_host>0.0.0.0</listen_host>{keeper}
        <remote_servers replace=\"replace\"><test>{shards}</test></remote_servers>
        <zookeeper>{clients}<session_timeout_ms>6000</session_timeout_ms></zookeeper>
        <macros><shard>{shard}</shard><replica>{replica}</replica></macros>
        <interserver_http_host>{name}</interserver_http_host></clickhouse>"
    )
}

/// Runs scripts in the container.
struct DockerExec;

#[async_trait]
impl NodeExec for DockerExec {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let id = node.id.as_str();
        if docker(&["inspect", "-f", "{{.State.Running}}", id], b"").await.stdout.trim() != "true" {
            let message = "the machine does not answer".into();
            return Err(Error::NotSent { node: node.name.clone(), message });
        }
        tokio::time::timeout(script.timeout, docker(&["exec", "-i", id, "bash"], script.body.as_bytes()))
            .await
            .map_err(|_| Error::Timeout { what: format!("{} on {}", script.label, node.name), after: script.timeout })
    }

    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!()
    }
}

/// Reads a system table on every server. It finds nothing, and throws errors away.
struct HidesErrors;

#[async_trait]
impl Check for HidesErrors {
    fn id(&self) -> &'static str {
        "test/hides-errors"
    }
    fn about(&self) -> &'static str {
        "Asks every server"
    }
    async fn run(&self, cx: &CheckCx) -> Result<Looked> {
        let looked = look_at_each(cx.topology.with_role(Role::Server), async |node| {
            let _ = cx.sql.query(node, &Query::new("SELECT count() FROM system.disks")).await;
            Ok(Looked::default())
        });
        Ok(looked.await)
    }
}

/// Every real check, all at once.
async fn full_report(cx: &CheckCx, when: &str) -> Report {
    let limits = Limits::default();
    let started = Instant::now();
    let report = run(cx, &keephouse_doctor::checks(None), &limits, &[]).await;
    let took = started.elapsed();
    println!("every check, {when}, {took:?}: {:?}", report.counts);
    for problem in &report.problems {
        let subjects: Vec<_> = problem.findings.iter().map(|f| f.subject.as_str()).collect();
        println!("  {:?} {} {subjects:?}: {}", problem.severity, problem.check, problem.findings[0].message);
    }
    for gap in &report.unchecked {
        let few = if gap.checks.len() < 5 { gap.checks.join(", ") } else { format!("{} checks", gap.checks.len()) };
        println!("  unknown {:?} {few}: {}", gap.places, gap.reason);
    }
    assert!(took < limits.whole + Duration::from_secs(5), "{took:?}");
    assert_eq!(report.checks.len(), keephouse_doctor::checks(None).len());
    report
}

/// Look until it is as wanted. A session with Keeper takes seconds to come and to expire.
async fn wait_for(cx: &CheckCx, what: &str, wanted: impl Fn(&ClusterStatus) -> bool) -> ClusterStatus {
    let started = Instant::now();
    loop {
        // The provider does not know these machines, so traffic is unknown throughout.
        let status = read(cx, &SimCluster::shape(1, 1).build(), &Limits::default()).await;
        if wanted(&status) {
            return status;
        }
        assert!(started.elapsed() < Duration::from_secs(180), "{what} never came:\n{status:#?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn tables<'a>(status: &'a ClusterStatus, name: &str) -> Option<&'a TableStatus> {
    node(status, name).server.as_ref()?.seen()?.tables.seen()
}

fn node<'a>(status: &'a ClusterStatus, name: &str) -> &'a NodeStatus {
    status.nodes.iter().find(|n| n.node.name == name).unwrap()
}

fn lines(status: &ClusterStatus) -> Vec<(Health, &str)> {
    let shards = status.shards.iter().map(|s| (s.health, s.line.as_str()));
    shards.chain([(status.keeper.health, status.keeper.line.as_str())]).collect()
}

/// Preparation, which may take its time on a busy machine.
async fn execute(cx: &CheckCx, node: &Node, statement: &str) {
    cx.sql.execute(node, &Query::new(statement).with_timeout(Duration::from_secs(120))).await.unwrap();
}

async fn on_each(cx: &CheckCx, statements: &[&str]) {
    let run = async |node: &Node| {
        for statement in statements {
            execute(cx, node, statement).await;
        }
    };
    join_all(cx.topology.nodes.iter().map(run)).await;
}

/// Of all this, `system.replicas` shows a delay only for the log that is not read.
async fn work_that_waits(cx: &CheckCx) {
    let (ch1, ch2) = (cx.topology.find("ch1").unwrap(), cx.topology.find("ch2").unwrap());

    // A table in use always has entries that the replicas are about to read.
    let inserts = "INSERT INTO app.t SELECT number + sleepEachRow(0.05) FROM numbers(400)
        SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_threads = 1";
    let looks = async {
        let started = Instant::now();
        let mut complete = 0;
        while complete < 3 {
            let status = read(cx, &SimCluster::shape(1, 1).build(), &Limits::default()).await;
            println!("while rows come in: {:?}", lines(&status)[0]);
            // On a busy machine a server can be too slow to answer, and then status rightly says so.
            if tables(&status, "ch1").is_some() && tables(&status, "ch2").is_some() {
                assert_eq!(status.shards[0].health, Health::Healthy, "{:#?}", tables(&status, "ch2"));
                complete += 1;
            }
            assert!(started.elapsed() < Duration::from_secs(300), "the servers never answered");
        }
    };
    tokio::join!(execute(cx, ch1, inserts), looks);

    execute(cx, ch2, "SYSTEM STOP PULLING REPLICATION LOG app.t").await;
    execute(cx, ch1, "INSERT INTO app.t VALUES (2)").await;
    let unread = |status: &ClusterStatus| status.shards[0].line.contains("ch2 does not read the replication log");
    let status = wait_for(cx, "an unread log", unread).await;
    println!("{:?}", lines(&status)[0]);
    assert_eq!(status.shards[0].health, Health::Degraded);
    execute(cx, ch2, "SYSTEM START PULLING REPLICATION LOG app.t").await;
    execute(cx, ch2, "SYSTEM SYNC REPLICA app.t").await;

    execute(cx, ch2, "SYSTEM STOP REPLICATION QUEUES app.t").await;
    execute(cx, ch1, "CREATE TABLE app.new (id UInt64) ENGINE = MergeTree ORDER BY id").await;
    execute(cx, ch1, "INSERT INTO app.new SELECT number FROM numbers(100000)").await;
    execute(cx, ch1, "ALTER TABLE app.t REPLACE PARTITION tuple() FROM app.new").await;
    execute(cx, ch1, "DROP TABLE app.new SYNC").await;
    execute(cx, ch1, "ALTER TABLE app.t ADD COLUMN extra String").await;
    let old = |status: &ClusterStatus| status.shards[0].line.contains("ch2 has replication work that has waited for");
    let status = wait_for(cx, "old work", old).await;
    println!("{:?} {:?}", lines(&status)[0], tables(&status, "ch2"));
    assert_eq!(status.shards[0].health, Health::Degraded);
    assert_eq!(tables(&status, "ch2").unwrap().lag_secs, Probe::Seen(0));
    execute(cx, ch2, "SYSTEM START REPLICATION QUEUES app.t").await;
    execute(cx, ch2, "SYSTEM SYNC REPLICA app.t").await;
}

async fn story(image: &str) {
    static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());
    let _five_servers = ONE_AT_A_TIME.lock().await;
    println!("== {image}");
    let cluster = Cluster::start(image).await;
    let cx = cluster.cx();
    let healthy = |status: &ClusterStatus| lines(status).iter().all(|(health, _)| *health == Health::Healthy);

    let status = wait_for(&cx, "a healthy cluster without tables", healthy).await;
    assert_eq!(status.shards[0].line, "2 of 2 replicas in sync, no replicated tables");

    let table =
        "CREATE TABLE app.t (id UInt64) ENGINE = ReplicatedMergeTree('/tables/{shard}/t', '{replica}') ORDER BY id";
    on_each(&cx, &["CREATE DATABASE app", table, "INSERT INTO app.t VALUES (1)"]).await;
    let status = wait_for(&cx, "a healthy cluster", healthy).await;
    println!("{:#?}", lines(&status));
    assert_eq!(status.shards[1].line, "3 of 3 replicas in sync");
    for seen in &status.nodes {
        let server = seen.server.as_ref().unwrap().seen().unwrap();
        assert!(image.contains(&server.version), "{}", server.version);
        assert_eq!(server.tables.seen().unwrap().replicated, 1);
        let disk = &server.disks.seen().unwrap()[0];
        assert!(disk.free_bytes.unwrap() > 0 && disk.free_bytes < disk.total_bytes, "{disk:?}");
        assert_eq!(seen.differences, Probe::Seen(vec![]));
        assert!(matches!(seen.traffic, Some(Probe::Unknown(_))));
    }

    let report = full_report(&cx, "on a healthy cluster").await;
    assert_eq!(report.counts.critical, 0, "a false alarm");

    work_that_waits(&cx).await;
    wait_for(&cx, "a healthy cluster again", healthy).await;

    // Two mistakes that ClickHouse itself does not see: a table that one replica lacks, and one that
    // has a Keeper path of its own on every replica.
    let ask = |name: &str| cx.topology.find(name).unwrap();
    let late = "CREATE TABLE app.late (id UInt64) ENGINE = ReplicatedMergeTree('/tables/{shard}/late', '{replica}') ORDER BY id";
    execute(&cx, ask("ch1"), late).await;
    let apart = "CREATE TABLE app.apart (id UInt64) ENGINE = ReplicatedMergeTree('/tables/{replica}/apart', '{replica}') ORDER BY id";
    for name in ["ch3", "ch4", "ch5"] {
        execute(&cx, ask(name), apart).await;
    }
    let status = read(&cx, &SimCluster::shape(1, 1).build(), &Limits::default()).await;
    println!("{:#?}", lines(&status));
    assert_eq!(status.shards[0].line, "1 of 2 replicas in sync; ch2 lacks 1 of 2 tables");
    assert_eq!(status.shards[1].health, Health::Failing, "{}", status.shards[1].line);
    execute(&cx, ask("ch1"), "DROP TABLE app.late SYNC").await;
    for name in ["ch3", "ch4", "ch5"] {
        execute(&cx, ask(name), "DROP TABLE app.apart SYNC").await;
    }

    // Dropped without SYNC: the server gives up the place in Keeper minutes later, whoever has it by then.
    let gone = "CREATE TABLE app.gone (id UInt64) ENGINE = ReplicatedMergeTree('/tables/{shard}/gone', '{replica}') ORDER BY id";
    for name in ["ch1", "ch2"] {
        execute(&cx, ask(name), gone).await;
    }
    execute(&cx, ask("ch2"), "DROP TABLE app.gone").await;
    let ghosts = select(keephouse_doctor::checks(None), &["replication/ghost-replica".into()]).unwrap();
    let report = run(&cx, &ghosts, &Limits::default(), &[]).await;
    println!("{report:#?}");
    let ghost = &report.problems[0].findings[0];
    assert_eq!((ghost.severity, ghost.subject.as_str()), (Severity::Critical, "replica ch2 of app.gone"));
    let fix = ghost.fix.as_ref().unwrap();
    assert!(fix.contains("UNDROP TABLE `app`.`gone` on ch2") && !fix.contains("DROP REPLICA"), "{fix}");
    execute(&cx, ask("ch2"), "UNDROP TABLE app.gone").await;
    for name in ["ch1", "ch2"] {
        execute(&cx, ask(name), "DROP TABLE app.gone SYNC").await;
    }

    // The faults. Only the server process of ch3 is frozen, because a paused container refuses commands
    // at once, which a frozen machine does not.
    docker_ok(&["network", "disconnect", "-f", &cluster.prefix, &cluster.id("ch2")]).await;
    docker_ok(&["kill", "--signal=STOP", &cluster.id("ch3")]).await;
    docker_ok(&["kill", &cluster.id("ch4")]).await;

    // When the frozen member led the ensemble, the others are read-only too until a new leader is there.
    let settled = |status: &ClusterStatus| {
        let readonly = |name| tables(status, name).map(|tables| tables.readonly);
        (readonly("ch1"), readonly("ch2"), readonly("ch5")) == (Some(0), Some(1), Some(0))
            && status.keeper.line.contains(" leads")
    };
    let started = Instant::now();
    let first = read(&cx, &SimCluster::shape(1, 1).build(), &Limits::default()).await;
    let took = started.elapsed();
    println!("first look after the faults, {took:?}: {:#?}", lines(&first));
    assert!(took < Duration::from_secs(60), "{took:?}");
    assert_ne!(first.shards[0].health, Health::Healthy, "a node without Keeper is never in sync, also before it knows");
    assert_ne!(first.shards[1].health, Health::Healthy);

    let status = wait_for(&cx, "one read-only node", settled).await;
    println!("{:#?}", lines(&status));
    let cut_off = tables(&status, "ch2").unwrap();
    assert!(matches!(cut_off.lag_secs, Probe::Unknown(_)), "{cut_off:?}");
    assert_eq!(status.shards[0].line, "1 of 2 replicas in sync; ch2 is read-only in 1 of 1 tables");
    let line = "0 of 3 replicas in sync; ch3 could not be asked; ch4 could not be asked; \
                ch5 keeps up, but it may lack tables that only ch3 or ch4 has";
    assert_eq!((status.shards[1].health, status.shards[1].line.as_str()), (Health::Degraded, line));
    assert_eq!(status.keeper.health, Health::Degraded, "{}", status.keeper.line);
    assert!(status.keeper.line.contains("ch3 does not answer"), "{}", status.keeper.line);
    for name in ["ch3", "ch4"] {
        let seen = node(&status, name);
        println!("{name}: {:?}", seen.server);
        assert!(matches!(seen.server, Some(Probe::Unknown(_))));
        assert!(matches!(seen.differences, Probe::Unknown(_)));
    }

    let report = full_report(&cx, "after the faults").await;
    assert_ne!(report.exit_code(Severity::Critical), ExitCode::Ok);
    for name in ["ch3", "ch4"] {
        // One entry for the checks that ask the server, and at most one more for each other way to ask.
        let entries = report.unchecked.iter().filter(|gap| gap.places.iter().any(|place| place == name)).count();
        assert!((1..=4).contains(&entries), "{name} is in {entries} entries");
    }

    // Its process is there and its port is open, so this is no refused connection.
    let checks = select(keephouse_doctor::checks(None), &["keeper".into()]).unwrap();
    let report = run(&cx, &checks, &Limits::default(), &[]).await;
    println!("the Keeper checks with a frozen node: {:#?} {:#?}", report.checks, report.unchecked);
    assert!(report.unchecked.iter().any(|gap| gap.places.iter().any(|place| place == "ch3")));
    assert_ne!(report.exit_code(Severity::Critical), ExitCode::Ok);

    // On a busy machine a healthy node can be too slow as well. The two broken ones never answer.
    let patience = Instant::now();
    loop {
        let started = Instant::now();
        let report = run(&cx, &[Box::new(HidesErrors)], &Limits::default(), &[]).await;
        let took = started.elapsed();
        println!("doctor, {took:?}: {:#?}", report.unchecked);
        assert!(took < Duration::from_secs(40), "{took:?}");
        assert_eq!(report.checks[0].outcome, Outcome::Unknown);
        assert_eq!(report.exit_code(Severity::Critical), ExitCode::Failure);
        let silent: BTreeSet<_> = report.unchecked.iter().flat_map(|u| &u.places).map(String::as_str).collect();
        assert!(silent.is_superset(&BTreeSet::from(["ch3", "ch4"])), "{silent:?}");
        if silent.len() == 2 {
            break;
        }
        assert!(patience.elapsed() < Duration::from_secs(180), "{silent:?} never answered");
    }

    cluster.ch2_from_a_copy_of_ch1().await;
    let twins = |status: &ClusterStatus| {
        let calm = |name| tables(status, name).is_some_and(|t| t.readonly == 0 && !t.same_replica_as.is_empty());
        calm("ch1") && calm("ch2")
    };
    let status = wait_for(&cx, "two servers that are one replica", twins).await;
    println!("{:?} {:?}", lines(&status)[0], tables(&status, "ch2"));
    let line = "0 of 2 replicas in sync; ch1 runs as the same replica as ch2; ch2 runs as the same replica as ch1";
    assert_eq!((status.shards[0].health, status.shards[0].line.as_str()), (Health::Failing, line));

    // The second of three Keepers goes.
    docker_ok(&["kill", &cluster.id("ch5")]).await;
    let status = wait_for(&cx, "Keeper without a leader", |status| status.keeper.health == Health::Failing).await;
    println!("{:#?}", lines(&status));
    let line = "no Keeper node leads; ch1 runs but has no leader; ch3 does not answer; ch5 does not answer";
    assert_eq!(status.keeper.line, line);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cluster_with_many_faults_26_3() {
    story("clickhouse/clickhouse-server:26.3.84.3").await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cluster_with_many_faults_26_8() {
    story("clickhouse/clickhouse-server:26.8.74.6").await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cluster_with_many_faults_26_12() {
    story("clickhouse/clickhouse-server:26.12.5.12-ubuntu").await;
}
