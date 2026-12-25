//! The checks across machines against real clusters: silent on healthy ones, and one line for each fault.
//!
//! Every test starts four servers in two shards, with Keeper as a process of its own on three of them, and
//! runs all checks each time. So it also proves that a fault does not set off the wrong check.

#![allow(clippy::unwrap_used, clippy::print_stdout)]

use std::collections::{BTreeMap, BTreeSet};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::check::{CheckCx, Severity};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::{ClusterName, Error, Node, NodeId, NodeState, Phase, Result, Role, Topology};
use keephouse_doctor::replication::checks;
use keephouse_doctor::report::{Limits, Report, run};
use keephouse_keeper::KeeperClient;
use keephouse_server::{Credentials, ExecSql};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, MutexGuard, RwLock, oneshot};

const OLD: &str = "clickhouse/clickhouse-server:26.3.84.3";
const LTS: &str = "clickhouse/clickhouse-server:26.8.74.6";
const NEW: &str = "clickhouse/clickhouse-server:26.12.5.12-ubuntu";

/// Name, shard and Keeper id.
const NODES: [(&str, &str, Option<u32>); 4] =
    [("s1r1", "1", Some(1)), ("s1r2", "1", Some(2)), ("s2r1", "2", Some(3)), ("s2r2", "2", None)];

/// Whether Keeper started after its configuration was written is told by the clock. A virtual machine with too much
/// to do sets its clock back by seconds during a test, and then nobody knows which came first.
const BEFORE_KEEPER: Duration = Duration::from_secs(20);

/// One cluster at a time, or the servers of all tests together need more memory than the machine has.
static TURN: Mutex<()> = Mutex::const_new(());

async fn docker(args: &[&str], input: &str) -> Output {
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
    let _ = stdin.write_all(input.as_bytes()).await;
    drop(stdin);
    let output = child.wait_with_output().await.unwrap();
    Output {
        status: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        truncated: false,
    }
}

async fn docker_ok(args: &[&str], input: &str) -> String {
    let output = docker(args, input).await;
    assert!(output.success(), "docker {args:?} {input}: {}{}", output.stdout, output.stderr);
    output.stdout.trim().to_owned()
}

/// One shell in each container that stays open and runs scripts side by side. `docker exec` does the same,
/// but on a machine with many busy containers each one takes seconds to start.
#[derive(Default)]
struct Shells(Mutex<BTreeMap<String, Arc<Shell>>>);

struct Shell {
    _process: Child,
    input: Mutex<ChildStdin>,
    waiting: Arc<std::sync::Mutex<BTreeMap<u64, oneshot::Sender<Output>>>>,
    count: AtomicU64,
}

/// Takes `id length` and a script of that length, and answers `id status length length` and both outputs.
const SHELL: &str = r#"LC_ALL=C
while read -r id size; do
    IFS= read -r -N "$size" script
    (
        printf %s "$script" | bash >/tmp/shell.$id.out 2>/tmp/shell.$id.err
        status=$?
        exec 9>/tmp/shell.lock
        flock 9
        echo "$id $status $(stat -c %s /tmp/shell.$id.out) $(stat -c %s /tmp/shell.$id.err)"
        cat /tmp/shell.$id.out /tmp/shell.$id.err
        rm /tmp/shell.$id.out /tmp/shell.$id.err
    ) </dev/null &
done"#;

impl Shells {
    async fn run_in(&self, container: &str, script: &str) -> Output {
        let shell =
            self.0.lock().await.entry(container.into()).or_insert_with(|| Shell::open(container).into()).clone();
        let (tell, answer) = oneshot::channel();
        let id = shell.count.fetch_add(1, Ordering::Relaxed);
        shell.waiting.lock().unwrap().insert(id, tell);
        let request = format!("{id} {}\n{script}", script.len());
        // On its own, because a caller that gives up must not leave half a script behind.
        tokio::spawn(async move { shell.input.lock().await.write_all(request.as_bytes()).await.unwrap() });
        let mut answer = answer;
        if let Ok(output) = tokio::time::timeout(Duration::from_secs(20), &mut answer).await {
            return output.unwrap();
        }
        // Tells a machine with too much to do from a check that is wrong.
        println!("{container} is slow: no answer after 20 s to {}", script.chars().take(300).collect::<String>());
        answer.await.unwrap()
    }
}

impl Shell {
    fn open(container: &str) -> Self {
        let mut process = Command::new("docker")
            .args(["exec", "-i", container, "bash", "-c", SHELL])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let input = Mutex::new(process.stdin.take().unwrap());
        let mut answers = BufReader::new(process.stdout.take().unwrap());
        let waiting = Arc::<std::sync::Mutex<BTreeMap<u64, oneshot::Sender<Output>>>>::default();
        let callers = waiting.clone();
        tokio::spawn(async move {
            let mut line = String::new();
            while answers.read_line(&mut line).await.is_ok_and(|n| n > 0) {
                let numbers: Vec<u64> = line.split_whitespace().map(|n| n.parse().unwrap()).collect();
                let mut text = [vec![0; numbers[2] as usize], vec![0; numbers[3] as usize]];
                for part in &mut text {
                    answers.read_exact(part).await.unwrap();
                }
                let [stdout, stderr] = text.map(|part| String::from_utf8_lossy(&part).into_owned());
                let output = Output { status: numbers[1] as i32, stdout, stderr, truncated: false };
                let caller = callers.lock().unwrap().remove(&numbers[0]);
                // A caller that gave up is no longer there.
                let _ = caller.unwrap().send(output);
                line.clear();
            }
            callers.lock().unwrap().clear();
        });
        Self { _process: process, input, waiting, count: AtomicU64::new(0) }
    }
}

struct Lab {
    prefix: String,
    topology: Topology,
    shells: Arc<Shells>,
    _turn: MutexGuard<'static, ()>,
}

impl Drop for Lab {
    fn drop(&mut self) {
        let docker = |args: &[&str]| drop(std::process::Command::new("docker").args(args).output());
        let nodes: Vec<_> = NODES.iter().map(|(name, ..)| self.id(name)).collect();
        docker(&[vec!["rm", "-f", "-v"], nodes.iter().map(String::as_str).collect()].concat());
        docker(&["network", "rm", &self.prefix]);
    }
}

impl Lab {
    async fn start(images: [&str; 4]) -> Self {
        Self::start_with(images, BASE).await
    }

    async fn start_with(images: [&str; 4], base: &str) -> Self {
        let turn = TURN.lock().await;
        let prefix = format!("kh-test-doctor-replication-{}", std::time::UNIX_EPOCH.elapsed().unwrap().as_millis());
        let lab = Self { topology: topology(&prefix), prefix, shells: Arc::default(), _turn: turn };
        println!("== {} {images:?}", lab.prefix);
        docker_ok(&["network", "create", &lab.prefix], "").await;
        join_all(
            NODES
                .iter()
                .zip(images)
                .map(|((name, shard, keeper), image)| lab.launch(name, shard, *keeper, image, base)),
        )
        .await;
        tokio::time::sleep(BEFORE_KEEPER).await;
        join_all(NODES.iter().filter(|(.., keeper)| keeper.is_some()).map(|(name, ..)| lab.start_keeper(name))).await;
        join_all(NODES.iter().map(|(name, ..)| lab.start_server(name))).await;
        lab
    }

    fn id(&self, node: &str) -> String {
        format!("{}-{node}", self.prefix)
    }

    async fn launch(&self, name: &str, shard: &str, keeper: Option<u32>, image: &str, base: &str) {
        let id = self.id(name);
        let place = ["--name", &id, "--hostname", name, "--network", &self.prefix, "--network-alias", name];
        let other = format!("alt-{name}");
        let limits = ["--network-alias", &other, "--memory=1500m", "--cpus=2", "--init", "--entrypoint=sleep"];
        docker_ok(&[&["run", "-d"], &place[..], &limits, &[image, "infinity"]].concat(), "").await;
        self.put(name, "/etc/clickhouse-server/config.d/base.xml", base).await;
        self.put(name, "/etc/clickhouse-server/config.d/interserver.xml", &interserver(name)).await;
        self.put(name, "/etc/clickhouse-server/config.d/macros.xml", &macros(shard, name)).await;
        self.put(name, "/etc/clickhouse-server/config.d/remote.xml", &remote_servers(&SHARDS)).await;
        self.put(name, "/etc/clickhouse-server/users.d/test.xml", USERS).await;
        if let Some(id) = keeper {
            self.put(name, "/etc/clickhouse-keeper/keeper_config.d/test.xml", &keeper_config(id, true)).await;
        }
    }

    async fn put(&self, node: &str, path: &str, text: &str) {
        self.sh(node, &format!("mkdir -p $(dirname {path}) && cat > {path} <<'END'\n{text}\nEND")).await;
    }

    async fn try_sh(&self, node: &str, script: &str) -> Output {
        self.shells.run_in(&self.id(node), script).await
    }

    async fn sh(&self, node: &str, script: &str) -> String {
        let output = self.try_sh(node, script).await;
        assert!(output.success(), "{script} on {node}: {}{}", output.stdout, output.stderr);
        output.stdout.trim().to_owned()
    }

    async fn try_sql(&self, node: &str, sql: &str) -> Output {
        self.try_sh(node, &format!("clickhouse-client -n <<'END'\n{sql}\nEND")).await
    }

    async fn sql(&self, node: &str, sql: &str) -> String {
        let output = self.try_sql(node, sql).await;
        assert!(output.success(), "{sql} on {node}: {}", output.stderr);
        output.stdout
    }

    /// Until it works, for what a table refuses while it gets back to Keeper.
    async fn sql_in_time(&self, node: &str, sql: &str) {
        wait(&format!("{sql} on {node}"), 120, async || self.try_sql(node, sql).await.success()).await;
    }

    async fn on_all(&self, sql: &str) {
        join_all(NODES.iter().map(|(name, ..)| self.sql(name, sql))).await;
    }

    /// Ask the first Keeper that answers, which can take a while when the leader has just stopped.
    /// keeper-client exits with 0 when Keeper refuses, so callers look.
    async fn zk(&self, command: &str) -> String {
        for keeper in ["s1r1", "s1r2", "s2r1"].iter().cycle().take(30) {
            let client = format!(
                "clickhouse-keeper-client -h {keeper} -p 9181 -q \"$(cat <<'END'\n{command}\nEND\n)\" </dev/null"
            );
            let answer = self.try_sh("s2r2", &client).await;
            if answer.success() {
                return format!("{}{}", answer.stdout, answer.stderr).trim().to_owned();
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        panic!("no Keeper took {command}");
    }

    async fn background(&self, node: &str, environment: &str, command: &str) {
        docker_ok(&["exec", "-d", "-u", "clickhouse", "-e", environment, &self.id(node), "bash", "-c", command], "")
            .await;
    }

    async fn start_server(&self, node: &str) {
        self.background(node, "LANG=C", SERVER).await;
        self.server_is_up(node).await;
    }

    async fn server_is_up(&self, node: &str) {
        let up =
            async || self.try_sql(node, "SELECT name FROM system.zookeeper WHERE path = '/' LIMIT 1").await.success();
        wait(&format!("the server on {node}"), 180, up).await;
    }

    async fn start_keeper(&self, node: &str) {
        self.sh(node, "for d in lib log; do mkdir -p /var/$d/clickhouse-keeper && chown clickhouse: /var/$d/clickhouse-keeper; done").await;
        let command =
            "exec clickhouse-keeper --config-file=/etc/clickhouse-keeper/keeper_config.xml > /tmp/keeper.log 2>&1";
        self.background(node, "LANG=C", command).await;
    }

    async fn signal(&self, node: &str, program: &str, signal: &str) {
        self.sh(node, &format!("pkill -{signal} -f '^{program}'")).await;
    }

    /// Stop a program and wait until it is gone.
    async fn stop(&self, node: &str, program: &str) {
        self.signal(node, program, "TERM").await;
        let gone = async || self.try_sh(node, &format!("pgrep -f '^{program}'")).await.status == 1;
        wait(&format!("{program} on {node} to stop"), 90, gone).await;
    }

    fn cx(&self) -> CheckCx {
        self.cx_with(self.topology.clone())
    }

    fn cx_with(&self, topology: Topology) -> CheckCx {
        let exec = self.shells.clone();
        let sql = ExecSql::new(exec.clone(), Credentials::new("default", None).unwrap());
        CheckCx {
            topology,
            clickhouse_cluster: "default".into(),
            sql: Arc::new(sql),
            exec: exec.clone(),
            keeper: Arc::new(KeeperClient::new(exec)),
        }
    }

    /// As another ClickHouse user, who has no password.
    fn cx_as(&self, user: &str) -> CheckCx {
        let sql = ExecSql::new(self.shells.clone(), Credentials::new(user, None).unwrap());
        CheckCx { sql: Arc::new(sql), ..self.cx() }
    }

    /// The same machines with other tags.
    fn tagged(&self, change: impl Fn(&mut Node)) -> CheckCx {
        let mut topology = self.topology.clone();
        topology.nodes.iter_mut().for_each(change);
        self.cx_with(topology)
    }

    async fn look(&self) -> Report {
        look(&self.cx()).await
    }

    /// What `kh` does to its lock while it works. A lock that is a minute old counts as left behind.
    async fn work_goes_on(&self, kind: &str) {
        loop {
            self.hold_lock(kind).await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }

    /// Look until the report says exactly this, while a `kh` command of this kind works.
    async fn expect_during(&self, kind: &str, cx: &CheckCx, what: &str, wanted: &[&str]) -> Report {
        self.hold_lock(kind).await;
        tokio::select! {
            report = expect(cx, 300, what, wanted) => report,
            () = self.work_goes_on(kind) => unreachable!(),
        }
    }

    /// Look until every node but `restarting` has given its answers in time, which some do not when the
    /// machine under the containers has too much to do. No look may show a finding as bad as `alarm`.
    async fn full_look(&self, restarting: &str, alarm: Severity) -> Report {
        if !restarting.is_empty() {
            self.hold_lock("restart").await;
        }
        let mut last = String::new();
        for _ in 0..10 {
            let report = tokio::select! {
                report = self.look() => report,
                () = self.work_goes_on("restart"), if !restarting.is_empty() => unreachable!(),
            };
            let alarms = report.problems.iter().filter(|p| p.severity >= alarm).count();
            assert_eq!(alarms, 0, "{restarting}\n{}", show(&report));
            if report.unchecked.iter().all(|u| !u.places.is_empty() && u.places.iter().all(|place| place == restarting))
            {
                return report;
            }
            last = show(&report);
        }
        panic!("no look was complete\n{last}");
    }

    /// No check that goes by numbers from Keeper may pass while Keeper has no majority.
    async fn nobody_reaches_keeper(&self, what: &str) {
        let blind = NODES.iter().flat_map(|(name, ..)| NEEDS_KEEPER.map(|check| format!("unknown {check}: {name}")));
        let blind: Vec<_> = blind.collect();
        wait(what, 300, async || {
            let report = self.look().await;
            let said = said(&report);
            let all = said.contains("critical keeper/quorum: Keeper") && blind.iter().all(|line| said.contains(line));
            if all {
                println!("-- {what}\n{}", show(&report));
            }
            all
        })
        .await;
    }

    /// Look until the report says exactly this.
    async fn expect(&self, secs: u64, what: &str, wanted: &[&str]) -> Report {
        expect(&self.cx(), secs, what, wanted).await
    }

    /// Tables of every kind, users and rights, as on a cluster in use.
    async fn fill(&self) {
        for sql in [
            "CREATE DATABASE app ON CLUSTER main",
            "CREATE TABLE app.ev ON CLUSTER main (id UInt64, t DateTime, s String) ENGINE =
             ReplicatedMergeTree('/clickhouse/tables/{shard}/app/ev', '{replica}') PARTITION BY toYYYYMM(t) ORDER BY id",
            "CREATE TABLE app.plain ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
            // Replicas whose names are not those on the tags, and engines with arguments that need care.
            "CREATE TABLE app.composed ON CLUSTER main (id UInt64)
             ENGINE = ReplicatedMergeTree('/clickhouse/composed/{shard}', 'node-{replica}') ORDER BY id",
            "CREATE TABLE app.machine ON CLUSTER main (id UInt64)
             ENGINE = ReplicatedMergeTree('/clickhouse/machine/{shard}/', '{server_uuid}') ORDER BY id",
            r"CREATE TABLE app.quoted ON CLUSTER main (id UInt64)
             ENGINE = ReplicatedMergeTree('/clickhouse/it\'s/{shard}', '{replica}') ORDER BY id",
            "CREATE TABLE app.graphite ON CLUSTER main (Path String, Time DateTime, Value Float64, Timestamp Int64)
             ENGINE = ReplicatedGraphiteMergeTree('/clickhouse/graphite/{shard}', '{replica}', 'graphite_rollup')
             ORDER BY (Path, Time)",
            "INSERT INTO app.composed VALUES (1)",
            "CREATE TABLE app.ev_all ON CLUSTER main AS app.ev ENGINE = Distributed(main, app, ev, rand())",
            "CREATE TABLE app.ev_buffer ON CLUSTER main AS app.ev ENGINE = Buffer(app, ev, 1, 1, 5, 10, 100, 1000, 10000)",
            "CREATE VIEW app.v ON CLUSTER main AS SELECT count() AS c FROM app.ev",
            "CREATE MATERIALIZED VIEW app.mv ON CLUSTER main ENGINE = ReplicatedSummingMergeTree ORDER BY id
             AS SELECT id, count() AS c FROM app.ev GROUP BY id",
            "CREATE USER reader ON CLUSTER main IDENTIFIED WITH sha256_password BY 'not-a-secret' HOST LOCAL",
            "CREATE ROLE analyst ON CLUSTER main",
            "GRANT ON CLUSTER main SELECT ON app.* TO analyst",
            "GRANT ON CLUSTER main analyst TO reader",
            "CREATE ROW POLICY mine ON CLUSTER main ON app.ev USING id < 10 TO reader",
            "CREATE QUOTA polite ON CLUSTER main FOR INTERVAL 1 hour MAX queries = 100 TO reader",
            "CREATE SETTINGS PROFILE careful ON CLUSTER main SETTINGS max_threads = 1 TO reader",
            "INSERT INTO app.ev_all SELECT number, now(), 'x' FROM numbers(1000)",
        ] {
            self.sql("s1r1", sql).await;
        }
        self.on_all(
            "CREATE DATABASE shared ENGINE = Replicated('/clickhouse/databases/shared', '{shard}', '{replica}')",
        )
        .await;
        self.sql("s1r1", "CREATE TABLE shared.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id").await;
        self.sql("s2r1", "INSERT INTO shared.t SELECT number FROM numbers(100)").await;
    }

    /// A replicated table in database `app` on every server.
    async fn table(&self, name: &str, columns: &str, more: &str) {
        let sql = format!(
            "CREATE TABLE app.{name} ON CLUSTER main ({columns}) ENGINE = ReplicatedMergeTree {more} ORDER BY id"
        );
        self.sql("s1r1", &sql).await;
    }

    /// What `kh` leaves in Keeper while it works.
    async fn hold_lock(&self, kind: &str) {
        let operation = format!("{kind}:s1r1:0193e0c2a4b07c11b2f3a4b5c6d7e8f9");
        let lock = format!(r#"{{"run":"r1","operation":"{operation}","place":"ops-1:77","step":"one","beat":1}}"#);
        if self.zk("exists '/keephouse/main/lock'").await != "1" {
            self.zk("create '/keephouse' '-'; create '/keephouse/main' '-'; create '/keephouse/main/lock' '{}'").await;
        }
        self.zk(&format!("set '/keephouse/main/lock' '{lock}'")).await;
    }
}

async fn wait(what: &str, secs: u64, ready: impl AsyncFn() -> bool) {
    let started = Instant::now();
    while !ready().await {
        assert!(started.elapsed() < Duration::from_secs(secs), "waited {secs} s for {what}");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// With more time than usual, because the machine that runs the containers may have other work. What
/// happens when the time is up has tests of its own.
async fn look(cx: &CheckCx) -> Report {
    let limits =
        Limits { call: Duration::from_secs(40), check: Duration::from_secs(200), whole: Duration::from_secs(240) };
    run(cx, &checks(), &limits, &[]).await
}

/// Findings as `critical replication/lag: app.ev on s1r2`, and gaps as `unknown replication/lag: s1r2`.
fn said(report: &Report) -> BTreeSet<String> {
    let findings = report.problems.iter().flat_map(|p| &p.findings);
    let findings = findings.map(|f| {
        // The privileges of a grant that differ between versions fill many lines.
        let subject = match f.subject.split_once(", ") {
            Some((first, _)) if first.starts_with("GRANT ") => format!("{first}..."),
            _ => f.subject.clone(),
        };
        format!("{:?} {}: {subject}", f.severity, f.check)
            .replace(&format!("{:?}", f.severity), &format!("{:?}", f.severity).to_lowercase())
    });
    let gaps = report.unchecked.iter().flat_map(|u| {
        let places = if u.places.is_empty() { vec![u.reason.clone()] } else { u.places.clone() };
        u.checks.iter().flat_map(move |c| places.clone().into_iter().map(move |p| format!("unknown {c}: {p}")))
    });
    findings.chain(gaps).collect()
}

/// The evidence of every finding about something.
fn evidence(report: &Report, subject: &str) -> String {
    let findings = report.problems.iter().flat_map(|p| &p.findings).filter(|f| f.subject == subject);
    findings.flat_map(|f| f.evidence.clone()).collect::<Vec<_>>().join("\n")
}

fn show(report: &Report) -> String {
    let problems = report.problems.iter().flat_map(|p| &p.findings).map(|f| {
        let evidence = f.evidence.iter().map(|e| format!("\n        {e}")).collect::<String>();
        let fix = f.fix.as_deref().unwrap_or("NO FIX");
        format!("  {:?} {}: {}\n      {}{evidence}\n      -> {fix}\n", f.severity, f.check, f.subject, f.message)
    });
    let gaps = report.unchecked.iter().map(|u| format!("  unknown {:?} at {:?}: {}\n", u.checks, u.places, u.reason));
    problems.chain(gaps).collect()
}

async fn expect(cx: &CheckCx, secs: u64, what: &str, wanted: &[&str]) -> Report {
    expect_beside(cx, secs, what, wanted, &[]).await
}

/// The checks that look at the whole ensemble share the answers of the Keepers. Which one asks for them,
/// and so has a gap when one gives none, is chance.
fn share_answers_of(keeper: &str) -> Vec<String> {
    ["keeper/quorum", "keeper/config-files"].map(|check| format!("unknown {check}: {keeper}")).into()
}

/// Look until the report says exactly this, and nothing beside it but what may be there or not.
async fn expect_beside(cx: &CheckCx, secs: u64, what: &str, wanted: &[&str], chance: &[String]) -> Report {
    let wanted: BTreeSet<_> = wanted.iter().map(|&w| w.to_owned()).collect();
    let started = Instant::now();
    loop {
        let report = look(cx).await;
        let mut said = said(&report);
        said.retain(|line| !chance.contains(line));
        if said == wanted {
            println!("-- {what}, after {:?}\n{}", started.elapsed(), show(&report));
            return report;
        }
        let missing: Vec<_> = wanted.difference(&said).collect();
        let extra: Vec<_> = said.difference(&wanted).collect();
        assert!(
            started.elapsed() < Duration::from_secs(secs),
            "{what}\nmissing: {missing:#?}\ntoo much: {extra:#?}\n{}",
            show(&report)
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

const SERVER: &str = "exec clickhouse-server --config-file=/etc/clickhouse-server/config.xml > /tmp/server.log 2>&1";

const SHARDS: [&[&str]; 2] = [&["s1r1", "s1r2"], &["s2r1", "s2r2"]];

fn remote_servers(shards: &[&[&str]]) -> String {
    let replica = |host: &&str| format!("<replica><host>{host}</host><port>9000</port></replica>");
    let shard = |hosts: &&[&str]| {
        let replicas: String = hosts.iter().map(replica).collect();
        format!("<shard><internal_replication>true</internal_replication>{replicas}</shard>")
    };
    let shards: String = shards.iter().map(shard).collect();
    format!("<clickhouse><remote_servers replace=\"1\"><main>{shards}</main></remote_servers></clickhouse>")
}

fn macros(shard: &str, replica: &str) -> String {
    format!("<clickhouse><macros><shard>{shard}</shard><replica>{replica}</replica></macros></clickhouse>")
}

fn interserver(host: &str) -> String {
    format!("<clickhouse><interserver_http_host>{host}</interserver_http_host></clickhouse>")
}

fn keeper_config(id: u32, reconfiguration: bool) -> String {
    let voters = NODES.iter().filter_map(|(name, _, id)| Some((name, (*id)?)));
    let raft: String = voters
        .map(|(n, id)| format!("<server><id>{id}</id><hostname>{n}</hostname><port>9234</port></server>"))
        .collect();
    // The first one keeps its data where the package puts it.
    let storage = if id == 1 {
        ""
    } else {
        "<log_storage_path>/var/lib/clickhouse-keeper/log</log_storage_path>
        <snapshot_storage_path>/var/lib/clickhouse-keeper/snapshots</snapshot_storage_path>"
    };
    format!(
        "<clickhouse><listen_host>0.0.0.0</listen_host><keeper_server>
        <tcp_port>9181</tcp_port><server_id>{id}</server_id>
        <enable_reconfiguration>{reconfiguration}</enable_reconfiguration>
        {storage}
        <coordination_settings><min_session_timeout_ms>1000</min_session_timeout_ms></coordination_settings>
        <raft_configuration replace=\"1\">{raft}</raft_configuration></keeper_server></clickhouse>"
    )
}

/// Small caches and pools, and no logs that write all the time.
const BASE: &str = "<clickhouse>
    <listen_host>0.0.0.0</listen_host>
    <logger><level>information</level></logger>
    <skip_binary_checksum_checks>1</skip_binary_checksum_checks>
    <keep_alive_timeout>3</keep_alive_timeout>
    <shutdown_wait_unfinished>5</shutdown_wait_unfinished>
    <max_server_memory_usage>1300000000</max_server_memory_usage>
    <mark_cache_size>16777216</mark_cache_size>
    <background_pool_size>4</background_pool_size>
    <merge_tree>
        <number_of_free_entries_in_pool_to_execute_mutation>1</number_of_free_entries_in_pool_to_execute_mutation>
        <number_of_free_entries_in_pool_to_lower_max_size_of_merge>1</number_of_free_entries_in_pool_to_lower_max_size_of_merge>
        <number_of_free_entries_in_pool_to_execute_optimize_entire_partition>1</number_of_free_entries_in_pool_to_execute_optimize_entire_partition>
    </merge_tree>
    <trace_log remove=\"1\"/><text_log remove=\"1\"/><metric_log remove=\"1\"/>
    <asynchronous_metric_log remove=\"1\"/><query_metric_log remove=\"1\"/><processors_profile_log remove=\"1\"/>
    <background_schedule_pool_log remove=\"1\"/><aggregated_zookeeper_log remove=\"1\"/>
    <graphite_rollup>
        <default><function>avg</function><retention><age>0</age><precision>60</precision></retention></default>
    </graphite_rollup>
    <zookeeper>
        <node><host>s1r1</host><port>9181</port></node>
        <node><host>s1r2</host><port>9181</port></node>
        <node><host>s2r1</host><port>9181</port></node>
        <session_timeout_ms>30000</session_timeout_ms>
    </zookeeper>
</clickhouse>";

const USERS: &str = "<clickhouse>
    <profiles><default><distributed_ddl_task_timeout>170</distributed_ddl_task_timeout></default></profiles>
    <users><default>
        <networks replace=\"1\"><ip>::/0</ip></networks>
        <access_management>1</access_management>
    </default></users>
</clickhouse>";

fn topology(prefix: &str) -> Topology {
    let nodes = NODES.map(|(name, shard, keeper)| Node {
        id: NodeId::new(format!("{prefix}-{name}")),
        cluster: ClusterName::new("test"),
        name: name.into(),
        roles: [Some(Role::Server), keeper.map(|_| Role::Keeper)].into_iter().flatten().collect(),
        shard: Some(shard.into()),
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

#[async_trait]
impl NodeExec for Shells {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        tokio::time::timeout(script.timeout, self.run_in(node.id.as_str(), &script.body))
            .await
            .map_err(|_| Error::Timeout { what: format!("{} on {}", script.label, node.name), after: script.timeout })
    }

    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!()
    }
}

/// Work of every kind until `done`. A statement may fail while a server restarts.
async fn keep_busy(lab: &Lab, done: &AtomicBool, creates: &RwLock<bool>) {
    let work = |(name, ..): (&'static str, _, _)| async move {
        let run = async |sql: String| {
            lab.try_sh(name, &format!("clickhouse-client -n --ignore-error <<'END'\n{sql}\nEND")).await;
        };
        let mut round = 0;
        while !done.load(Ordering::Relaxed) {
            round += 1;
            // 26.3 never gives back some memory for each part that a mutation wrote. So the parts have to stay few, and not
            // every round can have a mutation, or the servers of a fast machine run out of memory.
            let week = round % 8;
            let mutation = if round % 3 == 0 {
                format!("ALTER TABLE app.ev UPDATE s = 'changed' WHERE id = {round};")
            } else {
                String::new()
            };
            run(format!(
                "INSERT INTO app.ev SELECT number, now() - {week} * 86400 * 7, randomString(10) FROM numbers(5000);
                INSERT INTO app.plain SELECT number FROM numbers({round} * 10);
                INSERT INTO app.ev_buffer SELECT number, now(), 'buffered' FROM numbers(10);
                {mutation}
                OPTIMIZE TABLE app.plain FINAL;
                ALTER TABLE app.ev DROP PARTITION ID '202401'"
            ))
            .await;
            let creates = creates.read().await;
            if *creates {
                run(format!(
                    "CREATE TABLE app.t_{name}_{round} ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
                    DROP TABLE app.t_{name}_{round} ON CLUSTER main SYNC"
                ))
                .await;
            }
            drop(creates);
            // Work without end, but not so much that the servers have no time left to answer.
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    join_all(NODES.map(work)).await;
}

/// No alarm on a cluster that works: at rest, under load, and while its servers and Keepers restart.
async fn quiet(image: &str) {
    let lab = Lab::start([image; 4]).await;
    lab.expect(300, "an empty cluster", &[]).await;
    lab.fill().await;
    lab.expect(300, "a healthy cluster", &[]).await;

    let (done, creates) = (AtomicBool::new(false), RwLock::new(true));
    let watch = async {
        for _ in 0..10 {
            let report = lab.full_look("", Severity::Warning).await;
            // Some statement has yet to reach every node.
            let on_its_way = |line: &String| line.starts_with("info schema/drift: table app.t_");
            assert!(said(&report).iter().all(on_its_way), "a busy cluster\n{}", show(&report));
        }
        // ClickHouse gives up an ON CLUSTER statement when the server stops in the middle of it. That is damage
        // to find, so none runs at that time. One that comes while the server is down has to wait for it.
        *creates.write().await = false;
        for (name, _, keeper) in NODES {
            let only_this = async |doing: &str| {
                println!("-- {doing} {name}\n{}", show(&lab.full_look(name, Severity::Warning).await));
            };
            lab.stop(name, "clickhouse-server").await;
            only_this("stopped the server on").await;
            let other = if name == "s1r1" { "s1r2" } else { "s1r1" };
            let late = "(id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id SETTINGS distributed_ddl_task_timeout = 0";
            lab.sql(other, &format!("CREATE TABLE app.late_{name} ON CLUSTER main {late}")).await;
            lab.start_server(name).await;
            only_this("started the server on").await;
            if keeper.is_some() {
                lab.stop(name, "clickhouse-keeper").await;
                only_this("stopped Keeper on").await;
                lab.start_keeper(name).await;
                only_this("started Keeper on").await;
            }
        }
        done.store(true, Ordering::Relaxed);
    };
    tokio::join!(watch, keep_busy(&lab, &done, &creates));
    lab.expect(300, "a cluster after its restart", &[]).await;
}

/// Mistakes that show at once.
async fn quick_faults(image: &str) {
    let lab = Lab::start([image; 4]).await;
    lab.fill().await;
    // The inner table of a view has a name that is not known here.
    lab.sql("s1r1", "DROP VIEW app.mv ON CLUSTER main SYNC").await;
    lab.expect(300, "a healthy cluster", &[]).await;

    // Nothing keeps two machines from having one Name tag, or a tag from naming a host that is not there.
    // What a shard has on one server only must still show.
    let same_name = lab.tagged(|node| node.name = "db".into());
    expect(&same_name, 300, "machines that share one name", &[]).await;
    lab.sql("s2r1", "CREATE VIEW app.only_here AS SELECT 1").await;
    let report = expect(&same_name, 300, "a view on one of them", &["warning schema/drift: view app.only_here"]).await;
    let has_it = evidence(&report, "view app.only_here");
    assert!(has_it.contains(&lab.id("s2r1")), "{has_it}");
    lab.sql("s2r1", "DROP VIEW app.only_here").await;
    let elsewhere = lab.tagged(|node| {
        if node.name == "s2r2" {
            node.host = "s9r9".into();
        }
    });
    expect(&elsewhere, 300, "a wrong host on a tag", &["unknown cluster/tags: s2r2"]).await;

    // This user is told of every table, but not how it is defined.
    let half_blind = "CREATE USER weak ON CLUSTER main; GRANT ON CLUSTER main SHOW TABLES, REMOTE ON *.* TO weak;
        GRANT ON CLUSTER main SELECT ON system.* TO weak; GRANT ON CLUSTER main CREATE TEMPORARY TABLE ON *.* TO weak";
    lab.sql("s1r1", half_blind).await;
    let unseen = NODES.iter().flat_map(|(name, ..)| NEEDS_TABLES.map(|check| format!("unknown {check}: {name}")));
    let unseen: Vec<_> = unseen.collect();
    let unseen: Vec<_> = unseen.iter().map(String::as_str).collect();
    let report = expect(&lab.cx_as("weak"), 300, "a user with too few rights", &unseen).await;
    assert!(show(&report).contains("run GRANT SHOW ON *.* TO that user"));

    // This one has every right, but a row policy hides a part of one system table.
    lab.on_all("CREATE USER veiled; GRANT CURRENT GRANTS ON *.* TO veiled").await;
    lab.on_all("CREATE ROW POLICY veil ON system.clusters USING cluster != 'main' TO veiled").await;
    let hosts = ["cluster/remote-servers", "cluster/tags"];
    let hosts = NODES.iter().flat_map(|(name, ..)| hosts.map(|check| format!("unknown {check}: {name}")));
    let hosts: Vec<_> = hosts.collect();
    let clocks = "unknown cluster/clocks: the servers could not compare their clocks: a row policy hides rows from the \
                  ClickHouse user that kh uses; drop it for that user. It is on system.clusters";
    let hidden: Vec<_> = unseen.iter().copied().chain(hosts.iter().map(String::as_str)).chain([clocks]).collect();
    let report = expect(&lab.cx_as("veiled"), 60, "a user with a row policy", &hidden).await;
    assert!(show(&report).contains("drop row policies on system tables"));
    lab.on_all("DROP ROW POLICY veil ON system.clusters; DROP USER veiled").await;

    // Without a name service nobody can say where these other names of the servers lead, and none may be called wrong.
    let other_names = remote_servers(&[&["alt-s1r1", "alt-s1r2"], &["alt-s2r1", "alt-s2r2"]]);
    join_all(NODES.map(|(name, ..)| lab.put(name, REMOTE, &other_names))).await;
    lab.on_all("SYSTEM RELOAD CONFIG").await;
    lab.expect(60, "servers with a second name", &[]).await;
    let all = |script: &'static str| join_all(NODES.map(|(name, ..)| lab.sh(name, script)));
    all("cp /etc/resolv.conf /tmp/resolv.conf && echo 'nameserver 127.0.0.1' > /etc/resolv.conf").await;
    lab.on_all("SYSTEM DROP DNS CACHE").await;
    let about_hosts = |line: &str| line.contains(" cluster/") || line.contains(" replication/ghost-replica");
    for _ in 0..3 {
        let report = lab.look().await;
        let said: Vec<_> = said(&report).into_iter().filter(|line| about_hosts(line)).collect();
        assert!(said.iter().all(|line| line.starts_with("unknown ")), "{}", show(&report));
        assert!(said.iter().any(|line| line.contains(" cluster/remote-servers")), "{}", show(&report));
    }
    all("cat /tmp/resolv.conf > /etc/resolv.conf").await;
    let names = remote_servers(&SHARDS);
    join_all(NODES.map(|(name, ..)| lab.put(name, REMOTE, &names))).await;
    lab.on_all("SYSTEM DROP DNS CACHE; SYSTEM RELOAD CONFIG").await;
    lab.expect(300, "names lead to hosts again", &[]).await;

    // The tags of two machines were swapped, and an operation did not finish.
    let tags = lab.tagged(|node| match node.name.as_str() {
        "s1r1" => node.replica = Some("s1r2".into()),
        "s1r2" => node.replica = Some("s1r1".into()),
        "s2r1" => {
            node.keeper_id = Some(7);
            node.phase = Phase::Retiring;
            node.operation = Some("replace-1".into());
        }
        _ => drop(node.tags.insert("aws:autoscaling:groupName".into(), "web".into())),
    });
    let wrong_tags = [
        "critical cluster/tags: s1r1",
        "critical cluster/tags: s1r2",
        "critical cluster/tags: s2r1",
        "warning cluster/auto-scaling: s2r2",
    ];
    let unfinished = [&wrong_tags[..], &["warning cluster/tags: s2r1"]].concat();
    expect(&tags, 300, "wrong tags", &unfinished).await;
    lab.expect_during("restart", &tags, "wrong tags while kh runs", &wrong_tags).await;

    let mut fewer = lab.topology.clone();
    fewer.nodes.retain(|node| node.name != "s2r2");
    let uuid = lab.sql("s2r2", "SELECT serverUUID()").await;
    let by_uuid = format!("warning replication/ghost-replica: replica {} of app.machine", uuid.trim());
    let stranger = [
        by_uuid.as_str(),
        "warning cluster/remote-servers: s2r2",
        "warning replication/ghost-replica: replica s2r2 of app.ev",
        "warning replication/ghost-replica: replica s2r2 of app.graphite",
        "warning replication/ghost-replica: replica node-s2r2 of app.composed",
        "warning replication/ghost-replica: replica s2r2 of app.plain",
        "warning replication/ghost-replica: replica s2r2 of app.quoted",
        "warning replication/ghost-replica: replica s2r2 of shared.t",
    ];
    let fewer = lab.cx_with(fewer);
    lab.expect_during("backup", &fewer, "a server that has no tags, while kh makes a backup", &stranger).await;
    // The copies are live, so whose they are has to be known whatever kh does.
    let leaving = stranger.map(|line| line.replace("warning cluster/remote", "info cluster/remote"));
    let leaving = leaving.each_ref().map(String::as_str);
    lab.expect_during("remove", &fewer, "a server that kh removes", &leaving).await;
    lab.zk("rm '/keephouse/main/lock'").await;

    for sql in [
        "CREATE TABLE app.local ON CLUSTER main (id UInt64) ENGINE = MergeTree ORDER BY id",
        "INSERT INTO app.local VALUES (1), (2), (3)",
        "CREATE TABLE app.hollow ON CLUSTER main (id UInt64) ENGINE = MergeTree ORDER BY id",
        "ALTER TABLE app.hollow ADD COLUMN extra UInt8",
        "CREATE TABLE app.apart ON CLUSTER main (id UInt64)
         ENGINE = ReplicatedMergeTree('/clickhouse/apart/{replica}', '{replica}') ORDER BY id",
        "CREATE TABLE app.everywhere ON CLUSTER main (id UInt64)
         ENGINE = ReplicatedMergeTree('/clickhouse/everywhere', '{replica}') ORDER BY id",
        "CREATE TABLE app.haunted ON CLUSTER main (id UInt64)
         ENGINE = ReplicatedMergeTree('/clickhouse/haunted/{shard}', '{replica}') ORDER BY id",
        "CREATE TABLE app.gone (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/haunted/1', 'gone') ORDER BY id",
        "DETACH TABLE app.gone PERMANENTLY",
        "CREATE USER lonely IDENTIFIED WITH no_password; GRANT SELECT ON app.* TO lonely",
        "CREATE TABLE app.outside ON CLUSTER main (id UInt64) ENGINE = MySQL('db:3306', 'd', 't', 'u', 'not-a-secret')",
    ] {
        lab.sql("s1r1", sql).await;
    }
    lab.sql("s1r2", "DETACH TABLE app.haunted PERMANENTLY; GRANT INSERT ON app.plain TO analyst").await;
    lab.sql("s2r1", "CREATE VIEW app.only_here AS SELECT 1; CREATE VIEW app.twice AS SELECT 2").await;
    lab.sql("s2r2", "ALTER ROW POLICY mine ON app.ev USING id < 20").await;
    lab.try_sql("s1r1", "CREATE VIEW app.twice ON CLUSTER main AS SELECT 2").await;
    for name in ["s1r1", "s1r2"] {
        let table = "CREATE TABLE app.first (id UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/first', '{replica}') ORDER BY id";
        lab.sql(name, table).await;
    }
    lab.on_all("CREATE DATABASE spare ENGINE = Replicated('/clickhouse/databases/spare', '{shard}', '{replica}')")
        .await;
    lab.sql("s1r1", "CREATE DATABASE extra ENGINE = Replicated('/clickhouse/databases/spare', '1', 'gone')").await;
    lab.zk("set '/clickhouse/databases/spare/replicas/1|gone' 'old-host:9000:x'").await;
    // A replica that comes or goes makes the others read the list again.
    let another = "CREATE DATABASE extra2 ENGINE = Replicated('/clickhouse/databases/spare', '1', 'other')";
    lab.sql("s1r1", &format!("{another}; DROP DATABASE extra2 SYNC; DETACH DATABASE extra")).await;
    // As after a server came back under another name: the old member has the host of the new one.
    lab.on_all("CREATE DATABASE renamed ENGINE = Replicated('/clickhouse/databases/renamed', '{shard}', '{replica}')")
        .await;
    let before = "CREATE DATABASE old ENGINE = Replicated('/clickhouse/databases/renamed', '1', 'before')";
    lab.sql("s1r1", &format!("{before}; DETACH DATABASE old")).await;

    lab.put("s1r1", MACROS, "<clickhouse><macros><shard>1</shard></macros></clickhouse>").await;
    lab.put("s2r2", MACROS, &macros("2", "s2r1")).await;
    lab.put("s1r1", REMOTE, &remote_servers(&[&["s1r1", "s1r2"], &["s2r1"]])).await;
    let split = remote_servers(&[&["s1r1", "s1r2"], &["s2r1", "s2r2", "old-host"]]);
    let (before, after) = split.rsplit_once(">true<").unwrap();
    lab.put("s2r1", REMOTE, &format!("{before}>false<{after}")).await;
    lab.put("s2r2", REMOTE, &remote_servers(&[&["s1r1", "s1r2"], &["s2r1"]])).await;
    let password = "<interserver_http_credentials><user>u</user><password>p</password></interserver_http_credentials>";
    lab.put("s2r1", INTERSERVER, &interserver("s2r1").replace("</clickhouse>", &format!("{password}</clickhouse>")))
        .await;
    lab.on_all("SYSTEM RELOAD CONFIG").await;

    let wanted = [
        "critical access/drift: row policy app.mine ON ev",
        "critical cluster/macros: s1r1",
        "critical cluster/macros: s2r1, s2r2",
        "critical cluster/macros: s2r2",
        "critical cluster/tags: s2r2",
        "critical replication/different-paths: app.apart in shard 1",
        "critical replication/different-paths: app.apart in shard 2",
        "critical replication/ghost-replica: replica s1r2 of app.haunted",
        "critical replication/interserver: interserver_http_credentials",
        "critical replication/unreplicated-table: app.local",
        "info cluster/stuck-ddl: s2r1",
        "info schema/drift: hidden values",
        "info schema/drift: table app.everywhere",
        "info schema/drift: table app.first",
        "warning access/drift: GRANT INSERT ON app.plain TO analyst",
        "warning access/drift: user lonely",
        "warning cluster/macros: s1r1",
        "warning cluster/remote-servers: cluster main",
        "warning cluster/remote-servers: cluster main, shard 2",
        "unknown cluster/remote-servers: nobody could say where old-host leads: the machines find no address for it",
        "warning cluster/remote-servers: s2r2",
        "warning replication/ghost-replica: replica gone of app.haunted",
        "warning replication/ghost-replica: replica before of database renamed",
        "warning replication/ghost-replica: replica gone of database spare",
        "warning replication/unreplicated-table: app.hollow",
        "warning schema/drift: table app.haunted",
        "warning schema/drift: table app.hollow",
        "warning schema/drift: view app.only_here",
    ];
    let report = lab.expect(300, "many mistakes", &wanted).await;
    assert!(!show(&report).contains("NO FIX"));
}

const MACROS: &str = "/etc/clickhouse-server/config.d/macros.xml";
const REMOTE: &str = "/etc/clickhouse-server/config.d/remote.xml";
const INTERSERVER: &str = "/etc/clickhouse-server/config.d/interserver.xml";

/// Mistakes that count only when they last, and what a dead replica takes with it.
async fn slow_faults(image: &str) {
    // A table that no longer reads its log also turns read-only when its session ends, and on a machine with too much
    // to do a session can end by itself.
    let lab =
        Lab::start_with([image; 4], &BASE.replace("<session_timeout_ms>30000<", "<session_timeout_ms>60000<")).await;
    lab.sql("s1r1", "CREATE DATABASE app ON CLUSTER main").await;
    for name in ["lag", "paused", "blocked", "half", "only", "unseen", "lost"] {
        lab.table(name, "id UInt64", "").await;
    }
    lab.table("failing", "id UInt64, s String", "").await;
    lab.table("dropped", "id UInt64", "PARTITION BY id % 2").await;
    lab.table("nowhere", "id UInt64, s String", "PARTITION BY s").await;
    for name in ["busy", "merged"] {
        lab.table(name, "id UInt64", "").await;
    }
    lab.sql(
        "s1r1",
        "CREATE TABLE app.trimmed ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree PARTITION BY id ORDER BY id
         SETTINGS max_replicated_logs_to_keep = 10, min_replicated_logs_to_keep = 5, cleanup_delay_period = 1,
             max_cleanup_delay_period = 2, cleanup_delay_period_random_add = 0",
    )
    .await;
    // A user with little memory must see the same, or a table with many parts would hide what is wrong with it.
    let small = "<clickhouse><profiles><small><max_memory_usage>100000000</max_memory_usage></small></profiles>
        <users><small><password></password><profile>small</profile><networks><ip>::/0</ip></networks>
        <access_management>1</access_management><named_collection_control>1</named_collection_control>
        </small></users></clickhouse>";
    join_all(NODES.iter().map(|(name, ..)| lab.put(name, "/etc/clickhouse-server/users.d/small.xml", small))).await;
    lab.on_all("SYSTEM RELOAD CONFIG").await;
    let roomy = "parts_to_throw_insert = 10000, parts_to_delay_insert = 10000";
    let many = format!("ORDER BY id SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, {roomy}");
    lab.sql("s1r1", &format!("CREATE TABLE app.many ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree {many}"))
        .await;
    // Two thousand parts in one partition, made without Keeper because that is faster.
    let pieces = format!(
        "CREATE TABLE app.pieces (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS {roomy};
        SYSTEM STOP MERGES app.pieces;
        INSERT INTO app.pieces SELECT number FROM numbers(2000)
            SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1"
    );
    join_all(["s2r1", "s2r2"].map(|name| lab.sql(name, &pieces))).await;
    lab.sql("s2r2", "ALTER TABLE app.many ATTACH PARTITION tuple() FROM app.pieces").await;
    lab.sql("s2r1", "SYSTEM SYNC REPLICA app.many").await;
    join_all(["s2r1", "s2r2"].map(|name| lab.sql(name, "DROP TABLE app.pieces SYNC"))).await;
    let parts = "SELECT count(), uniq(partition_id) FROM system.parts WHERE table = 'many' AND active";
    assert_eq!(lab.sql("s2r1", parts).await.trim(), "2000\t1");
    lab.expect(300, "a healthy cluster", &[]).await;

    lab.sql("s1r1", "INSERT INTO app.failing VALUES (1, 'a')").await;
    lab.sql("s1r2", "SYSTEM SYNC REPLICA app.failing").await;

    // This replica gets part of what is written, and then no longer learns of the rest.
    let writing = "until [ -e /tmp/enough ]; do
        clickhouse-client -q 'INSERT INTO app.busy SELECT rand() FROM numbers(10)'; sleep 0.5; done";

    let started = Instant::now();
    // Shard 1: one server cannot fetch, one table is behind, and some work cannot succeed.
    lab.sql("s1r2", "SYSTEM STOP FETCHES app.lag; SYSTEM STOP REPLICATION QUEUES app.paused").await;
    // Its peers find an address in Keeper that takes no packets, as behind a firewall.
    lab.put("s1r1", INTERSERVER, &interserver("10.255.255.1")).await;
    lab.stop("s1r1", "clickhouse-server").await;
    lab.start_server("s1r1").await;
    lab.background("s1r1", "LANG=C", writing).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    lab.sql("s1r2", "SYSTEM STOP PULLING REPLICATION LOG app.busy").await;
    lab.sql(
        "s1r1",
        "INSERT INTO app.lag VALUES (1);
        INSERT INTO app.blocked VALUES (1);
        ALTER TABLE app.paused ADD COLUMN more UInt8 SETTINGS alter_sync = 0",
    )
    .await;
    lab.sql("s1r1", "ALTER TABLE app.failing UPDATE s = toString(throwIf(id = 1)) WHERE 1 SETTINGS mutations_sync = 0")
        .await;
    // This server no longer knows its own name, so it leaves ON CLUSTER statements alone.
    lab.sh("s1r2", "sed 's/.*s1r2$/10.255.255.1 s1r2/' /etc/hosts > /tmp/hosts && cat /tmp/hosts > /etc/hosts").await;
    lab.sql("s1r2", "SYSTEM DROP DNS CACHE; SYSTEM RELOAD CONFIG").await;

    // One server works on a long statement, and later ones wait behind it.
    let tiny = "<clickhouse><remote_servers><tiny><shard><internal_replication>true</internal_replication>
        <replica><host>s2r1</host><port>9000</port></replica></shard></tiny></remote_servers></clickhouse>";
    for (name, ..) in NODES {
        lab.put(name, "/etc/clickhouse-server/config.d/tiny.xml", tiny).await;
    }
    lab.on_all("SYSTEM RELOAD CONFIG").await;
    let slow = "CREATE TABLE app.slow ON CLUSTER tiny ENGINE = Memory AS SELECT sleepEachRow(1) AS x FROM numbers(3000)
        SETTINGS max_block_size = 1, distributed_ddl_task_timeout = 0";
    lab.sql("s2r1", slow).await;

    // Shard 2: a server dies with rows that its peer did not get.
    lab.sql(
        "s2r1",
        "INSERT INTO app.dropped VALUES (1), (2);
        INSERT INTO app.trimmed VALUES (0), (1);
        INSERT INTO app.merged VALUES (1); INSERT INTO app.merged VALUES (2); INSERT INTO app.merged VALUES (3);
        SYSTEM STOP MERGES app.merged;
        SYSTEM STOP FETCHES app.only; SYSTEM STOP FETCHES app.lost; SYSTEM STOP FETCHES app.nowhere;
        SYSTEM STOP PULLING REPLICATION LOG app.unseen",
    )
    .await;
    lab.sql(
        "s2r2",
        "SYSTEM SYNC REPLICA app.dropped; SYSTEM SYNC REPLICA app.trimmed; SYSTEM SYNC REPLICA app.merged;
        OPTIMIZE TABLE app.merged FINAL SETTINGS alter_sync = 0;
        INSERT INTO app.only VALUES (1); INSERT INTO app.lost VALUES (1); INSERT INTO app.unseen VALUES (1);
        INSERT INTO app.nowhere VALUES (1, 'p')",
    )
    .await;
    lab.sql(
        "s2r1",
        "SYSTEM SYNC REPLICA app.only PULL; SYSTEM SYNC REPLICA app.lost PULL; SYSTEM SYNC REPLICA app.nowhere PULL",
    )
    .await;
    let merged = "SELECT count() FROM system.zookeeper WHERE name LIKE 'all_0_2_1%'
        AND path = (SELECT concat(replica_path, '/parts') FROM system.replicas WHERE table = 'merged')";
    wait("the merge on one replica", 150, async || lab.sql("s2r2", merged).await.trim() == "1").await;
    lab.signal("s2r2", "clickhouse-server", "KILL").await;
    // What was dropped is on record in the log only as long as the log is not cut.
    let mut cut = String::from("ALTER TABLE app.trimmed DROP PARTITION 0;\n");
    for _ in 0..40 {
        cut += "INSERT INTO app.trimmed SELECT 1 FROM numbers(1) SETTINGS insert_deduplicate = 0;\n";
    }
    lab.sql("s2r1", &cut).await;
    lab.sql(
        "s2r1",
        "ALTER TABLE app.dropped DROP PARTITION 1; OPTIMIZE TABLE app.dropped FINAL;
        SYSTEM START FETCHES app.only",
    )
    .await;
    // This is on record like a partition that was replaced, but the part that only the dead server has stays wanted.
    let attach =
        "CREATE TABLE app.pieces (id UInt64) ENGINE = MergeTree ORDER BY id; INSERT INTO app.pieces VALUES (9);
        ALTER TABLE app.only ATTACH PARTITION tuple() FROM app.pieces; DROP TABLE app.pieces SYNC";
    lab.sql("s2r1", attach).await;
    let drop_replica = async || {
        let sql = "SYSTEM DROP REPLICA 's2r2' FROM TABLE app.lost; SYSTEM DROP REPLICA 's2r2' FROM TABLE app.nowhere";
        lab.try_sql("s2r1", sql).await.success()
    };
    wait("the session of the dead server to end", 150, drop_replica).await;
    lab.sql("s2r1", "SYSTEM START FETCHES app.lost; SYSTEM START FETCHES app.nowhere").await;
    // A server without its table looks like one that has yet to create it, as long as a statement about it waits.
    lab.sql("s1r2", "DETACH TABLE app.half PERMANENTLY").await;
    let comment = "ALTER TABLE app.half ON CLUSTER main MODIFY COMMENT 'x' SETTINGS distributed_ddl_task_timeout = 0";
    lab.sql("s1r1", comment).await;
    // The statement about `later` that waits for the dead server says nothing about `late`.
    lab.sql(
        "s1r1",
        "CREATE DATABASE later ON CLUSTER main SETTINGS distributed_ddl_task_timeout = 0; CREATE VIEW app.late AS SELECT 1",
    )
    .await;

    let behind = [
        "app.blocked on s1r2",
        "app.busy on s1r2",
        "app.lag on s1r2",
        "app.nowhere on s2r1",
        "app.only on s2r1",
        "app.unseen on s2r1",
    ];
    let silent: Vec<_> = ASKS_SERVERS.iter().map(|check| format!("unknown {check}: s2r2")).collect();
    let expect = async |cx: CheckCx, secs, what, lag: &str, found: &[&str]| {
        let lag = behind.map(|table| format!("{lag} replication/lag: {table}"));
        // Newer versions fill such a table under another name first.
        let half_made = (image == OLD).then_some("info schema/drift: table app.slow");
        let wanted: Vec<_> =
            lag.iter().chain(&silent).map(String::as_str).chain(found.iter().copied()).chain(half_made).collect();
        expect(&cx, secs, what, &wanted).await
    };
    let young = [
        "critical replication/interserver: s1r1 from s1r2",
        "info replication/parts-nobody-has: app.nowhere",
        "info replication/parts-nobody-has: app.only on s2r2",
        "info replication/parts-nobody-has: app.unseen on s2r2",
        "warning cluster/remote-servers: s1r2",
        "warning replication/lost-parts: app.lost on s2r1 and its replicas",
        "warning replication/parts-nobody-has: app.trimmed on s2r2",
        "info replication/ghost-replica: replica s1r2 of app.half",
        "info schema/drift: database later",
        "info schema/drift: table app.half",
        "warning schema/drift: table app.paused",
        "warning schema/drift: view app.late",
    ];
    let report = expect(lab.cx(), 100, "faults that are new", "warning", &young).await;
    let busy = evidence(&report, "app.busy on s1r2");
    assert!(busy.contains("has not read the replication log for") && busy.contains("entries wait there"), "{busy}");
    println!("{:?} since the first fault", started.elapsed());

    tokio::time::sleep(Duration::from_secs(320).saturating_sub(started.elapsed())).await;
    let later = [
        "critical cluster/stuck-ddl: s1r2",
        "critical replication/ghost-replica: replica s1r2 of app.half",
        "critical replication/interserver: s1r1 from s1r2",
        "critical replication/parts-nobody-has: app.nowhere",
        "critical replication/parts-nobody-has: app.only on s2r2",
        "critical replication/parts-nobody-has: app.unseen on s2r2",
        "critical replication/stuck-queue: app.blocked on s1r2",
        "info cluster/stuck-ddl: s2r1",
        "unknown cluster/stuck-ddl: s2r2",
        "warning cluster/remote-servers: s1r2",
        "warning cluster/stuck-ddl: s2r2",
        "warning replication/lost-parts: app.lost on s2r1 and its replicas",
        "warning replication/parts-nobody-has: app.trimmed on s2r2",
        "warning replication/stuck-queue: app.failing on s1r1",
        "warning replication/stuck-queue: app.failing on s1r2",
        "warning replication/stuck-queue: app.paused on s1r2",
        "warning schema/drift: database later",
        "warning schema/drift: table app.half",
        "warning schema/drift: table app.paused",
        "warning schema/drift: view app.late",
    ];
    expect(lab.cx(), 300, "faults that last", "critical", &later).await;
    expect(lab.cx_as("small"), 300, "the same with little memory", "critical", &later).await;

    lab.sh("s1r1", "touch /tmp/enough").await;
    lab.sql("s1r2", "SYSTEM START PULLING REPLICATION LOG app.busy").await;
    lab.sql("s2r1", "SYSTEM START MERGES app.merged").await;
    // Take it all back. The dead server finds that two of its replicas are no longer registered, so its peer
    // still waits for the rows, although they are there again.
    lab.start_server("s2r2").await;
    lab.put("s1r1", INTERSERVER, &interserver("s1r1")).await;
    lab.stop("s1r1", "clickhouse-server").await;
    lab.start_server("s1r1").await;
    lab.sh("s1r2", "sed 's/^10.255.255.1 /127.0.0.1 /' /etc/hosts > /tmp/hosts && cat /tmp/hosts > /etc/hosts").await;
    lab.sql("s1r2", "ATTACH TABLE app.half").await;
    lab.stop("s1r2", "clickhouse-server").await;
    lab.start_server("s1r2").await;
    lab.sql("s1r1", "KILL MUTATION WHERE table = 'failing'").await;
    lab.sql("s2r1", "SYSTEM START PULLING REPLICATION LOG app.unseen; KILL QUERY WHERE query LIKE '%app.slow%' SYNC")
        .await;
    lab.sql("s2r1", "DROP TABLE IF EXISTS app.slow SYNC").await;
    lab.sql("s2r1", "ALTER TABLE app.paused ADD COLUMN more UInt8").await;
    lab.sql("s1r1", "DROP VIEW app.late").await;
    let blind = NEEDS_KEEPER.map(|check| format!("unknown {check}: s2r2"));
    let after = [
        "critical replication/lag: app.nowhere on s2r1",
        "critical replication/readonly-replica: app.lost on s2r2",
        "critical replication/readonly-replica: app.nowhere on s2r2",
        "warning replication/lost-parts: app.lost on s2r1 and its replicas",
    ];
    // Nobody can fetch the rows of `nowhere`, but they are on the disk of s2r2, so this is no loss.
    let after = [&after[..], &blind.each_ref().map(String::as_str)].concat();
    lab.expect(300, "a server without its place in Keeper", &after).await;
    lab.on_all("DROP TABLE IF EXISTS app.lost SYNC; DROP TABLE IF EXISTS app.nowhere SYNC").await;
    lab.expect(300, "everything repaired", &[]).await;
}

/// The checks that believe nothing when a server hides tables or their definitions.
const NEEDS_TABLES: [&str; 12] = [
    "access/drift",
    "cluster/macros",
    "replication/different-paths",
    "replication/ghost-replica",
    "replication/interserver",
    "replication/lag",
    "replication/lost-parts",
    "replication/parts-nobody-has",
    "replication/readonly-replica",
    "replication/stuck-queue",
    "replication/unreplicated-table",
    "schema/drift",
];

/// The checks that go by numbers from Keeper, which are all 0 on a server that has lost it.
const NEEDS_KEEPER: [&str; 6] = [
    "replication/different-paths",
    "replication/ghost-replica",
    "replication/interserver",
    "replication/lag",
    "replication/lost-parts",
    "replication/parts-nobody-has",
];

/// The checks that cannot be complete when a server does not answer.
const ASKS_SERVERS: [&str; 17] = [
    "access/drift",
    "cluster/clocks",
    "cluster/compatibility-pin",
    "cluster/macros",
    "cluster/remote-servers",
    "cluster/tags",
    "cluster/versions",
    "replication/different-paths",
    "replication/ghost-replica",
    "replication/interserver",
    "replication/lag",
    "replication/lost-parts",
    "replication/parts-nobody-has",
    "replication/readonly-replica",
    "replication/stuck-queue",
    "replication/unreplicated-table",
    "schema/drift",
];

/// Everything that can be wrong with Keeper, and a server that hangs.
async fn keeper_faults(image: &str) {
    let lab = Lab::start([image; 4]).await;
    lab.fill().await;
    lab.sql("s1r1", "DROP VIEW app.mv ON CLUSTER main SYNC").await;
    lab.expect(300, "a healthy cluster", &[]).await;

    lab.signal("s2r2", "clickhouse-server", "STOP").await;
    let silent = ASKS_SERVERS.map(|check| format!("unknown {check}: s2r2"));
    lab.expect(300, "a server that hangs", &silent.each_ref().map(String::as_str)).await;
    lab.signal("s2r2", "clickhouse-server", "CONT").await;
    lab.expect(300, "a server that is back", &[]).await;

    let nowhere = "<clickhouse><zookeeper replace=\"1\"><node><host>10.255.255.1</host><port>9181</port></node>
        <session_timeout_ms>30000</session_timeout_ms></zookeeper></clickhouse>";
    lab.put("s2r2", "/etc/clickhouse-server/config.d/nowhere.xml", nowhere).await;
    // ClickHouse keeps the session it has, so nothing happens until it connects again.
    lab.expect(300, "the wrong Keepers in the configuration", &["critical keeper/config-files: s2r2"]).await;
    lab.stop("s2r2", "clickhouse-server").await;
    lab.background("s2r2", "LANG=C", SERVER).await;
    let readonly = [
        "critical keeper/config-files: s2r2",
        "critical replication/readonly-replica: app.ev on s2r2",
        "critical replication/readonly-replica: app.plain on s2r2",
        "critical replication/readonly-replica: shared.t on s2r2",
        "critical replication/readonly-replica: app.composed on s2r2",
        "critical replication/readonly-replica: app.graphite on s2r2",
        "critical replication/readonly-replica: app.machine on s2r2",
        "critical replication/readonly-replica: app.quoted on s2r2",
        "unknown cluster/macros: s2r2",
    ];
    let blind = NEEDS_KEEPER.map(|check| format!("unknown {check}: s2r2"));
    let readonly = [&readonly[..], &blind.each_ref().map(String::as_str)].concat();
    lab.expect(300, "a server that lost Keeper", &readonly).await;
    lab.sh("s2r2", "rm /etc/clickhouse-server/config.d/nowhere.xml").await;
    lab.stop("s2r2", "clickhouse-server").await;
    lab.start_server("s2r2").await;
    lab.expect(300, "a server that found Keeper again", &[]).await;

    lab.stop("s2r1", "clickhouse-keeper").await;
    let one_down = [
        "warning keeper/quorum: s2r1",
        "unknown cluster/tags: s2r1",
        "unknown cluster/versions: s2r1",
        "unknown keeper/leader: s2r1",
        "unknown keeper/reconfiguration: s2r1",
    ];
    let chance = share_answers_of("s2r1");
    expect_beside(&lab.cx(), 300, "one Keeper down", &one_down, &chance).await;
    lab.stop("s1r2", "clickhouse-keeper").await;
    let alarm = async || said(&lab.look().await).contains("critical keeper/quorum: Keeper");
    wait("the alarm about the lost majority", 180, alarm).await;
    lab.nobody_reaches_keeper("two Keepers down").await;
    // This server starts without Keeper, and its tables wait a minute before they try again.
    lab.stop("s2r2", "clickhouse-server").await;
    lab.background("s2r2", "LANG=C", SERVER).await;
    wait("the server on s2r2", 180, async || lab.try_sql("s2r2", "SELECT 1").await.success()).await;
    for name in ["s1r2", "s2r1"] {
        lab.start_keeper(name).await;
    }
    let (started, mut waited) = (Instant::now(), false);
    loop {
        let report = lab.look().await;
        let said = said(&report);
        let alarm =
            |line: &String| line.starts_with("critical replication/readonly-replica: ") && line.ends_with("s2r2");
        assert!(!said.iter().any(alarm), "{}", show(&report));
        waited |= said.contains("info replication/readonly-replica: app.ev on s2r2");
        if said.is_empty() {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(300), "all Keepers back\n{}", show(&report));
    }
    assert!(waited, "the tables of s2r2 were not read-only");

    for signal in ["STOP", "CONT"] {
        for name in ["s1r2", "s2r1"] {
            lab.signal(name, "clickhouse-keeper", signal).await;
        }
        if signal == "STOP" {
            lab.nobody_reaches_keeper("two Keepers that hang").await;
        }
    }
    lab.expect(300, "two Keepers that hung", &[]).await;

    // One member is taken out. Nobody told the configuration files.
    lab.zk("reconfig remove '3'").await;
    lab.stop("s2r1", "clickhouse-keeper").await;
    let removed = [
        "unknown cluster/tags: s2r1",
        "unknown cluster/versions: s2r1",
        "unknown keeper/leader: s2r1",
        "unknown keeper/reconfiguration: s2r1",
        "warning keeper/config-files: s1r1",
        "warning keeper/config-files: s1r2",
        "warning keeper/config-files: s2r1",
        "warning keeper/config-files: s2r2",
        "warning keeper/quorum: Keeper",
    ];
    expect_beside(&lab.cx(), 300, "a member removed", &removed, &chance).await;
    // Its place is taken by a Keeper on another machine, which was never added and runs on its own.
    let own =
        keeper_config(9, false).replace("<raft_configuration replace=\"1\">", "<raft_configuration replace=\"1\"><!--");
    let own = own.replace(
        "</raft_configuration>",
        "--><server><id>9</id><hostname>s2r2</hostname><port>9234</port></server></raft_configuration>",
    );
    lab.put("s2r2", "/etc/clickhouse-keeper/keeper_config.d/test.xml", &own).await;
    tokio::time::sleep(BEFORE_KEEPER).await;
    lab.start_keeper("s2r2").await;
    let up = async || lab.try_sh("s2r2", "(: < /dev/tcp/localhost/9181)").await.success();
    wait("the second Keeper on s2r2", 180, up).await;
    let moved = lab.tagged(|node| match node.name.as_str() {
        "s2r1" => {
            node.roles.remove(&Role::Keeper);
            node.keeper_id = None;
        }
        "s2r2" => {
            node.roles.insert(Role::Keeper);
            node.keeper_id = Some(9);
        }
        _ => {}
    });
    let split = [
        "critical keeper/leader: Keeper",
        "warning keeper/config-files: s1r1",
        "warning keeper/config-files: s1r2",
        "warning keeper/config-files: s2r1",
        "warning keeper/config-files: s2r2",
        "warning keeper/quorum: Keeper",
        "warning keeper/quorum: s2r2",
        "warning keeper/reconfiguration: s2r2",
    ];
    expect(&moved, 300, "two ensembles", &split).await;
}

/// Names that lead to one place, and servers that are taken for each other.
async fn mistaken_identity(image: &str) {
    let lab = Lab::start([image; 4]).await;
    lab.sql("s1r1", "CREATE DATABASE app ON CLUSTER main").await;
    lab.table("ev", "id UInt64", "").await;
    lab.table("more", "id UInt64", "").await;
    for name in ["s1r1", "s2r1"] {
        lab.sql(name, "INSERT INTO app.ev SELECT number FROM numbers(10)").await;
    }

    // Every machine has a second name, and the servers use that one.
    let zookeeper = "<clickhouse><zookeeper replace=\"1\"><node><host>alt-s1r1</host><port>9181</port></node>
        <node><host>alt-s1r2</host><port>9181</port></node><node><host>alt-s2r1</host><port>9181</port></node>
        <session_timeout_ms>30000</session_timeout_ms></zookeeper></clickhouse>";
    for (name, ..) in NODES {
        lab.put(name, REMOTE, &remote_servers(&[&["alt-s1r1", "alt-s1r2"], &["alt-s2r1", "alt-s2r2"]])).await;
        lab.put(name, ZOOKEEPER, zookeeper).await;
        lab.put(name, INTERSERVER, &interserver(&format!("alt-{name}"))).await;
    }
    for (name, ..) in NODES {
        lab.stop(name, "clickhouse-server").await;
        lab.start_server(name).await;
    }
    lab.expect(300, "machines with two names", &[]).await;
    lab.stop("s2r2", "clickhouse-server").await;
    let silent = ASKS_SERVERS.map(|check| format!("unknown {check}: s2r2"));
    let renamed = lab.tagged(|node| node.replica = Some(format!("tag-{}", node.name)));
    let wrong_tags = ["critical cluster/tags: s1r1", "critical cluster/tags: s1r2", "critical cluster/tags: s2r1"];
    let wanted = [&silent.each_ref().map(String::as_str)[..], &wrong_tags].concat();
    expect(&renamed, 300, "a server that is down, and tags that do not know its name", &wanted).await;
    lab.start_server("s2r2").await;
    lab.expect(300, "machines with two names, all up", &[]).await;

    // A node that kh has just added.
    for name in ["s1r1", "s1r2", "s2r1"] {
        lab.sql(name, "CREATE VIEW app.later AS SELECT 1").await;
    }
    lab.sql("s2r2", "SYSTEM STOP FETCHES app.more").await;
    // Else the server could still be catching up after its start, which is another reason not to raise an alarm.
    tokio::time::sleep(Duration::from_secs(20)).await;
    lab.sql_in_time("s2r1", "INSERT INTO app.more VALUES (1)").await;
    lab.expect(
        300,
        "a server that lacks things",
        &["warning replication/lag: app.more on s2r2", "warning schema/drift: view app.later"],
    )
    .await;
    let less = ["info replication/lag: app.more on s2r2", "warning schema/drift: view app.later"];
    lab.expect_during("restart", &lab.cx(), "a server that lacks things while kh restarts one", &less).await;
    let joining = lab.tagged(|node| {
        if node.name == "s2r2" {
            node.phase = Phase::Joining;
            node.operation = Some("add:s2r2:0193e0c2a4b07c11b2f3a4b5c6d7e8f9".into());
        }
    });
    lab.expect_during("add", &joining, "a server that joins", &["info replication/lag: app.more on s2r2"]).await;
    lab.zk("rm '/keephouse/main/lock'").await;
    lab.sql("s2r2", "SYSTEM START FETCHES app.more; CREATE VIEW app.later AS SELECT 1").await;

    // One server keeps its users in Keeper, the others on their disks.
    let users = "<clickhouse><user_directories replace=\"1\"><users_xml><path>users.xml</path></users_xml>
        <replicated><zookeeper_path>/clickhouse/access</zookeeper_path></replicated></user_directories></clickhouse>";
    lab.put("s2r2", USERS_IN_KEEPER, users).await;
    lab.stop("s2r2", "clickhouse-server").await;
    lab.start_server("s2r2").await;
    lab.on_all("CREATE ROLE apart").await;
    lab.expect(300, "a role in two kinds of places", &["warning access/drift: role apart"]).await;
    lab.on_all("DROP ROLE apart").await;
    lab.sh("s2r2", &format!("rm {USERS_IN_KEEPER}")).await;

    // It is started from a copy of another server's disk.
    let uuid = lab.sh("s2r1", "cat /var/lib/clickhouse/uuid").await;
    lab.stop("s2r2", "clickhouse-server").await;
    lab.sh("s2r2", &format!("cp /var/lib/clickhouse/uuid /tmp/uuid; printf %s {uuid} > /var/lib/clickhouse/uuid"))
        .await;
    lab.start_server("s2r2").await;
    lab.expect(300, "a copied disk", &["warning cluster/macros: s2r1, s2r2"]).await;
    lab.stop("s2r2", "clickhouse-server").await;
    lab.sh("s2r2", "cat /tmp/uuid > /var/lib/clickhouse/uuid").await;

    // It uses a Keeper of its own, so nothing in Keeper is as it was.
    let own = keeper_config(9, true);
    let (before, rest) = own.split_once("<raft_configuration replace=\"1\">").unwrap();
    let (_, after) = rest.split_once("</raft_configuration>").unwrap();
    let alone = "<server><id>9</id><hostname>s2r2</hostname><port>9234</port></server>";
    let own = format!("{before}<raft_configuration replace=\"1\">{alone}</raft_configuration>{after}");
    lab.put("s2r2", "/etc/clickhouse-keeper/keeper_config.d/test.xml", &own).await;
    tokio::time::sleep(BEFORE_KEEPER).await;
    lab.start_keeper("s2r2").await;
    let other = "<clickhouse><zookeeper replace=\"1\"><node><host>s2r2</host><port>9181</port></node>
        <session_timeout_ms>30000</session_timeout_ms></zookeeper></clickhouse>";
    lab.put("s2r2", ZOOKEEPER, other).await;
    lab.start_server("s2r2").await;
    for name in ["s2r1", "s2r2"] {
        let table = "CREATE TABLE app.split (id UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/split', '{replica}') ORDER BY id";
        lab.sql(name, table).await;
    }
    let blind = NEEDS_KEEPER.map(|check| format!("unknown {check}: s2r2"));
    let apart = [
        "critical keeper/config-files: s2r2",
        "critical replication/different-paths: app.split in shard 2",
        "critical replication/readonly-replica: app.ev on s2r2",
        "critical replication/readonly-replica: app.more on s2r2",
        "info schema/drift: table app.split",
        "unknown replication/interserver: s2r1",
        "warning keeper/config-files: s2r2",
    ];
    let wanted = [&blind.each_ref().map(String::as_str)[..], &apart].concat();
    lab.expect(300, "replicas on different Keepers", &wanted).await;
    lab.on_all("DROP TABLE IF EXISTS app.split SYNC").await;
    lab.put("s2r2", ZOOKEEPER, zookeeper).await;
    lab.stop("s2r2", "clickhouse-server").await;
    lab.stop("s2r2", "clickhouse-keeper").await;
    lab.sh("s2r2", "rm -r /var/lib/clickhouse-keeper").await;
    lab.start_server("s2r2").await;
    lab.expect(300, "one Keeper for all again", &[]).await;

    passwords(&lab).await;
    twins(&lab).await;
}

/// Servers that ask each other for a password, which the probe does not have.
async fn passwords(lab: &Lab) {
    let with = |name: &str, password: &str| {
        let credentials = format!(
            "<interserver_http_credentials><user>u</user><password>{password}</password></interserver_http_credentials>"
        );
        interserver(&format!("alt-{name}")).replace("</clickhouse>", &format!("{credentials}</clickhouse>"))
    };
    for (name, ..) in NODES {
        lab.put(name, INTERSERVER, &with(name, "one")).await;
    }
    lab.on_all("SYSTEM RELOAD CONFIG; SYSTEM FLUSH LOGS; TRUNCATE TABLE IF EXISTS system.part_log").await;
    let nobody_knows = NODES.map(|(name, ..)| format!("unknown replication/interserver: {name}"));
    lab.expect(300, "a password that nobody has used", &nobody_knows.each_ref().map(String::as_str)).await;
    for name in ["s1r1", "s2r1"] {
        lab.sql_in_time(name, "INSERT INTO app.more VALUES (2)").await;
    }
    for name in ["s1r2", "s2r2"] {
        lab.sql_in_time(name, "SYSTEM SYNC REPLICA app.more; INSERT INTO app.more VALUES (3)").await;
    }
    for name in ["s1r1", "s2r1"] {
        lab.sql_in_time(name, "SYSTEM SYNC REPLICA app.more").await;
    }
    lab.on_all("SYSTEM FLUSH LOGS").await;
    lab.expect(300, "a password that works", &[]).await;

    lab.put("s1r2", INTERSERVER, &with("s1r2", "two")).await;
    lab.sql("s1r2", "SYSTEM RELOAD CONFIG").await;
    lab.sql_in_time("s1r1", "INSERT INTO app.more VALUES (4)").await;
    lab.expect(300, "two passwords", &["critical replication/interserver: interserver_http_credentials"]).await;
    for (name, ..) in NODES {
        lab.put(name, INTERSERVER, &interserver(&format!("alt-{name}"))).await;
    }
    lab.on_all("SYSTEM RELOAD CONFIG").await;
    lab.expect(300, "no password", &[]).await;
}

/// Two servers that are one replica. The advice must not cost a row, so the test follows it.
async fn twins(lab: &Lab) {
    // Only app.ev shall lose a part. The last insert into app.more could still wait for its next try to copy.
    lab.sql_in_time("s1r2", "SYSTEM SYNC REPLICA app.more").await;
    lab.sql("s1r2", "SYSTEM SYNC REPLICA app.ev; SYSTEM STOP FETCHES app.ev").await;
    lab.sql("s1r1", "INSERT INTO app.ev SELECT 200 + number FROM numbers(5)").await;
    lab.stop("s1r1", "clickhouse-server").await;
    lab.stop("s1r2", "clickhouse-server").await;
    lab.put("s1r2", MACROS, &macros("1", "s1r1")).await;
    lab.start_server("s1r2").await;
    lab.sql_in_time("s1r2", "INSERT INTO app.ev SELECT 100 + number FROM numbers(5)").await;
    lab.start_server("s1r1").await;
    let blind = [
        "replication/different-paths",
        "replication/ghost-replica",
        "replication/interserver",
        "replication/lag",
        "replication/lost-parts",
        "replication/parts-nobody-has",
    ]
    .map(|check| format!("unknown {check}: s1r1"));
    let wanted = [
        "critical cluster/macros: s1r1, s1r2",
        "critical cluster/tags: s1r2",
        "critical replication/different-paths: app.ev in shard 1",
        "critical replication/different-paths: app.more in shard 1",
        "warning replication/ghost-replica: replica s1r2 of app.ev",
        "warning replication/ghost-replica: replica s1r2 of app.more",
        "warning replication/lost-parts: app.ev on s1r1 and its replicas",
    ];
    let wanted = [&blind.each_ref().map(String::as_str)[..], &wanted].concat();
    // How bad this one is depends on how long it has lasted.
    let read_only: Vec<_> = ["info", "critical"]
        .iter()
        .flat_map(|how| ["ev", "more"].map(|t| format!("{how} replication/readonly-replica: app.{t} on s1r1")))
        .collect();
    let report = expect_beside(&lab.cx(), 300, "two servers that are one replica", &wanted, &read_only).await;
    let evidence = evidence(&report, "app.ev in shard 1");
    assert!(evidence.contains("s1r1 is s1r1 with 15 rows in 2 parts"), "{evidence}");
    assert!(evidence.contains("s1r2 is s1r1 with 15 rows in"), "{evidence}");
    let tags = report.problems.iter().flat_map(|p| &p.findings).find(|f| f.check == "cluster/tags").unwrap();
    assert!(tags.fix.as_ref().unwrap().starts_with("Leave the tags as they are"), "{tags:?}");

    let mut again = Vec::new();
    for table in ["app.ev", "app.more"] {
        let uuid = lab.sql("s1r1", "SELECT generateUUIDv4()").await;
        let create = |name| {
            format!("CREATE TABLE {name} UUID '{}' (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;", uuid.trim())
        };
        let new = format!("{table}_again");
        let sql = format!(
            "{} INSERT INTO {new} SELECT * FROM {table};
             INSERT INTO {new} SELECT * FROM remote('alt-s1r2', '{table}')
                 WHERE id GLOBAL NOT IN (SELECT id FROM {table});
             EXCHANGE TABLES {new} AND {table}",
            create(new.as_str())
        );
        lab.sql("s1r1", &sql).await;
        again.push(create(table));
    }
    lab.stop("s1r2", "clickhouse-server").await;
    lab.put("s1r2", MACROS, &macros("1", "s1r2")).await;
    lab.sh("s1r2", "find /var/lib/clickhouse -mindepth 1 -delete").await;
    lab.start_server("s1r2").await;
    let new = format!("CREATE DATABASE app; {} CREATE VIEW app.later AS SELECT 1", again.concat());
    lab.sql("s1r2", &new).await;
    lab.sql("s1r1", "DROP TABLE app.ev_again SYNC; DROP TABLE app.more_again SYNC").await;
    lab.expect(300, "two servers taken apart", &[]).await;
    for name in ["s1r1", "s1r2"] {
        let rows = lab.sql(name, "SYSTEM SYNC REPLICA app.ev; SELECT arraySort(groupArray(id)) FROM app.ev").await;
        assert_eq!(rows.trim(), "[0,1,2,3,4,5,6,7,8,9,100,101,102,103,104,200,201,202,203,204]", "{name}");
    }
}

const ZOOKEEPER: &str = "/etc/clickhouse-server/config.d/zookeeper.xml";
const USERS_IN_KEEPER: &str = "/etc/clickhouse-server/config.d/users-in-keeper.xml";

/// One server is newer than the rest, one has a wrong clock, and one another time zone.
#[cfg(target_arch = "aarch64")]
async fn upgrade_and_clocks() {
    let lab = Lab::start([OLD, NEW, OLD, OLD]).await;
    lab.fill().await;
    // The new version splits this grant in two.
    for sql in [
        "CREATE TABLE app.low ON CLUSTER main (id UInt64, l LowCardinality(String)) ENGINE = ReplicatedMergeTree ORDER BY id",
        "CREATE USER boss ON CLUSTER main; GRANT ON CLUSTER main ACCESS MANAGEMENT ON *.* TO boss",
        "CREATE VIEW app.odd ON CLUSTER main AS SELECT 1 AS a",
    ] {
        lab.sql("s1r1", sql).await;
    }
    lab.sql("s1r2", "CREATE OR REPLACE VIEW app.odd AS SELECT 2 AS a; GRANT SELECT ON app.low TO boss").await;
    // Made on each server by itself, this view has another column type on the new version.
    lab.on_all("CREATE VIEW app.types AS SELECT if(id > 1, 'many', 'few') AS c FROM app.low").await;
    let types = "SELECT create_table_query FROM system.tables WHERE database = 'app' AND name = 'types'";
    assert_ne!(lab.sql("s1r1", types).await, lab.sql("s1r2", types).await, "both versions print it the same");
    let versions = [
        "warning cluster/versions: ClickHouse",
        "warning cluster/versions: Keeper",
        "warning schema/drift: view app.odd",
        "warning access/drift: GRANT SELECT ON app.low TO boss",
        "info access/drift: GRANT ROLE ADMIN...",
        "info access/drift: GRANT CREATE TOKEN...",
    ];
    let unpinned = [&versions[..], &["warning cluster/compatibility-pin: s1r2"]].concat();
    lab.expect(300, "one new server without a pin", &unpinned).await;
    let during = [
        "info cluster/versions: ClickHouse",
        "info cluster/versions: Keeper",
        "warning cluster/compatibility-pin: s1r2",
        "warning schema/drift: view app.odd",
        "warning access/drift: GRANT SELECT ON app.low TO boss",
        "info access/drift: GRANT ROLE ADMIN...",
        "info access/drift: GRANT CREATE TOKEN...",
    ];
    lab.expect_during("upgrade", &lab.cx(), "the same while kh runs", &during).await;
    let pin = "<clickhouse><profiles><default><compatibility>26.3</compatibility></default></profiles></clickhouse>";
    lab.put("s1r2", "/etc/clickhouse-server/users.d/keephouse-compat.xml", pin).await;
    lab.sql("s1r2", "SYSTEM RELOAD CONFIG").await;
    let report = lab.expect_during("upgrade", &lab.cx(), "a pin that came too late", &during).await;
    assert!(show(&report).contains("compatibility per settings profile: default: 26.3"));
    lab.stop("s1r2", "clickhouse-server").await;
    lab.start_server("s1r2").await;
    lab.zk("rm '/keephouse/main/lock'").await;
    lab.expect(300, "one new server with a pin", &versions).await;

    let library =
        docker_ok(&["run", "--rm", "-i", "--entrypoint=bash", "rust:1-slim-trixie", "-c", BUILD_SKEW], SKEW).await;
    let install = format!("echo /skew.so > /etc/ld.so.preload; base64 -d > /skew.so <<'END'\n{library}\nEND");
    lab.sh("s2r1", &install).await;
    lab.stop("s2r1", "clickhouse-server").await;
    lab.background("s2r1", "SKEW_SECS=-5", SERVER).await;
    lab.server_is_up("s2r1").await;
    let slow = [&versions[..], &["warning cluster/clocks: s2r1"]].concat();
    lab.expect(300, "a clock that is 5 s slow", &slow).await;

    lab.stop("s2r1", "clickhouse-server").await;
    lab.background("s2r1", "SKEW_SECS=90", SERVER).await;
    lab.server_is_up("s2r1").await;
    lab.put(
        "s2r2",
        "/etc/clickhouse-server/config.d/zone.xml",
        "<clickhouse><timezone>Asia/Tokyo</timezone></clickhouse>",
    )
    .await;
    lab.stop("s2r2", "clickhouse-server").await;
    lab.start_server("s2r2").await;
    let wrong = [&versions[..], &["critical cluster/clocks: s2r1", "critical cluster/clocks: time zones"]].concat();
    lab.expect(300, "a clock that is 90 s fast and another time zone", &wrong).await;
}

#[cfg(target_arch = "aarch64")]
const BUILD_SKEW: &str = "gcc -O1 -fno-stack-protector -shared -fPIC -x c -o /skew.so - && base64 /skew.so";

/// Shifts the clock of a process. The kernel cannot do that for a container, and ClickHouse reads the time
/// without the C library, so this replaces the functions that the kernel maps into the process. It writes them the way a
/// debugger does, because newer kernels do not let a process make that memory writable.
#[cfg(target_arch = "aarch64")]
const SKEW: &str = r#"
#define _GNU_SOURCE
#include <elf.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/auxv.h>
#include <time.h>
#include <unistd.h>
static long shift;
static long ask_kernel(long clock, struct timespec *to) {
  register long x8 asm("x8") = 113; register long x0 asm("x0") = clock; register struct timespec *x1 asm("x1") = to;
  asm volatile("svc 0" : "+r"(x0) : "r"(x8), "r"(x1) : "memory", "cc");
  return x0;
}
static int shifted_clock(long clock, struct timespec *to) {
  long result = ask_kernel(clock, to);
  if (!result && (clock == CLOCK_REALTIME || clock == CLOCK_REALTIME_COARSE)) to->tv_sec += shift;
  return result;
}
static int shifted_day(long *to, void *zone) {
  struct timespec now;
  shifted_clock(CLOCK_REALTIME, &now);
  if (to) { to[0] = now.tv_sec; to[1] = now.tv_nsec / 1000; }
  return 0;
}
static void redirect(int memory, char *at, void *to) {
  struct { uint32_t jump[2]; void *to; } code = {{0x58000050, 0xd61f0200}, to}; /* ldr x16, 8; br x16 */
  if (pwrite(memory, &code, sizeof code, (off_t)at) != sizeof code) abort();
  __builtin___clear_cache(at, at + sizeof code);
}
__attribute__((constructor)) static void start(void) {
  const char *secs = getenv("SKEW_SECS");
  char *image = (char *)getauxval(AT_SYSINFO_EHDR);
  if (!secs || !image) return;
  int minus = *secs == '-';
  for (secs += minus; *secs; secs++) shift = shift * 10 + (*secs - '0');
  if (minus) shift = -shift;
  Elf64_Ehdr *head = (void *)image;
  Elf64_Phdr *part = (void *)(image + head->e_phoff);
  Elf64_Dyn *entry = 0;
  for (int i = 0; i < head->e_phnum; i++) {
    if (part[i].p_type == PT_DYNAMIC) entry = (void *)(image + part[i].p_vaddr);
  }
  Elf64_Sym *symbols = 0; char *names = 0;
  for (; entry->d_tag; entry++) {
    if (entry->d_tag == DT_SYMTAB) symbols = (void *)(image + entry->d_un.d_ptr);
    if (entry->d_tag == DT_STRTAB) names = image + entry->d_un.d_ptr;
  }
  int memory = open("/proc/self/mem", O_RDWR | O_CLOEXEC);
  for (Elf64_Sym *s = symbols; (char *)s < names; s++) {
    if (!strcmp(names + s->st_name, "__kernel_clock_gettime")) redirect(memory, image + s->st_value, shifted_clock);
    if (!strcmp(names + s->st_name, "__kernel_gettimeofday")) redirect(memory, image + s->st_value, shifted_day);
  }
  close(memory);
}
"#;

#[tokio::test]
#[ignore = "needs Docker"]
async fn no_alarm_on_a_working_cluster_26_3() {
    quiet(OLD).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn no_alarm_on_a_working_cluster_26_12() {
    quiet(NEW).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn mistakes_show_at_once_26_3() {
    quick_faults(OLD).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn mistakes_show_at_once_26_12() {
    quick_faults(NEW).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn no_alarm_on_a_working_cluster_26_8() {
    quiet(LTS).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn mistakes_show_at_once_26_8() {
    quick_faults(LTS).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn faults_that_last_26_8() {
    slow_faults(LTS).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_trouble_26_8() {
    keeper_faults(LTS).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn servers_mistaken_for_others_26_3() {
    mistaken_identity(OLD).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn servers_mistaken_for_others_26_8() {
    mistaken_identity(LTS).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn servers_mistaken_for_others_26_12() {
    mistaken_identity(NEW).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn faults_that_last_26_3() {
    slow_faults(OLD).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn faults_that_last_26_12() {
    slow_faults(NEW).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_trouble_26_3() {
    keeper_faults(OLD).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_trouble_26_12() {
    keeper_faults(NEW).await;
}

/// It changes the clock by patching machine code, which is written for ARM only.
#[cfg(target_arch = "aarch64")]
#[tokio::test]
#[ignore = "needs Docker"]
async fn one_server_ahead_in_version_or_time() {
    upgrade_and_clocks().await;
}
