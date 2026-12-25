//! Restarts and upgrades of real clusters: systemd, apt, ClickHouse and Keeper in containers, with
//! clients that write and read all the time.
//!
//! Beside the four nodes runs a helper container. It is the package repository, holds the clients and
//! the load balancer, and tries configurations, because the containers of the nodes may not make a
//! network namespace.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;
#[path = "roll/machines.rs"]
mod machines;

use std::collections::{BTreeMap, BTreeSet};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Docker, Idle, MIDDLE, NEWEST, OLDEST, on_versions};
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::plan::{OpCx, Plan};
use keephouse_core::{ClusterName, Error, Node, NodeId, Refusal, Result, Topology};
use keephouse_ops::begin::{OperationId, begin};
use keephouse_ops::observe::Service;
use keephouse_ops::roll::*;
use machines::Machines;
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

const SERVERS: [&str; 4] = ["s1r1", "s1r2", "s2r1", "s2r2"];
const KEEPERS: [&str; 3] = ["s1r1", "s1r2", "s2r1"];
const PIN: &str = "/etc/clickhouse-server/users.d/zz-keephouse-compat.xml";
/// A patch of 26.3 from before the last settings of the pin and SYSTEM PAUSE VIEW.
const EARLY: &str = "26.3.9.8";
const KEEPER_PIN: &str = "/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-compat.xml";

/// The version that a tag of the image stands for.
fn number(tag: &str) -> &str {
    tag.trim_end_matches("-ubuntu")
}

async fn docker(args: &[&str]) -> (bool, String) {
    let done = Command::new("docker").args(args).stdin(Stdio::null()).kill_on_drop(true).output().await.unwrap();
    let text = String::from_utf8_lossy(&done.stdout).into_owned() + &String::from_utf8_lossy(&done.stderr);
    (done.status.success(), text.trim().to_owned())
}

fn prefix() -> String {
    std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "c-ops".into())
}

/// Start the helper container in a network, and give its name. It goes away with everything that has the
/// label.
async fn start_helper(network: &str) -> String {
    let image = format!("{}-helper", prefix());
    let versions = format!("VERSIONS={EARLY} {} {} {}", number(OLDEST), number(MIDDLE), number(NEWEST));
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/roll");
    let (built, told) = docker(&["build", "-q", "--build-arg", &versions, "-t", &image, folder]).await;
    assert!(built, "{told}");

    let helper = format!("{network}-helper");
    let label = format!("keephouse.test={network}");
    let mut run = vec!["run", "-d", "--name", &helper, "--label", &label, "--network", network];
    run.extend(["--network-alias", "repo", "--memory", "1500m", "--memory-swap", "1500m", "--cpus", "2"]);
    run.extend(["--cap-add", "SYS_ADMIN", "--cap-add", "NET_ADMIN", "--security-opt", "seccomp=unconfined", &image]);
    let (started, told) = docker(&run).await;
    assert!(started, "{told}");
    helper
}

#[derive(Clone)]
struct Bench {
    cluster: Docker,
    /// Name of the helper container. It has the label of the cluster, so it goes away with it.
    helper: String,
    warnings: Arc<Mutex<Vec<String>>>,
}

impl Bench {
    async fn start(what: &str, version: &str) -> Self {
        let cluster = Docker::start(what, version, 2, 2).await;
        let helper = start_helper(&format!("{}-{what}", prefix())).await;
        let bench = Self { cluster, helper, warnings: Arc::default() };
        for node in SERVERS {
            let setup = "echo 'deb [trusted=yes] http://repo/ ./' >/etc/apt/sources.list.d/clickhouse.list
                         : >/etc/apt/sources.list
                         apt-mark hold clickhouse-server clickhouse-client clickhouse-common-static
                         apt-get -q update && apt-get install -y -q clickhouse-backup
                         systemctl restart clickhouse-server";
            // As `kh` sets servers up, apart from the memory.
            let config = "<clickhouse>
                <max_server_memory_usage>1250000000</max_server_memory_usage>
                <shutdown_wait_unfinished_queries>1</shutdown_wait_unfinished_queries>
                <shutdown_wait_unfinished>120</shutdown_wait_unfinished>
            </clickhouse>";
            let path = "/etc/clickhouse-server/config.d/bench.xml";
            let owner = "clickhouse:clickhouse";
            bench.put_file(&bench.cluster.node(node).await, path, config.as_bytes(), 0o644, owner).await.unwrap();
            bench.cluster.shell(node, setup).await;
        }
        for node in SERVERS {
            bench.cluster.eventually(node, "SELECT count() FROM clusterAllReplicas(sim, system.one)", "4").await;
        }
        for statement in [
            "CREATE DATABASE app ON CLUSTER sim",
            "CREATE TABLE app.events ON CLUSTER sim (id String, kind String)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/events', '{replica}') ORDER BY id",
            "CREATE TABLE app.all ON CLUSTER sim AS app.events ENGINE = Distributed(sim, app, events, cityHash64(id))",
            "CREATE TABLE app.buffered ON CLUSTER sim AS app.events
                ENGINE = Buffer(app, events, 1, 60, 60, 1000000, 1000000, 1000000000, 1000000000)",
        ] {
            bench.cluster.sql("s1r1", statement).await;
        }
        bench
    }

    async fn help(&self, script: &str) -> String {
        let (done, told) = docker(&["exec", &self.helper, "bash", "-c", script]).await;
        assert!(done, "`{script}`: {told}");
        told
    }

    async fn start_clients(&self) {
        self.help("mkdir -p /run/lb; touch /run/clients /run/acked /run/failed /run/standstills").await;
        for node in SERVERS {
            self.help(&format!("echo yes >/run/lb/{node}")).await;
            let client = ["exec", "-d", &self.helper, "/client.sh", node];
            assert!(docker(&client).await.0);
        }
    }

    /// Stop the clients, and compare what the servers said with what they have. Gives how many rows
    /// were accepted and how many of those no server has.
    async fn count_losses(&self) -> (usize, usize) {
        self.help(
            "mv /run/clients /run/no-clients; while pgrep -f '^/bin/bash /client.sh' >/dev/null; do sleep 0.2; done",
        )
        .await;
        for node in SERVERS {
            for statement in
                ["SYSTEM FLUSH ASYNC INSERT QUEUE", "OPTIMIZE TABLE app.buffered", "SYSTEM FLUSH DISTRIBUTED app.all"]
            {
                self.cluster.sql(node, statement).await;
            }
        }
        let mut found = BTreeMap::new();
        for node in SERVERS {
            self.cluster.sql(node, "SYSTEM SYNC REPLICA app.events").await;
            let ids = self.cluster.sql(node, "SELECT id FROM app.events").await;
            found.insert(node, ids.lines().map(ToOwned::to_owned).collect::<BTreeSet<_>>());
        }
        assert!(found["s1r1"] == found["s1r2"] && found["s2r1"] == found["s2r2"], "replicas differ");
        let acked = self.help("cat /run/acked").await;
        let acked: Vec<_> = acked.lines().collect();
        let lost: Vec<_> =
            acked.iter().filter(|id| !found["s1r1"].contains(**id) && !found["s2r1"].contains(**id)).collect();
        eprintln!("{} rows accepted, {} lost: {:?}", acked.len(), lost.len(), lost.iter().take(10).collect::<Vec<_>>());
        (acked.len(), lost.len())
    }

    async fn nothing_was_lost(&self) {
        let failed = self.help("cat /run/failed").await;
        let (accepted, lost) = self.count_losses().await;
        assert_eq!(lost, 0);
        assert!(accepted > 1000, "only {accepted} rows");
        // ClickHouse turns away a read that another server sends right after the signal, also when it waits for its
        // queries. The plan says so. That is rare, and these tests stop servers up to twenty times. No insert may fail,
        // and nothing for another reason.
        let is_turned_away =
            |note: &&str| note.contains(" to `SELECT ") && note.contains("Server shutdown is called. (ABORTED)");
        let (turned_away, errors): (Vec<_>, Vec<_>) = notes(&failed).into_iter().partition(is_turned_away);
        eprintln!("{} reads were turned away: {turned_away:?}", turned_away.len());
        let standstills = self.help("cat /run/standstills").await;
        eprintln!("the network stood still for clients {} times: {standstills}", standstills.lines().count());
        assert!(errors.is_empty() && turned_away.len() <= 2, "clients saw errors: {failed}");
    }

    fn cx(&self, started: Option<mpsc::UnboundedSender<String>>) -> OpCx {
        OpCx {
            cloud: Arc::new(self.clone()),
            exec: Arc::new(self.clone()),
            events: Arc::new(Watcher { warnings: self.warnings.clone(), ..Watcher::new(started) }),
            ..self.cluster.op_cx()
        }
    }

    async fn kh<P>(&self, kind: &str, subject: &str, kills: &[(&str, u64)], plan: P) -> Result<Vec<String>>
    where
        P: AsyncFn(&OpCx, &OperationId) -> Result<Plan>,
    {
        kh(|started| self.cx(started), kind, subject, kills, plan).await
    }

    async fn restart(&self, service: Service, kills: &[(&str, u64)]) -> Result<Vec<String>> {
        let request = Restart { service, node: None, accept_outage: false };
        self.kh(RESTART, &request.subject(), kills, async |cx, op| restart(cx, op, &request).await).await
    }

    async fn upgrade(&self, service: Service, wanted: &str, kills: &[(&str, u64)]) -> Result<Vec<String>> {
        let version = resolve(&self.cx(None), service, wanted).await?;
        let request = Upgrade { service, version, downgrade: false, accept_outage: false };
        self.kh(UPGRADE, &request.subject(), kills, async |cx, op| upgrade(cx, op, &request).await).await
    }

    async fn finish(&self, kills: &[(&str, u64)]) -> Result<Vec<String>> {
        let plan = async |cx: &OpCx, op: &OperationId| finish_upgrade(cx, op, false).await;
        self.kh(FINISH_UPGRADE, FINISH_UPGRADE_SUBJECT, kills, plan).await
    }

    /// The same process as before has the same answer.
    async fn process(&self, node: &str, unit: &str) -> String {
        self.cluster.shell(node, &format!("systemctl show -p ActiveEnterTimestampMonotonic --value {unit}")).await
    }

    async fn processes(&self, nodes: &[&str], unit: &str) -> Vec<String> {
        let mut found = Vec::new();
        for node in nodes {
            found.push(self.process(node, unit).await);
        }
        found
    }

    /// Everything serves, with nothing left of any operation.
    async fn is_whole(&self, version: &str, keeper: &str) {
        for node in SERVERS {
            assert_eq!(self.cluster.sql(node, "SELECT version()").await, number(version), "{node}");
            let machine = self.cluster.node(node).await;
            assert_eq!(machine.operation, None, "{node}");
            assert!(self.cluster.op_cx().cloud.traffic(&machine.id).await.unwrap().serves(), "{node}");
            let held = self.cluster.shell(node, "apt-mark showhold | sort | xargs").await;
            assert_eq!(held, "clickhouse-client clickhouse-common-static clickhouse-server", "{node}");
        }
        for node in KEEPERS {
            let status = self.cluster.op_cx().keeper.status(&self.cluster.node(node).await).await.unwrap();
            assert_eq!(status.version, number(keeper), "{node}");
        }
    }

    async fn has(&self, node: &str, path: &str) -> bool {
        self.cluster.shell(node, &format!("[ -e {path} ] && echo yes")).await == "yes"
    }
}

/// Do what `kh` does once, and kill it that many milliseconds after the start of each step in `left`,
/// which is then taken out. `None` is a run that was killed.
async fn once<P>(
    cx: OpCx,
    mut starts: Starts,
    kind: &str,
    subject: &str,
    left: &mut Kills<'_>,
    plan: &P,
) -> Option<Ended>
where
    P: AsyncFn(&OpCx, &OperationId) -> Result<Plan>,
{
    let work = async {
        let begun = begin(cx, kind, subject, "test", &Idle).await?;
        let plan = match plan(&begun.cx, &begun.operation).await {
            Ok(plan) => plan,
            Err(error) => {
                begun.release().await;
                return Err(error);
            }
        };
        eprintln!("{:#?}", plan.steps.iter().map(|step| step.id()).collect::<Vec<_>>());
        begun.execute(&plan).await?;
        Ok(plan.will_not)
    };
    let crash = async {
        while let Some(step) = starts.recv().await {
            if let Some(after) = left.remove(step.as_str()) {
                sleep(Duration::from_millis(after)).await;
                return step;
            }
        }
        std::future::pending().await
    };
    tokio::select! {
        step = crash => {
            eprintln!("---- killed in {step} ----");
            None
        }
        ended = work => Some(ended),
    }
}

type Starts = mpsc::UnboundedReceiver<String>;
type Kills<'a> = BTreeMap<&'a str, u64>;
type Ended = Result<Vec<String>>;

/// Run `kh` again after each kill until it ends by itself. The machine under the containers can stall for
/// longer than `kh` waits for an answer. Whoever runs `kh` then runs it again, and so does this.
async fn kh<P>(
    cx: impl Fn(Option<mpsc::UnboundedSender<String>>) -> OpCx,
    kind: &str,
    subject: &str,
    kills: &[(&str, u64)],
    plan: P,
) -> Ended
where
    P: AsyncFn(&OpCx, &OperationId) -> Result<Plan>,
{
    let mut left: Kills = kills.iter().copied().collect();
    let mut stalls = 0;
    loop {
        let (started, starts) = mpsc::unbounded_channel();
        let Some(ended) = once(cx(Some(started)), starts, kind, subject, &mut left, &plan).await else { continue };
        if let Err(error) = &ended {
            eprintln!("---- {error} ----");
            if error.to_string().contains("no answer within") && stalls < 3 {
                stalls += 1;
                eprintln!("---- stall {stalls}, once more ----");
                sleep(Duration::from_secs(30)).await;
                continue;
            }
        }
        assert!(left.is_empty() || ended.is_err(), "it was not killed in {left:?}");
        return ended;
    }
}

struct Watcher {
    began: Instant,
    started: Option<mpsc::UnboundedSender<String>>,
    warnings: Arc<Mutex<Vec<String>>>,
}

impl Watcher {
    fn new(started: Option<mpsc::UnboundedSender<String>>) -> Self {
        Self { began: Instant::now(), started, warnings: Arc::default() }
    }
}

impl EventSink for Watcher {
    fn emit(&self, event: Event) {
        eprintln!("{:>6.1}s {event:?}", self.began.elapsed().as_secs_f32());
        match (&self.started, event) {
            (Some(started), Event::StepStarted { step, .. }) => drop(started.send(step)),
            (_, Event::Warning { message }) => self.warnings.lock().unwrap().push(message),
            _ => {}
        }
    }
}

/// Everything goes to the node, except for the trial of a configuration.
/// What the clients have noted about errors. Each note begins with the time, and may have several lines.
fn notes(failed: &str) -> Vec<&str> {
    let begins = |at: &usize| {
        let line = &failed.as_bytes()[*at..];
        *at == 0 || line.len() > 8 && line[2] == b':' && line[5] == b':' && line[8] == b' '
    };
    let lines = std::iter::once(0).chain(failed.match_indices('\n').map(|(at, _)| at + 1));
    let mut cuts: Vec<usize> = lines.filter(|at| *at < failed.len()).filter(begins).collect();
    cuts.push(failed.len());
    cuts.windows(2).map(|cut| &failed[cut[0]..cut[1]]).collect()
}

#[test]
fn the_notes_of_the_clients_are_told_apart() {
    let read = "08:12:09 s2r1 to `SELECT count() FROM app.all`: curl: (22) error: 500\nCode: 236. DB::Exception\n";
    let insert = "08:12:10 s2r1 to `INSERT INTO app.all`: curl: (22)\n\nCode: 236";
    assert_eq!(notes(&format!("{read}{insert}")), [read, insert]);
    assert_eq!(notes("no time\n"), ["no time\n"]);
    assert!(notes("").is_empty());
}

#[async_trait]
impl NodeExec for Bench {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        if script.label != "start ClickHouse on a copy of the configuration" {
            return NodeExec::run(&self.cluster, node, script).await;
        }
        // With the records of the package manager, which know who has edited a file.
        let copy = format!(
            "docker exec {} tar -C / -cf - etc/clickhouse-server var/lib/dpkg/status | \
             docker exec -i {} tar -C / --recursive-unlink -xf -",
            node.id, self.helper
        );
        assert!(Command::new("bash").args(["-c", &copy]).status().await.unwrap().success());
        let trial = Command::new("docker").args(["exec", &self.helper, "bash", "-c", &script.body]).output();
        let done = timeout(script.timeout, trial).await.unwrap().unwrap();
        let text = |bytes| String::from_utf8_lossy(bytes).into_owned();
        let output = Output {
            status: done.status.code().unwrap(),
            stdout: text(&done.stdout),
            stderr: text(&done.stderr),
            truncated: false,
        };
        eprintln!("trial for {}: {} {}", node.name, output.stdout.trim(), output.stderr.trim());
        // The brackets keep each command from finding its own line.
        let left = "pgrep -af '[k]eephouse/trial'; ls -d /var/cache/keephouse/[t]rial.* 2>/dev/null; true";
        let left = Command::new("docker").args(["exec", &self.helper, "bash", "-c", left]).output().await.unwrap();
        assert_eq!(text(&left.stdout), "", "the trial has left something behind");
        Ok(output)
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        self.cluster.put_file(node, path, contents, mode, owner).await
    }
}

/// The provider of the cluster, with a load balancer that the clients obey. A restart and an upgrade
/// need no more of it than this.
#[async_trait]
impl Cloud for Bench {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        self.cluster.topology(cluster).await
    }

    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        self.cluster.set_tags(id, tags).await
    }

    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        self.cluster.traffic(id).await
    }

    /// Answers when no query of a client runs any more.
    async fn detach_traffic(&self, id: &NodeId, patience: Duration) -> Result<()> {
        let name = self.name(id).await;
        self.help(&format!("mkdir -p /run/lb; flock -x /run/lb/{name} -c 'echo no >/run/lb/{name}'")).await;
        self.cluster.detach_traffic(id, patience).await
    }

    async fn attach_traffic(&self, id: &NodeId, patience: Duration) -> Result<()> {
        let name = self.name(id).await;
        let (healthy, told) =
            docker(&["exec", &self.helper, "curl", "-sS", "-f", &format!("http://{name}:8123/ping")]).await;
        if !healthy {
            return Err(Error::Cloud { operation: "attach".into(), message: told, retryable: true });
        }
        self.help(&format!("mkdir -p /run/lb; echo yes >/run/lb/{name}")).await;
        self.cluster.attach_traffic(id, patience).await
    }

    async fn mirror_blockers(&self, _: &NodeId) -> Result<Vec<Refusal>> {
        unreachable!()
    }
    async fn launch(&self, _: &LaunchRequest) -> Result<Node> {
        unreachable!()
    }
    async fn wait_ready(&self, _: &NodeId, _: Duration) -> Result<Node> {
        unreachable!()
    }
    async fn point_name(&self, _: &str, _: &NodeId) -> Result<NameUpdate> {
        unreachable!()
    }
    async fn stop(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn detach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn attach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn terminate(&self, _: RemovalPermit) -> Result<()> {
        unreachable!()
    }
}

impl Bench {
    async fn name(&self, id: &NodeId) -> String {
        self.cluster.nodes().await.into_iter().find(|node| node.id == *id).unwrap().name
    }
}

fn rules(result: Result<Vec<String>>) -> BTreeSet<String> {
    match result {
        Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) => {
            eprintln!("refused: {refusals:#?}");
            refusals.into_iter().map(|r| r.rule).collect()
        }
        other => panic!("it should have been refused, and gave {other:?}"),
    }
}

on_versions! {
    [OLDEST MIDDLE NEWEST]
    restarts
}

/// A cluster loses rows when a server is killed, and the clients have to show it. Otherwise the tests
/// below prove nothing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn the_clients_notice_when_rows_get_lost() {
    let bench = Bench::start("lose", MIDDLE).await;
    bench.start_clients().await;
    sleep(Duration::from_secs(10)).await;
    bench.cluster.shell("s1r1", "systemctl kill -s KILL clickhouse-server").await;
    bench.cluster.eventually("s1r1", "SELECT sum(is_readonly) FROM system.replicas", "0").await;
    let (accepted, lost) = bench.count_losses().await;
    assert!(lost > 0 && lost < accepted, "{lost} of {accepted}");
    assert_ne!(bench.help("cat /run/failed").await, "");
}

async fn restarts(version: &str) {
    let bench = Bench::start("again", version).await;
    bench.start_clients().await;
    let keepers = bench.processes(&KEEPERS, "clickhouse-keeper").await;
    let servers = bench.processes(&SERVERS, "clickhouse-server").await;
    // A client that is in the middle of something.
    let query = "SELECT sum(sleepEachRow(1)) FROM numbers(25) SETTINGS max_block_size = 1, \
                 function_sleep_max_microseconds_per_block = 0";
    let client = {
        let (cluster, script) = (bench.cluster.clone(), format!("clickhouse-client -q '{query}' && echo finished"));
        tokio::spawn(async move { cluster.shell("s1r1", &script).await })
    };
    let runs = "SELECT count() FROM system.processes WHERE query LIKE '%sleepEachRow(1)%' AND query NOT LIKE '%LIKE%'";
    bench.cluster.eventually("s1r1", runs, "1").await;
    // A second signal ends the server at once: queries are dropped, and it never gets to its last words.
    let signals = "for line in 'Received termination signal (Terminated)' 'Stop SignalListener thread'; do
        zcat -f /var/log/clickhouse-server/clickhouse-server.log* | grep -cF \"$line\"; done";
    let counts = async || {
        let told = bench.cluster.shell("s1r1", signals).await;
        told.lines().map(|line| line.parse::<u32>().unwrap()).collect::<Vec<_>>()
    };
    let before = counts().await;
    let kills = [
        ("close-listeners:s1r1", 700),
        ("stop-clickhouse-server:s1r1", 300),
        ("start-clickhouse-server:s1r2", 500),
        ("join-traffic:s2r1", 10),
    ];
    bench.restart(Service::Server, &kills).await.unwrap();
    bench.is_whole(version, version).await;
    assert!(client.await.unwrap().ends_with("finished"), "the drain cut a query off");
    assert_eq!(counts().await, before.iter().map(|n| n + 1).collect::<Vec<_>>(), "not one signal and one end");
    let after = bench.processes(&SERVERS, "clickhouse-server").await;
    assert!(servers.iter().zip(&after).all(|(before, after)| before != after), "{servers:?} {after:?}");
    assert_eq!(bench.processes(&KEEPERS, "clickhouse-keeper").await, keepers, "Keeper was restarted too");

    bench.restart(Service::Keeper, &[("stop-clickhouse-keeper:s1r2", 100)]).await.unwrap();
    bench.is_whole(version, version).await;
    assert_eq!(bench.processes(&SERVERS, "clickhouse-server").await, after, "a server was restarted too");
    let renewed = bench.processes(&KEEPERS, "clickhouse-keeper").await;
    assert!(keepers.iter().zip(&renewed).all(|(before, after)| before != after), "{keepers:?} {renewed:?}");
    bench.nothing_was_lost().await;
}

/// From one LTS line to the next with clients all the time: servers, Keeper, and then the second half.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_upgrade_from_26_3_to_26_8_loses_nothing() {
    let bench = Bench::start("lts", OLDEST).await;
    bench.start_clients().await;
    let keepers = bench.processes(&KEEPERS, "clickhouse-keeper").await;

    assert!(rules(bench.upgrade(Service::Server, "26.12", &[]).await).contains("version-gap"));
    assert!(rules(bench.upgrade(Service::Keeper, "26.8.74.6", &[]).await).contains("servers-first"));
    assert!(!bench.has("s1r1", PIN).await, "a refused upgrade changes nothing");

    let kills = [
        ("place-compatibility-pin:s1r2", 50),
        ("download-packages:s2r1", 1500),
        ("install-packages:s1r1", 1200),
        ("start-clickhouse-server:s1r2", 700),
        ("hold-packages:s2r1", 300),
    ];
    let will_not = bench.upgrade(Service::Server, "26.8", &kills).await.unwrap().join("\n");
    assert!(will_not.contains("--keeper") && will_not.contains("--finish"), "{will_not}");
    bench.is_whole(MIDDLE, OLDEST).await;
    assert_eq!(bench.processes(&KEEPERS, "clickhouse-keeper").await, keepers, "Keeper was restarted too");
    for node in SERVERS {
        assert!(bench.has(node, PIN).await, "{node}");
        let kept =
            bench.cluster.shell(node, "grep -c '<listen_host>0.0.0.0' /etc/clickhouse-server/config.d/server.xml");
        assert_eq!(kept.await, "1", "{node}");
    }
    for node in KEEPERS {
        assert!(bench.has(node, KEEPER_PIN).await, "{node}");
    }

    let servers = bench.processes(&SERVERS, "clickhouse-server").await;
    let will_not = bench.upgrade(Service::Server, "26.8", &[]).await.unwrap().join("\n");
    assert!(SERVERS.iter().all(|node| will_not.contains(&format!("Touch {node}."))), "{will_not}");
    assert_eq!(bench.processes(&SERVERS, "clickhouse-server").await, servers);

    // Keeper still runs the old version, and the pin for it has to stay.
    let kills = [("stop-clickhouse-keeper:s1r1", 200), ("start-clickhouse-keeper:s2r1", 400)];
    bench.upgrade(Service::Keeper, "26.8", &kills).await.unwrap();
    bench.is_whole(MIDDLE, MIDDLE).await;
    for node in KEEPERS {
        let format =
            "exec 3<>/dev/tcp/127.0.0.1/9181; echo -n conf >&3; timeout 5 cat <&3 | grep write_snapshot_version";
        assert_eq!(bench.cluster.shell(node, format).await, "write_snapshot_version=6", "{node}");
    }

    let kills = [("remove-compatibility-pin:s1r2", 50), ("stop-clickhouse-server:s2r2", 400)];
    bench.finish(&kills).await.unwrap();
    bench.is_whole(MIDDLE, MIDDLE).await;
    for node in SERVERS {
        assert!(!bench.has(node, PIN).await && !bench.has(node, KEEPER_PIN).await, "{node}");
        assert_eq!(bench.cluster.sql(node, "SELECT value FROM system.settings WHERE name = 'compatibility'").await, "");
    }
    bench.nothing_was_lost().await;
}

/// Every refresh of this view adds as many rows, one per second. `run` tells them apart.
const SLOW_VIEW: &str = "CREATE MATERIALIZED VIEW app.slow REFRESH EVERY 1 YEAR APPEND (n UInt64, run String)
    ENGINE = MergeTree ORDER BY n AS SELECT number + sleepEachRow(1) AS n, (SELECT toString(generateUUIDv4())) AS run
    FROM numbers(90) SETTINGS max_block_size = 1, max_threads = 1";

impl Bench {
    /// Restart s1r2 while its view refreshes, and see that the refresh gets to its end.
    async fn restart_during_a_refresh(&self) {
        self.cluster.sql("s1r2", "SYSTEM REFRESH VIEW app.slow").await;
        self.cluster
            .eventually("s1r2", "SELECT count() FROM system.view_refreshes WHERE status = 'Running'", "1")
            .await;
        let request = Restart { service: Service::Server, node: Some("s1r2".into()), accept_outage: true };
        let before = self.process("s1r2", "clickhouse-server").await;
        let plan = async |cx: &OpCx, op: &OperationId| restart(cx, op, &request).await;
        let will_not = self.kh(RESTART, &request.subject(), &[], plan).await.unwrap().join("\n");
        assert!(will_not.contains("once more: app.slow"), "{will_not}");
        assert_ne!(self.process("s1r2", "clickhouse-server").await, before);
        // The start makes a new one, which is not complete yet.
        self.cluster.sql("s1r2", "SYSTEM STOP VIEW app.slow").await;
        let runs = "SELECT count() FROM (SELECT run, count() AS rows FROM app.slow GROUP BY run HAVING rows = 90)";
        assert_ne!(self.cluster.sql("s1r2", runs).await, "0", "the refresh was cut off");
        self.cluster.sql("s1r2", "TRUNCATE TABLE app.slow").await;
        self.cluster.sql("s1r2", "SYSTEM START VIEW app.slow").await;
    }
}

/// The pin is on every server before the first one is upgraded, and an old one can start again at any
/// time: its machine reboots, or it runs out of memory.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_old_server_that_starts_again_in_the_middle_of_an_upgrade_comes_back() {
    let bench = Bench::start("early", EARLY).await;
    let cluster = &bench.cluster;
    cluster.sql("s1r1", "INSERT INTO app.events SELECT toString(number), 'plain' FROM numbers(1000)").await;
    cluster.sql("s1r2", SLOW_VIEW).await;
    bench.restart_during_a_refresh().await;
    cluster.sql("s1r2", "SYSTEM STOP VIEW app.slow").await;

    let to = |version: &str, downgrade| Upgrade {
        service: Service::Server,
        version: version.parse().unwrap(),
        downgrade,
        accept_outage: true,
    };
    // Killed when every pin is there and the first server is on its way out.
    let request = to(number(MIDDLE), false);
    let (started, starts) = mpsc::unbounded_channel();
    let mut kill = BTreeMap::from([("close-listeners:s1r1", 10)]);
    let plan = async |cx: &OpCx, op: &OperationId| upgrade(cx, op, &request).await;
    let ended = once(bench.cx(Some(started)), starts, UPGRADE, &request.subject(), &mut kill, &plan).await;
    assert!(ended.is_none(), "{ended:?}");
    for node in SERVERS {
        assert!(bench.has(node, PIN).await, "{node}");
        assert_eq!(cluster.sql(node, "SELECT version()").await, EARLY);
    }
    cluster.shell("s2r2", "systemctl restart clickhouse-server").await;
    cluster.eventually("s2r2", "SELECT sum(is_readonly) FROM system.replicas", "0").await;
    let compatibility = "SELECT value FROM system.settings WHERE name = 'compatibility'";
    assert_eq!(cluster.sql("s2r2", compatibility).await, "26.3");

    bench.kh(UPGRADE, &request.subject(), &[("install-packages:s1r2", 900)], plan).await.unwrap();
    bench.is_whole(MIDDLE, EARLY).await;
    // The new version would lift this limit, and the pin keeps it.
    let limit = "SELECT value FROM system.settings WHERE name = 'http_max_request_header_size'";
    for node in SERVERS {
        assert_eq!(cluster.sql(node, limit).await, "10485760", "{node}");
    }
    cluster.sql("s1r2", "SYSTEM STOP VIEW app.slow").await;
    cluster.sql("s1r2", "TRUNCATE TABLE app.slow").await;
    cluster.sql("s1r2", "SYSTEM START VIEW app.slow").await;
    bench.restart_during_a_refresh().await;
    cluster.sql("s1r2", "SYSTEM STOP VIEW app.slow").await;

    let request = to(EARLY, true);
    let plan = async |cx: &OpCx, op: &OperationId| upgrade(cx, op, &request).await;
    bench.kh(UPGRADE, &request.subject(), &[("install-packages:s1r1", 900)], plan).await.unwrap();
    bench.is_whole(EARLY, EARLY).await;
    for node in SERVERS {
        cluster.shell(node, "systemctl restart clickhouse-server").await;
        cluster.eventually(node, "SELECT count() FROM app.events", if node < "s2" { "1000" } else { "0" }).await;
    }
}

/// To the next version and back again, as long as the pin is there.
#[tokio::test]
#[ignore = "needs Docker"]
async fn an_upgrade_from_26_8_can_go_back_until_it_is_finished() {
    let bench = Bench::start("back", MIDDLE).await;
    bench.start_clients().await;
    bench.upgrade(Service::Server, "26.12", &[("install-packages:s2r2", 2500)]).await.unwrap();
    bench.is_whole(NEWEST, MIDDLE).await;
    // Merges on the new version write parts that the old one has to read again.
    bench.cluster.sql("s1r1", "OPTIMIZE TABLE app.events FINAL").await;
    bench
        .cluster
        .sql("s2r1", "ALTER TABLE app.events UPDATE kind = 'changed' WHERE kind = 'plain' SETTINGS mutations_sync = 2")
        .await;

    assert!(rules(bench.upgrade(Service::Server, number(MIDDLE), &[]).await).contains("downgrade"));
    let request = Upgrade {
        service: Service::Server,
        version: number(MIDDLE).parse().unwrap(),
        downgrade: true,
        accept_outage: false,
    };
    let back = async |kills: &[(&str, u64)]| {
        bench.kh(UPGRADE, &request.subject(), kills, async |cx, op| upgrade(cx, op, &request).await).await
    };
    back(&[("install-packages:s1r2", 1500), ("start-clickhouse-server:s2r1", 500)]).await.unwrap();
    bench.is_whole(MIDDLE, MIDDLE).await;
    assert_eq!(bench.cluster.sql("s2r2", "SELECT count() > 0 FROM app.events WHERE kind = 'changed'").await, "1");

    // Every server is old again, so the pin can go, and a new upgrade can start.
    bench.finish(&[]).await.unwrap();
    bench.is_whole(MIDDLE, MIDDLE).await;
    assert!(!bench.has("s1r1", PIN).await);
    bench.upgrade(Service::Server, "26.12", &[]).await.unwrap();
    bench.upgrade(Service::Keeper, "26.12", &[]).await.unwrap();
    bench.finish(&[]).await.unwrap();
    bench.is_whole(NEWEST, NEWEST).await;
    assert!(rules(back(&[]).await).contains("no-way-back"));
    bench.nothing_was_lost().await;
}

/// What stops an operation on a real server, and what the server is like afterwards.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_server_that_cannot_be_stopped_safely_goes_on() {
    let bench = Bench::start("halt", OLDEST).await;
    let cluster = &bench.cluster;
    let servers = bench.processes(&SERVERS, "clickhouse-server").await;

    // The new version does not know this setting any more, or never did.
    let odd = "<clickhouse><profiles><default><no_such_setting>1</no_such_setting></default></profiles></clickhouse>";
    let path = "/etc/clickhouse-server/users.d/odd.xml";
    let node = cluster.node("s2r2").await;
    cluster.put_file(&node, path, odd.as_bytes(), 0o644, "root:root").await.unwrap();
    assert!(rules(bench.upgrade(Service::Server, "26.8", &[]).await).contains("configuration-refused"));
    assert!(rules(bench.restart(Service::Server, &[]).await).contains("configuration-refused"));
    cluster.shell("s2r2", &format!("mv {path} /root/")).await;
    bench.is_whole(OLDEST, OLDEST).await;

    // A profile of the operator that wins over the pin.
    let own = "<clickhouse><profiles><default><compatibility>26.7</compatibility></default></profiles></clickhouse>";
    let path = "/etc/clickhouse-server/users.d/zzz-own.xml";
    cluster.put_file(&node, path, own.as_bytes(), 0o644, "root:root").await.unwrap();
    let found = rules(bench.upgrade(Service::Server, "26.8", &[]).await);
    assert!(found.contains("compatibility-set") || found.contains("pin-not-effective"), "{found:?}");
    cluster.shell("s2r2", &format!("mv {path} /root/")).await;

    // Rows that wait for a table which is gone, and rows that no longer fit theirs.
    cluster.sql("s1r1", "CREATE TABLE app.gone (id String) ENGINE = MergeTree ORDER BY id").await;
    cluster
        .sql(
            "s1r1",
            "CREATE TABLE app.orphan (id String) ENGINE = Buffer(app, gone, 1, 600, 600, 1000, 1000, 1000000, 1000000)",
        )
        .await;
    cluster.sql("s1r1", "INSERT INTO app.orphan VALUES ('waits')").await;
    cluster.sql("s1r1", "DROP TABLE app.gone SYNC").await;
    // The operator has stopped one view, and only the other one may go on afterwards.
    for view in ["goes", "rests"] {
        let sql = format!("CREATE MATERIALIZED VIEW app.{view} REFRESH EVERY 1 YEAR ENGINE = Memory AS SELECT 1 AS n");
        cluster.sql("s1r1", &sql).await;
        cluster.eventually("s1r1", &format!("SELECT count() FROM app.{view}"), "1").await;
    }
    cluster.sql("s1r1", "SYSTEM STOP VIEW app.rests").await;
    let views = "SELECT view, toString(status) FROM system.view_refreshes ORDER BY view";
    cluster.eventually("s1r1", views, "goes\tScheduled\nrests\tDisabled").await;
    let found = rules(bench.restart(Service::Server, &[]).await);
    assert!(found.contains("rows-cannot-be-flushed") && found.contains("back-in-service"), "{found:?}");
    let log =
        "SELECT count() > 0 FROM system.query_log WHERE type = 'QueryFinish' AND query LIKE 'SYSTEM PAUSE VIEW%goes%'";
    cluster.sql("s1r1", "SYSTEM FLUSH LOGS query_log").await;
    assert_eq!(cluster.sql("s1r1", log).await, "1", "it was never paused");
    assert_eq!(cluster.sql("s1r1", views).await, "goes\tScheduled\nrests\tDisabled");
    cluster.sql("s1r1", "CREATE TABLE app.gone (id String) ENGINE = MergeTree ORDER BY id").await;

    let late = "async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_min_ms = 600000,
                async_insert_busy_timeout_max_ms = 600000, async_insert_use_adaptive_busy_timeout = 0";
    cluster
        .sql(
            "s1r1",
            "CREATE TABLE app.strict (id UInt64, CONSTRAINT small CHECK id < 10) ENGINE = MergeTree ORDER BY id",
        )
        .await;
    cluster.sql("s1r1", &format!("INSERT INTO app.strict SETTINGS {late} VALUES (11)")).await;
    let request = Restart { service: Service::Server, node: Some("s1r1".into()), accept_outage: true };
    let restart =
        async || bench.kh(RESTART, &request.subject(), &[], async |cx, op| restart(cx, op, &request).await).await;
    bench.is_whole(OLDEST, OLDEST).await;
    assert_eq!(bench.processes(&SERVERS, "clickhouse-server").await, servers, "a server was stopped");

    // The server has said OK to these rows, and they are lost whatever happens now. So the operator is told, and the
    // restart goes on.
    restart().await.unwrap();
    let warnings = bench.warnings.lock().unwrap().join("\n");
    assert!(warnings.contains("1 asynchronous inserts on s1r1 were confirmed earlier"), "{warnings}");
    assert_ne!(bench.process("s1r1", "clickhouse-server").await, servers[0]);
    bench.is_whole(OLDEST, OLDEST).await;
    cluster.eventually("s1r1", "SELECT id FROM app.gone", "waits").await;
}

/// The queries that look for what a changelog forbids, on servers that have it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn what_the_changelog_forbids_is_found_on_a_real_server() {
    let bench = Bench::start("changes", MIDDLE).await;
    for statement in [
        "CREATE SETTINGS PROFILE old_ways SETTINGS enable_analyzer = 0",
        "CREATE USER careful SETTINGS max_distributed_connections = 0",
        "CREATE ROLE joiner SETTINGS join_algorithm = 'direct,ie_join'",
        "GRANT SYSTEM RELOAD MODEL ON *.* TO careful",
        "CREATE TABLE app.packed (id UInt64, text String CODEC(ZXC)) ENGINE = MergeTree ORDER BY id SETTINGS allow_experimental_codecs = 1",
    ] {
        bench.cluster.sql("s1r1", statement).await;
    }
    let request = Upgrade {
        service: Service::Server,
        version: number(NEWEST).parse().unwrap(),
        downgrade: false,
        accept_outage: true,
    };
    let run = async || bench.kh(UPGRADE, &request.subject(), &[], async |cx, op| upgrade(cx, op, &request).await).await;
    let Err(Error::Refused(refusals)) = run().await else { panic!("it should have been refused") };
    let told: Vec<_> = refusals.iter().map(|r| format!("{}: {}", r.rule, r.reason)).collect();
    eprintln!("{told:#?}");
    for (what, name) in [
        ("switch the analyzer off", "(old_ways)"),
        ("SYSTEM RELOAD MODEL", "(careful)"),
        ("max_distributed_connections", "(careful)"),
        ("`ie_join`", "(joiner)"),
        ("the codec ZXC", "(app.packed)"),
    ] {
        let is_it =
            |line: &&String| line.starts_with("changelog-blocker: s1r1") && line.contains(what) && line.contains(name);
        assert_eq!(told.iter().filter(is_it).count(), 1, "{what} in {told:#?}");
    }
    assert!(!told.iter().any(|line| line.contains("s1r2")), "{told:?}");
}

/// Ask the Keeper on the same machine.
fn four_letters(word: &str) -> String {
    format!("(exec 3<>/dev/tcp/127.0.0.1/9181 && printf {word} >&3 && timeout 10 cat <&3)")
}

/// Keeper has machines of its own, and there is no other ClickHouse package on them.
#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_is_upgraded_on_machines_of_its_own() {
    let machines = Machines::start("apart", number(MIDDLE), number(OLDEST), 3).await;
    machines
        .sql(
            "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/1/events', 's1r1')
             ORDER BY id",
        )
        .await;
    machines.sql("INSERT INTO events SELECT number FROM numbers(1000)").await;
    // Somebody has upgraded k2 by hand, and it has written a snapshot that crashes the old members.
    let by_hand = format!(
        "DEBIAN_FRONTEND=noninteractive apt-get install -y -q clickhouse-keeper={} && systemctl restart clickhouse-keeper
         until systemctl is-active clickhouse-keeper && {} | grep -E 'leader|follower'; do sleep 0.5; done; {}",
        number(MIDDLE),
        four_letters("mntr"),
        four_letters("csnp")
    );
    machines.shell("k2", &by_hand).await;
    let format = four_letters("conf") + " | sed -n 's/^write_snapshot_version=//p'";
    assert_ne!(machines.shell("k2", &format).await, "6", "then this proves nothing");

    let server = machines.process("s1r1", "clickhouse-server").await;
    let version = resolve(&machines.cx(None), Service::Keeper, "26.8").await.unwrap();
    assert_eq!(version.to_string(), number(MIDDLE));
    let request = Upgrade { service: Service::Keeper, version, downgrade: false, accept_outage: false };
    let upgrade = async |kills: &[(&str, u64)]| {
        let plan = async |cx: &OpCx, op: &OperationId| upgrade(cx, op, &request).await;
        kh(|started| machines.cx(started), UPGRADE, &request.subject(), kills, plan).await.unwrap().join("\n")
    };
    let k2 = machines.process("k2", "clickhouse-keeper").await;
    upgrade(&[("fresh-snapshot:k2", 100), ("download-packages:k1", 300), ("install-packages:k3", 700)]).await;
    assert_eq!(machines.process("k2", "clickhouse-keeper").await, k2, "it ran the new version already");
    let fresh = format!("find /var/lib/clickhouse-keeper/snapshots -name 'snapshot_*' -newer {KEEPER_PIN} | grep -c .");
    assert_eq!(machines.shell("k2", &format).await, "6");
    assert_ne!(machines.shell("k2", &fresh).await, "0");
    for keeper in ["k1", "k2", "k3"] {
        let status = machines.cx(None).keeper.status(&machines.node(keeper)).await.unwrap();
        assert_eq!(status.version, number(MIDDLE), "{keeper}");
        // Nobody but the operator has worked on the packages of k2.
        let held = if keeper == "k2" { "" } else { "clickhouse-keeper" };
        assert_eq!(machines.shell(keeper, "apt-mark showhold").await, held, "{keeper}");
        assert_eq!(machines.node(keeper).operation, None, "{keeper}");
        machines.shell(keeper, &format!("[ -e {KEEPER_PIN} ] && [ ! -e /usr/bin/clickhouse ]")).await;
    }
    assert_eq!(machines.process("s1r1", "clickhouse-server").await, server, "the server was restarted too");
    machines.sql("INSERT INTO events SELECT number FROM numbers(1000, 1000)").await;
    assert_eq!(machines.sql("SELECT count() FROM events").await, "2000");
    let will_not = upgrade(&[]).await;
    assert!(["k1", "k2", "k3"].iter().all(|k| will_not.contains(&format!("Touch {k}."))), "{will_not}");

    let restarts = Restart { service: Service::Keeper, node: None, accept_outage: false };
    let plan = async |cx: &OpCx, op: &OperationId| restart(cx, op, &restarts).await;
    let before = machines.process("k1", "clickhouse-keeper").await;
    kh(|started| machines.cx(started), RESTART, &restarts.subject(), &[], plan).await.unwrap();
    assert_ne!(machines.process("k1", "clickhouse-keeper").await, before);
    machines.sql("INSERT INTO events SELECT number FROM numbers(2000, 1000)").await;
}

/// What a real server takes, the trial has to take too.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_configuration_that_the_server_takes_passes_the_trial() {
    let machines = Machines::start("odd", number(MIDDLE), number(MIDDLE), 1).await;
    let put = async |path: &str, text: &str| {
        machines.put_file(&machines.node("s1r1"), path, text.as_bytes(), 0o644, "root:root").await.unwrap();
    };
    // Values from the environment of the unit, one of them with characters that shells care about.
    put(
        "/etc/clickhouse-server/users.d/app.xml",
        "<clickhouse><users><app><password from_env=\"APP_PASSWORD\"/><networks><ip>::/0</ip></networks>
            <profile>default</profile><quota>default</quota></app></users></clickhouse>",
    )
    .await;
    put(
        "/etc/clickhouse-server/config.d/odd.xml",
        "<clickhouse>
            <max_connections from_env=\"MOST\"/>
            <user_directories replace=\"replace\">
                <users_xml><path>/etc/clickhouse-server/users.xml</path></users_xml>
                <local_directory><path>/var/lib/clickhouse/access/</path></local_directory>
            </user_directories>
            <http_handlers><rule><url>/own</url><methods>GET</methods><handler><type>static</type><status>200</status>
                <response_content>own</response_content></handler></rule><defaults/></http_handlers>
        </clickhouse>",
    )
    .await;
    // Read by systemd, and not by a shell. The unit file wins over nothing: the file comes after it.
    put("/etc/default/clickhouse", "APP_PASSWORD='a b$c`d\"e'\nMOST=321\n").await;
    put(
        "/etc/systemd/system/clickhouse-server.service.d/most.conf",
        "[Service]\nEnvironment=MOST=nonsense \"OTHER=a b\"\n",
    )
    .await;
    machines.shell("s1r1", "systemctl daemon-reload").await;
    let request = Restart { service: Service::Server, node: None, accept_outage: true };
    let restart = async || {
        let plan = async |cx: &OpCx, op: &OperationId| restart(cx, op, &request).await;
        kh(|started| machines.cx(started), RESTART, &request.subject(), &[], plan).await
    };
    // The running server does not have the values. It could not open its ports again.
    let before = machines.process("s1r1", "clickhouse-server").await;
    let error = restart().await.unwrap_err().to_string();
    assert!(error.contains("[reload-fails]") && error.contains("max_connections"), "{error}");
    assert_eq!(machines.process("s1r1", "clickhouse-server").await, before);
    assert_eq!(machines.shell("s1r1", "curl -sS http://127.0.0.1:8123/ping").await, "Ok.");
    // What the refusal tells to do.
    let (odd, app) = ("/etc/clickhouse-server/config.d/odd.xml", "/etc/clickhouse-server/users.d/app.xml");
    machines.shell("s1r1", &format!("mv {odd} {app} /root/")).await;
    restart().await.unwrap();
    machines.shell("s1r1", &format!("mv /root/odd.xml {odd}; mv /root/app.xml {app}")).await;
    let before = machines.process("s1r1", "clickhouse-server").await;
    restart().await.unwrap();
    let after = machines.process("s1r1", "clickhouse-server").await;
    assert_ne!(before, after);
    assert_eq!(machines.sql("SELECT value FROM system.server_settings WHERE name = 'max_connections'").await, "321");
    let login =
        "curl -sS -H 'X-ClickHouse-User: app' -H 'X-ClickHouse-Key: a b$c`d\"e' http://127.0.0.1:8123/ -d 'SELECT 1'";
    assert_eq!(machines.shell("s1r1", login).await, "1");
    assert_eq!(
        machines.shell("s1r1", "ls /var/cache/keephouse | wc -l; ls /run/keephouse | grep -c env || true").await,
        "0\n0"
    );

    // Without <defaults/> no query gets through by HTTP, and the trial must not ask that way. The real
    // server has a port of its own for keephouse.
    machines.shell("s1r1", "sed -i 's:<defaults/>::' /etc/clickhouse-server/config.d/odd.xml").await;
    restart().await.unwrap();
    let after = machines.process("s1r1", "clickhouse-server").await;

    // And what it does not take is found: without the file the values are missing.
    machines.shell("s1r1", "mv /etc/default/clickhouse /root/").await;
    let error = restart().await.unwrap_err().to_string();
    assert!(error.contains("[configuration-refused]"), "{error}");
    machines.shell("s1r1", "mv /root/clickhouse /etc/default/").await;
    // The reason is the one that ends the server, and not that nobody knows the other hosts here.
    machines.shell("s1r1", &format!("cp {odd} /root/; sed -i 's:<users_xml>.*</users_xml>::' {odd}")).await;
    let error = restart().await.unwrap_err().to_string();
    assert!(error.contains("[configuration-refused]") && error.contains("THERE_IS_NO_PROFILE"), "{error}");
    // With the users elsewhere, the trial cannot add its own.
    machines.shell("s1r1", &format!("mv /root/odd.xml {odd}; cp -rL /etc/clickhouse-server/users.* /opt/")).await;
    let elsewhere =
        format!("chown -R clickhouse /opt; sed -i 's:/etc/clickhouse-server/users.xml:/opt/users.xml:' {odd}");
    machines.shell("s1r1", &elsewhere).await;
    let error = restart().await.unwrap_err().to_string();
    assert!(error.contains("[trial-failed]") && error.contains("AUTHENTICATION_FAILED"), "{error}");
    assert_eq!(machines.process("s1r1", "clickhouse-server").await, after, "it was stopped");
}

impl Machines {
    /// Run a task of packages.sh on the server as the operation does.
    async fn packages(&self, task: &str, version: &str, verb: &str) -> String {
        let script = include_str!("../src/roll/packages.sh");
        self.shell("s1r1", &format!("task={task} version={version} verb={verb} unit=clickhouse-server\n{script}")).await
    }

    /// Kill the installation as soon as dpkg says this about that many of the packages.
    async fn cut_off_installation(&self, version: &str, state: &str, count: usize) -> String {
        let script = include_str!("../src/roll/packages.sh");
        let task = format!("task=install version={version} verb=install unit=clickhouse-server\n{script}");
        self.put_file(&self.node("s1r1"), "/cut.sh", task.as_bytes(), 0o644, "root:root").await.unwrap();
        let look = "dpkg-query -W -f '${Package} ${Version} ${db:Status-Status}\\n' clickhouse-server clickhouse-client clickhouse-common-static";
        self.shell(
            "s1r1",
            &format!(
                "set -m; bash /cut.sh >/dev/null 2>&1 & set +m
                 until [ \"$({look} | grep -c '{state}')\" -ge {count} ]; do kill -0 $! || exit 1; done
                 kill -9 -- -$!; wait 2>/dev/null; {look}"
            ),
        )
        .await
    }
}

/// apt and dpkg are killed at several points of the installation, as when the connection to the machine
/// goes or the machine itself.
#[tokio::test]
#[ignore = "needs Docker"]
async fn apt_goes_on_after_a_cut() {
    let (old, new) = (number(OLDEST), number(MIDDLE));
    let machines = Machines::start("cut", old, old, 1).await;
    machines.shell("s1r1", "systemctl stop clickhouse-server; apt-mark hold clickhouse-backup").await;
    machines.shell("s1r1", "echo '<!-- own -->' >>/etc/clickhouse-server/users.xml").await;
    let versions = machines.packages("list", "", "install").await;
    assert!(versions.lines().any(|version| version == new) && !versions.contains("2.6.1"), "{versions}");
    let cuts: [&[(&str, usize)]; 6] = [
        &[("half-installed", 1)],
        &[(new, 1)],
        &[(new, 2)],
        &[(new, 3)],
        &[("half-configured", 1)],
        // Twice: the second one cuts off the repair.
        &[(new, 1), (new, 3)],
    ];
    for cuts in cuts {
        machines.packages("download", new, "install").await;
        assert_eq!(machines.packages("is-downloaded", new, "install").await, "done");
        for (state, count) in cuts {
            let left = machines.cut_off_installation(new, state, *count).await;
            eprintln!("cut at {count} {state}:\n{left}");
            let installed = machines.packages("is-installed", new, "install").await;
            assert_ne!(installed, "done", "it was through at {count} {state}");
            assert_eq!(machines.packages("is-downloaded", new, "install").await, "done");
        }
        machines.packages("install", new, "install").await;
        assert_eq!(machines.packages("is-installed", new, "install").await, "done");
        let left = "dpkg --audit; find /usr/bin -name '*.dpkg-*'; tail -n 1 /etc/clickhouse-server/users.xml";
        assert_eq!(machines.shell("s1r1", left).await, "<!-- own -->");
        assert!(machines.shell("s1r1", "clickhouse --version").await.contains(new));
        machines.packages("hold", new, "install").await;
        assert_eq!(machines.packages("is-held", new, "install").await, "done");
        let held = machines.shell("s1r1", "apt-mark showhold | sort | xargs").await;
        assert_eq!(held, "clickhouse-backup clickhouse-client clickhouse-common-static clickhouse-server");
        machines.packages("download", old, "downgrade").await;
        machines.packages("install", old, "downgrade").await;
        assert_eq!(machines.packages("is-installed", old, "install").await, "done");
    }
}

/// The nodes of the other tests have apt. This is a machine with dnf and the official repository.
struct AmazonLinux(String);

impl Drop for AmazonLinux {
    fn drop(&mut self) {
        // It was started with `--rm`.
        let _ = std::process::Command::new("docker").args(["kill", &self.0]).output();
    }
}

impl AmazonLinux {
    async fn start() -> Self {
        let machine = Self(format!("{}-amazon", prefix()));
        let mut run = vec!["run", "-d", "--rm", "--init", "--name", &machine.0, "--memory", "1500m", "--cpus", "2"];
        for capability in ["SYS_ADMIN", "NET_ADMIN", "IPC_LOCK", "SYS_NICE"] {
            run.extend(["--cap-add", capability]);
        }
        run.extend(["--security-opt", "seccomp=unconfined", "amazonlinux:2023", "sleep", "3600"]);
        let (started, told) = docker(&run).await;
        assert!(started, "{told}");
        for (name, script) in
            [("packages", include_str!("../src/roll/packages.sh")), ("trial", include_str!("../src/roll/trial.sh"))]
        {
            machine.write(&format!("/{name}.sh"), script).await;
        }
        machine
    }

    async fn write(&self, path: &str, text: &str) {
        let file = std::env::temp_dir().join(format!("{}-{}", self.0, std::process::id()));
        std::fs::write(&file, text).unwrap();
        let (copied, told) = docker(&["cp", "-q", file.to_str().unwrap(), &format!("{}:{path}", self.0)]).await;
        std::fs::remove_file(&file).unwrap();
        assert!(copied, "{told}");
    }

    async fn try_shell(&self, script: &str) -> (bool, String) {
        docker(&["exec", &self.0, "bash", "-c", script]).await
    }

    async fn shell(&self, script: &str) -> String {
        let (done, told) = self.try_shell(script).await;
        assert!(done, "`{script}`: {told}");
        told
    }

    /// Run a task of packages.sh as the operation does.
    async fn packages(&self, task: &str, version: &str, verb: &str) -> (bool, String) {
        self.try_shell(&format!(
            "{{ echo 'task={task} version={version} verb={verb} unit=clickhouse-server'; cat /packages.sh; }} >/task.sh
             bash /task.sh"
        ))
        .await
    }

    async fn change(&self, task: &str, version: &str, verb: &str) {
        let (done, told) = self.packages(task, version, verb).await;
        assert!(done, "{task} {version}: {told}");
    }

    async fn is(&self, task: &str, version: &str) -> bool {
        let (done, told) = self.packages(task, version, "install").await;
        assert!(done, "{task} {version}: {told}");
        told.lines().next_back() == Some("done")
    }

    /// Kill the installation as soon as rpm knows that many of the new packages.
    async fn cut_off_installation(&self, version: &str, registered: usize) {
        let script = format!(
            "{{ echo 'task=install version={version} verb=install unit=clickhouse-server'; cat /packages.sh; }} >/cut.sh
             set -m; bash /cut.sh >/dev/null 2>&1 & set +m
             if [ {registered} = 0 ]; then
               until ls /usr/bin | grep -q '^clickhouse;'; do kill -0 $! || exit 1; done
             else
               until [ \"$(rpm -qa 'clickhouse*' | grep -c -- '-{version}-')\" -ge {registered} ]; do kill -0 $! || exit 1; done
             fi
             kill -9 -- -$!"
        );
        self.shell(&script).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn dnf_goes_on_after_a_cut_and_the_trial_leaves_the_server_alone() {
    let (old, new, newest) = (number(OLDEST), number(MIDDLE), number(NEWEST));
    let machine = AmazonLinux::start().await;
    machine
        .shell(&format!(
            "set -e
             dnf -y -q install shadow-utils findutils tar cpio iproute util-linux
             curl -fsS -o /etc/yum.repos.d/clickhouse.repo https://packages.clickhouse.com/rpm/clickhouse.repo
             dnf -y -q install clickhouse-server-{newest} clickhouse-client-{newest} clickhouse-common-static-{newest}
             dnf -y -q install 'dnf-command(versionlock)' rpm-build
             printf '%s\\n' 'Name: clickhouse-backup' 'Version: 2.6.1' 'Release: 1' 'Summary: a similar name' \
               'License: none' 'BuildArch: noarch' '%description' 'It stands in for another tool.' '%files' >/backup.spec
             rpmbuild -bb --quiet /backup.spec
             rpm -i /root/rpmbuild/RPMS/noarch/clickhouse-backup-2.6.1-1.noarch.rpm
             dnf -q versionlock add clickhouse-backup
             grep seccomp /etc/clickhouse-server/config.xml
             {{ echo \"version={new} profile=default pin=keep query='SELECT version()'\"; cat /trial.sh; }} >/try.sh"
        ))
        .await;
    // Nobody has edited the configuration, so an older package will bring its own.
    machine.change("download", new, "downgrade").await;
    assert_eq!(machine.shell("bash /try.sh").await, format!("ready\n{new}"));
    machine.change("download", old, "downgrade").await;
    machine.change("install", old, "downgrade").await;
    machine
        .shell(&format!(
            "set -e
             rpm -q clickhouse-server-{old}
             rm -r /var/cache/keephouse
             cp /etc/dnf/plugins/versionlock.list /root/
             dnf -y -q remove 'dnf-command(versionlock)'
             if grep seccomp /etc/clickhouse-server/config.xml; then exit 1; fi
             sed -i 's:<!-- <max_connections>.*:<max_connections>777</max_connections>:' /etc/clickhouse-server/config.xml
             grep '<max_connections>777' /etc/clickhouse-server/config.xml"
        ))
        .await;
    let sums = "md5sum /usr/bin/clickhouse /usr/share/doc/clickhouse-common-static/*";
    let live = machine.shell(sums).await;

    let (done, told) = machine.packages("download", new, "install").await;
    assert!(!done && told.contains("versionlock"), "{told}");
    machine.shell("dnf -y -q install 'dnf-command(versionlock)' && cp /root/versionlock.list /etc/dnf/plugins/").await;
    assert!(!machine.is("is-held", old).await);
    machine.change("hold", old, "install").await;
    assert!(machine.is("is-held", old).await);
    machine.shell("dnf -y -q upgrade 'clickhouse*'").await;
    assert!(machine.is("is-installed", old).await, "an update went past the lock");
    assert!(!machine.is("is-held", new).await, "a lock on another version counts");

    let (_, versions) = machine.packages("list", "", "install").await;
    assert!(versions.lines().any(|version| version == new), "{versions}");
    assert!(!machine.is("is-downloaded", new).await);
    machine.change("download", new, "install").await;
    assert!(machine.is("is-downloaded", new).await);
    machine.shell(&format!("truncate -s 100000 /var/cache/keephouse/{new}/clickhouse-server*.rpm")).await;
    assert!(!machine.is("is-downloaded", new).await, "half a file counts");
    machine.change("download", new, "install").await;

    // The unpacking would skip files that are newer than those in the package.
    machine.shell("touch -d 1970-01-01 /usr/bin/clickhouse /usr/share/doc/clickhouse-common-static/*").await;
    assert_eq!(machine.shell("bash /try.sh").await, format!("ready\n{new}"));
    assert_eq!(machine.shell(sums).await, live, "the trial has changed the running installation");

    machine.shell("echo '<clickhouse><!--</clickhouse>' >/etc/clickhouse-server/config.d/broken.xml").await;
    let told = machine.shell("bash /try.sh").await;
    assert!(told.starts_with("refused") && told.contains("(trial)/etc/config.d/broken.xml', line 1"), "{told}");
    machine.shell("rm /etc/clickhouse-server/config.d/broken.xml").await;

    for registered in 0..=3 {
        machine.cut_off_installation(new, registered).await;
        assert!(!machine.is("is-installed", new).await, "cut off with {registered} packages");
        machine.change("install", new, "install").await;
        assert!(machine.is("is-installed", new).await);
        let left = machine
            .shell("rpm -qa 'clickhouse*' | grep -vc backup; ls /usr/bin | grep -c '^clickhouse;' || true")
            .await;
        assert_eq!(left, "3\n0", "cut off with {registered} packages");
        // Back, for the next round. It has to go past the lock on the version before.
        machine.change("hold", new, "install").await;
        machine.change("download", old, "downgrade").await;
        machine.change("install", old, "downgrade").await;
        assert!(machine.is("is-installed", old).await);
        machine.change("hold", old, "downgrade").await;
        assert!(machine.is("is-held", old).await);
        machine.change("download", new, "install").await;
    }
    machine.shell("grep '<max_connections>777' /etc/clickhouse-server/config.xml").await;
    machine.shell("rpm -q clickhouse-backup && dnf -q versionlock list | grep clickhouse-backup").await;
}
