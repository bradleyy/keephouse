//! Real Keeper processes in containers. Each container stands for one node.

#![allow(clippy::unwrap_used, clippy::print_stdout)]

use std::collections::BTreeSet;
use std::hash::Hasher;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_core::error::{Error, Result};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::keeper::{Keeper, Member, MemberRole, MemberStatus, Versioned};
use keephouse_core::lease::{Holder, KeeperLease, Lease};
use keephouse_core::plan::StopFlag;
use keephouse_core::{Node, NodeId};
use keephouse_keeper::{KeeperClient, KeeperError, caught_up, observe, wait_caught_up};
use keephouse_testkit::{SimCluster, contract};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

const MINUTE: Duration = Duration::from_secs(60);

macro_rules! on_every_version {
    ($($test:ident)*) => { $(
        mod $test {
            #[tokio::test]
            #[ignore = "needs Docker"]
            async fn v26_3() {
                super::$test("26.3").await;
            }

            #[tokio::test]
            #[ignore = "needs Docker"]
            async fn v26_8() {
                super::$test("26.8").await;
            }

            #[tokio::test]
            #[ignore = "needs Docker"]
            async fn v26_12() {
                super::$test("26.12").await;
            }
        }
    )* };
}

on_every_version! {
    members_are_replaced_under_writes
    every_promise_of_the_trait_holds
    one_run_holds_the_lock
    a_stuck_ensemble_is_noticed
    a_member_without_a_leader_waits
    a_member_returns_empty_and_restarted
    a_keeper_with_old_data_is_not_added
    a_joiner_may_take_its_time
    a_joiner_may_have_heard_of_a_vote
    a_new_member_list_hides_no_setting
    only_a_fit_joiner_is_added
    settings_come_from_the_node
    old_data_is_found_where_keeper_has_it
    the_script_runs_on_amazon_linux
}

async fn docker(args: &[&str], stdin: &str) -> std::process::Output {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin.as_bytes()).await.unwrap();
    child.wait_with_output().await.unwrap()
}

async fn docker_ok(args: &[&str]) -> String {
    let done = docker(args, "").await;
    assert!(done.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&done.stderr));
    String::from_utf8(done.stdout).unwrap()
}

/// Runs scripts in the container that a node's id names.
struct DockerExec;

#[async_trait]
impl NodeExec for DockerExec {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let args = ["exec", node.id.as_str(), "bash", "-c", &script.body];
        let done = tokio::time::timeout(script.timeout, docker(&args, ""))
            .await
            .map_err(|_| Error::Timeout { what: script.label.clone(), after: script.timeout })?;
        let stderr = String::from_utf8_lossy(&done.stderr).into_owned();
        if stderr.contains("Error response from daemon") {
            return Err(Error::Exec { node: node.name.clone(), status: "no container".into(), stderr });
        }
        let stdout = String::from_utf8(done.stdout).unwrap();
        Ok(Output { status: done.status.code().unwrap(), stdout, stderr, truncated: false })
    }

    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!()
    }
}

/// Containers on a network of their own. All of it goes at the end, also when the test fails.
struct Lab {
    prefix: String,
    image: String,
    keeper: Arc<KeeperClient>,
}

impl Lab {
    async fn new(what: &str, image: &str) -> Self {
        let prefix = format!("kh-test-keeper-{what}-{}-", std::process::id());
        let lab = Self { prefix, image: image.into(), keeper: Arc::new(KeeperClient::new(Arc::new(DockerExec))) };
        docker_ok(&["network", "create", &lab.network()]).await;
        lab
    }

    fn network(&self) -> String {
        format!("{}net", self.prefix)
    }

    fn node(&self, id: u32) -> Node {
        let name = format!("k{id}");
        let sim = SimCluster::shape(1, 1).build();
        Node {
            id: NodeId::new(format!("{}{name}", self.prefix)),
            keeper_id: Some(id),
            host: name.clone(),
            name,
            ..sim.node("s1r1")
        }
    }

    /// Create a node with these files. It is not started.
    async fn create(&self, node: &Node, files: &[(&str, &str)], options: &[&str], command: &[&str]) {
        let network = self.network();
        let mut args = vec!["create", "--name", node.id.as_str(), "--network", &network];
        args.extend(["--hostname", &node.host, "--network-alias", &node.host, "--memory=1500m", "--cpus=2"]);
        args.extend(options);
        args.push(&self.image);
        args.extend(command);
        docker_ok(&args).await;
        for (path, text) in files {
            put(node, path, text).await;
        }
    }

    /// Create and start a Keeper that lists these ids as its ensemble.
    async fn launch(&self, id: u32, listed: &[u32], reconfiguration: bool) -> Node {
        let node = self.node(id);
        let files = [(CONFIG, &*config(id, listed, reconfiguration))];
        self.create(&node, &files, &[], &[]).await;
        docker_ok(&["start", node.id.as_str()]).await;
        node
    }

    /// Three members that follow one of them.
    async fn ensemble(&self) -> Vec<Node> {
        let nodes = join_all([1, 2, 3].map(|id| self.launch(id, &[1, 2, 3], true))).await;
        let start = Instant::now();
        loop {
            match observe(&*self.keeper, &nodes).await {
                Ok(seen) if seen.up.len() == 3 => return nodes,
                other => assert!(start.elapsed() < MINUTE * 2, "no ensemble: {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn leader<'a>(&self, nodes: &'a [Node]) -> &'a Node {
        let leader = observe(&*self.keeper, nodes).await.unwrap().leader;
        nodes.iter().find(|n| n.keeper_id == Some(leader)).unwrap()
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        let run = |args: &[&str]| {
            let done = std::process::Command::new("docker").args(args).output().unwrap();
            format!("{}{}", String::from_utf8_lossy(&done.stdout), String::from_utf8_lossy(&done.stderr))
        };
        let names = run(&["ps", "-a", "--filter", &format!("name=^/{}", self.prefix), "--format", "{{.Names}}"]);
        let names: Vec<&str> = names.split_whitespace().collect();
        for name in names.iter().filter(|_| std::thread::panicking()) {
            println!("--- {name}\n{}", run(&["logs", "--tail", "20", name]));
            println!("{}", run(&["exec", name, "bash", "-c", "ps aux; tail -n 20 /tmp/keeper.log"]));
        }
        run(&[&["rm", "-f", "-v"][..], &names].concat());
        run(&["network", "rm", &self.network()]);
    }
}

async fn put(node: &Node, path: &str, text: &str) {
    let local = format!("{}/{}{}", env!("CARGO_TARGET_TMPDIR"), node.id, path.replace('/', "_"));
    std::fs::write(&local, text).unwrap();
    docker_ok(&["cp", "-q", &local, &format!("{}:{path}", node.id)]).await;
    std::fs::remove_file(&local).unwrap();
}

const CONFIG: &str = "/etc/clickhouse-keeper/keeper_config.xml";

const STORAGE: &str = "<log_storage_path>/var/lib/clickhouse/coordination/logs</log_storage_path>
        <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>";

fn config(id: u32, listed: &[u32], reconfiguration: bool) -> String {
    let servers: String = listed
        .iter()
        .map(|id| format!("<server><id>{id}</id><hostname>k{id}</hostname><port>9234</port></server>"))
        .collect();
    format!(
        "<clickhouse>
    <logger><level>information</level><console>1</console></logger>
    <listen_host>0.0.0.0</listen_host>
    <keeper_server>
        <tcp_port>9181</tcp_port>
        <server_id>{id}</server_id>
        {STORAGE}
        <enable_reconfiguration>{reconfiguration}</enable_reconfiguration>
        <raft_configuration>{servers}</raft_configuration>
    </keeper_server>
</clickhouse>"
    )
}

fn image(version: &str) -> String {
    format!("clickhouse/clickhouse-keeper:{version}")
}

/// The one with a Linux that nodes have. Up to 26.8 that is the only one.
fn server_image(version: &str) -> String {
    let flavor = if version == "26.12" { "-ubuntu" } else { "" };
    format!("clickhouse/clickhouse-server:{version}{flavor}")
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Presence {
    Present,
    Absent,
}

/// Until the member list has, or no longer has, this member. `via` are nodes to ask, in turn. A reply to a
/// change is no proof, and neither is what the member says about itself.
async fn wait_member(keeper: &dyn Keeper, via: &[Node], id: u32, want: Presence, patience: Duration) -> Result<()> {
    let seen = async {
        loop {
            for node in via {
                if let Ok(members) = keeper.members(node).await {
                    if members.iter().any(|m| m.id == id) == (want == Presence::Present) {
                        return;
                    }
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    let what = format!("Keeper member {id} to be {want:?}");
    tokio::time::timeout(patience, seen).await.map_err(|_| Error::Timeout { what, after: patience })
}

/// Ask for a member until the list has it: a new Keeper needs a moment to start, and Keeper can drop a request
/// that it accepted. A refusal is final, unless the request before it takes effect just now.
async fn add(keeper: &KeeperClient, via: &Node, joiner: &Node, votes: bool) {
    let member = Member { votes, ..member(joiner) };
    let start = Instant::now();
    loop {
        let asked = keeper.request_add(via, &member, joiner).await;
        let refused = matches!(asked, Err(Error::Refused(_)));
        let patience = Duration::from_secs(if asked.is_ok() || refused { 20 } else { 2 });
        let seen = wait_member(keeper, std::slice::from_ref(via), member.id, Presence::Present, patience).await;
        if seen.is_ok() {
            return;
        }
        println!("{} is not added after {:?}: {asked:?}, {seen:?}", joiner.name, start.elapsed());
        assert!(!refused && start.elapsed() < MINUTE * 2, "{member:?} does not join");
    }
}

/// Why a Keeper that is just starting is refused. Until then it may only be unknown.
async fn until_refused(keeper: &KeeperClient, via: &Node, joiner: &Node) -> String {
    let start = Instant::now();
    loop {
        match keeper.request_add(via, &member(joiner), joiner).await {
            Err(Error::Refused(refusals)) => return refusals[0].to_string(),
            Err(error) => assert!(start.elapsed() < MINUTE, "{error}"),
            Ok(()) => panic!("{} was found fit after {:?}", joiner.name, start.elapsed()),
        }
    }
}

/// Ask to add a member until something is out of reach for this reason. A new Keeper needs a moment, and on a
/// crowded Docker host a question can run out of time.
async fn until_unreachable(keeper: &KeeperClient, via: &Node, member: &Member, joiner: &Node, reason: &str) {
    let start = Instant::now();
    loop {
        let error = keeper.request_add(via, member, joiner).await.unwrap_err();
        assert!(!matches!(error, Error::Refused(_)), "{error}");
        if matches!(KeeperError::of(&error), Some(KeeperError::Unreachable { why, .. }) if why.contains(reason)) {
            return;
        }
        assert!(start.elapsed() < MINUTE * 2, "{error}");
    }
}

fn member(node: &Node) -> Member {
    Member { id: node.keeper_id.unwrap(), host: node.host.clone(), raft_port: 9234, votes: true }
}

/// A client that keeps one session open through one node and writes a new key again and again.
struct Writer {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<Written>,
}

struct Written {
    acknowledged: Vec<String>,
    unsettled: usize,
    longest_wait: Duration,
}

/// keeper-client in the mode that reads commands from its input and ends each answer with this.
const END: &[u8] = b"\x07\x07\x07\x07\n";

struct Session {
    child: Child,
    out: BufReader<tokio::process::ChildStdout>,
}

impl Session {
    fn open(node: &Node) -> Self {
        let mut child = Command::new("docker")
            .args([
                "exec",
                "-i",
                node.id.as_str(),
                "clickhouse-keeper-client",
                "-h",
                "127.0.0.1",
                "-p",
                "9181",
                "--tests-mode",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let out = BufReader::new(child.stdout.take().unwrap());
        Self { child, out }
    }

    async fn ask(&mut self, command: &str) -> Option<String> {
        self.child.stdin.as_mut().unwrap().write_all(format!("{command}\n").as_bytes()).await.ok()?;
        let mut answer = Vec::new();
        while !answer.ends_with(END) {
            if self.out.read_until(b'\n', &mut answer).await.ok()? == 0 {
                return None;
            }
        }
        answer.truncate(answer.len() - END.len());
        String::from_utf8(answer).ok()
    }
}

impl Writer {
    fn start(node: &Node, folder: &str) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (node, folder, stopped) = (node.clone(), folder.to_owned(), stop.clone());
        let task = tokio::spawn(async move {
            let mut session = Session::open(&node);
            let mut written = Written { acknowledged: vec![], unsettled: 0, longest_wait: Duration::ZERO };
            session.ask(&format!("touch '{folder}'")).await.unwrap();
            for n in 0.. {
                if stopped.load(Ordering::SeqCst) {
                    break;
                }
                let (path, start) = (format!("{folder}/n{n}"), Instant::now());
                match session.ask(&format!("create '{path}' '{path}';exists '{path}'")).await.as_deref() {
                    Some("1\n") => written.acknowledged.push(path),
                    Some(_) => written.unsettled += 1,
                    None => {
                        written.unsettled += 1;
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        session = Session::open(&node);
                    }
                }
                written.longest_wait = written.longest_wait.max(start.elapsed());
            }
            written
        });
        Self { stop, task }
    }

    async fn stop(self) -> Written {
        self.stop.store(true, Ordering::SeqCst);
        tokio::time::timeout(MINUTE, self.task).await.unwrap().unwrap()
    }
}

/// Every acknowledged write must be there with its value, seen through this member.
async fn read_back(node: &Node, written: &Written) {
    let mut session = Session::open(node);
    session.ask("sync '/'").await.unwrap();
    for path in &written.acknowledged {
        assert_eq!(session.ask(&format!("get '{path}'")).await, Some(format!("{path}\n")), "through {}", node.name);
    }
}

/// Members 1 to 3 become others: one dies and is replaced, then the leader is replaced while it runs.
async fn members_are_replaced_under_writes(version: &str) {
    let lab = Lab::new(&format!("replace-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let mut nodes = lab.ensemble().await;
    let seen = observe(keeper, &nodes).await.unwrap();
    for id in [1, 2, 3] {
        seen.can_lose(id).unwrap();
        seen.can_remove(id).unwrap();
    }

    let old_leader = nodes.iter().position(|n| n.keeper_id == Some(seen.leader)).unwrap();
    let leader = nodes.remove(old_leader);
    let victim = nodes.remove(0);
    let survivor = nodes.remove(0);
    let writers = [(&leader, "/through-leader"), (&survivor, "/through-survivor")].map(|(n, f)| Writer::start(n, f));
    tokio::time::sleep(Duration::from_secs(3)).await;

    // A dead member: remove it, then add the new one.
    docker_ok(&["rm", "-f", "-v", victim.id.as_str()]).await;
    let mut nodes = vec![leader.clone(), survivor.clone()];
    let seen = observe(keeper, &nodes).await.unwrap();
    let dead = victim.keeper_id.unwrap();
    assert_eq!(seen.down.keys().copied().collect::<Vec<_>>(), [dead]);
    seen.can_remove(dead).unwrap();
    seen.can_lose(dead).unwrap();
    for id in [leader.keeper_id.unwrap(), survivor.keeper_id.unwrap()] {
        let no = seen.can_remove(id).unwrap_err();
        assert!(no.rule == "keeper-quorum" && no.reason.contains(&format!("member {dead} is down")), "{no}");
        seen.can_lose(id).unwrap_err();
    }
    keeper.request_remove(&leader, dead).await.unwrap();
    wait_member(keeper, &nodes, dead, Presence::Absent, MINUTE).await.unwrap();

    let fourth = replace(&lab, &mut nodes, 4, &leader).await;
    let seen = observe(keeper, &nodes).await.unwrap();
    assert_eq!(seen.up, [&leader, &survivor, &fourth].map(|n| n.keeper_id.unwrap()).into());

    // The live leader: add the new one, then remove it.
    let leader = lab.leader(&nodes).await.clone();
    let id = leader.keeper_id.unwrap();
    replace(&lab, &mut nodes, 5, &leader).await;
    observe(keeper, &nodes).await.unwrap().can_remove(id).unwrap();
    keeper.request_remove(&leader, id).await.unwrap();
    nodes.retain(|n| n.keeper_id != Some(id));
    wait_member(keeper, &nodes, id, Presence::Absent, MINUTE).await.unwrap();
    // It still runs and still answers, and its own word is no proof that it is a member.
    assert!(keeper.members(&leader).await.is_err(), "a removed member must not give a member list");

    // The writer through the old leader has no ensemble behind it any more, so its node goes first.
    docker_ok(&["rm", "-f", "-v", leader.id.as_str()]).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let seen = observe(keeper, &nodes).await.unwrap();
    assert_eq!((seen.up.len(), seen.down.len(), seen.members.len()), (3, 0, 3), "{seen:?}");
    for (writer, name) in writers.into_iter().zip(["leader", "survivor"]) {
        let written = writer.stop().await;
        println!(
            "{version}, writer through the {name}: {} acknowledged, {} unsettled, longest wait {:?}",
            written.acknowledged.len(),
            written.unsettled,
            written.longest_wait
        );
        assert!(written.acknowledged.len() > 100, "the writer did not write");
        join_all(nodes.iter().map(|node| read_back(node, &written))).await;
    }
}

/// Start a new node and make it a member that has caught up.
async fn replace(lab: &Lab, nodes: &mut Vec<Node>, id: u32, via: &Node) -> Node {
    let keeper = &*lab.keeper;
    let listed: Vec<u32> = nodes.iter().filter_map(|n| n.keeper_id).chain([id]).collect();
    let joiner = lab.launch(id, &listed, true).await;
    assert!(!caught_up(keeper, &joiner, 0).await.unwrap_or(false), "it cannot have caught up before it joined");
    add(keeper, via, &joiner, true).await;
    let index = until_status(keeper, via).await.last_committed;
    wait_caught_up(keeper, &joiner, index, MINUTE).await.unwrap();
    nodes.push(joiner.clone());
    joiner
}

/// The promises that every implementation of the trait makes.
async fn every_promise_of_the_trait_holds(version: &str) {
    let lab = Lab::new(&format!("contract-{version}"), &image(version)).await;
    let nodes = lab.ensemble().await;
    contract::keeper::all(&*lab.keeper, &nodes).await;
    let joiner = lab.launch(4, &[1, 2, 3, 4], true).await;
    contract::keeper::membership(&*lab.keeper, &nodes, &joiner).await;
}

/// Set in a copy of this test process that plays one `kh` run.
const RUN: &str = "KH_TEST_LEASE_RUN";
const NODES: &str = "KH_TEST_LEASE_NODES";

/// One `kh` run in a process of its own: take the lock, then keep it until the process is killed.
async fn hold_the_lock(run: String) {
    let ids = std::env::var(NODES).unwrap();
    let sim = SimCluster::shape(1, 1).build();
    let nodes = ids.split(',').map(|id| Node { id: NodeId::new(id), name: id.into(), ..sim.node("s1r1") }).collect();
    let holder = Holder {
        run: run.clone(),
        operation: format!("run {run}"),
        place: "test".into(),
        step: "start".into(),
        beat: 0,
        finished: false,
    };
    let keeper = Arc::new(KeeperClient::new(Arc::new(DockerExec)));
    let lease = match KeeperLease::acquire(keeper, nodes, "contention", holder, &StopFlag::default()).await {
        Ok(lease) => lease,
        Err(error) => return println!("{run}: no lock: {error}"),
    };
    println!("{run}: locked");
    if run == "last" {
        lease.release().await.unwrap();
        return println!("{run}: released");
    }
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        match lease.renew("work").await {
            Ok(()) => println!("{run}: renewed"),
            // A restarting Keeper is not a lost lock.
            Err(error @ Error::Locked(_)) => return println!("{run}: lost: {error}"),
            Err(error) => println!("{run}: not renewed: {error}"),
        }
    }
}

struct Run {
    child: Child,
    lines: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
}

impl Run {
    fn start(test: &str, run: &str, nodes: &[Node]) -> Self {
        let ids: Vec<&str> = nodes.iter().map(|n| n.id.as_str()).collect();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "--nocapture", test])
            .envs([(RUN, run), (NODES, &ids.join(","))])
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Self { child, lines }
    }

    /// The next line that contains one of these.
    async fn says(&mut self, any: &[&str]) -> String {
        let find = async {
            while let Some(line) = self.lines.next_line().await.unwrap() {
                println!("  {line}");
                if any.iter().any(|text| line.contains(text)) {
                    return line;
                }
            }
            panic!("the run ended without saying one of {any:?}");
        };
        tokio::time::timeout(MINUTE * 3, find).await.unwrap_or_else(|_| panic!("the run says none of {any:?}"))
    }
}

/// Two runs want the lock at once, and every Keeper restarts while one holds it. Then the holder
/// dies without a word.
async fn one_run_holds_the_lock(version: &str) {
    if let Ok(run) = std::env::var(RUN) {
        return hold_the_lock(run).await;
    }
    let test = &format!("one_run_holds_the_lock::v{}", version.replace('.', "_"));
    let lab = Lab::new(&format!("lease-{version}"), &image(version)).await;
    let nodes = lab.ensemble().await;
    let (mut a, mut b) = (Run::start(test, "a", &nodes), Run::start(test, "b", &nodes));
    let first = tokio::select! {
        line = a.says(&["locked"]) => line,
        line = b.says(&["locked"]) => line,
    };
    let (mut winner, mut loser) = if first.starts_with("a:") { (a, b) } else { (b, a) };

    for node in &nodes {
        docker_ok(&["restart", node.id.as_str()]).await;
        let start = Instant::now();
        while observe(&*lab.keeper, &nodes).await.map_or(0, |seen| seen.up.len()) < 3 {
            assert!(start.elapsed() < MINUTE * 2, "{} does not come back", node.name);
        }
    }
    winner.says(&["renewed"]).await;
    let refused = loser.says(&["no lock", "locked"]).await;
    let holder = if first.starts_with("a:") { "run a" } else { "run b" };
    assert!(refused.contains("no lock") && refused.contains(holder), "{refused}");
    let last = winner.says(&["renewed", "lost"]).await;
    assert!(last.contains("renewed"), "{last}");

    winner.child.kill().await.unwrap();
    let start = Instant::now();
    let mut next = Run::start(test, "last", &nodes);
    next.says(&["locked"]).await;
    assert!(start.elapsed() >= MINUTE, "a dead holder keeps the lock for one period");
    next.says(&["released"]).await;
    let path = keephouse_core::lease::lock_path("contention");
    println!("  the lock key after the release: {:?}", lab.keeper.get(&nodes[0], &path).await.unwrap());
    let start = Instant::now();
    Run::start(test, "last", &nodes).says(&["locked"]).await;
    assert!(start.elapsed() < MINUTE, "a released lock is free at once");
}

fn refusal(result: Result<impl std::fmt::Debug>) -> keephouse_core::Refusal {
    match result {
        Err(Error::Refused(mut refusals)) => refusals.remove(0),
        other => panic!("not a refusal: {other:?}"),
    }
}

fn keeper_error(result: Result<impl std::fmt::Debug>) -> KeeperError {
    let error = result.unwrap_err();
    KeeperError::of(&error).unwrap_or_else(|| panic!("not a Keeper error: {error}")).clone()
}

/// One member is dead and a live one is removed by mistake. Keeper accepts that and then hangs, while
/// the leader goes on calling itself leader.
async fn a_stuck_ensemble_is_noticed(version: &str) {
    let lab = Lab::new(&format!("stuck-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let nodes = lab.ensemble().await;
    let leader = lab.leader(&nodes).await;
    let others: Vec<&Node> = nodes.iter().filter(|n| n.id != leader.id).collect();
    assert!(keeper.create(leader, "/key", "before").await.unwrap());

    docker_ok(&["stop", "-t", "0", others[0].id.as_str()]).await;
    let wrong = others[1].keeper_id.unwrap();
    observe(keeper, &nodes).await.unwrap().can_remove(wrong).unwrap_err();
    keeper.request_remove(leader, wrong).await.unwrap();
    let start = Instant::now();
    while keeper.members(leader).await.is_ok() {
        assert!(start.elapsed() < MINUTE, "the ensemble does not hang");
    }

    let status = until_status(keeper, leader).await;
    println!("{version}: the stuck leader says {status:?}");
    assert!(matches!(status.role, MemberRole::Leader | MemberRole::Alone));
    assert!(matches!(keeper_error(keeper.set(leader, "/key", "during", 0).await), KeeperError::Unknown { .. }));
    let no = refusal(observe(keeper, &nodes).await);
    assert!(no.rule == "keeper-quorum" && no.reason.contains("does not commit"), "{no}");
    let late = wait_member(keeper, &nodes, wrong, Presence::Absent, Duration::from_secs(20)).await.unwrap_err();
    assert!(matches!(late, Error::Timeout { .. }), "{late}");

    // The dead member returns and makes a majority again.
    docker_ok(&["start", others[0].id.as_str()]).await;
    wait_member(keeper, &nodes, wrong, Presence::Absent, MINUTE * 2).await.unwrap();
    let found = keeper.get(leader, "/key").await.unwrap().unwrap();
    println!("{version}: the write without an answer: {found:?}");
    assert!(["before", "during"].contains(&found.data.as_str()));

    // A leader of two never steps down by itself. After a restart there is none, and no client port.
    docker_ok(&["stop", "-t", "0", others[0].id.as_str()]).await;
    docker_ok(&["restart", "-t", "0", leader.id.as_str()]).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let error = keeper_error(keeper.status(leader).await);
    assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains("when it has a leader")), "{error}");
    let error = keeper_error(keeper.set(leader, "/key", "x", found.version).await);
    assert!(matches!(&error, KeeperError::Unreachable { .. }), "{error}");
    assert_eq!(refusal(observe(keeper, &nodes).await).rule, "keeper-quorum");
}

const DATA: &str = "/var/lib/clickhouse/coordination";

/// A Keeper that was in another ensemble looks from outside like an empty one. As a member it would
/// keep its own data, and with the longer log it answers nobody although it calls itself a follower.
async fn a_keeper_with_old_data_is_not_added(version: &str) {
    let lab = Lab::new(&format!("old-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let nodes = lab.ensemble().await;
    let others = join_all([4, 5].map(|id| lab.launch(id, &[4, 5], true))).await;
    let start = Instant::now();
    while observe(keeper, &others).await.map_or(0, |seen| seen.up.len()) < 2 {
        assert!(start.elapsed() < MINUTE, "no other ensemble");
    }
    let old = &others[0];
    // Keeper tells logs apart by the terms of their entries, so it notices the least when both write
    // theirs in the same one.
    loop {
        let (ours, theirs) = (term(&nodes[0]).await, term(old).await);
        if ours == theirs {
            break;
        }
        let lower = if ours < theirs { &nodes } else { &others };
        let leader = lab.leader(lower).await.id.clone();
        let next = lower.iter().find(|n| n.id != leader).unwrap();
        keeper.request_leadership(next).await.unwrap();
        let start = Instant::now();
        while observe(keeper, lower).await.map_or(None, |seen| Some(seen.leader)) != next.keeper_id {
            assert!(start.elapsed() < MINUTE, "{} does not lead", next.name);
        }
    }
    assert!(keeper.create(&nodes[0], "/key", "ours").await.unwrap());
    assert!(keeper.create(old, "/key", "foreign").await.unwrap());
    for (node, entries) in [(&nodes[0], 50), (old, 500)] {
        let mut session = Session::open(node);
        for n in 0..entries {
            assert_eq!(session.ask(&format!("create '/n{n}' 'x'")).await.as_deref(), Some(""));
        }
    }
    assert_eq!(term(&nodes[0]).await, term(old).await, "a new term came in between");
    docker_ok(&["rm", "-f", "-v", others[1].id.as_str()]).await;
    docker_ok(&["stop", old.id.as_str()]).await;
    put(old, CONFIG, &config(4, &[1, 2, 3, 4], true)).await;
    let ids = async || keeper.members(&nodes[0]).await.unwrap().iter().map(|m| m.id).collect::<BTreeSet<_>>();

    // From its first moment on, also while its client port is still closed.
    docker_ok(&["start", old.id.as_str()]).await;
    let no = until_refused(keeper, &nodes[0], old).await;
    assert!(no.contains("was in an ensemble before") && no.contains(&format!("{DATA}/logs/changelog_")), "{no}");
    assert_eq!(ids().await, [1, 2, 3].into());
    let leader = lab.leader(&nodes).await;

    // Somebody adds it by hand. It does not count as up.
    on(leader, "clickhouse-keeper-client -h 127.0.0.1 -p 9181 -q \"reconfig add 'server.4=k4:9234'\"").await;
    wait_member(keeper, &nodes, 4, Presence::Present, MINUTE).await.unwrap();
    let everyone: Vec<Node> = nodes.iter().chain([old]).cloned().collect();
    let start = Instant::now();
    let seen = loop {
        let seen = observe(keeper, &everyone).await.unwrap();
        assert!(seen.down.contains_key(&4) && seen.up.len() == 3, "{seen:?}");
        // It calls itself a follower soon, and its log is longer than the leader's.
        if seen.down[&4].contains("not from this ensemble") {
            break seen;
        }
        assert!(start.elapsed() < MINUTE, "{seen:?}");
    };
    println!("{version}: {}", seen.down[&4]);
    assert!(matches!(keeper_error(keeper.get(old, "/key").await), KeeperError::Unknown { .. }));
    seen.can_lose(seen.leader).unwrap_err();
    seen.can_remove(4).unwrap();
    keeper.request_remove(leader, 4).await.unwrap();
    wait_member(keeper, &nodes, 4, Presence::Absent, MINUTE).await.unwrap();

    // It has voted for another, so it was a member.
    on(old, &format!("rm -r {DATA}/logs/* {DATA}/snapshots")).await;
    has_voted(old, &format!("{DATA}/state"), 1, 5).await;
    docker_ok(&["restart", "-t", "0", old.id.as_str()]).await;
    assert!(until_refused(keeper, &nodes[0], old).await.contains(&format!("{DATA}/state")));
    on(old, &format!("rm -r {DATA}/*")).await;
    docker_ok(&["restart", "-t", "0", old.id.as_str()]).await;
    let leader = lab.leader(&nodes).await;
    add(keeper, leader, old, true).await;
    wait_caught_up(keeper, old, until_status(keeper, leader).await.last_committed, MINUTE).await.unwrap();
    assert_eq!(keeper.get(old, "/key").await.unwrap().unwrap().data, "ours");
    assert_eq!(observe(keeper, &everyone).await.unwrap().up.len(), 4);
}

/// A new machine waits longer than the few seconds after which Keeper writes down that it has no term
/// and no vote, and longer than the time after which it opens its client port without a leader. None of it is a
/// trace of another ensemble.
async fn a_joiner_may_take_its_time(version: &str) {
    let lab = Lab::new(&format!("waits-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let nodes = lab.ensemble().await;
    let joiner = lab.node(4);
    let soon =
        "<coordination_settings><startup_timeout>10000</startup_timeout></coordination_settings></keeper_server>";
    let config = config(4, &[1, 2, 3, 4], true).replace("</keeper_server>", soon);
    lab.create(&joiner, &[(CONFIG, &config)], &[], &[]).await;
    docker_ok(&["start", joiner.id.as_str()]).await;
    let status = until_status(keeper, &joiner).await;
    assert_eq!((status.role, status.server_id, status.last_committed), (MemberRole::Waiting, None, 0));
    assert!(status.version.starts_with(&format!("{version}.")) && status.reconfiguration_enabled == Some(true));
    let has_it = until_ok(async || caught_up(keeper, &joiner, 0).await).await;
    assert!(!has_it, "it has nothing of this ensemble");
    let state = on(&joiner, "find /var/lib/clickhouse -name state -size +0").await;
    assert!(!state.trim().is_empty(), "this Keeper writes no such file, so the test proves nothing");
    add(keeper, &nodes[0], &joiner, true).await;
    assert_eq!(until_status(keeper, &joiner).await.server_id, Some(4));
}

/// Write this term and this vote into the state file of a Keeper, which reads it only when it starts. The file begins with
/// a checksum of the rest.
async fn has_voted(node: &Node, file: &str, term: u64, vote: i32) {
    let sum = |bytes: &[u8]| {
        #[allow(deprecated)]
        let mut hasher = std::hash::SipHasher::new();
        hasher.write(bytes);
        hasher.finish().to_le_bytes()
    };
    let mut bytes = hex::decode(on(node, &format!("od -An -v -tx1 {file} | tr -d ' \\n'")).await.trim()).unwrap();
    assert_eq!(bytes[..8], sum(&bytes[8..]), "Keeper has changed how it writes this file");
    bytes[10..18].copy_from_slice(&term.to_le_bytes());
    bytes[18..22].copy_from_slice(&vote.to_le_bytes());
    let sum = sum(&bytes[8..]);
    bytes[..8].copy_from_slice(&sum);
    let text: String = bytes.iter().map(|byte| format!("\\x{byte:02x}")).collect();
    on(node, &format!("printf '%b' '{text}' >{file}")).await;
}

/// One that waits asks the members for their votes when they have lost their leader. It hears their term, or votes for
/// itself. That does not make it a member.
async fn a_joiner_may_have_heard_of_a_vote(version: &str) {
    let lab = Lab::new(&format!("heard-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let nodes = lab.ensemble().await;
    let ours = term(&nodes[0]).await;
    for (id, heard, vote) in [(4, ours, -1), (5, ours + 5, 5)] {
        let joiner = lab.launch(id, &[1, 2, 3, id], true).await;
        let state = format!("{DATA}/state");
        on(&joiner, &format!("until [ -s {state} ]; do sleep 0.5; done")).await;
        has_voted(&joiner, &state, heard, vote).await;
        docker_ok(&["restart", "-t", "0", joiner.id.as_str()]).await;
        // With a term above theirs, 26.12 joins only after the members have elected a leader again.
        add(keeper, lab.leader(&nodes).await, &joiner, true).await;
        let target = until_ok(async || keeper.status(lab.leader(&nodes).await).await).await.last_committed;
        wait_caught_up(keeper, &joiner, target, MINUTE).await.unwrap();
        let everyone: Vec<Node> = nodes.iter().chain([&joiner]).cloned().collect();
        assert_eq!(observe(keeper, &everyone).await.unwrap().up.len(), 4);
        keeper.request_remove(lab.leader(&nodes).await, id).await.unwrap();
        wait_member(keeper, &nodes, id, Presence::Absent, MINUTE).await.unwrap();
    }
}

/// kh writes the member list of a Keeper that goes on running. Its other settings are still those of its start.
async fn a_new_member_list_hides_no_setting(version: &str) {
    const LIST: &str = "/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-members.xml";
    const SITE: &str = "/etc/clickhouse-keeper/keeper_config.d/20-site.xml";
    let lab = Lab::new(&format!("list-{version}"), &server_image(version)).await;
    let (keeper, node) = (&*lab.keeper, lab.node(1));
    lab.create(&node, &[], &["--entrypoint", "sleep", "--cap-add", "SYS_PTRACE"], &["infinity"]).await;
    docker_ok(&["start", node.id.as_str()]).await;
    on(&node, "mkdir -p /etc/clickhouse-keeper/keeper_config.d").await;
    let site = |value: &str| {
        let setting = format!("<enable_reconfiguration>{value}</enable_reconfiguration>");
        format!("<clickhouse><keeper_server>{setting}</keeper_server></clickhouse>\n")
    };
    let enabled = async || until_status(keeper, &node).await.reconfiguration_enabled;
    for (setting, expected) in [("true", true), ("false", false)] {
        put(&node, CONFIG, &config(1, &[1], true)).await;
        put(&node, SITE, &site(setting)).await;
        start_keeper(&node).await;
        assert_eq!(enabled().await, Some(expected));
        // Without the note nobody can tell.
        put(&node, LIST, "<clickhouse/>\n").await;
        assert_eq!(enabled().await, None);
        keeper.remember_settings(&node).await.unwrap();
        assert_eq!(enabled().await, None, "it was too late for a note");
        stop_keeper(&node).await;

        start_keeper(&node).await;
        assert_eq!(enabled().await, Some(expected));
        keeper.remember_settings(&node).await.unwrap();
        put(&node, LIST, "<clickhouse> </clickhouse>\n").await;
        assert_eq!(enabled().await, Some(expected));
        // Somebody changes the setting itself, and later kh writes the next list. The process still has the old one.
        put(&node, SITE, &site(if expected { "false" } else { "true" })).await;
        keeper.remember_settings(&node).await.unwrap();
        put(&node, LIST, "<clickhouse>  </clickhouse>\n").await;
        assert_eq!(enabled().await, Some(expected));
        // A note is about one process.
        stop_keeper(&node).await;
        start_keeper(&node).await;
        assert_eq!(enabled().await, Some(!expected));
        put(&node, LIST, "<clickhouse/>\n").await;
        assert_eq!(enabled().await, None, "the note is about the process before");
        stop_keeper(&node).await;
    }
}

/// The term of the last entry in a node's log.
async fn term(node: &Node) -> u64 {
    let lgif = on(node, "exec 3<>/dev/tcp/127.0.0.1/9181; printf lgif >&3; cat <&3").await;
    lgif.lines().find_map(|line| line.strip_prefix("last_log_term\t")?.parse().ok()).unwrap()
}

/// A removed member goes on calling itself a follower. The same process must not be added again, and neither must
/// its data, which nobody can tell from that of another ensemble.
async fn a_member_returns_empty_and_restarted(version: &str) {
    let lab = Lab::new(&format!("returns-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let nodes = lab.ensemble().await;
    let leader = lab.leader(&nodes).await;
    let others: Vec<&Node> = nodes.iter().filter(|n| n.id != leader.id).collect();
    let (back, id) = (others[0], others[0].keeper_id.unwrap());
    assert!(keeper.create(leader, "/key", "ours").await.unwrap());
    keeper.request_remove(leader, id).await.unwrap();
    wait_member(keeper, std::slice::from_ref(leader), id, Presence::Absent, MINUTE).await.unwrap();

    let no = refusal(keeper.request_add(leader, &member(back), back).await);
    assert!(no.reason.contains("calls itself follower") && no.reason.contains("not started again"), "{no}");
    docker_ok(&["restart", "-t", "2", back.id.as_str()]).await;
    assert!(until_refused(keeper, leader, back).await.contains("was in an ensemble before"));
    assert_eq!(observe(keeper, &nodes).await.unwrap().members.len(), 2);

    on(back, &format!("rm -r {DATA}/*")).await;
    docker_ok(&["restart", "-t", "0", back.id.as_str()]).await;
    add(keeper, leader, back, true).await;
    wait_caught_up(keeper, back, until_status(keeper, leader).await.last_committed, MINUTE).await.unwrap();
    assert_eq!(keeper.get(back, "/key").await.unwrap().unwrap().data, "ours");
    assert_eq!(observe(keeper, &nodes).await.unwrap().up.len(), 3);
}

/// One of three goes on alone. It calls itself leader or follower for a while, and then it waits.
async fn a_member_without_a_leader_waits(version: &str) {
    let lab = Lab::new(&format!("alone-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let nodes = lab.ensemble().await;
    let leader = lab.leader(&nodes).await;
    let left = nodes.iter().find(|n| n.id != leader.id).unwrap();
    assert!(keeper.create(leader, "/key", "x").await.unwrap());
    let index = until_status(keeper, leader).await.last_committed;
    wait_caught_up(keeper, left, index, MINUTE).await.unwrap();
    for node in nodes.iter().filter(|n| n.id != left.id) {
        docker_ok(&["stop", "-t", "0", node.id.as_str()]).await;
    }
    let start = Instant::now();
    let status = loop {
        let status = until_status(keeper, left).await;
        if status.role == MemberRole::Waiting {
            break status;
        }
        assert!(start.elapsed() < MINUTE, "{status:?}");
    };
    println!("{version}: it waits after {:?}", start.elapsed());
    assert!(status.server_id.is_none() && status.last_committed >= index, "{status:?}");
    assert!(status.version.starts_with(&format!("{version}.")), "{status:?}");
    // It has everything, and still has no part in an ensemble.
    assert!(!until_ok(async || caught_up(keeper, left, index).await).await);
    let no = refusal(observe(keeper, &nodes).await);
    assert!(no.rule == "keeper-quorum" && no.reason.contains(&format!("{} has no leader", left.name)), "{no}");

    docker_ok(&["start", leader.id.as_str()]).await;
    let start = Instant::now();
    while observe(keeper, &nodes).await.map_or(0, |seen| seen.up.len()) < 2 {
        assert!(start.elapsed() < MINUTE, "the ensemble does not come back");
    }
}

/// Ask until there is an answer. A new Keeper needs a moment, and a crowded Docker host too.
async fn until_ok<T>(ask: impl AsyncFn() -> Result<T>) -> T {
    let start = Instant::now();
    loop {
        match ask().await {
            Ok(answer) => return answer,
            Err(error) => assert!(start.elapsed() < MINUTE, "{error}"),
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn until_status(keeper: &dyn Keeper, node: &Node) -> MemberStatus {
    until_ok(async || keeper.status(node).await).await
}

async fn only_a_fit_joiner_is_added(version: &str) {
    let lab = Lab::new(&format!("joiner-{version}"), &image(version)).await;
    let keeper = &*lab.keeper;
    let first = lab.launch(1, &[1], true).await;
    let before = until_status(keeper, &first).await;
    assert_eq!((before.role, before.reconfiguration_enabled), (MemberRole::Alone, Some(true)));

    // A Keeper that lists only itself leads an ensemble of its own, and would keep its data. Without `listen_host`
    // only its own node can see that.
    let stranger = lab.node(2);
    let own = config(2, &[2], true).replace("<listen_host>0.0.0.0</listen_host>", "");
    lab.create(&stranger, &[(CONFIG, &own)], &[], &[]).await;
    docker_ok(&["start", stranger.id.as_str()]).await;
    until_status(keeper, &stranger).await;
    let no = refusal(keeper.request_add(&first, &member(&stranger), &stranger).await);
    assert!(no.reason.contains("calls itself standalone"), "{no}");
    docker_ok(&["rm", "-f", "-v", stranger.id.as_str()]).await;

    // Nobody there. Keeper would say OK and drop it.
    let gone = keeper.request_add(&first, &member(&stranger), &stranger).await.unwrap_err();
    assert!(!matches!(gone, Error::Refused(_)), "{gone}");
    // A fit one, but the others do not find it: nothing listens on this port, or the name leads nowhere.
    let hidden = lab.launch(2, &[1, 2], true).await;
    let closed = Member { raft_port: 9235, ..member(&hidden) };
    until_unreachable(keeper, &first, &closed, &hidden, "Connection refused").await;
    let nameless = Node { host: "k9".into(), ..hidden.clone() };
    until_unreachable(keeper, &first, &member(&nameless), &nameless, "no address for this name: ").await;
    // The name leads to another Keeper than the one that was asked.
    let elsewhere = Node { host: "localhost".into(), ..hidden.clone() };
    let no = refusal(keeper.request_add(&first, &member(&elsewhere), &elsewhere).await);
    assert!(no.reason.contains("Keeper on localhost cannot join: it calls itself standalone"), "{no}");
    docker_ok(&["rm", "-f", "-v", hidden.id.as_str()]).await;

    // One that goes by its own file would remove the members that the file does not have.
    let stubborn = lab.launch(2, &[1, 2], false).await;
    assert!(until_refused(keeper, &first, &stubborn).await.contains("enable_reconfiguration is false"));
    put(&stubborn, CONFIG, &config(2, &[1, 2], true)).await;
    until_unreachable(keeper, &first, &member(&stubborn), &stubborn, "may have changed").await;
    docker_ok(&["rm", "-f", "-v", stubborn.id.as_str()]).await;

    // It waits to join, as a learner here, so it does not count for the quorum. It calls itself a
    // follower, unless its own file lists it as a learner.
    let learner = lab.launch(3, &[1, 3], true).await;
    let listed = lab.node(4);
    let as_learner = |id: u32, text: &str| {
        text.replace(&format!("<id>{id}</id>"), &format!("<id>{id}</id><can_become_leader>false</can_become_leader>"))
    };
    let own = as_learner(4, &config(4, &[1, 3, 4], true));
    lab.create(&listed, &[(CONFIG, &own)], &[], &[]).await;
    docker_ok(&["start", listed.id.as_str()]).await;
    let wrong_tag = Node { keeper_id: Some(5), ..learner.clone() };
    assert!(until_refused(keeper, &first, &wrong_tag).await.contains("server_id"));
    for (node, role) in [(&learner, MemberRole::Follower), (&listed, MemberRole::Observer)] {
        add(keeper, &first, node, false).await;
        let index = until_status(keeper, &first).await.last_committed;
        wait_caught_up(keeper, node, index, MINUTE).await.unwrap();
        assert_eq!(until_status(keeper, node).await.role, role);
    }
    let nodes = [first.clone(), learner.clone(), listed.clone()];
    let seen = observe(keeper, &nodes).await.unwrap();
    assert_eq!((seen.members.len(), seen.leader, seen.up.len(), seen.down.len()), (3, 1, 1, 0), "{seen:?}");
    seen.can_lose(3).unwrap();
    seen.can_lose(1).unwrap_err();
    // Its machine is a member already, also under a new id.
    for id in [3, 9] {
        let again = Node { keeper_id: Some(id), ..learner.clone() };
        let error = keeper_error(keeper.request_add(&first, &member(&again), &again).await);
        assert!(matches!(&error, KeeperError::Refused { why, .. } if why.contains("member 3 at k3 is in")), "{error}");
    }

    // One that does not know all members.
    let late = lab.launch(5, &[1, 5], true).await;
    let no = until_refused(keeper, &first, &late).await;
    assert!(no.contains("does not list the current members [3, 4]"), "{no}");
    docker_ok(&["rm", "-f", "-v", late.id.as_str()]).await;

    // The setting counts from the next start on. Until then the file does not tell. Once it is off, the
    // file also decides who is a member, so it must list everyone.
    put(&first, CONFIG, &as_learner(3, &as_learner(4, &config(1, &[1, 3, 4], false)))).await;
    assert_eq!(until_status(keeper, &first).await.reconfiguration_enabled, None);
    docker_ok(&["restart", first.id.as_str()]).await;
    assert_eq!(until_status(keeper, &first).await.reconfiguration_enabled, Some(false));
    let error = keeper_error(keeper.request_remove(&first, 3).await);
    assert!(matches!(&error, KeeperError::Refused { why, .. } if why.contains("enable_reconfiguration")), "{error}");
    let ids: Vec<u32> = keeper.members(&first).await.unwrap().iter().map(|m| m.id).collect();
    assert_eq!(ids.len(), 3, "{ids:?}");

    // With a file that knows only itself, Keeper removes the others.
    put(&first, CONFIG, &config(1, &[1], false)).await;
    docker_ok(&["restart", first.id.as_str()]).await;
    until_status(keeper, &first).await;
    for id in [3, 4] {
        wait_member(keeper, std::slice::from_ref(&first), id, Presence::Absent, MINUTE).await.unwrap();
    }
}

/// Run something as root in a node.
async fn on(node: &Node, script: &str) -> String {
    docker_ok(&["exec", node.id.as_str(), "bash", "-c", script]).await
}

/// Start a Keeper as the user that owns its data. Keeper refuses to run as another one.
async fn start_keeper(node: &Node) {
    let start =
        "cd / && exec clickhouse-keeper --config=/etc/clickhouse-keeper/keeper_config.xml >>/tmp/keeper.log 2>&1";
    let port = "KEEPER_PORT=9444";
    let [plain, literal, unclear] = ["PLAIN=door-key-2", "LITERAL=door<key&3", "UNCLEAR=door&amp;key"];
    let environment = ["-e", port, "-e", plain, "-e", literal, "-e", unclear];
    let user = ["exec", "-d", "-u", "clickhouse"];
    docker_ok(&[&user[..], &environment, &[node.id.as_str(), "bash", "-c", start]].concat()).await;
}

async fn stop_keeper(node: &Node) {
    on(node, "pkill -x clickhouse-keep; while pgrep -x clickhouse-keep; do sleep 0.2; done").await;
}

/// The server's package on a node: Keeper on another port, then with TLS, client certificate and
/// password only, then inside the server.
async fn settings_come_from_the_node(version: &str) {
    // The client of 26.3 takes them only as arguments, which everybody can read.
    let takes_secrets = version != "26.3";
    const EXTRA: &str = "/etc/clickhouse-keeper/keeper_config.d/20-site.xml";
    const SERVER_CONFIG: &str = "/etc/clickhouse-server/config.xml";
    const SECRETS: [&str; 3] = ["door-key-1", "kh:s3cret'word", "door"];
    let lab = Lab::new(&format!("settings-{version}"), &server_image(version)).await;
    let (keeper, node) = (&*lab.keeper, lab.node(1));
    // Root on a real machine can read the environment and the folder of another user's process.
    lab.create(&node, &[], &["--entrypoint", "sleep", "--cap-add", "SYS_PTRACE"], &["infinity"]).await;
    docker_ok(&["start", node.id.as_str()]).await;
    on(&node, "mkdir -p /etc/clickhouse-keeper/keeper_config.d /certs").await;
    put(&node, CONFIG, &config(1, &[1], true)).await;

    let error = keeper_error(keeper.status(&node).await);
    assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains("process is running")), "{error}");

    let site = |inside: &str| format!("<?xml version=\"1.0\"?>\n<clickhouse>{inside}</clickhouse>\n");
    let port = "<!-- <keeper_server><tcp_port>1</tcp_port></keeper_server> -->
        <listen_host replace=\"1\">127.0.0.1</listen_host>
        <keeper_server><!-- not <b>9181</b> --><tcp_port>9333<!-- here --></tcp_port></keeper_server>";
    put(&node, EXTRA, &site(port)).await;
    start_keeper(&node).await;
    assert_eq!(until_status(keeper, &node).await.role, MemberRole::Alone);
    assert_eq!(keeper.members(&node).await.unwrap(), [member(&node)]);
    // One that hangs is asked one word, and not every one in turn.
    on(&node, "pkill -STOP -x clickhouse-keep").await;
    let start = Instant::now();
    let error = keeper_error(keeper.status(&node).await);
    assert!(start.elapsed() < Duration::from_secs(20), "{:?}", start.elapsed());
    assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains("no answer within")), "{error}");
    on(&node, "pkill -CONT -x clickhouse-keep").await;
    // The same through the other name of the client.
    on(&node, "rm /usr/bin/clickhouse-keeper-client").await;
    assert_eq!(keeper.members(&node).await.unwrap().len(), 1);
    assert_eq!(until_status(keeper, &node).await.server_id, Some(1));
    // keeper-client follows links of the machine on some versions, and would write to /srv/key.
    on(&node, "ln -s /srv /link").await;
    let error = keeper_error(keeper.create(&node, "/link/key", "x").await);
    assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains("symbolic link")), "{error}");
    stop_keeper(&node).await;

    // From here on every start of the client leaves its arguments behind.
    let spy = "#!/bin/bash\nprintf '%s\\n' \"$@\" >>/tmp/arguments\nexec clickhouse keeper-client \"$@\"\n";
    put(&node, "/usr/bin/clickhouse-keeper-client", spy).await;
    on(
        &node,
        "chmod +x /usr/bin/clickhouse-keeper-client; cd /certs
        openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 2 -subj /CN=test-ca
        openssl req -newkey rsa:2048 -nodes -keyout node.key -out node.csr -subj /CN=k1
        openssl x509 -req -in node.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out node.crt -days 2
        chown -R clickhouse /certs",
    )
    .await;
    let certificate =
        "<certificateFile>/certs/node.crt</certificateFile><privateKeyFile>/certs/node.key</privateKeyFile>
        <caConfig>/certs/ca.crt</caConfig>";
    let secure = |password: &str, identity: &str| {
        site(&format!(
            "<keeper_server><tcp_port remove=\"1\"/><tcp_port_secure>9281</tcp_port_secure>{password}</keeper_server>
            <openSSL><server>{certificate}<verificationMode>strict</verificationMode></server>
            <client>{certificate}</client></openSSL>{identity}"
        ))
    };
    let restart = async |text: &str| {
        stop_keeper(&node).await;
        put(&node, EXTRA, text).await;
        start_keeper(&node).await;
        assert_eq!(until_status(keeper, &node).await.role, MemberRole::Alone);
    };
    let [password, identity, _] = SECRETS;
    let password = format!("<client_password>{password}</client_password>");
    let identity = format!("<zookeeper><identity>{identity}</identity></zookeeper>");
    if takes_secrets {
        restart(&secure(&password, &identity)).await;
    } else {
        restart(&secure(&password, "")).await;
        let error = keeper_error(keeper.members(&node).await).to_string();
        assert!(error.contains("asks for a password"), "{error}");
        restart(&secure("", &identity)).await;
    }
    assert_eq!(keeper.members(&node).await.unwrap().len(), 1);
    assert!(keeper.create(&node, "/a/b", "one").await.unwrap());
    assert!(keeper.set(&node, "/a/b", "two", 0).await.unwrap());
    let found = Some(Versioned { data: "two".into(), version: 1 });
    assert_eq!(keeper.get(&node, "/a/b").await.unwrap(), found);
    // Whoever has no identity cannot read what was written with one.
    restart(&secure("", "")).await;
    let without = keeper.get(&node, "/a/b").await;
    if takes_secrets {
        let error = keeper_error(without);
        assert!(matches!(&error, KeeperError::Refused { why, .. } if why.contains("identity")), "{error}");
    } else {
        assert_eq!(without.unwrap(), found);
    }

    // From the environment of the process, with characters that XML must hide, and a hash, which is no
    // password that can be sent. Before 26.12 Keeper does not start with such characters in its
    // environment.
    let hash = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
    let environment = if version == "26.12" { "LITERAL" } else { "PLAIN" };
    for (password, usable) in [
        (&*format!("<client_password from_env=\"{environment}\"/>"), takes_secrets),
        ("<client_password><![CDATA[a<b&c]]></client_password>", takes_secrets),
        (&format!("<client_password_sha256_hex>{hash}</client_password_sha256_hex>"), false),
    ] {
        restart(&site(&format!("<keeper_server><tcp_port from_env='KEEPER_PORT'/>{password}</keeper_server>"))).await;
        let members = keeper.members(&node).await;
        if usable {
            assert_eq!(members.unwrap().len(), 1);
        } else {
            let error = keeper_error(members).to_string();
            assert!(error.contains("asks for a password"), "{error}");
        }
    }
    // Versions differ in what this one means.
    restart(&site("<keeper_server><client_password from_env=\"UNCLEAR\"/></keeper_server>")).await;
    let error = keeper_error(keeper.members(&node).await);
    assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains("environment variable")), "{error}");
    let arguments = on(&node, "cat /tmp/arguments").await;
    assert!(arguments.contains("/a/b") && !SECRETS.iter().any(|s| arguments.contains(s)), "{arguments}");
    assert_eq!(on(&node, "ls -d /tmp/tmp.* 2>/dev/null | wc -l").await.trim(), "0", "a file with secrets stays behind");

    // What cannot be read is an error, not a guess at 9181.
    restart(&site("")).await;
    put(&node, EXTRA, &site("<keeper_server><tcp_port incl=\"there\"/></keeper_server>")).await;
    let error = keeper_error(keeper.status(&node).await);
    assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains("from another file")), "{error}");
    stop_keeper(&node).await;
    on(&node, "rm -r /var/lib/clickhouse/*").await;

    // A server without Keeper in it, and Keeper next to it.
    let server = ["exec", "-d", "-u", "clickhouse", node.id.as_str(), "clickhouse-server", "-C", SERVER_CONFIG];
    docker_ok(&server).await;
    on(&node, "until pgrep -f '^clickhouse-server'; do sleep 0.1; done").await;
    let error = keeper_error(keeper.status(&node).await);
    assert!(matches!(&error, KeeperError::Unreachable { why, .. } if why.contains("no Keeper port")), "{error}");
    on(&node, &format!("rm {EXTRA}")).await;
    start_keeper(&node).await;
    assert_eq!(until_status(keeper, &node).await.role, MemberRole::Alone);
    assert_eq!(keeper.members(&node).await.unwrap(), [member(&node)]);
    let gone = "while pgrep '^clickhouse-' >/dev/null; do sleep 0.2; done";
    on(&node, &format!("pkill '^clickhouse-'; {gone}; rm -r /etc/clickhouse-keeper /var/lib/clickhouse/*")).await;

    // Keeper inside the server.
    put(&node, "/etc/clickhouse-server/config.d/keeper.xml", &config(1, &[1], true).replace("9181", "9666")).await;
    docker_ok(&server).await;
    assert_eq!(until_status(keeper, &node).await.reconfiguration_enabled, Some(true));
    assert_eq!(keeper.members(&node).await.unwrap(), [member(&node)]);
}

/// Keeper has several settings for the place of its data, and defaults that depend on the program.
async fn old_data_is_found_where_keeper_has_it(version: &str) {
    const SERVER_CONFIG: &str = "/etc/clickhouse-server/config.d/keeper.xml";
    let lab = Lab::new(&format!("place-{version}"), &server_image(version)).await;
    let (keeper, first, node) = (&*lab.keeper, lab.node(1), lab.node(4));
    // Root on a real machine can read the environment and the folder of another user's process.
    let machine = ["--entrypoint", "sleep", "--cap-add", "SYS_PTRACE"];
    for node in [&first, &node] {
        lab.create(node, &[], &machine, &["infinity"]).await;
        docker_ok(&["start", node.id.as_str()]).await;
        let folders = "/etc/clickhouse-keeper /srv/k /var/lib/clickhouse-keeper /var/lib/clickhouse";
        on(node, &format!("mkdir -p {folders}; chown -R clickhouse {folders}")).await;
    }
    put(&first, CONFIG, &config(1, &[1], true)).await;
    start_keeper(&first).await;
    until_status(keeper, &first).await;
    // One that waits to join does not react to a polite request.
    let stop = "pkill -9 '^clickhouse-'; while pgrep '^clickhouse-' >/dev/null; do sleep 0.2; done";
    let folders =
        "<log_storage_path>srv/k/c/l</log_storage_path><snapshot_storage_path>srv/k/d/s</snapshot_storage_path>";
    for (server, path, storage, place) in [
        (false, "", "", "/var/lib/clickhouse-keeper"),
        (false, "<path>/srv/k/a/</path>", "", "/srv/k/a"),
        (false, "", "<storage_path>/srv/k/b</storage_path>", "/srv/k/b"),
        // Relative to the folder it was started in.
        (false, "", folders, "/srv/k"),
        (true, "", "", "/var/lib/clickhouse/coordination"),
    ] {
        let restart = async || {
            on(&node, stop).await;
            let text = config(4, &[1, 4], true).replace(STORAGE, storage);
            let text = text.replace("<keeper_server>", &format!("{path}<keeper_server>"));
            put(&node, if server { SERVER_CONFIG } else { CONFIG }, &text).await;
            if server {
                let run = ["clickhouse-server", "-C", "/etc/clickhouse-server/config.xml"];
                docker_ok(&[&["exec", "-d", "-u", "clickhouse", node.id.as_str()][..], &run].concat()).await;
            } else {
                start_keeper(&node).await;
            }
        };
        on(&node, &format!("{stop}; rm -rf /srv/k/* /var/lib/clickhouse-keeper/* /var/lib/clickhouse/*")).await;
        restart().await;
        // Without a log it is still starting, or its data is elsewhere.
        let started = "until (exec 3<>/dev/tcp/127.0.0.1/9234) 2>/dev/null; do sleep 0.1; done";
        on(&node, &format!("{started}; find {place} -name 'changelog_*' -delete")).await;
        until_unreachable(keeper, &first, &member(&node), &node, "there is no log").await;
        restart().await;
        add(keeper, &first, &node, true).await;
        wait_caught_up(keeper, &node, 1, MINUTE).await.unwrap();
        let asked = keeper.request_remove(&first, 4).await;
        let left = wait_member(keeper, std::slice::from_ref(&first), 4, Presence::Absent, MINUTE).await;
        left.unwrap_or_else(|error| panic!("{asked:?}, {error}"));
        restart().await;
        let no = until_refused(keeper, &first, &node).await;
        assert!(no.contains(&format!("{place}/")) && no.contains("changelog_1_"), "{no}");
        // Without its log and snapshots there is still its last vote.
        on(&node, &format!("{stop}; find {place} -type f ! -name state -delete")).await;
        let state = on(&node, &format!("find {place} -name state")).await;
        has_voted(&node, state.trim(), 1, 1).await;
        restart().await;
        let no = until_refused(keeper, &first, &node).await;
        assert!(no.contains(&format!("{place}/")) && no.contains("/state"), "{no}");
    }
}

/// EC2 nodes run Amazon Linux: gawk instead of the awks above, and only the `clickhouse` binary here.
async fn the_script_runs_on_amazon_linux(version: &str) {
    let image = format!("kh-test-keeper-al2023:{version}");
    let recipe = format!(
        "FROM amazonlinux:2023\nCOPY --from=clickhouse/clickhouse-server:{version} /usr/bin/clickhouse /usr/bin/\n\
         RUN mkdir -p /etc/clickhouse-keeper/keeper_config.d /var/lib/clickhouse\n"
    );
    let built = docker(&["build", "-q", "-t", &image, "-"], &recipe).await;
    assert!(built.status.success(), "{}", String::from_utf8_lossy(&built.stderr));
    let lab = Lab::new(&format!("amazon-{version}"), &image).await;
    let (keeper, node) = (&*lab.keeper, lab.node(1));
    let site = "<clickhouse><keeper_server><tcp_port>9333</tcp_port></keeper_server></clickhouse>";
    let files = [(CONFIG, &*config(1, &[1], true)), ("/etc/clickhouse-keeper/keeper_config.d/site.xml", site)];
    lab.create(&node, &files, &[], &["clickhouse", "keeper", "--config", CONFIG]).await;
    docker_ok(&["start", node.id.as_str()]).await;
    let status = until_status(keeper, &node).await;
    assert_eq!((status.role, status.reconfiguration_enabled), (MemberRole::Alone, Some(true)));
    assert_eq!(keeper.members(&node).await.unwrap(), [member(&node)]);
    let awkward = "it's \\ a\t\"test\"\nversion = 9\n日本";
    assert!(keeper.create(&node, "/deep/er/key", awkward).await.unwrap());
    assert!(!keeper.create(&node, "/deep/er/key", "other").await.unwrap());
    let found = keeper.get(&node, "/deep/er/key").await.unwrap();
    assert_eq!(found, Some(Versioned { data: awkward.into(), version: 0 }));
}
