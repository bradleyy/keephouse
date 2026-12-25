//! A real Keeper ensemble in containers keeps the contract, and the simulated one falls into the same
//! traps at the same places.
//!
//! The containers are the reference: when a test here fails, the simulator or the contract is wrong.

#![allow(clippy::unwrap_used)]

use std::process::{Output as Finished, Stdio};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::cloud::{Cloud, LaunchRequest};
use keephouse_core::error::{Error, Refusal, Result};
use keephouse_core::keeper::{Keeper, Member, MemberRole, MemberStatus, Versioned};
use keephouse_core::sql::literal;
use keephouse_core::{Node, NodeId, tags};
use keephouse_testkit::{SimCluster, contract};
use tokio::process::Command;
use tokio::time::Instant;

/// The versions that keephouse supports, and the two between which a stuck leader changed its words.
const VERSIONS: [&str; 5] = ["26.3.84.3", "26.8.74.6", "26.10.39.10", "26.11.29.11", "26.12.5.12"];

async fn docker(args: &[&str]) -> Finished {
    let child = Command::new("docker").args(args).stdin(Stdio::null()).kill_on_drop(true).output();
    child.await.unwrap()
}

async fn docker_ok(args: &[&str]) -> String {
    let done = docker(args).await;
    assert!(done.status.success(), "docker {args:?}: {}", String::from_utf8_lossy(&done.stderr));
    String::from_utf8(done.stdout).unwrap()
}

/// An ensemble of `k1` to `k3`, and `k4`, which lists the others and has not been started.
struct Real {
    prefix: String,
    version: String,
    nodes: Vec<Node>,
    /// Whether `request_add` asks the new node first, as every implementation of the trait must.
    checks_joiners: bool,
}

impl Real {
    async fn start(what: &str, version: &str) -> Self {
        let prefix = format!("kh-test-testkit-{what}-{version}-{}-", std::process::id());
        let sim = SimCluster::shape(1, 1).version(version).build();
        let node = |id: u32| {
            let (name, host) = (format!("k{id}"), format!("k{id}.sim"));
            Node { id: NodeId::new(format!("{prefix}{name}")), keeper_id: Some(id), name, host, ..sim.node("k1") }
        };
        let nodes = (1..=4).map(node).collect();
        let real = Self { prefix, version: version.into(), nodes, checks_joiners: true };
        docker_ok(&["network", "create", &format!("{}net", real.prefix)]).await;
        futures_util::future::join_all(real.nodes.iter().map(|node| real.create(node, version))).await;
        futures_util::future::join_all(real.nodes[..3].iter().map(|node| real.up(node))).await;
        for _ in 0..120 {
            if let Ok(members) = real.members(&real.nodes[0]).await
                && members.len() == 3
            {
                return real;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("no ensemble: {}", docker_ok(&["logs", "--tail", "30", real.nodes[0].id.as_str()]).await);
    }

    async fn create(&self, node: &Node, version: &str) {
        let id = node.keeper_id.unwrap();
        let peers: String = (1..=3)
            .chain((id > 3).then_some(id))
            .map(|n| format!("<server><id>{n}</id><hostname>k{n}.sim</hostname><port>9234</port></server>"))
            .collect();
        let config = format!(
            "<clickhouse><logger><level>information</level><console>1</console></logger>\
             <listen_host>0.0.0.0</listen_host><keeper_server><tcp_port>9181</tcp_port><server_id>{id}</server_id>\
             <storage_path>/var/lib/clickhouse-keeper</storage_path>\
             <enable_reconfiguration>true</enable_reconfiguration>\
             <raft_configuration>{peers}</raft_configuration></keeper_server></clickhouse>"
        );
        // The newest image has shell tools only with this suffix.
        let suffix = if version.starts_with("26.12.") { "-ubuntu" } else { "" };
        let image = format!("clickhouse/clickhouse-server:{version}{suffix}");
        let network = format!("{}net", self.prefix);
        let name = node.id.as_str();
        docker_ok(&[
            "create",
            "--name",
            name,
            "--network",
            &network,
            "--network-alias",
            &node.host,
            "--memory=1500m",
            "--cpus=2",
            "--entrypoint",
            "clickhouse-keeper",
            &image,
            "--config-file=/etc/keeper.xml",
        ])
        .await;
        let local = format!("{}/{name}.xml", env!("CARGO_TARGET_TMPDIR"));
        std::fs::write(&local, config).unwrap();
        docker_ok(&["cp", "-q", &local, &format!("{name}:/etc/keeper.xml")]).await;
        std::fs::remove_file(&local).unwrap();
    }

    async fn bash(&self, node: &Node, script: &str) -> Finished {
        docker(&["exec", node.id.as_str(), "timeout", "20", "bash", "-c", script]).await
    }

    async fn four_letters(&self, node: &Node, command: &str) -> Result<String> {
        let done = self.bash(node, &format!("exec 3<>/dev/tcp/localhost/9181; printf {command} >&3; cat <&3")).await;
        let text = String::from_utf8_lossy(&done.stdout).into_owned();
        if text.is_empty() {
            let stderr = String::from_utf8_lossy(&done.stderr).into_owned();
            return Err(Error::Exec { node: node.name.clone(), status: done.status.to_string(), stderr });
        }
        Ok(text)
    }

    /// Whether this process is new. One that waits to join has an empty log, no snapshot, and has voted for nobody.
    async fn check_joiner(&self, member: &Member, joiner: &Node) -> Result<()> {
        let refused = |why: String| Err(Refusal::new("keeper-joiner", format!("{}: {why}", joiner.name)).into());
        if joiner.keeper_id != Some(member.id) || joiner.host != member.host {
            return refused(format!("it is not member {} at {}", member.id, member.host));
        }
        match self.status(joiner).await.map(|status| status.role) {
            Ok(MemberRole::Waiting) => {}
            Ok(role) => return refused(format!("it says {role:?}")),
            // Its client port is closed for three minutes.
            Err(error) if error.to_string().contains("refused") => {}
            Err(error) => return Err(error),
        }
        let look =
            "cd /var/lib/clickhouse-keeper && find logs snapshots -type f -size +0 && od -An -tx1 -j10 -N12 state";
        let done = self.bash(joiner, look).await;
        let (seen, vote) = (String::from_utf8_lossy(&done.stdout), "00 00 00 00 00 00 00 00 ff ff ff ff");
        if seen.trim().is_empty() || seen.trim() == vote { Ok(()) } else { refused(format!("it has data: {seen}")) }
    }

    /// The client exits with 0 when Keeper answers with an error.
    async fn client(&self, via: &Node, command: &str) -> Result<String> {
        let client = ["clickhouse-keeper-client", "-h", "localhost", "-p", "9181", "-q", command];
        // A client that hangs gives up after this. On a busy machine an answer can take 10 seconds.
        let args: Vec<_> = ["exec", via.id.as_str(), "timeout", "40"].into_iter().chain(client).collect();
        let done = docker(&args).await;
        let stderr = String::from_utf8_lossy(&done.stderr).trim().to_owned();
        if done.status.success() && stderr.is_empty() {
            return Ok(String::from_utf8(done.stdout).unwrap());
        }
        Err(Error::Exec { node: via.name.clone(), status: done.status.to_string(), stderr })
    }
}

impl Drop for Real {
    fn drop(&mut self) {
        let docker = |args: &[&str]| std::process::Command::new("docker").args(args).output();
        for node in &self.nodes {
            let _ = docker(&["rm", "-f", "-v", node.id.as_str()]);
        }
        let _ = docker(&["network", "rm", &format!("{}net", self.prefix)]);
    }
}

/// `Ok(false)` for the given Keeper error, and the error for any other.
fn unless(result: Result<String>, expected: &[&str]) -> Result<bool> {
    match result {
        Ok(_) => Ok(true),
        Err(Error::Exec { stderr, .. }) if expected.iter().any(|e| stderr.contains(e)) => Ok(false),
        Err(error) => Err(error),
    }
}

#[async_trait]
impl Keeper for Real {
    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        let text = self.client(via, "get '/keeper/config'").await?;
        let member = |line: &str| {
            let (id, rest) = line.strip_prefix("server.")?.split_once('=')?;
            let mut rest = rest.split(';');
            let (host, port) = rest.next()?.rsplit_once(':')?;
            let votes = rest.next()? == "participant";
            Some(Member { id: id.parse().ok()?, host: host.into(), raft_port: port.parse().ok()?, votes })
        };
        Ok(text.lines().map(|line| member(line).unwrap_or_else(|| panic!("{line}"))).collect())
    }

    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        let mntr = self.four_letters(node, "mntr").await?;
        let find = |text: &str, key: &str| text.lines().find_map(|l| Some(l.strip_prefix(key)?.trim().to_owned()));
        let role = match find(&mntr, "zk_server_state\t").as_deref() {
            Some("leader") => MemberRole::Leader,
            Some("follower") => MemberRole::Follower,
            Some("observer") => MemberRole::Observer,
            Some("standalone") => MemberRole::Alone,
            _ if mntr.contains("This instance is not currently serving requests") => MemberRole::Waiting,
            other => panic!("{other:?} in {mntr}"),
        };
        let (lgif, conf) = (self.four_letters(node, "lgif").await?, self.four_letters(node, "conf").await?);
        Ok(MemberStatus {
            server_id: find(&conf, "server_id=").map(|id| id.parse().unwrap()),
            role,
            last_committed: find(&lgif, "last_committed_log_idx\t").unwrap().parse().unwrap(),
            version: self.version.clone(),
            reconfiguration_enabled: None,
        })
    }

    async fn request_add(&self, via: &Node, member: &Member, joiner: &Node) -> Result<()> {
        if self.checks_joiners {
            self.check_joiner(member, joiner).await?;
        }
        let kind = if member.votes { "participant" } else { "learner" };
        let line = format!("server.{}={}:{};{kind}", member.id, member.host, member.raft_port);
        self.client(via, &format!("reconfig add {}", literal(&line))).await.map(drop)
    }

    async fn request_remove(&self, via: &Node, id: u32) -> Result<()> {
        self.client(via, &format!("reconfig remove '{id}'")).await.map(drop)
    }

    async fn request_leadership(&self, node: &Node) -> Result<()> {
        self.four_letters(node, "rqld").await.map(drop)
    }

    async fn get(&self, via: &Node, path: &str) -> Result<Option<Versioned>> {
        let path = literal(path);
        let data = match self.client(via, &format!("get {path}")).await {
            Err(Error::Exec { stderr, .. }) if stderr.contains("node doesn't exist") => return Ok(None),
            read => read?.strip_suffix('\n').unwrap().to_owned(),
        };
        let stat = self.client(via, &format!("get_stat {path}")).await?;
        let version = stat.lines().find_map(|l| l.strip_prefix("version = ")).unwrap().trim().parse().unwrap();
        Ok(Some(Versioned { data, version }))
    }

    async fn create(&self, via: &Node, path: &str, data: &str) -> Result<bool> {
        for (at, _) in path.match_indices('/').filter(|(at, _)| *at > 0) {
            // The client does not take an empty string.
            unless(self.client(via, &format!("create {} 'parent'", literal(&path[..at]))).await, &["Node exists"])?;
        }
        let create = format!("create {} {}", literal(path), literal(data));
        unless(self.client(via, &create).await, &["Node exists"])
    }

    async fn set(&self, via: &Node, path: &str, data: &str, version: i64) -> Result<bool> {
        let set = format!("set {} {} {version}", literal(path), literal(data));
        unless(self.client(via, &set).await, &["Bad version", "No node"])
    }

    async fn remove(&self, via: &Node, path: &str, version: i64) -> Result<bool> {
        let rm = format!("rm {} {version}", literal(path));
        unless(self.client(via, &rm).await, &["Bad version", "No node"])
    }
}

/// An ensemble whose processes a test can start and stop.
#[async_trait]
trait Lab: Keeper {
    async fn up(&self, node: &Node);
    async fn down(&self, node: &Node);
}

#[async_trait]
impl Lab for Real {
    async fn up(&self, node: &Node) {
        docker_ok(&["start", node.id.as_str()]).await;
    }
    async fn down(&self, node: &Node) {
        let done = docker(&["kill", node.id.as_str()]).await;
        let stderr = String::from_utf8_lossy(&done.stderr);
        // It may have died by itself.
        assert!(done.status.success() || stderr.contains("is not running"), "{stderr}");
    }
}

#[async_trait]
impl Lab for SimCluster {
    async fn up(&self, node: &Node) {
        self.with(|s| {
            s.machine_mut(node.id.as_str()).services.insert("clickhouse-keeper".into(), true);
            s.start_machine(node.id.as_str());
        });
    }
    async fn down(&self, node: &Node) {
        self.with(|s| s.stop_machine(node.id.as_str()));
    }
}

async fn sim(version: &str) -> (SimCluster, Vec<Node>) {
    let sim = SimCluster::shape(1, 1).version(version).build();
    let tags = [(tags::NAME, "k4"), (tags::HOST, "k4.sim"), (tags::KEEPER_ID, "4")];
    let request = LaunchRequest {
        like: sim.node("k1").id,
        name: "k4".into(),
        tags: tags.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: "k4".into(),
    };
    let joiner = sim.launch(&request).await.unwrap();
    sim.point_name("k4.sim", &joiner.id).await.unwrap();
    sim.with(|s| s.stop_machine("k4"));
    let nodes = ["k1", "k2", "k3", "k4"].map(|name| sim.node(name)).into();
    (sim, nodes)
}

/// How long to look on where nothing should happen.
const QUIET: Duration = Duration::from_secs(15);

/// How long to wait for what should happen. A lost leader alone takes 10 seconds.
const PATIENCE: Duration = Duration::from_secs(120);

/// Walks into every trap that the research found, and writes down what can be seen. Nobody checks the joiners, so
/// that Keeper's own answers show.
async fn walk(lab: &dyn Lab, nodes: &[Node]) -> Vec<String> {
    let mut seen = Vec::new();
    let ids = async |via: &Node| match lab.members(via).await {
        Ok(members) => {
            let mut ids: Vec<_> = members.iter().map(|m| m.id).collect();
            ids.sort_unstable();
            format!("{ids:?}")
        }
        Err(_) => "no answer".into(),
    };
    let role = async |node: &Node| match lab.status(node).await {
        Ok(status) => format!("{:?}", status.role),
        Err(_) => "no answer".into(),
    };
    let quiet = || tokio::time::sleep(QUIET);
    let member =
        |node: &Node| Member { id: node.keeper_id.unwrap(), host: node.host.clone(), raft_port: 9234, votes: true };
    macro_rules! note {
        ($($what:tt)*) => { seen.push(format!($($what)*)) };
    }
    // What does not come to pass in time shows in the next note.
    macro_rules! wait_for {
        ($done:expr) => {
            let end = Instant::now() + PATIENCE;
            while !$done && Instant::now() < end {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
    }
    // Without this the rest would depend on an election.
    let lead = async |node: &Node| {
        let started = Instant::now();
        let mut is_restarted = false;
        while role(node).await != "Leader" {
            // On a busy machine, 26.3 once said "Sent leadership request" for 28 minutes, and none of them reached
            // either of two leaders, while the ensemble was well. After a restart the first one did.
            if started.elapsed() > PATIENCE && !is_restarted {
                lab.down(node).await;
                lab.up(node).await;
                is_restarted = true;
            }
            assert!(started.elapsed() < 3 * PATIENCE, "{} does not become the leader", node.name);
            let _ = lab.request_leadership(node).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    let [k1, k2, k3, k4] = nodes else { panic!() };

    for lost in [[k2, k3], [k1, k3]] {
        lead(k1).await;
        let left = if lost[0].id == k1.id { k2 } else { k1 };
        for node in lost {
            lab.down(node).await;
        }
        wait_for!(ids(left).await == "no answer");
        quiet().await;
        note!("only {} is left: members {}, it says {}", left.name, ids(left).await, role(left).await);
        for node in lost {
            lab.up(node).await;
        }
        wait_for!(ids(left).await == "[1, 2, 3]");
        note!("all are back: members {}", ids(left).await);
    }
    lead(k1).await;

    note!("versions: created {:?}", lab.create(k1, "/walk/key", "a").await.unwrap());
    for version in 0..3 {
        note!("set at {version}: {:?}", lab.set(k2, "/walk/key", &format!("b{version}"), version).await.unwrap());
    }
    let key = async |via: &Node| {
        let key = lab.get(via, "/walk/key").await.unwrap().unwrap();
        format!("{} at {}", key.data, key.version)
    };
    note!("then {}", key(k1).await);
    note!("removed {:?}", lab.remove(k1, "/walk/key", 3).await.unwrap());
    note!("created again {:?}", lab.create(k1, "/walk/key", "c").await.unwrap());
    note!("a deleted key starts over: {}", key(k1).await);
    note!("a key with children: {}", lab.remove(k1, "/walk", 0).await.is_ok());

    note!("add before the joiner listens: {}", lab.request_add(k1, &member(k4), k4).await.is_ok());
    quiet().await;
    note!("members {}", ids(k1).await);
    lab.up(k4).await;
    quiet().await;
    note!("the joiner listens now: members {}, it says {}", ids(k1).await, role(k4).await);
    note!("add again: {}", lab.request_add(k1, &member(k4), k4).await.is_ok());
    wait_for!(ids(k1).await == "[1, 2, 3, 4]" && role(k4).await == "Follower");
    note!("members {}, it says {}", ids(k1).await, role(k4).await);
    note!("add a third time: {}", lab.request_add(k1, &member(k4), k4).await.is_ok());

    note!("remove k2: {}", lab.request_remove(k1, 2).await.is_ok());
    wait_for!(ids(k1).await == "[1, 3, 4]");
    quiet().await;
    let before = lab.status(k2).await.map(|s| s.last_committed).unwrap_or_default();
    lab.set(k1, "/walk/key", "d", 0).await.unwrap();
    let after = lab.status(k2).await.map(|s| s.last_committed).unwrap_or_default();
    note!("members {}, k2 says {} and moves on: {}", ids(k1).await, role(k2).await, after > before);
    note!("k2 lists {}, reads: {}", ids(k2).await, lab.get(k2, "/walk/key").await.is_ok());

    lab.down(k1).await;
    wait_for!(role(k3).await == "Leader" || role(k4).await == "Leader");
    let leaders = [role(k3).await, role(k4).await].iter().filter(|r| *r == "Leader").count();
    note!("the leader is lost: {leaders} other leads, members {}", ids(k3).await);
    note!("nothing is lost: {}", key(k3).await);
    lab.up(k1).await;
    wait_for!(role(k1).await == "Follower");
    note!("it is back and says {}", role(k1).await);

    lead(k3).await;
    lab.down(k4).await;
    quiet().await;
    note!("k4 is lost: members {}", ids(k3).await);
    note!("remove the live k1: {}", lab.request_remove(k3, 1).await.is_ok());
    wait_for!(ids(k3).await == "no answer");
    note!("members {}, k3 says {}, k1 says {}", ids(k3).await, role(k3).await, role(k1).await);
    note!("set: {}", lab.set(k3, "/walk/key", "e", 1).await.is_ok());
    lab.up(k4).await;
    wait_for!(ids(k3).await == "[3, 4]");
    note!("k4 is back: members {}", ids(k3).await);

    lab.down(k4).await;
    wait_for!(ids(k3).await == "no answer");
    note!("k4 is lost again: members {}, k3 says {}", ids(k3).await, role(k3).await);
    lab.up(k4).await;
    wait_for!(ids(k3).await == "[3, 4]");
    note!("k4 is back again: {}", key(k3).await);

    lab.down(k1).await;
    lab.up(k1).await;
    quiet().await;
    note!("k1, removed and restarted: lists {}, says {}", ids(k1).await, role(k1).await);
    note!("add k1 again: {}", lab.request_add(k3, &member(k1), k1).await.is_ok());
    wait_for!(ids(k3).await == "[1, 3, 4]" && role(k1).await == "Follower");
    note!("members {}, k1 says {}", ids(k3).await, role(k1).await);
    note!("add a used host: {}", lab.request_add(k3, &Member { id: 9, ..member(k4) }, k4).await.is_ok());
    note!("add a used id: {}", lab.request_add(k3, &Member { id: 4, ..member(k2) }, k2).await.is_ok());

    // Three requests without a wait in between.
    let removed = lab.request_remove(k3, 1).await.is_ok();
    let removed_again = lab.request_remove(k3, 1).await.is_ok();
    let added = lab.request_add(k3, &member(k1), k1).await.is_ok();
    note!("remove k1: {removed}, again at once: {removed_again}, add it at once: {added}");
    quiet().await;
    note!("members {}, k1 says {}", ids(k3).await, role(k1).await);
    lab.down(k1).await;
    lab.up(k1).await;
    wait_for!(role(k1).await == "Follower");
    note!("k1 is restarted and says {}", role(k1).await);

    lead(k3).await;
    note!("remove the leader: {}", lab.request_remove(k3, 3).await.is_ok());
    wait_for!(ids(k4).await == "[1, 4]");
    note!("members {}, k3 says {}", ids(k4).await, role(k3).await);
    seen
}

async fn real_ensemble_keeps_the_contract(version: &str) {
    let real = Real::start("contract", version).await;
    contract::keeper::all(&real, &real.nodes[..3]).await;
    real.up(&real.nodes[3]).await;
    contract::keeper::membership(&real, &real.nodes[..3], &real.nodes[3]).await;
    // One of the three is no member any more, so the joiner is left without a majority.
    for node in &real.nodes[..3] {
        real.down(node).await;
    }
    contract::keeper::a_member_without_a_leader_waits(&real, &real.nodes[3]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_3_keeps_the_contract() {
    real_ensemble_keeps_the_contract(VERSIONS[0]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_8_keeps_the_contract() {
    real_ensemble_keeps_the_contract(VERSIONS[1]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_12_keeps_the_contract() {
    real_ensemble_keeps_the_contract(VERSIONS[4]).await;
}

/// What the real ones showed on the walk.
fn recorded(version: &str) -> String {
    // The newest version counts the member that was just removed as a follower, because it still answers.
    let stuck_leader = if version.starts_with("26.12.") { "Leader" } else { "Alone" };
    // This version aborts when it is added again without a restart in between.
    let added_again = if version.starts_with("26.3.") { "no answer" } else { "Follower" };
    format!(
        "only k1 is left: members no answer, it says Waiting\n\
         all are back: members [1, 2, 3]\n\
         only k2 is left: members no answer, it says Waiting\n\
         all are back: members [1, 2, 3]\n\
         versions: created true\n\
         set at 0: true\n\
         set at 1: true\n\
         set at 2: true\n\
         then b2 at 3\n\
         removed true\n\
         created again true\n\
         a deleted key starts over: c at 0\n\
         a key with children: false\n\
         add before the joiner listens: true\n\
         members [1, 2, 3]\n\
         the joiner listens now: members [1, 2, 3], it says no answer\n\
         add again: true\n\
         members [1, 2, 3, 4], it says Follower\n\
         add a third time: false\n\
         remove k2: true\n\
         members [1, 3, 4], k2 says Follower and moves on: false\n\
         k2 lists no answer, reads: false\n\
         the leader is lost: 1 other leads, members [1, 3, 4]\n\
         nothing is lost: d at 1\n\
         it is back and says Follower\n\
         k4 is lost: members [1, 3, 4]\n\
         remove the live k1: true\n\
         members no answer, k3 says {stuck_leader}, k1 says Follower\n\
         set: false\n\
         k4 is back: members [3, 4]\n\
         k4 is lost again: members no answer, k3 says Alone\n\
         k4 is back again: d at 1\n\
         k1, removed and restarted: lists no answer, says no answer\n\
         add k1 again: true\n\
         members [1, 3, 4], k1 says Follower\n\
         add a used host: false\n\
         add a used id: false\n\
         remove k1: true, again at once: false, add it at once: true\n\
         members [1, 3, 4], k1 says {added_again}\n\
         k1 is restarted and says Follower\n\
         remove the leader: true\n\
         members [1, 4], k3 says Follower"
    )
}

fn assert_as_recorded(version: &str, seen: &[String]) {
    let differences: Vec<_> = recorded(version)
        .lines()
        .zip(seen)
        .filter(|(recorded, seen)| recorded != seen)
        .map(|(recorded, seen)| format!("recorded: {recorded}\n    seen: {seen}"))
        .collect();
    assert_eq!(recorded(version).lines().count(), seen.len());
    assert!(differences.is_empty(), "{version}\n{}", differences.join("\n"));
}

async fn real_walk(version: &str) {
    let mut real = Real::start("walk", version).await;
    real.checks_joiners = false;
    let seen = walk(&real, &real.nodes).await;
    assert_as_recorded(version, &seen);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_3_has_the_recorded_traps() {
    real_walk(VERSIONS[0]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_8_has_the_recorded_traps() {
    real_walk(VERSIONS[1]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_10_has_the_recorded_traps() {
    real_walk(VERSIONS[2]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_11_has_the_recorded_traps() {
    real_walk(VERSIONS[3]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn keeper_26_12_has_the_recorded_traps() {
    real_walk(VERSIONS[4]).await;
}

#[tokio::test(start_paused = true)]
async fn the_simulator_has_the_recorded_traps() {
    for version in VERSIONS {
        let (sim, nodes) = sim(version).await;
        sim.with(|s| s.checks_joiners = false);
        assert_as_recorded(version, &walk(&sim, &nodes).await);
    }
}
