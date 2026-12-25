//! Commands that change a cluster, from the command line through keephouse-ops down to a simulated cluster.

#![allow(clippy::unwrap_used)]

mod common;
#[path = "common/harness.rs"]
mod harness;
mod library;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use harness::{Kh, Ran, keyboard};
use keephouse_cli::backend::{Backend, Change, Live, Prepared, Target};
use keephouse_cli::operations::Operations;
use keephouse_cli::reach::Reach;
use keephouse_core::event::{Event, EventSink};
use keephouse_core::lease::{LEASE_TTL, Lock, lock_path};
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Rows;
use keephouse_core::{Error, ExitCode, NodeState, Phase, Result, Role, tags};
use keephouse_testkit::state::Machine;
use keephouse_testkit::{Call, CrashPoint, Fault, Kind, On, SimCluster};
use library::{begin, bucket, cluster, observe, roll, steps, testing};
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;

const SIM: &str = "
[clusters.sim]
provider = \"aws\"
region = \"eu-west-1\"
clickhouse_cluster = \"sim\"
backups = \"s3://bucket/x\"
new_nodes = { interserver_password = \"/a\", cluster_secret = \"/b\" }

[clusters.elsewhere]
provider = \"aws\"
clickhouse_cluster = \"sim\"
";

const IN_DOCKER: &str = "[clusters.sim]\nprovider = \"docker\"\nclickhouse_cluster = \"sim\"\n";

fn on(sim: &SimCluster) -> Operations {
    let OpCx { cloud, exec, sql, keeper, .. } = sim.op_cx();
    Operations { reach: Some(Reach { cloud, exec, sql, keeper }), ..Operations::default() }
}

/// An operation begins by the clock of this computer, and its disks are made by that of the simulator, which stands
/// still while nobody waits.
async fn a_second_later() {
    tokio::time::advance(Duration::from_secs(1)).await;
}

async fn kh(sim: &SimCluster, line: &str) -> Ran {
    a_second_later().await;
    Kh { config: SIM, ..Kh::new(&on(sim)) }.run(&format!("{line} --cluster sim")).await
}

async fn done(sim: &SimCluster, line: &str) -> Ran {
    let ran = kh(sim, line).await;
    assert_done(sim, line, &ran);
    ran
}

fn assert_done(sim: &SimCluster, line: &str, ran: &Ran) {
    assert_eq!(ran.code, ExitCode::Ok, "{line}\n{}", story(ran, sim));
    sim.journal().assert_all_answered();
    assert!(lock(sim).is_none(), "the next command would have to wait after `{line}`: {:?}", lock(sim));
}

/// Who has the lock, by what stands in Keeper.
fn lock(sim: &SimCluster) -> Option<String> {
    let key = sim.with(|state| state.keeper.keys.get(&lock_path("sim")).cloned())?;
    (Lock::read(&key.data) != Lock::Free).then_some(key.data)
}

/// Whether a call is more than a look.
fn is_change(call: &Call) -> bool {
    match call.kind {
        Kind::Topology | Kind::Traffic | Kind::MirrorBlockers | Kind::Query => false,
        Kind::KeeperMembers | Kind::KeeperStatus | Kind::KeeperGet => false,
        Kind::Run => {
            let looks = ["look ", "ask ", "read ", "compare ", "packages: list", "packages: is-"];
            !looks.iter().any(|verb| call.text.starts_with(verb))
        }
        _ => true,
    }
}

fn changes(sim: &SimCluster) -> Vec<String> {
    sim.journal().0.iter().filter(|call| is_change(call)).map(ToString::to_string).collect()
}

fn servers() -> SimCluster {
    cluster(SimCluster::shape(1, 3).separate_keepers(3))
}

/// Servers and Keepers of the old version, from packages.
fn from_packages() -> SimCluster {
    roll::learn(cluster(SimCluster::shape(1, 3).separate_keepers(3).version(roll::OLD)))
}

/// An upgrade has been here, and nobody has finished it.
fn upgraded() -> SimCluster {
    let sim = from_packages();
    roll::upgraded(&sim);
    sim
}

fn local_disks() -> SimCluster {
    cluster(SimCluster::shape(1, 3).separate_keepers(3).local_disks())
}

fn both_roles() -> SimCluster {
    cluster(SimCluster::shape(1, 3))
}

fn with_a_bucket() -> SimCluster {
    let sim = bucket::with_bucket(2, 2);
    library::without_migrations(&sim);
    sim
}

/// An operation has begun on the first server and nobody will finish it.
fn half_done() -> SimCluster {
    let sim = servers();
    sim.with(|state| {
        let machine = state.machine_mut("s1r1");
        machine.tags.extend([
            (tags::OP_ID.into(), "restart:clickhouse:0193e4a0000070008000000000000001".into()),
            (tags::OP_PHASE.into(), "retiring".into()),
        ]);
        machine.in_traffic = false;
    });
    sim
}

/// Names of the nodes that are in service, with a mark on those that are not finished.
fn nodes(sim: &SimCluster) -> Vec<String> {
    sim.with(|state| {
        let live = state.machines.iter().filter(|machine| machine.state != NodeState::Terminated);
        let name = |node: keephouse_core::Node| {
            let is_done = node.phase == Phase::Active && node.operation.is_none() && node.state == NodeState::Running;
            format!("{}{}", node.name, if is_done { "" } else { "!" })
        };
        let mut names: Vec<_> = live.map(|machine| name(machine.node())).collect();
        names.sort();
        names
    })
}

fn backups(sim: &SimCluster) -> Vec<String> {
    bucket::world(sim, |world| {
        let entries = world.objects.keys().filter_map(|key| key.strip_prefix("catalogue/")?.strip_suffix(".json"));
        entries.map(ToOwned::to_owned).collect()
    })
}

/// Two full backups and an incremental one between them, for clusters of two shards with two replicas.
struct Stock {
    objects: BTreeMap<String, String>,
    saved: BTreeMap<String, bucket::Saved>,
    /// The oldest first.
    names: [String; 3],
}

impl Stock {
    async fn make() -> Self {
        let sim = with_a_bucket();
        for line in ["backup create --yes", "backup create --incremental --yes", "backup create --yes"] {
            done(&sim, line).await;
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
        let (objects, saved) = bucket::world(&sim, |world| (world.objects.clone(), world.saved.clone()));
        Self { objects, saved, names: backups(&sim).try_into().unwrap() }
    }

    fn cluster(&self) -> SimCluster {
        let sim = with_a_bucket();
        bucket::world(&sim, |world| (world.objects, world.saved) = (self.objects.clone(), self.saved.clone()));
        sim
    }

    /// The same after every table has been lost.
    fn after_a_loss(&self) -> SimCluster {
        let sim = self.cluster();
        sim.with(|state| {
            for machine in &mut state.machines {
                machine.clickhouse.databases.clear();
            }
            state.keeper.replicas.clear();
        });
        sim
    }
}

/// How many parts of `app.events` a server has.
fn parts(sim: &SimCluster, node: &str) -> usize {
    sim.with(|state| state.machine(node).table("app.events").map_or(0, |table| table.parts.len()))
}

/// One command, the cluster for it, and what the cluster is like afterwards.
struct Case {
    build: fn(&Stock) -> SimCluster,
    /// `{full}` is the name of a backup.
    line: &'static str,
    /// The name to type when a step cannot be undone.
    confirm: Option<&'static str>,
    is_done: fn(&SimCluster) -> bool,
}

impl Case {
    fn line(&self, stock: &Stock) -> String {
        self.line.replace("{full}", &stock.names[0])
    }

    /// With the consent that it needs.
    fn agreed(&self, stock: &Stock) -> String {
        let confirm = self.confirm.map(|name| format!(" --confirm {name}")).unwrap_or_default();
        format!("{} --yes{confirm}", self.line(stock))
    }
}

const CASES: [Case; 18] = [
    Case {
        build: |_| servers(),
        line: "node add --shard 1",
        confirm: None,
        is_done: |sim| nodes(sim) == ["k1", "k2", "k3", "s1r1", "s1r2", "s1r3", "s1r4"] && parts(sim, "s1r4") == 5,
    },
    Case {
        build: |_| servers(),
        line: "node add --keeper",
        confirm: None,
        is_done: |sim| nodes(sim) == ["k1", "k2", "k3", "k4", "s1r1", "s1r2", "s1r3"],
    },
    Case {
        build: |_| both_roles(),
        line: "node add --keeper --shard 1",
        confirm: None,
        is_done: |sim| nodes(sim) == ["s1r1", "s1r2", "s1r3", "s1r4"] && sim.node("s1r4").keeper_id.is_some(),
    },
    // The disk moves to a new machine, and the name stays.
    Case { build: |_| servers(), line: "node replace s1r1", confirm: Some("s1r1"), is_done: is_moved },
    // The operator may give an id, also when the machine is gone by the second run.
    Case { build: |_| servers(), line: "node replace i-0001", confirm: Some("s1r1"), is_done: is_moved },
    // The disk goes with the machine, so another replica takes the place.
    Case {
        build: |_| local_disks(),
        line: "node replace s1r1",
        confirm: Some("s1r1"),
        is_done: |sim| nodes(sim) == ["k1", "k2", "k3", "s1r2", "s1r3", "s1r4"] && parts(sim, "s1r4") == 5,
    },
    Case { build: |_| servers(), line: "node remove s1r1", confirm: Some("s1r1"), is_done: is_removed },
    Case { build: |_| servers(), line: "node remove i-0001", confirm: Some("s1r1"), is_done: is_removed },
    Case {
        build: |_| half_done(),
        line: "abandon",
        confirm: None,
        is_done: |sim| {
            nodes(sim) == ["k1", "k2", "k3", "s1r1", "s1r2", "s1r3"]
                && sim.with(|state| state.machine("s1r1").in_traffic)
        },
    },
    // A run that died after its last step leaves a whole backup, and the next one makes another.
    Case {
        build: |_| with_a_bucket(),
        line: "backup create",
        confirm: None,
        is_done: |sim| [1, 2].contains(&backups(sim).len()),
    },
    Case {
        build: Stock::after_a_loss,
        line: "backup restore {full}",
        confirm: None,
        is_done: |sim| ["s1r1", "s1r2", "s2r1", "s2r2"].iter().all(|node| parts(sim, node) == 3),
    },
    // The incremental one goes with the full one that it needs.
    Case {
        build: Stock::cluster,
        line: "backup prune --keep 1",
        confirm: Some("sim"),
        is_done: |sim| backups(sim).len() == 1,
    },
    Case { build: |_| from_packages(), line: "restart", confirm: None, is_done: |sim| restarted(sim) == SERVERS },
    Case {
        build: |_| from_packages(),
        line: "restart --node s1r2",
        confirm: None,
        is_done: |sim| restarted(sim) == ["s1r2"],
    },
    Case {
        build: |_| from_packages(),
        line: "restart --keeper",
        confirm: None,
        is_done: |sim| restarted(sim) == KEEPERS,
    },
    // The newest of the line.
    Case {
        build: |_| from_packages(),
        line: "upgrade 26.8",
        confirm: None,
        is_done: |sim| restarted(sim) == SERVERS && of_version(sim, roll::NEW) == SERVERS && pinned(sim) == SERVERS,
    },
    // No step of the last two destroys anything, and yet there is no way back.
    Case {
        build: |_| upgraded(),
        line: "upgrade 26.8.74.6 --keeper",
        confirm: Some("sim"),
        is_done: |sim| restarted(sim) == KEEPERS && of_version(sim, roll::NEW).len() == 6,
    },
    Case {
        build: |_| upgraded(),
        line: "upgrade --finish",
        confirm: Some("sim"),
        is_done: |sim| restarted(sim) == SERVERS && pinned(sim) == [""; 0],
    },
];

const KEEPERS: [&str; 3] = ["k1", "k2", "k3"];
const SERVERS: [&str; 3] = ["s1r1", "s1r2", "s1r3"];

/// The nodes that are true for `is_so`, by name.
fn which(sim: &SimCluster, is_so: impl Fn(&Machine) -> bool) -> Vec<String> {
    sim.with(|state| state.machines.iter().filter(|m| is_so(m)).map(|m| m.name().to_owned()).collect())
}

/// The nodes that keephouse has stopped, if everything is in service again.
fn restarted(sim: &SimCluster) -> Vec<String> {
    let is_whole = |m: &Machine| {
        m.services.keys().all(|unit| m.runs(unit))
            && m.in_traffic == m.has_role(Role::Server)
            && m.node().operation.is_none()
    };
    if which(sim, is_whole).len() < 6 {
        return vec![];
    }
    let units = ["clickhouse-server", "clickhouse-keeper"].map(|unit| format!("/run/keephouse/{unit}.stopped-by"));
    which(sim, |m| units.iter().any(|note| roll::file(m, note).is_some_and(|note| note.starts_with("stopped "))))
}

fn of_version(sim: &SimCluster, version: &str) -> Vec<String> {
    which(sim, |m| m.clickhouse.version == version)
}

fn pinned(sim: &SimCluster) -> Vec<String> {
    which(sim, |m| roll::file(m, roll::PIN).is_some())
}

fn is_moved(sim: &SimCluster) -> bool {
    let disk = |id: &str| sim.with(|state| state.machines.iter().any(|m| m.is_live() && m.disks[0].id == id));
    nodes(sim) == ["k1", "k2", "k3", "s1r1", "s1r2", "s1r3"]
        && sim.node("s1r1").id.as_str() != "i-0001"
        && disk("vol-0001")
}

fn is_removed(sim: &SimCluster) -> bool {
    let is_forgotten = sim.with(|state| state.keeper.replicas.values().all(|replicas| !replicas.contains("s1r1")));
    nodes(sim) == ["k1", "k2", "k3", "s1r2", "s1r3"] && is_forgotten
}

/// What a failed test needs to be understood: the end of the journal, without the long texts of the statements.
fn story(ran: &Ran, sim: &SimCluster) -> String {
    let calls = sim.journal().0;
    let last = calls[calls.len().saturating_sub(20)..].iter();
    let last: Vec<String> = last.map(|call| call.to_string().chars().take(160).collect()).collect();
    format!("{}{}\nnodes: {:?}\n{}", ran.out, ran.err, nodes(sim), last.join("\n"))
}

#[tokio::test(start_paused = true)]
async fn each_command_does_its_work() {
    let stock = Stock::make().await;
    for case in &CASES {
        let (sim, line) = ((case.build)(&stock), case.agreed(&stock));
        let ran = done(&sim, &line).await;
        assert!((case.is_done)(&sim), "{line}: {}", story(&ran, &sim));
        assert!(ran.out.ends_with("All steps are done.\n"), "{line}: {}", ran.out);
        assert_eq!(ran.err, "", "{line}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_plan_changes_nothing_and_takes_no_lock() {
    let stock = Stock::make().await;
    for case in &CASES {
        let sim = (case.build)(&stock);
        // Somebody else works on the cluster, and does not mind.
        let other = sim.locked_cx("other").await.unwrap();
        let held = lock(&sim);
        sim.clear_journal();
        let line = format!("{} --plan", case.line(&stock));
        let ran = kh(&sim, &line).await;
        assert_eq!(ran.code, ExitCode::Ok, "{line}: {}", story(&ran, &sim));
        assert!(ran.out.ends_with("Only the plan was asked for. Nothing was changed.\n"), "{line}: {}", ran.out);
        assert_eq!(changes(&sim), [""; 0], "{line}");
        assert_eq!(lock(&sim), held, "{line}");
        other.lease.release().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn nothing_runs_that_nobody_agreed_to() {
    let stock = Stock::make().await;
    for case in &CASES {
        let line = case.line(&stock);
        // A step that cannot be undone needs the name as well.
        let half = case.confirm.map(|_| format!("{line} --yes"));
        for line in [Some(line), half].into_iter().flatten() {
            let sim = (case.build)(&stock);
            let ran = kh(&sim, &line).await;
            assert_eq!(ran.code, ExitCode::Refused, "{line}: {}", story(&ran, &sim));
            assert_eq!(changes(&sim), [""; 0], "{line}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn only_one_command_at_a_time() {
    let stock = Stock::make().await;
    for case in &CASES {
        let (sim, line) = ((case.build)(&stock), case.agreed(&stock));
        let other = sim.locked_cx("other").await.unwrap();
        let alive = tokio::spawn(async move {
            loop {
                other.lease.renew("a step").await.unwrap();
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
        let ran = kh(&sim, &line).await;
        assert_eq!(ran.code, ExitCode::Locked, "{line}: {}", story(&ran, &sim));
        assert!(!(case.is_done)(&sim), "{line}");
        assert!(lock(&sim).is_some_and(|lock| lock.contains("other")), "{line}");
        assert!(ran.err.contains("other"), "it says who has the lock: {}", ran.err);
        alive.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn json_is_one_object_for_each_line() {
    let stock = Stock::make().await;
    for case in &CASES {
        let (sim, line) = ((case.build)(&stock), format!("{} --json", case.agreed(&stock)));
        let ran = done(&sim, &line).await;
        let lines: Vec<Value> = ran.out.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(lines[0]["event"], "plan", "{line}");
        assert_eq!(lines.last().unwrap()["event"], "plan-finished", "{line}");
        let of = |event: &str| lines.iter().filter(|line| line["event"] == event).count();
        assert_eq!(of("step-started"), of("step-finished"), "{line}");
        assert!(of("step-finished") > 0 && of("step-failed") == 0, "{line}: {}", ran.out);
        assert!((case.is_done)(&sim), "{line}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_command_that_was_killed_anywhere_goes_on() {
    kill_everywhere(&CASES[..12]).await;
}

#[tokio::test(start_paused = true)]
async fn a_restart_that_was_killed_anywhere_goes_on() {
    kill_everywhere(&CASES[12..15]).await;
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_that_was_killed_anywhere_goes_on() {
    kill_everywhere(&CASES[15..]).await;
}

/// The state of a cluster is another one only after a call that changes something, so these are the moments to die.
#[allow(clippy::print_stdout, reason = "it is shown when the test fails, and says at which call")]
async fn kill_everywhere(cases: &[Case]) {
    let stock = Stock::make().await;
    for case in cases {
        let line = case.agreed(&stock);
        let whole = (case.build)(&stock);
        done(&whole, &line).await;
        let calls = whole.journal().0;
        let moments: Vec<_> = (1..=calls.len()).filter(|call| is_change(&calls[call - 1])).collect();
        assert!(moments.len() > 3, "{line}: {moments:?}");
        for kill in [CrashPoint::Before, CrashPoint::After] {
            for &call in &moments {
                let sim = (case.build)(&stock);
                let before = sim.with(|state| state.machines.len());
                let (cluster, line) = (sim.clone(), &line);
                println!("{line}, killed at {:?}", kill(call));
                let ended = sim.run_until(kill(call), |sim| async move { kh(&sim, line).await }).await;
                // Somebody who does not know how the last run ended looks first. A lock that nobody gave back is
                // something left to do, but not for `abandon`, which says that there is nothing to give up.
                let is_open = lock(&cluster).is_some() && case.line != "abandon";
                if is_open || !(case.is_done)(&cluster) {
                    let ended = ended.map(|ran| story(&ran, &cluster));
                    assert!(ended.is_none(), "it ended and left something to do: {}", ended.unwrap());
                    if case.line.starts_with("upgrade 26.8") {
                        go_on_upgrading(&cluster, line).await;
                    } else {
                        done(&cluster, line).await;
                    }
                }
                assert!((case.is_done)(&cluster), "{:?}", nodes(&cluster));
                let launched = sim.with(|state| state.machines.len()) - before;
                assert!(launched <= 1, "{launched} machines were launched");
            }
        }
    }
}

/// An upgrade treats the node that an earlier run was at in its own way: it goes first, or gets a step more. When the
/// provider shows only after the plan was read which node that is, there is a step that nobody has seen, and nothing may
/// run.
async fn go_on_upgrading(sim: &SimCluster, line: &str) {
    let before = changes(sim).len();
    let ran = kh(sim, line).await;
    if ran.code != ExitCode::Refused {
        return assert_done(sim, line, &ran);
    }
    assert!(ran.err.contains("[plan-changed]") && ran.err.contains("Run the command again"), "{}", story(&ran, sim));
    let since = changes(sim).split_off(before);
    assert!(since.iter().all(|change| change.contains(" keeper_")), "more than the lock was touched: {since:?}");
    assert!(lock(sim).is_none(), "{:?}", lock(sim));
    done(sim, line).await;
}

/// The provider forgets a machine an hour after it is gone. Whoever gave its id gives it again.
#[tokio::test(start_paused = true)]
async fn an_id_that_the_provider_has_forgotten_still_finds_the_replacement() {
    let line = "node replace i-0001 --yes --confirm s1r1";
    let whole = servers();
    done(&whole, line).await;
    let gone = whole.journal().0.iter().position(|call| call.kind == Kind::Terminate).unwrap() + 1;
    let sim = servers();
    let cluster = sim.clone();
    let ended = sim.run_until(CrashPoint::After(gone), |sim| async move { kh(&sim, line).await }).await;
    assert!(ended.is_none());
    tokio::time::sleep(Duration::from_secs(3600)).await;
    cluster.with(|state| state.machines.retain(Machine::is_live));
    assert!(!is_moved(&cluster), "nothing was left to do");
    let ran = done(&cluster, line).await;
    assert!(is_moved(&cluster), "{}", story(&ran, &cluster));
}

/// Presses Ctrl-C when a run has started so many steps.
struct Impatient {
    inner: Operations,
    keyboard: UnboundedSender<()>,
    steps: usize,
}

struct Counting {
    inner: Arc<dyn EventSink>,
    keyboard: UnboundedSender<()>,
    left: AtomicUsize,
}

impl EventSink for Counting {
    fn emit(&self, event: Event) {
        let started = matches!(event, Event::StepStarted { .. });
        self.inner.emit(event);
        if started && self.left.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.keyboard.send(()).unwrap();
        }
    }
}

#[async_trait]
impl Backend for Impatient {
    async fn prepare(&self, target: &Target, change: &Change, live: Live) -> Result<Prepared> {
        self.inner.prepare(target, change, live).await
    }

    async fn begin(&self, target: &Target, change: &Change, shown: &Prepared, live: Live) -> Result<Prepared> {
        let Self { inner, keyboard, steps } = self;
        let events = Counting { inner: live.events, keyboard: keyboard.clone(), left: (*steps).into() };
        inner.begin(target, change, shown, Live { events: Arc::new(events), ..live }).await
    }
}

#[tokio::test(start_paused = true)]
async fn ctrl_c_stops_between_steps_and_the_same_command_goes_on() {
    let stock = Stock::make().await;
    for case in &CASES {
        let line = case.agreed(&stock);
        let mut stopped = 0;
        for steps in 1.. {
            let sim = (case.build)(&stock);
            let (keyboard, signals) = keyboard();
            let backend = Impatient { inner: on(&sim), keyboard, steps };
            a_second_later().await;
            let kh = Kh { config: SIM, signals, ..Kh::new(&backend) };
            let ran = kh.run_to_the_last_word(&format!("{line} --cluster sim")).await;
            assert!(lock(&sim).is_none(), "{line}: {}", story(&ran, &sim));
            if ran.code == ExitCode::Ok {
                break;
            }
            assert_eq!(ran.code, ExitCode::Resumable, "{line}, step {steps}: {}", story(&ran, &sim));
            assert!(ran.err.contains("run the same command again"), "{line}: {}", ran.err);
            assert!(!(case.is_done)(&sim), "{line}: there is nothing left to go on with");
            stopped += 1;
            let ran = done(&sim, &line).await;
            assert!((case.is_done)(&sim), "{line}, step {steps}: {}", story(&ran, &sim));
        }
        // One that has a single step ends with it.
        assert!(stopped > 0 || line.starts_with("backup prune"), "{line} never stopped");
    }
}

/// A lock that a dead run has left is only taken after a minute, and nobody has to sit through that.
#[tokio::test(start_paused = true)]
async fn ctrl_c_ends_the_wait_for_a_dead_run() {
    let stock = Stock::make().await;
    for case in &CASES {
        let (sim, line) = ((case.build)(&stock), case.agreed(&stock));
        sim.locked_cx("dead").await.unwrap();
        let before = changes(&sim);
        a_second_later().await;
        let (backend, (keyboard, signals)) = (on(&sim), keyboard());
        let kh = Kh { config: SIM, signals, ..Kh::new(&backend) };
        let line_in_sim = format!("{line} --cluster sim");
        let start = tokio::time::Instant::now();
        let press = async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            keyboard.send(()).unwrap();
        };
        let (ran, ()) = tokio::join!(kh.run_to_the_last_word(&line_in_sim), press);
        let waited = start.elapsed();
        assert!(waited < LEASE_TTL, "{line}: {waited:?}: {}", story(&ran, &sim));
        assert_eq!(ran.code, ExitCode::Failure, "nothing has begun: {line}: {}", story(&ran, &sim));
        assert!(ran.err.ends_with("stopped on request. Nothing was changed\n"), "{line}: {}", ran.err);
        assert!(lock(&sim).is_some_and(|lock| lock.contains("dead")), "{line}");
        assert_eq!(changes(&sim), before, "{line}");
        done(&sim, &line).await;
        assert!((case.is_done)(&sim), "{line}");
    }
}

/// The machine of the first replica runs and answers nobody. The others have found another Keeper by now.
fn silent_replica() -> SimCluster {
    let sim = local_disks();
    sim.with(|state| state.machine_mut("s1r1").reachable = false);
    testing::set(&sim, "s1r2", "uses", "s1r3");
    sim
}

/// The machine of the first replica is off, and rows for it wait on another server.
fn rows_for_a_dead_replica() -> SimCluster {
    let sim = servers();
    testing::set(&sim, "s1r2", "pending", "distributed app.to_it");
    testing::set(&sim, "s1r2", "queued", "default@s1r1%2Esim:9000");
    sim.with(|state| state.stop_machine("s1r1"));
    sim
}

/// The flags that a refusal names, with their values.
fn flags(refusal: &str) -> Vec<String> {
    let words: Vec<_> = refusal.split_whitespace().map(|word| word.trim_end_matches(['.', ','])).collect();
    let value = |at: usize| words.get(at + 1).filter(|next| next.parse::<u32>().is_ok());
    let flags = words.iter().enumerate().filter(|(_, word)| word.starts_with("--"));
    flags.map(|(at, flag)| value(at).map_or_else(|| (*flag).to_owned(), |value| format!("{flag} {value}"))).collect()
}

/// Whoever is refused reads why, with the flag for it, and with that flag it works.
#[tokio::test(start_paused = true)]
async fn a_refusal_names_the_flag_and_the_flag_works() {
    type Build = fn(&Stock) -> SimCluster;
    let stock = Stock::make().await;
    let restore = format!("backup restore {}", stock.names[0]);
    let cases: [(Build, &str, &str, &[&str]); 9] = [
        (|_| upgraded(), "upgrade 26.3", "", &["--downgrade"]),
        (
            |_| {
                let sim = from_packages();
                sim.with(|state| state.add_local_table("s1r1", "app.local", 7));
                sim
            },
            "restart",
            "",
            &["--accept-outage"],
        ),
        (
            |_| {
                let sim = local_disks();
                sim.with(|state| state.add_local_table("s1r1", "app.local", 7));
                sim
            },
            "node replace s1r1",
            "s1r1",
            &["--accept-unreplicated-loss"],
        ),
        (
            |_| {
                let sim = local_disks();
                sim.with(|state| state.terminate_machine("s1r1"));
                testing::set(&sim, "s1r2", "parts-of-s1r1", "all_9_9_0");
                sim
            },
            "node replace s1r1",
            "s1r1",
            &["--accept-lost-parts 1"],
        ),
        (|_| silent_replica(), "node replace s1r1", "s1r1", &["--accept-unknown-parts"]),
        (
            |_| {
                let sim = servers();
                sim.with(|state| state.add_local_table("s1r1", "app.local", 7));
                sim
            },
            "node remove s1r1",
            "s1r1",
            &["--accept-unreplicated-loss"],
        ),
        (|_| rows_for_a_dead_replica(), "node remove s1r1", "s1r1", &["--accept-unknown-parts"]),
        (Stock::cluster, &restore, "", &["--into-tables-with-rows"]),
        (Stock::after_a_loss, &restore, "", &[]),
    ];
    for (build, line, confirm, wanted) in cases {
        let sim = build(&stock);
        let confirm = if confirm.is_empty() { String::new() } else { format!(" --confirm {confirm}") };
        let mut line = format!("{line} --yes{confirm}");
        let mut given = Vec::new();
        let ran = loop {
            let ran = kh(&sim, &line).await;
            if ran.code == ExitCode::Ok || given.len() > 3 {
                break ran;
            }
            assert!([ExitCode::Refused, ExitCode::Resumable].contains(&ran.code), "{line}: {}", story(&ran, &sim));
            assert!(ran.err.contains("Fix: "), "{line}: {}", ran.err);
            let new: Vec<_> = flags(&ran.err).into_iter().filter(|flag| !given.contains(flag)).collect();
            assert!(!new.is_empty(), "{line}: nothing says how to go on\n{}", story(&ran, &sim));
            line = format!("{line} {}", new[0]);
            given.push(new[0].clone());
        };
        assert_eq!(ran.code, ExitCode::Ok, "{line}: {}", story(&ran, &sim));
        given.sort();
        assert_eq!(given, wanted, "{line}");
    }
}

/// The new version refuses the configuration of one server. The code says whether anything has changed by then.
#[tokio::test(start_paused = true)]
async fn a_refusal_on_the_way_has_another_code_than_one_at_the_start() {
    for (line, server, code) in [
        ("restart --yes", "s1r1", ExitCode::Refused),
        // The packages are on the first server then.
        ("upgrade 26.8.74.6 --yes", "s1r2", ExitCode::Resumable),
    ] {
        let sim = from_packages();
        testing::set(&sim, server, "trial", "refused Unknown setting\n");
        let ran = kh(&sim, line).await;
        assert_eq!(ran.code, code, "{line}: {}", story(&ran, &sim));
        assert!(ran.err.contains("[configuration-refused]") && ran.err.contains("Unknown setting"), "{}", ran.err);
        let goes_on = ran.err.contains("Earlier steps are done. Fix this, then run the same command again.");
        assert_eq!(goes_on, code == ExitCode::Resumable, "{line}: {}", ran.err);
        assert!(restarted(&sim).is_empty() && lock(&sim).is_none(), "{line}");
        testing::set(&sim, server, "trial", "");
        done(&sim, line).await;
    }
}

/// The operation that is in the way can be given up, as the refusal says.
#[tokio::test(start_paused = true)]
async fn an_operation_that_nobody_finishes_is_given_up() {
    let sim = half_done();
    let line = "node replace s1r2 --yes --confirm s1r2";
    let ran = kh(&sim, line).await;
    assert_eq!(ran.code, ExitCode::Refused, "{}", story(&ran, &sim));
    assert!(
        ran.err.contains("restart:clickhouse:0193e4a0000070008000000000000001 on s1r1 is not finished"),
        "{}",
        ran.err
    );
    assert!(ran.err.contains("give it up with `kh abandon`"), "{}", ran.err);
    assert_eq!(changes(&sim), [""; 0]);
    done(&sim, "abandon --yes").await;
    done(&sim, line).await;

    let ran = kh(&sim, "abandon --yes").await;
    assert_eq!(ran.code, ExitCode::Refused);
    assert!(ran.err.contains("nothing-to-abandon"), "{}", ran.err);
}

/// A machine of an unfinished `kh node add` is not for `kh abandon`, and the refusal says what is.
#[tokio::test(start_paused = true)]
async fn a_half_made_node_is_removed() {
    let sim = servers();
    let (keyboard, signals) = keyboard();
    let backend = Impatient { inner: on(&sim), keyboard, steps: 2 };
    a_second_later().await;
    let ran = Kh { config: SIM, signals, ..Kh::new(&backend) }.run("node add --shard 1 --yes --cluster sim").await;
    assert_eq!(ran.code, ExitCode::Resumable, "{}", story(&ran, &sim));

    let ran = kh(&sim, "abandon --yes").await;
    assert_eq!(ran.code, ExitCode::Refused, "{}", story(&ran, &sim));
    assert!(ran.err.contains("half-made") && ran.err.contains("`kh node remove s1r4`"), "{}", ran.err);
    done(&sim, "node remove s1r4 --yes --confirm s1r4").await;
    assert_eq!(nodes(&sim), ["k1", "k2", "k3", "s1r1", "s1r2", "s1r3"]);
}

/// Answers for the table that has the lock of the migrations.
fn migrations(sim: &SimCluster, answer: impl Fn() -> Result<Rows> + Send + Sync + 'static) {
    sim.on_sql("SELECT scope, max(seq) AS last, ... FROM keephouse.migrations GROUP BY scope", move |_, _| answer());
}

fn migration(last: u64, state: &str) -> Rows {
    let lock = json!({ "event": "locked", "format": 1, "place": "deploy-7", "ttl_ms": 60_000 }).to_string();
    let columns = ["scope", "last", "is_held", "detail"].map(Into::into).into();
    Rows { columns, rows: vec![vec![json!("shop"), json!(last), json!(u8::from(state == "locked")), json!(lock)]] }
}

#[tokio::test(start_paused = true)]
async fn nothing_changes_while_a_migration_runs() {
    let line = "node add --keeper --yes";
    let sim = servers();
    let signs_of_life = AtomicUsize::new(1);
    migrations(&sim, move || Ok(migration(signs_of_life.fetch_add(1, Ordering::SeqCst) as u64, "locked")));
    let ran = kh(&sim, line).await;
    assert_eq!(ran.code, ExitCode::Locked, "{}", story(&ran, &sim));
    assert!(ran.err.contains("a schema migration is running: deploy-7, in the database `shop`"), "{}", ran.err);
    assert!(lock(&sim).is_none());
    assert_eq!(nodes(&sim).len(), 6);

    // One that shows no sign of life for as long as it has promised one is dead. To see that takes longer than this
    // command may be silent itself, and its lock has to last through the first boot of the new machine.
    let sim = servers();
    sim.with(|state| state.timing.boot = Duration::from_secs(150));
    migrations(&sim, || Ok(migration(5, "locked")));
    let start = tokio::time::Instant::now();
    done(&sim, line).await;
    assert!(start.elapsed() >= Duration::from_secs(60), "{:?}", start.elapsed());
    let sim = servers();
    migrations(&sim, || Ok(migration(5, "released")));
    done(&sim, line).await;

    // Whether there is one must be known.
    let sim = servers();
    migrations(&sim, || Err(Error::Sql { node: "x".into(), code: Some(241), message: "Memory limit".into() }));
    let ran = kh(&sim, line).await;
    assert_eq!(ran.code, ExitCode::Refused, "{}", story(&ran, &sim));
    assert!(ran.err.contains("migration-lock-unknown"), "{}", ran.err);
    assert!(lock(&sim).is_none());
    assert_eq!(nodes(&sim).len(), 6);
}

/// The server that took the lock of a migration is switched off before the others have the record. They know from Keeper
/// that it exists, and that more come.
#[tokio::test(start_paused = true)]
async fn a_migration_that_only_a_stopped_server_has_on_record_counts() {
    let sim = servers();
    sim.with(|state| state.stop_machine("s1r1"));
    let columns = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
    migrations(&sim, move || Ok(Rows { columns: columns(&["scope", "last", "is_held", "detail"]), rows: vec![] }));
    let newest = AtomicUsize::new(1);
    let known = "SELECT NOT is_readonly AND log_pointer > log_max_index AS knows_all, ... FROM system.replicas WHERE \
                 database = 'keephouse' AND table = 'migrations'";
    sim.on_sql(known, move |_, _| {
        let known = vec![json!(1), json!(newest.fetch_add(1, Ordering::SeqCst))];
        Ok(Rows { columns: columns(&["knows_all", "on_its_way"]), rows: vec![known] })
    });
    let ran = kh(&sim, "node replace s1r1 --yes --confirm s1r1").await;
    assert_eq!(ran.code, ExitCode::Locked, "{}", story(&ran, &sim));
    assert!(ran.err.contains("servers have that do not answer"), "{}", ran.err);
    assert!(lock(&sim).is_none());
    assert_eq!(nodes(&sim).len(), 6);
}

/// Another version writes something else into the table. That is no reason to go on.
#[tokio::test(start_paused = true)]
async fn a_lock_of_a_migration_that_nobody_can_read_counts() {
    let sim = servers();
    migrations(&sim, || {
        let mut rows = migration(5, "locked");
        rows.rows[0][3] = json!("{\"who\":1}");
        Ok(rows)
    });
    let ran = kh(&sim, "node add --keeper --yes").await;
    assert_eq!(ran.code, ExitCode::Refused, "{}", story(&ran, &sim));
    assert!(ran.err.contains("a newer version of keephouse has written the lock"), "{}", ran.err);
}

/// A backup is named after the moment, so between the plan and the consent its name gets old.
/// Ten minutes go by after the operator has seen the plan, and somebody runs a command in them.
struct Later(Operations, SimCluster, &'static str);

#[async_trait]
impl Backend for Later {
    async fn prepare(&self, target: &Target, change: &Change, live: Live) -> Result<Prepared> {
        self.0.prepare(target, change, live).await
    }

    async fn begin(&self, target: &Target, change: &Change, shown: &Prepared, live: Live) -> Result<Prepared> {
        tokio::time::sleep(Duration::from_secs(600)).await;
        for node in ["s1r1", "s1r2", "s1r3"].iter().filter(|_| self.2 == "a new version") {
            testing::set(&self.1, node, "repository", "26.8.80.1");
        }
        if self.2.starts_with("backup") {
            done(&self.1, self.2).await;
        }
        self.0.begin(target, change, shown, live).await
    }
}

/// A line of versions gets new ones all the time, and nobody has agreed to those.
#[tokio::test(start_paused = true)]
async fn an_upgrade_is_to_the_version_that_was_shown() {
    let sim = from_packages();
    let backend = Later(on(&sim), sim.clone(), "a new version");
    a_second_later().await;
    let ran = Kh { config: SIM, ..Kh::new(&backend) }.run("upgrade 26.8 --yes --cluster sim").await;
    assert_done(&sim, "upgrade 26.8", &ran);
    assert!(ran.out.contains(&format!("\nVersion: {}\n", roll::NEW)), "{}", ran.out);
    assert_eq!(of_version(&sim, roll::NEW), SERVERS);
    let ran = kh(&sim, "upgrade 26.8 --plan").await;
    assert!(ran.out.contains("\nVersion: 26.8.80.1\n"), "the test did not offer another one: {}", ran.out);
}

/// Something speaks against the whole restart when it goes on. The server that it was at comes back all the same, and
/// then the answer is a refusal: to run the same command again would not help.
#[tokio::test(start_paused = true)]
async fn a_refused_restart_brings_back_the_server_that_it_was_at() {
    let whole = from_packages();
    done(&whole, "restart --yes").await;
    let stop = whole.journal().0.iter().position(|call| call.text == "stop clickhouse-server").unwrap() + 1;
    for json in ["", " --json"] {
        let sim = from_packages();
        let cluster = sim.clone();
        let ended = sim.run_until(CrashPoint::After(stop), |sim| async move { kh(&sim, "restart --yes").await }).await;
        assert!(ended.is_none());
        assert!(restarted(&cluster).is_empty());
        cluster.with(|state| state.add_local_table("s1r2", "app.local", 7));
        let ran = kh(&cluster, &format!("restart --yes{json}")).await;
        assert_eq!(ran.code, ExitCode::Refused, "{}", story(&ran, &cluster));
        assert_eq!(nodes(&cluster), ["k1", "k2", "k3", "s1r1", "s1r2", "s1r3"]);
        assert_eq!(restarted(&cluster), ["s1r1"]);
        assert!(
            cluster.with(|state| state.machine("s1r1").in_traffic && state.machine("s1r1").runs("clickhouse-server"))
        );
        assert!(lock(&cluster).is_none());
        let said = if json.is_empty() { &ran.err } else { &ran.out };
        assert!(said.contains("left out of service are back"), "{said}");
        assert!(!said.contains("same command again"), "{said}");
        let last: Option<Value> = ran.out.lines().last().and_then(|line| serde_json::from_str(line).ok());
        assert_eq!(last.map(|last| last["kind"].clone()), (!json.is_empty()).then(|| json!("refused")));
    }
}

#[tokio::test(start_paused = true)]
async fn a_backup_has_the_name_that_was_shown() {
    let run = async |sim: &SimCluster, meanwhile, line: &str| {
        let backend = Later(on(sim), sim.clone(), meanwhile);
        Kh { config: SIM, ..Kh::new(&backend) }.run(&format!("{line} --yes --cluster sim")).await
    };
    let shown = |ran: &Ran| {
        let line = ran.out.lines().find_map(|line| line.strip_prefix("Backup: "));
        line.unwrap().to_owned()
    };

    let sim = with_a_bucket();
    let ran = run(&sim, "", "backup create").await;
    assert_eq!(ran.code, ExitCode::Ok, "{}", story(&ran, &sim));
    assert_eq!(backups(&sim), [shown(&ran)]);

    let ran = run(&sim, "backup create --yes", "backup create").await;
    assert_eq!(ran.code, ExitCode::Refused, "{}", story(&ran, &sim));
    assert!(ran.err.contains("plan-changed"), "{}", ran.err);
    assert!(!backups(&sim).contains(&shown(&ran)));
    assert!(lock(&sim).is_none());
}

#[tokio::test(start_paused = true)]
async fn an_incremental_backup_needs_a_full_one() {
    let sim = with_a_bucket();
    let line = "backup create --incremental --yes";
    let ran = kh(&sim, line).await;
    assert_eq!(ran.code, ExitCode::Refused, "{}", story(&ran, &sim));
    assert!(ran.err.contains("no-base"), "{}", ran.err);
    done(&sim, "backup create --yes").await;
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let ran = done(&sim, line).await;
    let [full, incremental] = <[String; 2]>::try_from(backups(&sim)).unwrap();
    assert!(incremental.ends_with("-incremental"), "{incremental}");
    assert!(ran.out.contains(&format!("since {full}")), "{}", ran.out);
}

#[tokio::test(start_paused = true)]
async fn backups_are_listed_and_checked() {
    let stock = Stock::make().await;
    let sim = stock.cluster();
    let ran = done(&sim, "backup list").await;
    let listed: Vec<_> = ran.out.lines().skip(1).map(|line| line.split(' ').next().unwrap()).collect();
    assert_eq!(listed, stock.names);
    let json: Value = serde_json::from_str(&done(&sim, "backup list --json").await.out).unwrap();
    assert_eq!(json["backups"].as_array().unwrap().len(), 3);

    let [full, incremental, _] = &stock.names;
    for line in [format!("backup verify {incremental}"), format!("backup verify {incremental} --contents")] {
        done(&sim, &line).await;
    }
    assert_eq!(changes(&sim), [""; 0], "a check changes nothing");

    // An object is gone that both need.
    let key = format!("{full}/2/1/data/app/events/all_1_1_0/count.txt");
    bucket::world(&sim, |world| world.objects.remove(&key)).unwrap();
    for name in [full, incremental] {
        let ran = kh(&sim, &format!("backup verify {name}")).await;
        assert_eq!(ran.code, ExitCode::Findings, "{name}: {}", story(&ran, &sim));
    }
    let ran = kh(&sim, "backup verify 20200101T000000Z-full").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.err.contains("20200101T000000Z-full"), "{}", ran.err);
}

#[tokio::test(start_paused = true)]
async fn what_the_config_lacks_is_said_before_anything_happens() {
    let sim = with_a_bucket();
    let backend = on(&sim);
    let ran = Kh { config: SIM, ..Kh::new(&backend) };
    let ran = ran.run("backup list --location s3://bucket/x --cluster elsewhere").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.err.contains("needs the region of the bucket") && ran.err.contains("region"), "{}", ran.err);
    assert_eq!(sim.journal().0.len(), 0);

    // One container has one service.
    let sim = servers();
    let backend = on(&sim);
    for (line, code) in [("node add --keeper --shard 1", ExitCode::Failure), ("node add --keeper", ExitCode::Ok)] {
        let ran = Kh { config: IN_DOCKER, ..Kh::new(&backend) };
        let ran = ran.run(&format!("{line} --plan --cluster sim")).await;
        assert_eq!(ran.code, code, "{line}: {}", story(&ran, &sim));
        assert_eq!(ran.out.is_empty(), code == ExitCode::Failure, "{line}: {}", ran.out);
    }
}

/// A server can answer with anything, also with what somebody has sent it.
#[tokio::test(start_paused = true)]
async fn an_error_of_a_server_is_not_printed_as_it_is() {
    let sim = servers();
    sim.on_sql("SELECT hostName() AS host_name, ...", |ask, _| {
        Err(ask.sql_error(62, "Syntax error: failed at position 1: \u{1b}[31mSELECT * FROM t WHERE key = 'hunter2'"))
    });
    for flags in ["", " --json"] {
        let ran = kh(&sim, &format!("node replace s1r1 --plan{flags}")).await;
        assert_ne!(ran.code, ExitCode::Ok);
        let all = format!("{}{}", ran.out, ran.err);
        assert!(!all.contains("hunter2") && !all.contains('\u{1b}') && !all.contains("u001b"), "{all}");
    }
}

/// A fault in the middle is no refusal. The same command goes on.
#[tokio::test(start_paused = true)]
async fn a_step_that_fails_says_how_to_go_on() {
    let sim = servers();
    sim.inject(On::next(Kind::AttachTraffic), Fault::Fails("the provider is busy".into()));
    let line = "node add --shard 1 --yes";
    let ran = kh(&sim, line).await;
    assert_eq!(ran.code, ExitCode::Failure, "{}", story(&ran, &sim));
    assert!(ran.err.contains("the provider is busy") && ran.err.contains("run the same command again"), "{}", ran.err);
    assert!(lock(&sim).is_none());
    done(&sim, line).await;
    assert_eq!(nodes(&sim), ["k1", "k2", "k3", "s1r1", "s1r2", "s1r3", "s1r4"]);
}
