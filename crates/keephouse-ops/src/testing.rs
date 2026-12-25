//! The simulator, taught the statements and scripts of this crate. For the unit tests of all its
//! modules.
//!
//! What the simulator has no place for, such as closed ports or a running backup, is kept in files
//! under `/sim` on the simulated machine, so that it dies with the machine. Set such a fact with
//! [`set`] and read it with [`get`].

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_bootstrap::Layout;
use keephouse_core::event::{Event, EventSink};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::keeper::{Keeper, Member, MemberStatus, Versioned};
use keephouse_core::plan::{OpCx, Plan, Step};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{DiskKind, Error, Node, Result, Role, tags};
use keephouse_testkit::state::{Backlog, File, Machine, Replica, State, Table};
use keephouse_testkit::{Ask, Builder, CrashPoint, Fault, Kind, On, SimCluster};
use serde_json::{Value, json};

use crate::begin::{MigrationLock, OperationId};
use crate::observe;
use crate::steps;

/// The operation that the tests of single steps run as. Every run is the same one.
pub(crate) fn op() -> OperationId {
    OperationId::parse("test:s1r1:0193e4a0000070008000000000000001").unwrap()
}

/// Two shards of two replicas with a table of five parts, and Keeper on the first three.
pub(crate) fn cluster() -> SimCluster {
    teach(SimCluster::shape(2, 2).table("app.events", 5))
}

/// Two shards of two replicas, and three Keepers of their own.
pub(crate) fn cluster_with_keepers() -> SimCluster {
    teach(SimCluster::shape(2, 2).separate_keepers(3).table("app.events", 5))
}

pub(crate) async fn run(sim: &SimCluster, steps: Vec<Box<dyn Step>>) -> Result<()> {
    let plan = Plan { operation: "test".into(), steps, will_not: vec![] };
    plan.execute(&sim.op_cx()).await
}

/// No migration is running.
pub(crate) struct Idle;

#[async_trait]
impl MigrationLock for Idle {
    async fn holder(&self, _: &dyn Sql, _: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

#[derive(Default)]
pub(crate) struct Warnings(Mutex<Vec<String>>);

impl Warnings {
    pub fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl EventSink for Warnings {
    fn emit(&self, event: Event) {
        if let Event::Warning { message } = event {
            self.0.lock().unwrap().push(message);
        }
    }
}

/// Does something to the cluster right after a step, or when it has just begun.
pub(crate) struct After {
    step: &'static str,
    early: bool,
    sim: SimCluster,
    strike: fn(&SimCluster),
    seen: Mutex<(bool, Vec<String>)>,
}

impl After {
    pub fn new(step: &'static str, sim: &SimCluster, strike: fn(&SimCluster)) -> Arc<Self> {
        Arc::new(Self { step, early: false, sim: sim.clone(), strike, seen: Mutex::default() })
    }

    /// The step has found the cluster ready for it, and has done nothing yet.
    pub fn beginning(step: &'static str, sim: &SimCluster, strike: fn(&SimCluster)) -> Arc<Self> {
        Arc::new(Self { step, early: true, sim: sim.clone(), strike, seen: Mutex::default() })
    }

    /// The steps that had something to do. Without the one that this waits for, the test shows nothing.
    pub fn started(&self) -> Vec<String> {
        let (happened, started) = &*self.seen.lock().unwrap();
        assert!(happened, "{} never ran, so nothing went wrong after it: {started:?}", self.step);
        started.clone()
    }
}

impl EventSink for After {
    fn emit(&self, event: Event) {
        if let Event::StepStarted { step, .. } = &event {
            self.seen.lock().unwrap().1.push(step.clone());
        }
        let now = match event {
            Event::StepStarted { step, .. } => self.early && step == self.step,
            Event::StepFinished { step, .. } => !self.early && step == self.step,
            _ => false,
        };
        if now {
            (self.strike)(&self.sim);
            self.seen.lock().unwrap().0 = true;
        }
    }
}

/// [`run`], and what it warned of.
pub(crate) async fn warned(sim: &SimCluster, steps: Vec<Box<dyn Step>>) -> (Result<()>, Vec<String>) {
    let plan = Plan { operation: "test".into(), steps, will_not: vec![] };
    let warnings = Arc::new(Warnings::default());
    let result = plan.execute(&OpCx { events: warnings.clone(), ..sim.op_cx() }).await;
    (result, warnings.all())
}

/// `call` is what a step does and nobody can take back, as in the journal. The lock is renewed directly before, and
/// when somebody else has it by then, nothing happens.
pub(crate) async fn happens_only_with_the_lock(build: impl AsyncFn() -> (SimCluster, Box<dyn Step>), call: &str) {
    let (sim, step) = build().await;
    let cx = sim.locked_cx("work").await.unwrap();
    sim.clear_journal();
    step.run(&cx).await.unwrap();
    let journal = sim.journal().0;
    let done: Vec<_> = (0..journal.len()).filter(|at| journal[*at].to_string().contains(call)).collect();
    assert!(!done.is_empty(), "there is no `{call}` in {}", sim.journal());
    for at in done {
        let before = &journal[at.checked_sub(1).unwrap()];
        assert_eq!(before.kind, Kind::KeeperSet, "before `{call}` comes {before}");
    }

    let (sim, step) = build().await;
    let cx = sim.locked_cx("work").await.unwrap();
    sim.with(|state| {
        let key = state.keeper.keys.get_mut("/keephouse/sim/lock").unwrap();
        let mut holder: Value = serde_json::from_str(&key.data).unwrap();
        holder["run"] = json!("somebody else");
        key.data = holder.to_string();
        key.version += 1;
    });
    let ended = step.run(&cx).await;
    assert!(matches!(ended, Err(Error::Locked(_))), "{ended:?}");
    assert_eq!(sim.journal().count(call), 0);
}

/// How [`OtherKeeper`] shows in the journal that it was asked to remember its settings.
pub(crate) const REMEMBER_LABEL: &str = "write down what Keeper has started with";

/// The Keeper of the simulator, for what that one cannot show.
pub(crate) struct OtherKeeper {
    pub keeper: Arc<dyn Keeper>,
    pub exec: Arc<dyn NodeExec>,
    /// What runs, when it is not the version of the server beside it.
    pub version: Option<&'static str>,
}

impl OtherKeeper {
    pub(crate) fn of(sim: &SimCluster) -> Self {
        sim.on_script(REMEMBER_LABEL, |_, _| Ok(says("")));
        let OpCx { keeper, exec, .. } = sim.op_cx();
        Self { keeper, exec, version: None }
    }
}

#[async_trait]
impl Keeper for OtherKeeper {
    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        let status = self.keeper.status(node).await?;
        Ok(match self.version {
            Some(version) => MemberStatus { version: version.into(), ..status },
            None => status,
        })
    }

    async fn remember_settings(&self, node: &Node) -> Result<()> {
        self.exec.run(node, &Script::new(REMEMBER_LABEL, "")).await.map(drop)
    }

    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        self.keeper.members(via).await
    }

    async fn request_add(&self, via: &Node, member: &Member, joiner: &Node) -> Result<()> {
        self.keeper.request_add(via, member, joiner).await
    }

    async fn request_remove(&self, via: &Node, id: u32) -> Result<()> {
        self.keeper.request_remove(via, id).await
    }

    async fn request_leadership(&self, node: &Node) -> Result<()> {
        self.keeper.request_leadership(node).await
    }

    async fn get(&self, via: &Node, path: &str) -> Result<Option<Versioned>> {
        self.keeper.get(via, path).await
    }

    async fn create(&self, via: &Node, path: &str, data: &str) -> Result<bool> {
        self.keeper.create(via, path, data).await
    }

    async fn set(&self, via: &Node, path: &str, data: &str, version: i64) -> Result<bool> {
        self.keeper.set(via, path, data, version).await
    }

    async fn remove(&self, via: &Node, path: &str, version: i64) -> Result<bool> {
        self.keeper.remove(via, path, version).await
    }
}

/// The rules that a refused run names.
pub(crate) fn rules(result: Result<()>) -> Vec<String> {
    match result {
        Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) => {
            refusals.into_iter().map(|r| r.rule).collect()
        }
        other => panic!("it should have been refused, and gave {other:?}"),
    }
}

/// What was done to a run. When a check fails, the calls show how it went.
struct Story<'a>(&'a SimCluster, String);

impl Drop for Story<'_> {
    #[allow(clippy::print_stderr)]
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}\n{}", self.1, self.0.journal());
        }
    }
}

/// Kill a command after every call and run it again, at once and an hour later. Then lose every single reply.
/// In the end `check` must hold. `crash_everywhere` does nearly the same, but on one thread.
pub(crate) fn torture<Fut: Future<Output = Result<()>>>(
    build: impl Fn() -> SimCluster + Sync,
    command: impl Fn(SimCluster) -> Fut + Sync,
    check: impl Fn(&SimCluster) + Sync,
) {
    let paused = || tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
    let ends = async |sim: &SimCluster, story: String| {
        let story = Story(sim, story);
        let result = tokio::time::timeout(Duration::from_secs(24 * 3600), command(sim.clone())).await;
        result
            .unwrap_or_else(|_| panic!("{}: it does not end", story.1))
            .unwrap_or_else(|e| panic!("{}: {e}", story.1));
        sim.journal().assert_all_answered();
        check(sim);
    };
    let calls = paused().block_on(async {
        let sim = build();
        ends(&sim, "nothing was done to it".into()).await;
        sim.journal().0
    });
    assert!(calls.len() > 200, "{} calls are next to nothing", calls.len());

    let next = AtomicUsize::new(0);
    let some_calls = || {
        loop {
            let before = next.fetch_add(1, Ordering::Relaxed);
            let Some(call) = calls.get(before) else { return };
            let number = before + 1;
            for pause in [0, 3600] {
                paused().block_on(async {
                    let sim = build();
                    let died = sim.run_until(CrashPoint::After(number), &command).await.is_none();
                    // The last run died after its last call, which is no different from ending.
                    assert!(died || number >= calls.len(), "a run was over before call {number}");
                    tokio::time::advance(Duration::from_secs(pause)).await;
                    ends(&sim, format!("killed after call {number}, and run again after {pause} s")).await;
                });
            }
            paused().block_on(async {
                let sim = build();
                let earlier = calls[..before].iter().filter(|c| c.kind == call.kind).count();
                sim.inject(On::next(call.kind).after(earlier.try_into().unwrap()), Fault::ReplyLost);
                let story = format!("the reply to `{call}` was lost");
                let first = command(sim.clone()).await;
                sim.assert_faults_used();
                if first.is_ok() {
                    let _story = Story(&sim, story);
                    check(&sim);
                } else {
                    // It may stop when it cannot know what happened.
                    ends(&sim, story).await;
                }
            });
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(some_calls);
        }
    });
}

/// From now on everything takes so long that a run can die while something is under way.
pub(crate) fn slow_down(sim: &SimCluster) {
    sim.with(|state| {
        state.timing.stop = Duration::from_secs(7);
        state.timing.start = Duration::from_secs(4);
        state.timing.traffic = Duration::from_secs(5);
        state.timing.topology_lag = Duration::from_secs(5);
        state.timing.boot = Duration::from_secs(12);
        state.timing.disk = Duration::from_secs(3);
        state.timing.fetch = Duration::from_secs(12);
        state.timing.keeper_catch_up = Duration::from_secs(4);
    });
}

pub(crate) const LISTS_FILE: &str = "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml";

/// The hosts that a server lists, first the servers and then the Keeper nodes.
pub(crate) fn lists(sim: &SimCluster, server: &str) -> (Vec<String>, Vec<String>) {
    let file = sim.with(|state| String::from_utf8(state.machine(server).files[LISTS_FILE].contents.clone()).unwrap());
    let (servers, keepers) = file.split_once("</remote_servers>").unwrap();
    let hosts = |text: &str| text.split("<host>").skip(1).map(|h| h.split('<').next().unwrap().to_owned()).collect();
    (hosts(servers), hosts(keepers))
}

pub(crate) fn live(sim: &SimCluster) -> Vec<String> {
    let mut live: Vec<_> =
        sim.with(|state| state.machines.iter().filter(|m| m.is_live()).map(|m| m.name().to_owned()).collect());
    live.sort();
    live
}

pub(crate) fn set(sim: &SimCluster, node: &str, fact: &str, value: &str) {
    sim.with(|state| put(state.machine_mut(node), fact, value));
}

pub(crate) fn get(sim: &SimCluster, node: &str, fact: &str) -> Option<String> {
    sim.with(|state| fact_of(state.machine(node), fact))
}

pub(crate) fn put(machine: &mut Machine, fact: &str, value: &str) {
    let file = File { contents: value.into(), mode: 0o644, owner: "root:root".into() };
    machine.files.insert(format!("/sim/{fact}"), file);
}

pub(crate) fn fact_of(machine: &Machine, fact: &str) -> Option<String> {
    let file = machine.files.get(&format!("/sim/{fact}"))?;
    Some(String::from_utf8(file.contents.clone()).unwrap())
}

fn number(machine: &Machine, fact: &str) -> u64 {
    fact_of(machine, fact).map_or(0, |value| value.parse().unwrap())
}

pub(crate) fn rows(rows: Vec<Vec<(&str, Value)>>) -> Rows {
    let columns = rows.first().into_iter().flatten().map(|(name, _)| (*name).to_owned()).collect();
    Rows { columns, rows: rows.into_iter().map(|row| row.into_iter().map(|(_, value)| value).collect()).collect() }
}

pub(crate) fn says(stdout: impl Into<String>) -> Output {
    Output { status: 0, stdout: stdout.into(), stderr: String::new(), truncated: false }
}

/// Ports close until the server starts again.
pub(crate) fn closed(machine: &Machine) -> Vec<String> {
    let started = format!("{:?}", machine.server_started_at);
    let closed = fact_of(machine, "closed").unwrap_or_default();
    match closed.split_once('|') {
        Some((since, ports)) if since == started => {
            ports.split(',').filter(|port| !port.is_empty()).map(ToOwned::to_owned).collect()
        }
        _ => vec![],
    }
}

fn close(ask: &mut Ask, ports: &str) {
    let started = format!("{:?}", ask.machine().server_started_at);
    put(ask.machine_mut(), "closed", &format!("{started}|{ports}"));
}

/// keephouse comes in by HTTP on a port of its own, unless the fact `way` says `native` or `http`:
/// then it uses the same port as the clients.
fn locked_out(ask: &Ask) -> Result<()> {
    let way = fact_of(ask.machine(), "way").unwrap_or_else(|| "admin".into());
    if closed(ask.machine()).contains(&way) { Err(ask.sql_error(210, "Connection refused")) } else { Ok(()) }
}

const LISTS: &str = "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml";

pub(crate) fn teach(builder: Builder) -> SimCluster {
    let sim = builder.build();
    sim.with(|state| {
        let nodes: Vec<_> = state.machines.iter().map(Machine::node).collect();
        let members: Vec<_> = state.keeper.members.values().cloned().collect();
        let servers = nodes.iter().filter(|n| n.has_role(Role::Server));
        let layout = Layout::new(state.cluster.as_str(), servers, &members).unwrap();
        for machine in &mut state.machines {
            for (role, file) in [(Role::Server, layout.cluster_file()), (Role::Keeper, layout.keeper_file())] {
                if machine.has_role(role) {
                    let contents = File { contents: file.contents.into(), mode: file.mode, owner: file.owner.into() };
                    machine.files.insert(file.path.into(), contents);
                }
            }
        }
    });
    teach_machines(&sim);
    teach_services(&sim);
    teach_ports(&sim);
    teach_queries(&sim);
    teach_drain(&sim);
    teach_schema(&sim);
    sim
}

fn teach_machines(sim: &SimCluster) {
    // The fact `own-id` makes the machine another one than the provider says.
    sim.on_script(observe::OWN_ID_LABEL, |ask, _| {
        let machine = ask.machine();
        let id = fact_of(machine, "own-id").unwrap_or_else(|| machine.id.to_string());
        Ok(says(format!("host {}\nid {id}\n", machine.name())))
    });
    sim.on_script("look at the bootstrap", |ask, _| {
        let lists = ask.state.machines.iter().find_map(|m| m.files.get(LISTS).cloned());
        let machine = ask.machine_mut();
        if let Some(failure) = fact_of(machine, "boot-failure") {
            return Ok(says(format!("failed: {failure}\n")));
        }
        // Nobody has to permit it for disks that come with the machine.
        let is_local = machine.disks.first().is_some_and(|disk| disk.kind == DiskKind::Local);
        let formatted = is_local || machine.files.contains_key("/var/lib/keephouse/format-permit");
        let is_new = machine.request.as_ref().is_some_and(|r| r.new_data_disk);
        if machine.has_role(Role::Server) && (machine.disks.is_empty() || is_new && !formatted) {
            return Ok(says("waiting for the disk\n"));
        }
        if machine.has_role(Role::Server) {
            machine.files.entry(LISTS.into()).or_insert_with(|| lists.unwrap());
        }
        Ok(says("done\n"))
    });
    sim.on_script("continue the bootstrap", |ask, _| {
        let tries = number(ask.machine(), "boot-tries") + 1;
        put(ask.machine_mut(), "boot-tries", &tries.to_string());
        if fact_of(ask.machine(), "boot-failure").is_some_and(|why| why != "for good") {
            ask.machine_mut().files.remove("/sim/boot-failure");
        }
        Ok(says(""))
    });
    sim.on_script("look which ClickHouse is installed", |ask, _| Ok(says(&*ask.machine().clickhouse.version)));
    sim.on_script("look at a configuration file", |ask, script| {
        let path = script.body.split_whitespace().nth(3).unwrap();
        let file = ask.machine().files.get(path).map(|file| String::from_utf8(file.contents.clone()).unwrap());
        Ok(says(file.unwrap_or_else(|| "absent\n".into())))
    });
    sim.on_script(steps::RESOLVE_LABEL, |ask, script| {
        let host = script.body.split('\'').nth(1).unwrap();
        let address = ask.state.resolve(host).map(|m| m.address.clone());
        Ok(says(address.map_or_else(String::new, |a| format!("{a}     STREAM {host}\n{a}     DGRAM\n"))))
    });
    sim.on_script(steps::REACH_LABEL, |ask, script| {
        let host = script.body.split('\'').nth(3).unwrap();
        let up = ask.state.resolve(host).is_some_and(|m| m.runs("clickhouse-server"));
        Ok(Output { status: i32::from(!up), ..says("") })
    });
}

fn teach_services(sim: &SimCluster) {
    for unit in ["clickhouse-server", "clickhouse-keeper"] {
        sim.on_script(&format!("look at {unit}"), move |ask, _| {
            let machine = ask.machine();
            let activity = match () {
                () if machine.runs(unit) => "active",
                () if machine.is_starting(unit) => "activating",
                () => "inactive",
            };
            let note = machine.files.get(&format!("/run/keephouse/{unit}.stopped-by"));
            let note = note.map_or_else(String::new, |file| String::from_utf8(file.contents.clone()).unwrap());
            let start = format!("{:?}", machine.server_started_at);
            Ok(says(format!("{activity}\nActiveEnterTimestampMonotonic={start}\n{note}")))
        });
    }
    // The rows of each local table at the last look.
    sim.on_script(steps::MARK_LABEL, |ask, _| {
        let rows = local_rows(ask.machine());
        let machine = ask.machine_mut();
        machine.files.retain(|path, _| !path.starts_with(MARK));
        put(machine, "marked", &rows.iter().map(|(name, rows)| format!("{name}={rows}\n")).collect::<String>());
        Ok(says(""))
    });
    // The fact `ends` is how ClickHouse stops: `orderly`, `cut` or `unknown`.
    sim.on_script(steps::LEFT_LABEL, |ask, script| {
        let machine = ask.machine();
        let mut said = fact_of(machine, "ends").unwrap_or_else(|| "orderly".into()) + "\n";
        if script.body.starts_with(&format!("mark={MARK}\n")) {
            let listed =
                machine.files.get(&format!("{MARK}.0")).map(|f| String::from_utf8(f.contents.clone()).unwrap());
            let (listed, marked) = (listed.unwrap_or_default(), fact_of(machine, "marked").unwrap());
            for (name, rows) in local_rows(machine) {
                if listed.contains(&format!("{name}\t")) && !marked.lines().any(|line| line == format!("{name}={rows}"))
                {
                    said += &format!("new {name}\n");
                }
            }
        }
        Ok(says(said + "end\n"))
    });
    sim.on_script(steps::NOTE_LABEL, |ask, _| {
        let note = ask.machine().files.get("/run/keephouse/clickhouse-server.handed-over-by");
        Ok(says(note.map_or_else(String::new, |file| String::from_utf8(file.contents.clone()).unwrap())))
    });
    sim.on_sql(steps::LOCAL_FILES, |ask, _| {
        let row = |(name, _)| vec![("name", json!(name)), ("path", json!(format!("/var/lib/clickhouse/data/{name}/")))];
        Ok(rows(local_rows(ask.machine()).into_iter().map(row).collect()))
    });
}

const MARK: &str = "/run/keephouse/clickhouse-server.last-look";

/// Every table that does not replicate, and its rows.
fn local_rows(machine: &Machine) -> Vec<(String, u64)> {
    let local = machine.clickhouse.tables().filter(|(_, _, table)| table.replica.is_none());
    local.map(|(database, name, table)| (format!("{database}.{name}"), table.rows())).collect()
}

fn teach_ports(sim: &SimCluster) {
    // The fact `extra-port` adds one to `<protocols>`, next to the one of keephouse.
    sim.on_script("look at the open ports", |ask, _| {
        let machine = ask.machine();
        let closed = closed(machine);
        let mut said = "tcp_port 9000\ntcp_port_secure \nhttp_port 8123\nhttps_port \nmysql_port \n".to_owned();
        said += "protocol admin 8124 127.0.0.1\n";
        let mut ports = vec![("native", "2328"), ("http", "1FBB"), ("admin", "1FBC"), ("interserver", "2331")];
        if fact_of(machine, "extra-port").is_some() {
            said += "protocol extra 9500 0.0.0.0\n";
            ports.push(("extra", "251C"));
        }
        for (port, hex) in ports {
            if machine.runs("clickhouse-server") && !closed.contains(&port.to_owned()) {
                said += &format!("open {hex}\n");
            }
        }
        Ok(says(said + "end\n"))
    });
    // The fact `reload` is the error of a server that cannot load its files again.
    sim.on_sql("SYSTEM RELOAD CONFIG", |ask, _| {
        assert!(closed(ask.machine()).is_empty(), "the ports of a drained server open again");
        fact_of(ask.machine(), "reload").map_or_else(|| Ok(Rows::default()), |why| Err(ask.sql_error(347, &why)))
    });
    sim.on_script(steps::REOPEN_LABEL, |ask, _| {
        if fact_of(ask.machine(), "reload").is_none() {
            close(ask, "");
        }
        ask.machine_mut().files.remove("/run/keephouse/kept-open");
        Ok(says(""))
    });
    sim.on_sql("SYSTEM STOP LISTEN QUERIES ALL...", |ask, query| {
        let kept = query.sql.split_once(" EXCEPT ").map_or("", |(_, kept)| kept);
        let kept: Vec<_> = kept.split(", ").collect();
        let ports = [("native", "TCP"), ("http", "HTTP"), ("admin", "CUSTOM 'admin'"), ("extra", "CUSTOM 'extra'")];
        let closed: Vec<_> = ports.iter().filter(|(_, name)| !kept.contains(name)).map(|(port, _)| *port).collect();
        close(ask, &closed.join(","));
        Ok(Rows::default())
    });
    sim.on_sql(steps::OWN_INTERFACE, |ask, _| {
        locked_out(ask)?;
        let native = fact_of(ask.machine(), "way").as_deref() == Some("native");
        Ok(rows(vec![vec![("interface", json!(if native { 1 } else { 2 }))]]))
    });
    sim.on_sql(steps::HOLD_CONNECTION, |ask, _| {
        locked_out(ask)?;
        Ok(rows(vec![vec![("sleep(0.5)", json!(0))]]))
    });
}

/// `kind database.table`, one for each line of the fact `pending`.
fn pending(machine: &Machine) -> Vec<(String, String, String)> {
    let lines = fact_of(machine, "pending").unwrap_or_default();
    let parse = |line: &str| {
        let (kind, name) = line.split_once(' ').unwrap();
        let (database, table) = name.split_once('.').unwrap_or_default();
        (kind.to_owned(), database.to_owned(), table.to_owned())
    };
    lines.lines().map(parse).collect()
}

fn flushed(ask: &mut Ask, kind: &str, table: &str) {
    let left = pending(ask.machine()).into_iter().filter(|(k, d, t)| k != kind || format!("`{d}`.`{t}`") != table);
    let left: Vec<_> =
        left.map(|(k, d, t)| if d.is_empty() { format!("{k} -") } else { format!("{k} {d}.{t}") }).collect();
    put(ask.machine_mut(), "pending", &left.join("\n"));
}

fn teach_drain(sim: &SimCluster) {
    // The fact `queries` is how many run. `remote-queries` run for another server, and `remote-kind` is
    // their kind.
    sim.on_sql("SELECT query_id, initial_query_id, ... FROM system.processes AS p ...", |ask, _| {
        let remote = number(ask.machine(), "remote-queries");
        let query = |initial: &str, kind: &str| {
            vec![
                ("query_id", json!("q1")),
                ("initial_query_id", json!(initial)),
                ("user", json!("app")),
                ("kind", json!(kind)),
                ("elapsed_secs", json!(12.5)),
                ("memory_bytes", json!(1)),
                ("is_cancelled", json!(false)),
                ("statement", json!("INSERT INTO t")),
            ]
        };
        let own = (0..number(ask.machine(), "queries")).map(|_| query("q1", "Insert"));
        let remote_kind = fact_of(ask.machine(), "remote-kind").unwrap_or_else(|| "Select".into());
        Ok(rows(own.chain((0..remote).map(|_| query("q0", &remote_kind))).collect()))
    });
    sim.on_sql(steps::PENDING, |ask, _| {
        let row = |(kind, database, table): (String, String, String)| {
            vec![("kind", json!(kind)), ("database", json!(database)), ("table", json!(table)), ("n", json!(3))]
        };
        Ok(rows(pending(ask.machine()).into_iter().map(row).collect()))
    });
    sim.on_sql(steps::READ_ONLY, |ask, _| {
        let machine = ask.machine();
        let is_readonly = |(_, _, replica): &(&str, &str, &Replica)| machine.is_readonly(replica);
        let tables = replicated(machine).filter(is_readonly);
        Ok(rows(tables.map(|(d, t, _)| vec![("name", json!(format!("{d}.{t}")))]).collect()))
    });
    // The fact `refused-inserts` is how many of them the flush cannot write.
    sim.on_sql("SYSTEM FLUSH ASYNC INSERT QUEUE", |ask, _| {
        flushed(ask, "async", "``.``");
        let lost = number(ask.machine(), "lost-inserts") + number(ask.machine(), "refused-inserts");
        put(ask.machine_mut(), "lost-inserts", &lost.to_string());
        Ok(Rows::default())
    });
    sim.on_sql(steps::LOST_INSERTS, |ask, _| Ok(rows(vec![vec![("n", json!(number(ask.machine(), "lost-inserts")))]])));
    // The fact `flush-errors` is what the log says. Without it there is no log.
    sim.on_sql("SYSTEM FLUSH LOGS asynchronous_insert_log", |ask, _| {
        let has_log = fact_of(ask.machine(), "flush-errors").is_some();
        if has_log { Ok(Rows::default()) } else { Err(ask.sql_error(60, "there is no such table")) }
    });
    sim.on_sql(steps::FLUSH_ERRORS, |ask, _| {
        Ok(rows(fact_of(ask.machine(), "flush-errors").into_iter().map(|why| vec![("why", json!(why))]).collect()))
    });
    sim.on_sql("OPTIMIZE TABLE ...", |ask, query| {
        // The rows of a buffer go into a table that sends them on.
        let table = query.sql["OPTIMIZE TABLE ".len()..].to_owned();
        flushed(ask, "buffer", &table);
        let left = fact_of(ask.machine(), "pending").unwrap_or_default();
        put(ask.machine_mut(), "pending", format!("{left}\ndistributed app.all").trim());
        Ok(Rows::default())
    });
    sim.on_sql("SYSTEM FLUSH DISTRIBUTED ...", |ask, query| {
        let table = query.sql["SYSTEM FLUSH DISTRIBUTED ".len()..].to_owned();
        flushed(ask, "distributed", &table);
        Ok(Rows::default())
    });
    sim.on_sql("SYSTEM SYNC REPLICA ... LIGHTWEIGHT FROM ...", |ask, query| {
        let name = query.sql.split('`').skip(1).step_by(2).collect::<Vec<_>>().join(".");
        let backlog = ask.machine().table(&name).and_then(|t| t.replica.as_ref()).and_then(|r| r.backlog.clone());
        if let Some(backlog) = backlog {
            let over = backlog
                .drains_over
                .map_or(Duration::MAX, |over| (backlog.since + over).saturating_duration_since(ask.now));
            ask.takes = over;
        }
        Ok(Rows::default())
    });
}

fn teach_queries(sim: &SimCluster) {
    // Nothing waits for a host that a new server is not.
    sim.on_sql(steps::PASSED_BY, |_, query| {
        assert!(query.params["cluster"] == "sim" && query.params["host"].ends_with(".sim"));
        Ok(Rows::default())
    });
    // The fact `keepers` has the Keeper nodes of a list that keephouse does not write.
    sim.on_script(steps::HOSTS_LABEL, |ask, _| {
        let hosts = fact_of(ask.machine(), "keepers").unwrap_or_else(|| {
            let file = String::from_utf8(ask.machine().files[LISTS].contents.clone()).unwrap();
            let keepers = file.split_once("</remote_servers>").unwrap().1;
            keepers.split("<host>").skip(1).map(|host| format!("{}\n", host.split('<').next().unwrap())).collect()
        });
        Ok(says(hosts.lines().map(|host| format!("host {host}\n")).collect::<String>() + "end\n"))
    });
    // The fact `uses` names the machine whose Keeper this server is connected to. The connection holds
    // for as long as the process there runs, whether it is a member or not.
    sim.on_sql("SELECT name, host, port, ... FROM system.zookeeper_connection AS z ORDER BY name", |ask, _| {
        let uses = fact_of(ask.machine(), "uses").unwrap_or_default();
        // Nobody hangs up for a machine that went silent, and one that has not joined takes no clients.
        let joined = |m: &Machine| m.keeper.as_ref().is_some_and(|k| k.joined);
        let holds = |m: &&Machine| m.is_live() && (!m.reachable || m.runs("clickhouse-keeper") && joined(m));
        let used = ask.state.machines.iter().find(|m| m.name() == uses && holds(m));
        let leader = ask.state.leader().and_then(|id| ask.state.keeper.members.get(&id)).map(|m| m.host.clone());
        let host = used.map(|m| m.tags[tags::HOST].clone()).or(leader);
        let host = host.ok_or_else(|| ask.sql_error(999, "Keeper has no quorum"))?;
        Ok(rows(vec![vec![
            ("name", json!("default")),
            ("host", json!(host)),
            ("port", json!(9181)),
            ("is_expired", json!(false)),
            ("session_secs", json!(60)),
        ]]))
    });
    // Tables that load, and one that failed to.
    sim.on_sql("SELECT countIf(...) AS waiting, ... FROM system.asynchronous_loader AS l", |ask, _| {
        let failed = fact_of(ask.machine(), "failed-to-load").map(|job| json!([job, false, "it is damaged"]));
        Ok(rows(vec![vec![
            ("waiting", json!(number(ask.machine(), "loading"))),
            ("failed", json!(u8::from(failed.is_some()))),
            ("failures", json!(Vec::from_iter(failed))),
        ]]))
    });
    sim.on_sql("SELECT cluster, shard_num, ... FROM system.clusters AS c ...", |ask, _| {
        let Some(lists) = ask.machine().files.get(LISTS) else { return Ok(Rows::default()) };
        let text = String::from_utf8(lists.contents.clone()).unwrap();
        let servers = text.split("</remote_servers>").next().unwrap();
        let mut members = Vec::new();
        for (shard, text) in servers.split("<shard>").skip(1).enumerate() {
            for (replica, host) in text.split("<host>").skip(1).enumerate() {
                let host = host.split('<').next().unwrap();
                let own = ask.state.resolve(host).is_some_and(|m| m.id == ask.node);
                members.push(vec![
                    ("cluster", json!("sim")),
                    ("shard_num", json!(shard + 1)),
                    ("replica_num", json!(replica + 1)),
                    ("host_name", json!(host)),
                    ("host_address", json!("")),
                    ("port", json!(9000)),
                    ("is_local", json!(own)),
                    ("internal_replication", json!(true)),
                    ("of_database", json!(false)),
                ]);
            }
        }
        Ok(rows(members))
    });
    sim.on_sql(steps::BACKUPS, |ask, _| Ok(rows(vec![vec![("running", json!(number(ask.machine(), "backups")))]])));
    // The fact `ddl` is the host that has not finished.
    sim.on_sql("SELECT entry, cluster, ... FROM system.distributed_ddl_queue AS q ...", |ask, _| {
        let task = |host: String| {
            vec![
                ("entry", json!("query-0000000001")),
                ("cluster", json!("sim")),
                ("initiator", json!("s1r1.sim")),
                ("statement", json!("CREATE TABLE t")),
                ("age_secs", json!(5)),
                ("host", json!(host)),
                ("port", json!(9000)),
                ("status", json!("Active")),
                ("exception_code", json!(0)),
                ("exception_text", json!("")),
            ]
        };
        Ok(rows(fact_of(ask.machine(), "ddl").map(task).into_iter().collect()))
    });
    sim.on_sql(steps::INTERSERVER, |ask, _| {
        let value = format!("version: 1\nhost: {}\nport: 9009\ntcp_port: 9000\nscheme: http\n", ask.machine().host());
        Ok(rows(vec![vec![("value", json!(value))]]))
    });
    sim.on_sql(steps::DATABASE_REPLICAS, |_, _| Ok(Rows::default()));
    // The machine whose tables use the name, or the fact `host-of-<replica>` of the server that is asked.
    sim.on_sql(observe::REPLICA_HOSTS, |ask, query| {
        let paths = query.params["paths"].split('\'').skip(1).step_by(2);
        let row = |path: &str| {
            let (table, name) = path.split_once("/replicas/")?;
            let is_it = |replica: &Replica| replica.path == table && replica.name == name;
            let uses = |m: &&Machine| m.clickhouse.tables().any(|(_, _, t)| t.replica.as_ref().is_some_and(is_it));
            let host = fact_of(ask.machine(), &format!("host-of-{name}"));
            let host = host.or_else(|| Some(ask.state.machines.iter().find(uses)?.host().into()))?;
            Some(vec![("path", json!(path)), ("value", json!(format!("host: {host}\nport: 9009\n")))])
        };
        Ok(rows(paths.filter_map(row).collect()))
    });
    sim.on_sql("SYSTEM DROP DNS CACHE", |_, _| Ok(Rows::default()));
}

/// The statements of `keephouse-schema`.
fn teach_schema(sim: &SimCluster) {
    let nothing = |_: &mut Ask, _: &Query| Ok(Rows::default());
    sim.on_sql("SELECT database, table, zookeeper_name AS keeper, ... FROM system.replicas", |ask, _| {
        let row = |(database, table, replica): (&str, &str, &Replica)| {
            vec![
                ("database", json!(database)),
                ("table", json!(table)),
                ("keeper", json!("default")),
                ("path", json!(replica.path)),
                ("replica", json!(replica.name)),
            ]
        };
        Ok(rows(replicated(ask.machine()).map(row).collect()))
    });
    sim.on_sql("SELECT r.zookeeper_path AS path, q.new_part_name AS name, q.parts_to_merge AS sources ...", nothing);
    sim.on_sql("SELECT r.zookeeper_name AS keeper, [r.zookeeper_path, q.new_part_name] AS part, ...", |ask, _| {
        let now = ask.now;
        let row = |(_, _, replica)| {
            let replica: &Replica = replica;
            let part = |(delay, name): (u64, &String)| {
                vec![("keeper", json!("default")), ("part", json!([replica.path, name])), ("age_secs", json!(delay))]
            };
            let age = |b: &Backlog| (b.delay + now.duration_since(b.since)).as_secs();
            let parts = replica.backlog.iter().flat_map(|b| b.parts.iter().map(move |p| (age(b), &p.name)));
            parts.map(part).collect::<Vec<_>>()
        };
        Ok(rows(replicated(ask.machine()).flat_map(row).collect()))
    });
    sim.on_sql("WITH wanted AS (...", uncovered);
    // The fact `detached` has the names of detached parts of app.events, one in a line.
    sim.on_sql("SELECT database, table, name, ... AS replaced FROM system.detached_parts WHERE ...", |ask, _| {
        let row = |part: &str| {
            let replaced = ["clone_", "ignored_"].iter().find_map(|word| part.strip_prefix(word)).unwrap_or_default();
            let is_whole = replaced.is_empty() && !part.contains("broken");
            vec![
                ("database", json!("app")),
                ("table", json!("events")),
                ("name", json!(part)),
                ("is_whole", json!(is_whole)),
                ("replaced", json!(replaced)),
            ]
        };
        Ok(rows(fact_of(ask.machine(), "detached").unwrap_or_default().lines().map(row).collect()))
    });
    // The rows that wait on a server are in the fact `pending`.
    sim.on_sql("SELECT what FROM ( SELECT ... FROM system.distribution_queue WHERE data_files > 0 ...", |ask, _| {
        let what = |(kind, database, table): (String, String, String)| match kind.as_str() {
            "async" => "3 asynchronous inserts in all".to_owned(),
            "distributed" => format!("{database}.{table} (3 files)"),
            _ => format!("{database}.{table} (buffer)"),
        };
        Ok(rows(pending(ask.machine()).into_iter().map(|row| vec![("what", json!(what(row)))]).collect()))
    });
    // The fact `damaged` is a `Distributed` table with files that nobody can send.
    sim.on_sql("SELECT ... AS what FROM system.distribution_queue WHERE broken_data_files > 0 ...", |ask, _| {
        let what = |name: String| vec![("what", json!(format!("{name} (2 damaged files that were never sent)")))];
        Ok(rows(fact_of(ask.machine(), "damaged").map(what).into_iter().collect()))
    });
    sim.on_sql("SELECT name, engine FROM system.databases", |ask, _| {
        let row = |(name, database): (&String, &keephouse_testkit::state::Database)| {
            vec![("name", json!(name)), ("engine", json!(database.engine))]
        };
        Ok(rows(ask.machine().clickhouse.databases.iter().map(row).collect()))
    });
    sim.on_sql("CHECK GRANT ...", |_, _| Ok(rows(vec![vec![("result", json!(1))]])));
    sim.on_sql("SELECT name, engine, engine_full, ... FROM system.databases AS d WHERE name NOT IN ...", |ask, _| {
        let row = |(name, database): (&String, &keephouse_testkit::state::Database)| {
            vec![
                ("name", json!(name)),
                ("engine", json!(database.engine)),
                ("engine_full", json!(database.engine)),
                ("uuid", json!(database.uuid)),
                ("comment", json!("")),
            ]
        };
        Ok(rows(ask.machine().clickhouse.databases.iter().map(row).collect()))
    });
    sim.on_sql("SELECT t.database AS database, t.name AS name, toString(t.uuid) AS uuid, ...", |ask, _| {
        let row = |(database, name, table): (&str, &str, &Table)| {
            vec![
                ("database", json!(database)),
                ("name", json!(name)),
                ("uuid", json!(table.uuid)),
                ("engine", json!(table.engine)),
                ("definition", json!(table.create_query)),
                ("has_own_data", json!(table.has_own_data())),
                ("rows", json!(table.rows())),
                ("loads_after_others", json!(false)),
            ]
        };
        Ok(rows(ask.machine().clickhouse.tables().map(row).collect()))
    });
    // The fact `detached-table` is one such table of the database app.
    sim.on_sql("SELECT t.database AS database, t.table AS name FROM system.detached_tables ...", |ask, _| {
        let row = |name: String| vec![("database", json!("app")), ("name", json!(name))];
        Ok(rows(fact_of(ask.machine(), "detached-table").map(row).into_iter().collect()))
    });
    // ClickHouse hides passwords unless it is told not to.
    sim.on_sql("SELECT value FROM system.server_settings WHERE name = ...", |_, _| {
        Ok(rows(vec![vec![("value", json!("0"))]]))
    });
    sim.on_sql("SELECT table, name FROM system.columns ...", nothing);
    sim.on_sql("SELECT name, create_query AS definition...", nothing);
    sim.on_sql("SELECT name, type FROM system.user_directories ...", nothing);
    sim.on_sql("SELECT 'user' AS kind, ...", nothing);
    sim.on_sql("SELECT count() AS n FROM system.functions ...", |_, _| Ok(rows(vec![vec![("n", json!(0))]])));
    sim.on_sql("SELECT name FROM system.settings ...", nothing);
}

fn replicated(machine: &Machine) -> impl Iterator<Item = (&str, &str, &Replica)> {
    machine.clickhouse.tables().filter_map(|(d, t, table)| Some((d, t, table.replica.as_ref()?)))
}

/// Which wanted parts nobody of those who should hold them has.
fn uncovered(ask: &mut Ask, query: &Query) -> Result<Rows> {
    // Without Keeper only the node's own parts can be read.
    let asks_keeper = query.sql.contains("system.zookeeper");
    if asks_keeper && !ask.state.has_quorum() {
        return Err(ask.sql_error(999, "Keeper has no quorum"));
    }
    let pairs = |name: &str| -> Vec<(String, String)> {
        let text = query.params.get(name).cloned().unwrap_or_default();
        let texts: Vec<_> = text.split('\'').skip(1).step_by(2).map(ToOwned::to_owned).collect();
        texts.chunks(2).map(|pair| (pair[0].clone(), pair[1].clone())).collect()
    };
    let parts = |at: Vec<(String, String)>| -> BTreeSet<(String, String)> {
        let of = |(path, replica): (String, String)| {
            parts_of(ask.state, &path, &replica).into_iter().map(move |part| (path.clone(), part))
        };
        at.into_iter().flat_map(of).collect()
    };
    let wanted = pairs("wanted");
    let wanted = if query.sql.contains("p.2 AS name FROM (SELECT arrayJoin({wanted") {
        wanted.into_iter().collect()
    } else {
        parts(wanted)
    };
    let held = if query.params.contains_key("held") {
        parts(pairs("held"))
    } else {
        let machine = ask.machine();
        let tables = machine.clickhouse.tables().filter_map(|(_, _, t)| Some((t.replica.as_ref()?.path.clone(), t)));
        tables.flat_map(|(path, t)| t.parts.iter().map(move |p| (path.clone(), p.name.clone()))).collect()
    };
    let missing: Vec<_> = wanted.difference(&held).collect();
    let total = |path: &str| missing.iter().filter(|(p, _)| p == path).count();
    let row = |(path, name): &&(String, String)| {
        vec![("path", json!(path)), ("name", json!(name)), ("total", json!(total(path)))]
    };
    Ok(rows(missing.iter().map(row).collect()))
}

/// Names of the parts that Keeper lists for a replica, also when its machine is cut off. The simulator
/// forgets those of a machine that is gone, so a test gives them as the fact `parts-of-<replica>` of
/// any other machine, one in a line.
fn parts_of(state: &State, path: &str, replica: &str) -> Vec<String> {
    if !state.keeper.replicas.get(path).is_some_and(|names| names.contains(replica)) {
        return vec![];
    }
    let tables = state.machines.iter().flat_map(|m| m.clickhouse.tables().map(|(_, _, table)| table));
    let its = tables.filter(|t| t.replica.as_ref().is_some_and(|r| r.path == path && r.name == replica));
    let known = its.flat_map(|t| t.parts.iter().map(|p| p.name.clone()));
    let told = state.machines.iter().filter_map(|m| fact_of(m, &format!("parts-of-{replica}")));
    known.chain(told.flat_map(|t| t.lines().map(ToOwned::to_owned).collect::<Vec<_>>())).collect()
}
