//! Whole operations in the simulator, with the lock and with ids as `kh` gives them.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use keephouse_bootstrap::{OLD_JOINS, compatibility_pin};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::exec::Output;
use keephouse_core::plan::{Danger, StepState};
use keephouse_core::sql::{Rows, Sql};
use keephouse_core::{Role, tags};
use keephouse_testkit::state::{File, Machine};
use keephouse_testkit::{Ask, Call, CrashPoint, Fault, Kind, On, Outcome, SimCluster, crash_everywhere};
use serde_json::json;

use super::blockers::jumped_over;
use super::empty::{LAST_LOG_LABEL, NOTE_LABEL};
use super::pin::PIN_PATH as PIN;
use super::views::VIEWS;
use super::*;
use crate::begin::{MigrationLock, begin};
use crate::testing::{closed, get, rules, set, teach};

mod guards;
mod interrupted;
mod surprises;

const OLD: &str = "26.3.84.3";
const NEW: &str = "26.8.74.6";
const KEEPER_PIN: &str = "/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-compat.xml";

fn says(text: impl Into<String>) -> Result<Output> {
    Ok(Output { status: 0, stdout: text.into(), stderr: String::new(), truncated: false })
}

fn number(name: &str, value: u64) -> Result<Rows> {
    Ok(Rows { columns: vec![name.into()], rows: vec![vec![json!(value)]] })
}

fn fact(machine: &Machine, name: &str) -> String {
    let file = machine.files.get(&format!("/sim/{name}"));
    file.map(|file| String::from_utf8(file.contents.clone()).unwrap()).unwrap_or_default()
}

fn put(machine: &mut Machine, name: &str, value: &str) {
    let file = File { contents: value.into(), mode: 0o644, owner: "root:root".into() };
    machine.files.insert(format!("/sim/{name}"), file);
}

/// What must hold at any moment. Called while the operation works on a machine that is stopped.
fn watch(ask: &Ask) {
    let down = |unit: &str| {
        // The fact `broken` is for one that went down by itself.
        let machines = ask.state.machines.iter().filter(|m| fact(m, "broken").is_empty());
        let machines = machines.filter(|m| m.services.contains_key(unit) && !m.runs(unit));
        machines.map(|m| m.name().to_owned()).collect::<Vec<_>>()
    };
    assert!(down("clickhouse-server").len() <= 1, "two servers are down: {:?}", down("clickhouse-server"));
    assert!(down("clickhouse-keeper").len() <= 1, "two Keepers are down: {:?}", down("clickhouse-keeper"));
    let server = ask.machine();
    if !server.runs("clickhouse-server") && server.services.contains_key("clickhouse-server") {
        assert!(!server.in_traffic, "{} was stopped with clients on it", server.name());
        assert_eq!(fact(server, "pending"), "", "{} was stopped with rows that nobody else has", server.name());
        let views = fact(server, "views");
        assert!(views.lines().all(|view| view.contains("Disabled")), "active views on {}: {views}", server.name());
    }
    for machine in ask.state.machines.iter().filter(|m| m.has_role(Role::Server)) {
        let pin = machine.files.get(PIN).map(|file| String::from_utf8(file.contents.clone()).unwrap());
        assert!(
            starts_with(&machine.clickhouse.version, &pin.unwrap_or_default()),
            "{} could not start again: its version does not know the settings in the pin",
            machine.name()
        );
    }
}

/// Whether this version knows the settings in the pin.
fn starts_with(version: &str, pin: &str) -> bool {
    let version: Version = version.parse().unwrap();
    version >= "26.3.10.0".parse().unwrap() || !pin.contains("http_max_request_header_size")
}

/// Change the status of a view. While one refreshes, a query runs.
fn turn_view(machine: &mut Machine, name: &str, turn: impl Fn(&str) -> &'static str) {
    let refreshes = |lines: &str| lines.contains("Running") || lines.contains("Ending");
    let before = fact(machine, "views");
    let mut lines = Vec::new();
    for line in before.lines() {
        let mut words: Vec<_> = line.split(' ').collect();
        if words[0] == name {
            words[1] = turn(words[1]);
        }
        lines.push(words.join(" "));
    }
    let after = lines.join("\n");
    if refreshes(&before) != refreshes(&after) {
        put(machine, "queries", if refreshes(&after) { "1" } else { "0" });
    }
    put(machine, "views", &after);
}

fn mark_of(machine: &Machine) -> Option<String> {
    machine.tags.get(tags::OP_ID).filter(|id| !id.is_empty()).cloned()
}

fn mark(sim: &SimCluster, node: &str) -> Option<String> {
    sim.with(|state| mark_of(state.machine(node)))
}

/// `task=... version=... ` in the first line of the script for packages, or a line of its own.
fn variable(body: &str, name: &str) -> String {
    let found = body.split_whitespace().find_map(|word| word.strip_prefix(&format!("{name}=")));
    found.unwrap_or_default().to_owned()
}

fn survey_of(ask: &Ask, unit: &str) -> String {
    let machine = ask.machine();
    let mut said = String::new();
    if machine.runs(unit) {
        let started = if unit == "clickhouse-server" { machine.server_started_at } else { ask.now };
        said += &format!("age {}\n", (ask.now - started).as_secs());
    }
    let keeper = if machine.runs("clickhouse-keeper") { "active" } else { "inactive" };
    let binary = match fact(machine, "binary") {
        text if text.is_empty() => machine.clickhouse.version.clone(),
        binary => binary,
    };
    said += &format!("stop-timeout infinity\none-signal yes\nkeeper-unit {keeper}\nbinary {binary}\nmanager apt\n");
    if let Some(file) = machine.files.get(PIN) {
        let text = String::from_utf8(file.contents.clone()).unwrap();
        let pin = text.split("<compatibility>").nth(1).unwrap().split('<').next().unwrap();
        said += &format!("pin {pin}\ncompatibility {pin}\n");
        if text.contains(&format!("<join_algorithm>{OLD_JOINS}</join_algorithm>")) {
            said += &format!("join-algorithm {OLD_JOINS}\n");
        }
    }
    if machine.files.contains_key(KEEPER_PIN) {
        said += "keeper-pin yes\n";
    }
    if let Some(file) = machine.files.get(&format!("/run/keephouse/{unit}.goes-on-with")) {
        let text = String::from_utf8(file.contents.clone()).unwrap();
        let (run, first) = text.trim().split_once('\n').unwrap();
        said += &format!("run {run}\ngoes-on-with {first}\n");
    }
    // More lines, or other values for the ones above. The fact `cut` stops the script before its end.
    said += &fact(machine, "survey");
    if fact(machine, "cut").is_empty() { said + "\nend\n" } else { said }
}

/// The simulator, with a package manager and the scripts of this module.
fn learn(sim: SimCluster) -> SimCluster {
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|m| m.has_role(Role::Server)) {
            put(machine, "way", "a port of its own");
        }
    });
    for unit in ["clickhouse-server", "clickhouse-keeper"] {
        sim.on_script(&format!("unit={unit}\n{}", include_str!("survey.sh")), move |ask, _| says(survey_of(ask, unit)));
    }
    sim.on_script("packages: ...", |ask, script| {
        watch(ask);
        let (task, version) = (variable(&script.body, "task"), variable(&script.body, "version"));
        let unit = variable(&script.body, "unit");
        // The fact `ignores-packages` says that the process does not come from them.
        let ignored = fact(ask.machine(), "ignores-packages");
        let installed = ask.machine().clickhouse.version == version || ignored == version;
        let done = |done: bool| says(if done { "done\n" } else { "not yet\n" });
        match task.as_str() {
            "list" => says(format!("26.2.1.1\n{OLD}\n{NEW}\n26.12.5.12\n{}", fact(ask.machine(), "repository"))),
            "is-downloaded" => done(installed || fact(ask.machine(), "downloaded") == version),
            "download" => {
                put(ask.machine_mut(), "downloaded", &version);
                says("")
            }
            "is-installed" => done(installed),
            "install" => {
                assert!(!ask.machine().runs(&unit), "packages replaced under a running {unit}");
                assert_eq!(fact(ask.machine(), "downloaded"), version, "installed without the download");
                if ignored.is_empty() {
                    ask.machine_mut().clickhouse.version = version;
                } else {
                    put(ask.machine_mut(), "ignores-packages", &version);
                }
                says("")
            }
            "is-held" => done(fact(ask.machine(), "held") == version),
            "hold" => {
                put(ask.machine_mut(), "held", &version);
                put(ask.machine_mut(), "downloaded", "");
                says("")
            }
            other => panic!("no task {other}"),
        }
    });
    sim.on_script(trial::CHECKSUM_LABEL, |ask, script| {
        let without_pin = script.body.contains(&format!("! -path {PIN} "));
        let files = ask.machine().files.iter().filter(|(path, _)| path.starts_with("/etc/clickhouse-server"));
        let files = files.filter(|(path, _)| !without_pin || *path != PIN);
        let checksum: usize = files.map(|(path, file)| path.len() * file.contents.len()).sum();
        let note = script.body.split_whitespace().find(|word| word.starts_with("/run/keephouse/tried-")).unwrap();
        let tried = ask.machine().files.get(note).map(|file| file.contents.clone());
        says(format!("{checksum}\n{}", String::from_utf8(tried.unwrap_or_default()).unwrap()))
    });
    sim.on_script(trial::LABEL, |ask, script| {
        // The fact `trial` is for every version, and `trial-VERSION` for one.
        let version = variable(&script.body, "version");
        let verdict = fact(ask.machine(), "trial") + &fact(ask.machine(), &format!("trial-{version}"));
        let own = fact(ask.machine(), "survey").contains("compatibility");
        let pin = script.body.split("\npin='").nth(1).unwrap().split('\'').next().unwrap();
        let pinned = pin.contains("<compatibility>") || pin == "keep" && ask.machine().files.contains_key(PIN);
        if !starts_with(&version, pin) {
            return says("refused Code: 115. DB::Exception: neither a builtin setting\n");
        }
        let ignored = script.body.contains("settings_changes") && !pinned && !own;
        says(if verdict.is_empty() { format!("ready\n9\t\t{}\n", if ignored { 9 } else { 0 }) } else { verdict })
    });
    sim.on_script("remove a configuration file", |ask, script| {
        let path = script.body.split_whitespace().last().unwrap().to_owned();
        ask.machine_mut().files.remove(&path);
        says("")
    });
    sim.on_script(NOTE_LABEL, |ask, script| {
        let path = script.body.split_whitespace().nth(1).unwrap();
        let file = ask.machine().files.get(path);
        says(file.map(|file| String::from_utf8(file.contents.clone()).unwrap()).unwrap_or_default())
    });
    sim.on_script(LAST_LOG_LABEL, |ask, _| {
        watch(ask);
        let log = fact(ask.machine(), "log");
        says(if log.is_empty() { "Application: shutting down\n".to_owned() } else { log })
    });
    sim.on_script(keeper::SNAPSHOT_LABEL, |ask, _| {
        let pinned = ask.machine().files.contains_key(KEEPER_PIN);
        says(format!("format {}\n{}", if pinned { 6 } else { 8 }, fact(ask.machine(), "snapshot")))
    });
    sim.on_script(keeper::TAKE_SNAPSHOT_LABEL, |ask, _| {
        put(ask.machine_mut(), "snapshot", "fresh");
        says("")
    });
    // Waits for what the replica lacks now, and not for what comes later.
    sim.on_sql("SYSTEM SYNC REPLICA ... LIGHTWEIGHT", |ask, query| {
        let name = query.sql.split('`').skip(1).step_by(2).collect::<Vec<_>>().join(".");
        let backlog = ask.machine().table(&name).unwrap().replica.as_ref().unwrap().backlog.clone();
        if let Some(backlog) = backlog {
            let end = backlog.drains_over.map(|over| (backlog.since + over).saturating_duration_since(ask.now));
            ask.takes = end.unwrap_or(Duration::MAX);
        }
        Ok(Rows::default())
    });
    // The fact `views` has a line for each refreshable view: its name, its status, and `appends`.
    // `Ending` is the refresh of a view that is paused.
    sim.on_sql(VIEWS, |ask, _| {
        let row = |line: &str| {
            let words: Vec<_> = line.split(' ').collect();
            let (database, view) = words[0].split_once('.').unwrap();
            let status = if words[1] == "Ending" { "Running" } else { words[1] };
            vec![json!(database), json!(view), json!(status), json!(u8::from(words.contains(&"appends")))]
        };
        let columns = ["database", "view", "status", "appends"].map(Into::into).into();
        Ok(Rows { columns, rows: fact(ask.machine(), "views").lines().map(row).collect() })
    });
    for word in ["PAUSE", "STOP", "START"] {
        sim.on_sql(&format!("SYSTEM {word} VIEW ..."), move |ask, query| {
            // The fact `no-pause` is an early patch of 26.3.
            if word == "PAUSE" && !fact(ask.machine(), "no-pause").is_empty() {
                return Err(ask.sql_error(62, "Syntax error"));
            }
            let name = query.sql.split('`').skip(1).step_by(2).collect::<Vec<_>>().join(".");
            turn_view(ask.machine_mut(), &name, |status| match (word, status) {
                ("PAUSE", "Running" | "Ending") => "Ending",
                ("STOP", "Running" | "Ending") => panic!("a refresh of {name} was cut off"),
                ("START", "Ending") => "Running",
                ("START", _) => "Scheduled",
                _ => "Disabled",
            });
            Ok(Rows::default())
        });
    }
    // The fact `read-only` is a table that cannot take rows.
    sim.on_sql(crate::steps::READ_ONLY, |ask, _| {
        let table = fact(ask.machine(), "read-only");
        let rows = if table.is_empty() { vec![] } else { vec![vec![json!(table)]] };
        Ok(Rows { columns: vec!["name".into()], rows })
    });
    sim.on_sql("WITH changes AS (...", |ask, _| {
        // The fact `no-change` says that this version has the same defaults as the one of the pin.
        let total = if fact(ask.machine(), "no-change").is_empty() { 9 } else { 0 };
        let own = fact(ask.machine(), "survey").contains("compatibility");
        let pinned = (own || ask.machine().files.contains_key(PIN)) && fact(ask.machine(), "deaf").is_empty();
        let loose = if pinned { 0 } else { total };
        Ok(Rows { columns: vec!["total".into(), "loose".into()], rows: vec![vec![json!(total), json!(loose)]] })
    });
    // The fact `blocker` is a part of the query that finds something.
    sim.on_sql("SELECT ... AS blocker FROM ...", |ask, query| {
        let part = fact(ask.machine(), "blocker");
        let rows = if !part.is_empty() && query.sql.contains(&part) { vec![vec![json!("app.old")]] } else { vec![] };
        Ok(Rows { columns: vec!["blocker".into()], rows })
    });
    sim.on_sql("SELECT ... FROM system.mutations ...", |_, _| Ok(Rows::default()));
    sim
}

/// One shard of two, and three Keepers on machines of their own.
fn apart(version: &str) -> SimCluster {
    learn(teach(SimCluster::shape(1, 2).separate_keepers(3).table("app.events", 5).version(version)))
}

/// The same with work on the servers, and slow enough to die while something is under way.
fn small(version: &str) -> SimCluster {
    let sim = apart(version);
    sim.with(|state| {
        state.timing.start = 4 * SECOND;
        state.timing.traffic = 5 * SECOND;
        state.timing.topology_lag = 5 * SECOND;
    });
    set(&sim, "s1r1", "pending", "async .\nbuffer app.b\ndistributed app.d");
    set(&sim, "s1r2", "views", "app.v Scheduled\napp.off Disabled");
    sim
}

/// Two shards of two. The first three servers run Keeper too.
fn shared(version: &str) -> SimCluster {
    learn(teach(SimCluster::shape(2, 2).table("app.events", 5).version(version)))
}

struct NoMigration;

#[async_trait]
impl MigrationLock for NoMigration {
    async fn holder(&self, _: &dyn Sql, _: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

#[derive(Clone)]
enum Command {
    Restart(Restart),
    Upgrade(Upgrade),
    Finish,
}

impl Command {
    fn restart(service: Service, node: Option<&str>) -> Self {
        Self::Restart(Restart { service, node: node.map(Into::into), accept_outage: false })
    }

    fn upgrade(service: Service, version: &str) -> Self {
        Self::Upgrade(Upgrade { service, version: version.parse().unwrap(), downgrade: false, accept_outage: false })
    }

    fn downgrade(version: &str) -> Self {
        let version = version.parse().unwrap();
        Self::Upgrade(Upgrade { service: Service::Server, version, downgrade: true, accept_outage: false })
    }

    async fn run(&self, sim: &SimCluster) -> Result<Vec<String>> {
        self.run_in(sim.op_cx()).await
    }

    fn kind_and_subject(&self) -> (&'static str, String) {
        match self {
            Self::Restart(request) => (RESTART, request.subject()),
            Self::Upgrade(request) => (UPGRADE, request.subject()),
            Self::Finish => (FINISH_UPGRADE, FINISH_UPGRADE_SUBJECT.to_owned()),
        }
    }

    async fn plan(&self, cx: &OpCx, operation: &OperationId) -> Result<Plan> {
        match self {
            Self::Restart(request) => restart(cx, operation, request).await,
            Self::Upgrade(request) => upgrade(cx, operation, request).await,
            Self::Finish => finish_upgrade(cx, operation, false).await,
        }
    }

    /// As `kh` does it.
    async fn run_in(&self, cx: OpCx) -> Result<Vec<String>> {
        let (kind, subject) = self.kind_and_subject();
        let begun = begin(cx, kind, &subject, "test", &NoMigration).await?;
        let plan = match self.plan(&begun.cx, &begun.operation).await {
            Ok(plan) => plan,
            Err(error) => {
                begun.release().await;
                return Err(error);
            }
        };
        let ids: BTreeSet<_> = plan.steps.iter().map(|step| step.id().to_owned()).collect();
        assert_eq!(ids.len(), plan.steps.len(), "two steps have one id");
        begun.execute(&plan).await?;
        Ok(plan.will_not)
    }

    async fn refused(&self, sim: &SimCluster) -> Vec<String> {
        rules(self.run(sim).await.map(|_| ()))
    }
}

/// Every one of these was stopped by the command, and none twice.
fn stopped_once(sim: &SimCluster, nodes: &[&str], unit: &str) {
    let note = format!("/run/keephouse/{unit}.stopped-by");
    for node in nodes {
        let note = sim.with(|state| state.machine(node).files.get(&note).map(|file| file.contents.clone()));
        let note = String::from_utf8(note.unwrap_or_default()).unwrap();
        assert!(note.starts_with("stopped "), "{node} was not stopped: {note}\n{}", sim.journal());
        // The order goes out again only when it did not arrive.
        let is_stop = |c: &&Call| c.node == *node && c.text == format!("stop {unit}") && c.outcome == Outcome::Ok;
        let count = sim.journal().0.iter().filter(is_stop).count();
        assert!(count <= 1, "{node} was stopped {count} times\n{}", sim.journal());
    }
}

fn everybody_serves(sim: &SimCluster) {
    sim.with(|state| {
        for machine in &state.machines {
            let name = machine.name();
            assert!(machine.services.keys().all(|unit| machine.runs(unit)), "{name} is not up");
            assert_eq!(machine.tags.get(tags::OP_ID).map_or("", String::as_str), "", "{name} still has a mark");
            if machine.has_role(Role::Server) {
                assert!(machine.in_traffic, "{name} gets no traffic");
                assert_eq!(closed(machine), Vec::<String>::new(), "{name} has ports closed");
                assert_eq!(machine.table("app.events").unwrap().rows(), 5000, "{name} lost rows");
            }
        }
        assert!(state.leader().is_some());
    });
    let journal = sim.journal();
    for call in ["terminate", "keeper_remove", "SYSTEM DROP REPLICA", "DROP TABLE", "stop i-"] {
        assert_eq!(journal.count(call), 0, "{call}\n{journal}");
    }
}

async fn plain(command: Command, sim: SimCluster) -> Result<()> {
    command.run(&sim).await.map(|_| ())
}

/// Lose the reply to every call once. The caller may fail then, and has to get through the next time.
async fn survives_lost_replies(build: impl Fn() -> SimCluster, command: Command, check: impl Fn(&SimCluster)) {
    let sim = build();
    command.run(&sim).await.unwrap();
    let mut before = BTreeMap::new();
    for call in sim.journal().0 {
        let skip: &mut u32 = before.entry(call.kind.as_str()).or_default();
        let sim = build();
        sim.inject(On::next(call.kind).after(*skip), Fault::ReplyLost);
        *skip += 1;
        if command.run(&sim).await.is_err()
            && let Err(error) = command.run(&sim).await
        {
            panic!("the reply to `{call}` was lost, and running it again failed: {error}\n{}", sim.journal());
        }
        sim.journal().assert_all_answered();
        check(&sim);
    }
}

fn changes(call: &Call) -> bool {
    match call.kind {
        Kind::Run => !["look", "ask", "packages: is-", "packages: list"].iter().any(|look| call.text.starts_with(look)),
        Kind::SetTags | Kind::DetachTraffic | Kind::AttachTraffic | Kind::PutFile | Kind::Execute => true,
        // The lock is renewed all the time.
        Kind::KeeperCreate | Kind::KeeperDelete | Kind::KeeperLead => true,
        _ => false,
    }
}

/// Kill the command before and after every call that changes something, and run it again. A run that
/// is killed while it only looks leaves what the last change has left.
fn survives(build: impl Fn() -> SimCluster + Sync, command: &Command, check: impl Fn(&SimCluster) + Sync) {
    let paused = || tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
    let calls = paused().block_on(async {
        let sim = build();
        command.run(&sim).await.unwrap();
        check(&sim);
        sim.journal().0
    });
    let numbers = calls.iter().enumerate().filter(|(_, call)| changes(call)).map(|(i, _)| i + 1);
    let points: Vec<_> = numbers
        .flat_map(|number| [CrashPoint::Before(number), CrashPoint::After(number)])
        .flat_map(|point| [(point, Duration::ZERO), (point, Duration::from_secs(3600))])
        .collect();
    assert!(points.len() > 40, "it changed next to nothing");
    // Thousands of runs, so the points are dealt out to some threads.
    let crash = async |point: CrashPoint, pause: Duration| {
        let sim = build();
        assert!(sim.run_until(point, |sim| plain(command.clone(), sim)).await.is_none(), "not killed");
        tokio::time::advance(pause).await;
        if let Err(error) = command.run(&sim).await {
            panic!("killed at {point:?}, the second run fails after {pause:?}: {error}\n{}", sim.journal());
        }
        sim.journal().assert_all_answered();
        check(&sim);
    };
    std::thread::scope(|scope| {
        for hand in points.chunks(points.len().div_ceil(8)) {
            let (crash, paused) = (&crash, &paused);
            scope.spawn(move || {
                for (point, pause) in hand {
                    paused().block_on(crash(*point, *pause));
                }
            });
        }
    });
}

/// The restart of one server, in the order that loses nothing.
fn s1r1_restarted(sim: &SimCluster) {
    everybody_serves(sim);
    stopped_once(sim, &["s1r1"], "clickhouse-server");
    let journal = sim.journal();
    assert_eq!(journal.count("s1r2 run stop"), 0, "{journal}");
    journal.assert_order(&["s1r1 detach_traffic", "STOP LISTEN", "FLUSH", "s1r1 run systemctl stop"]);
    journal.assert_order(&["s1r1 run systemctl stop", "s1r1 run start clickhouse-server"]);
}

#[tokio::test(start_paused = true)]
async fn the_restart_of_a_server_survives_a_crash_anywhere() {
    let command = Command::restart(Service::Server, Some("s1r1"));
    // A run that dies after it has said in the lock that it is finished has nothing left. The next one is a new restart.
    let was_finished = Cell::new(false);
    let run = |sim: SimCluster| {
        was_finished.set(sim.with(|state| {
            let lock = state.keeper.keys.iter().find(|(path, _)| path.ends_with("/lock"));
            lock.is_some_and(|(_, key)| key.data == "free" || key.data.contains(r#""finished":true"#))
        }));
        plain(command.clone(), sim)
    };
    let check = |sim: &SimCluster| if was_finished.get() { everybody_serves(sim) } else { s1r1_restarted(sim) };
    let crashes = crash_everywhere(|| small(NEW), run, check).await;
    assert!(crashes > 100, "only {crashes} crashes");
}

#[tokio::test(start_paused = true)]
async fn the_restart_of_a_server_survives_a_lost_reply_anywhere() {
    survives_lost_replies(|| small(NEW), Command::restart(Service::Server, Some("s1r1")), s1r1_restarted).await;
}

#[test]
fn a_rolling_restart_stops_each_server_once() {
    survives(
        || shared(NEW),
        &Command::restart(Service::Server, None),
        |sim| {
            everybody_serves(sim);
            stopped_once(sim, &["s1r1", "s1r2", "s2r1", "s2r2"], "clickhouse-server");
            assert_eq!(sim.journal().count("run stop clickhouse-keeper"), 0);
        },
    );
}

fn led_by_s1r1() -> SimCluster {
    let sim = shared(NEW);
    sim.with(|state| state.set_leader(1));
    sim
}

#[test]
fn a_rolling_restart_of_keeper_keeps_the_quorum_and_the_servers() {
    survives(led_by_s1r1, &Command::restart(Service::Keeper, None), |sim| {
        everybody_serves(sim);
        stopped_once(sim, &["s1r1", "s1r2", "s2r1"], "clickhouse-keeper");
        let journal = sim.journal();
        assert_eq!(journal.count("run stop clickhouse-server"), 0, "{journal}");
        assert_eq!(journal.count("detach_traffic"), 0, "{journal}");
    });
}

#[tokio::test(start_paused = true)]
async fn the_leader_of_keeper_is_restarted_last() {
    let sim = led_by_s1r1();
    Command::restart(Service::Keeper, None).run(&sim).await.unwrap();
    sim.journal().assert_order(&["s2r1 run stop", "keeper_lead", "s1r1 run stop"]);
    assert_eq!(sim.journal().count("keeper_lead"), 1, "the leadership moves once");
}

fn file(sim: &SimCluster, node: &str, path: &str) -> Option<String> {
    sim.with(|state| state.machine(node).files.get(path).map(|file| String::from_utf8(file.contents.clone()).unwrap()))
}

fn version(sim: &SimCluster, node: &str) -> String {
    sim.with(|state| state.machine(node).clickhouse.version.clone())
}

const SERVERS: [&str; 4] = ["s1r1", "s1r2", "s2r1", "s2r2"];

fn servers_upgraded(sim: &SimCluster) {
    everybody_serves(sim);
    stopped_once(sim, &SERVERS, "clickhouse-server");
    for node in SERVERS {
        assert_eq!(version(sim, node), NEW, "{node}");
        assert_eq!(get(sim, node, "held").unwrap_or_default(), NEW, "{node} is not held");
        assert!(file(sim, node, PIN).unwrap().contains("<compatibility>26.3</compatibility>"), "{node}");
        let journal = sim.journal();
        journal.assert_order(&[&format!("{node} put_file {PIN}"), "packages: install"]);
        journal.assert_order(&[&format!("{node} run packages: download"), "run systemctl stop"]);
        journal.assert_order(&[&format!("{node} run {}", trial::LABEL), "run systemctl stop"]);
    }
}

#[test]
fn an_upgrade_of_the_servers_survives_a_crash_at_every_change() {
    survives(|| shared(OLD), &Command::upgrade(Service::Server, NEW), servers_upgraded);
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_of_the_servers_survives_a_lost_reply_anywhere() {
    let build = || apart(OLD);
    survives_lost_replies(build, Command::upgrade(Service::Server, NEW), |sim| {
        everybody_serves(sim);
        for node in ["s1r1", "s1r2"] {
            assert_eq!(version(sim, node), NEW, "{node}");
            assert!(file(sim, node, PIN).is_some(), "{node}");
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_pins_keeper_on_the_same_machines_and_tells_what_is_left() {
    let sim = shared(OLD);
    let will_not = Command::upgrade(Service::Server, NEW).run(&sim).await.unwrap().join("\n");
    servers_upgraded(&sim);
    for node in ["s1r1", "s1r2", "s2r1"] {
        assert!(file(&sim, node, KEEPER_PIN).unwrap().contains(">6<"), "{node}");
        let journal = sim.journal();
        journal.assert_order(&[&format!("{node} run packages: install"), &format!("{node} put_file {KEEPER_PIN}")]);
    }
    assert_eq!(file(&sim, "s2r2", KEEPER_PIN), None, "no Keeper runs there");
    assert!(will_not.contains("--keeper"), "{will_not}");
    assert!(will_not.contains("Check your queries against the changelog from 26.3 to 26.8"), "{will_not}");
    assert!(will_not.contains("Check how long the cluster has run its version"), "{will_not}");
    assert!(will_not.contains("Remove the compatibility pin for 26.3") && will_not.contains("--finish"), "{will_not}");

    let calls = sim.journal().0.len();
    let will_not = Command::upgrade(Service::Server, NEW).run(&sim).await.unwrap().join("\n");
    nothing_changed(&sim, calls);
    for node in SERVERS {
        assert!(will_not.contains(&format!("Touch {node}. It runs {NEW} already")), "{will_not}");
    }
}

/// The lock comes and goes.
fn nothing_changed(sim: &SimCluster, since: usize) {
    let calls = sim.journal().0;
    let lock = [Kind::KeeperCreate, Kind::KeeperDelete];
    let changed: Vec<_> = calls[since..].iter().filter(|c| changes(c) && !lock.contains(&c.kind)).collect();
    assert!(changed.is_empty(), "{changed:?}");
}

/// Servers on the new version, Keeper on the old one, on machines of its own.
fn keepers_left() -> SimCluster {
    let sim = apart(OLD);
    sim.with(|state| {
        state.set_leader(2);
        for node in ["s1r1", "s1r2"] {
            state.machine_mut(node).clickhouse.version = NEW.into();
        }
    });
    sim
}

fn keepers_upgraded(sim: &SimCluster) {
    everybody_serves(sim);
    for node in ["k1", "k2", "k3"] {
        assert_eq!(version(sim, node), NEW, "{node}");
        assert!(file(sim, node, KEEPER_PIN).unwrap().contains(">6<"), "{node}");
    }
    assert_eq!(sim.journal().count("run stop clickhouse-server"), 0);
}

#[test]
fn an_upgrade_of_keeper_survives_a_crash_at_every_change() {
    survives(keepers_left, &Command::upgrade(Service::Keeper, NEW), |sim| {
        keepers_upgraded(sim);
        stopped_once(sim, &["k1", "k2", "k3"], "clickhouse-keeper");
        for node in ["k1", "k2", "k3"] {
            assert_eq!(get(sim, node, "held").unwrap_or_default(), NEW, "{node} is not held");
            // The old version does not start with this file.
            sim.journal().assert_order(&[&format!("{node} run stop"), &format!("{node} put_file {KEEPER_PIN}")]);
        }
    });
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_of_keeper_survives_a_lost_reply_anywhere() {
    survives_lost_replies(keepers_left, Command::upgrade(Service::Keeper, NEW), keepers_upgraded).await;
}

#[tokio::test(start_paused = true)]
async fn the_leader_of_keeper_is_upgraded_last() {
    let sim = keepers_left();
    Command::upgrade(Service::Keeper, NEW).run(&sim).await.unwrap();
    sim.journal().assert_order(&["k1 run stop", "k3 run stop", "keeper_lead", "k2 run stop"]);
}

#[tokio::test(start_paused = true)]
async fn a_member_that_was_upgraded_without_the_pin_writes_a_new_snapshot_first() {
    let sim = keepers_left();
    sim.with(|state| state.machine_mut("k1").clickhouse.version = NEW.into());
    Command::upgrade(Service::Keeper, NEW).run(&sim).await.unwrap();
    keepers_upgraded(&sim);
    sim.journal().assert_order(&["k1 put_file", &format!("k1 run {}", keeper::TAKE_SNAPSHOT_LABEL), "run stop"]);
    assert_eq!(sim.journal().count("k1 run stop"), 0);
}

fn upgraded() -> SimCluster {
    let sim = shared(NEW);
    pin_servers(&sim);
    let pin = keephouse_bootstrap::keeper_compatibility_pin().contents;
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|m| m.has_role(Role::Keeper)) {
            let file = File { contents: pin.clone().into(), mode: 0o644, owner: "root:root".into() };
            machine.files.insert(KEEPER_PIN.into(), file);
        }
    });
    sim
}

#[test]
fn the_second_half_of_an_upgrade_survives_a_crash_at_every_change() {
    survives(upgraded, &Command::Finish, |sim| {
        everybody_serves(sim);
        stopped_once(sim, &SERVERS, "clickhouse-server");
        for node in SERVERS {
            assert_eq!((file(sim, node, PIN), file(sim, node, KEEPER_PIN)), (None, None), "{node}");
        }
    });
}

#[tokio::test(start_paused = true)]
async fn the_second_half_restarts_nobody_without_a_pin() {
    let sim = shared(NEW);
    let will_not = Command::Finish.run(&sim).await.unwrap().join("\n");
    assert!(will_not.contains("Restart a server"), "{will_not}");
    nothing_changed(&sim, 0);
}

/// Write files as an earlier upgrade from 26.3 has left them.
fn pin_servers(sim: &SimCluster) {
    let pin = compatibility_pin("26.3.0.0".parse().unwrap(), "default", false, NEW.parse().unwrap());
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|m| m.has_role(Role::Server)) {
            let file = File { contents: pin.contents.clone().into(), mode: 0o644, owner: "root:root".into() };
            machine.files.insert(PIN.into(), file);
        }
    });
}

#[tokio::test(start_paused = true)]
async fn the_pin_of_keeper_stays_until_every_member_is_new() {
    let sim = keepers_left();
    pin_servers(&sim);
    sim.with(|state| {
        let k1 = state.machine_mut("k1");
        k1.clickhouse.version = NEW.into();
        let file = File { contents: "pin".into(), mode: 0o644, owner: "root:root".into() };
        k1.files.insert(KEEPER_PIN.into(), file);
    });
    let will_not = Command::Finish.run(&sim).await.unwrap().join("\n");
    assert!(will_not.contains("Remove the pin of Keeper, because k2"), "{will_not}");
    assert_eq!((file(&sim, "s1r1", PIN), file(&sim, "k1", KEEPER_PIN)), (None, Some("pin".into())));
    everybody_serves(&sim);
}

#[tokio::test(start_paused = true)]
async fn a_downgrade_goes_back_while_the_pin_works_and_then_the_pin_can_go() {
    let sim = apart(NEW);
    pin_servers(&sim);
    let back = Command::downgrade(OLD);
    set(&sim, "s1r2", "deaf", "1");
    assert_eq!(back.refused(&sim).await, ["no-way-back"]);
    set(&sim, "s1r2", "deaf", "");
    let will_not = back.run(&sim).await.unwrap().join("\n");
    assert!(will_not.contains("Undo what the compatibility pin does not cover"), "{will_not}");
    everybody_serves(&sim);
    for node in ["s1r1", "s1r2"] {
        assert_eq!(version(&sim, node), OLD);
        // The pin names this very version, so no default has changed since.
        set(&sim, node, "no-change", "1");
    }
    assert!(sim.journal().0.iter().any(|c| c.text == "packages: install" && c.full.contains("verb=downgrade")));

    Command::Finish.run(&sim).await.unwrap();
    everybody_serves(&sim);
    assert_eq!((file(&sim, "s1r1", PIN), file(&sim, "s1r2", PIN)), (None, None));
}

/// Refused before anything is changed.
async fn refuses(what: &str, build: impl Fn() -> SimCluster, command: Command, rule: &str) {
    let sim = build();
    let found = command.refused(&sim).await;
    assert!(found.iter().all(|found| found == rule) && !found.is_empty(), "{what}: {found:?} instead of {rule}");
    nothing_changed(&sim, 0);
}

fn with(sim: SimCluster, node: &str, name: &str, value: &str) -> SimCluster {
    set(&sim, node, name, value);
    sim
}

/// More of what the look at a machine says.
fn seen(sim: SimCluster, line: &str) -> SimCluster {
    with(sim, "s1r2", "survey", line)
}

#[tokio::test(start_paused = true)]
async fn queries_that_a_stop_cuts_off_are_told() {
    let restart = Command::restart(Service::Server, None);
    let sim = with(shared(NEW), "s1r1", "survey", "waits-for-queries 1");
    let told = |will_not: Vec<String>| will_not.into_iter().find(|line| line.contains("in the moment of the stop"));
    let line = told(restart.run(&sim).await.unwrap()).unwrap();
    assert!(line.contains("s1r2, s2r1, s2r2") && !line.contains("s1r1"), "{line}");
    for node in SERVERS {
        set(&sim, node, "survey", "waits-for-queries true");
    }
    // ClickHouse waits then, and still turns away what comes after the signal.
    let line = told(Command::restart(Service::Server, None).run(&sim).await.unwrap()).unwrap();
    assert!(line.contains("can fail once") && !line.contains("shutdown_wait_unfinished_queries"), "{line}");
    let alone = learn(teach(SimCluster::shape(1, 1).separate_keepers(3).table("app.events", 5).version(NEW)));
    let outage = Restart { service: Service::Server, node: None, accept_outage: true };
    assert_eq!(told(Command::Restart(outage).run(&alone).await.unwrap()), None);
}

#[tokio::test(start_paused = true)]
async fn a_restart_that_loses_something_is_refused() {
    let restart = Command::restart(Service::Server, None);
    let alone = || learn(teach(SimCluster::shape(1, 1).separate_keepers(3).table("app.events", 5).version(NEW)));
    refuses("one replica", alone, restart.clone(), "only-replica").await;
    let local = || {
        let sim = shared(NEW);
        sim.with(|state| state.add_local_table("s1r2", "app.local", 10));
        sim
    };
    refuses("a table without replication", local, restart.clone(), "unreplicated-data").await;
    refuses("a changed unit", || seen(shared(NEW), "stop-timeout 90"), restart.clone(), "unit-changed").await;
    refuses("two signals", || seen(shared(NEW), "one-signal "), restart.clone(), "unit-changed").await;
    refuses("Keeper inside", || seen(shared(NEW), "keeper-unit inactive"), restart.clone(), "keeper-embedded").await;
    refuses("new packages", || with(shared(NEW), "s1r2", "binary", "26.8.80.1"), restart.clone(), "version-changed")
        .await;
    refuses("an odd profile", || seen(shared(NEW), "profile a b><c"), restart.clone(), "profile-name").await;
    let down = || {
        let sim = shared(NEW);
        sim.with(|state| state.machine_mut("s2r1").services.insert("clickhouse-server".into(), false));
        sim
    };
    refuses("a server that is down", down, restart.clone(), "service-down").await;
    let error = Command::restart(Service::Server, Some("s9r9")).run(&shared(NEW)).await.unwrap_err();
    assert!(matches!(&error, Error::NotFound(what) if what.contains("s9r9")), "{error}");

    for build in [alone, local] {
        let sim = build();
        let request = Restart { service: Service::Server, node: None, accept_outage: true };
        Command::Restart(request).run(&sim).await.unwrap();
        everybody_serves(&sim);
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_that_does_not_answer_stops_a_plan_that_needs_it() {
    let sim = shared(NEW);
    sim.with(|state| state.machine_mut("s1r2").reachable = false);
    let found = Command::upgrade(Service::Server, "26.12.5.12").refused(&sim).await;
    assert!(found.contains(&"node-unknown".to_owned()), "{found:?}");
    nothing_changed(&sim, 0);
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_that_cannot_work_is_refused() {
    let to = |version: &str| Command::upgrade(Service::Server, version);
    refuses("over an LTS line", || shared(OLD), to("26.12.5.12"), "version-gap").await;
    refuses("no such version", || shared(OLD), to("26.8.1.1"), "version-not-available").await;
    refuses("an older version", || apart(NEW), to(OLD), "downgrade").await;
    refuses("older, and no pin", || apart(NEW), Command::downgrade(OLD), "no-way-back").await;
    refuses("not from packages", || seen(shared(OLD), "manager "), to(NEW), "not-from-packages").await;
    refuses("a Keeper flag", || seen(shared(OLD), "keeper-flags yes"), to(NEW), "keeper-flags").await;
    refuses("a setting of its own", || seen(shared(OLD), "compatibility 26.6"), to(NEW), "compatibility-set").await;
    let three = || {
        let sim = shared(OLD);
        sim.with(|state| state.machine_mut("s1r2").clickhouse.version = "26.5.1.1".into());
        sim
    };
    refuses("a third version", three, to(NEW), "mixed-versions").await;
    refuses("not finished", upgraded, to("26.12.5.12"), "upgrade-not-finished").await;
    refuses("Keeper cannot go back", upgraded, Command::downgrade(OLD), "keeper-newer").await;

    let old_enough = seen(shared(OLD), "compatibility 26.3");
    let will_not = to(NEW).run(&old_enough).await.unwrap().join("\n");
    assert!(will_not.contains("Change `compatibility` = 26.3 in the default profile of s1r2"), "{will_not}");
}

#[tokio::test(start_paused = true)]
async fn what_the_changelog_forbids_is_refused_only_on_the_way() {
    let to = |version: &str| Command::upgrade(Service::Server, version);
    let rule = "changelog-blocker";
    for part in ["LIBRARY"] {
        refuses(part, || with(shared(OLD), "s1r2", "blocker", part), to(NEW), rule).await;
    }
    for part in ["enable_analyzer", "WindowView", "ZXC", "from_env", "KeeperMap", "ie_join"] {
        refuses(part, || with(shared(NEW), "s1r2", "blocker", part), to("26.12.5.12"), rule).await;
        to(NEW).run(&with(shared(OLD), "s1r2", "blocker", part)).await.unwrap();
    }
    for line in ["no-avx2 yes", "deduplication old_separate_hashes", "metrika yes"] {
        refuses(line, || seen(shared(OLD), line), to(NEW), rule).await;
        to("26.12.5.12").run(&seen(shared(NEW), line)).await.unwrap();
    }
    refuses("preload", || seen(shared(NEW), "preload yes"), to("26.12.5.12"), rule).await;
}

/// A cluster of both cannot answer queries when a 26.12 names its join algorithms to an older server.
#[tokio::test(start_paused = true)]
async fn servers_on_both_sides_of_the_renamed_join_algorithm_keep_the_old_one() {
    let has_joins = |sim: &SimCluster| {
        let pin = |node: &str| sim.with(|state| state.machine(node).files[PIN].contents.clone());
        let line = format!("<join_algorithm>{OLD_JOINS}</join_algorithm>");
        SERVERS.map(|node| String::from_utf8(pin(node)).unwrap().contains(&line))
    };
    let upgrade = Command::upgrade(Service::Server, "26.12.5.12");
    let sim = shared(NEW);
    let will_not = upgrade.run(&sim).await.unwrap().join("\n");
    assert!(will_not.contains("Use the join algorithm `ie_join`"), "{will_not}");
    assert_eq!(has_joins(&sim), [true; 4]);
    // On the way back it is the same file.
    Command::downgrade(NEW).run(&sim).await.unwrap();
    assert_eq!(sim.journal().count(&format!("put_file {PIN}")), 4, "{}", sim.journal());

    let sim = shared(OLD);
    let will_not = Command::upgrade(Service::Server, NEW).run(&sim).await.unwrap().join("\n");
    assert!(!will_not.contains("ie_join"), "{will_not}");
    assert_eq!(has_joins(&sim), [false; 4]);

    // The operator's own choice stays, but it has to be there when `compatibility` is one too.
    let sim = seen(shared(NEW), "join-algorithm full_sorting_merge");
    upgrade.run(&sim).await.unwrap();
    assert_eq!(has_joins(&sim), [true, false, true, true]);
    refuses("own pin", || seen(shared(NEW), "compatibility 26.8"), upgrade.clone(), "join-algorithm").await;
    upgrade.run(&seen(shared(NEW), "compatibility 26.8\njoin-algorithm hash")).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_of_keeper_that_cannot_work_is_refused() {
    let to = |version: &str| Command::upgrade(Service::Keeper, version);
    let old = || apart(OLD);
    refuses("before the servers", old, to(NEW), "servers-first").await;
    refuses("before the packages of the server", || shared(OLD), to(NEW), "servers-first").await;
    let other = || with(shared(NEW), "s1r2", "binary", "26.8.90.1");
    refuses("other packages of the server", other, to(NEW), "servers-first").await;
    refuses("back", || shared(NEW), to(OLD), "keeper-downgrade").await;
    let flags = || with(keepers_left(), "k2", "survey", "keeper-flags yes");
    refuses("a flag", flags, to(NEW), "keeper-flags").await;
}

#[tokio::test(start_paused = true)]
async fn the_second_half_waits_for_all_servers_and_mutations() {
    let mixed = || {
        let sim = upgraded();
        sim.with(|state| state.machine_mut("s2r2").clickhouse.version = OLD.into());
        sim
    };
    refuses("mixed", mixed, Command::Finish, "mixed-versions").await;
    let mutating = || {
        let sim = upgraded();
        sim.on_sql("SELECT ... FROM system.mutations ...", |_, _| {
            let row = [
                ("database", json!("app")),
                ("table", json!("events")),
                ("mutation_id", json!("mutation_1.txt")),
                ("command", json!("(DELETE WHERE 1)")),
                ("age_secs", json!(60)),
                ("parts_to_do", json!(1)),
                ("latest_failed_part", json!("")),
                ("latest_fail_reason", json!("")),
            ];
            Ok(Rows {
                columns: row.iter().map(|(name, _)| (*name).into()).collect(),
                rows: vec![row.map(|c| c.1).into()],
            })
        });
        sim
    };
    refuses("mutation", mutating, Command::Finish, "mutations-running").await;
}

/// Stopped by a problem that shows only while the command works.
async fn halts(sim: &SimCluster, command: Command, rule: &str) {
    let found = command.refused(sim).await;
    assert!(found.contains(&rule.to_owned()), "{found:?} instead of {rule}\n{}", sim.journal());
}

#[tokio::test(start_paused = true)]
async fn a_configuration_that_does_not_start_stops_no_server() {
    for (verdict, rule) in [
        ("refused Code: 36. DB::Exception: bad\n", "configuration-refused"),
        ("cannot no unshare here\n", "trial-failed"),
        ("unanswered Code: 516. DB::Exception: no such user\n", "trial-failed"),
        ("ready\n9\ta, b\t2\n", "pin-not-effective"),
    ] {
        let sim = with(shared(OLD), "s2r2", "trial", verdict);
        halts(&sim, Command::upgrade(Service::Server, NEW), rule).await;
        assert_eq!(sim.journal().count("run stop"), 0, "{}", sim.journal());
        everybody_serves(&sim);
    }
    let sim = with(shared(NEW), "s2r2", "trial", "refused Code: 36. DB::Exception: bad\n");
    let refused = Command::restart(Service::Server, None).run(&sim).await;
    // Nothing has changed yet, so there is nothing to go on with.
    assert!(matches!(&refused, Err(Error::Refused(why)) if why[0].rule == "configuration-refused"), "{refused:?}");
    assert_eq!(sim.journal().count("run stop"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_names_the_flag_that_accepts_what_is_refused() {
    let alone = learn(teach(SimCluster::shape(1, 1).separate_keepers(3).table("app.events", 5).version(NEW)));
    let local = shared(NEW);
    local.with(|state| state.add_local_table("s1r2", "app.local", 10));
    let restart = || Command::restart(Service::Server, None);
    for (sim, command, flag) in [
        (alone, restart(), "--accept-outage"),
        (local, restart(), "--accept-outage"),
        (apart(NEW), Command::upgrade(Service::Server, OLD), "--downgrade"),
    ] {
        let refused = command.run(&sim).await.unwrap_err().to_string();
        assert!(refused.contains(flag), "{refused}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_server_that_cannot_be_drained_gets_its_clients_back() {
    let restart = Command::restart(Service::Server, Some("s1r2"));
    let cases = [("read-only", "app.gone", "", "rows-cannot-be-flushed"), ("queries", "1", "0", "still-busy")];
    for (name, value, none, rule) in cases {
        let sim = with(with(small(NEW), "s1r2", "pending", "async ."), "s1r2", name, value);
        set(&sim, "s1r1", "pending", "");
        let refused = restart.run(&sim).await.map(|_| ());
        // A restart has no flag for that.
        assert!(!format!("{refused:?}").contains("--accept"), "{refused:?}");
        let found = rules(refused);
        assert!(found.contains(&"back-in-service".to_owned()), "{found:?}");
        assert!(found.contains(&rule.to_owned()), "{found:?} instead of {rule}");
        assert_eq!(sim.journal().count("run stop"), 0, "{}", sim.journal());
        let views = get(&sim, "s1r2", "views");
        assert_eq!(views.as_deref(), Some("app.v Scheduled\napp.off Disabled"), "not as it was before");
        everybody_serves(&sim);
        set(&sim, "s1r2", name, none);
        restart.run(&sim).await.unwrap();
        everybody_serves(&sim);
    }
}

#[tokio::test(start_paused = true)]
async fn rows_that_never_stop_coming_do_not_hold_up_a_restart() {
    let sim = apart(NEW);
    let clients = sim.clone();
    // At every moment s1r1 has a part that s1r2 is still fetching.
    let flow = move || {
        clients.with(|state| {
            if state.machine("s1r1").runs("clickhouse-server") {
                state.lag("s1r2", 3 * SECOND, Some(3 * SECOND));
                state.insert("s1r1", "app.events", 1);
            }
        });
    };
    flow();
    tokio::spawn(async move {
        loop {
            sleep(SECOND).await;
            flow();
        }
    });
    Command::restart(Service::Server, Some("s1r1")).run(&sim).await.unwrap();
    stopped_once(&sim, &["s1r1"], "clickhouse-server");
    sim.journal().assert_order(&["s1r2 execute SYSTEM SYNC REPLICA `app`.`events` LIGHTWEIGHT", "s1r1 run stop"]);
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_cannot_fetch_keeps_the_server_in_service() {
    let sim = apart(NEW);
    sim.with(|state| {
        state.lag("s1r2", 5 * SECOND, None);
        state.insert("s1r1", "app.events", 1);
    });
    let found = Command::restart(Service::Server, Some("s1r1")).refused(&sim).await;
    assert_eq!(found, ["drain-failed", "back-in-service"]);
    assert_eq!(stops(&sim, 0), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_table_that_no_peer_has_keeps_the_server_in_service() {
    let sim = apart(NEW);
    sim.with(|state| {
        state.add_replicated_table("app.fresh", 1);
        state.machine_mut("s1r2").clickhouse.databases.get_mut("app").unwrap().tables.remove("fresh");
    });
    let found = Command::restart(Service::Server, Some("s1r1")).refused(&sim).await;
    assert!(found.contains(&"back-in-service".to_owned()), "{found:?}");
    assert_eq!(stops(&sim, 0), Vec::<String>::new());
    everybody_serves(&sim);
}

/// A view on s1r2 whose refreshes take 20 seconds each, with a moment between them.
fn refreshing(no_pause: &str) -> SimCluster {
    let sim = with(with(small(NEW), "s1r2", "views", "app.v Running appends"), "s1r2", "no-pause", no_pause);
    set(&sim, "s1r2", "queries", "1");
    let view = sim.clone();
    tokio::spawn(async move {
        loop {
            sleep(20 * SECOND).await;
            let turn = |from: &'static str, to: &'static str| {
                let turn = move |status: &str| if status == from { to } else { "Disabled" };
                view.with(|state| {
                    let s1r2 = state.machine_mut("s1r2");
                    if fact(s1r2, "views").contains(from) {
                        turn_view(s1r2, "app.v", turn);
                    }
                });
            };
            turn("Ending", "Disabled");
            turn("Running", "Scheduled");
            sleep(3 * SECOND).await;
            turn("Scheduled", "Running");
        }
    });
    sim
}

/// The simulator panics when a refresh is cut off, and when a server stops with an active view.
#[tokio::test(start_paused = true)]
async fn views_that_refresh_all_the_time_end_their_refresh_before_the_stop() {
    for no_pause in ["", "yes"] {
        let sim = refreshing(no_pause);
        let will_not = Command::restart(Service::Server, Some("s1r2")).run(&sim).await.unwrap().join("\n");
        everybody_serves(&sim);
        stopped_once(&sim, &["s1r2"], "clickhouse-server");
        assert!(will_not.contains("Keep views with APPEND from adding rows once more: app.v"), "{will_not}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_refresh_that_does_not_end_gives_the_server_back() {
    let sim = with(
        with(small(NEW), "s1r2", "views", "app.v Running\napp.w Scheduled\napp.off Disabled"),
        "s1r2",
        "queries",
        "1",
    );
    let start = Instant::now();
    let found = Command::restart(Service::Server, Some("s1r2")).refused(&sim).await;
    assert_eq!(found, ["views-refreshing", "back-in-service"]);
    assert!(start.elapsed() > QUERIES && start.elapsed() < 2 * QUERIES, "{:?}", start.elapsed());
    assert_eq!(get(&sim, "s1r2", "views").unwrap(), "app.v Running\napp.w Scheduled\napp.off Disabled");
    assert_eq!(stops(&sim, 0), Vec::<String>::new());
    everybody_serves(&sim);
}

#[tokio::test(start_paused = true)]
async fn what_a_restart_does_to_views_is_told() {
    let views = "app.adds Scheduled appends\napp.whole Scheduled\napp.off Disabled appends";
    let told = |will_not: Vec<String>| -> Vec<String> {
        will_not.into_iter().filter(|line| line.contains("views stopped") || line.contains("APPEND")).collect()
    };
    let sim = with(shared(NEW), "s2r1", "views", views);
    let lines = told(Command::restart(Service::Server, None).run(&sim).await.unwrap());
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("stopped on s2r1 now: app.off."), "{lines:?}");
    assert!(lines[1].contains("once more: app.adds."), "{lines:?}");
    // 26.12 starts without that.
    let sim = with(shared(NEW), "s2r1", "views", views);
    let lines = told(Command::upgrade(Service::Server, "26.12.5.12").run(&sim).await.unwrap());
    assert!(lines.len() == 1 && lines[0].contains("app.off"), "{lines:?}");
}

#[tokio::test(start_paused = true)]
async fn a_look_that_fails_for_a_moment_is_repeated_and_one_that_goes_on_failing_ends_the_drain() {
    let restart = Command::restart(Service::Server, Some("s1r2"));
    let looks = On::next(Kind::Query).matching("s1r2 query SELECT r.database AS database, r.view AS view");
    let sim = small(NEW);
    sim.inject(looks.clone().times(5), Fault::Fails("(total) memory limit exceeded".into()));
    restart.run(&sim).await.unwrap();
    everybody_serves(&sim);

    let sim = small(NEW);
    sim.inject(looks.always(), Fault::Fails("(total) memory limit exceeded".into()));
    let found = restart.refused(&sim).await;
    assert_eq!(found, ["drain-failed", "back-in-service"]);
    assert_eq!(stops(&sim, 0), Vec::<String>::new());
    everybody_serves(&sim);
}

/// One call fails or gets no answer, as on a busy machine. No run may end for that with a service that is
/// down or has no clients: it would stay so until somebody looks.
fn takes_one_failure(build: impl Fn() -> SimCluster + Sync, command: &Command, unit: &str) {
    let paused = || tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
    let calls = paused().block_on(async {
        let sim = build();
        command.run(&sim).await.unwrap();
        sim.journal().0
    });
    let marked = calls.iter().position(|call| call.kind == Kind::SetTags).unwrap();
    let mut before = BTreeMap::new();
    let mut points = Vec::new();
    for (number, call) in calls.iter().enumerate() {
        let skip: &mut u32 = before.entry(call.kind.as_str()).or_default();
        // The lock has rules of its own.
        let is_lock = matches!(call.kind, Kind::KeeperCreate | Kind::KeeperSet | Kind::KeeperDelete | Kind::KeeperGet);
        if number > marked && !is_lock {
            points.push((call, *skip));
        }
        *skip += 1;
    }
    let ended = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for share in 0..8 {
            let (points, ended, build) = (&points, &ended, &build);
            scope.spawn(move || {
                for (call, skip) in points.iter().skip(share).step_by(8) {
                    // Only these calls have a time limit in the simulator.
                    let can_hang = matches!(call.kind, Kind::Run | Kind::Query | Kind::Execute)
                        // Their own limits are ten minutes and an hour, and then they have failed.
                        && !["look at what ClickHouse has left", "start clickhouse"].iter().any(|l| call.text.starts_with(l));
                    let hangs = can_hang.then_some(Fault::Hangs);
                    for fault in hangs.into_iter().chain([Fault::Fails("no answer".into())]) {
                        let sim = build();
                        sim.inject(On::next(call.kind).after(*skip), fault.clone());
                        let done = paused().block_on(command.run(&sim));
                        let serves = sim.with(|state| {
                            let s1r1 = state.machine("s1r1");
                            s1r1.runs(unit) && s1r1.in_traffic
                        });
                        match done {
                            Ok(_) => stopped_once(&sim, &["s1r1"], unit),
                            Err(_) if serves => {}
                            Err(error) => ended.lock().unwrap().push(format!("{fault:?} at {call}: {error}")),
                        }
                    }
                }
            });
        }
    });
    let ended = ended.into_inner().unwrap();
    assert!(ended.is_empty(), "{} of {}: {ended:#?}", ended.len(), points.len());
}

#[test]
fn a_restart_takes_one_failure() {
    takes_one_failure(|| small(NEW), &Command::restart(Service::Server, Some("s1r1")), "clickhouse-server");
}

#[test]
fn a_restart_of_keeper_takes_one_failure() {
    takes_one_failure(|| shared(NEW), &Command::restart(Service::Keeper, Some("s1r1")), "clickhouse-keeper");
}

/// Fails each run with this error.
struct Failing(fn() -> Error, Arc<Mutex<u32>>);

#[async_trait]
impl Step for Failing {
    fn id(&self) -> &str {
        "failing"
    }

    fn title(&self) -> String {
        "Fail".into()
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, _: &OpCx) -> Result<StepState> {
        Ok(StepState::Ready)
    }

    async fn run(&self, _: &OpCx) -> Result<()> {
        *self.1.lock().unwrap() += 1;
        Err((self.0)())
    }
}

#[tokio::test(start_paused = true)]
async fn whoever_loses_the_lock_or_is_refused_does_not_try_again() {
    let cx = apart(NEW).op_cx();
    let silent = || Refusal::new("node-silent", "no answer").into();
    let cases: [(fn() -> Error, u32); 5] = [
        (|| Error::Locked("somebody else".into()), 1),
        (|| Error::Stopped { next: "x".into() }, 1),
        (|| Refusal::new("no", "no").into(), 1),
        (silent, 3),
        (|| Error::Exec { node: "s1r1".into(), status: "1".into(), stderr: "busy".into() }, 3),
    ];
    for (error, wanted) in cases {
        let runs = Arc::new(Mutex::new(0));
        Patient::boxed(Box::new(Failing(error, runs.clone()))).run(&cx).await.unwrap_err();
        assert_eq!(*runs.lock().unwrap(), wanted, "{}", error());
    }
}

#[tokio::test(start_paused = true)]
async fn clients_come_back_although_one_call_fails_on_the_way() {
    for (kind, call) in [
        (Kind::Run, "s1r1 run open the ports"),
        (Kind::Execute, "s1r1 execute SYSTEM START VIEW"),
        (Kind::AttachTraffic, "s1r1"),
    ] {
        let sim = restless(never_at_rest);
        sim.inject(On::next(kind).matching(call), Fault::Fails("no answer".into()));
        let found = Command::restart(Service::Server, Some("s1r1")).refused(&sim).await;
        assert!(found.contains(&"back-in-service".to_owned()), "{call}: {found:?}\n{}", sim.journal());
        everybody_serves(&sim);
    }
}

/// The servers that got a signal after that many calls.
fn stops(sim: &SimCluster, since: usize) -> Vec<String> {
    let calls = sim.journal().0.split_off(since);
    calls.into_iter().filter(|c| c.text == "stop clickhouse-server").map(|c| c.node).collect()
}

/// Calls a function for each event.
struct Watcher<F>(F);

impl<F: Fn(Event) + Send + Sync> EventSink for Watcher<F> {
    fn emit(&self, event: Event) {
        self.0(event);
    }
}

#[tokio::test(start_paused = true)]
async fn rows_that_come_in_after_the_flush_are_flushed_before_the_stop() {
    let sim = small(NEW);
    let mut cx = sim.op_cx();
    let there = sim.clone();
    cx.events = Arc::new(Watcher(move |event| {
        if let Event::StepSkipped { step, .. } | Event::StepFinished { step } = event
            && step == "hand-over:s1r1"
        {
            set(&there, "s1r1", "pending", "buffer app.b");
        }
    }));
    // `watch` fails when the server stops with these rows.
    Command::restart(Service::Server, Some("s1r1")).run_in(cx).await.unwrap();
    everybody_serves(&sim);
    assert_eq!(sim.journal().count("s1r1 execute OPTIMIZE TABLE `app`.`b`"), 2, "{}", sim.journal());
}

/// A server on which somebody starts a view again. `active` says what each look finds, by its number:
/// 0 is for the plan, 1 and 2 come before the step runs, and then it looks until the view is at rest.
fn restless(active: impl Fn(usize) -> bool + Send + Sync + 'static) -> SimCluster {
    let sim = apart(NEW);
    let looks = Mutex::new(0..);
    sim.on_sql(VIEWS, move |ask, _| {
        let is_it = ask.machine().name() == "s1r1";
        let is_active = is_it && active(looks.lock().unwrap().next().unwrap());
        let row = vec![json!("app"), json!("v"), json!(if is_active { "Scheduled" } else { "Disabled" }), json!(0)];
        let columns = ["database", "view", "status", "appends"].map(Into::into).into();
        Ok(Rows { columns, rows: if is_it { vec![row] } else { vec![] } })
    });
    sim
}

/// Active again after each pause.
fn never_at_rest(look: usize) -> bool {
    look == 1 || look % 3 != 1
}

#[tokio::test(start_paused = true)]
async fn what_comes_back_while_a_server_drains_is_dealt_with_again() {
    let restart = Command::restart(Service::Server, Some("s1r1"));
    // Active again right after the first pause.
    let sim = restless(|look| [1, 2, 3, 5, 6].contains(&look));
    restart.run(&sim).await.unwrap();
    assert_eq!(sim.journal().count("s1r1 execute SYSTEM PAUSE VIEW"), 2, "{}", sim.journal());
    everybody_serves(&sim);

    // Active again when the step has just seen that it is done.
    let sim = restless(|look| [1, 2, 3, 6].contains(&look));
    restart.run(&sim).await.unwrap();
    stopped_once(&sim, &["s1r1"], "clickhouse-server");

    // Active again after each pause.
    let sim = restless(never_at_rest);
    assert_eq!(restart.refused(&sim).await, ["never-quiet", "back-in-service"]);
    assert_eq!(stops(&sim, 0), Vec::<String>::new());
    everybody_serves(&sim);
}

/// The other replica of the shard is read-only for that long, from the last look at `s1r1` on.
async fn restart_while_the_peer_is_broken_for(broken: Duration) -> (SimCluster, Vec<String>) {
    let sim = apart(NEW);
    let mut cx = sim.op_cx();
    let there = sim.clone();
    cx.events = Arc::new(Watcher(move |event| {
        if let Event::StepSkipped { step, .. } | Event::StepFinished { step } = event
            && step == "hand-over:s1r1"
        {
            let there = there.clone();
            let turn = move |readonly| {
                there.with(|state| {
                    let table = state.machine_mut("s1r2").clickhouse.table_mut("app.events").unwrap();
                    table.replica.as_mut().unwrap().readonly = readonly;
                });
            };
            turn(true);
            tokio::spawn(async move {
                sleep(broken).await;
                turn(false);
            });
        }
    }));
    let ended = Command::restart(Service::Server, Some("s1r1")).run_in(cx).await;
    let found = ended.map_or_else(|error| rules(Err(error)), |_| Vec::new());
    (sim, found)
}

#[tokio::test(start_paused = true)]
async fn a_drained_server_waits_for_a_peer_that_breaks_but_not_for_long() {
    let (sim, found) = restart_while_the_peer_is_broken_for(20 * SECOND).await;
    assert_eq!(found, Vec::<String>::new());
    stopped_once(&sim, &["s1r1"], "clickhouse-server");
    everybody_serves(&sim);

    let (sim, found) = restart_while_the_peer_is_broken_for(60 * MINUTE).await;
    assert!(found.contains(&"back-in-service".to_owned()), "{found:?}");
    assert_eq!(stops(&sim, 0), Vec::<String>::new());
    assert!(sim.with(|state| state.machine("s1r1").in_traffic));
}

#[tokio::test(start_paused = true)]
async fn a_server_that_ignores_the_pin_gets_no_clients() {
    let sim = with(shared(OLD), "s1r1", "deaf", "1");
    halts(&sim, Command::upgrade(Service::Server, NEW), "pin-not-effective").await;
    sim.with(|state| {
        let s1r1 = state.machine("s1r1");
        assert!(!s1r1.in_traffic && s1r1.runs("clickhouse-server"));
        assert_ne!(s1r1.tags[tags::OP_ID], "");
    });
    for node in ["s1r2", "s2r1", "s2r2"] {
        assert_eq!(version(&sim, node), OLD, "no other server may follow");
    }
}

#[tokio::test(start_paused = true)]
async fn a_keeper_that_still_runs_the_old_version_stops_the_upgrade() {
    let sim = with(keepers_left(), "k1", "ignores-packages", "yes");
    halts(&sim, Command::upgrade(Service::Keeper, NEW), "wrong-version").await;
    assert_eq!((version(&sim, "k2"), version(&sim, "k3")), (OLD.to_owned(), OLD.to_owned()));
}

#[tokio::test(start_paused = true)]
async fn an_unorderly_stop_is_told() {
    for (log, part) in [("\n", "does not tell"), ("Application: Starting ClickHouse\n", "was cut off")] {
        let sim = with(small(NEW), "s1r1", "log", log);
        let told = Arc::new(Mutex::new(String::new()));
        let mut cx = sim.op_cx();
        let warnings = told.clone();
        cx.events = Arc::new(Watcher(move |event| {
            if let Event::Warning { message } = event {
                *warnings.lock().unwrap() += &message;
            }
        }));
        Command::restart(Service::Server, Some("s1r1")).run_in(cx).await.unwrap();
        let told = told.lock().unwrap().clone();
        assert!(told.contains(part), "{told}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_release_line_becomes_one_exact_version() {
    let resolved = |sim: SimCluster, service, wanted: &'static str| async move {
        resolve(&sim.op_cx(), service, wanted).await.map(|version| version.to_string())
    };
    let server = Service::Server;
    assert_eq!(resolved(shared(OLD), server, "26.8.70.1").await.unwrap(), "26.8.70.1", "an exact version stays");
    assert_eq!(resolved(shared(OLD), server, "26.8").await.unwrap(), NEW);
    let newer = || with(shared(OLD), "s1r1", "repository", "26.8.90.1");
    assert_eq!(resolved(newer(), server, "26.8").await.unwrap(), NEW, "not every node has the newer one");
    for wanted in ["26.9", "26.2", "25.8.1.1", "26", "latest", "26.8;ls"] {
        assert!(resolved(shared(OLD), server, wanted).await.is_err(), "{wanted}");
    }

    let everywhere = || {
        let sim = shared(OLD);
        for node in SERVERS {
            set(&sim, node, "repository", "26.8.90.1");
        }
        sim
    };
    assert_eq!(resolved(everywhere(), server, "26.8").await.unwrap(), "26.8.90.1");
    let started = everywhere();
    let id = "upgrade:servers to 26.8.74.6:0193e4a0000070008000000000000001";
    started.with(|state| state.machine_mut("s1r2").tags.insert(tags::OP_ID.into(), id.into()));
    assert_eq!(resolved(started, server, "26.8").await.unwrap(), NEW, "the one that is on its way");
    let half = everywhere();
    half.with(|state| state.machine_mut("s1r1").clickhouse.version = NEW.into());
    assert_eq!(resolved(half, server, "26.8").await.unwrap(), NEW, "the one that some servers run");
    let all = everywhere();
    all.with(|state| state.machines.iter_mut().for_each(|machine| machine.clickhouse.version = NEW.into()));
    assert_eq!(resolved(all, Service::Keeper, "26.8").await.unwrap(), NEW, "Keeper follows the servers");
}

#[test]
fn an_upgrade_goes_from_one_lts_line_to_the_next() {
    for (old, new) in
        [((26, 3), (26, 8)), ((26, 3), (26, 5)), ((26, 8), (27, 3)), ((26, 12), (27, 3)), ((26, 8), (26, 8))]
    {
        assert_eq!(jumped_over(old, new), None, "{old:?} to {new:?}");
    }
    assert_eq!(jumped_over((26, 3), (26, 9)), Some((26, 8)));
    assert_eq!(jumped_over((26, 5), (27, 3)), Some((26, 8)));
    assert_eq!(jumped_over((26, 8), (27, 4)), Some((27, 3)));
    // Backwards, the pin decides.
    assert_eq!(jumped_over((26, 8), (26, 3)), None);
}

#[test]
fn the_pin_goes_into_the_profile_that_tables_follow() {
    let file = compatibility_pin("26.3.0.0".parse().unwrap(), "tables", true, NEW.parse().unwrap());
    let pin = file.contents;
    assert!(pin.contains("<tables>") && pin.contains("</tables>") && !pin.contains("default"), "{pin}");
    assert_eq!(file.path, PIN);
}

/// 26.3.9.8 ends with `Setting http_max_request_header_size is neither a builtin setting nor ...`.
#[test]
fn the_pin_has_only_settings_that_its_reader_knows() {
    let settings = |reader: &str| -> Vec<String> {
        let pin = compatibility_pin("26.3.0.0".parse().unwrap(), "default", true, reader.parse().unwrap()).contents;
        assert!(pin.starts_with("<clickhouse>\n") && pin.ends_with("</clickhouse>\n"), "{pin}");
        let names = pin.lines().filter(|line| line.contains("</") && !line.trim().starts_with("</"));
        names.map(|line| line.trim().trim_start_matches('<').split('>').next().unwrap().to_owned()).collect()
    };
    let early = ["compatibility", "http_max_fields", "http_max_field_name_size", "join_algorithm"];
    let late = ["http_max_request_header_size", "http_headers_read_timeout"];
    let all = [&early[..3], &late, &early[3..]].concat();
    for reader in ["26.3.10.1", OLD, "26.4.1.1", NEW] {
        assert_eq!(settings(reader), all, "{reader}");
    }
    for reader in ["26.3.0.0", "26.3.1.1", "26.3.9.8"] {
        assert_eq!(settings(reader), early, "{reader}");
    }
}
