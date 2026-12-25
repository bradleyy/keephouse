//! A package manager for the simulator, and the other things that a restart and an upgrade ask of a machine.
//!
//! The tests of keephouse-ops have more of this, in a module that cannot be read from here. It tries what can go wrong
//! on a machine. Here only the way of a command is of interest.

use keephouse_bootstrap::{compatibility_pin, keeper_compatibility_pin};
use keephouse_core::Result;
use keephouse_core::exec::{Output, Script};
use keephouse_core::sql::Rows;
use keephouse_testkit::state::{File, Machine};
use keephouse_testkit::{Ask, SimCluster};
use serde_json::json;

pub const OLD: &str = "26.3.84.3";
pub const NEW: &str = "26.8.74.6";
pub const PIN: &str = "/etc/clickhouse-server/users.d/zz-keephouse-compat.xml";

fn says(text: impl Into<String>) -> Result<Output> {
    Ok(Output { status: 0, stdout: text.into(), stderr: String::new(), truncated: false })
}

pub fn file(machine: &Machine, path: &str) -> Option<String> {
    machine.files.get(path).map(|file| String::from_utf8(file.contents.clone()).unwrap())
}

fn fact(machine: &Machine, name: &str) -> String {
    file(machine, &format!("/sim/{name}")).unwrap_or_default()
}

fn put(machine: &mut Machine, name: &str, value: &str) {
    write(machine, &format!("/sim/{name}"), value);
}

fn write(machine: &mut Machine, path: &str, text: &str) {
    machine.files.insert(path.into(), File { contents: text.into(), mode: 0o644, owner: "root:root".into() });
}

/// `name=value` in a script.
fn variable(script: &Script, name: &str) -> String {
    let found = script.body.split_whitespace().find_map(|word| word.strip_prefix(&format!("{name}=")));
    found.unwrap_or_default().to_owned()
}

/// The first file of the machine that the script names.
fn named(ask: &Ask, script: &Script) -> String {
    let path = script.body.split_whitespace().find(|word| word.starts_with('/')).unwrap();
    file(ask.machine(), path.trim_end_matches(';')).unwrap_or_default()
}

/// What an upgrade leaves behind until somebody finishes it.
pub fn upgraded(sim: &SimCluster) {
    let version = NEW.parse().unwrap();
    let pin = compatibility_pin(OLD.parse().unwrap(), "default", true, version);
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|m| m.has_role(keephouse_core::Role::Server)) {
            machine.clickhouse.version = NEW.into();
            write(machine, PIN, &pin.contents);
        }
    });
}

fn survey(ask: &Ask, unit: &str) -> String {
    let machine = ask.machine();
    let keeper = if machine.runs("clickhouse-keeper") { "active" } else { "inactive" };
    let mut said = format!("stop-timeout infinity\none-signal yes\nkeeper-unit {keeper}\nmanager apt\n");
    said += &format!("binary {}\n", machine.clickhouse.version);
    if machine.runs(unit) {
        let started = if unit == "clickhouse-server" { machine.server_started_at } else { ask.now };
        said += &format!("age {}\n", (ask.now - started).as_secs());
    }
    if let Some(pin) = file(machine, PIN) {
        let line = pin.split("<compatibility>").nth(1).unwrap().split('<').next().unwrap();
        said += &format!("pin {line}\ncompatibility {line}\n");
    }
    if file(machine, keeper_compatibility_pin().path).is_some() {
        said += "keeper-pin yes\n";
    }
    if let Some(note) = file(machine, &format!("/run/keephouse/{unit}.goes-on-with")) {
        let (run, first) = note.trim().split_once('\n').unwrap();
        said += &format!("run {run}\ngoes-on-with {first}\n");
    }
    said + "end\n"
}

fn packages(ask: &mut Ask, script: &Script) -> Result<Output> {
    let (task, version, unit) = (variable(script, "task"), variable(script, "version"), variable(script, "unit"));
    let installed = ask.machine().clickhouse.version == version;
    let done = |done: bool| says(if done { "done\n" } else { "not yet\n" });
    match task.as_str() {
        // The fact `repository` has versions that came later.
        "list" => says(format!("26.2.1.1\n{OLD}\n26.8.5.1\n{NEW}\n26.12.5.12\n{}", fact(ask.machine(), "repository"))),
        "is-downloaded" => done(installed || fact(ask.machine(), "downloaded") == version),
        "is-installed" => done(installed),
        "is-held" => done(fact(ask.machine(), "held") == version),
        "download" => {
            put(ask.machine_mut(), "downloaded", &version);
            says("")
        }
        "install" => {
            assert!(!ask.machine().runs(&unit), "packages replaced under a running {unit}");
            ask.machine_mut().clickhouse.version = version;
            says("")
        }
        "hold" => {
            put(ask.machine_mut(), "held", &version);
            says("")
        }
        other => panic!("no task {other}"),
    }
}

/// The simulator, with machines that can be restarted and upgraded.
pub fn learn(sim: SimCluster) -> SimCluster {
    sim.with(|state| state.machines.iter_mut().for_each(|machine| put(machine, "way", "a port of its own")));
    sim.on_script("look at the installed ClickHouse", |ask, script| says(survey(ask, &variable(script, "unit"))));
    sim.on_script("packages: ...", packages);
    sim.on_script("look which configuration was tried", |ask, script| {
        let note = script.body.split_whitespace().find(|word| word.starts_with("/run/keephouse/tried-")).unwrap();
        says(format!("sum\n{}", file(ask.machine(), note).unwrap_or_default()))
    });
    // The fact `trial` is what the new version says against the configuration.
    sim.on_script("start ClickHouse on a copy of the configuration", |ask, _| {
        let verdict = fact(ask.machine(), "trial");
        says(if verdict.is_empty() { "ready\n9\t\t0\n".into() } else { verdict })
    });
    sim.on_script("look at a configuration file", |ask, script| {
        let found = named(ask, script);
        says(if found.is_empty() { "absent\n".into() } else { found })
    });
    sim.on_script("remove a configuration file", |ask, script| {
        let path = script.body.split_whitespace().last().unwrap().to_owned();
        ask.machine_mut().files.remove(&path);
        says("")
    });
    sim.on_script("look which operation was here", |ask, script| says(named(ask, script)));
    sim.on_script("look how ClickHouse stopped", |_, _| says("Application: shutting down\n"));
    sim.on_script("look at the Keeper snapshots", |ask, _| {
        says(format!("format 6\n{}", fact(ask.machine(), "snapshot")))
    });
    sim.on_script("take a Keeper snapshot", |ask, _| {
        put(ask.machine_mut(), "snapshot", "fresh");
        says("")
    });
    // The fact `reload` is why the running server cannot load its files again.
    sim.on_sql("SYSTEM RELOAD CONFIG", |ask, _| match fact(ask.machine(), "reload") {
        error if error.is_empty() => Ok(Rows::default()),
        error => Err(ask.sql_error(347, &error)),
    });
    sim.on_sql("SYSTEM SYNC REPLICA ... LIGHTWEIGHT", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT r.database AS database, r.view AS view, ...", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT ... AS blocker FROM ...", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT ... FROM system.mutations ...", |_, _| Ok(Rows::default()));
    sim.on_sql("WITH changes AS (...", |ask, _| {
        let loose = if file(ask.machine(), PIN).is_some() { 0 } else { 9 };
        Ok(Rows { columns: vec!["total".into(), "loose".into()], rows: vec![vec![json!(9), json!(loose)]] })
    });
    sim
}
