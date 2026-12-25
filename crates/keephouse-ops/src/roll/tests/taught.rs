//! A package manager for the simulator, and the other things that a restart and an upgrade ask of a machine.
//!
//! The tests of keephouse-cli read this file too.

use std::time::Duration;

use keephouse_bootstrap::{OLD_JOINS, Version};
use keephouse_core::exec::Output;
use keephouse_core::sql::Rows;
use keephouse_core::{Result, Role};
use keephouse_testkit::state::{File, Machine};
use keephouse_testkit::{Ask, SimCluster};
use serde_json::json;

use super::super::empty::NOTE_LABEL;
use super::super::views::VIEWS;
use super::super::{keeper, pin, trial};
use crate::steps::{LEFT_LABEL, READ_ONLY};

pub const OLD: &str = "26.3.84.3";
pub const NEW: &str = "26.8.74.6";
pub const PIN: &str = pin::PIN_PATH;
pub const KEEPER_PIN: &str = "/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-compat.xml";

pub fn says(text: impl Into<String>) -> Result<Output> {
    Ok(Output { status: 0, stdout: text.into(), stderr: String::new(), truncated: false })
}

pub fn number(name: &str, value: u64) -> Result<Rows> {
    Ok(Rows { columns: vec![name.into()], rows: vec![vec![json!(value)]] })
}

pub fn fact(machine: &Machine, name: &str) -> String {
    let file = machine.files.get(&format!("/sim/{name}"));
    file.map(|file| String::from_utf8(file.contents.clone()).unwrap()).unwrap_or_default()
}

pub fn put(machine: &mut Machine, name: &str, value: &str) {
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
pub fn turn_view(machine: &mut Machine, name: &str, turn: impl Fn(&str) -> &'static str) {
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

/// `task=... version=... ` in the first line of the script for packages, or a line of its own.
fn variable(body: &str, name: &str) -> String {
    let found = body.split_whitespace().find_map(|word| word.strip_prefix(&format!("{name}=")));
    found.unwrap_or_default().to_owned()
}

fn survey_of(ask: &Ask) -> String {
    let machine = ask.machine();
    let mut said = String::new();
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
    // More lines, or other values for the ones above. The fact `cut` stops the script before its end.
    said += &fact(machine, "survey");
    if fact(machine, "cut").is_empty() { said + "\nend\n" } else { said }
}

/// The simulator, with a package manager and the scripts of this module.
pub fn learn(sim: SimCluster) -> SimCluster {
    sim.with(|state| {
        for machine in state.machines.iter_mut().filter(|m| m.has_role(Role::Server)) {
            put(machine, "way", "a port of its own");
        }
    });
    for unit in ["clickhouse-server", "clickhouse-keeper"] {
        sim.on_script(&format!("unit={unit}\n{}", include_str!("../survey.sh")), move |ask, _| says(survey_of(ask)));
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
    sim.on_script(LEFT_LABEL, |ask, _| {
        watch(ask);
        says("orderly\nend\n")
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
    sim.on_sql(READ_ONLY, |ask, _| {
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
