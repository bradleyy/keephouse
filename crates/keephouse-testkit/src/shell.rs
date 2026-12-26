//! The few shell commands that the simulator can run, one per line and with plain words only. A script with
//! anything else is not answered.
//!
//! All lines take effect when the script begins. `sleep` only delays the answer.

use std::fmt::Write;
use std::time::Duration;

use keephouse_core::exec::Output;
use sha2::{Digest, Sha256};

use crate::respond::Ask;
use crate::state::{KEEPER_UNIT, SERVER_UNIT};

/// `None` when the simulator does not know a command.
pub(crate) fn run(ask: &mut Ask, body: &str) -> Option<Output> {
    let mut out = Output { status: 0, stdout: String::new(), stderr: String::new(), truncated: false };
    let mut stop_on_error = false;
    for line in body.lines().map(str::trim).filter(|line| !line.is_empty()) {
        if line.contains(['\'', '"', '\\', '$', '`', '|', '&', ';', '<', '>', '*', '?', '(', ')', '#', '~']) {
            return None;
        }
        match line.split_whitespace().collect::<Vec<_>>().as_slice() {
            ["set", "-e"] => stop_on_error = true,
            ["exit", status] => {
                out.status = status.parse().ok()?;
                break;
            }
            words => out.status = command(ask, words, &mut out)?,
        }
        if stop_on_error && out.status != 0 {
            break;
        }
    }
    Some(out)
}

/// Returns the exit status.
fn command(ask: &mut Ask, words: &[&str], out: &mut Output) -> Option<i32> {
    let machine = ask.machine_mut();
    match words {
        ["true"] => {}
        ["echo", rest @ ..] => {
            let _ = writeln!(out.stdout, "{}", rest.join(" "));
        }
        ["sleep", seconds] => ask.takes += Duration::from_secs(seconds.parse().ok()?),
        [tool @ ("cat" | "sha256sum"), path] => match machine.files.get(*path) {
            Some(file) if *tool == "cat" => out.stdout.push_str(&String::from_utf8_lossy(&file.contents)),
            Some(file) => {
                let _ = writeln!(out.stdout, "{}  {path}", hex::encode(Sha256::digest(&file.contents)));
            }
            None => {
                let _ = writeln!(out.stderr, "{tool}: {path}: No such file or directory");
                return Some(1);
            }
        },
        ["rm", "-f", path] => drop(machine.files.remove(*path)),
        ["systemctl", verb @ ("start" | "stop"), unit] => return Some(systemctl(ask, verb, unit, out)),
        _ => return None,
    }
    Some(0)
}

fn systemctl(ask: &mut Ask, verb: &str, unit: &str, out: &mut Output) -> i32 {
    let (now, start) = (ask.now, ask.state.timing.start);
    let machine = ask.machine_mut();
    let id = machine.id.clone();
    let Some(&enabled) = machine.services.get(unit) else {
        let _ = writeln!(out.stderr, "Unit {unit}.service not found.");
        return 5;
    };
    if verb == "stop" {
        if unit == SERVER_UNIT {
            ask.state.close_session(&id);
        }
        ask.machine_mut().services.insert(unit.to_owned(), false);
        return 0;
    }
    if machine.disks.is_empty() {
        let _ = writeln!(out.stderr, "Dependency failed for {unit}.service.");
        return 1;
    }
    if enabled {
        return 0;
    }
    machine.start_unit(unit, now, start);
    if unit == KEEPER_UNIT {
        ask.state.keeper_restarted(&id);
    }
    // Only ClickHouse tells systemd when it is ready.
    if unit == SERVER_UNIT {
        ask.takes += start;
    }
    0
}
