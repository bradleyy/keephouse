//! The few shell commands the simulator can run, one per line. Anything else is refused. The refusal
//! names the line and the command but does not repeat the line, which may hold a secret.
//!
//! All lines take effect when the script begins. `sleep` only delays the answer.

use std::fmt::Write;
use std::time::Duration;

use keephouse_core::exec::Output;
use sha2::{Digest, Sha256};

use crate::respond::Ask;
use crate::select::Unsupported;
use crate::state::{File, KEEPER_UNIT, SERVER_UNIT};

/// No provider promises more: SSM cuts what a command prints here.
const STDOUT_LIMIT: usize = 24_000;
const STDERR_LIMIT: usize = 8_000;

pub(crate) fn run(ask: &mut Ask, body: &str) -> Result<Output, Unsupported> {
    let mut out = Output { status: 0, stdout: String::new(), stderr: String::new(), truncated: false };
    let mut stop_on_error = false;
    let lines = body.lines().map(str::trim).enumerate();
    for (i, line) in lines.filter(|(_, l)| !l.is_empty() && !l.starts_with('#')) {
        let in_line = |why: String| format!("{why} in line {}", i + 1);
        let words = words(line).map_err(in_line)?;
        let mut words: Vec<&str> = words.iter().map(String::as_str).collect();
        let to_stderr = words.pop_if(|last| *last == ">&2").is_some();
        let append_to = match words.as_slice() {
            [.., ">>", path] => Some((*path).to_owned()),
            _ => None,
        };
        if append_to.is_some() {
            words.truncate(words.len() - 2);
        }
        match words.as_slice() {
            ["set", flags, ..] => {
                stop_on_error |= flags.starts_with('-') && flags.contains('e');
                continue;
            }
            ["exit", status] => {
                out.status = status.parse().map_err(|_| in_line("this exit status".into()))?;
                break;
            }
            _ => {}
        }
        let mut said = String::new();
        out.status = match command(ask, &words, &mut said).map_err(in_line)? {
            Ok(()) => 0,
            Err((status, error)) => {
                out.stderr.push_str(&error);
                status
            }
        };
        match append_to {
            Some(path) => {
                let new = || File { contents: vec![], mode: 0o644, owner: "root:root".into() };
                let file = ask.machine_mut().files.entry(path).or_insert_with(new);
                file.contents.extend_from_slice(said.as_bytes());
            }
            None if to_stderr => out.stderr.push_str(&said),
            None => out.stdout.push_str(&said),
        }
        if stop_on_error && out.status != 0 {
            break;
        }
    }
    for (text, limit) in [(&mut out.stdout, STDOUT_LIMIT), (&mut out.stderr, STDERR_LIMIT)] {
        if text.len() > limit {
            text.truncate(text.floor_char_boundary(limit));
            out.truncated = true;
        }
    }
    Ok(out)
}

/// The inner error is the exit status and what went to stderr.
fn command(ask: &mut Ask, words: &[&str], said: &mut String) -> Result<Result<(), (i32, String)>, Unsupported> {
    let missing = |tool: &str, path: &str| Err((1, format!("{tool}: {path}: No such file or directory\n")));
    let below = |dir: &str| format!("{}/", dir.trim_end_matches('/'));
    let plain = |word: &&&str| word.chars().all(|c| c.is_ascii_alphanumeric() || "-_./".contains(c));
    let unknown = || match words.first().filter(plain) {
        Some(command) => format!("the command `{command}`, or not with these arguments,"),
        None => "the command".into(),
    };
    let machine = ask.machine_mut();
    match words {
        ["true"] => {}
        ["false"] => return Ok(Err((1, String::new()))),
        ["echo", rest @ ..] => {
            let _ = writeln!(said, "{}", rest.join(" "));
        }
        ["printf", r"%s\n", text] => {
            let _ = writeln!(said, "{text}");
        }
        ["id", "-u"] => said.push_str("0\n"),
        ["[[", a, "==", b, "]]"] if a == b => {}
        // No provider gives a script a terminal.
        ["dd", "if=/dev/tty", "count=0"] => {
            return Ok(Err((1, "dd: failed to open '/dev/tty': No such device or address\n".into())));
        }
        ["seq", from, to] => {
            let number = |s: &str| s.parse::<u32>().map_err(|_| unknown());
            for n in number(from)?..=number(to)? {
                let _ = writeln!(said, "{n}");
            }
        }
        ["sleep", seconds] => {
            ask.takes += Duration::from_secs(seconds.parse().map_err(|_| unknown())?);
        }
        ["cat", path] => match machine.files.get(*path) {
            Some(file) => said.push_str(&String::from_utf8_lossy(&file.contents)),
            None => return Ok(missing("cat", path)),
        },
        ["sha256sum", path] => match machine.files.get(*path) {
            Some(file) => {
                let _ = writeln!(said, "{}  {path}", hex::encode(Sha256::digest(&file.contents)));
            }
            None => return Ok(missing("sha256sum", path)),
        },
        ["stat", "-c", format, path] => match machine.files.get(*path) {
            Some(file) => {
                let filled = format.replace("%a", &format!("{:o}", file.mode)).replace("%U:%G", &file.owner);
                if filled.contains('%') {
                    return Err(unknown());
                }
                said.push_str(&filled);
                said.push('\n');
            }
            None => return Ok(missing("stat", path)),
        },
        ["ln", from, to] => match machine.files.get(*from).cloned() {
            Some(file) => drop(machine.files.insert((*to).to_owned(), file)),
            None => return Ok(missing("ln", from)),
        },
        // Directories are not modelled: a file can be put anywhere.
        ["mkdir", "-p", _] => {}
        ["ls", "-A", dir] => {
            let mut names: Vec<_> = machine
                .files
                .keys()
                .filter_map(|path| path.strip_prefix(&below(dir)))
                .map(|rest| rest.split('/').next().unwrap_or(rest))
                .collect();
            names.dedup();
            for name in names {
                let _ = writeln!(said, "{name}");
            }
        }
        ["rm", "-f", path] => drop(machine.files.remove(*path)),
        ["rm", "-rf", dir] => machine.files.retain(|path, _| path != dir && !path.starts_with(&below(dir))),
        ["systemctl", verb @ ("start" | "stop" | "restart" | "is-active"), unit] => {
            return Ok(systemctl(ask, verb, unit.trim_end_matches(".service"), said));
        }
        _ => return Err(unknown()),
    }
    Ok(Ok(()))
}

fn systemctl(ask: &mut Ask, verb: &str, unit: &str, said: &mut String) -> Result<(), (i32, String)> {
    let (now, start) = (ask.now, ask.state.timing.start);
    let machine = ask.machine_mut();
    let machine_id = machine.id.clone();
    let Some(&enabled) = machine.services.get(unit) else {
        return Err((5, format!("Unit {unit}.service not found.\n")));
    };
    // Only ClickHouse tells systemd when it is ready.
    let is_server = unit == SERVER_UNIT;
    if verb == "is-active" {
        let state = match enabled && !machine.disks.is_empty() {
            true if is_server && machine.is_starting(unit) => "activating",
            true => "active",
            false => "inactive",
        };
        let _ = writeln!(said, "{state}");
        return if state == "active" { Ok(()) } else { Err((3, String::new())) };
    }
    if is_server && verb != "start" {
        ask.state.close_session(&machine_id);
    }
    let machine = ask.machine_mut();
    if verb == "stop" {
        machine.services.insert(unit.to_owned(), false);
        return Ok(());
    }
    if machine.disks.is_empty() {
        return Err((1, format!("Dependency failed for {unit}.service.\n")));
    }
    if verb == "restart" || !enabled {
        machine.start_unit(unit, now, start);
        if unit == KEEPER_UNIT {
            let node = machine.id.clone();
            ask.state.keeper_restarted(&node);
        }
        if is_server {
            ask.takes += start;
        }
    }
    Ok(())
}

/// Split a line as a shell does. `>&2` and `>> file` are words too, at the end only. Expansions, pipes
/// and lists of commands are not supported.
fn words(line: &str) -> Result<Vec<String>, Unsupported> {
    let mut out = Vec::new();
    let mut word: Option<String> = None;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            ' ' | '\t' => out.extend(word.take()),
            '\'' => {
                let word = word.get_or_insert_default();
                loop {
                    match chars.next() {
                        Some('\'') => break,
                        Some(c) => word.push(c),
                        None => return Err("a quote that spans lines".into()),
                    }
                }
            }
            '\\' => word.get_or_insert_default().extend(chars.next()),
            '>' if word.is_none() && chars.clone().eq("&2".chars()) => {
                word = Some(">&2".into());
                break;
            }
            '>' if word.is_none() && chars.clone().take(2).eq("> ".chars()) => {
                chars.next();
                out.push(">>".into());
            }
            '"' | '$' | '`' | '|' | '&' | ';' | '<' | '>' | '*' | '?' | '(' | ')' | '#' | '~' => {
                return Err(format!("`{c}`"));
            }
            c => word.get_or_insert_default().push(c),
        }
    }
    out.extend(word);
    Ok(out)
}
