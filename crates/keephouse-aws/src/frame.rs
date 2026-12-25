//! The part of [`NodeExec`](keephouse_core::exec::NodeExec) that runs on the node: a wrapper around
//! each script.
//!
//! SSM Run Command by itself is not enough:
//!
//! - It treats some exit statuses as orders. After 194 it reboots the machine and runs the script
//!   again; 168 becomes success, and 137 a timeout. ClickHouse's error codes land on all of them.
//! - It cuts the output after 24,000 bytes, and replaces bytes that are not UTF-8.
//! - It fills in `{{ }}` in the script.
//! - `SendCommand` has no idempotency token, so a repeated request runs the script twice.
//! - It waits for every process that still has the script's output open, and kills only some of them
//!   on a timeout.
//!
//! So the script travels in base64 with a checksum, claims an id before it starts, writes to files,
//! and its result comes back in a frame. SSM itself only ever sees success, or a status that says
//! why nothing can be reported.

use std::time::Duration;

use base64::prelude::{BASE64_STANDARD, Engine as _};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// SSM cuts at 24,000 bytes. The frame is at most 18,000 + 5,200 letters and its first line.
const STDOUT_PART: usize = 13_500;
const STDERR_PART: usize = 3_900;
/// How much of a longer output one more command can fetch.
pub(crate) const PART: usize = 17_700;
/// SSM is said to refuse a command of more than 100 KB. AWS does not document the number.
const LARGEST: usize = 90_000;
/// On disk, so that a copy of a command that arrives after a reboot is still recognised.
const DIR: &str = "/var/lib/keephouse/ops";
/// Longer output is not worth the commands it takes to fetch it.
pub(crate) const LONGEST_OUTPUT: usize = 1024 * 1024;

/// Statuses of the wrapper itself. The first says for certain that the script did not start.
pub(crate) const NOT_STARTED: i32 = 90;
pub(crate) const NO_RESULT: i32 = 91;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Frame {
    /// `None` when the script was still running at its time limit and was killed.
    pub status: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    /// How long the outputs are on the node.
    pub stdout_len: usize,
    pub stderr_len: usize,
    /// There was no room left on the disk when the script ended, so output may be missing.
    pub disk_full: bool,
}

/// Quote a word for the shell.
pub(crate) fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// Wrap a script so that it runs once for each `id`, however often it is delivered. The script finds
/// `data` in a file of that name in its own folder. An error says why it cannot be sent.
///
/// What the wrapper does besides:
///
/// - It removes the folders of older scripts: with a result after an hour, when no copy of the command
///   can still arrive, and without one only after three days. That is longer than any time limit, so
///   the script of such a folder does not run any more.
/// - `ended` gets its place on the disk before the script starts, and the exit status goes into that
///   same place. So it can be stored even when the script has filled the disk.
/// - It keeps no more than the beginning of an output that nobody will fetch, because it is too long or
///   has filled the disk.
pub(crate) fn wrap(id: Uuid, script: &str, data: &[u8], timeout: Duration) -> Result<String, String> {
    let sum = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
    let wrapped = format!(
        r#"#!/bin/bash
set -u; umask 077; cd /
ops={DIR}
id={id}; d=$ops/$id
quit() {{ echo "keephouse: $2" >&2; exit "$1"; }}
take() {{ base64 -d >"$d/$1" && [ "$(sha256sum <"$d/$1" | cut -c1-64)" = "$2" ]; }}
mkdir -p "$ops" || quit {NOT_STARTED} "cannot create $ops"
{{ find "$ops" -mindepth 2 -maxdepth 2 -name result -mmin +60 -printf '%h\0' | xargs -0r rm -rf
find "$ops" -mindepth 1 -maxdepth 1 -mmin +4320 -exec rm -rf {{}} +; }} 2>/dev/null
if mkdir "$d" 2>/dev/null; then
  take script {script_sum} <<'KEEPHOUSE' && take data {data_sum} <<'KEEPHOUSE' && echo running >"$d/ended" || {{ rm -rf "$d"; quit {NOT_STARTED} "cannot store the script; is the disk full?"; }}
{script}
KEEPHOUSE
{data}
KEEPHOUSE
  SECONDS=0
  timeout -k 5 {seconds} bash -c 'umask 022; bash "$0/script"; printf "%-7s\n" $? 1<>"$0/ended"' "$d" >"$d/out" 2>"$d/err" </dev/null
  if head -c 4096 /dev/zero >"$d/room" 2>/dev/null; then room=yes; else room=no; fi
  rm -f "$d/script" "$d/data" "$d/room"
  read -r r <"$d/ended"
  if [ "$r" != running ]; then :; elif [ "$SECONDS" -ge {seconds} ]; then r=timeout; else r=killed; fi
  o=$(wc -c <"$d/out"); e=$(wc -c <"$d/err")
  if [ $((o + e)) -gt {LONGEST_OUTPUT} ] || [ $room = no ]; then truncate -s '<{STDOUT_PART}' "$d/out"; truncate -s '<{STDERR_PART}' "$d/err"; fi
  r="$r $o $e $room"
  echo "$r" >"$d/result.new" && mv "$d/result.new" "$d/result"
elif [ -d "$d" ]; then
  n=0; until [ -s "$d/result" ]; do [ "$n" -lt {patience} ] || quit {NO_RESULT} "another copy of this script did not finish"; sleep 1; n=$((n+1)); done
  r=$(cat "$d/result")
else
  quit {NOT_STARTED} "cannot create $d; is the disk full?"
fi
echo "@@keephouse $id $r"
head -c {STDOUT_PART} "$d/out" | base64 -w0; echo
head -c {STDERR_PART} "$d/err" | base64 -w0; echo .
"#,
        script_sum = sum(script.as_bytes()),
        data_sum = sum(data),
        script = BASE64_STANDARD.encode(script),
        data = BASE64_STANDARD.encode(data),
        seconds = seconds(timeout),
        patience = seconds(timeout) + 10,
    );
    if wrapped.len() > LARGEST {
        return Err(format!(
            "it is too large for SSM: {} bytes with everything around it, and {LARGEST} are allowed",
            wrapped.len()
        ));
    }
    Ok(wrapped)
}

/// The time limit in whole seconds, rounded up.
pub(crate) fn seconds(timeout: Duration) -> u64 {
    timeout.as_millis().div_ceil(1000).try_into().unwrap_or(u64::MAX).clamp(1, 172_000)
}

/// Prints a part of an output that did not fit into the frame.
pub(crate) fn part_script(id: Uuid, file: &str, offset: usize) -> String {
    format!("#!/bin/bash\ntail -c +{} {DIR}/{id}/{file} | head -c {PART} | base64 -w0\n", offset + 1)
}

/// Read the wrapper's reply. An error says what is wrong with it.
pub(crate) fn parse(id: Uuid, reply: &str) -> Result<Frame, String> {
    let mut lines = reply.lines();
    let head: Vec<_> = lines.next().unwrap_or_default().split(' ').collect();
    let ["@@keephouse", seen, result, stdout_len, stderr_len, room] = head[..] else {
        return Err("the reply does not begin as it should".into());
    };
    if seen != id.to_string() {
        return Err("the reply belongs to another script".into());
    }
    let disk_full = room != "yes";
    let status = match result {
        "timeout" => None,
        "killed" if disk_full => return Err("the script was killed, and the disk of the node is full".into()),
        "killed" => {
            return Err("the script was killed by something other than keephouse; perhaps memory ran out".into());
        }
        status => Some(status.parse().map_err(|_| "the reply has no exit status")?),
    };
    let length = |text: &str| text.parse::<usize>().map_err(|_| "the reply has no output length".to_owned());
    let text = |line: Option<&str>| {
        line.and_then(|l| BASE64_STANDARD.decode(l).ok()).ok_or("the reply was cut short".to_owned())
    };
    let stdout = text(lines.next())?;
    // The dot proves that the reply is whole.
    let stderr = text(lines.next().and_then(|line| line.strip_suffix('.')))?;
    Ok(Frame { status, stdout, stderr, stdout_len: length(stdout_len)?, stderr_len: length(stderr_len)?, disk_full })
}
