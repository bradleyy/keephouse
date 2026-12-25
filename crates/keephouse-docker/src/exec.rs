//! Commands and files on a node, through `docker exec`.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::{Error, Node, NodeId, Result};
use uuid::Uuid;

use crate::cloud::Docker;
use crate::command::{USUAL, is_unstarted, run};
use crate::container::full_id;

/// A machine that boots takes no commands yet, as on EC2. The end of the boot makes this file.
const IS_UP: &str = "[ -e /run/kh-local/up ] || unsent 'the machine is still starting and takes no commands yet'";
/// What a wrapper prints before the reason, when it did nothing.
const UNSENT: &str = "unsent ";

/// What a script finds on EC2, where SSM runs it. `docker exec` would add HOME and the image's own variables.
const PATH: &str = "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// On Kiri a node's container may mount, and `docker exec` passes that on. One wrong mount there reaches every container
/// of the computer, so no script gets this right. Elsewhere a container never had it, and this changes nothing.
const WITHOUT_MOUNTS: [&str; 3] = ["/usr/bin/setpriv", "--inh-caps=-sys_admin", "--bounding-set=-sys_admin"];

/// Puts the script from stdin into a file in memory and runs it with bash and an empty stdin, so a command in
/// it cannot swallow the rest of the script. A script that is stopped for being late leaves no status:
/// the number that `timeout` returns could also come from the script. Arguments: seconds allowed,
/// length, mark for the last line.
const RUN: &str = r#"
umask 077
file=$(mktemp /run/kh-script.XXXXXX) || unsent 'there is no room for the script in /run'
trap 'rm -f "${file:?}" "${file:?}.status"' EXIT
cat >"$file" && [ "$(wc -c <"$file")" -eq "$2" ] || unsent 'the script arrived cut short'
umask 022
timeout -k 5 "$1" bash -c 'bash "$0"; echo $? >"$0.status"' "$file" </dev/null
printf '\n%s %s\n' "$3" "$(cat "$file.status" 2>/dev/null || echo late)"
"#;

/// Arguments: path, mode, owner, length. Missing folders get the usual mode, not that of the file. The
/// length catches a stdin that ended early: without it, a lost connection would put half a file in place.
const PUT: &str = r#"
umask 022
mkdir -p "$(dirname "$1")" || exit 1
umask 077
new=$(mktemp "$(dirname "$1")/.kh.XXXXXX") || exit 1
trap 'rm -f "${new:?}"' EXIT
cat >"$new" || exit 1
if [ "$(wc -c <"$new")" -ne "$4" ]; then echo "the contents arrived cut short; the file is unchanged" >&2; exit 1; fi
chown "$3" "$new" && chmod "$2" "$new" && mv -fT "$new" "$1"
"#;

/// Time for Docker itself, on top of what the script may take.
const OVERHEAD: Duration = Duration::from_secs(30);

#[async_trait]
impl NodeExec for Docker {
    /// Giving up on this call does not stop the script; its own time limit does.
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let options = if script.own_network { AS_MACHINE_OWNER } else { &[] };
        run_script_with(options, &node.id, &node.name, script).await
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let not_sent = |why: &str| not_sent(&node.name, &format!("write {path}"), why);
        let id = full_id(&node.id).map_err(|error| not_sent(&error.to_string()))?;
        if !path.starts_with('/') || path.ends_with('/') || mode > 0o7777 {
            return Err(not_sent(&format!("it needs an absolute file path and a mode up to 7777, not {mode:o}")));
        }
        let (mode, length) = (format!("{mode:o}"), contents.len().to_string());
        let put = format!("unsent() {{ echo \"{UNSENT}$1\"; exit 1; }}\n{IS_UP}\n{PUT}");
        let shell = ["/bin/bash", "-c", &put, "kh", path, &mode, owner, &length];
        let args = [&["exec", "-i", "--user", "root", id], &WITHOUT_MOUNTS[..], &shell].concat();
        let done = run(&args, Some(contents), USUAL).await?;
        if done.ok {
            return Ok(());
        }
        if let Some(why) = String::from_utf8_lossy(&done.stdout).strip_prefix(UNSENT) {
            return Err(not_sent(why.trim_end()));
        }
        if is_unstarted(&done.stderr) {
            return Err(not_sent(&done.stderr));
        }
        let (node, status) = (node.name.clone(), "file not written".into());
        Err(Error::Exec { node, status, stderr: format!("{path}: {}", done.stderr) })
    }
}

fn not_sent(node: &str, what: &str, why: &str) -> Error {
    Error::NotSent { node: node.to_owned(), message: format!("`{what}`: {why}") }
}

/// For scripts that change the node's network, or say that they need one of their own. Whoever owns a machine's
/// surroundings can do that. The other scripts of [`NodeExec::run`] cannot.
pub(crate) const AS_MACHINE_OWNER: &[&str] = &["--privileged"];

pub(crate) async fn run_script(id: &NodeId, name: &str, script: &Script) -> Result<Output> {
    run_script_with(&[], id, name, script).await
}

pub(crate) async fn run_script_with(options: &[&str], id: &NodeId, name: &str, script: &Script) -> Result<Output> {
    let not_sent = |why: &str| not_sent(name, &script.label, why);
    let id = full_id(id).map_err(|error| not_sent(&error.to_string()))?;
    // `timeout 0` would mean no limit at all.
    let seconds = format!("{:.3}", script.timeout.as_secs_f64().max(0.001));
    let length = script.body.len().to_string();
    let mark = Uuid::new_v4().simple().to_string();
    let run_it =
        format!("mark=$3\nunsent() {{ printf '\\n%s %s\\n' \"$mark\" \"{UNSENT}$1\"; exit; }}\n{IS_UP}\n{RUN}");
    let shell = ["/usr/bin/env", "-i", PATH, "/bin/bash", "-c", &run_it, "kh"];
    let rights: &[&str] = if options == AS_MACHINE_OWNER { &[] } else { &WITHOUT_MOUNTS[..] };
    let command = [&["-i", "--user", "root", id], rights, &shell[..], &[&seconds, &length, &mark]].concat();
    let args = [&["exec"], options, &command].concat();
    let timed_out = || Error::Timeout { what: format!("`{}` on {name}", script.label), after: script.timeout };
    let finished = match run(&args, Some(script.body.as_bytes()), script.timeout.saturating_add(OVERHEAD)).await {
        Err(Error::Timeout { .. }) => return Err(timed_out()),
        other => other?,
    };

    // docker exits with 1 both when the script did and when it could not run it. Only the line that the
    // wrapper writes tells them apart. What the script left running can still print after it.
    let text = String::from_utf8_lossy(&finished.stdout);
    let (stdout, rest) = text.split_once(&format!("\n{mark} ")).unwrap_or((&text, ""));
    let (status, late_output) = rest.split_once('\n').unwrap_or((rest, ""));
    if status == "late" {
        return Err(timed_out());
    }
    if let Some(why) = status.strip_prefix(UNSENT) {
        return Err(not_sent(why));
    }
    let Ok(status) = status.parse() else {
        if is_unstarted(&finished.stderr) {
            return Err(not_sent(&finished.stderr));
        }
        return Err(Error::Cloud {
            operation: format!("run `{}` on {name}", script.label),
            message: format!("it did not finish, and may or may not have run: {}", finished.stderr),
            retryable: false,
        });
    };
    Ok(Output { status, stdout: format!("{stdout}{late_output}"), stderr: finished.stderr, truncated: false })
}
