//! SSM, and what runs on the nodes.

use std::io::Write as _;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::prelude::{BASE64_STANDARD, Engine as _};
use serde_json::json;
use tokio::time::Instant;

use super::{Answer, Call, State, bad};

/// What a node does with a command.
#[derive(Clone)]
pub enum Shell {
    /// Unpacks the script and its data as the wrapper does, and answers with this status, output and
    /// error output.
    Plays(Arc<Plays>),
    /// SSM gives this answer to every command: status, details, exit status, error output.
    Says(&'static str, &'static str, i32, &'static str),
    /// Runs the command in this container, the way the SSM agent does.
    Docker(String),
}

type Plays = dyn Fn(&str, Vec<u8>) -> (i32, Vec<u8>, String) + Send + Sync;

impl Shell {
    pub fn plays(play: impl Fn(&str, Vec<u8>) -> (i32, Vec<u8>, String) + Send + Sync + 'static) -> Self {
        Self::Plays(Arc::new(play))
    }
}

impl Default for Shell {
    fn default() -> Self {
        Self::plays(|_, _| (0, vec![], String::new()))
    }
}

struct Reply {
    status: &'static str,
    details: &'static str,
    code: i32,
    stdout: String,
    stderr: String,
}

pub struct Command {
    known_at: Instant,
    /// `None` while it runs.
    reply: Arc<Mutex<Option<Reply>>>,
}

fn ended(code: i32, stdout: String, stderr: String) -> Reply {
    let status = if code == 0 { "Success" } else { "Failed" };
    Reply { status, details: status, code, stdout, stderr }
}

impl State {
    pub(super) fn ssm(&mut self, call: &Call) -> Answer {
        match call.action.as_str() {
            "GetParameter" => self.parameter(call),
            "SendCommand" => self.send_command(call),
            "GetCommandInvocation" => {
                let command = &self.commands[call.need("CommandId")];
                if command.known_at > Instant::now() {
                    return bad("InvocationDoesNotExist", "");
                }
                let reply = command.reply.lock().expect("a reply");
                let (status, details, code, stdout, stderr) = match &*reply {
                    None => ("InProgress", "InProgress", -1, "", ""),
                    Some(r) => (r.status, r.details, r.code, &*r.stdout, &*r.stderr),
                };
                let answer = json!({
                    "CommandId": call.need("CommandId"),
                    "InstanceId": call.need("InstanceId"),
                    "DocumentName": "AWS-RunShellScript",
                    "PluginName": "aws:runShellScript",
                    "Status": status,
                    "StatusDetails": details,
                    "ResponseCode": code,
                    "StandardOutputContent": stdout,
                    "StandardErrorContent": stderr,
                });
                Answer::Good(answer.to_string())
            }
            "CancelCommand" => Answer::Good("{}".into()),
            other => panic!("the fake has no SSM action {other}"),
        }
    }

    fn send_command(&mut self, call: &Call) -> Answer {
        let now = Instant::now();
        let id = call.need("InstanceIds.1");
        if !self.machines.get(id).is_some_and(|m| m.state == "running" && m.agent_at <= now) {
            return bad("InvalidInstanceId", "Instances not in a valid state for account");
        }
        assert_eq!(call.need("DocumentName"), "AWS-RunShellScript");
        assert!(call.need("TimeoutSeconds").parse::<u32>().expect("a number") >= 30);
        assert!(call.need("Parameters.executionTimeout.1").parse::<u32>().expect("a number") >= 5);
        assert!(call.need("Comment").chars().count() <= 100);
        assert!(call.body.len() < 97_000, "SSM refuses a command of {} bytes", call.body.len());
        let command = call.need("Parameters.commands.1").to_owned();
        assert!(!command.contains("{{"), "SSM would fill in the braces");

        let reply = Arc::new(Mutex::new(None));
        match self.shell.clone() {
            Shell::Says("InProgress", ..) => {}
            Shell::Says(status, details, code, stderr) => {
                let reply = &mut *reply.lock().expect("a reply");
                *reply = Some(Reply { status, details, code, stdout: String::new(), stderr: stderr.into() });
            }
            Shell::Plays(play) => *reply.lock().expect("a reply") = Some(played(&command, &*play)),
            Shell::Docker(container) => {
                let reply = reply.clone();
                std::thread::spawn(move || {
                    let done = agent(&container, &command);
                    *reply.lock().expect("a reply") = Some(done);
                });
            }
        }
        let id = self.id("cmd");
        let known_at = now + Duration::from_secs(1);
        self.commands.insert(id.clone(), Command { known_at, reply });
        let command = json!({
            "CommandId": id,
            "DocumentName": "AWS-RunShellScript",
            "InstanceIds": [call.need("InstanceIds.1")],
            "RequestedDateTime": 1_767_323_045.5,
            "Status": "Pending",
            "StatusDetails": "Pending",
            "TargetCount": 1,
        });
        Answer::Good(json!({ "Command": command }).to_string())
    }
}

/// Take a wrapped script apart: its id, the script, and the data.
pub fn unwrap(command: &str) -> Option<(String, String, Vec<u8>)> {
    let id = command.lines().find_map(|line| line.strip_prefix("id=")?.split(';').next())?;
    let mut parts = command.lines().skip_while(|line| !line.starts_with("  take script")).skip(1);
    let script = BASE64_STANDARD.decode(parts.next()?).ok()?;
    let data = BASE64_STANDARD.decode(parts.nth(1)?).ok()?;
    Some((id.into(), String::from_utf8(script).ok()?, data))
}

fn played(command: &str, play: &Plays) -> Reply {
    // A request for more output. This node has forgotten it.
    let Some((id, script, data)) = unwrap(command) else { return ended(1, String::new(), "no such file".into()) };
    let (status, stdout, stderr) = play(&script, data);
    let head = format!("@@keephouse {id} {status} {} {} yes", stdout.len(), stderr.len());
    let first = &stdout[..stdout.len().min(13_500)];
    let [first, stderr] = [first, stderr.as_bytes()].map(|bytes| BASE64_STANDARD.encode(bytes));
    ended(0, format!("{head}\n{first}\n{stderr}.\n"), String::new())
}

/// The agent writes the commands to a file and runs that. It gives some exit statuses a meaning of
/// their own, and SSM cuts the output.
fn agent(container: &str, command: &str) -> Reply {
    let run = "f=$(mktemp) && cat >$f && chmod 700 $f && sh -c $f; s=$?; rm -f $f; exit $s";
    let mut child = std::process::Command::new("docker")
        .args(["exec", "-i", "-u", "0", container, "sh", "-c", run])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the docker command");
    child.stdin.take().expect("its input").write_all(command.as_bytes()).expect("the command is written");
    let output = child.wait_with_output().expect("the docker command ends");
    let code = output.status.code().expect("an exit status");
    assert!(![137, 168, 169, 194].contains(&code), "SSM would not report {code}, but do something with it");
    let text = |bytes: Vec<u8>, most: usize| {
        let mut bytes = bytes;
        bytes.truncate(most);
        String::from_utf8(bytes).expect("only text can come back from SSM")
    };
    ended(code, text(output.stdout, 24_000), text(output.stderr, 8_000))
}
