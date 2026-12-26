//! Running scripts on a node through SSM Run Command.

use std::time::Duration;

use aws_sdk_ec2::error::{ProvideErrorMetadata as _, SdkError};
use aws_sdk_ssm::config::retry::RetryConfig;
use aws_sdk_ssm::operation::send_command::SendCommandError;
use aws_sdk_ssm::types::CommandInvocationStatus;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use futures_util::stream::{StreamExt as _, TryStreamExt as _, iter};
use keephouse_core::exec::{Output, Script};
use keephouse_core::{Error, Node, Result};
use tokio::time::{Instant, sleep};
use uuid::Uuid;

use crate::client::{failed, throttled, unsigned};
use crate::frame::{self, Frame, LONGEST_OUTPUT, NOT_STARTED, PART, seconds};
use crate::{Aws, seal};

/// How long SSM keeps trying to hand a command to the node.
const DELIVERY: Duration = Duration::from_secs(60);
/// The wrapper's own time limit has to end the script before SSM does.
const SLACK: Duration = Duration::from_secs(20);
const NOT_IN_SSM: &str = "SSM cannot reach the machine. Check that it runs, that its SSM agent runs, and that its role has \
                          AmazonSSMManagedInstanceCore";
/// How much longer than [`DELIVERY`] SSM may show that it has not handed a command over.
const REPORT: Duration = Duration::from_secs(60);

/// What the agent on the node reports for one delivery.
struct Reply {
    status: i32,
    stdout: String,
    stderr: String,
    /// There may be another copy of the command, and nothing is known about that one.
    copied: bool,
}

/// A command that SSM has accepted.
struct Sent {
    /// SSM's id of it.
    command: String,
    copied: bool,
}

/// The script may have run, may be running, or may run later.
fn unclear(node: &Node, label: &str, why: impl std::fmt::Display) -> Error {
    Error::Exec {
        node: node.name.clone(),
        status: "outcome unknown".into(),
        stderr: format!("`{label}` may have run or not: {why}"),
    }
}

fn never_ran(node: &Node, label: &str, why: impl std::fmt::Display) -> Error {
    Error::NotSent { node: node.name.clone(), message: format!("`{label}`: {why}") }
}

/// Refusals that prove that no command was made.
fn refused(error: &SdkError<SendCommandError>) -> bool {
    matches!(error, SdkError::ConstructionFailure(_))
        || unsigned(error)
        || matches!(error.code(), Some(code) if throttled(code) || [
            "AccessDeniedException",
            "ExpiredTokenException",
            "InvalidDocument",
            "InvalidInstanceId",
            "InvalidParameters",
            "MaxDocumentSizeExceeded",
            "UnrecognizedClientException",
            "UnsupportedPlatformType",
            "ValidationException",
        ].contains(&code))
}

impl Aws {
    pub(crate) async fn run_script(&self, node: &Node, script: &Script) -> Result<Output> {
        self.run_with(node, script, &[]).await
    }

    /// Run a script that finds `data` next to itself.
    pub(crate) async fn run_with(&self, node: &Node, script: &Script, data: &[u8]) -> Result<Output> {
        let label = &script.label;
        let id = Uuid::new_v4();
        let wrapped = frame::wrap(id, &script.body, data, script.timeout).map_err(|why| never_ran(node, label, why))?;
        let reply = self.deliver(node, id, label, wrapped, script.timeout).await?;
        match reply.status {
            0 => {}
            NOT_STARTED if !reply.copied => return Err(never_ran(node, label, reply.stderr.trim())),
            other => {
                return Err(unclear(node, label, format!("its wrapper ended with {other}: {}", reply.stderr.trim())));
            }
        }
        let frame = frame::parse(id, &reply.stdout).map_err(|why| unclear(node, label, why))?;
        let Some(status) = frame.status else {
            return Err(Error::Timeout {
                what: format!("`{label}` on {}. It was stopped, but what it started may still run", node.name),
                after: script.timeout,
            });
        };
        let (stdout, stderr, truncated) = self.whole_output(node, id, label, frame).await;
        let text = |bytes: Vec<u8>| String::from_utf8_lossy(&bytes).into_owned();
        Ok(Output { status, stdout: text(stdout), stderr: text(stderr), truncated })
    }

    /// Fetch what did not fit into the frame. The script has ended and its status is known, so a
    /// failure here only marks the output as cut.
    async fn whole_output(&self, node: &Node, id: Uuid, label: &str, frame: Frame) -> (Vec<u8>, Vec<u8>, bool) {
        if frame.disk_full {
            tracing::warn!(node = %node.id, label, "the disk of the node is full, so output is missing");
        }
        let Frame { mut stdout, mut stderr, stdout_len, stderr_len, .. } = frame;
        let mut truncated = frame.disk_full || stdout_len.saturating_add(stderr_len) > LONGEST_OUTPUT;
        for (output, length, file) in [(&mut stdout, stdout_len, "out"), (&mut stderr, stderr_len, "err")] {
            if truncated {
                break;
            }
            let parts = (output.len()..length).step_by(PART);
            let parts: Vec<_> = parts.map(|offset| self.part(node, id, file, offset, length)).collect();
            // The agent runs five commands at once. Leave it room for others.
            match iter(parts).buffered(3).try_collect::<Vec<_>>().await {
                Ok(parts) => output.extend(parts.concat()),
                Err(error) => {
                    tracing::warn!(node = %node.id, label, %error, "could not fetch the whole output");
                    truncated = true;
                }
            }
        }
        (stdout, stderr, truncated)
    }

    /// One part of an output of `length` bytes.
    async fn part(&self, node: &Node, id: Uuid, file: &str, offset: usize, length: usize) -> Result<Vec<u8>> {
        let label = "read more output";
        let script = frame::part_script(id, file, offset);
        let reply = self.deliver(node, Uuid::new_v4(), label, script, Duration::from_secs(20)).await?;
        let part =
            BASE64_STANDARD.decode(reply.stdout.trim()).ok().filter(|part| part.len() == PART.min(length - offset));
        part.ok_or_else(|| unclear(node, label, "a part of the output is missing"))
    }

    /// Hand a command to the node and wait until it ends.
    async fn deliver(&self, node: &Node, id: Uuid, label: &str, command: String, limit: Duration) -> Result<Reply> {
        let instance = node.id.as_str();
        let limit = Duration::from_secs(seconds(limit)) + SLACK;
        let Sent { command, copied } = self.send(node, id, label, command, limit).await?;
        let sent = Instant::now();
        let mut pause = Duration::from_millis(400);
        loop {
            sleep(pause).await;
            pause = (pause * 3 / 2).min(Duration::from_secs(5));
            let asked = self.ssm.get_command_invocation().command_id(&command).instance_id(instance).send().await;
            let mut patience = DELIVERY + limit + SLACK;
            let seen = match asked {
                Ok(seen) => {
                    let details = seen.status_details().unwrap_or("no details").to_owned();
                    match seen.status() {
                        // `Failed` with a status of its own is a script that ended. The others are
                        // SSM's words for never having reached the node.
                        Some(CommandInvocationStatus::Success | CommandInvocationStatus::Failed) => {
                            if ["Undeliverable", "InvalidPlatform", "AccessDenied"]
                                .contains(&&*details.replace(' ', ""))
                            {
                                let why = format!("SSM could not deliver it: {details}");
                                return Err(if copied {
                                    unclear(node, label, why)
                                } else {
                                    never_ran(node, label, why)
                                });
                            }
                            return Ok(Reply {
                                status: seen.response_code(),
                                stdout: seen.standard_output_content.unwrap_or_default(),
                                stderr: seen.standard_error_content.unwrap_or_default(),
                                copied,
                            });
                        }
                        // SSM says `DeliveryTimedOut` also when the node went away in the middle.
                        Some(CommandInvocationStatus::TimedOut | CommandInvocationStatus::Cancelled) => {
                            return Err(unclear(node, label, format!("SSM gave up on it: {details}")));
                        }
                        // The node has not taken it. It still may, so giving up also cancels the command.
                        Some(CommandInvocationStatus::Pending | CommandInvocationStatus::Delayed) => {
                            patience = DELIVERY + REPORT;
                            format!("{details}. Its SSM agent does not answer")
                        }
                        _ => details,
                    }
                }
                // Normal right after sending.
                Err(e) if e.code() == Some("InvocationDoesNotExist") => {
                    patience = DELIVERY + REPORT;
                    "SSM does not list it".into()
                }
                Err(e) => match failed(format!("GetCommandInvocation {command}"), &e) {
                    Error::Cloud { message, retryable: true, .. } => message,
                    error => return Err(unclear(node, label, error)),
                },
            };
            if sent.elapsed() >= patience {
                // The wrapper has its own time limit, so this matters only for a command that has
                // not been delivered.
                if let Err(e) = self.ssm.cancel_command().command_id(&command).instance_ids(instance).send().await {
                    tracing::warn!(command, error = %failed("CancelCommand", &e), "could not cancel a command");
                }
                return Err(unclear(node, label, format!("no answer in time. Last seen: {seen}")));
            }
        }
    }

    async fn send(&self, node: &Node, id: Uuid, label: &str, command: String, limit: Duration) -> Result<Sent> {
        let comment: String = format!("keephouse {id} {label}").chars().take(100).collect();
        let request = self
            .ssm
            .send_command()
            .document_name("AWS-RunShellScript")
            .instance_ids(node.id.as_str())
            .comment(comment)
            .timeout_seconds(i32::try_from(DELIVERY.as_secs()).unwrap_or(i32::MAX))
            .parameters("commands", vec![command])
            .parameters("executionTimeout", vec![limit.as_secs().to_string()]);
        // Sending twice is harmless, because the wrapper runs once for each id. The SDK's own retries
        // are off because they would hide that an earlier attempt may have arrived.
        let once = aws_sdk_ssm::config::Builder::new().retry_config(RetryConfig::disabled());
        let mut may_have_arrived = false;
        let mut pause = Duration::from_millis(500);
        let mut why = String::new();
        for _ in 0..5 {
            let error = match request.clone().customize().config_override(once.clone()).send().await {
                Ok(sent) => {
                    let command = sent.command.and_then(|c| c.command_id);
                    let command = command.ok_or_else(|| unclear(node, label, "SSM did not name the command"))?;
                    return Ok(Sent { command, copied: may_have_arrived });
                }
                Err(error) => error,
            };
            let passes = matches!(error.code(), Some(code) if throttled(code));
            may_have_arrived |= !refused(&error);
            let words = failed("SendCommand", &error);
            if (refused(&error) && !passes) || matches!(&words, Error::Cloud { retryable: false, .. }) {
                return Err(match error.code() {
                    _ if may_have_arrived => unclear(node, label, words),
                    // Not `NotFound`: the machine may well exist, and serve traffic.
                    Some("InvalidInstanceId") => never_ran(node, label, NOT_IN_SSM),
                    _ => never_ran(node, label, words),
                });
            }
            why = words.to_string();
            sleep(pause).await;
            pause *= 2;
        }
        Err(if may_have_arrived { unclear(node, label, why) } else { never_ran(node, label, why) })
    }

    pub(crate) async fn write_file(
        &self,
        node: &Node,
        path: &str,
        contents: &[u8],
        mode: u32,
        owner: &str,
    ) -> Result<()> {
        let label = format!("write {path}");
        if !path.starts_with('/') || path.ends_with('/') || path.contains(char::is_control) {
            return Err(never_ran(node, &label, "that is not the full path of a file"));
        }
        let id = Uuid::new_v4();
        let key = self.must_work(node, &seal::key_script(id), &[]).await?;
        let key = BASE64_STANDARD.decode(key.trim()).map_err(|e| e.to_string());
        let sealed = key.and_then(|key| seal::seal(&key, contents));
        let sealed = sealed.map_err(|why| never_ran(node, &label, format!("the node's key is unusable: {why}")))?;
        let script = seal::open_script(id, &sealed, path, mode, owner);
        self.must_work(node, &script, &sealed.contents).await.map(|_| ())
    }

    async fn must_work(&self, node: &Node, script: &Script, data: &[u8]) -> Result<String> {
        let Output { status, stdout, stderr, .. } = self.run_with(node, script, data).await?;
        if status == 0 {
            return Ok(stdout);
        }
        Err(Error::Exec {
            node: node.name.clone(),
            status: format!("exit status {status}"),
            stderr: format!("`{}`: {}", script.label, stderr.trim()),
        })
    }
}
