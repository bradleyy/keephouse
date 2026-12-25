//! Running the `docker` command.

use std::process::Stdio;
use std::time::Duration;

use keephouse_core::{Error, Result};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use tokio::time::Instant;

/// Enough for any call that only talks to the Docker engine, even a busy one.
pub(crate) const USUAL: Duration = Duration::from_secs(120);

/// How often to look again while waiting for something.
pub(crate) const POLL: Duration = Duration::from_millis(200);

pub(crate) struct Finished {
    pub ok: bool,
    pub stdout: Vec<u8>,
    pub stderr: String,
}

/// Run `docker` and return what it said, whether it worked or not. `stdin` is the only way to pass
/// something secret: arguments show up in the process list.
pub(crate) async fn run(args: &[&str], stdin: Option<&[u8]>, limit: Duration) -> Result<Finished> {
    let mut child = spawn(args, if stdin.is_some() { Stdio::piped() } else { Stdio::null() })?;
    let pipe = child.stdin.take();
    let feed = async {
        if let (Some(mut pipe), Some(bytes)) = (pipe, stdin) {
            // docker may finish without reading everything. Its exit status says whether that is fine.
            let _ = pipe.write_all(bytes).await;
        }
    };
    let finished = async { tokio::join!(child.wait_with_output(), feed).0 };
    let output = tokio::time::timeout(limit, finished)
        .await
        .map_err(|_| Error::Timeout { what: operation(args), after: limit })?
        .map_err(|e| failure(args, e.to_string()))?;
    Ok(Finished {
        ok: output.status.success(),
        stdout: output.stdout,
        stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
    })
}

/// Start `docker`. It ends when the returned value is dropped.
pub(crate) fn spawn(args: &[&str], stdin: Stdio) -> Result<Child> {
    Command::new("docker")
        .args(args)
        .env("DOCKER_CLI_HINTS", "false")
        // Says what a build prints, line by line. A flag for that would be an error without buildx.
        .env("BUILDKIT_PROGRESS", "plain")
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| failure(args, format!("cannot run the `docker` command: {e}. Install Docker and try again")))
}

/// Run `docker`, insist that it works, and return its output without the last newline.
pub(crate) async fn docker(args: &[&str]) -> Result<String> {
    let finished = run(args, None, USUAL).await?;
    if !finished.ok {
        return Err(failure(args, finished.stderr));
    }
    Ok(String::from_utf8_lossy(&finished.stdout).trim_end().to_owned())
}

pub(crate) fn failure(args: &[&str], message: impl Into<String>) -> Error {
    Error::Cloud { operation: operation(args), message: message.into(), retryable: false }
}

/// `docker network connect`, without the arguments.
fn operation(args: &[&str]) -> String {
    let words = args.iter().take(2).take_while(|a| a.bytes().all(|b| b.is_ascii_lowercase()));
    words.fold("docker".to_owned(), |text, word| format!("{text} {word}"))
}

/// Whether every line of the answer says that the thing asked for is not there. `no such` alone would
/// also match `no such host`, which says nothing about a container.
pub(crate) fn is_missing(stderr: &str) -> bool {
    all_lines(stderr, |line| {
        ["container", "image", "network", "object", "volume"]
            .iter()
            .any(|kind| line.contains(&format!("no such {kind}")))
            || (line.contains("network ") && line.ends_with(" not found"))
    })
}

/// Whether Docker says that a `docker exec` did not start its command, because the container cannot run one.
pub(crate) fn is_unstarted(stderr: &str) -> bool {
    all_lines(stderr, |line| {
        line.starts_with("error response from daemon: ")
            && ["no such container", " is not running", " is paused", " is restarting"]
                .iter()
                .any(|why| line.contains(why))
    })
}

/// Whether the Docker engine itself said no. Any other failure can come after the engine has done what it was asked for:
/// the answer was lost on its way, or came too late.
pub(crate) fn is_refused(stderr: &str) -> bool {
    stderr.lines().any(|line| line.starts_with("Error response from daemon: "))
}

/// Whether Docker says that a folder is gone which the container has from a volume. The container can neither start nor be
/// looked into then.
pub(crate) fn has_lost_its_disk(message: &str) -> bool {
    message.contains("cannot access path") && message.contains("no such file or directory")
        // Kiri's words.
        || message.contains("subpath") && message.contains("does not exist in volume")
}

/// Whether Kiri could not look into a container because its last program was just ending. Docker has no such moment.
pub(crate) fn ends_at_this_moment(message: &str) -> bool {
    message.contains(": chroot: No such file or directory")
}

/// Run `docker ... rm` until everything in `names` is gone. When another kh is removing the same things,
/// this waits for it.
pub(crate) async fn remove(command: &[&str], names: &[&str]) -> Result<()> {
    let args = [command, names].concat();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let done = run(&args, None, USUAL).await?;
        if done.ok || is_missing(&done.stderr) {
            return Ok(());
        }
        // Docker lets go of a volume a moment after it has removed the container.
        let soon = |line: &str| is_missing(line) || line.contains("already in progress") || line.contains("in use");
        if !all_lines(&done.stderr, soon) || Instant::now() >= deadline {
            return Err(failure(&args, done.stderr));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// A text that says nothing passes no test. In front of any answer, `docker` can warn about itself, such as
/// about a configuration file that it may not read. That is no part of the answer.
fn all_lines(text: &str, test: impl Fn(&str) -> bool) -> bool {
    let text = text.to_ascii_lowercase();
    let mut lines = text.lines().filter(|line| !line.starts_with("warning:")).peekable();
    lines.peek().is_some() && lines.all(test)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_clear_answer_means_missing() {
        assert!(is_missing("Error response from daemon: No such container: ab\nError: No such object: cd"));
        assert!(is_missing("Error response from daemon: network ab not found"));
        let warning = "WARNING: Error loading config file: open /root/.docker/config.json: permission denied";
        assert!(is_missing(&format!("{warning}\nError response from daemon: network ab not found")));
        for unclear in [
            "",
            warning,
            "error during connect: dial tcp: lookup build-box: no such host",
            "context \"lab\": context not found",
            "Error response from daemon: No such container: ab\nCannot connect to the Docker daemon",
        ] {
            assert!(!is_missing(unclear), "{unclear}");
        }
    }

    #[test]
    fn only_dockers_own_refusal_means_that_nothing_was_started() {
        for refusal in ["No such container: ab", "container ab is not running", "Container ab is paused, unpause it"] {
            assert!(is_unstarted(&format!("Error response from daemon: {refusal}")), "{refusal}");
        }
        for unclear in
            ["", "the service is not running", "error during connect: EOF", "Error response from daemon: EOF"]
        {
            assert!(!is_unstarted(unclear), "{unclear}");
        }
        assert!(!is_unstarted("began\nError response from daemon: container ab is not running"));
    }

    #[test]
    fn a_lost_disk_is_known_by_the_words_of_each_engine() {
        for lost in [
            "Error response from daemon: cannot access path /v/_data/links/x: lstat /v/_data/disks/y: no such file or directory",
            "Error response from daemon: container ab: subpath \"links/x\" does not exist in volume",
        ] {
            assert!(has_lost_its_disk(lost), "{lost}");
        }
        for other in ["", "no such file or directory", "Error response from daemon: volume ab does not exist"] {
            assert!(!has_lost_its_disk(other), "{other}");
        }
    }

    #[test]
    fn only_the_engine_can_refuse() {
        assert!(is_refused("WARNING: no config\nError response from daemon: Conflict. The container name is in use"));
        for unclear in ["", "error during connect: Post \"http://docker/containers/create\": EOF", "unexpected EOF"] {
            assert!(!is_refused(unclear), "{unclear}");
        }
    }
}
