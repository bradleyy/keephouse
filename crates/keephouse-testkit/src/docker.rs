//! Containers for the tests that need real servers.
//!
//! Other people's containers run on the same engine. So a test names its own, and only those are removed.

// Without `docker` such a test cannot go on.
#![allow(clippy::unwrap_used)]

use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::process::Stdio;

use async_trait::async_trait;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::{Error, Node, Result};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;
use uuid::Uuid;

/// Run `docker` with this input. It is killed when the caller gives up.
pub async fn docker(args: &[&str], input: impl AsRef<[u8]> + Send) -> Output {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut pipe = child.stdin.take().unwrap();
    let feed = async move {
        // The command may end without reading everything.
        let _ = pipe.write_all(input.as_ref()).await;
    };
    said(tokio::join!(feed, child.wait_with_output()).1.unwrap())
}

/// What it prints on stdout. It has to work.
pub async fn docker_ok(args: &[&str]) -> String {
    docker_fed(args, "").await
}

/// The same with input.
pub async fn docker_fed(args: &[&str], input: &str) -> String {
    checked(args, input, docker(args, input).await)
}

/// Copy a file into a container, running or not. Everybody can read it.
pub async fn put(container: &str, path: &str, text: &str) {
    let (file, place) = (local(text), format!("{container}:{path}"));
    docker_ok(&["cp", "-q", file.to_str().unwrap(), &place]).await;
    std::fs::remove_file(file).unwrap();
}

/// What a container needs so that systemd in it can write to its own cgroups, as in keephouse-docker. Kiri ignores the
/// usual option, so there the boot script mounts them. It gives up the right to mount before systemd starts.
pub async fn own_cgroups() -> &'static [&'static str] {
    if docker_ok(&["info", "--format", "{{.OperatingSystem}}"]).await == "Kiri" {
        return &["--cgroupns", "private", "--cap-add", "SYS_ADMIN"];
    }
    &["--cgroupns", "private", "--security-opt", "writable-cgroups=true"]
}

/// The same for tests without an async runtime.
pub mod blocking {
    use std::io::Write as _;
    use std::process::Command;

    use super::{Output, Stdio, checked, local, said};

    pub fn docker(args: &[&str], input: impl AsRef<[u8]> + Send) -> Output {
        let mut child = Command::new("docker")
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut pipe = child.stdin.take().unwrap();
        std::thread::scope(|scope| {
            // It can print while it still reads, and may end without reading everything.
            scope.spawn(move || drop(pipe.write_all(input.as_ref())));
            said(child.wait_with_output().unwrap())
        })
    }

    pub fn docker_ok(args: &[&str]) -> String {
        checked(args, "", docker(args, ""))
    }

    pub fn put(container: &str, path: &str, text: &str) {
        let (file, place) = (local(text), format!("{container}:{path}"));
        docker_ok(&["cp", "-q", file.to_str().unwrap(), &place]);
        std::fs::remove_file(file).unwrap();
    }
}

fn said(done: std::process::Output) -> Output {
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    let status = done.status.code().unwrap_or(-1);
    Output { status, stdout: text(&done.stdout), stderr: text(&done.stderr), truncated: false }
}

fn checked(args: &[&str], input: &str, done: Output) -> String {
    assert!(done.success(), "docker {args:?} {input}: {}{}", done.stdout, done.stderr);
    done.stdout.trim().to_owned()
}

fn local(text: &str) -> PathBuf {
    let file = std::env::temp_dir().join(format!("kh-test-{}", Uuid::new_v4().simple()));
    std::fs::write(&file, text).unwrap();
    std::fs::set_permissions(&file, Permissions::from_mode(0o644)).unwrap();
    file
}

/// Containers, and the network that they are in. They are removed when this is dropped, also when the test fails. Make
/// it before them.
#[derive(Default)]
pub struct Cleanup {
    pub containers: Vec<String>,
    pub network: Option<String>,
}

impl Cleanup {
    #[must_use]
    pub fn of(container: &str) -> Self {
        Self { containers: vec![container.to_owned()], network: None }
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        // Some may be gone already, or were never made.
        let docker = |args: &[&str], names: &[String]| {
            let _ = std::process::Command::new("docker").args(args).args(names).output();
        };
        docker(&["rm", "-f", "-v"], &self.containers);
        if let Some(network) = self.network.take() {
            docker(&["network", "rm"], &[network]);
        }
    }
}

/// Runs scripts with bash in the container that the id of a node names.
#[derive(Debug, Clone, Copy)]
pub struct DockerExec;

#[async_trait]
impl NodeExec for DockerExec {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        // As input, because the arguments of a process are for everybody to read.
        let args = ["exec", "-i", node.id.as_str(), "bash"];
        let output = tokio::time::timeout(script.timeout, docker(&args, &script.body)).await.map_err(|_| {
            Error::Timeout { what: format!("{} on {}", script.label, node.name), after: script.timeout }
        })?;
        if output.stderr.contains("Error response from daemon") {
            return Err(Error::NotSent { node: node.name.clone(), message: output.stderr });
        }
        Ok(output)
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let write = format!(
            "umask 077; cat > {path}.new && chmod {mode:o} {path}.new && chown {owner} {path}.new && mv {path}.new {path}"
        );
        let output = docker(&["exec", "-i", node.id.as_str(), "sh", "-c", &write], contents).await;
        if output.success() {
            return Ok(());
        }
        Err(Error::Exec { node: node.name.clone(), status: output.status.to_string(), stderr: output.stderr })
    }
}
