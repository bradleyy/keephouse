//! A cluster of `kh local` in real containers, and the `kh` program itself to work on it.
//!
//! Only `kh local` runs in this process, because the program has no option for the names of its containers.

#![allow(dead_code, clippy::unwrap_used, clippy::print_stdout)] // What kh printed is what one needs when a test fails.

use std::process::Stdio;
use std::time::{Duration, Instant};

use keephouse_cli::local::Local;
use keephouse_cli::operations::Operations;
use keephouse_core::exec::{NodeExec, Script};
use keephouse_core::{ExitCode, Node, NodeState};
use keephouse_docker::{Docker, LocalCluster};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};

use crate::harness::Kh;

pub fn prefix() -> String {
    std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-cli-".into())
}

/// The cluster, and the folder with its kh.toml.
pub struct Bench {
    pub name: &'static str,
    pub cluster: LocalCluster,
    pub folder: TempDir,
}

pub struct Ran {
    pub code: i32,
    /// Both streams, one after the other.
    pub said: String,
}

/// A program that is at work.
pub struct Begun {
    kh: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

impl Begun {
    /// Wait for its end. Its exit code.
    pub async fn end(mut self) -> i32 {
        while let Some(line) = self.lines.next_line().await.unwrap() {
            println!("{line}");
        }
        let output = self.kh.wait_with_output().await.unwrap();
        println!("{}[exit {:?}]\n", String::from_utf8(output.stderr).unwrap(), output.status.code());
        output.status.code().unwrap()
    }
}

impl Bench {
    /// Start a cluster of this shape, with the ClickHouse of `KH_CLICKHOUSE` unless the shape names one, and with what `kh local up` says to put into kh.toml and `more` settings.
    pub async fn start(name: &'static str, shape: &str, more: &str) -> Self {
        let cluster = LocalCluster::new(name).unwrap().with_prefix(&prefix()).unwrap();
        // What a run left behind that was cut short.
        cluster.down().await.unwrap();
        let version = std::env::var("KH_CLICKHOUSE").ok().filter(|_| !shape.contains("--version"));
        let version = version.map(|version| format!(" --version {version}")).unwrap_or_default();
        let up = local(name, &format!("up {shape}{version}")).await;
        let config = &up[up.find(&format!("[clusters.{name}]")).unwrap()..];
        let folder = TempDir::new().unwrap();
        std::fs::write(folder.path().join("kh.toml"), format!("{config}\n{more}\n")).unwrap();
        Self { name, cluster, folder }
    }

    pub async fn end(self) {
        local(self.name, &format!("down --confirm {}", self.name)).await;
        assert!(self.cluster.status().await.unwrap().is_empty());
    }

    pub fn command(&self, line: &str) -> Command {
        println!("$ kh {line}");
        let mut command = Command::new(assert_cmd::cargo::cargo_bin!("kh"));
        command.args(line.split(' ')).current_dir(self.folder.path()).env_remove("KH_CONFIG");
        command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true);
        command
    }

    pub async fn kh(&self, line: &str) -> Ran {
        let start = Instant::now();
        let output = self.command(line).output().await.unwrap();
        let said = String::from_utf8(output.stdout).unwrap() + &String::from_utf8(output.stderr).unwrap();
        println!("{said}[exit {:?} after {:?}]\n", output.status.code(), start.elapsed());
        Ran { code: output.status.code().unwrap(), said }
    }

    pub async fn done(&self, line: &str) -> String {
        let ran = self.kh(line).await;
        assert_eq!(ran.code, 0, "{line}");
        ran.said
    }

    /// It ends with this code and says this.
    pub async fn ends(&self, line: &str, code: i32, text: &str) {
        let ran = self.kh(line).await;
        assert!(ran.code == code && ran.said.contains(text), "{line}: exit {}, not {code} with `{text}`", ran.code);
    }

    /// Start the program and wait until it does something and prints this.
    pub async fn begin(&self, line: &str, text: &str) -> Begun {
        let mut kh = self.command(line).spawn().unwrap();
        let mut lines = BufReader::new(kh.stdout.take().unwrap()).lines();
        let mut has_begun = false;
        while let Some(line) = lines.next_line().await.unwrap() {
            println!("{line}");
            has_begun |= line.starts_with("Running ");
            if has_begun && line.contains(text) {
                return Begun { kh, lines };
            }
        }
        panic!("it never came to `{text}`");
    }

    /// Kill the program as soon as it prints this.
    pub async fn kill_at(&self, line: &str, text: &str) {
        self.begin(line, text).await.kh.kill().await.unwrap();
        println!("[killed]\n");
    }

    /// The servers that run, by name.
    pub async fn servers(&self) -> Vec<Node> {
        let nodes = self.cluster.status().await.unwrap().into_iter().filter(|local| local.http_port.is_some());
        nodes.map(|local| local.node).filter(|node| node.state == NodeState::Running).collect()
    }

    pub async fn names(&self) -> Vec<String> {
        self.servers().await.into_iter().map(|node| node.name).collect()
    }

    /// The machine is gone at once, as when its hardware fails.
    pub async fn kill(&self, node: &Node) {
        let killed = Command::new("docker").args(["kill", node.id.as_str()]).output().await.unwrap();
        assert!(killed.status.success(), "{}", String::from_utf8_lossy(&killed.stderr));
    }

    pub async fn shell(&self, node: &Node, script: &str) -> String {
        let output = Docker.run(node, &Script::new("prepare the test", script)).await.unwrap();
        assert!(output.success(), "{}: {script}\n{}", node.name, output.stderr);
        output.stdout.trim().to_owned()
    }

    pub async fn sql(&self, node: &Node, sql: &str) -> String {
        self.shell(node, &format!("clickhouse-client -q \"{sql}\"")).await
    }

    /// The answer of every server that runs, by name.
    pub async fn ask(&self, sql: &str) -> Vec<(String, String)> {
        let mut answers = Vec::new();
        for node in self.servers().await {
            let answer = self.sql(&node, sql).await;
            answers.push((node.name, answer));
        }
        answers
    }

    /// Every server that runs gives this answer.
    pub async fn assert_all(&self, sql: &str, expected: &str) {
        for (name, answer) in self.ask(sql).await {
            assert_eq!(answer, expected, "{name}: {sql}");
        }
    }
}

/// `kh local`, which must succeed.
async fn local(name: &str, line: &str) -> String {
    let backend = Operations { local: Local { prefix: Some(prefix()) }, ..Operations::default() };
    let line = format!("local {line} --cluster {name} --yes");
    let ran = Kh { patience: Duration::from_secs(1800), ..Kh::new(&backend) }.run(&line).await;
    println!("$ kh {line}\n{}{}", ran.out, ran.err);
    assert_eq!(ran.code, ExitCode::Ok);
    ran.out
}
