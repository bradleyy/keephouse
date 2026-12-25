//! Containers as machines, for every test here that needs Docker.

use std::collections::BTreeMap;
use std::process::Stdio;

use keephouse_core::exec::Output;
use keephouse_core::{ClusterName, Node, NodeId, NodeState, Phase, Role};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

pub async fn docker(args: &[&str], input: &str) -> Output {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    // The command may end without reading everything.
    let _ = stdin.write_all(input.as_bytes()).await;
    drop(stdin);
    let output = child.wait_with_output().await.unwrap();
    Output {
        status: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        truncated: false,
    }
}

pub async fn docker_ok(args: &[&str], input: &str) -> String {
    let output = docker(args, input).await;
    assert!(output.success(), "docker {args:?} {input}: {}{}", output.stdout, output.stderr);
    output.stdout.trim().to_owned()
}

/// A running server, with Keeper too when it has an id for it.
pub fn node(container: &str, name: &str, shard: &str, keeper: Option<u32>) -> Node {
    Node {
        id: NodeId::new(container),
        cluster: ClusterName::new("test"),
        name: name.into(),
        roles: [Some(Role::Server), keeper.map(|_| Role::Keeper)].into_iter().flatten().collect(),
        shard: Some(shard.into()),
        replica: Some(name.into()),
        keeper_id: keeper,
        host: name.into(),
        address: None,
        phase: Phase::Active,
        operation: None,
        data_disks: None,
        zone: None,
        machine_type: None,
        image: None,
        state: NodeState::Running,
        launched_at: None,
        tags: BTreeMap::new(),
    }
}
