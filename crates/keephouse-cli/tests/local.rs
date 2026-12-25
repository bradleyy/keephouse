//! `kh local` with real containers.

#![allow(clippy::unwrap_used, clippy::print_stdout)] // What kh printed is what one needs when this fails.

mod common;
#[path = "common/harness.rs"]
mod harness;

use std::time::Duration;

use harness::{Kh, Ran};
use keephouse_cli::local::Local;
use keephouse_cli::operations::Operations;
use keephouse_core::ExitCode;
use keephouse_core::exec::{NodeExec, Script};
use keephouse_docker::{Docker, LocalCluster};

/// At the front of every name in Docker.
fn prefix() -> String {
    std::env::var("KH_TEST_PREFIX").unwrap_or_else(|_| "kh-test-cli-".into())
}

/// The first command with a version downloads ClickHouse.
async fn kh(line: &str) -> Ran {
    kh_with("", line).await
}

/// `clusters` is added to the config file.
async fn kh_with(clusters: &str, line: &str) -> Ran {
    let backend = Operations { local: Local { prefix: Some(prefix()) }, ..Operations::default() };
    let ran = Kh { patience: Duration::from_secs(1800), config: clusters, ..Kh::new(&backend) }.run(line).await;
    println!("$ kh {line}\n{}{}", ran.out, ran.err);
    ran
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cluster_from_its_start_to_its_end_26_3() {
    from_start_to_end("26.3.84.3").await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cluster_from_its_start_to_its_end_26_8() {
    from_start_to_end("26.8.74.6").await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_cluster_from_its_start_to_its_end_26_12() {
    from_start_to_end("26.12.5.12").await;
}

/// All in one, because each cluster takes a minute and 2.3 GB.
async fn from_start_to_end(version: &str) {
    let name = format!("local-{}", version.split('.').take(2).collect::<Vec<_>>().join("-"));
    let cluster = LocalCluster::new(&name).unwrap().with_prefix(&prefix()).unwrap();
    // What a run left behind that was cut short.
    cluster.down().await.unwrap();
    let there_is_none = format!("There is no local cluster `{name}`. `kh local up` starts one.\n");
    let ran = kh(&format!("local status --cluster {name}")).await;
    assert_eq!((ran.code, ran.out), (ExitCode::Failure, there_is_none));

    let up = format!("local up --cluster {name} --yes");
    let ran = kh(&format!("{up} --version {version}")).await;
    assert_eq!(ran.code, ExitCode::Ok);
    let step = format!(
        "1. Start or complete a cluster of 1 keeper(s), 1 shard(s) with 2 replica(s) and network disks, with \
             ClickHouse {version} (can be undone)"
    );
    assert!(ran.out.contains(&step), "the help promises this shape");
    assert!(ran.out.contains("- Touch anything outside Docker on this computer"));
    // What it says to put into kh.toml is all that the other commands need.
    let clusters = &ran.out[ran.out.find(&format!("[clusters.{name}]")).unwrap()..];
    let ran = kh_with(clusters, &format!("status --cluster {name}")).await;
    assert_eq!(ran.code, ExitCode::Ok);
    let ran = kh_with(clusters, &format!("doctor --cluster {name}")).await;
    assert_eq!(ran.code, ExitCode::Ok);
    let ran = kh(&format!("local status --cluster {name}")).await;
    assert_eq!((ran.code, ran.out.matches(" well ").count()), (ExitCode::Ok, 3));
    assert_eq!(ran.out.matches("127.0.0.1:").count(), 4, "HTTP and native of two servers");

    // What is not said stays, also a version that is not the usual one.
    let ran = kh(&up).await;
    assert!(ran.code == ExitCode::Ok && ran.out.contains(&step));
    let ran = kh(&format!("{up} --shards 2")).await;
    assert_eq!(ran.code, ExitCode::Refused);
    assert!(ran.err.contains("[local-cluster-exists]"));

    // A server that comes back empty would give clients wrong answers.
    let nodes = cluster.status().await.unwrap();
    let mut servers = nodes.iter().filter(|local| local.http_port.is_some()).map(|local| &local.node);
    let (stays, lost) = (servers.next().unwrap(), servers.next().unwrap());
    let create = "clickhouse-client -q 'CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id'";
    assert!(Docker.run(stays, &Script::new("create a table", create)).await.unwrap().success());
    cluster.kill_with_disk(lost).await.unwrap();
    let ran = kh(&up).await;
    assert_eq!(ran.code, ExitCode::Ok);
    let warning = format!("Warning: {} gets no clients yet: another server has tables that this one lacks", lost.name);
    assert!(ran.out.contains(&warning) && ran.out.contains("default.t"));
    assert!(!kh(&up).await.out.contains("Nothing to do"), "it looks again");

    let down = format!("local down --cluster {name} --yes");
    let ran = kh(&down).await;
    assert_eq!(ran.code, ExitCode::Refused);
    assert_eq!(cluster.status().await.unwrap().len(), 3, "nobody agreed to that");
    let ran = kh(&format!("{down} --confirm {name}")).await;
    assert_eq!(ran.code, ExitCode::Ok);
    assert!(ran.out.contains(&lost.name) && ran.out.contains("CANNOT BE UNDONE"));
    assert!(cluster.status().await.unwrap().is_empty());

    // A run that was cut short can leave disks without a node, and nobody sees them here.
    let ran = kh(&format!("{down} --confirm {name}")).await;
    assert!(ran.code == ExitCode::Ok && ran.out.contains("no node, but maybe disks"));
    assert!(ran.out.ends_with("All steps are done.\n"), "not `Nothing to do`");
}
