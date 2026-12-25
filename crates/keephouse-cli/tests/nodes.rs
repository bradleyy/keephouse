//! Every command that changes a cluster, with the program itself and real containers.

#![allow(clippy::unwrap_used, clippy::print_stdout)] // What kh printed is what one needs when this fails.

#[path = "common/bench.rs"]
mod bench;
mod common;
#[path = "common/harness.rs"]
mod harness;

use bench::{Bench, prefix};
use tokio::process::Command;

/// Of a server that lives as long as the test.
const KEYS: [&str; 2] = ["labroot", "labrootsecret123"];

impl Bench {
    /// Every server has all rows, and none twice.
    async fn assert_all_rows(&self) {
        self.assert_all("SELECT count(), uniqExact(id) FROM shop.orders", "1000\t1000").await;
    }
}

/// An S3 server in the network of the cluster, and servers that have a key for it in the place of the role that a
/// machine on EC2 has.
struct Bucket(String);

impl Drop for Bucket {
    fn drop(&mut self) {
        std::process::Command::new("docker").args(["rm", "-f", "-v", &self.0]).output().unwrap();
    }
}

impl Bucket {
    async fn start(bench: &Bench) -> Self {
        let bucket = Self(format!("{}bucket", prefix()));
        let network = bench.cluster.network();
        let [key, secret] = KEYS;
        let keys = [format!("RUSTFS_ACCESS_KEY={key}"), format!("RUSTFS_SECRET_KEY={secret}")];
        let mut run = vec!["run", "-d", "--name", &bucket.0, "--network", &network, "--network-alias", "bucket"];
        run.extend(["--memory=1500m", "--cpus=2", "-e", &keys[0], "-e", &keys[1], "rustfs/rustfs:latest"]);
        let started = Command::new("docker").args(run).output().await.unwrap();
        assert!(started.status.success(), "{}", String::from_utf8_lossy(&started.stderr));

        // Ubuntu's curl is too old for this.
        let make = format!(
            "for try in $(seq 60); do curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user {key}:{secret} \
             -X PUT http://127.0.0.1:9000/backups && exit 0; sleep 1; done; exit 1"
        );
        let made = Command::new("docker").args(["exec", &bucket.0, "sh", "-c", &make]).output().await.unwrap();
        assert!(made.status.success(), "{}", String::from_utf8_lossy(&made.stderr));
        let unit = "/etc/systemd/system/clickhouse-server.service.d";
        let give = format!(
            "mkdir -p {unit}\nprintf '[Service]\\nEnvironment=AWS_ACCESS_KEY_ID={key} AWS_SECRET_ACCESS_KEY={secret} \
             AWS_REGION=us-east-1\\n' > {unit}/90-bucket.conf\nsystemctl daemon-reload\nsystemctl restart clickhouse-server\n\
             for try in $(seq 50); do clickhouse-client -q 'SELECT 1' && exit 0; sleep 1; done; exit 1"
        );
        for node in &bench.servers().await {
            bench.shell(node, &give).await;
        }
        bucket
    }
}

/// All in one, because each cluster takes minutes and gigabytes.
#[tokio::test]
#[ignore = "needs Docker"]
async fn every_command_works_on_real_nodes() {
    let bench = Bench::start("nodes", "--version 26.3.84.3", "backups = \"http://bucket:9000/backups/prod\"").await;

    let first = bench.servers().await.remove(0);
    let sql = "CREATE DATABASE shop ON CLUSTER '{cluster}'; \
        CREATE TABLE shop.orders ON CLUSTER '{cluster}' (id UInt64, what String) \
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/orders', '{replica}') ORDER BY id; \
        INSERT INTO shop.orders SELECT number, toString(number) FROM numbers(1000)";
    bench.sql(&first, sql).await;

    let before = bench.names().await;
    println!("{before:?}");
    bench.done("node add --shard 1 --plan").await;
    assert_eq!(bench.names().await, before, "it was only a plan");
    let ran = bench.kh("node add --shard 1").await;
    assert_eq!((ran.code, bench.names().await), (65, before.clone()), "nobody agreed to that");
    bench.done("node add --shard 1 --yes").await;
    let after = bench.names().await;
    assert_eq!(after.len(), 3, "{after:?}");
    bench.assert_all_rows().await;

    let (name, id) = (&first.name, &first.id);
    let replace = format!("node replace {name} --yes --confirm {name}");
    bench.kill_at(&replace, "Launch").await;
    let said = bench.done(&replace).await;
    assert!(said.contains("This one goes on from there"), "{said}");
    assert_eq!(bench.names().await, after, "the new machine has the name of the old one");
    assert!(bench.servers().await.iter().all(|node| node.id != *id));
    bench.assert_all_rows().await;

    let last = after.last().unwrap();
    bench.done(&format!("node remove {last} --yes --confirm {last}")).await;
    assert_eq!(bench.names().await, before);
    bench.assert_all_rows().await;

    // What these commands leave behind is in order, with no restart in between.
    bench.done("doctor").await;

    let ran = bench.kh("restart --keeper --yes").await;
    assert!(ran.code == 65 && ran.said.contains("k1 is the only Keeper member that is up [keeper-quorum]"));
    assert!(bench.done("upgrade --finish --yes --confirm nodes").await.contains("Nothing to do."));

    let bucket = Bucket::start(&bench).await;
    let said = bench.done("backup create --yes").await;
    let backup = said.lines().find_map(|line| line.strip_prefix("Backup: ")).unwrap();
    assert!(bench.done("backup list").await.contains(backup));
    bench.done(&format!("backup verify {backup}")).await;
    bench.done(&format!("backup verify {backup} --contents")).await;
    let server = bench.servers().await.remove(0);
    bench.sql(&server, "DROP DATABASE shop ON CLUSTER '{cluster}' SYNC").await;
    bench.done(&format!("backup restore {backup} --yes")).await;
    bench.assert_all_rows().await;
    drop(bucket);

    // One member of Keeper can never go. With three, one at a time can.
    bench.done("node add --keeper --yes").await;
    bench.done("node add --keeper --yes").await;
    bench.done("doctor").await;
    bench.kill_at("restart --keeper --yes", "Stop clickhouse-keeper on k2").await;
    assert!(bench.done("abandon --yes").await.contains("All steps are done."));
    let ran = bench.kh("abandon --yes").await;
    assert!(ran.code == 65 && ran.said.contains("[nothing-to-abandon]"));
    let said = bench.done("restart --keeper --yes").await;
    assert!(!said.contains("This one goes on from there"), "that one was given up");

    let started = "SELECT toUnixTimestamp(now() - uptime())";
    let old = bench.ask(started).await;
    bench.done("restart --yes").await;
    for ((name, old), (_, new)) in old.iter().zip(bench.ask(started).await) {
        assert!(new.parse::<u64>().unwrap() > old.parse::<u64>().unwrap() + 1, "{name} was not restarted");
    }
    bench.assert_all_rows().await;

    let (old, new) = ("26.3.84.3", "26.8.74.6");
    let compatibility = "SELECT value FROM system.settings WHERE name = 'compatibility'";
    let all = |answer: &str| before.iter().map(|name| (name.clone(), answer.to_owned())).collect::<Vec<_>>();
    let unpinned = bench.ask(compatibility).await;
    assert_eq!(bench.ask("SELECT version()").await, all(old));
    let upgrade = format!("upgrade {new} --yes");
    // The first server is stopped at that moment.
    bench.kill_at(&upgrade, &format!("Install ClickHouse {new} on")).await;
    let said = bench.done(&upgrade).await;
    assert!(said.contains("This one goes on from there"), "{said}");
    assert_eq!(bench.ask("SELECT version()").await, all(new));
    assert_eq!(bench.ask(compatibility).await, all("26.3"), "the old version can read what they write");
    bench.assert_all_rows().await;

    let ran = bench.kh(&format!("upgrade {new} --keeper --yes")).await;
    assert!(ran.code != 0 && ran.said.contains("no way back to an older version of Keeper"), "{}", ran.code);
    bench.done(&format!("upgrade {new} --keeper --yes --confirm nodes")).await;
    let ran = bench.kh("upgrade --finish --yes").await;
    assert!(ran.code != 0 && ran.said.contains("no way back to the old version"), "{}", ran.code);
    let finish = "upgrade --finish --yes --confirm nodes";
    assert!(!bench.done(finish).await.contains("Nothing to do."));
    assert_eq!(bench.ask(compatibility).await, unpinned, "the pin is gone");
    assert!(bench.done(finish).await.contains("Nothing to do."));
    let said = bench.done("status").await;
    assert!(said.contains(new) && !said.contains(old), "{said}");
    bench.done("doctor").await;
    bench.assert_all_rows().await;
    bench.end().await;
}
