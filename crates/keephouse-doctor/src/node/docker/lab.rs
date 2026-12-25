//! A machine with systemd and the packaged ClickHouse, in a container.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use keephouse_core::check::{CheckCx, Finding};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::{ClusterName, Node, Result, Topology};
use keephouse_server::{Credentials, ExecSql};
use keephouse_testkit::SimCluster;

use crate::report::{Limits, Report, run};
use engine::{docker, docker_ok, node};

#[path = "../../../tests/common/docker.rs"]
mod engine;

const PREFIX: &str = "c-doctor-node";

/// Name for tags, and the image of ClickHouse.
pub const VERSIONS: [(&str, &str); 2] =
    [("26.3", "clickhouse/clickhouse-server:26.3.84.3"), ("26.12", "clickhouse/clickhouse-server:26.12.5.12-ubuntu")];

/// The packaged unit file, started by a real systemd, as on a machine.
const DOCKERFILE: &str = r#"ARG BASE
FROM ${BASE}
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends systemd systemd-sysv curl >/dev/null \
 && rm -rf /var/lib/apt/lists/* \
 && find /lib/systemd/system/*.wants /etc/systemd/system/*.wants -type l ! -name '*tmpfiles*' ! -name '*journal*' -delete \
 && rm -f /etc/clickhouse-server/config.d/docker_related_config.xml \
 && install -d -o clickhouse -g clickhouse /var/log/clickhouse-server \
 && install -d /etc/systemd/system/multi-user.target.wants \
 && ln -s /lib/systemd/system/clickhouse-server.service /etc/systemd/system/multi-user.target.wants/
STOPSIGNAL SIGRTMIN+3
ENTRYPOINT ["/bin/sh", "/usr/local/lib/kh-lab/boot"]
CMD []
"#;

/// The first program of the nodes that `kh` makes in Docker.
const BOOT: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../keephouse-docker/image/boot"));

/// Small caches and pools, and a Keeper inside the server.
const CONFIG: &str = "<clickhouse>
    <listen_host>0.0.0.0</listen_host>
    <logger><level>information</level><size>50M</size><count>2</count></logger>
    <skip_binary_checksum_checks>1</skip_binary_checksum_checks>
    <mark_cache_size>16777216</mark_cache_size>
    <uncompressed_cache_size>0</uncompressed_cache_size>
    <background_pool_size>4</background_pool_size>
    <merge_tree>
        <number_of_free_entries_in_pool_to_execute_mutation>1</number_of_free_entries_in_pool_to_execute_mutation>
        <number_of_free_entries_in_pool_to_lower_max_size_of_merge>1</number_of_free_entries_in_pool_to_lower_max_size_of_merge>
        <number_of_free_entries_in_pool_to_execute_optimize_entire_partition>1</number_of_free_entries_in_pool_to_execute_optimize_entire_partition>
    </merge_tree>
    <keeper_server>
        <tcp_port>9181</tcp_port><server_id>1</server_id>
        <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
        <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
        <raft_configuration><server><id>1</id><hostname>localhost</hostname><port>9234</port></server></raft_configuration>
    </keeper_server>
    <zookeeper replace=\"1\"><node><host>localhost</host><port>9181</port></node></zookeeper>
    <macros><shard>1</shard><replica>r1</replica></macros>
</clickhouse>
";

const USERS: &str =
    "<clickhouse><users><default><access_management>1</access_management></default></users></clickhouse>";

/// What keephouse-bootstrap tells systemd about the data disk.
const DATA_DISK: &str = "[Unit]\nAssertPathIsMountPoint=/var/lib/clickhouse\n";

/// What gives a container cgroups that it can write to, as `options_for` of keephouse-docker: Kiri takes the usual option
/// and does nothing about it, so there [`BOOT`] needs the right to mount.
async fn own_cgroups() -> &'static str {
    let engine = docker_ok(&["info", "--format", "{{.OperatingSystem}}"], "").await;
    if engine == "Kiri" { "--cap-add=SYS_ADMIN" } else { "--security-opt=writable-cgroups=true" }
}

struct DockerExec;

#[async_trait]
impl NodeExec for DockerExec {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        Ok(docker(&["exec", "-i", node.id.as_str(), "bash", "-s"], &script.body).await)
    }

    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!("a check changes nothing")
    }
}

/// One machine. Dropping it removes the container.
pub struct Lab {
    pub id: String,
    pub version: &'static str,
}

impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker").args(["rm", "-f", "-v", &self.id]).output();
    }
}

/// What differs from a healthy machine before the first start.
#[derive(Default)]
pub struct Options<'a> {
    /// Instead of a data disk of 1 GB.
    pub data: Option<&'a [&'a str]>,
    pub docker: &'a [&'a str],
    pub files: &'a [(&'a str, &'a str)],
}

impl Lab {
    /// Start one, and wait until ClickHouse answers.
    pub async fn start(name: &str, (version, base): (&'static str, &str), options: &Options<'_>) -> Self {
        let lab = Self::boot(name, (version, base), options).await;
        lab.up().await;
        lab
    }

    pub async fn boot(name: &str, (version, base): (&'static str, &str), options: &Options<'_>) -> Self {
        let image = format!("{PREFIX}-img:{version}");
        docker_ok(&["build", "-q", "-t", &image, "--build-arg", &format!("BASE={base}"), "-"], DOCKERFILE).await;
        let unique = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() % 1_000_000;
        let lab = Self { id: format!("{PREFIX}-{name}-{}-{unique}", version.replace('.', "")), version };
        let mut args = vec![
            "create",
            "--name",
            &lab.id,
            "--memory=1500m",
            "--ulimit=nofile=1048576:1048576",
            "--cpus=2",
            "--cgroupns=private",
        ];
        args.extend([own_cgroups().await, "--tmpfs=/run", "--tmpfs=/run/lock", "--cap-add=SYS_PTRACE"]);
        args.extend(options.data.unwrap_or(&["--tmpfs=/var/lib/clickhouse:size=1g"]));
        args.extend(options.docker);
        args.push(&image);
        docker_ok(&args, "").await;
        let files = [
            ("/usr/local/lib/kh-lab/boot", BOOT),
            ("/etc/clickhouse-server/config.d/10-lab.xml", CONFIG),
            ("/etc/clickhouse-server/users.d/10-lab.xml", USERS),
            ("/etc/systemd/system/clickhouse-server.service.d/data-disk.conf", DATA_DISK),
        ];
        let tree = std::env::temp_dir().join(&lab.id);
        for (path, contents) in files.iter().chain(options.files) {
            let path = tree.join(path.trim_start_matches('/'));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, contents).unwrap();
        }
        docker_ok(&["cp", "-q", &format!("{}/.", tree.display()), &format!("{}:/", lab.id)], "").await;
        std::fs::remove_dir_all(tree).unwrap();
        docker_ok(&["start", &lab.id], "").await;
        lab
    }

    pub async fn up(&self) {
        let end = Instant::now() + Duration::from_secs(240);
        while self.exec("clickhouse-client -q 'SELECT 1'").await.stdout != "1\n" {
            if Instant::now() > end {
                let log = self
                    .exec("systemctl status clickhouse-server; tail -n 5 /var/log/clickhouse-server/*.err.log")
                    .await;
                panic!("{} did not start: {}{}", self.id, log.stdout, log.stderr);
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    pub async fn restart(&self) {
        self.sh("systemctl restart clickhouse-server").await;
        self.up().await;
    }

    pub async fn exec(&self, script: &str) -> Output {
        docker(&["exec", "-i", &self.id, "bash", "-s"], script).await
    }

    pub async fn sh(&self, script: &str) -> String {
        docker_ok(&["exec", "-i", &self.id, "bash", "-euo", "pipefail", "-s"], script).await
    }

    pub async fn sql(&self, sql: &str) -> String {
        docker_ok(&["exec", "-i", &self.id, "clickhouse-client", "-m", "--queries-file", "/dev/stdin"], sql).await
    }

    /// For statements that fail on purpose. Each runs on its own.
    pub async fn sql_that_fails(&self, sql: &str) {
        let output = docker(&["exec", "-i", &self.id, "clickhouse-client", "-q", sql], "").await;
        assert!(!output.success(), "this should have failed: {sql}");
    }

    /// Ask again and again until the answer is `wanted`.
    pub async fn until(&self, sql: &str, wanted: &str) {
        let end = Instant::now() + Duration::from_secs(180);
        loop {
            let answer = self.sql(sql).await;
            if answer == wanted {
                return;
            }
            assert!(Instant::now() < end, "{}: waited for {wanted}, still {answer}: {sql}", self.id);
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    pub fn node(&self) -> Node {
        Node { replica: Some("r1".into()), ..node(&self.id, "ch1", "1", None) }
    }

    pub async fn report(&self) -> Report {
        report(vec![self.node()], "default").await
    }

    /// What `check` found here. Fails when it could not look everywhere.
    pub async fn findings(&self, check: &str) -> Vec<Finding> {
        let report = self.report().await;
        let gap = report.unchecked.iter().find(|gap| gap.checks.iter().any(|id| id == check));
        assert!(gap.is_none(), "{check} on {}: {gap:?}", self.version);
        of(&report, check)
    }
}

pub fn of(report: &Report, check: &str) -> Vec<Finding> {
    report.problems.iter().filter(|p| p.check == check).flat_map(|p| p.findings.clone()).collect()
}

pub fn cx(nodes: Vec<Node>, user: &str) -> CheckCx {
    let exec = Arc::new(DockerExec);
    CheckCx {
        topology: Topology { cluster: ClusterName::new("test"), nodes },
        clickhouse_cluster: "test".into(),
        sql: Arc::new(ExecSql::new(exec.clone(), Credentials::new(user, None).unwrap())),
        exec,
        // No check here asks Keeper.
        keeper: Arc::new(SimCluster::shape(1, 1).build()),
    }
}

/// Make all checks of this module, and print what comes out: the wording is worth a look, too.
pub async fn report(nodes: Vec<Node>, user: &str) -> Report {
    let cx = cx(nodes, user);
    let patient =
        Limits { call: Duration::from_secs(60), check: Duration::from_secs(120), whole: Duration::from_secs(150) };
    let report = run(&cx, &crate::node::checks(None), &patient, &[]).await;
    for problem in &report.problems {
        for f in &problem.findings {
            println!("{:?} {} [{}] {}", f.severity, f.check, f.subject, f.message);
            f.evidence.iter().for_each(|line| println!("    {line}"));
            println!("    -> {}", f.fix.as_deref().unwrap_or_default());
        }
    }
    report.unchecked.iter().for_each(|gap| println!("NOT CHECKED {gap:?}"));
    report
}
