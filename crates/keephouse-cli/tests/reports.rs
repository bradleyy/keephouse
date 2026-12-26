//! What the commands that only look print, and how they end.

#![allow(clippy::unwrap_used)]

mod common;
#[path = "common/harness.rs"]
mod harness;

use std::io;

use common::{FakeBackend, comparison, gap, node, planned, plans};
use harness::{Kh, SCREEN, Stream, keyboard};
use keephouse_cli::backend::backup;
use keephouse_cli::backend::doctor::{
    Checked, ClusterStatus, Counts, Difference, DiskStatus, Health, KeeperHealth, KeeperStatus, NodeStatus, Outcome,
    Probe, Problem, Report, ServerStatus, ShardStatus, Silenced, TableStatus, Unchecked,
};
use keephouse_cli::backend::migrate::{self, Cost, Remedy, Rewrites, State, Undo};
use keephouse_cli::backend::{Details, local};
use keephouse_cli::terminal::Look;
use keephouse_core::check::{Finding, Severity};
use keephouse_core::cloud::Traffic;
use keephouse_core::keeper::MemberRole;
use keephouse_core::plan::Danger;
use keephouse_core::{ClusterName, ExitCode, NodeState, Phase, Refusal, Role};
use serde_json::json;

const LOST: &str = "timed out after 5s waiting for an answer to SELECT 1 through the command channel";
const NOW: &str = "2026-12-23T20:00:00Z";

async fn on_a_screen(backend: &FakeBackend, line: &str) -> harness::Ran {
    let ran = Kh { look: SCREEN, ..Kh::new(backend) }.run(line).await;
    assert!(ran.out.lines().all(|l| l.chars().count() <= 80), "{}", ran.out);
    ran
}

// Status

fn server(lag: u64, queue: u64, readonly: u64) -> Option<Probe<ServerStatus>> {
    let tables = TableStatus {
        replicated: 12,
        readonly,
        lag_secs: Probe::Seen(lag),
        queue_size: queue,
        waiting_secs: Probe::Seen(lag),
        log_unread: Probe::Seen(0),
        missing: Probe::Seen(0),
        apart: Probe::Seen(0),
        same_replica_as: vec![],
    };
    let version = "26.8.74.6".into();
    let disks = Probe::Seen(vec![]);
    Some(Probe::Seen(ServerStatus { version, uptime_secs: 86400, disks, tables: Probe::Seen(tables) }))
}

fn keeper(role: MemberRole) -> Option<Probe<KeeperStatus>> {
    Some(Probe::Seen(KeeperStatus { role, version: "26.8.74.6".into(), votes: Probe::Seen(true) }))
}

fn cluster() -> ClusterStatus {
    let mut stopped = node("ch-2-2", "2");
    stopped.state = NodeState::Stopped;
    let mut keeper_3 = node("keeper-3", "-");
    (keeper_3.shard, keeper_3.replica, keeper_3.roles) = (None, None, [Role::Keeper].into());
    let on = |node, server: Option<_>, keeper, traffic| {
        let traffic = server.is_some().then_some(Probe::Seen(traffic));
        NodeStatus { node, server, keeper, traffic, differences: Probe::Seen(vec![]) }
    };
    let gone = Some(Probe::Unknown("the machine is stopped".into()));
    let health = |shard: &str, health, line: &str| ShardStatus { shard: shard.into(), health, line: line.into() };
    ClusterStatus {
        cluster: ClusterName::new("prod"),
        checked_at: NOW.parse().unwrap(),
        nodes: vec![
            on(node("ch-1-1", "1"), server(0, 0, 0), keeper(MemberRole::Leader), Traffic::Serving),
            on(node("ch-1-2", "1"), server(75, 1204, 0), keeper(MemberRole::Follower), Traffic::Serving),
            on(node("ch-2-1", "2"), server(0, 0, 3), None, Traffic::Serving),
            on(stopped, gone, None, Traffic::Registered("health checks have failed".into())),
            on(keeper_3, None, Some(Probe::Unknown(LOST.into())), Traffic::Out),
        ],
        shards: vec![
            health("1", Health::Degraded, "2 replicas, 1 of them behind"),
            health("2", Health::Failing, "no replica takes writes"),
        ],
        keeper: KeeperHealth { health: Health::Degraded, line: "leader ch-1-1, 2 of 3 members answer".into() },
        notes: vec!["The clock of this computer is 40 s ahead of the nodes.".into()],
    }
}

fn status_of(status: ClusterStatus) -> FakeBackend {
    FakeBackend { status: Some(status), ..FakeBackend::default() }
}

#[tokio::test]
async fn status_on_a_screen_and_in_a_pipe() {
    let backend = status_of(cluster());
    let screen = on_a_screen(&backend, "status").await;
    assert_eq!(screen.code, ExitCode::Failure, "two nodes did not answer");
    insta::assert_snapshot!("status_80_columns", screen.out);
    insta::assert_snapshot!("status_piped", Kh::new(&backend).run("status").await.out);
}

/// What the output says after a change.
type Changed<'a, T> = (&'a str, &'a dyn Fn(&mut T));

/// The first two nodes, after a change.
async fn status_after(change: &dyn Fn(&mut Vec<NodeStatus>)) -> harness::Ran {
    let mut status = cluster();
    status.nodes.truncate(2);
    change(&mut status.nodes);
    Kh::new(&status_of(status)).run("status").await
}

fn tables(node: &mut NodeStatus) -> &mut TableStatus {
    let Some(Probe::Seen(ServerStatus { tables: Probe::Seen(tables), .. })) = &mut node.server else { panic!() };
    tables
}

#[tokio::test]
async fn status_says_the_worst_that_is_known_of_a_replica() {
    let unknown = || Probe::Unknown("no answer".to_owned());
    let changes: [Changed<TableStatus>; 14] = [
        ("in sync", &|_| {}),
        ("in sync, 3 queued", &|t| t.queue_size = 3),
        // Only this shows it: such a replica has no delay and nothing queued.
        ("not pulling its log: 40 unread", &|t| t.log_unread = Probe::Seen(40)),
        ("not pulling its log: 1 unread, 9 queued", &|t| (t.log_unread, t.queue_size) = (Probe::Seen(1), 9)),
        ("9 s behind, 2 queued", &|t| (t.lag_secs, t.queue_size) = (Probe::Seen(9), 2)),
        ("work waits for 90 s, 1 queued", &|t| (t.waiting_secs, t.queue_size) = (Probe::Seen(90), 1)),
        ("lacks 1 of 13 tables", &|t| t.missing = Probe::Seen(1)),
        ("2 of 12 tables do not replicate", &|t| t.apart = Probe::Seen(2)),
        ("read-only: 3 of 12 tables", &|t| t.readonly = 3),
        ("same replica as ch-9", &|t| t.same_replica_as = vec!["ch-9".into()]),
        ("lag unknown", &|t| t.lag_secs = unknown()),
        ("lag unknown", &|t| t.log_unread = unknown()),
        ("keeps up, may lack tables", &|t| t.missing = unknown()),
        ("no replicated tables", &|t| t.replicated = 0),
    ];
    for (words, change) in changes {
        let ran = status_after(&|nodes| change(tables(&mut nodes[0]))).await;
        let row = ran.out.lines().find(|l| l.contains("ch-1-1 ")).unwrap();
        let cell = row.split("26.8.74.6").nth(1).unwrap().trim_start();
        assert!(cell.starts_with(words) && !cell[words.len()..].starts_with(','), "{words}: {row}");
        assert_eq!(ran.code == ExitCode::Failure, ran.out.contains("  - ch-1-1, "), "{words}: {}", ran.out);
        assert_eq!(ran.code == ExitCode::Failure, words.contains("unknown") || words.contains("may lack"), "{words}");
    }
}

#[tokio::test]
async fn status_does_not_make_a_member_or_a_machine_look_better_than_it_is() {
    let role = |node: usize, role| move |nodes: &mut Vec<NodeStatus>| nodes[node].keeper = keeper(role);
    let two = status_after(&role(1, MemberRole::Leader)).await.out;
    assert_eq!(two.matches("leader, not the only one").count(), 2, "{two}");
    // What some versions say when the rest of the ensemble is gone.
    assert!(status_after(&role(0, MemberRole::Alone)).await.out.contains("stuck: nobody follows"));
    assert!(status_after(&role(0, MemberRole::Waiting)).await.out.contains("waits: serves nobody"));
    let one = |nodes: &mut Vec<NodeStatus>| {
        nodes.truncate(1);
        nodes[0].keeper = keeper(MemberRole::Alone);
    };
    assert!(status_after(&one).await.out.contains("the only member"));
    let removed = |nodes: &mut Vec<NodeStatus>| {
        let Some(Probe::Seen(member)) = &mut nodes[1].keeper else { panic!() };
        member.votes = Probe::Seen(false);
    };
    assert!(status_after(&removed).await.out.contains("follower, without a vote"));

    let ran = status_after(&|nodes| {
        nodes[0].node.phase = Phase::Joining;
        nodes[1].node.phase = Phase::Retiring;
    })
    .await;
    let out = ran.out;
    assert!(out.contains("running, joining") && out.contains("running, retiring"), "{out}");
}

#[tokio::test]
async fn status_says_who_gets_clients_and_where_the_tags_are_wrong() {
    for (traffic, words) in [
        (Traffic::Serving, "yes"),
        (Traffic::Registered("it is unhealthy".into()), "not all"),
        (Traffic::Draining, "leaving"),
        (Traffic::Out, "no "),
        (Traffic::NoLoadBalancer, "- "),
    ] {
        let ran = status_after(&|nodes| nodes[0].traffic = Some(Probe::Seen(traffic.clone()))).await;
        let row = ran.out.lines().find(|l| l.contains("ch-1-1 ")).unwrap();
        let cell = row.split("in sync").nth(1).unwrap().trim_start();
        assert!(cell.starts_with(words), "{traffic:?}: {row}");
        let why = "ch-1-1: clients do not reach it through every load balancer: it is unhealthy";
        assert_eq!(ran.out.contains(why), matches!(traffic, Traffic::Registered(_)), "{}", ran.out);
        assert_eq!(ran.code, ExitCode::Ok, "everybody answered: {}", ran.out);
    }
    let wrong = Difference { what: "shard".into(), tags: Some("1".into()), live: None };
    let ran = status_after(&|nodes| nodes[0].differences = Probe::Seen(vec![wrong.clone()])).await;
    assert!(ran.out.contains("ch-1-1: its tags say shard 1, and what runs there says none"), "{}", ran.out);
}

#[tokio::test]
async fn status_names_the_disks_that_do_not_work() {
    for (is_broken, is_read_only, fault) in [
        (false, false, None),
        (true, false, Some("broken")),
        (false, true, Some("read-only")),
        (true, true, Some("broken")),
    ] {
        let disk = DiskStatus {
            name: "default".into(),
            path: "/var/lib/clickhouse/".into(),
            total_bytes: Some(10),
            free_bytes: Some(5),
            is_broken,
            is_read_only,
        };
        let has_disk = |nodes: &mut Vec<NodeStatus>| {
            let Some(Probe::Seen(server)) = &mut nodes[1].server else { panic!() };
            server.disks = Probe::Seen(vec![disk.clone()]);
        };
        let out = status_after(&has_disk).await.out;
        let said = out.lines().find(|line| line.contains("the disk default"));
        let wanted = fault.map(|fault| format!("  - ch-1-2: the disk default at /var/lib/clickhouse/ is {fault}"));
        assert_eq!(said, wanted.as_deref(), "{out}");
    }
}

#[tokio::test]
async fn status_as_json() {
    let mut status = cluster();
    status.nodes.drain(1..4);
    let ran = Kh::new(&status_of(status)).run("status --json").await;
    assert_eq!(ran.out.lines().count(), 1, "one object");
    let status: serde_json::Value = serde_json::from_str(&ran.out).unwrap();
    // Another crate of the workspace can make serde_json keep the order in which keys were added.
    insta::with_settings!({ sort_maps => true }, { insta::assert_json_snapshot!(status) });
}

#[tokio::test]
async fn status_succeeds_only_when_all_was_answered() {
    let unknown = || "no answer".to_owned();
    assert_eq!(status_after(&|_| {}).await.code, ExitCode::Ok);
    let silences: [Changed<NodeStatus>; 7] = [
        ("ClickHouse", &|node| node.server = Some(Probe::Unknown(unknown()))),
        ("tables", &|node| {
            let Some(Probe::Seen(server)) = &mut node.server else { panic!() };
            server.tables = Probe::Unknown(unknown());
        }),
        ("disks", &|node| {
            let Some(Probe::Seen(server)) = &mut node.server else { panic!() };
            server.disks = Probe::Unknown(unknown());
        }),
        ("clients", &|node| node.traffic = Some(Probe::Unknown(unknown()))),
        ("Keeper", &|node| node.keeper = Some(Probe::Unknown(unknown()))),
        ("Keeper vote", &|node| {
            let Some(Probe::Seen(member)) = &mut node.keeper else { panic!() };
            member.votes = Probe::Unknown(unknown());
        }),
        ("tags", &|node| node.differences = Probe::Unknown(unknown())),
    ];
    for (what, silence) in silences {
        let ran = status_after(&|nodes| silence(&mut nodes[1])).await;
        assert_eq!(ran.code, ExitCode::Failure, "{what}");
        assert!(ran.out.contains(&format!("ch-1-2, {what}: no answer")), "{what}: {}", ran.out);
    }
    let ran = status_after(&|nodes| {
        (nodes[1].server, nodes[1].keeper) = (Some(Probe::Unknown(unknown())), Some(Probe::Unknown(unknown())));
    })
    .await;
    assert!(ran.out.contains("ch-1-2, ClickHouse and Keeper: no answer"), "one reason is told once");

    // Every member can answer without one of them being the leader.
    let mut status = cluster();
    status.nodes.truncate(2);
    status.keeper = KeeperHealth { health: Health::Unknown, line: "2 of 2 members answer, no leader seen".into() };
    let ran = Kh::new(&status_of(status)).run("status").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.out.contains("no leader seen") && !ran.out.contains("Could not check"), "{}", ran.out);

    let ran = status_after(&Vec::clear).await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.out.contains("No nodes found"));
}

#[tokio::test]
async fn a_result_that_cannot_be_written_is_a_failure_unless_the_reader_left() {
    let mut status = cluster();
    status.nodes.truncate(1);
    let backend = status_of(status);
    for (error, code) in [(io::ErrorKind::BrokenPipe, ExitCode::Ok), (io::ErrorKind::StorageFull, ExitCode::Failure)] {
        for flags in ["", "--json"] {
            let out = Stream::breaking_after(0, error);
            let ran = Kh { out, ..Kh::new(&backend) }.run(&format!("status {flags}")).await;
            assert_eq!(ran.code, code, "{error} {flags}");
            assert_eq!(ran.err.contains("cannot write"), code == ExitCode::Failure, "{}", ran.err);
        }
    }
}

#[tokio::test]
async fn the_local_cluster_shows_its_ports() {
    let local = |name: &str, health, port: Option<u16>| {
        let mut node = node(name, "1");
        if port.is_none() {
            (node.shard, node.roles) = (None, [Role::Keeper].into());
        }
        local::LocalNode { node, health, http_port: port, native_port: port.map(|port| port + 1) }
    };
    let (well, ill) = (local::Health::Healthy, local::Health::Unhealthy("its tables are read-only".into()));
    let nodes = vec![local("ch-1-1", well.clone(), Some(55012)), local("ch-1-2", ill, Some(55014))];
    let nodes = [nodes, vec![local("keeper-1", local::Health::Unknown(LOST.into()), None)]].concat();
    let backend = FakeBackend { local: Some(nodes), ..FakeBackend::default() };
    let ran = on_a_screen(&backend, "local status").await;
    assert_eq!(ran.code, ExitCode::Failure);
    insta::assert_snapshot!(ran.out);
    let json = Kh::new(&backend).run("local status --json").await.out;
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let of = |n: usize| (json["nodes"][n]["health"].clone(), json["nodes"][n]["http_port"].clone());
    assert_eq!((of(0), of(1).0), ((json!("healthy"), json!(55012)), json!("unhealthy")));
    assert_eq!((of(2), &json["nodes"][2]["reason"]), ((json!("unknown"), json!(null)), &json!(LOST)));

    for (nodes, code) in [(vec![local("ch-1-1", well, Some(1))], ExitCode::Ok), (vec![], ExitCode::Failure)] {
        let backend = FakeBackend { local: Some(nodes), ..FakeBackend::default() };
        assert_eq!(Kh::new(&backend).run("local status").await.code, code);
    }
}

// Doctor

fn finding(check: &str, severity: Severity, subject: &str, message: &str, seen: &[&str], fix: &str) -> Finding {
    Finding {
        check: check.into(),
        severity,
        subject: subject.into(),
        message: message.into(),
        evidence: seen.iter().map(ToString::to_string).collect(),
        fix: (!fix.is_empty()).then(|| fix.into()),
    }
}

fn problem(findings: Vec<Finding>) -> Problem {
    Problem { check: findings[0].check.clone(), severity: findings[0].severity, findings }
}

fn report() -> Report {
    let readonly = (1..=7).map(|n| {
        let subject = format!("ch-2-1 app.t{n}");
        let fix = "Run SYSTEM RESTORE REPLICA on the table";
        finding("replication/readonly-replica", Severity::Critical, &subject, "the table is read-only", &[], fix)
    });
    let disk = finding(
        "node/disk-space",
        Severity::Warning,
        "ch-1-2",
        "the data disk is 86% full, and a merge of the largest partition needs more than what is left",
        &["used 860 GiB of 1000 GiB", "largest partition 190 GiB"],
        "Grow the disk, or drop old partitions",
    );
    let version =
        finding("node/version", Severity::Info, "cluster", "26.8 is no longer the newest LTS version", &[], "");
    let backups = finding(
        "node/backups",
        Severity::Warning,
        "shard 1",
        "ClickHouse has no record of a backup",
        &["system.backup_log has no good one in the last 90 days"],
        "Set up BACKUP DATABASE ... TO S3 on a schedule",
    );
    let checked = |id: &str, outcome| Checked { id: id.into(), outcome };
    Report {
        cluster: ClusterName::new("prod"),
        checked_at: NOW.parse().unwrap(),
        counts: Counts { critical: 1, warning: 1, info: 1, passed: 1, unchecked: 1 },
        problems: vec![problem(readonly.collect()), problem(vec![disk]), problem(vec![version])],
        silenced: vec![Silenced { finding: backups, reason: "we take snapshots of the disks every night".into() }],
        unchecked: vec![Unchecked {
            places: vec!["keeper-3".into()],
            reason: LOST.into(),
            more_reasons: vec!["the connection was closed".into()],
            checks: vec!["keeper/quorum".into(), "keeper/version".into()],
        }],
        checks: vec![
            checked("keeper/quorum", Outcome::Unknown),
            checked("keeper/version", Outcome::Unknown),
            checked("node/backups", Outcome::Passed),
            checked("node/disk-space", Outcome::Found),
            checked("node/version", Outcome::Found),
            checked("replication/readonly-replica", Outcome::Found),
        ],
        notes: vec![
            "`silence` in kh.toml accepts findings of node/version about ch-1-3, and there are none; you can remove that \
             entry"
                .into(),
        ],
    }
}

fn report_of(report: Report) -> FakeBackend {
    FakeBackend { report: Some(report), ..FakeBackend::default() }
}

#[tokio::test]
async fn doctor_on_a_screen_and_as_json() {
    let backend = report_of(report());
    let ran = on_a_screen(&backend, "doctor").await;
    assert_eq!(ran.code, ExitCode::Findings);
    insta::assert_snapshot!("doctor_80_columns", ran.out);
    let json = Kh::new(&backend).run("doctor --json").await;
    assert_eq!(json.code, ExitCode::Findings);
    let shown: Report = serde_json::from_str(&json.out).unwrap();
    assert_eq!(shown, report(), "scripts get all of it");
}

#[tokio::test]
async fn doubt_is_not_health() {
    use ExitCode::{Failure, Findings, Ok};
    let only = |severity: Severity| {
        let problems = report().problems.into_iter().filter(|p| p.severity == severity).collect();
        Report { problems, unchecked: vec![], ..report() }
    };
    let (warning, info) = (only(Severity::Warning), only(Severity::Info));
    let clean = Report { problems: vec![], ..warning.clone() };
    let doubtful = |known: &Report| Report { unchecked: report().unchecked, ..known.clone() };
    let nothing_ran = Report { checks: vec![], ..clean.clone() };
    let seen =
        [report(), warning.clone(), doubtful(&warning), info, clean.clone(), doubtful(&clean), nothing_ran.clone()];
    for (line, expected) in [
        ("doctor", [Findings, Ok, Failure, Ok, Ok, Failure, Failure]),
        ("doctor --fail-on warning", [Findings, Findings, Findings, Ok, Ok, Failure, Failure]),
        ("doctor --fail-on info", [Findings, Findings, Findings, Findings, Ok, Failure, Failure]),
    ] {
        for (report, code) in seen.iter().cloned().zip(expected) {
            let ran = Kh::new(&report_of(report)).run(line).await;
            assert_eq!(ran.code, code, "{line}: {}", ran.out);
        }
    }
    let ran = Kh::new(&report_of(nothing_ran)).run("doctor").await;
    assert!(ran.out.contains("No check ran, so this says nothing about the cluster"), "{}", ran.out);
}

#[tokio::test]
async fn the_checks_are_listed_without_a_cluster() {
    let backend = FakeBackend::default();
    let ran = Kh::new(&backend).run("doctor --list").await;
    assert!(ran.code == ExitCode::Ok && ran.out.starts_with("CHECK "), "{}", ran.out);
    let json = Kh::new(&backend).run("doctor --list --json").await.out;
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let is_listed = |id| json["checks"].as_array().unwrap().iter().any(|c| c["id"] == id && c["about"].is_string());
    assert!(is_listed("keeper/quorum") && is_listed("replication/lag"), "{json}");
    assert!(backend.asked.lock().unwrap().is_empty());
}

// Backups

/// Here a backup is what lies in the bucket, because the type has no other way in.
fn saved(name: &str, base: Option<&str>, notes: &[&str]) -> backup::Backup {
    let shard = |shard: &str, bytes: u64| {
        json!({
            "shard": shard, "attempt": 0, "uuid": "u-1", "base_uuid": base.map(|_| "u-0"),
            "total_bytes": bytes * 2, "stored_bytes": bytes,
        })
    };
    serde_json::from_value(json!({
        "format": 1, "name": name, "cluster": "prod", "kind": if base.is_some() { "incremental" } else { "full" }, "base": base,
        "finished": "2026-12-23T02:00:00.5Z", "version": "26.8.74.6", "notes": notes,
        "shards": [shard("1", 1_610_612_736), shard("2", 1024)],
    }))
    .unwrap()
}

#[tokio::test]
async fn backups_are_listed_and_what_cannot_be_read_is_a_failure() {
    let full = saved("20261223T020000Z-full", None, &["rows that only s1r2 has are not in the backup: app.log"]);
    let later = saved("20261224T020000Z-incremental", Some("20261223T020000Z-full"), &[]);
    let catalogue = backup::Catalogue { backups: vec![full.clone(), later], unreadable: vec![] };
    let backend = FakeBackend { catalogue: Some(catalogue.clone()), ..FakeBackend::default() };
    let ran = on_a_screen(&backend, "backup list --location s3://b/x").await;
    assert_eq!(ran.code, ExitCode::Ok);
    insta::assert_snapshot!(ran.out);

    let unreadable = vec![("20261225T020000Z-full".into(), "it is of format 9".into())];
    let catalogue = Some(backup::Catalogue { unreadable, ..catalogue });
    let backend = FakeBackend { catalogue, ..FakeBackend::default() };
    let ran = on_a_screen(&backend, "backup list --location s3://b/x").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.out.contains("Could not read:\n  - 20261225T020000Z-full: it is of format 9\n"), "{}", ran.out);
    let json = Kh::new(&backend).run("backup list --location s3://b/x --json").await.out;
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    // Without what only keephouse needs, to find the files in the bucket.
    let shard = |shard: &str, bytes: u64| json!({ "shard": shard, "total_bytes": bytes * 2, "stored_bytes": bytes });
    let shown = json!({
        "name": full.name, "cluster": "prod", "kind": "full", "base": null, "finished": "2026-12-23T02:00:00.5Z",
        "version": "26.8.74.6", "shards": [shard("1", 1_610_612_736), shard("2", 1024)], "notes": full.notes,
    });
    assert_eq!(json["backups"][0], shown);
    assert_eq!(json["unreadable"], json!([{ "name": "20261225T020000Z-full", "reason": "it is of format 9" }]));

    let backend = FakeBackend { catalogue: Some(backup::Catalogue::default()), ..FakeBackend::default() };
    let ran = Kh::new(&backend).run("backup list --location s3://b/x").await;
    assert_eq!((ran.code, ran.out.as_str()), (ExitCode::Ok, "No complete backups there.\n"));
}

#[tokio::test]
async fn a_check_of_a_backup_says_what_is_broken() {
    let mut all = String::new();
    for (problems, code) in [(vec![], ExitCode::Ok), (vec!["shard 2: data/x.bin is missing"], ExitCode::Findings)] {
        let problems: Vec<String> = problems.into_iter().map(Into::into).collect();
        let report = backup::Report { backup: saved("20261223T020000Z-full", None, &["rows of app.lone"]), problems };
        let backend = FakeBackend { verified: Some(report.clone()), ..FakeBackend::default() };
        let line = "backup verify 20261223T020000Z-full --location s3://b/x";
        let ran = on_a_screen(&backend, line).await;
        assert_eq!(ran.code, code, "{}", ran.out);
        all += &format!("{}\n", ran.out);
        let json = Kh::new(&backend).run(&format!("{line} --json")).await;
        assert_eq!(json.code, code);
        let json: serde_json::Value = serde_json::from_str(&json.out).unwrap();
        assert_eq!(json["problems"], json!(report.problems));
        assert_eq!((&json["backup"]["name"], &json["backup"]["format"]), (&json!(report.backup.name), &json!(null)));
    }
    insta::assert_snapshot!(all);
}

// Migrations

/// Every kind of thing that a plan can say, in the words of the engine: docs/migrations.md shows some of it.
fn plan() -> migrate::Plan {
    let with = |id: &str, undo, change: &dyn Fn(&mut migrate::PlannedStep)| {
        let mut migration = planned(id, undo);
        change(&mut migration.steps[0]);
        migration
    };
    let copy = with("0003_retype", Undo::ByHand, &|step| {
        step.title = "alter table page_views: modify column path".into();
        step.rewrites = Rewrites::Columns;
        let (rows, bytes) = (Some(2_000_000), Some(1_610_612_736));
        step.cost = Some(Cost { rows, bytes, needs_free: bytes, free: Some(1 << 40) });
        step.notes = vec!["Reads and writes go on meanwhile. Later changes of this table wait until it is done".into()];
    });
    let mut drop = with("0004_drop", Undo::Never, &|step| {
        step.title = "alter table events: drop column old".into();
        (step.destroys, step.unsettled) = (true, true);
    });
    drop.resumes = true;
    let mut plan = plans(vec![planned("0002_add_sku", Undo::Down), copy, drop]);
    plan.warnings = vec!["ch-1-2:9000 answers slowly".into()];
    plan
}

fn planning(plan: migrate::Plan) -> FakeBackend {
    FakeBackend { plan: Some(plan), ..FakeBackend::default() }
}

#[tokio::test]
async fn a_plan_of_migrations_says_what_it_costs_and_how_to_go_back() {
    let backend = planning(plan());
    let ran = on_a_screen(&backend, "migrate plan").await;
    assert_eq!(ran.code, ExitCode::Ok);
    insta::assert_snapshot!(ran.out);
    // The same object that the commands for Django, rustango and Cot print.
    for line in ["migrate plan --json", "migrate apply --plan --json"] {
        let ran = Kh::new(&backend).run(line).await;
        let shown: migrate::Plan = serde_json::from_str(&ran.out).unwrap();
        assert_eq!((ran.code, shown), (ExitCode::Ok, plan()));
    }
    assert_eq!(Kh::new(&planning(plans(vec![]))).run("migrate plan").await.out.lines().last(), Some("Nothing to do."));
}

#[tokio::test]
async fn what_a_statement_takes_is_never_made_up() {
    let shown = async |rewrites, cost| {
        let mut plan = plans(vec![planned("0002_x", Undo::Down)]);
        (plan.migrations[0].steps[0].rewrites, plan.migrations[0].steps[0].cost) = (rewrites, cost);
        Kh::new(&planning(plan)).run("migrate plan").await.out
    };
    let little_known = Cost { needs_free: Some(1024), ..Cost::default() };
    for (rewrites, cost, words) in [
        (Rewrites::Table, None, "Writes the whole table again. How much that is depends on a step before it."),
        (Rewrites::Table, Some(Cost::default()), "again. How much that is could not be measured."),
        (Rewrites::Little, Some(little_known), "again: needs 1.0 KiB free and nobody can say how much is."),
        (Rewrites::Unknown, Some(Cost::default()), "Nobody can say how much of the table it writes again."),
    ] {
        let out = shown(rewrites, cost).await;
        assert!(out.contains(words), "{out}");
    }
    assert!(!shown(Rewrites::Nothing, None).await.contains("again"));
}

#[tokio::test]
async fn a_plan_that_will_not_run_has_the_code_for_it() {
    let refusal = Refusal::new("file-changed", "0001_init.sql was changed after it was applied").with_fix("Undo that");
    let backend = planning(migrate::Plan { refusals: vec![refusal], ..plans(vec![]) });
    let ran = Kh::new(&backend).run("migrate plan").await;
    assert_eq!(ran.code, ExitCode::Refused);
    assert!(ran.err.contains("[file-changed]") && !ran.out.contains("Nothing to do"), "{}{}", ran.out, ran.err);
    let ran = Kh::new(&backend).run("migrate plan --json").await;
    assert_eq!((ran.code, ran.out.lines().count(), ran.err.as_str()), (ExitCode::Refused, 1, ""), "one object");
}

/// Nobody can agree to a migration on its title alone.
#[tokio::test]
async fn before_the_question_the_operator_sees_what_a_migration_does() {
    let run = |id, danger| (id, danger);
    let steps = [run("0002_add_sku", Danger::Reversible), run("0003_retype", Danger::Reversible)];
    let mut backend = FakeBackend {
        details: Some(Details::Migrations(plan())),
        resumed: true,
        will_not: vec!["Take a backup first".into()],
        ..FakeBackend::default()
    };
    for (id, danger) in steps.into_iter().chain([run("0004_drop", Danger::Destructive)]) {
        backend = backend.step(id, &format!("apply {id}"), danger, common::Does::Works);
    }
    let ran = Kh::new(&backend).run("migrate apply --yes --confirm prod").await;
    assert_eq!(ran.code, ExitCode::Refused, "the name to confirm is the one of the database");
    let ran = Kh::new(&backend).run("migrate apply --json --yes").await;
    let first: serde_json::Value = serde_json::from_str(ran.out.lines().next().unwrap()).unwrap();
    assert_eq!(first["details"]["migrations"], serde_json::to_value(plan()).unwrap());
    assert_eq!((&first["resumed"], &first["confirm"]), (&json!(true), &json!("shop")));

    let ran = Kh::new(&backend).typing("shop\n").run("migrate apply --leave-behind ch-1-3:9000").await;
    assert_eq!(ran.code, ExitCode::Ok, "{}", ran.err);
    insta::assert_snapshot!(ran.out);
}

fn gaps() -> migrate::Comparison {
    let create =
        "CREATE TABLE shop.events (`id` UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192";
    let repair = Remedy::Repair { statements: vec![create.into()], destroys: false };
    let wipe = Remedy::Repair { statements: vec!["DROP TABLE `shop`.`old` SYNC".into()], destroys: true };
    let advice = "keephouse never runs a step that changes rows a second time. If this host needs the rows, copy them";
    let person = Remedy::Person { advice: advice.into() };
    let left = "shop.old is still on ch-1-2:9000, and a migration dropped it: \
                the host was away and missed this: 0004_drop, step 1";
    let empty = "shop.facts does not replicate. It is empty on ch-2-1:9000 and has 1200 rows on ch-1-1:9000: \
                 the host joined after the migrations had run";
    let mut comparison = comparison(vec![
        gap(
            "ch-1-2:9000",
            "shop.events is missing on ch-1-2:9000: the host joined after the migrations had run",
            repair,
        ),
        gap("ch-1-2:9000", left, wipe),
        gap("ch-2-1:9000", empty, person),
    ]);
    let (host, reason) = ("ch-2-2:9000".into(), "connection refused".into());
    comparison.outstanding = vec![migrate::Outstanding { host, reason, since: None, busy: false }];
    comparison
}

#[tokio::test]
async fn a_repair_shows_what_differs_and_what_it_runs() {
    let backend = FakeBackend { comparison: Some(gaps()), ..FakeBackend::default() };
    let ran = on_a_screen(&backend, "migrate repair --plan").await;
    assert_eq!(ran.code, ExitCode::Ok);
    insta::assert_snapshot!(ran.out);
    let ran = Kh::new(&backend).run("migrate repair --plan --json").await;
    assert_eq!(serde_json::from_str::<migrate::Comparison>(&ran.out).unwrap(), gaps());

    let (details, now) =
        (Some(Details::Hosts(gaps())), migrate::Comparison { gaps: gaps().gaps[2..].to_vec(), ..gaps() });
    let backend = FakeBackend { details, comparison: Some(now), ..FakeBackend::default() }.step(
        "catch-up:ch-1-2:9000",
        "bring ch-1-2:9000 up to date",
        Danger::Destructive,
        common::Does::Works,
    );
    let ran = Kh::new(&backend).run("migrate repair --yes --confirm shop").await;
    assert!(ran.out.contains("Runs: DROP TABLE `shop`.`old` SYNC\n    This deletes data for good."), "{}", ran.out);
    insta::assert_snapshot!(ran.out.split_once("Running 1 step.").unwrap().1, @r"

    [1/1] bring ch-1-2:9000 up to date
          working on it
          Done.
    All steps are done.

    ch-2-1:9000
      - shop.facts does not replicate. It is empty on ch-2-1:9000 and has 1200 rows on ch-1-1:9000: the host joined after the migrations had run
        Left to you: keephouse never runs a step that changes rows a second time. If this host needs the rows, copy them

    Not known to be up to date:
      - ch-2-2:9000: connection refused
    ");

    let backend = FakeBackend { comparison: Some(comparison(vec![])), ..FakeBackend::default() };
    let ran = Kh::new(&backend).run("migrate repair --plan").await;
    assert!(ran.out.contains("Every host has what the migrations gave it."), "{}", ran.out);
}

/// What counts is how the hosts are afterwards. One can go away, or come back, while a repair runs.
#[tokio::test]
async fn a_repair_that_leaves_a_host_behind_is_no_success() {
    let all = gaps();
    let level = comparison(vec![]);
    let repairs = comparison(all.gaps[..2].to_vec());
    let person = comparison(all.gaps[2..].to_vec());
    let mut remark = person.clone();
    remark.gaps[0].what = migrate::What::Unmanaged;
    let away = migrate::Comparison { gaps: vec![], ..all };
    for (what, shown, now, code, words) in [
        ("all is well", &repairs, &level, ExitCode::Ok, "Every host has what the migrations gave it."),
        ("a new gap", &level, &repairs, ExitCode::Failure, "shop.old is still on ch-1-2:9000"),
        ("a gap for a person", &person, &person, ExitCode::Failure, "Left to you: keephouse never runs a step"),
        ("a table that no migration made", &remark, &remark, ExitCode::Ok, "shop.facts does not replicate."),
        ("a host that went away", &repairs, &away, ExitCode::Failure, "  - ch-2-2:9000: connection refused"),
        ("a host that came back", &away, &level, ExitCode::Ok, "Every host has what the migrations gave it."),
    ] {
        // Whether something ran or not.
        for (steps, end) in [(0, "Nothing to do."), (1, "All steps are done.")] {
            let (details, comparison) = (Some(Details::Hosts(shown.clone())), Some(now.clone()));
            let mut backend = FakeBackend { details, comparison, ..FakeBackend::default() };
            if steps == 1 {
                backend = backend.step("a", "bring it up to date", Danger::Reversible, common::Does::Works);
            }
            let ran = Kh::new(&backend).run("migrate repair --yes").await;
            assert_eq!(ran.code, code, "{what}, {steps} steps: {}", ran.out);
            let after = ran.out.split_once(end).unwrap().1;
            assert!(after.contains(words), "{what}: {after}");

            let ran = Kh::new(&backend).run("migrate repair --yes --json").await;
            assert_eq!(ran.code, code, "{what}, {steps} steps: {}", ran.out);
            let mut last: serde_json::Value = serde_json::from_str(ran.out.lines().last().unwrap()).unwrap();
            assert_eq!(last.as_object_mut().unwrap().remove("event"), Some(json!("hosts")));
            assert_eq!(last, serde_json::to_value(now).unwrap(), "{what}");
        }
    }
}

#[tokio::test]
async fn a_repair_that_nobody_could_look_at_afterwards_is_no_success() {
    let repair = |comparison| {
        FakeBackend { details: Some(Details::Hosts(gaps())), comparison, ..FakeBackend::default() }.step(
            "a",
            "bring it up to date",
            Danger::Reversible,
            common::Does::Works,
        )
    };
    let advice = "The repair itself is over. Run `kh migrate check` to see whether every host is up to date now.\n";
    let ran = Kh::new(&repair(None)).run("migrate repair --yes").await;
    assert_eq!((ran.code, ran.err), (ExitCode::Failure, format!("Error: the answer not found\n{advice}")));

    let backend = FakeBackend { comparing: common::Does::Refuses, ..repair(None) };
    let ran = Kh::new(&backend).run("migrate repair --yes").await;
    assert_eq!(ran.code, ExitCode::Failure, "not the code for `refused before changing anything`");

    let (sender, signals) = keyboard();
    let backend = FakeBackend { comparing: common::Does::PressesCtrlC(sender), ..repair(None) };
    let ran = Kh { signals, ..Kh::new(&backend) }.run("migrate repair --yes").await;
    let stopped = "Error: stopped on request. Nobody looked at the hosts after the repair";
    assert_eq!((ran.code, ran.err), (ExitCode::Failure, format!("{stopped}\n{advice}")));
}

/// Text from a server must not pass for ours, or for the end of the plan.
#[tokio::test]
async fn a_statement_with_several_lines_stays_under_its_host() {
    let statement = "DROP TABLE a\nch-1-1:9000\n  - all is well";
    let remedy = Remedy::Repair { statements: vec![statement.into()], destroys: false };
    let comparison = Some(comparison(vec![gap("ch-1-2:9000", "x", remedy)]));
    let ran = Kh::new(&FakeBackend { comparison, ..FakeBackend::default() }).run("migrate repair --plan").await;
    assert!(ran.out.ends_with("    Runs: DROP TABLE a\n      ch-1-1:9000\n        - all is well\n"), "{}", ran.out);
}

fn migrations() -> migrate::Status {
    let of = |id: &str, state, by_word| migrate::MigrationStatus {
        id: id.into(),
        state,
        applied_at: matches!(state, State::Applied).then(|| "2026-12-23T02:00:00.5Z".parse().unwrap()),
        by_word,
        stopped: None,
    };
    let mut stopped = of("0003_retype", State::Partly, false);
    stopped.stopped = serde_json::from_value(json!({
        "migration": "0003_retype", "direction": "up", "step": 2, "unsettled": true,
        "problem": { "rule": "mutation-failing", "message": "cannot parse 'x' as a number" },
    }))
    .unwrap();
    migrate::Status {
        format: migrate::FORMAT,
        cluster: Some("main".into()),
        database: "shop".into(),
        migrations: vec![
            of("0001_init", State::Applied, false),
            of("0002_add_sku", State::Applied, true),
            stopped,
            of("0004_drop", State::Pending, false),
            of("0005_gone", State::FileMissing, false),
        ],
        holder: Some(migrate::Holder {
            place: "process 7 on ops-1".into(),
            direction: Some(migrate::Direction::Up),
            is_alive: true,
        }),
        unchecked: vec![],
    }
}

#[tokio::test]
async fn the_state_of_migrations() {
    let backend = FakeBackend { migrations: Some(migrations()), ..FakeBackend::default() };
    let ran = on_a_screen(&backend, "migrate status").await;
    assert_eq!(ran.code, ExitCode::Ok);
    insta::assert_snapshot!(ran.out);
    let json = Kh::new(&backend).run("migrate status --json").await.out;
    assert_eq!(serde_json::from_str::<migrate::Status>(&json).unwrap(), migrations());

    let away = migrate::Unchecked { subject: "ch-1-2:9000".into(), reason: "connection refused".into() };
    let status = migrate::Status { unchecked: vec![away], ..migrations() };
    let ran = Kh::new(&FakeBackend { migrations: Some(status), ..FakeBackend::default() }).run("migrate status").await;
    assert_eq!(ran.code, ExitCode::Failure);
    assert!(ran.out.contains("Could not check:\n  - ch-1-2:9000: connection refused\n"), "{}", ran.out);
}

#[tokio::test]
async fn a_check_of_migrations_ends_like_doctor_does() {
    let warning = finding("migrate/drift", Severity::Warning, "shop.events", "it has a column more", &[], "Drop it");
    let info = Finding { severity: Severity::Info, ..warning.clone() };
    let away = migrate::Unchecked { subject: "ch-1-2:9000".into(), reason: "connection refused".into() };
    for (findings, unchecked, code, words) in [
        (vec![], vec![], ExitCode::Ok, "The hosts have what the migrations gave them."),
        (vec![info.clone()], vec![], ExitCode::Ok, "Info: good to know"),
        (vec![info], vec![away.clone()], ExitCode::Failure, "Could not check:"),
        (vec![], vec![away.clone()], ExitCode::Failure, "Could not check:"),
        (vec![warning], vec![away], ExitCode::Findings, "shop.events: it has a column more"),
    ] {
        let report = migrate::CheckReport { format: migrate::FORMAT, findings, unchecked };
        let backend = FakeBackend { check: Some(report.clone()), ..FakeBackend::default() };
        let ran = Kh::new(&backend).run("migrate check").await;
        assert_eq!(ran.code, code, "{}", ran.out);
        assert!(ran.out.contains(words), "{}", ran.out);
        assert_eq!(ran.out.contains("The hosts have what"), code == ExitCode::Ok, "{}", ran.out);
        let ran = Kh::new(&backend).run("migrate check --json").await;
        assert_eq!((ran.code, serde_json::from_str(&ran.out).unwrap()), (code, report));
    }
}

#[tokio::test]
async fn colour_never_says_more_than_words() {
    let backend = status_of(cluster());
    let coloured = Kh { look: Look { color: true, width: Some(80) }, ..Kh::new(&backend) }.run("status").await.out;
    let plain = on_a_screen(&backend, "status").await.out;
    assert!(coloured.contains("\u{1b}[31m"));
    // In colour the last cell of a line keeps the spaces that fill it.
    let coloured: Vec<_> = coloured.lines().map(|line| console::strip_ansi_codes(line).trim_end().to_owned()).collect();
    assert_eq!(coloured, plain.lines().collect::<Vec<_>>());
}
