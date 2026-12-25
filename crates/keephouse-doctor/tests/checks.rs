//! Single checks against the simulator: what they could not see must be a gap, never health and never a fault.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use common::{LOADER, Told, cluster, replicas, row};
use keephouse_core::check::{CheckCx, Finding, Severity};
use keephouse_core::exec::Output;
use keephouse_core::keeper::{Member, MemberRole};
use keephouse_core::sql::{Query, Rows, Sql as _};
use keephouse_core::{Error, ExitCode, tags};
use keephouse_doctor::report::{Limits, Report, run, select};
use keephouse_testkit::{Ask, SimCluster};
use serde_json::{Value, json};

const ACCESS_DENIED: i32 = 497;
const BASICS: &str = "SELECT version() AS version, toString(serverUUID()) AS server_uuid, ...";
const FIND_ADDRESSES: &str = "find the addresses of host names";
const HOSTS: &str = "SELECT cluster, shard_num, replica_num, ... FROM system.clusters AS c ORDER BY ...";
const LOCK: &str = "SELECT value, dateDiff(...) AS age_secs FROM system.zookeeper ...";
const READS_KEEPER: &str = "SELECT count() FROM system.zookeeper WHERE path = '/keeper'";
const PLAN: &str = "EXPLAIN PLAN ...";

async fn ask_with(cx: &CheckCx, id: &str, max_backup_age: Option<Duration>) -> Report {
    let checks = select(keephouse_doctor::checks(max_backup_age), &[id.into()]).unwrap();
    run(cx, &checks, &Limits::default(), &[]).await
}

async fn ask(cx: &CheckCx, id: &str) -> Report {
    ask_with(cx, id, None).await
}

fn findings(report: &Report) -> Vec<&Finding> {
    report.problems.iter().flat_map(|problem| &problem.findings).collect()
}

/// Severity and subject of each finding, then the places of each gap.
fn told(report: &Report) -> Vec<String> {
    let found = findings(report).into_iter().map(|f| format!("{:?} {}", f.severity, f.subject));
    let gaps = report.unchecked.iter().map(|gap| format!("gap {}", gap.places.join(", ")));
    found.chain(gaps).collect()
}

#[track_caller]
fn has_gap(report: &Report, reason: &str) {
    assert!(report.unchecked.iter().any(|gap| gap.reason.contains(reason)), "{reason}: {report:#?}");
    assert_ne!(report.exit_code(Severity::Warning), ExitCode::Ok);
}

fn refused(node: &str, code: i32) -> Error {
    Error::Sql { node: node.into(), code: Some(code), message: format!("refused with code {code}") }
}

fn printed(status: i32, stdout: impl Into<String>, stderr: &str) -> Output {
    Output { status, stdout: stdout.into(), stderr: stderr.into(), truncated: false }
}

fn table(columns: &[&str], rows: Vec<Vec<Value>>) -> Rows {
    Rows { columns: columns.iter().map(|&name| name.into()).collect(), rows }
}

/// A cluster whose servers say who they are.
fn known_cluster() -> SimCluster {
    let sim = cluster();
    sim.on_sql(BASICS, |ask, _| {
        let name = ask.machine().name();
        Ok(row(&[
            ("version", json!(ask.machine().clickhouse.version)),
            ("server_uuid", json!(name)),
            ("uptime_secs", json!(9000)),
            ("time_zone", json!("UTC")),
            ("utc_offset_secs", json!(0)),
            ("macros", json!({"shard": &name[1..2], "replica": name})),
        ]))
    });
    sim.on_sql(LOCK, |_, _| Ok(Rows::default()));
    sim
}

/// Let `remote_servers` name each machine as `name` says: its host and the address that ClickHouse has for it.
fn remote_servers(sim: &SimCluster, name: impl Fn(&str) -> (String, String) + Send + Sync + 'static) {
    sim.on_sql(HOSTS, move |ask, _| {
        let columns = [
            "cluster",
            "shard_num",
            "replica_num",
            "host_name",
            "host_address",
            "port",
            "is_local",
            "internal_replication",
            "of_database",
        ];
        let line = |(machine, shard, replica): (&str, u32, u32)| {
            let (host, address) = name(machine);
            let is_local = machine == ask.machine().name();
            [json!("sim"), json!(shard), json!(replica), json!(host), json!(address), json!(9000), json!(is_local)]
                .into_iter()
                .chain([json!(true), json!(false)])
                .collect()
        };
        Ok(table(&columns, [("s1r1", 1, 1), ("s1r2", 1, 2), ("s2r1", 2, 1), ("s2r2", 2, 2)].map(line).into()))
    });
}

fn with_keeper(sim: &SimCluster, keeper: Told) -> CheckCx {
    CheckCx { keeper: Arc::new(keeper), ..sim.check_cx() }
}

fn members(sim: &SimCluster) -> Vec<Member> {
    sim.with(|state| state.keeper.members.values().cloned().collect())
}

#[tokio::test(start_paused = true)]
async fn a_name_without_an_address_is_no_reason_to_take_a_host_out() {
    // ClickHouse and the machines both have no address for the name.
    let alias = |machine: &str| (format!("alias-{machine}"), String::new());
    let all = |sim: &SimCluster| {
        let nodes = sim.check_cx().topology.nodes;
        let lines = nodes.iter().map(|n| format!("alias-{} {}\n", n.name, n.address.as_ref().unwrap()));
        lines.collect::<String>()
    };
    type Answer = fn(String) -> Output;
    let cases: [(&str, Answer, bool); 5] = [
        ("the name service works", |all| printed(0, all, ""), true),
        ("it is away", |_| printed(0, "", ""), false),
        ("it does not know one of them", |all| printed(0, all.replace("alias-s2r2", "x"), ""), false),
        ("getent is missing", |_| printed(127, "", "getent: command not found"), false),
        ("the answer is cut short", |all| Output { truncated: true, ..printed(0, all, "") }, false),
    ];
    for (what, answer, works) in cases {
        let sim = known_cluster();
        remote_servers(&sim, alias);
        let text = all(&sim);
        sim.on_script(FIND_ADDRESSES, move |_, _| Ok(answer(text.clone())));
        let report = ask(&sim.check_cx(), "cluster/remote-servers").await;
        assert_eq!(findings(&report), Vec::<&Finding>::new(), "{what}");
        assert_eq!(report.unchecked.is_empty(), works, "{what}: {report:#?}");
    }
    // One that leads somewhere else is still told.
    let sim = known_cluster();
    remote_servers(&sim, alias);
    let text = all(&sim) + "alias-s2r2 10.99.99.99\n";
    let text = text.lines().rev().filter(|l| !l.starts_with("alias-s2r2 ") || l.ends_with("99.99")).collect::<Vec<_>>();
    let text = text.join("\n");
    sim.on_script(FIND_ADDRESSES, move |_, _| Ok(printed(0, text.clone(), "")));
    let report = ask(&sim.check_cx(), "cluster/remote-servers").await;
    assert!(findings(&report).iter().any(|f| f.subject == "alias-s2r2"), "{report:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_host_tag_that_nobody_compared_is_a_gap() {
    const EVERY: [&str; 4] = ["s1r1", "s1r2", "s2r1", "s2r2"];
    let real = |machine: &str| (format!("{machine}.real"), "10.99.0.1".to_owned());
    fn lookup(sim: &SimCluster, line: impl Fn(&str, &str) -> String) {
        let nodes = sim.check_cx().topology.nodes;
        let text: String = nodes.iter().map(|node| line(&node.name, &node.host)).collect();
        sim.on_script(FIND_ADDRESSES, move |_, _| Ok(printed(0, text.clone(), "")));
    }
    let of = |answer: fn(&SimCluster)| {
        let sim = known_cluster();
        remote_servers(&sim, real);
        // Both names have an address, and not the same one.
        lookup(&sim, |name, host| format!("{name}.real 10.99.0.1\n{host} 10.99.{}.{}\n", &name[1..2], &name[3..]));
        answer(&sim);
        async move { ask(&sim.check_cx(), "cluster/tags").await }
    };
    assert_eq!(told(&of(|_| {}).await), EVERY.map(|name| format!("Critical {name}")));

    let hidden = of(|sim| sim.on_sql(HOSTS, |ask, _| Err(refused(ask.machine().name(), ACCESS_DENIED)))).await;
    assert_eq!(told(&hidden), ["gap s1r1, s1r2, s2r1, s2r2"], "{hidden:#?}");
    has_gap(&hidden, "refused with code 497");

    let unknown = of(|sim| lookup(sim, |name, _| format!("{name}.real 10.99.0.1\n"))).await;
    assert_eq!(findings(&unknown), Vec::<&Finding>::new());
    has_gap(&unknown, "the machines find no address for it");
}

#[tokio::test(start_paused = true)]
async fn what_the_tags_were_not_compared_with_is_a_gap() {
    let real = |machine: &str| (format!("{machine}.sim"), String::new());
    let sim = known_cluster();
    remote_servers(&sim, real);
    let list = members(&sim);
    let roles = [("s1r1", MemberRole::Leader), ("s1r2", MemberRole::Follower), ("s2r1", MemberRole::Follower)];
    let all = Told::just(&roles, &["s1r1", "s1r2", "s2r1"].map(|name| (name, &list[..])));
    assert_eq!(told(&ask(&with_keeper(&sim, all), "cluster/tags").await), Vec::<String>::new());

    has_gap(
        &ask(&with_keeper(&sim, Told::just(&roles, &[])), "cluster/tags").await,
        "so the keeper-id tags were not compared",
    );

    // An operation has marked a node, and nobody can say whether it still runs.
    sim.with(|state| drop(state.machine_mut("s2r2").tags.insert(tags::OP_PHASE.into(), "retiring".into())));
    let all = || Told::just(&roles, &["s1r1", "s1r2", "s2r1"].map(|name| (name, &list[..])));
    assert_eq!(told(&ask(&with_keeper(&sim, all()), "cluster/tags").await), ["Warning s2r2"]);
    sim.on_sql(LOCK, |ask, _| Err(refused(ask.machine().name(), ACCESS_DENIED)));
    has_gap(&ask(&with_keeper(&sim, all()), "cluster/tags").await, "its lock cannot be read");
}

#[tokio::test(start_paused = true)]
async fn only_keeper_itself_proves_that_it_has_no_majority() {
    const KEEPER_EXCEPTION: i32 = 999;
    const NO_ZOOKEEPER: i32 = 225;
    let late = |name: &str| Error::Timeout { what: format!("{name}: the query"), after: Duration::from_secs(10) };
    type Answer = Box<dyn Fn(&str) -> Error + Send + Sync>;
    let cases: [(Answer, bool); 6] = [
        (Box::new(|name| refused(name, KEEPER_EXCEPTION)), true),
        (Box::new(|name| refused(name, NO_ZOOKEEPER)), true),
        (Box::new(late), true),
        (Box::new(|name| refused(name, ACCESS_DENIED)), false),
        // Too many queries.
        (Box::new(|name| refused(name, 202)), false),
        (Box::new(|_| Error::Other("a broken pipe".into())), false),
    ];
    for (answer, is_lost) in cases {
        let what = answer("x").to_string();
        let sim = known_cluster();
        sim.on_sql(READS_KEEPER, move |ask, _| Err(answer(ask.machine().name())));
        // No Keeper lets itself be asked.
        let report = ask(&with_keeper(&sim, Told::just(&[], &[])), "keeper/quorum").await;
        let lost = findings(&report).iter().any(|f| f.message.contains("no majority"));
        assert_eq!(lost, is_lost, "{what}: {report:#?}");
        if !is_lost {
            has_gap(&report, what.rsplit(": ").next().unwrap());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn no_leader_among_those_that_answer_is_a_gap() {
    let sim = known_cluster();
    let list = members(&sim);
    let lists = ["s1r1", "s1r2", "s2r1"].map(|name| (name, &list[..]));
    let roles = [("s1r1", MemberRole::Leader), ("s1r2", MemberRole::Follower), ("s2r1", MemberRole::Follower)];
    let report = ask(&with_keeper(&sim, Told::just(&roles, &lists)), "keeper/leader").await;
    assert_eq!(told(&report), Vec::<String>::new());
    let report = ask(&with_keeper(&sim, Told::just(&roles[1..], &lists)), "keeper/leader").await;
    has_gap(&report, "none of the Keeper members that answer is the leader");
}

#[tokio::test(start_paused = true)]
async fn a_keeper_file_that_nobody_read_is_a_gap() {
    let sim = known_cluster();
    let list = members(&sim);
    let lists = ["s1r1", "s1r2", "s2r1"].map(|name| (name, &list[..]));
    let roles = [("s1r1", MemberRole::Leader), ("s1r2", MemberRole::Follower), ("s2r1", MemberRole::Follower)];
    let cx = with_keeper(&sim, Told::just(&roles, &lists));
    let server = |m: &Member| {
        format!("<server><id>{}</id><hostname>{}</hostname><port>{}</port></server>", m.id, m.host, m.raft_port)
    };
    let raft = format!(
        "file /k.xml\nraft <raft_configuration>{}</raft_configuration>\n",
        list.iter().map(server).collect::<String>()
    );
    let client: String = list.iter().map(|m| format!("client <host>{}</host>\n", m.host)).collect();
    let whole = format!("{raft}file /c.xml\n{client}");
    for (output, reason) in [
        (printed(0, whole.clone(), ""), None),
        (printed(1, whole.clone(), "awk: not found"), Some("awk: not found")),
        (Output { truncated: true, ..printed(0, whole.clone(), "") }, Some("the output was cut short")),
        (printed(0, format!("file /c.xml\n{client}"), ""), Some("found no raft_configuration")),
        (printed(0, raft.clone(), ""), Some("found no <zookeeper> section")),
    ] {
        sim.on_script("read the Keeper members from the configuration", move |_, _| Ok(output.clone()));
        let report = ask(&cx, "keeper/config-files").await;
        assert_eq!(findings(&report), Vec::<&Finding>::new());
        match reason {
            None => assert_eq!(report.unchecked, []),
            Some(reason) => has_gap(&report, reason),
        }
    }
}

/// How `system.clusters` and the servers themselves describe the replicas of a `Replicated` database.
fn database_replicas(sim: &SimCluster, gone_is_active: Value) {
    sim.on_sql("SELECT d.name AS database, ...", move |ask, _| {
        let me = ask.machine().name().to_owned();
        let columns = ["database", "shard", "replica", "host", "address", "active"];
        let member = |name: &str, host: &str, address: &str, active: Value| {
            vec![json!("r"), json!("1"), json!(name), json!(host), json!(address), active]
        };
        let own = member(&me, &format!("{me}.sim"), "", json!(true));
        Ok(table(&columns, vec![own, member("gone", "gone.host", "10.99.9.9", gone_is_active.clone())]))
    });
    sim.on_sql("SELECT database, shard_name AS shard, ...", |ask, _| {
        Ok(row(&[("database", json!("r")), ("shard", json!("1")), ("replica", json!(ask.machine().name()))]))
    });
}

#[tokio::test(start_paused = true)]
async fn a_member_that_nobody_knows_enough_about_is_a_gap() {
    let of = |active: Value| {
        let sim = known_cluster();
        replicas(&sim, |name| {
            let shard = &name[..2];
            vec![("replica_is_active", json!({format!("{shard}r1"): true, format!("{shard}r2"): true}))]
        });
        sim.on_sql("SELECT ... FROM system.zookeeper ...", |_, _| Ok(Rows::default()));
        sim.on_script(FIND_ADDRESSES, |_, _| Ok(printed(0, "gone.host 10.99.9.9\n", "")));
        database_replicas(&sim, active);
        sim
    };
    let ghost = |sim: SimCluster| async move { ask(&sim.check_cx(), "replication/ghost-replica").await };
    assert_eq!(told(&ghost(of(json!(true))).await), Vec::<String>::new());
    assert_eq!(told(&ghost(of(json!(false))).await), ["Warning replica gone of database r"]);

    let unknown = ghost(of(json!(null))).await;
    assert_eq!(findings(&unknown), Vec::<&Finding>::new());
    has_gap(&unknown, "Keeper does not say whether it is active");

    // One server does not say which replica it is.
    let sim = of(json!(false));
    sim.on_sql("SELECT database, shard_name AS shard, ...", |ask, _| match ask.machine().name() {
        "s2r2" => Err(refused("s2r2", ACCESS_DENIED)),
        name => Ok(row(&[("database", json!("r")), ("shard", json!("1")), ("replica", json!(name))])),
    });
    let unread = ghost(sim).await;
    has_gap(&unread, "refused with code 497");

    // Every server says who it is, so where the host leads does not matter. When one is silent, it does.
    let nowhere = |sim: &SimCluster| sim.on_script(FIND_ADDRESSES, |_, _| Ok(printed(0, "", "")));
    let sim = of(json!(false));
    nowhere(&sim);
    let report = ghost(sim).await;
    assert_eq!(told(&report), ["Warning replica gone of database r"]);
    assert!(findings(&report)[0].evidence.iter().any(|line| line.contains("find no address")), "{report:#?}");
    let sim = of(json!(false));
    nowhere(&sim);
    sim.with(|state| state.stop_machine("s2r2"));
    let report = ghost(sim).await;
    assert_eq!(findings(&report), Vec::<&Finding>::new());
    has_gap(&report, "find no address");
}

/// Let every server list the databases `app` and `system`.
fn databases(sim: &SimCluster) {
    sim.on_sql("SELECT uptime() ... FROM system.databases", |_, _| {
        Ok(row(&[("uptime_secs", json!(9000)), ("databases", json!([["app", 1], ["system", 1]]))]))
    });
}

/// A server that could not load a table hides the others of its database.
fn one_failed_to_load(sim: &SimCluster) {
    let failure = json!([["load table app.events", false, "broken"]]);
    let says = row(&[("waiting", json!(0)), ("failed", json!(1)), ("failures", failure)]);
    sim.on_sql(LOADER, move |_, _| Ok(says.clone()));
}

#[tokio::test(start_paused = true)]
async fn a_database_that_did_not_load_may_have_data_without_a_backup() {
    for (failed, expected) in
        [(false, vec!["Warning shard 1", "Warning shard 2"]), (true, vec!["gap s1r1, s1r2, s2r1, s2r2"])]
    {
        let sim = known_cluster();
        databases(&sim);
        if failed {
            one_failed_to_load(&sim);
        }
        sim.on_sql("SELECT sum(rows) AS rows FROM system.parts ...", |_, query| {
            let sees_app = query.sql.contains("'app'") || query.sql.ends_with("AND 1");
            Ok(row(&[("rows", json!(if sees_app { 5 } else { 0 }))]))
        });
        sim.on_sql("SELECT name FROM system.tables WHERE database = 'system' ...", |_, _| Ok(Rows::default()));
        let report = ask(&sim.check_cx(), "node/backups").await;
        assert_eq!(told(&report), expected);
        if failed {
            has_gap(&report, "ClickHouse hides the rest of its database: app");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_log_of_backups_is_read_as_far_back_as_the_limit_allows() {
    const DAY: u64 = 86_400;
    let sim = known_cluster();
    databases(&sim);
    sim.on_sql("SELECT sum(rows) AS rows FROM system.parts ...", |_, _| Ok(row(&[("rows", json!(5))])));
    sim.on_sql("SELECT name FROM system.tables WHERE database = 'system' ...", |_, _| {
        Ok(row(&[("name", json!("backup_log"))]))
    });
    sim.on_sql("SELECT id, any(name) AS name, ...", |_, query| {
        let (_, days) = query.sql.split_once("today() - ").unwrap();
        let days: u64 = days[..days.find(|c: char| !c.is_ascii_digit()).unwrap()].parse().unwrap();
        let backup = [
            ("id", json!("a")),
            ("name", json!("Disk('backups', 'a')")),
            ("status", json!("BACKUP_CREATED")),
            ("secs_ago", json!(100 * DAY)),
            ("error", json!("")),
            ("interrupted", json!(false)),
        ];
        Ok(if days > 100 { row(&backup) } else { Rows::default() })
    });
    let evidence = async |days: u64| {
        let report = ask_with(&sim.check_cx(), "node/backups", Some(Duration::from_secs(days * DAY))).await;
        assert_eq!(report.unchecked, []);
        findings(&report).iter().flat_map(|f| f.evidence.clone()).collect::<Vec<_>>()
    };
    assert_eq!(evidence(120).await, Vec::<String>::new());
    // A limit that is shorter than what the server is asked for.
    let old = evidence(30).await;
    assert!(old.iter().any(|line| line.contains("no good one in the last 90 days")), "{old:?}");
    assert!(old.iter().any(|line| line.contains("max_backup_age_hours in kh.toml allows 30 days")), "{old:?}");
}

#[tokio::test(start_paused = true)]
async fn a_node_that_is_joining_may_lack_functions() {
    let sim = cluster();
    sim.on_sql("SELECT name, create_query FROM system.functions ...", |ask, _| {
        let function = row(&[("name", json!("f")), ("create_query", json!("CREATE FUNCTION f AS x -> x"))]);
        Ok(if ask.machine().name() == "s2r2" { Rows::default() } else { function })
    });
    assert_eq!(told(&ask(&sim.check_cx(), "node/functions").await), ["Warning f"]);
    sim.with(|state| drop(state.machine_mut("s2r2").tags.insert(tags::OP_PHASE.into(), "joining".into())));
    assert_eq!(told(&ask(&sim.check_cx(), "node/functions").await), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn servers_that_were_not_probed_are_a_gap() {
    let probed = async |active: bool| {
        let sim = known_cluster();
        sim.on_sql("SELECT value FROM system.zookeeper WHERE path = ...", |_, _| {
            Ok(row(&[("value", json!("host: x\nport: 9009\nscheme: http"))]))
        });
        let probes = Arc::new(AtomicU32::new(0));
        let count = probes.clone();
        sim.on_sql("SELECT * FROM url(...)", move |ask, _| {
            count.fetch_add(1, Ordering::Relaxed);
            let node = ask.machine().name().into();
            Err(Error::Sql { node, code: Some(86), message: "No part (NO_SUCH_DATA_PART)".into() })
        });
        replicas(&sim, move |name| {
            let shard = &name[..2];
            let is_active = |replica: &str| active || name.ends_with(replica);
            let peers = json!({format!("{shard}r1"): is_active("r1"), format!("{shard}r2"): is_active("r2")});
            vec![("replica_is_active", peers)]
        });
        let report = ask(&sim.check_cx(), "replication/interserver").await;
        (told(&report), report, probes.load(Ordering::Relaxed))
    };
    let (told, _, probes) = probed(true).await;
    assert_eq!((told, probes), (vec![], 4));
    let (told, report, probes) = probed(false).await;
    assert_eq!((told, probes), (vec!["gap s1r1, s1r2, s2r1, s2r2".into()], 0));
    has_gap(&report, "Keeper does not list its replica of `app`.`events` as active");
}

#[tokio::test(start_paused = true)]
async fn a_table_without_keeper_says_nothing_about_its_queue_or_its_age() {
    let sim = known_cluster();
    replicas(&sim, |name| match name {
        "s1r1" => vec![("is_readonly", json!(true)), ("readonly_secs", json!(9000)), ("total_replicas", json!(0))],
        _ => vec![],
    });
    let ages = "SELECT database, name, least(uptime(), ...) AS secs FROM system.tables ...";
    let age = [("database", json!("app")), ("name", json!("events")), ("secs", json!(9000))];
    sim.on_sql(ages, move |_, _| Ok(row(&age)));
    let report = ask(&sim.check_cx(), "replication/readonly-replica").await;
    assert_eq!(told(&report), ["Critical app.events on s1r1"]);
    for hopeless in [
        "SELECT r.zookeeper_path AS path, count() AS count, ...",
        "SELECT zookeeper_path AS path FROM system.replicas WHERE ...",
    ] {
        sim.on_sql(hopeless, |_, _| Ok(Rows::default()));
    }
    for id in ["different-paths", "ghost-replica", "interserver", "lag", "lost-parts", "parts-nobody-has"] {
        let report = ask(&sim.check_cx(), &format!("replication/{id}")).await;
        let gap = report.unchecked.iter().find(|gap| gap.reason.contains("1 table(s) get no answer from Keeper"));
        assert_eq!(gap.map(|gap| &gap.places[..]), Some(&["s1r1".to_owned()][..]), "{id}: {report:#?}");
    }

    sim.on_sql(ages, |ask, _| Err(refused(ask.machine().name(), 241)));
    let report = ask(&sim.check_cx(), "replication/readonly-replica").await;
    assert_eq!(told(&report), ["gap s1r1"]);
    has_gap(&report, "refused with code 241");
}

/// So it is with a table that is being created or dropped. On a cluster where that goes on all the time, each look sees
/// another one, and still the checks have to come to an end with their answers.
#[tokio::test(start_paused = true)]
async fn a_table_that_is_without_keeper_for_a_moment_is_no_gap() {
    const CHECKS: [&str; 6] =
        ["different-paths", "ghost-replica", "interserver", "lag", "lost-parts", "parts-nobody-has"];
    // The names that s1r1 has for its table without Keeper, look by look, and whether it is still loading in the first one.
    // Then it shows its tables in the second look for the first time, and nobody knows for how long they are like that.
    for (names, loads, is_gap) in
        [(["t_1", "t_2", "t_3"], 0, false), (["t_1", "t_1", "t_1"], 0, true), (["t_1", "t_2", "t_3"], 1, true)]
    {
        for id in CHECKS {
            let sim = known_cluster();
            let loading = AtomicUsize::new(loads);
            sim.on_sql(LOADER, move |ask, _| {
                let waiting = if ask.machine().name() == "s1r1" { loading.swap(0, Ordering::Relaxed) } else { 0 };
                Ok(row(&[("waiting", json!(waiting)), ("failed", json!(0)), ("failures", json!([]))]))
            });
            for nothing in [
                "SELECT r.zookeeper_path AS path, count() AS count, ...",
                "SELECT zookeeper_path AS path FROM system.replicas WHERE ...",
                "SELECT d.name AS database, ...",
            ] {
                sim.on_sql(nothing, |_, _| Ok(Rows::default()));
            }
            let looks = AtomicUsize::new(0);
            replicas(&sim, move |name| match name {
                "s1r1" => {
                    let look = looks.fetch_add(1, Ordering::Relaxed);
                    vec![("table", json!(names[look])), ("is_readonly", json!(true)), ("total_replicas", json!(0))]
                }
                _ => vec![],
            });
            let report = ask(&sim.check_cx(), &format!("replication/{id}")).await;
            let gaps = report.unchecked.iter().filter(|gap| gap.reason.contains("get no answer from Keeper"));
            assert_eq!(gaps.count(), usize::from(is_gap), "{id} {names:?} {loads}: {report:#?}");
        }
    }
}

/// Keeper forgot the replica on s1r1, so s1r2 cannot fetch a part from it. Whether the rows are gone is for the disk of
/// s1r1 to say.
#[tokio::test(start_paused = true)]
async fn rows_on_a_server_that_keeper_forgot_are_not_lost() {
    const PART: &str = "202401_7_7_0";
    for (disk, expected) in [
        ("has it", vec!["gap s1r1"]),
        ("lacks it", vec!["Critical app.events", "gap s1r1"]),
        ("is not read", vec!["gap s1r1", "gap s1r1"]),
    ] {
        let sim = known_cluster();
        replicas(&sim, |name| match name {
            "s1r1" => vec![("is_readonly", json!(true)), ("total_replicas", json!(0))],
            _ => vec![],
        });
        sim.on_sql("SELECT zookeeper_path AS path FROM system.replicas WHERE ...", |_, _| Ok(Rows::default()));
        let path = |ask: &mut Ask| json!(ask.machine().table("app.events").unwrap().replica.as_ref().unwrap().path);
        sim.on_sql("SELECT r.zookeeper_path AS path, count() AS count, ...", move |ask, _| {
            let waits =
                [("path", path(ask)), ("count", json!(1)), ("parts", json!([PART])), ("oldest_secs", json!(9000))];
            Ok(if ask.machine().name() == "s1r2" { row(&waits) } else { Rows::default() })
        });
        sim.on_sql("WITH tables AS (...) SELECT table_path AS path, ...", move |ask, _| {
            let missing = [
                ("path", path(ask)),
                ("holder", json!("")),
                ("count", json!(1)),
                ("oldest_secs", json!(0)),
                ("parts", json!([PART])),
            ];
            match (ask.machine().name(), disk) {
                ("s1r1", "has it") => Ok(Rows::default()),
                ("s1r1", "is not read") => Err(refused("s1r1", 241)),
                _ => Ok(row(&missing)),
            }
        });
        let report = ask(&sim.check_cx(), "replication/parts-nobody-has").await;
        assert_eq!(told(&report), expected, "the disk {disk}: {report:#?}");
        if disk == "is not read" {
            has_gap(&report, "`app`.`events`: ClickHouse on s1r1");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_loss_says_when_it_was_or_why_nobody_knows() {
    let counted = |secs: u64| {
        move |ask: &mut Ask| {
            let path = &ask.machine().table("app.events").unwrap().replica.as_ref().unwrap().path;
            Ok(row(&[("path", json!(path)), ("secs_ago", json!(secs))]))
        }
    };
    type Answer = Box<dyn Fn(&mut Ask) -> Result<Rows, Error> + Send + Sync>;
    let cases: [(Answer, &str, &str); 4] = [
        (Box::new(counted(7200)), "Warning", "the last one 2 h ago"),
        (Box::new(counted(31 * 86400)), "Info", "the last one 31 days ago"),
        (Box::new(|_| Ok(Rows::default())), "Warning", "is unknown: Keeper does not say"),
        (Box::new(|ask| Err(refused(ask.machine().name(), 999))), "Warning", "is unknown: ClickHouse on s1r1"),
    ];
    for (answer, severity, evidence) in cases {
        let sim = known_cluster();
        replicas(&sim, |name| if name.starts_with("s1") { vec![("lost_part_count", json!(2))] } else { vec![] });
        sim.on_sql("SELECT path, greatest(...) AS secs_ago FROM system.zookeeper ...", move |ask, _| answer(ask));
        let report = ask(&sim.check_cx(), "replication/lost-parts").await;
        assert_eq!(told(&report), [format!("{severity} app.events on s1r1 and its replicas")]);
        assert!(findings(&report)[0].evidence[1].contains(evidence), "{evidence}: {report:#?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_queue_that_no_server_can_read_is_a_gap() {
    let sim = known_cluster();
    sim.on_sql("WITH latest AS (...) SELECT ...", |_, _| Ok(Rows::default()));
    assert_eq!(told(&ask(&sim.check_cx(), "cluster/stuck-ddl").await), Vec::<String>::new());
    sim.on_sql("WITH latest AS (...) SELECT ...", |ask, _| Err(refused(ask.machine().name(), 999)));
    has_gap(
        &ask(&sim.check_cx(), "cluster/stuck-ddl").await,
        "no server could read the queue of ON CLUSTER statements",
    );
}

/// Let a row policy hide rows of one system table, as the plan of a query on it shows.
fn policy_on(sim: &SimCluster, hidden: &'static str) {
    sim.on_sql(PLAN, move |_, query| {
        let read = |sql: &str| {
            let read = json!({"Node Type": "ReadFromSystemTables"});
            let is_hidden = sql.trim().ends_with(&format!(" system.{hidden}"));
            if is_hidden { json!({"Node Type": "Filter", "Plans": [read]}) } else { read }
        };
        let reads: Vec<_> = query.sql.split("UNION ALL").map(read).collect();
        Ok(row(&[("explain", json!(json!([{"Plan": {"Node Type": "Union", "Plans": reads}}]).to_string()))]))
    });
}

#[tokio::test(start_paused = true)]
async fn a_row_policy_on_any_system_table_that_a_check_reads_is_a_gap() {
    // The other queries stay without an answer, so only the reason tells.
    let reasons = async |id: &str, hidden: &'static str| {
        let sim = known_cluster();
        databases(&sim);
        policy_on(&sim, hidden);
        // Only a cluster with two versions and a log of backups has a use for some of them.
        sim.with(|s| s.machine_mut("s1r1").clickhouse.version = "26.12.5.12".into());
        sim.on_sql("SELECT sum(rows) AS rows FROM system.parts ...", |_, _| Ok(row(&[("rows", json!(5))])));
        sim.on_sql("SELECT name FROM system.tables WHERE ...", |_, _| Ok(row(&[("name", json!("backup_log"))])));
        // What the configuration says of the data stands in for system.disks.
        sim.on_script("...", |_, _| Ok(printed(0, "path\t/var/lib/clickhouse/\nend\n", "")));
        let gaps = ask(&sim.check_cx(), id).await.unchecked;
        gaps.into_iter().flat_map(|gap| [vec![gap.reason], gap.more_reasons].concat()).collect::<Vec<_>>().join("\n")
    };
    for (id, tables) in [
        ("node/tables-not-loaded", &["asynchronous_loader"][..]),
        ("node/config", &["errors", "disks"]),
        ("node/crashes", &["crash_log"]),
        ("node/data-disk", &["disks", "storage_policies"]),
        ("node/server-log", &["server_settings"]),
        ("node/memory-limit", &["server_settings", "asynchronous_metrics"]),
        ("node/errors", &["errors"]),
        ("node/functions", &["functions"]),
        ("cluster/remote-servers", &["clusters"]),
        ("cluster/stuck-ddl", &["distributed_ddl_queue"]),
        ("cluster/compatibility-pin", &["merge_tree_settings", "settings_changes", "settings_profile_elements"]),
        ("node/backups", &["backup_log"]),
    ] {
        for table in tables {
            let said = reasons(id, table).await;
            assert!(said.contains("a row policy hides rows"), "{id}, {table}: {said}");
            assert!(said.contains(&format!("system.{table}")), "{id}, {table}: {said}");
        }
        assert!(!reasons(id, "none").await.contains("row policy"), "{id}");
    }
    // These ask first whether every table shows, which looks at all the system tables that every server has.
    let first = ["cluster/macros", "schema/drift", "access/drift"];
    let every = [
        ["parts", "tables", "columns", "databases", "detached_parts", "replicas", "replication_queue", "mutations"],
        ["merges", "disks", "storage_policies", "dictionaries", "kafka_consumers", "macros", "functions", "errors"],
        [
            "merge_tree_settings",
            "replicated_merge_tree_settings",
            "server_settings",
            "settings_profile_elements",
            "users",
            "roles",
            "grants",
            "role_grants",
        ],
        [
            "row_policies",
            "quotas",
            "settings_profiles",
            "named_collections",
            "database_replicas",
            "clusters",
            "asynchronous_metrics",
            "distributed_ddl_queue",
        ],
    ];
    let all = every.as_flattened().iter().map(|table| ("replication/readonly-replica", *table));
    for (id, table) in first.map(|id| (id, "tables")).into_iter().chain(all) {
        let said = reasons(id, table).await;
        assert!(said.contains("drop row policies on system tables"), "{id}, {table}: {said}");
    }
    assert!(!reasons("replication/readonly-replica", "none").await.contains("row policies"));
}

#[tokio::test(start_paused = true)]
async fn a_server_without_a_disk_is_not_believed() {
    let sim = known_cluster();
    databases(&sim);
    sim.on_sql("SELECT path, toBool(name = 'default') AS is_default, ...", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT d.name AS name, any(d.path) AS path, ...", |_, _| Ok(Rows::default()));
    sim.on_script("...", |_, _| Ok(printed(0, "path\t/var/lib/clickhouse/\nend\n", "")));
    for id in ["node/data-disk", "node/disk-space"] {
        has_gap(&ask(&sim.check_cx(), id).await, "system.disks shows no local disk");
    }
}

#[tokio::test(start_paused = true)]
async fn lists_with_something_missing_are_a_gap() {
    let lists = |sim: &SimCluster| {
        databases(sim);
        sim.on_sql("SELECT m.database AS database, m.table AS table, ...", |_, _| Ok(Rows::default()));
        sim.on_sql("SELECT if(database = '', name, concat(database, '.', name)) AS subject, ...", |_, _| {
            Ok(Rows::default())
        });
    };
    let sim = known_cluster();
    lists(&sim);
    for id in ["node/mutations", "node/dictionaries"] {
        assert_eq!(told(&ask(&sim.check_cx(), id).await), Vec::<String>::new());
    }
    sim.on_sql("CHECK GRANT SHOW DICTIONARIES ON *.*", |_, _| Ok(row(&[("result", json!(0))])));
    has_gap(&ask(&sim.check_cx(), "node/dictionaries").await, "may not see dictionaries");

    for id in ["node/mutations", "node/dictionaries"] {
        let sim = known_cluster();
        lists(&sim);
        one_failed_to_load(&sim);
        has_gap(&ask(&sim.check_cx(), id).await, "a table did not load");

        let sim = known_cluster();
        lists(&sim);
        policy_on(&sim, "mutations");
        has_gap(&ask(&sim.check_cx(), id).await, "may not see every table");
    }
}

/// People paste reports into tickets. What a server says may hold a row, a value from a statement, or a password.
#[tokio::test(start_paused = true)]
async fn no_report_repeats_the_data_of_a_user() {
    const NO_ANSWER: &str = "Cannot parse input: expected ',' before: 'carol@example.com,4111111111111111': (at row 1) \
                             : while executing 'FUNCTION equals(card, 4111111111111111)'. (CANNOT_PARSE_TEXT)";
    const STATEMENT: &str =
        "UPDATE card = 4111111111111111 WHERE mail = 'carol@example.com' SETTINGS password = hunter2";
    let sim = known_cluster();
    databases(&sim);
    remote_servers(&sim, |machine| (format!("{machine}.sim"), String::new()));
    sim.on_sql("SELECT m.database AS database, m.table AS table, ...", |_, _| {
        Ok(row(&[
            ("database", json!("app")),
            ("table", json!("events")),
            ("pending", json!(1)),
            ("oldest_secs", json!(9000)),
            ("failing_secs", json!(9000)),
            ("failing", json!(1)),
            ("failing_ones", json!([["mutation_5.txt", STATEMENT]])),
            ("oldest", json!(["mutation_5.txt", STATEMENT])),
            ("parts_to_do", json!(1)),
            ("reason", json!(NO_ANSWER)),
            ("running", json!(0)),
            ("delay_at", json!(0)),
            ("tables", json!(1)),
        ]))
    });
    sim.on_sql("SELECT if(database = '', name, concat(database, '.', name)) AS subject, ...", |_, _| {
        let (usable, error) = (json!(false), json!(NO_ANSWER));
        let loaded = json!(null);
        Ok(row(&[
            ("subject", json!("app.names")),
            ("usable", usable),
            ("loaded_secs_ago", loaded),
            ("error", error),
            ("all", json!(1)),
        ]))
    });
    sim.on_sql(
        "SELECT concat(database, '.', table) AS subject, toBool(sum(num_messages_read) > 0) AS reads, ...",
        |_, _| {
            Ok(row(&[
                ("subject", json!("app.topic")),
                ("reads", json!(true)),
                ("progress", json!(1)),
                ("progress_secs_ago", json!(9000)),
                ("error", json!(NO_ANSWER)),
                ("all", json!(1)),
            ]))
        },
    );
    sim.on_sql("SELECT name, create_query FROM system.functions ...", |ask, _| {
        let query = format!(
            "CREATE FUNCTION f AS x -> x = 4111111111111111 OR '{}' = 'carol@example.com'",
            ask.machine().name()
        );
        Ok(row(&[("name", json!("f")), ("create_query", json!(query))]))
    });
    sim.on_sql("SELECT entry ... FROM system.processes ...", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT extract(query, ...) AS entry FROM system.processes ...", |_, _| Ok(Rows::default()));
    sim.on_sql("WITH latest AS (...) SELECT ...", |_, _| {
        let columns =
            ["host", "entry", "statement", "finished", "exception_code", "exception_text", "age_secs", "worked_on"];
        let task = |host: &str, code: i32, worked_on: u32| {
            let statement = format!("ALTER TABLE app.events {STATEMENT}");
            let row =
                [json!(host), json!("query-1"), json!(statement), json!(code != 0), json!(code), json!(NO_ANSWER)];
            row.into_iter().chain([json!(900), json!(worked_on)]).collect()
        };
        Ok(table(&columns, vec![task("s1r1.sim", 27, 1), task("s1r2.sim", 0, 0)]))
    });
    sim.on_sql("SELECT database, table, type AS kind, count() AS entries, max(num_tries) AS max_tries, ...", |_, _| {
        Ok(row(&[
            ("database", json!("app")),
            ("table", json!("events")),
            ("kind", json!("MUTATE_PART")),
            ("entries", json!(1)),
            ("oldest_secs", json!(9000)),
            ("max_tries", json!(7)),
            ("part", json!("all_1_1_0")),
            ("last_exception", json!(NO_ANSWER)),
            ("postpone_reason", json!("")),
        ]))
    });
    sim.on_script("read settings of the operating system", |_, _| {
        Ok(printed(1, "", "awk: cannot open 'carol@example.com' 4111111111111111 before: hunter2"))
    });
    let checks = [
        (
            "node/mutations",
            vec!["mutation_5.txt: UPDATE card = ? WHERE mail = ? SETTINGS password = ?", "Cannot parse input"],
        ),
        ("node/dictionaries", vec!["Cannot parse input: expected ? (CANNOT_PARSE_TEXT)"]),
        ("node/kafka", vec!["Cannot parse input: expected ? (CANNOT_PARSE_TEXT)"]),
        ("node/functions", vec!["CREATE FUNCTION f AS x -> x = ? OR ? = ?"]),
        (
            "cluster/stuck-ddl",
            vec!["query-1, 15 min ago: ALTER TABLE", "query-1: ALTER TABLE", "code 27: Cannot parse input"],
        ),
        ("replication/stuck-queue", vec!["part all_1_1_0: Cannot parse input"]),
    ];
    for (id, shown) in checks {
        let report = ask(&sim.check_cx(), id).await;
        assert!(!findings(&report).is_empty(), "{id}: {report:#?}");
        let text = serde_json::to_string(&report).unwrap();
        for data in ["carol", "4111", "hunter2"] {
            assert!(!text.contains(data), "{id} shows {data}: {report:#?}");
        }
        for words in shown {
            assert!(text.contains(words), "{id} lacks {words}: {report:#?}");
        }
    }
    let report = ask(&sim.check_cx(), "node/os-settings").await;
    has_gap(&report, "read settings of the operating system: awk: cannot open ?");
    assert!(!format!("{report:?}").contains("hunter2"));
}

/// The same for errors that the server keeps in columns of their own.
#[tokio::test(start_paused = true)]
async fn no_report_repeats_the_data_in_a_stored_error() {
    const ERROR: &str = "Cannot parse 'carol@example.com' before: 4111111111111111. (CANNOT_PARSE_TEXT)";
    let with = |column: &'static str, others: &'static [(&str, u32)]| {
        let sim = known_cluster();
        databases(&sim);
        replicas(&sim, move |name| {
            let others = others.iter().map(|(column, value)| (*column, json!(value)));
            let peers = json!({format!("{}r1", &name[..2]): true, format!("{}r2", &name[..2]): true});
            [("replica_is_active", peers), (column, json!(ERROR))].into_iter().chain(others).collect()
        });
        sim
    };
    let readonly = with("zookeeper_exception", &[("total_replicas", 0)]);
    readonly.on_sql("SELECT database, name, least(uptime(), ...) AS secs FROM system.tables ...", |_, _| {
        Ok(row(&[("database", json!("app")), ("name", json!("events")), ("secs", json!(9000))]))
    });
    let behind = with("last_queue_update_exception", &[("delay_secs", 9000)]);
    behind.on_sql("SELECT database, table, log_pointer, ...", |_, _| Ok(Rows::default()));
    let unloaded = known_cluster();
    let failure = json!([["load table app.events", false, ERROR]]);
    let says = row(&[("waiting", json!(0)), ("failed", json!(1)), ("failures", failure)]);
    unloaded.on_sql(LOADER, move |_, _| Ok(says.clone()));
    let apart = with("zookeeper_exception", &[]);
    apart.on_sql("SELECT value FROM system.zookeeper WHERE path = ...", |_, _| {
        Ok(row(&[("value", json!("host: x\nport: 9009\nscheme: http"))]))
    });
    apart.on_sql("SELECT * FROM url(...)", |ask, _| {
        Err(Error::Sql { node: ask.machine().name().into(), code: Some(210), message: ERROR.into() })
    });
    let unsaved = known_cluster();
    databases(&unsaved);
    unsaved.on_sql("SELECT sum(rows) AS rows FROM system.parts ...", |_, _| Ok(row(&[("rows", json!(5))])));
    unsaved.on_sql("SELECT name FROM system.tables WHERE database = 'system' ...", |_, _| {
        Ok(row(&[("name", json!("backup_log"))]))
    });
    unsaved.on_sql("SELECT id, any(name) AS name, ...", |_, _| {
        let (name, status) = (json!("Disk('backups', 'a')"), json!("BACKUP_FAILED"));
        let ended = [("secs_ago", json!(60)), ("error", json!(ERROR)), ("interrupted", json!(false))];
        Ok(row(&[[("id", json!("a")), ("name", name), ("status", status)], ended].concat()))
    });
    for (id, sim) in [
        ("node/backups", unsaved),
        ("replication/readonly-replica", readonly),
        ("replication/lag", behind),
        ("node/tables-not-loaded", unloaded),
        ("replication/interserver", apart),
    ] {
        let report = ask(&sim.check_cx(), id).await;
        let text = findings(&report).iter().flat_map(|f| f.evidence.clone()).collect::<Vec<_>>().join("\n");
        assert!(text.contains("Cannot parse ? (CANNOT_PARSE_TEXT)"), "{id}: {report:#?}");
        assert!(!text.contains("carol") && !text.contains("4111"), "{id}: {report:#?}");
    }
}

/// Let every server have no objects but these users and roles, and answer `SHOW ACCESS` with what `lines` says for it.
fn access(sim: &SimCluster, entities: &'static [(&str, &str)], lines: fn(&str) -> Vec<String>) {
    for nothing in [
        "SELECT name, engine, engine_full, ... FROM system.databases AS d ...",
        "SELECT t.database AS database, t.name AS name, ... FROM system.tables AS t ...",
        "SELECT t.database AS database, t.table AS name FROM system.detached_tables AS t ...",
        "SELECT table, name FROM system.columns ...",
        "SELECT name, create_query AS definition FROM system.functions ...",
        "SELECT name, create_query AS definition, (...) AS in_keeper FROM system.named_collections ...",
        "SELECT count() AS n FROM system.functions ...",
        "SELECT value FROM system.server_settings ...",
        "SELECT toString(privilege) AS name, ... FROM system.privileges ...",
        "SELECT name, arraySort(...) AS hosts FROM system.distributed_ddl_queue ...",
        "SELECT database, table, zookeeper_name AS keeper, ... FROM system.replicas",
    ] {
        sim.on_sql(nothing, |_, _| Ok(Rows::default()));
    }
    sim.on_sql("SELECT name, type FROM system.user_directories ORDER BY precedence", |_, _| {
        Ok(row(&[("name", json!("replicated")), ("type", json!("replicated"))]))
    });
    sim.on_sql("SELECT 'user' AS kind, NULL AS database, name, storage FROM system.users ...", |_, _| {
        let of = |(kind, name): &(&str, &str)| {
            let database = (*kind == "row-policy").then_some("app");
            vec![json!(kind), json!(database), json!(name), json!("replicated")]
        };
        Ok(table(&["kind", "database", "name", "storage"], entities.iter().map(of).collect()))
    });
    sim.on_sql("SHOW ACCESS", move |ask, _| {
        let lines = lines(ask.machine().name()).into_iter().map(|line| vec![json!(line)]).collect();
        Ok(table(&["ACCESS"], lines))
    });
}

#[tokio::test(start_paused = true)]
async fn users_that_cannot_be_told_from_roles_are_a_gap() {
    let sim = known_cluster();
    access(&sim, &[("user", "kim")], |_| vec!["CREATE USER kim".into()]);
    let report = ask(&sim.check_cx(), "access/drift").await;
    assert_eq!(told(&report), Vec::<String>::new(), "{report:#?}");
    access(&sim, &[("user", "kim"), ("role", "kim")], |_| vec!["CREATE USER kim".into(), "CREATE ROLE kim".into()]);
    has_gap(&ask(&sim.check_cx(), "access/drift").await, "kim");
}

#[tokio::test(start_paused = true)]
async fn rules_that_differ_in_a_value_only_are_told_without_it() {
    let sim = known_cluster();
    access(&sim, &[("user", "kim"), ("row-policy", "mine ON events")], |node| {
        let mail = if node == "s1r1" { "carol@example.com" } else { "alice@example.com" };
        let rights: Vec<_> = (1..200).map(|n| format!("SHOW THING {n}")).collect();
        let mut lines = vec![
            "CREATE USER kim".to_owned(),
            format!("CREATE ROW POLICY mine ON app.events FOR SELECT USING email = '{mail}' TO ALL"),
        ];
        if node != "s1r1" {
            lines.push(format!("GRANT {} ON *.* TO kim", rights.join(", ")));
        }
        lines
    });
    let report = ask(&sim.check_cx(), "access/drift").await;
    let [policy, grant] = findings(&report)[..] else { panic!("{report:#?}") };
    assert_eq!(policy.subject, "row policy app.mine ON events");
    assert!(policy.evidence[0].contains("USING email = ?"), "{policy:#?}");
    assert_eq!(policy.evidence.last().unwrap(), "they differ in a value, which is shown as `?`");
    // Whom a long grant is for stands at its end.
    assert!(grant.subject.starts_with("GRANT SHOW THING 1, SHOW THING 2, "), "{grant:#?}");
    assert!(grant.subject.ends_with("... ON *.* TO kim"), "{grant:#?}");
    assert!(grant.evidence.iter().any(|line| line.contains("SHOW THING 20")), "{grant:#?}");
    assert!(!format!("{report:?}").contains("example.com"));
}

#[tokio::test(start_paused = true)]
async fn a_version_that_nobody_can_read_is_a_gap() {
    let sim = known_cluster();
    sim.with(|state| state.machine_mut("s2r2").clickhouse.version = "latest".into());
    has_gap(&ask(&sim.check_cx(), "cluster/compatibility-pin").await, "cannot read its version `latest`");
}

#[tokio::test(start_paused = true)]
async fn mutations_that_are_well_are_not_counted_as_left_out() {
    let sim = known_cluster();
    databases(&sim);
    sim.on_sql("SELECT m.database AS database, m.table AS table, ...", |_, _| {
        let columns = [
            "database",
            "table",
            "pending",
            "oldest_secs",
            "failing_secs",
            "failing",
            "failing_ones",
            "oldest",
            "parts_to_do",
            "reason",
            "running",
            "delay_at",
            "tables",
        ];
        let of = |table: &str, failing: u64| {
            let (one, none) = (json!(["mutation_5.txt", "DELETE WHERE 1"]), json!([]));
            let failing_ones = if failing > 0 { json!([one]) } else { none };
            vec![
                json!("app"),
                json!(table),
                json!(1),
                json!(9000),
                json!(60),
                json!(failing),
                failing_ones,
                one,
                json!(1),
                json!(""),
                json!(1),
                json!(500),
                json!(2),
            ]
        };
        Ok(table(&columns, vec![of("events", 1), of("others", 0)]))
    });
    let report = ask(&sim.check_cx(), "node/mutations").await;
    assert_eq!(findings(&report).len(), 4, "one for each server, and no line that says there are more: {report:#?}");
}

#[tokio::test(start_paused = true)]
async fn a_statement_waits_for_a_host_that_nobody_could_ask_about() {
    const RUNNING: &str = "SELECT extract(query, ...) AS entry FROM system.processes ...";
    let waits_for = |host: &'static str| {
        let sim = known_cluster();
        remote_servers(&sim, |machine| (format!("{machine}.sim"), String::new()));
        sim.on_script(FIND_ADDRESSES, |_, _| Ok(printed(0, "old.host 10.99.9.9\n", "")));
        sim.on_sql(RUNNING, |_, _| Ok(Rows::default()));
        sim.on_sql("WITH latest AS (...) SELECT ...", move |_, _| {
            Ok(row(&[
                ("host", json!(host)),
                ("entry", json!("query-1")),
                ("statement", json!("DROP TABLE t")),
                ("finished", json!(false)),
                ("exception_code", json!(0)),
                ("exception_text", json!("")),
                ("age_secs", json!(900)),
                ("worked_on", json!(0)),
            ]))
        });
        sim
    };
    let sim = waits_for("s1r2.sim");
    assert_eq!(told(&ask(&sim.check_cx(), "cluster/stuck-ddl").await), ["Critical s1r2.sim"]);
    // The server answers, so nobody has to bring it back.
    sim.on_sql(RUNNING, |ask, _| Err(refused(ask.machine().name(), ACCESS_DENIED)));
    let report = ask(&sim.check_cx(), "cluster/stuck-ddl").await;
    assert_eq!(told(&report), ["gap s1r2"]);
    has_gap(&report, "1 ON CLUSTER statement(s) wait for s1r2.sim, and");

    // It may be working on the statement, where a row policy hides it.
    let sim = waits_for("s1r2.sim");
    policy_on(&sim, "processes");
    let report = ask(&sim.check_cx(), "cluster/stuck-ddl").await;
    assert_eq!(told(&report), ["gap s1r2"]);
    has_gap(&report, "It is on system.processes");
    // This one does not, and that is why the statement waits.
    let sim = waits_for("s1r2.sim");
    sim.with(|s| s.machine_mut("s1r2").services.insert("clickhouse-server".into(), false));
    let report = ask(&sim.check_cx(), "cluster/stuck-ddl").await;
    assert_eq!(told(&report), ["Warning s1r2.sim", "gap s1r2"], "{report:#?}");
    assert!(findings(&report)[0].fix.as_ref().unwrap().starts_with("Bring the node back"), "{report:#?}");

    // A host that was replaced has no entry in remote_servers any more, if somebody could look.
    let sim = waits_for("old.host");
    assert_eq!(told(&ask(&sim.check_cx(), "cluster/stuck-ddl").await), Vec::<String>::new());
    sim.on_sql(HOSTS, |ask, _| Err(refused(ask.machine().name(), ACCESS_DENIED)));
    has_gap(&ask(&sim.check_cx(), "cluster/stuck-ddl").await, "no server could list remote_servers");
    has_gap(&ask(&sim.check_cx(), "cluster/clocks").await, "could not compare their clocks: ClickHouse on");
}

#[tokio::test(start_paused = true)]
async fn a_replica_may_be_the_server_that_does_not_say_its_name() {
    let sim = known_cluster();
    replicas(&sim, |name| vec![("replica_is_active", json!({name: true, "gone": false}))]);
    sim.on_sql("SELECT path, extract(value, ...) AS host FROM system.zookeeper ...", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT d.name AS database, ...", |_, _| Ok(Rows::default()));
    sim.on_sql(
        "SELECT name, arraySort(...) AS hosts FROM system.distributed_ddl_queue ...",
        |_, _| Ok(Rows::default()),
    );
    let report = ask(&sim.check_cx(), "replication/ghost-replica").await;
    let ghost = "Warning replica gone of app.events";
    assert_eq!(told(&report), [ghost, ghost], "one for each shard");
    assert!(findings(&report)[0].evidence.contains(&"Keeper has no host on record for it".into()), "{report:#?}");

    sim.on_sql(BASICS, |ask, _| Err(refused(ask.machine().name(), ACCESS_DENIED)));
    let report = ask(&sim.check_cx(), "replication/ghost-replica").await;
    assert_eq!(findings(&report), Vec::<&Finding>::new());
    has_gap(&report, "whose replica");
}

/// Its host may bear the name of a machine, and then the report has to say why it is not that machine.
#[tokio::test(start_paused = true)]
async fn a_live_replica_of_a_stranger_says_what_is_known_of_its_server() {
    let sim = known_cluster();
    replicas(&sim, |name| vec![("replica_is_active", json!({name: true, "gone": true}))]);
    sim.on_sql("SELECT d.name AS database, ...", |_, _| Ok(Rows::default()));
    let foreign = "Warning replica gone of app.events";
    let mut folder = String::new();
    for (host, evidence) in [
        (None, "Keeper has no host on record for it"),
        (Some("s2r1.sim"), "s2r1 answers, and its table of that name uses "),
    ] {
        let known = host.map(|host| row(&[("path", json!(folder)), ("host", json!(host))])).unwrap_or_default();
        sim.on_sql("SELECT path, extract(value, ...) AS host FROM system.zookeeper ...", move |_, _| Ok(known.clone()));
        let report = ask(&sim.check_cx(), "replication/ghost-replica").await;
        assert_eq!(told(&report), [foreign, foreign], "one for each shard");
        let first = findings(&report)[0];
        assert!(first.message.contains("holds a live copy"), "{first:?}");
        assert!(first.evidence.iter().any(|line| line.contains(evidence)), "{host:?}: {report:#?}");
        let place = first.evidence[0].strip_prefix("registered in Keeper at ").unwrap();
        folder = place.split(' ').next().unwrap().to_owned();
        assert!(folder.contains("/1/"), "the first finding is about shard 1: {folder}");
    }
}

/// Eight minutes after a `DROP` without `SYNC` the server removes the replica from Keeper, also a new one in the same place.
#[tokio::test(start_paused = true)]
async fn no_advice_puts_a_new_table_in_the_place_of_one_that_is_being_deleted() {
    const DROPPED: &str = "SELECT database, table, uuid FROM system.dropped_tables";
    let start = async || {
        let sim = known_cluster();
        sim.on_sql("SELECT path, extract(value, ...) AS host FROM system.zookeeper ...", |_, _| Ok(Rows::default()));
        sim.on_sql("SELECT d.name AS database, ...", |_, _| Ok(Rows::default()));
        sim.on_sql("SELECT name, arraySort(...) AS hosts FROM system.distributed_ddl_queue ...", |_, _| {
            Ok(Rows::default())
        });
        sim.execute(&sim.node("s1r2"), &Query::new("DROP TABLE app.events")).await.unwrap();
        sim
    };
    let look = async |sim: &SimCluster| ask(&sim.check_cx(), "replication/ghost-replica").await;
    let fix = |report: &Report| findings(report)[0].fix.clone().unwrap();
    let ghost = "Critical replica s1r2 of app.events";

    let sim = start().await;
    let rename = |name: &'static str| sim.with(|s| s.machine_mut("s1r2").clickhouse.dropped[0].name = name.into());
    // The UUID in the path tells which table it was when it had another name.
    for name in ["events", "old_events"] {
        rename(name);
        let report = look(&sim).await;
        assert_eq!(told(&report), [ghost], "{name}");
        let fix = fix(&report);
        assert!(
            fix.contains("UNDROP TABLE")
                && fix.contains("on s1r2 brings it back")
                && fix.contains("Keeper no longer lists"),
            "{fix}"
        );
        assert!(!fix.contains("SYSTEM ") && !fix.contains("CREATE"), "{fix}");
    }

    // Nobody knows whether that is so, and both kinds of advice could be wrong.
    sim.on_sql(DROPPED, |ask, _| Err(refused(ask.machine().name(), ACCESS_DENIED)));
    let report = look(&sim).await;
    assert_eq!(told(&report), ["gap s1r2"]);
    has_gap(&report, "whether it still deletes the table that was the replica");

    // It is over: nothing is left to clean up.
    let sim = start().await;
    tokio::time::advance(Duration::from_secs(480)).await;
    assert_eq!(told(&look(&sim).await), Vec::<String>::new());

    // The place in Keeper is left, and another table is deleted.
    let sim = start().await;
    sim.with(|s| {
        let gone = &mut s.machine_mut("s1r2").clickhouse.dropped[0];
        gone.name = "other".into();
        gone.table.uuid = "11111111-2222-4333-8444-555555555555".into();
    });
    let report = look(&sim).await;
    assert_eq!(told(&report), [ghost]);
    let fix = fix(&report);
    assert!(fix.contains("SYSTEM DROP REPLICA 's1r2'") && fix.contains("create the table on s1r2 again"), "{fix}");
    assert!(fix.contains("(error 57)") && fix.contains("system.dropped_tables"), "{fix}");
}

/// 25.8 is not supported any more, and that is no reason to look at nothing there.
#[tokio::test(start_paused = true)]
async fn a_server_without_the_newest_table_and_setting_is_still_looked_at() {
    let sim = known_cluster();
    databases(&sim);
    sim.on_sql("SELECT m.database AS database, m.table AS table, ...", |_, _| Ok(Rows::default()));
    sim.on_sql("SELECT name, create_query FROM system.functions ...", |_, _| Ok(Rows::default()));
    sim.on_sql(PLAN, |ask, query| {
        if !query.settings.is_empty() {
            return Err(refused(ask.machine().name(), 115));
        }
        if query.sql.contains("system.database_replicas") {
            return Err(refused(ask.machine().name(), 60));
        }
        let reads = vec![json!({"Node Type": "ReadFromSystemTables"}); query.sql.matches("FROM system.").count()];
        Ok(row(&[("explain", json!(json!([{"Plan": {"Node Type": "Union", "Plans": reads}}]).to_string()))]))
    });
    for id in ["node/functions", "node/mutations"] {
        let report = ask(&sim.check_cx(), id).await;
        assert_eq!(told(&report), Vec::<String>::new(), "{id}: {report:?}");
    }
}

/// The logs are tables of the MergeTree family, which filter while they read.
#[tokio::test(start_paused = true)]
async fn a_policy_on_a_log_shows_only_in_the_long_plan() {
    for hides in [true, false] {
        let sim = known_cluster();
        sim.on_sql(PLAN, move |_, query| {
            let mut read = json!({"Node Type": "ReadFromMergeTree"});
            if hides && query.sql.contains("actions = 1") {
                read["Prewhere info"] = json!({"Row level filter": {}});
            }
            Ok(row(&[("explain", json!(json!([{"Plan": read}]).to_string()))]))
        });
        let report = format!("{:?}", ask(&sim.check_cx(), "node/crashes").await.unchecked);
        assert_eq!(report.contains("a row policy hides rows"), hides, "{report}");
    }
}
