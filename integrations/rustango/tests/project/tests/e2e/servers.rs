//! Servers of other kinds: with TLS, and as a cluster.

use std::time::{Duration, Instant};

use test_docker::Cluster;

use crate::project::{ORDER_ID, Project, Sql, VIEW};

#[test]
#[ignore = "needs Docker"]
fn a_private_certificate_is_trusted_by_the_commands_and_the_gate() {
    let project = Project::new(Sql::Sqlite, &["shop"], &[VIEW]);
    project.run("dbmigrate apply 0001_initial").ok();
    std::fs::write(project.folder.path().join("ca.pem"), test_docker::ca()).unwrap();
    let url = project.clickhouse.https();
    project.configure(&format!("urls = [\"{url}\"]"));
    let run = project.run("clickhouse apply --yes");
    assert_eq!(run.code, 1, "nobody vouches for the certificate: {run:?}");

    project.configure(&format!("urls = [\"{url}\"]\nca_file = \"ca.pem\""));
    project.run("clickhouse apply --yes").ok();
    project.run("dbmigrate apply").ok();
}

/// `view` on every replica.
const REPLICATED: (&str, &str) = (
    VIEW.0,
    "CREATE TABLE view (id UInt64) ENGINE = ReplicatedMergeTree('/t/{database}/view', '{replica}') ORDER BY id;\n\
     -- down\nDROP TABLE view SYNC;",
);

fn on_cluster(cluster: &'static Cluster, sql: Sql, app: &str, files: &[(&str, &str)]) -> Project {
    let [first, _] = &cluster.hosts;
    let database = test_docker::unique("db").replace('-', "_");
    first.sql("default", &format!("CREATE DATABASE {database} ON CLUSTER main"));
    let project = Project::on(first, database, sql, &[app], files);
    configure(cluster, &project);
    project
}

/// Docker gives a host another port each time it starts.
fn configure(cluster: &Cluster, project: &Project) {
    let [first, second] = &cluster.hosts;
    project.configure(&format!("urls = [\"{}\", \"{}\"]\ncluster = \"main\"", first.url(), second.url()));
}

#[test]
#[ignore = "needs Docker"]
fn a_cluster_gets_everything_and_a_host_that_was_away_catches_up() {
    let (_turn, cluster) = test_docker::cluster();
    let [first, second] = &cluster.hosts;
    let project = on_cluster(cluster, Sql::Postgres, "shop", &[REPLICATED, ORDER_ID]);
    project.run("dbmigrate apply 0001_initial").ok();
    project.run("clickhouse apply --yes").ok();
    project.run("dbmigrate apply").ok();
    let columns = "SELECT arrayStringConcat(groupArray(name), ' ') FROM system.columns \
                   WHERE database = currentDatabase() AND table = 'view'";
    for host in &cluster.hosts {
        assert_eq!(host.sql(&project.database, columns), "id order_id");
    }
    assert!(project.run("clickhouse repair").ok().len() > 1);

    second.kill();
    project.file("0003_more", "CREATE TABLE more (a UInt8) ENGINE = MergeTree ORDER BY a;");
    project.run("clickhouse apply --yes").refused(&["[host-down]"]);
    project.run("clickhouse apply --yes --leave-behind ch2").ok();
    assert_eq!(first.sql(&project.database, "EXISTS more"), "1");
    for verb in ["status", "check"] {
        let run = project.run(&format!("clickhouse {verb}"));
        assert_eq!(run.code, 1, "not every host could be asked: {run:?}");
        assert!(run.err.contains("not everything could be checked"), "{run:?}");
    }

    second.start();
    configure(cluster, &project);
    // Every run says it until somebody has repaired the host.
    let run = project.run("clickhouse apply --yes");
    assert!(run.code == 0 && run.err.contains("ch2:9000: not up to date since"), "{run:?}");
    let plan = project.run("clickhouse repair --plan --json");
    assert_eq!(plan.code, 0, "{plan:?}");
    let run = project.run("clickhouse repair --yes --json");
    assert_eq!(run.code, 0, "{run:?}");
    assert_eq!(second.sql(&project.database, "EXISTS more"), "1");
    assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
}

/// A frozen machine takes connections and does not answer.
#[test]
#[ignore = "needs Docker"]
fn a_frozen_host_holds_up_neither_the_gate_nor_a_deployment_that_leaves_it_behind() {
    let (_turn, cluster) = test_docker::cluster();
    let [ready, early, deployment] = [(); 3].map(|()| on_cluster(cluster, Sql::Sqlite, "shop", &[REPLICATED]));
    for project in [&ready, &early, &deployment] {
        project.run("dbmigrate apply 0001_initial").ok();
    }
    for project in [&ready, &deployment] {
        project.run("clickhouse apply --yes").ok();
    }
    cluster.hosts[1].freeze();
    let start = Instant::now();
    ready.run("dbmigrate apply").ok();
    assert!(start.elapsed() < Duration::from_secs(40), "{:?}", start.elapsed());
    let run = early.run("dbmigrate apply");
    assert_eq!(run.code, 1, "{run:?}");
    assert!(run.err.contains("0001_view is not applied"), "the host that answers says that it is too early: {run:?}");
    deployment.file("0002_more", "CREATE TABLE more (a UInt8) ENGINE = MergeTree ORDER BY a;");
    let run = deployment.run("clickhouse apply --yes --leave-behind ch2 --json");
    assert_eq!((run.code, run.ran()), (0, vec!["0002_more".to_owned()]), "{run:?}");
}

#[test]
#[ignore = "needs Docker"]
fn a_repair_asks_before_it_deletes_and_says_what_is_left() {
    let (_turn, cluster) = test_docker::cluster();
    let [_, second] = &cluster.hosts;
    let files = [
        ("0001_old", "CREATE TABLE old (a UInt8) ENGINE = MergeTree ORDER BY a;"),
        ("0002_plain", "CREATE TABLE plain (a UInt8) ENGINE = MergeTree ORDER BY a;"),
    ];
    let project = on_cluster(cluster, Sql::Sqlite, "plain", &files);
    let there = |table: &str| second.sql(&project.database, &format!("EXISTS {table}"));
    project.run("clickhouse apply --yes").ok();
    second.kill();
    project.file("0003_gone", "DROP TABLE old;");
    project.run(&format!("clickhouse apply --yes --confirm {} --leave-behind ch2", project.database)).ok();
    cluster.expire_queue();
    second.start();
    configure(cluster, &project);
    assert_eq!(there("old"), "1", "the host has missed it");

    project.run("clickhouse repair --yes").refused(&[&format!("--yes --confirm {}", project.database)]);
    assert_eq!(there("old"), "1");
    let run = project.run(&format!("clickhouse repair --yes --confirm {}", project.database));
    assert_eq!((run.code, there("old").as_str()), (0, "0"), "{run:?}");

    // Somebody has changed this by hand, so it is left to a person.
    second.sql(&project.database, "ALTER TABLE plain ADD COLUMN b UInt8");
    let run = project.run("clickhouse repair --yes --json");
    assert_eq!(run.code, 1, "{run:?}");
    assert_eq!(run.json()["now"]["gaps"][0]["remedy"]["remedy"], "person", "{run:?}");
}

/// A single server needs no `CLUSTER`, and only a cluster behind one address needs `REMOTE`.
#[test]
#[ignore = "needs Docker"]
fn the_documented_rights_are_enough_for_a_cluster() {
    let (_turn, cluster) = test_docker::cluster();
    let mut project = on_cluster(cluster, Sql::Sqlite, "shop", &[REPLICATED, ORDER_ID]);
    project.run("dbmigrate apply 0001_initial").ok();
    let user = format!("m_{}", project.database);
    let mut statements = vec![format!("CREATE USER {user}"), format!("GRANT ALL ON {}.* TO {user}", project.database)];
    for title in ["### Rights", "#### For make", "#### For repair and a full check"] {
        statements.extend(test_docker::rights(title, &user));
    }
    for host in &cluster.hosts {
        for statement in &statements {
            host.sql("default", statement);
        }
    }
    project.env.push(("CLICKHOUSE_USER", user));
    for verb in ["plan", "apply --yes", "make first", "apply --yes", "status", "check", "repair --yes"] {
        project.run(&format!("clickhouse {verb}")).ok();
    }
    project.run("dbmigrate apply").ok();
    project.run(&project.down("0002_order_id")).ok();
    // As behind a load balancer: each host is asked through the one that answers.
    project.configure(&format!("urls = [\"{}\"]\ncluster = \"main\"", cluster.hosts[0].url()));
    for verb in ["plan", "apply --yes", "status", "check"] {
        project.run(&format!("clickhouse {verb}")).ok();
    }
    assert_eq!(project.applied(), ["0001_view", "0002_order_id", "0003_first"]);
}
