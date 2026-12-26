//! Servers of other kinds: with TLS, and as a cluster.

use cot::config::ProjectConfig;
use cot_keephouse::test::TestClickHouse;
use serde_json::json;
use test_docker::Cluster;

use crate::project::{BOTH, ORDER_ID, Project, Sql, VIEW, block_on};

#[test]
#[ignore = "needs Docker"]
fn a_private_certificate_is_trusted_by_the_commands_and_the_handlers() {
    let hit = ("0001_hit", "CREATE TABLE hit (id UInt64) ENGINE = MergeTree ORDER BY id;");
    let project = Project::new(Sql::Sqlite, "", &[hit]);
    std::fs::write(project.folder.path().join("ca.pem"), test_docker::ca()).unwrap();
    let url = project.clickhouse.https();
    project.configure(&format!("urls = [\"{url}\"]"));
    let run = project.run("clickhouse apply --yes");
    assert_eq!(run.code, 1, "nobody vouches for the certificate: {run:?}");

    project.configure(&format!("urls = [\"{url}\"]\nca_file = \"ca.pem\""));
    project.run("clickhouse apply --yes").ok();
    let running = project.serve().unwrap_or_else(|done| panic!("{done:?}"));
    assert!(running.get().ends_with("0 hits"), "{}", running.get());
}

/// `view` on every replica.
const REPLICATED: (&str, &str) = (
    VIEW.0,
    "CREATE TABLE view (id UInt64) ENGINE = ReplicatedMergeTree('/t/{database}/view', '{replica}') ORDER BY id;\n\
     -- down\nDROP TABLE view SYNC;",
);

fn on_cluster(cluster: &'static Cluster, sql: Sql, apps: &'static str, files: &[(&str, &str)]) -> Project {
    let [first, _] = &cluster.hosts;
    let database = test_docker::unique("db").replace('-', "_");
    first.sql("default", &format!("CREATE DATABASE {database} ON CLUSTER main"));
    let project = Project::on(first, database, sql, apps, files);
    configure(cluster, &project);
    project
}

/// Docker gives a host another port each time it starts.
fn configure(cluster: &Cluster, project: &Project) {
    let [first, second] = &cluster.hosts;
    project.configure(&format!("urls = [\"{}\", \"{}\"]\ncluster = \"main\"", first.url(), second.url()));
}

fn columns(cluster: &Cluster, project: &Project) -> [String; 2] {
    let sql = "SELECT arrayStringConcat(groupArray(name), ' ') FROM system.columns \
               WHERE database = currentDatabase() AND table = 'view'";
    cluster.hosts.each_ref().map(|host| host.sql(&project.database, sql))
}

#[test]
#[ignore = "needs Docker"]
fn a_cluster_gets_everything_and_a_host_that_was_away_catches_up() {
    let (_turn, cluster) = test_docker::cluster();
    let [first, second] = &cluster.hosts;
    let project = on_cluster(cluster, Sql::Postgres, "shop", &[REPLICATED, ORDER_ID]);
    project.run("clickhouse apply --with-cot --yes").ok();
    assert_eq!(columns(cluster, &project), ["id order_id", "id order_id"]);
    assert!(project.run("clickhouse repair").ok().len() > 1);

    second.kill();
    project.file("0003_more", "CREATE TABLE more (a UInt8) ENGINE = MergeTree ORDER BY a;");
    let run = project.run("clickhouse apply --with-cot --yes");
    assert_eq!(run.code, 65, "{run:?}");
    assert!(run.err.contains("[host-down]"), "{run:?}");
    project.run("clickhouse apply --with-cot --yes --leave-behind ch2").ok();
    assert_eq!(first.sql(&project.database, "EXISTS more"), "1");
    assert_eq!(project.run("clickhouse status").code, 1, "not every host could be asked");
    assert_eq!(project.run("clickhouse check").code, 1);

    second.start();
    configure(cluster, &project);
    // Every run says it until somebody has repaired the host.
    let run = project.run("clickhouse apply --with-cot --yes");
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
fn a_frozen_host_holds_up_neither_a_server_nor_a_deployment_that_leaves_it_behind() {
    let (_turn, cluster) = test_docker::cluster();
    let [server, deployment, early] = [(); 3].map(|()| on_cluster(cluster, Sql::Sqlite, "shop", &[REPLICATED]));
    for project in [&server, &deployment] {
        project.run("clickhouse apply 0001_view --yes").ok();
    }
    cluster.hosts[1].freeze();
    if let Err(run) = server.serve() {
        panic!("{run:?}");
    }
    assert_eq!(server.ledger().len(), 2);
    let run = early.serve().err().expect("the host that answers says that it is too early");
    assert!(run.err.contains("0001_view is not applied"), "{run:?}");
    deployment.file("0002_more", "CREATE TABLE more (a UInt8) ENGINE = MergeTree ORDER BY a;");
    let run = deployment.run("clickhouse apply --with-cot --yes --leave-behind ch2 --json");
    let all = ["cot:shop:m_0001_initial", "cot:shop:m_0002_report", "0002_more"];
    assert_eq!((run.code, run.ran()), (0, all.map(str::to_owned).to_vec()), "{run:?}");
    assert_eq!(deployment.ledger(), &all[..2]);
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
    let project = on_cluster(cluster, Sql::Sqlite, "", &files);
    let there = |table: &str| second.sql(&project.database, &format!("EXISTS {table}"));
    project.run("clickhouse apply --yes").ok();
    second.kill();
    project.file("0003_gone", "DROP TABLE old;");
    project.run(&format!("clickhouse apply --yes --confirm {} --leave-behind ch2", project.database)).ok();
    cluster.expire_queue();
    second.start();
    configure(cluster, &project);
    assert_eq!(there("old"), "1", "the host has missed it");

    let run = project.run("clickhouse repair --yes");
    assert_eq!(run.code, 65, "{run:?}");
    assert!(run.err.contains(&format!("--yes --confirm {}", project.database)), "{run:?}");
    assert_eq!(there("old"), "1");
    let run = project.run(&format!("clickhouse repair --yes --confirm {}", project.database));
    assert_eq!((run.code, there("old").as_str()), (0, "0"), "{run:?}");

    // Somebody has changed this by hand, so it is left to a person.
    second.sql(&project.database, "ALTER TABLE plain ADD COLUMN b UInt8");
    let run = project.run("clickhouse repair --yes --json");
    assert_eq!(run.code, 1, "{run:?}");
    assert_eq!(run.json()["now"]["gaps"][0]["remedy"]["remedy"], "person", "{run:?}");
}

/// What `TestClickHouse` leaves, by the name of its database.
fn left(cluster: &Cluster, project: &Project) -> Vec<String> {
    let sql = format!("SELECT name FROM system.databases WHERE name LIKE 'test\\\\_{}%'", project.database);
    cluster.hosts.iter().map(|host| host.sql("default", &sql)).collect()
}

#[test]
#[ignore = "needs Docker"]
fn a_test_has_a_database_on_every_host_and_leaves_nothing() {
    let (_turn, cluster) = test_docker::cluster();
    let project = on_cluster(cluster, BOTH[0], "", &[REPLICATED]);
    let [first, second] = &cluster.hosts;
    let config = ProjectConfig::from_toml(&format!(
        "[clickhouse]\nurls = [\"{}\", \"{}\"]\ncluster = \"main\"\ndatabase = \"{}\"\nmigrations = {:?}",
        first.url(),
        second.url(),
        project.database,
        project.folder.path().join("clickhouse"),
    ))
    .unwrap();
    let mut changed = config.clone();
    let clickhouse = block_on(TestClickHouse::new(&mut changed)).unwrap();
    let database = changed.extra["clickhouse"]["database"].as_str().unwrap().to_owned();
    assert_eq!(left(cluster, &project), [database.as_str(), database.as_str()]);
    for host in &cluster.hosts {
        assert_eq!(host.sql(&database, "EXISTS TABLE view"), "1");
    }
    block_on(clickhouse.cleanup()).unwrap();
    assert_eq!(left(cluster, &project), ["", ""]);
    let last = format!(
        "SELECT argMax(event, seq) FROM keephouse.migrations WHERE scope = '{database}' AND event != 'released'"
    );
    assert_eq!(first.sql("default", &last), "forgotten");

    project.file("0002_wrong", "CREATE TABLE wrong (a UInt8) ENGINE = MergeTree ORDER BY nothing;");
    let mut changed = config.clone();
    let error = block_on(TestClickHouse::new(&mut changed)).unwrap_err().to_string();
    assert!(error.contains("0002_wrong"), "{error}");
    assert_eq!(left(cluster, &project), ["", ""], "whoever gets an error has nothing to clean up with");
    assert_eq!(json!(changed.extra), json!(config.extra));
}

/// A single server needs no `CLUSTER`, and only a cluster behind one address needs `REMOTE`.
#[test]
#[ignore = "needs Docker"]
fn the_documented_rights_are_enough_for_a_cluster() {
    let (_turn, cluster) = test_docker::cluster();
    let mut project = on_cluster(cluster, Sql::Sqlite, "shop", &[REPLICATED, ORDER_ID]);
    let user = format!("m_{}", project.database);
    let mut statements = vec![format!("CREATE USER {user}"), format!("GRANT ALL ON {}.* TO {user}", project.database)];
    for title in ["### Rights", "#### For make", "#### For repair and a full check"] {
        statements.extend(test_docker::rights(title, &user));
    }
    for statement in &statements {
        cluster.hosts.iter().for_each(|host| {
            host.sql("default", statement);
        });
    }
    project.env.push(("CLICKHOUSE_USER", user));
    for verb in ["apply --with-cot --yes", "make first", "apply --yes", "status", "check", "repair --yes"] {
        project.run(&format!("clickhouse {verb}")).ok();
    }
    assert_eq!(columns(cluster, &project), ["id order_id", "id order_id"]);
    project.run(&project.down("0002_order_id")).ok();
    // As behind a load balancer: each host is asked through the one that answers.
    project.configure(&format!("urls = [\"{}\"]\ncluster = \"main\"", cluster.hosts[0].url()));
    for verb in ["plan", "apply --yes", "status", "check"] {
        project.run(&format!("clickhouse {verb}")).ok();
    }
    assert_eq!(columns(cluster, &project), ["id order_id", "id order_id"]);
}
