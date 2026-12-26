//! Servers of other kinds: with TLS, and as a cluster.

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

/// A single server needs no `CLUSTER`, and only a cluster behind one address needs `REMOTE`.
#[test]
#[ignore = "needs Docker"]
fn the_documented_rights_are_enough_for_a_cluster() {
    let (_turn, cluster) = test_docker::cluster();
    let [first, second] = &cluster.hosts;
    let database = test_docker::unique("db").replace('-', "_");
    first.sql("default", &format!("CREATE DATABASE {database} ON CLUSTER main"));
    let view =
        "CREATE TABLE view (id UInt64) ENGINE = ReplicatedMergeTree('/t/{database}/view', '{replica}') ORDER BY id;";
    let mut project = Project::on(first, database, Sql::Sqlite, &["shop"], &[(VIEW.0, view), ORDER_ID]);
    project.configure(&format!("urls = [\"{}\", \"{}\"]\ncluster = \"main\"", first.url(), second.url()));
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
    project.configure(&format!("urls = [\"{}\"]\ncluster = \"main\"", first.url()));
    for verb in ["plan", "apply --yes", "status", "check"] {
        project.run(&format!("clickhouse {verb}")).ok();
    }
    assert_eq!(project.applied(), ["0001_view", "0002_order_id", "0003_first"]);
}
