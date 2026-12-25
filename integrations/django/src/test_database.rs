//! Databases for the tests of a project.

use keephouse_core::sql::{Query, ident, literal};
use keephouse_core::{Refusal, Result};
use keephouse_migrate::cluster::Target;
use serde::Deserialize;

use crate::verbs::Server;

/// Says that a database may be dropped without a question.
const MARK: &str = "Made by django-keephouse for tests, which drop it again";

#[derive(Deserialize)]
struct Database {
    comment: String,
}

pub(crate) async fn create(server: &Server) -> Result<()> {
    let end = format!(" COMMENT {}", literal(MARK));
    tell(&server.target(false)?, "CREATE DATABASE", &server.database, &end).await
}

/// # Errors
/// [`keephouse_core::Error::Refused`] when it is there, and not one of ours.
pub(crate) async fn remove(server: &Server) -> Result<()> {
    let target = server.target(false)?;
    let name = &server.database;
    let look = Query::new(format!("SELECT comment FROM system.databases WHERE name = {}", literal(name)));
    let mut is_there = false;
    for node in &target.nodes {
        for database in target.sql.query(node, &look).await?.decode::<Database>()? {
            is_there = true;
            if database.comment != MARK {
                let reason = format!("the database {name} on {} was not made by django-keephouse for tests", node.name);
                let fix = "Drop it yourself, or let KEEPHOUSE[\"TEST_DATABASE\"] name another one";
                return Err(Refusal::new("not-a-test-database", reason).with_fix(fix).into());
            }
        }
    }
    if is_there { tell(&target, "DROP DATABASE IF EXISTS", name, " SYNC").await } else { Ok(()) }
}

/// On every host.
async fn tell(target: &Target, what: &str, name: &str, end: &str) -> Result<()> {
    let cluster = target.cluster.as_ref().map_or_else(String::new, |name| format!(" ON CLUSTER {}", literal(name)));
    let sql = format!("{what} {}{cluster}{end}", ident(name));
    target.sql.execute(&target.nodes[0], &Query::new(sql)).await
}
