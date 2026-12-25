//! Whether the user may do all that a rebuild does. Otherwise a missing right shows half way, with the tables in between.

use std::collections::BTreeSet;

use futures_util::future::join_all;
use keephouse_core::Refusal;
use keephouse_core::sql::Query;

use super::shape::Names;
use crate::action::Name;
use crate::cluster::Cluster;
use crate::cost::ident_of;
use crate::route::label;

/// What ClickHouse asks for each time, and what shows the views and Merge tables of all databases: 26.12 names these to
/// everybody, but keeps their definitions back. What only a crash makes necessary is not here. One host of a shard copies the rows,
/// and nobody knows which one before.
fn needed(names: &Names, replicated: bool) -> Vec<(&'static str, String, String)> {
    let staging = Name { database: Some("keephouse".into()), name: "rebuild_".into() };
    let mut all = Vec::new();
    let mut on = |table: &Name, rights: &[&'static str]| {
        let wide = format!("{}.*", keephouse_core::sql::ident(table.database.as_deref().unwrap_or_default()));
        all.extend(rights.iter().map(|right| (*right, ident_of(table), wide.clone())));
    };
    on(&names.table, &["SELECT", "INSERT", "CREATE TABLE", "DROP TABLE", "ALTER SETTINGS"]);
    on(&names.shadow, &["SELECT", "INSERT", "CREATE TABLE", "DROP TABLE", "ALTER SETTINGS", "ALTER DELETE"]);
    on(&names.old, &["INSERT", "CREATE TABLE"]);
    on(&staging, &["SELECT", "INSERT", "CREATE TABLE", "DROP TABLE"]);
    let everywhere = "*.*";
    for table in [&names.table, &names.old] {
        all.push(("SYSTEM MERGES", ident_of(table), everywhere.into()));
    }
    if replicated {
        all.push(("SYSTEM SYNC REPLICA", ident_of(&names.table), everywhere.into()));
        all.push(("SYSTEM SYNC REPLICA", ident_of(&names.shadow), everywhere.into()));
        all.push(("SYSTEM RESTART REPLICA", ident_of(&names.old), everywhere.into()));
    }
    for right in ["SYSTEM FLUSH ASYNC INSERT QUEUE", "SHOW TABLES", "SHOW COLUMNS"] {
        all.push((right, everywhere.into(), everywhere.into()));
    }
    all
}

/// The rights that the user lacks on some host. A host that does not say it is passed over: then the statement itself
/// shows it.
pub(super) async fn missing(cluster: &Cluster, names: &Names, replicated: bool) -> Option<Refusal> {
    let needed = needed(names, replicated);
    let lacks = async |host: usize, rights: String| {
        let answer = cluster.ask_host(host, &Query::new(format!("CHECK GRANT {rights}"))).await;
        answer.is_ok_and(|rows| rows.rows.first().and_then(|row| row.first()).is_some_and(|v| v == 0 || v == "0"))
    };
    let of_host = join_all((0..cluster.hosts().len()).map(async |host| {
        let all: Vec<String> = needed.iter().map(|(right, table, _)| format!("{right} ON {table}")).collect();
        let mut found = BTreeSet::new();
        if lacks(host, all.join(", ")).await {
            for (one, (right, _, wide)) in all.into_iter().zip(&needed) {
                if lacks(host, one).await {
                    found.insert(format!("{right} ON {wide}"));
                }
            }
        }
        found
    }))
    .await;
    let named = of_host.iter().enumerate().filter(|(_, rights)| !rights.is_empty()).map(|(host, rights)| {
        let rights: Vec<&str> = rights.iter().map(String::as_str).collect();
        format!("on {}: {}", label(&cluster.hosts()[host]), rights.join(", "))
    });
    let named: Vec<String> = named.collect();
    (!named.is_empty()).then(|| {
        let reason = format!("a rebuild needs rights that the user does not have {}", named.join("; "));
        Refusal::new("missing-right", reason).with_fix("Give the user the grants for a rebuild in docs/migrations.md")
    })
}
