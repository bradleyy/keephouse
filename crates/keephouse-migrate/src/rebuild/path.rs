//! Paths in Keeper. Two tables cannot have the same one, and a table that is dropped without SYNC keeps its own for some
//! minutes.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::sql::Query;
use keephouse_core::{Error, Refusal, Result};
use keephouse_sql::Tokens;

use super::look;
use crate::action::Name;
use crate::cluster::{Cluster, Look, Sight};
use crate::cost::{Scan, ident_of};
use crate::route::label;

/// Macros may stand in macros.
const DEPTH: usize = 10;

/// The path that the new table would have, and that is not free.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Taken {
    path: String,
    /// The table that has it, and a host that knows so. `None` for one that is gone.
    holder: Option<(Name, String)>,
    /// With another name for the new table it would be another path.
    pub by_name: bool,
}

impl Taken {
    pub fn refusal(&self, table: &Name) -> Refusal {
        let Self { path, holder, .. } = self;
        let other = "give the new table another path: one with {uuid} in it, or none at all";
        match holder {
            Some((holder, _)) if holder == table => Refusal::new(
                "same-path",
                format!("the old table is at {path} in Keeper, and the new one would be there too"),
            )
            .with_fix(format!("Two tables cannot share a path, so {other}")),
            Some((holder, host)) => {
                let reason = format!("{holder} on {host} is at {path} in Keeper, where the new table would be");
                Refusal::new("same-path", reason).with_fix(format!(
                    "If nobody needs it, run DROP TABLE {} SYNC on every host. Or {other}",
                    ident_of(holder)
                ))
            }
            None => {
                let reason = format!(
                    "Keeper still has a table at {path}, where the new one would be, and no host has that table"
                );
                Refusal::new("same-path", reason).with_fix(format!(
                    "A server needs about 8 minutes to forget a table that was dropped without SYNC. Run this again then. \
                     If that does not help, {other}"
                ))
            }
        }
    }
}

/// The path that a table of the family Replicated gets, if its definition or the default of the server says so. `None`
/// when no other table can have it, or nobody can tell.
fn expand(written: &str, name: &Name, macros: &BTreeMap<&str, &str>) -> Option<String> {
    let mut path = written.to_owned();
    for _ in 0..DEPTH {
        if !path.contains('{') {
            break;
        }
        path = path.replace("{database}", name.database.as_deref().unwrap_or_default()).replace("{table}", &name.name);
        for (name, value) in macros {
            path = path.replace(&format!("{{{name}}}"), value);
        }
    }
    (!path.contains('{')).then(|| tidy(&path))
}

/// As the server writes it.
fn tidy(path: &str) -> String {
    let path = path.strip_prefix("default:").unwrap_or(path).trim_end_matches('/');
    if path.starts_with('/') || path.contains(":/") { path.to_owned() } else { format!("/{path}") }
}

/// The path as the file has it. `Some(None)` when it leaves that to the server.
fn written(sql: &str) -> Option<Option<String>> {
    let (engine, arguments) = Scan::new(sql).engine()?;
    engine.starts_with("Replicated").then(|| arguments.first().and_then(|first| Tokens::of(first).string(0)))
}

fn look() -> Look {
    Look::default()
        .select("SELECT 'macro', macro, substitution FROM system.macros")
        .select("SELECT 'default', '', value FROM system.server_settings WHERE name = 'default_replica_path'")
        .select(
            "SELECT 'path', concat(if(zookeeper_name IN ('', 'default'), '', concat(zookeeper_name, ':')), zookeeper_path), \
             toJSONString((database, table)) FROM system.replicas",
        )
}

fn path_on(sight: &Sight, written: Option<&str>, name: &Name) -> Option<String> {
    let macros = sight.of("macro").collect();
    expand(written.or_else(|| sight.of("default").next().map(|(_, value)| value))?, name, &macros)
}

/// Whether the new table cannot have the path that `sql` gives it under this name. `goes`: a table will be gone by then.
pub(crate) async fn taken(
    cluster: &Cluster,
    sql: &str,
    name: &Name,
    goes: impl Fn(&Name) -> bool,
) -> Result<Option<Taken>> {
    let Some(written) = written(sql) else { return Ok(None) };
    let sights = look::answers(cluster, &look()).await.map_err(|why| Error::Other(why.into()))?;
    let mut asked = BTreeSet::new();
    for sight in &sights {
        let Some(path) = path_on(sight, written.as_deref(), name) else { continue };
        if !asked.insert(path.clone()) {
            continue;
        }
        let other = Name { name: format!("{}_", name.name), ..name.clone() };
        let by_name = path_on(sight, written.as_deref(), &other).as_ref() != Some(&path);
        let mut holders = Vec::new();
        for (host, sight) in cluster.hosts().iter().zip(&sights) {
            for (at, (database, name)) in sight.json::<(String, String)>("path")? {
                if tidy(&at) == path {
                    holders.push((Name { database: Some(database), name }, label(host)));
                }
            }
        }
        let is_gone = holders.is_empty() && keeper_has(cluster, &path).await;
        let holder = holders.into_iter().find(|(table, _)| !goes(table));
        if is_gone || holder.is_some() {
            return Ok(Some(Taken { path, holder, by_name }));
        }
    }
    Ok(None)
}

/// Whether Keeper has replicas of a table at this path. If it does not say, CREATE TABLE will.
async fn keeper_has(cluster: &Cluster, path: &str) -> bool {
    if !cluster.keeper || path.contains(":/") {
        return false;
    }
    let query = Query::new("SELECT name FROM system.zookeeper WHERE path = {path:String} LIMIT 1")
        .param("path", format!("{path}/replicas"));
    // An error may just mean that there is no such path.
    cluster.ask(&query).await.is_ok_and(|rows| !rows.rows.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name() -> Name {
        Name { database: Some("shop".into()), name: "t__rebuild_1".into() }
    }

    #[test]
    fn a_path_is_known_when_nothing_in_it_is_open() {
        let macros = BTreeMap::from([("shard", "01"), ("layer", "a{shard}")]);
        for (path, expected) in [
            ("/t/{shard}/b", Some("/t/01/b")),
            ("t/{layer}/{database}/{table}/", Some("/t/a01/shop/t__rebuild_1")),
            ("default:/t", Some("/t")),
            ("aux:/t/{shard}", Some("aux:/t/01")),
            // No other table has it.
            ("/t/{uuid}/{shard}", None),
            ("/t/{unknown}", None),
        ] {
            assert_eq!(expand(path, &name(), &macros).as_deref(), expected, "{path}");
        }
        assert_eq!(expand("{a}", &name(), &[("a", "{a}")].into()), None);
    }

    #[test]
    fn the_file_may_leave_the_path_to_the_server() {
        let of = |engine: &str| written(&format!("CREATE TABLE t (a UInt8) ENGINE = {engine} ORDER BY a"));
        assert_eq!(of("ReplicatedMergeTree('/t/it\\'s', '{replica}')"), Some(Some("/t/it's".into())));
        assert_eq!(of("ReplicatedReplacingMergeTree(a)"), Some(None));
        assert_eq!(of("ReplicatedMergeTree"), Some(None));
        assert_eq!(of("MergeTree"), None);
    }

    #[test]
    fn a_taken_path_says_what_to_do() {
        let table = Name { database: Some("shop".into()), name: "t".into() };
        let text = |holder: Option<&str>| {
            let holder = holder.map(|name| (Name { name: name.into(), ..table.clone() }, "ch1:9000".to_owned()));
            Taken { path: "/p".into(), holder, by_name: false }.refusal(&table).to_string()
        };
        assert!(text(Some("t")).contains("the old table is at /p"));
        assert!(text(Some("t__before_1")).contains("run DROP TABLE `shop`.`t__before_1` SYNC on every host"));
        assert!(text(None).contains("8 minutes"));
    }
}
