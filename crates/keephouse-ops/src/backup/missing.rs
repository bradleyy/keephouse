//! What a backup does not have, as far as the cluster can tell.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::plan::OpCx;
use keephouse_core::sql::{Query, ident};
use keephouse_core::text::brief;
use keephouse_core::{Node, NodeState, Result};
use keephouse_schema::{Difference, Inventory, Key, Kind, Secrets, diff};
use keephouse_server::system;
use serde::Deserialize;

use super::catalogue::Backup;
use super::create::databases;
use super::store::{Item, Start, Store};
use crate::observe::keeps_rows_alone;

/// Rows for other shards that a server could not pass on.
pub(super) const STUCK: &str = "SELECT database, table FROM system.distribution_queue
    WHERE data_files > 0 AND (is_blocked OR error_count > 0) OR broken_data_files > 0 ORDER BY database, table";

/// Tables with parts that somebody has detached, or that ClickHouse has put aside because it did not
/// know what to do with them. Copies of other parts are left out.
pub(super) const DETACHED_PARTS: &str = "SELECT DISTINCT database, table FROM system.detached_parts
    WHERE ifNull(reason, '') NOT IN ('ignored', 'covered-by-broken', 'merge-not-byte-identical',
        'mutate-not-byte-identical', 'attaching', 'deleting', 'delete_tmp', 'tmp-fetch') ORDER BY database, table";

/// The newest version of ClickHouse in the cluster, and what is not in the backup, one sentence each.
/// `starts` has for each shard what was known when its backup began.
pub(super) async fn missing(
    cx: &OpCx,
    store: &Store<'_>,
    backup: &Backup,
    starts: &BTreeMap<String, Start>,
) -> Result<(String, Vec<String>)> {
    let begun = backup.covers().unwrap_or(backup.finished);
    let since_begin = u64::try_from(backup.finished.duration_since(begun).as_secs()).unwrap_or_default();
    let mut notes = Vec::new();
    let mut versions = BTreeSet::new();
    let topology = cx.cloud.topology(&cx.cluster).await?;
    for (shard, nodes) in topology.shards() {
        let Some(entry) = backup.shard(shard) else { continue };
        let items = store.contents(&backup.folder(entry)).await?;
        let mut asked = Vec::new();
        for node in nodes {
            if node.state != NodeState::Running {
                notes.push(format!("{} was {:?}: what only it has is not in the backup", node.name, node.state));
                continue;
            }
            match Seen::on(cx, node).await {
                Ok(seen) => asked.push((node, seen)),
                Err(error) => notes.push(format!(
                    "{} could not be asked, so what only it has is not in the backup: {}",
                    node.name,
                    brief(error)
                )),
            }
        }
        for (_, seen) in &asked {
            versions.insert((version(&seen.server.version), seen.server.version.clone()));
        }
        let start = starts.get(shard);
        match start {
            Some(start) => notes.extend(start.notes.iter().cloned()),
            None => notes.push(format!(
                "nothing says how the backup of shard {shard} began, so rows that waited on a server may not be in it"
            )),
        }
        // Of two servers with rows in the same local table, at least one is not in the backup.
        let maker = start.map(|start| start.server.as_str());
        notes.extend(asked.iter().flat_map(|(node, seen)| seen.notes(&node.name, maker, since_begin)));
        notes.extend(unsaved(&asked, &items));
        notes.extend(differences(asked.into_iter().map(|(_, seen)| seen.inventory).collect(), shard, maker));
    }
    notes.sort();
    notes.dedup();
    Ok((versions.pop_last().map(|(_, text)| text).unwrap_or_default(), limited(notes)))
}

/// What one server has that may not be in the backup.
struct Seen {
    server: system::Server,
    inventory: Inventory,
    own_rows: Vec<String>,
    stuck: Vec<String>,
    detached_parts: Vec<String>,
    left_out: Vec<(String, String)>,
}

impl Seen {
    async fn on(cx: &OpCx, node: &Node) -> Result<Self> {
        #[derive(Deserialize)]
        struct Name {
            database: String,
            table: String,
        }
        let sql = cx.sql.as_ref();
        let names = async |statement: &str| {
            let rows = sql.query(node, &Query::new(statement)).await?.decode::<Name>()?;
            Ok(rows.into_iter().map(|t| format!("{}.{}", t.database, t.table)).collect::<Vec<_>>())
        };
        let (server, tables, databases, inventory, stuck, detached_parts) = tokio::try_join!(
            system::server(sql, node),
            system::tables(sql, node),
            databases(cx, node),
            Inventory::read(sql, node, Secrets::Send),
            names(STUCK),
            names(DETACHED_PARTS)
        )?;
        // The rows on their way to another table were looked at before the backup.
        let own = tables.iter().filter(|t| keeps_rows_alone(t));
        let own_rows: BTreeSet<_> = own.map(|t| format!("{}.{}", t.database, owner(&tables, t))).collect();
        let own_rows = own_rows.into_iter().collect();
        Ok(Self { server, inventory, own_rows, stuck, detached_parts, left_out: databases.left_out })
    }

    fn notes(&self, name: &str, maker: Option<&str>, since_begin: u64) -> Vec<String> {
        let mut notes = Vec::new();
        if self.server.uptime_secs < since_begin {
            notes.push(format!(
                "{name} was started during the backup: rows that it had accepted for other servers may be missing"
            ));
        }
        let own_rows: &[_] = if maker == Some(name) { &[] } else { &self.own_rows };
        let detached: Vec<_> = self.inventory.detached.iter().map(|t| format!("{}.{}", database(t), t.name)).collect();
        for (what, names) in [
            (format!("rows that only {name} has are not in the backup"), own_rows),
            (format!("{name} could not pass on rows for other servers"), &self.stuck),
            (format!("detached tables on {name} are not in the backup"), &detached),
            (format!("detached parts on {name} are not in the backup"), &self.detached_parts),
        ] {
            if !names.is_empty() {
                notes.push(format!("{what}: {}", few(names)));
            }
        }
        for (name, engine) in &self.left_out {
            notes.push(format!("database {name} is not in the backup, because it only shows a {engine}"));
        }
        notes
    }
}

fn database(key: &Key) -> &str {
    key.database.as_deref().unwrap_or_default()
}

/// What is there now and not in the backup of its shard. `BACKUP` leaves some things out without a word,
/// such as tables whose name looks like that of a hidden table, and what a version cannot save.
fn unsaved(asked: &[(&Node, Seen)], items: &[Item]) -> Vec<String> {
    // Of the tables of ClickHouse itself, only their rows count.
    let saved = items.iter().filter(|item| item.database != "system" || item.has_data);
    let saved: BTreeSet<_> = saved.map(|item| (item.database.as_str(), item.name.as_str())).collect();
    let is_saved = |key: &Key| {
        saved.contains(&match key.kind {
            Kind::Resource => ("system", "resources"),
            Kind::Workload => ("system", "workloads"),
            Kind::NamedCollection => ("system", "named_collections"),
            Kind::Handler => ("system", "handlers"),
            // The parts of a time series are `name (part)`.
            Kind::InnerTable => (database(key), key.name.split(" (").next().unwrap_or_default()),
            Kind::Table | Kind::Dictionary | Kind::View | Kind::MaterializedView => (database(key), &key.name),
            // Those are in one table for all of them. What it lacks is found by comparing the servers.
            _ => return true,
        })
    };
    let mut unsaved: BTreeMap<&Key, Vec<String>> = BTreeMap::new();
    for (node, seen) in asked {
        for object in seen.inventory.objects.iter().filter(|object| !is_saved(&object.key)) {
            unsaved.entry(&object.key).or_default().push(node.name.clone());
        }
    }
    let has_collections = unsaved.keys().any(|key| key.kind == Kind::NamedCollection);
    let by_servers = grouped(unsaved.into_iter().map(|(key, nodes)| (nodes, key.to_string())));
    let notes = by_servers.map(|(nodes, what)| format!("not in the backup, but on {nodes}: {}", few(&what)));
    let why = has_collections.then(|| {
        "ClickHouse saves named collections since 26.11, and only for a user with the grant SHOW NAMED COLLECTIONS SECRETS"
            .to_owned()
    });
    notes.chain(why).collect()
}

/// What only servers have that did not make the backup, such as a user that was created on one of them.
fn differences(mut inventories: Vec<Inventory>, shard: &str, maker: Option<&str>) -> Vec<String> {
    if inventories.len() < 2 {
        return vec![];
    }
    let Some(at) = inventories.iter().position(|i| Some(i.node.as_str()) == maker) else {
        return vec![format!(
            "the server that made the backup of shard {shard} could not be asked, so it is not known whether it had \
             every user and right"
        )];
    };
    inventories.swap(0, at);
    let maker = inventories[0].node.clone();
    let (mut lacks, mut differ, mut apart) = (Vec::new(), Vec::new(), Vec::new());
    for drift in diff(&inventories).drift {
        let is_table = (Kind::Database..=Kind::InnerTable).contains(&drift.key.kind);
        match drift.difference {
            Difference::Missing { present_on: on, .. } | Difference::Extra { on } => {
                if !is_table && !on.contains(&maker) {
                    lacks.push((on, drift.key.to_string()));
                }
            }
            Difference::Definition { .. } => differ.push(drift.key.to_string()),
            Difference::SeparateReplicaSets { .. } => apart.push(drift.key.to_string()),
            _ => {}
        }
    }
    let mut notes: Vec<_> = grouped(lacks)
        .map(|(on, what)| format!("{maker} made the backup, and only {on} has: {}", few(&what)))
        .collect();
    if !differ.is_empty() {
        let what = few(&differ);
        notes
            .push(format!("not the same on every server of shard {shard}, and the backup has that of {maker}: {what}"));
    }
    if !apart.is_empty() {
        let what = few(&apart);
        notes.push(format!(
            "the servers of shard {shard} do not share the rows, and the backup has those of {maker}: {what}"
        ));
    }
    notes
}

/// The same for several names, by the servers that they are on.
fn grouped(names: impl IntoIterator<Item = (Vec<String>, String)>) -> impl Iterator<Item = (String, Vec<String>)> {
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (servers, name) in names {
        groups.entry(servers.join(", ")).or_default().push(name);
    }
    groups.into_iter()
}

/// The materialized view that keeps its rows in this table, or the table itself.
pub(super) fn owner<'a>(tables: &'a [system::Table], table: &'a system::Table) -> &'a str {
    let view = table.name.strip_prefix(".inner_id.").and_then(|uuid| {
        tables.iter().find(|view| view.uuid == uuid && view.database == table.database).map(|view| view.name.as_str())
    });
    view.unwrap_or_else(|| table.name.strip_prefix(".inner.").unwrap_or(&table.name))
}

pub(super) fn version(text: &str) -> Vec<u32> {
    text.split(['.', '-']).map_while(|number| number.parse().ok()).collect()
}

pub(super) fn table(database: &str, name: &str) -> String {
    format!("{}.{}", ident(database), ident(name))
}

pub(super) fn few(names: &[String]) -> String {
    const SHOWN: usize = 5;
    let more = names.len().saturating_sub(SHOWN);
    let shown = names.iter().take(SHOWN).cloned().collect::<Vec<_>>().join(", ");
    if more == 0 { shown } else { format!("{shown} and {more} more") }
}

/// An answer of a server is cut when it is too long, and then nobody could read the entry.
fn limited(notes: Vec<String>) -> Vec<String> {
    const MOST: usize = 25;
    let mut notes: Vec<String> = notes.into_iter().map(|note| note.chars().take(500).collect()).collect();
    if notes.len() > MOST {
        let more = notes.len() - MOST;
        notes.truncate(MOST);
        notes.push(format!("{more} more things are not in the backup"));
    }
    notes
}
