//! Answers for the queries of `keephouse_server::system`, where the model holds the facts.
//!
//! Each pattern fixes the tables, filters and order of a query and leaves out the expressions, whose
//! results are computed here. `tests/docker.rs` runs the real functions over the simulator and over a
//! real server, and compares. The other queries there (disks, mutations, processes and so on) are
//! about things that the model does not have; a test answers them with `SimCluster::on_sql`.

use std::collections::BTreeMap;

use keephouse_core::error::Result;
use keephouse_core::sql::Rows;
use serde_json::{Value, json};

use crate::builtin::{cluster_members, replicas_seen, replicated};
use crate::respond::{Ask, matches};
use crate::state::{Replica, Table};

const SERVER: &str = "SELECT hostName() AS host_name, version() AS version, toString(serverUUID()) AS uuid, \
    uptime() AS uptime_secs";
const GRANT: &str = "CHECK GRANT SHOW TABLES, SHOW COLUMNS ON *.*, SELECT ON system.*";
/// Stands before one `SELECT 1 FROM system.x` for each table. The plan shows what the server hides from this user.
const PLAN: &str = "EXPLAIN PLAN json = 1, optimize = 0, description = 0 ";
const UNION: &str = " UNION ALL ";

/// Each query with the table it reads. The first two read none and stand for themselves.
const QUERIES: [(&str, &str); 9] = [
    (SERVER, SERVER),
    (GRANT, GRANT),
    ("system.asynchronous_loader", "SELECT countIf(...) AS waiting, ... FROM system.asynchronous_loader AS l"),
    ("system.replicas", "SELECT r.database AS database, ... FROM system.replicas AS r ORDER BY database, table"),
    (
        "system.replication_queue",
        "SELECT database, table, type AS kind, count() AS entries, ... FROM system.replication_queue AS q \
         GROUP BY database, table, kind ORDER BY database, table, kind",
    ),
    (
        "system.tables",
        "SELECT database, name, toString(t.uuid) AS uuid, ... FROM system.tables AS t WHERE NOT is_temporary \
         AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY database, name",
    ),
    (
        "system.parts",
        "SELECT database, table, count() AS partitions, ... FROM ( SELECT database, table, partition_id, ... \
         FROM system.parts AS s WHERE active GROUP BY database, table, partition_id ) AS p \
         GROUP BY database, table ORDER BY database, table",
    ),
    (
        "system.clusters",
        "SELECT cluster, shard_num, replica_num, ... FROM system.clusters AS c ORDER BY cluster, shard_num, replica_num",
    ),
    ("system.zookeeper_connection", "SELECT name, host, port, ... FROM system.zookeeper_connection AS z ORDER BY name"),
];

/// The table that this query reads. `None` when it is another statement.
pub(crate) fn table_of(sql: &str) -> Option<&'static str> {
    if let Some(reads) = sql.strip_prefix(PLAN) {
        let name = |text: &str| text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        let whole = |read: &str| read.strip_prefix("SELECT 1 FROM system.").is_some_and(name);
        return reads.split(UNION).all(whole).then_some(PLAN);
    }
    QUERIES.into_iter().find(|(_, pattern)| matches(pattern, sql)).map(|(table, _)| table)
}

/// Answer the query that reads `table`.
pub(crate) fn answer(ask: &Ask, table: &str, sql: &str) -> Result<Rows> {
    Ok(match table {
        // A server answers here only when it has loaded its tables.
        "system.asynchronous_loader" => rows(["waiting", "failed", "failures"], [[json!(0), json!(0), json!([])]]),
        "system.replicas" => replicas(ask),
        "system.replication_queue" => queue(ask),
        "system.tables" => tables(ask),
        "system.parts" => parts(ask),
        "system.clusters" => clusters(ask),
        "system.zookeeper_connection" => keeper(ask)?,
        GRANT => rows(["result"], [[json!(1)]]),
        PLAN => plan(sql),
        _ => server(ask),
    })
}

fn rows<const N: usize>(columns: [&str; N], rows: impl IntoIterator<Item = [Value; N]>) -> Rows {
    Rows { columns: columns.map(str::to_owned).to_vec(), rows: rows.into_iter().map(Vec::from).collect() }
}

/// The model has no row policies, so nothing stands between the user and the tables.
fn plan(sql: &str) -> Rows {
    let reads: Vec<_> = sql.split(UNION).map(|_| json!({"Node Type": "ReadFromSystemTables"})).collect();
    let plan = json!([{"Plan": {"Node Type": "Union", "Plans": reads}}]);
    rows(["explain"], [[json!(plan.to_string())]])
}

fn uptime(ask: &Ask) -> u64 {
    ask.now.duration_since(ask.machine().server_started_at).as_secs()
}

fn server(ask: &Ask) -> Rows {
    let machine = ask.machine();
    let columns = ["host_name", "version", "uuid", "uptime_secs"];
    let clickhouse = &machine.clickhouse;
    let row = [json!(machine.name()), json!(clickhouse.version), json!(clickhouse.server_uuid), json!(uptime(ask))];
    rows(columns, [row])
}

fn keeper(ask: &Ask) -> Result<Rows> {
    let Some(member) = ask.state.leader().and_then(|id| ask.state.keeper.members.get(&id)) else {
        return Err(ask.sql_error(999, "Keeper has no quorum"));
    };
    let columns = ["name", "host", "port", "is_expired", "session_secs"];
    Ok(rows(columns, [[json!("default"), json!(member.host), json!(9181), json!(false), json!(uptime(ask))]]))
}

fn clusters(ask: &Ask) -> Rows {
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
    let cluster = ask.state.cluster.as_str();
    let row = |(shard, replica, host, local): (usize, usize, &str, bool)| {
        [
            json!(cluster),
            json!(shard),
            json!(replica),
            json!(host),
            json!(ask.state.resolve(host).map_or("", |m| &m.address)),
            json!(9000),
            json!(local),
            json!(true),
            json!(false),
        ]
    };
    rows(columns, cluster_members(ask.state, ask.machine()).map(row))
}

fn replicas(ask: &Ask) -> Rows {
    let row = |(database, table, _, r): (&str, &str, _, &Replica)| {
        let (readonly, expired) = (ask.machine().is_readonly(r), ask.machine().session_expired());
        let (seen, exception) = (replicas_seen(ask.state, r), ask.machine().keeper_exception(r));
        let known = |value: u64, known: bool| if known { json!(value) } else { Value::Null };
        [
            json!(database),
            json!(table),
            json!("default"),
            json!(r.path),
            json!(r.name),
            json!(readonly),
            // The model does not know since when.
            Value::Null,
            json!(expired),
            known(r.delay_secs(ask.now), !readonly && !expired && !seen.is_empty()),
            json!(r.queue_size()),
            json!(r.queue_size()),
            json!(0),
            json!(0),
            r.backlog.as_ref().map_or(Value::Null, |b| json!((ask.now - b.since).as_secs())),
            known(0, !seen.is_empty()),
            json!(seen.len()),
            json!(seen.values().filter(|up| **up).count()),
            json!(seen),
            json!(0),
            json!(0),
            json!(""),
            json!(exception),
        ]
    };
    let columns = [
        "database",
        "table",
        "zookeeper_name",
        "zookeeper_path",
        "replica_name",
        "is_readonly",
        "readonly_secs",
        "is_session_expired",
        "delay_secs",
        "queue_size",
        "inserts_in_queue",
        "merges_in_queue",
        "part_mutations_in_queue",
        "queue_oldest_secs",
        "log_entries_behind",
        "total_replicas",
        "active_replicas",
        "replica_is_active",
        "lost_part_count",
        "parts_to_check",
        "last_queue_update_exception",
        "zookeeper_exception",
    ];
    rows(columns, replicated(ask.machine()).map(row))
}

fn queue(ask: &Ask) -> Rows {
    let row = |(database, table, _, r): (&str, &str, _, &Replica)| {
        let oldest = (ask.now - r.backlog.as_ref()?.since).as_secs();
        let (none, nothing) = (json!(0), json!(""));
        Some([
            json!(database),
            json!(table),
            json!("GET_PART"),
            json!(r.queue_size()),
            none.clone(),
            json!(oldest),
            none.clone(),
            none,
            nothing.clone(),
            nothing,
        ])
    };
    let columns = [
        "database",
        "table",
        "kind",
        "entries",
        "executing",
        "oldest_secs",
        "max_tries",
        "max_postponed",
        "last_exception",
        "last_postpone_reason",
    ];
    rows(columns, replicated(ask.machine()).filter_map(row))
}

fn tables(ask: &Ask) -> Rows {
    let tables = ask.machine().clickhouse.tables().filter(|(database, _, _)| *database != "system");
    let row = |(database, name, t): (&str, &str, &Table)| {
        let own = t.has_own_data();
        let size = |value: u64| if own { json!(value) } else { Value::Null };
        [
            json!(database),
            json!(name),
            json!(t.uuid),
            json!(t.engine),
            size(t.rows()),
            size(t.bytes()),
            json!(own),
            json!(if own { "default" } else { "" }),
        ]
    };
    rows(["database", "name", "uuid", "engine", "rows", "bytes", "has_own_data", "storage_policy"], tables.map(row))
}

fn parts(ask: &Ask) -> Rows {
    let tables = ask.machine().clickhouse.tables().filter(|(_, _, t)| !t.parts.is_empty());
    let row = |(database, table, t): (&str, &str, &Table)| {
        let mut partitions: BTreeMap<&str, u64> = BTreeMap::new();
        for part in &t.parts {
            *partitions.entry(part.partition()).or_default() += 1;
        }
        [
            json!(database),
            json!(table),
            json!(partitions.len()),
            json!(t.parts.len()),
            json!(partitions.values().max()),
            json!(t.rows()),
            json!(t.bytes()),
        ]
    };
    let columns = ["database", "table", "partitions", "parts", "max_parts_in_partition", "rows", "bytes_on_disk"];
    rows(columns, tables.map(row))
}
