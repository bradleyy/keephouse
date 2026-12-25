//! The statements that the simulator answers from its state without a responder, those that change nothing.
//!
//! Most are the queries of `keephouse_server::system`. The others there (disks, mutations, processes and so on) are
//! about things that the model does not have; a test answers them with `SimCluster::on_sql`. `tests/docker.rs`
//! compares both with a real server.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::error::Result;
use keephouse_core::sql::{Rows, ident};
use serde_json::{Value, json};

use crate::respond::{Ask, matches};
use crate::state::{Machine, Replica, State, Table};

/// How long a server tries before it says that `system.zookeeper` cannot be read.
const LOST_KEEPER: Duration = Duration::from_secs(140);

/// Stands before one `SELECT 1 FROM system.x` for each table. The plan shows what the server hides from this user.
const PLAN: &str = "EXPLAIN PLAN json = 1, optimize = 0, description = 0 ";
const UNION: &str = " UNION ALL ";

type Answer = fn(&mut Ask, &str) -> Result<Rows>;

/// A pattern fixes the tables, filters and order of a query and leaves out the expressions, whose results are
/// computed here.
const READS: [(&str, Answer); 16] = [
    ("SELECT 1", |_, _| Ok(rows(["1"], [[json!(1)]]))),
    ("SELECT version()", |ask, _| Ok(rows(["version()"], [[json!(ask.machine().clickhouse.version)]]))),
    ("SELECT hostName()", |ask, _| Ok(rows(["hostName()"], [[json!(ask.machine().name())]]))),
    ("SELECT macro, substitution FROM system.macros", |ask, _| {
        let macros = ask.machine().clickhouse.macros.iter();
        Ok(rows(["macro", "substitution"], macros.map(|(name, value)| [json!(name), json!(value)])))
    }),
    ("SELECT name FROM system.zookeeper WHERE path = '...' AND name = '...'", key),
    // Only the names: the model does not know what a user may do.
    ("SHOW ACCESS", |ask, _| {
        let users = ask.machine().clickhouse.users.keys();
        Ok(rows(["ACCESS"], users.map(|name| [json!(format!("CREATE USER {}", ident(name)))])))
    }),
    // A dropped table is gone at once.
    ("SELECT database, table, uuid FROM system.dropped_tables", |_, _| Ok(Rows::default())),
    ("CHECK GRANT SHOW TABLES, SHOW COLUMNS ON *.*, SELECT ON system.*", |_, _| Ok(rows(["result"], [[json!(1)]]))),
    (
        "SELECT hostName() AS host_name, version() AS version, toString(serverUUID()) AS uuid, uptime() AS uptime_secs",
        server,
    ),
    // A server answers here only when it has loaded its tables.
    ("SELECT countIf(...) AS waiting, ... FROM system.asynchronous_loader AS l", |_, _| {
        Ok(rows(["waiting", "failed", "failures"], [[json!(0), json!(0), json!([])]]))
    }),
    ("SELECT r.database AS database, ... FROM system.replicas AS r ORDER BY database, table", replicas),
    (
        "SELECT database, table, type AS kind, count() AS entries, ... FROM system.replication_queue AS q \
         GROUP BY database, table, kind ORDER BY database, table, kind",
        queue,
    ),
    (
        "SELECT database, name, toString(t.uuid) AS uuid, ... FROM system.tables AS t WHERE NOT is_temporary \
         AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY database, name",
        tables,
    ),
    (
        "SELECT database, table, count() AS partitions, ... FROM ( SELECT database, table, partition_id, ... \
         FROM system.parts AS s WHERE active GROUP BY database, table, partition_id ) AS p \
         GROUP BY database, table ORDER BY database, table",
        parts,
    ),
    (
        "SELECT cluster, shard_num, replica_num, ... FROM system.clusters AS c ORDER BY cluster, shard_num, replica_num",
        clusters,
    ),
    ("SELECT name, host, port, ... FROM system.zookeeper_connection AS z ORDER BY name", keeper),
];

/// `None` when it is another statement.
pub(crate) fn answer(ask: &mut Ask, sql: &str) -> Option<Result<Rows>> {
    if let Some(reads) = sql.strip_prefix(PLAN) {
        let name = |text: &str| text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        let whole = |read: &str| read.strip_prefix("SELECT 1 FROM system.").is_some_and(name);
        return reads.split(UNION).all(whole).then(|| Ok(plan(reads)));
    }
    READS.into_iter().find(|(pattern, _)| matches(pattern, sql)).map(|(_, answer)| answer(ask, sql))
}

fn rows<const N: usize>(columns: [&str; N], rows: impl IntoIterator<Item = [Value; N]>) -> Rows {
    Rows { columns: columns.map(str::to_owned).to_vec(), rows: rows.into_iter().map(Vec::from).collect() }
}

/// The model has no row policies, so nothing stands between the user and the tables.
fn plan(reads: &str) -> Rows {
    let reads: Vec<_> = reads.split(UNION).map(|_| json!({"Node Type": "ReadFromSystemTables"})).collect();
    let plan = json!([{"Plan": {"Node Type": "Union", "Plans": reads}}]);
    rows(["explain"], [[json!(plan.to_string())]])
}

/// One key of Keeper, by its folder and its name.
fn key(ask: &mut Ask, sql: &str) -> Result<Rows> {
    if !ask.state.has_quorum() {
        ask.takes = LOST_KEEPER;
        return Err(ask.sql_error(999, "Coordination::Exception: Connection loss"));
    }
    let mut quoted = sql.split('\'').skip(1).step_by(2);
    let (folder, name) = (quoted.next().unwrap_or_default(), quoted.next().unwrap_or_default());
    let there = ask.state.keeper.keys.contains_key(&format!("{folder}/{name}"));
    Ok(rows(["name"], there.then(|| [json!(name)])))
}

fn uptime(ask: &Ask) -> u64 {
    ask.now.duration_since(ask.machine().server_started_at).as_secs()
}

fn server(ask: &mut Ask, _: &str) -> Result<Rows> {
    let machine = ask.machine();
    let columns = ["host_name", "version", "uuid", "uptime_secs"];
    let clickhouse = &machine.clickhouse;
    let row = [json!(machine.name()), json!(clickhouse.version), json!(clickhouse.server_uuid), json!(uptime(ask))];
    Ok(rows(columns, [row]))
}

fn keeper(ask: &mut Ask, _: &str) -> Result<Rows> {
    let Some(member) = ask.state.leader().and_then(|id| ask.state.keeper.members.get(&id)) else {
        return Err(ask.sql_error(999, "Keeper has no quorum"));
    };
    let columns = ["name", "host", "port", "is_expired", "session_secs"];
    Ok(rows(columns, [[json!("default"), json!(member.host), json!(9181), json!(false), json!(uptime(ask))]]))
}

fn clusters(ask: &mut Ask, _: &str) -> Result<Rows> {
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
    let mut lines = Vec::new();
    for (shard, hosts) in ask.machine().clickhouse.remote_servers.iter().enumerate() {
        for (replica, host) in hosts.iter().enumerate() {
            let machine = ask.state.resolve(host);
            lines.push([
                json!(ask.state.cluster.as_str()),
                json!(shard + 1),
                json!(replica + 1),
                json!(host),
                json!(machine.map_or("", |m| &m.address)),
                json!(9000),
                json!(machine.is_some_and(|m| m.id == ask.machine().id)),
                json!(true),
                json!(false),
            ]);
        }
    }
    Ok(rows(columns, lines))
}

fn replicated(machine: &Machine) -> impl Iterator<Item = (&str, &str, &Table, &Replica)> {
    machine.clickhouse.tables().filter_map(|(d, n, t)| t.replica.as_ref().map(|r| (d, n, t, r)))
}

/// The replicas that a server knows of. Without Keeper or without the keys of its table it knows none.
fn replicas_seen(state: &State, r: &Replica) -> BTreeMap<String, bool> {
    let sees = state.has_quorum() && state.keeper.knows(r);
    if sees { state.replicas_of(&r.path) } else { BTreeMap::new() }
}

fn replicas(ask: &mut Ask, _: &str) -> Result<Rows> {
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
    Ok(rows(columns, replicated(ask.machine()).map(row)))
}

fn queue(ask: &mut Ask, _: &str) -> Result<Rows> {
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
    Ok(rows(columns, replicated(ask.machine()).filter_map(row)))
}

fn tables(ask: &mut Ask, _: &str) -> Result<Rows> {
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
    let columns = ["database", "name", "uuid", "engine", "rows", "bytes", "has_own_data", "storage_policy"];
    Ok(rows(columns, tables.map(row)))
}

fn parts(ask: &mut Ask, _: &str) -> Result<Rows> {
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
    Ok(rows(columns, tables.map(row)))
}
