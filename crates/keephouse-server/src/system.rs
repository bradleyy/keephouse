//! What the system tables of one node say, as structs.
//!
//! Only columns that exist in every supported version, 26.3 and later, are read. Ages are counted
//! by the server, so a wrong clock here does not matter. ClickHouse adds a stack trace to some error
//! texts; it is cut off here.
//!
//! ClickHouse leaves tables out of `system.tables`, `system.parts`, `system.replicas`,
//! `system.replication_queue` and `system.mutations` when the user has no `SHOW TABLES` grant on
//! them, or a row policy hides them, without saying so. Before anything is decided from a missing
//! row, ask [`sees_every_table`].
//!
//! While a server that has just started loads its tables, and for good once one of them failed to
//! load, a query on `system.replicas` or `system.parts` hangs or fails. Ask [`loading`] first.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::sql::{Query, Sql, literal};
use keephouse_core::{Error, Node, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};

use crate::reply::without_stack_trace;

async fn read<T: DeserializeOwned>(sql: &dyn Sql, node: &Node, what: &str, statement: &str) -> Result<Vec<T>> {
    sql.query(node, &Query::new(statement)).await?.decode().map_err(|e| Error::Sql {
        node: node.name.clone(),
        code: None,
        message: format!("cannot read the {what} it reports: {e}"),
    })
}

fn error_text<'de, D: Deserializer<'de>>(text: D) -> Result<String, D::Error> {
    String::deserialize(text).map(|text| without_stack_trace(&text).to_owned())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Server {
    pub host_name: String,
    pub version: String,
    /// Two nodes with the same one were made from one disk image, and must not be.
    pub uuid: String,
    pub uptime_secs: u64,
}

/// # Errors
/// When the node cannot be asked.
pub async fn server(sql: &dyn Sql, node: &Node) -> Result<Server> {
    let rows = read(
        sql,
        node,
        "server",
        "SELECT hostName() AS host_name, version() AS version, toString(serverUUID()) AS uuid, uptime() AS uptime_secs",
    );
    rows.await?.pop().ok_or_else(|| Error::Sql {
        node: node.name.clone(),
        code: None,
        message: "the server did not say which version it runs".into(),
    })
}

/// The system tables that somebody decides from. Every supported server has them, unlike those that come with a configured
/// Keeper or with the first row in them.
const TELLING: [&str; 43] = [
    "replicas",
    "tables",
    "columns",
    "databases",
    "detached_tables",
    "dropped_tables",
    "parts",
    "detached_parts",
    "replication_queue",
    "mutations",
    "merges",
    "distribution_queue",
    "asynchronous_inserts",
    "asynchronous_loader",
    "view_refreshes",
    "clusters",
    "asynchronous_metrics",
    "database_replicas",
    "dictionaries",
    "disks",
    "distributed_ddl_queue",
    "errors",
    "functions",
    "kafka_consumers",
    "macros",
    "merge_tree_settings",
    "named_collections",
    "processes",
    "replicated_merge_tree_settings",
    "server_settings",
    "settings_changes",
    "settings_profile_elements",
    "storage_policies",
    // Who may do what.
    "grants",
    "privileges",
    "quotas",
    "role_grants",
    "roles",
    "row_policies",
    "settings_profiles",
    "user_directories",
    "users",
    "metrics",
];

/// Whether the user may see every table with its definition, and read every system table.
///
/// Each of the three rights matters. Without `SHOW TABLES`, tables are missing. Without `SHOW COLUMNS`,
/// columns are, and 26.12 shows tables with an empty definition. Neither gives an error. Without `SELECT`
/// on `system.*`, some of the queries here fail.
///
/// It is also false when a row policy hides rows of one of the system tables that every server has. The log then says so,
/// because no grant helps against that. For the others ask [`no_policy_hides`].
///
/// While tables are loading, 26.3 and 26.8 may not answer before the last one is there: ask [`loading`] first.
///
/// # Errors
/// When the node cannot be asked.
pub async fn sees_every_table(sql: &dyn Sql, node: &Node) -> Result<bool> {
    const UNKNOWN_TABLE: i32 = 60;
    const ASYNC_LOAD_WAIT_FAILED: i32 = 722;
    let rights = Query::new("CHECK GRANT SHOW TABLES, SHOW COLUMNS ON *.*, SELECT ON system.*");
    if sql.query(node, &rights).await?.rows != [[serde_json::json!(1)]] {
        return Ok(false);
    }
    let mut tables = TELLING.to_vec();
    let whole = loop {
        let left_out = match no_policy_hides(sql, node, &tables).await {
            // 26.3 and 26.8 go through all tables to plan a read of `system.replicas`. Once one of them failed to load,
            // that fails, and so does every query there, so it hides nothing in silence.
            Err(Error::Sql { code: Some(ASYNC_LOAD_WAIT_FAILED), .. }) if tables.contains(&"replicas") => "replicas",
            // 25.8 does not have this one. It gets no more fixes, and still has to be looked at.
            Err(Error::Sql { code: Some(UNKNOWN_TABLE), .. }) if tables.contains(&"database_replicas") => {
                "database_replicas"
            }
            answer => break answer?,
        };
        tables.retain(|table| *table != left_out);
    };
    if !whole {
        tracing::warn!(node = %node.name, "a row policy seems to hide rows of system tables from the ClickHouse user");
    }
    Ok(whole)
}

/// Whether the user sees every row of these system tables. A row policy hides rows without an error.
///
/// `system.row_policies` cannot tell: a policy on `system.*` can hide itself there, and since 26.8 the table is empty for
/// a user without `SHOW ROW POLICIES`. A plan has every filter that the server adds for this user.
///
/// # Errors
/// When the node cannot be asked, one of the tables does not exist, or the user may not read it.
pub async fn no_policy_hides(sql: &dyn Sql, node: &Node, tables: &[&str]) -> Result<bool> {
    let reads: Vec<_> = tables.iter().map(|table| format!("SELECT 1 FROM system.{table}")).collect();
    let reads = reads.join(" UNION ALL ");
    let explain = async |more: &str| {
        const UNKNOWN_SETTING: i32 = 115;
        let explain = Query::new(format!("EXPLAIN PLAN json = 1, optimize = 0, description = 0{more} {reads}"));
        // This setting adds a step that would look like a filter. A server that does not know it adds none.
        let plain = explain.clone().setting("inject_random_order_for_select_without_order_by", 0);
        let plan = match sql.query(node, &plain).await {
            Err(Error::Sql { code: Some(UNKNOWN_SETTING), .. }) => sql.query(node, &explain).await?,
            plan => plan?,
        };
        let lines: Vec<&str> = plan.rows.iter().flatten().filter_map(|line| line.as_str()).collect();
        Ok::<_, Error>(lines.join("\n"))
    };
    let mut plan = explain("").await?;
    // The logs are such tables. They apply a policy while they read, and only the long plan says so.
    if plan.contains("ReadFromMergeTree") {
        plan = explain(", actions = 1").await?;
    }
    Ok(reads_all_rows(&plan, tables.len()))
}

/// Whether this plan reads so many tables and drops nothing. A step that is not known here may drop rows.
fn reads_all_rows(plan: &str, tables: usize) -> bool {
    #[derive(Deserialize)]
    struct Explained {
        #[serde(rename = "Plan")]
        plan: Step,
    }
    #[derive(Deserialize)]
    struct Step {
        #[serde(rename = "Node Type")]
        kind: String,
        #[serde(rename = "Plans", default)]
        inputs: Vec<Step>,
        #[serde(rename = "Prewhere info")]
        filter: Option<serde::de::IgnoredAny>,
    }
    /// The number of tables read, or `None` when a step may drop rows.
    fn whole_reads(step: &Step) -> Option<usize> {
        match &*step.kind {
            "Expression" | "Extremes" | "Union" => step.inputs.iter().map(whole_reads).sum(),
            // A table without any part has nothing to hide.
            "ReadNothing" => Some(1),
            kind if kind.starts_with("ReadFrom") && step.inputs.is_empty() && step.filter.is_none() => Some(1),
            _ => None,
        }
    }
    let Ok(plans) = serde_json::from_str::<Vec<Explained>>(plan) else { return false };
    plans.iter().map(|explained| whole_reads(&explained.plan)).sum::<Option<usize>>() == Some(tables)
}

/// How far a server is with loading its databases and tables. It can answer queries before that is done.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Loading {
    /// Jobs that have not ended.
    pub waiting: u64,
    /// Jobs that failed, or were given up because of one that did. ClickHouse tries them again only at the next start.
    pub failed: u64,
    /// At most 200 of those, the causes first.
    pub failures: Vec<FailedLoad>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct FailedLoad {
    /// `load table db.t`, `startup table db.t` and so on. Until 26.8 there is also `startup ddl worker`, and without that
    /// one the node takes no part in `ON CLUSTER`.
    pub job: String,
    /// It did not fail itself: another one that it needs did.
    pub given_up: bool,
    #[serde(deserialize_with = "error_text")]
    pub reason: String,
}

/// # Errors
/// When the node cannot be asked.
pub async fn loading(sql: &dyn Sql, node: &Node) -> Result<Loading> {
    // The reason starts with the names of the jobs that led to it.
    let rows = read(
        sql,
        node,
        "state of loading tables",
        "SELECT countIf(status NOT IN ('OK', 'FAILED', 'CANCELED')) AS waiting,
            countIf(status IN ('FAILED', 'CANCELED')) AS failed,
            arraySlice(arraySort(f -> (f.2, f.1), groupArrayIf(tuple(job, toBool(status = 'CANCELED'),
                substringUTF8(replaceRegexpOne(ifNull(l.exception, ''), '(?s)^.*?'' failed: ', ''), 1, 1000)),
                status IN ('FAILED', 'CANCELED'))), 1, 200) AS failures
        FROM system.asynchronous_loader AS l",
    );
    rows.await?.pop().ok_or_else(|| Error::Sql {
        node: node.name.clone(),
        code: None,
        message: "the server did not say whether its tables are loaded".into(),
    })
}

/// A replicated table on this node.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Replica {
    pub database: String,
    pub table: String,
    /// The Keeper that `zookeeper_path` is in: `default`, unless the configuration names auxiliary ones.
    pub zookeeper_name: String,
    pub zookeeper_path: String,
    pub replica_name: String,
    pub is_readonly: bool,
    /// `None` when it is writable, and also when ClickHouse does not say since when it is read-only, as for a
    /// table that has been so since the server started.
    pub readonly_secs: Option<u64>,
    pub is_session_expired: bool,
    /// How far it is behind. `None` when it cannot know: it is read-only, cannot ask Keeper, or has
    /// never caught up.
    pub delay_secs: Option<u64>,
    pub queue_size: u64,
    pub inserts_in_queue: u64,
    pub merges_in_queue: u64,
    pub part_mutations_in_queue: u64,
    /// `None` when the queue is empty.
    pub queue_oldest_secs: Option<u64>,
    /// Entries of the shared log it has not copied to its queue yet. `None` when Keeper cannot be
    /// asked. For a table nobody has written to, that includes a user who may not read
    /// `system.zookeeper`.
    pub log_entries_behind: Option<u64>,
    /// 0 when Keeper cannot be asked, like the next two.
    pub total_replicas: u64,
    pub active_replicas: u64,
    /// Every replica registered in Keeper, and whether it is online.
    pub replica_is_active: BTreeMap<String, bool>,
    /// Parts lost for good since the table was created.
    pub lost_part_count: u64,
    pub parts_to_check: u64,
    #[serde(deserialize_with = "error_text")]
    pub last_queue_update_exception: String,
    #[serde(deserialize_with = "error_text")]
    pub zookeeper_exception: String,
}

/// # Errors
/// When the node cannot be asked.
pub async fn replicas(sql: &dyn Sql, node: &Node) -> Result<Vec<Replica>> {
    // A replica that never caught up reports the seconds since 1970 as its delay. One that cannot
    // ask Keeper reports 0 for the delay and for everything Keeper holds, until its session expires.
    let mut replicas: Vec<Replica> = read(
        sql,
        node,
        "replicas",
        "SELECT r.database AS database, r.table AS table, r.zookeeper_name AS zookeeper_name,
            r.zookeeper_path AS zookeeper_path, r.replica_name AS replica_name, toBool(r.is_readonly) AS is_readonly,
            if(r.is_readonly AND r.readonly_start_time IS NOT NULL,
                greatest(dateDiff('second', r.readonly_start_time, now()), 0), NULL) AS readonly_secs,
            toBool(r.is_session_expired) AS is_session_expired,
            if(r.is_readonly OR r.is_session_expired OR r.zookeeper_exception != '' OR r.total_replicas = 0
                OR r.absolute_delay > 1000000000, NULL, r.absolute_delay) AS delay_secs,
            r.queue_size AS queue_size, r.inserts_in_queue AS inserts_in_queue, r.merges_in_queue AS merges_in_queue,
            r.part_mutations_in_queue AS part_mutations_in_queue,
            if(r.queue_size > 0, greatest(dateDiff('second', r.queue_oldest_time, now()), 0), NULL)
                AS queue_oldest_secs,
            multiIf(r.total_replicas = 0 OR r.log_max_index = 0 AND r.log_pointer = 0, NULL,
                r.log_max_index + 1 > r.log_pointer,
                r.log_max_index + 1 - r.log_pointer, 0) AS log_entries_behind,
            r.total_replicas AS total_replicas, r.active_replicas AS active_replicas,
            mapApply((k, v) -> (k, toBool(v)), r.replica_is_active) AS replica_is_active,
            r.lost_part_count AS lost_part_count, r.parts_to_check AS parts_to_check,
            r.last_queue_update_exception AS last_queue_update_exception,
            r.zookeeper_exception AS zookeeper_exception
        FROM system.replicas AS r ORDER BY database, table",
    )
    .await?;

    // ClickHouse reports the same numbers for a log without entries and for one whose only entry
    // this replica has not copied yet. Keeper knows which it is.
    let unclear = |r: &Replica| r.log_entries_behind.is_none() && r.total_replicas > 0;
    if replicas.iter().any(unclear) {
        let keepers: BTreeSet<_> = replicas.iter().filter(|r| unclear(r)).map(|r| r.zookeeper_name.clone()).collect();
        for keeper in keepers {
            let here = |r: &Replica| unclear(r) && r.zookeeper_name == keeper;
            match log_lengths(sql, node, &keeper, replicas.iter().filter(|r| here(r))).await {
                Ok(lengths) => {
                    for replica in replicas.iter_mut().filter(|r| here(r)) {
                        replica.log_entries_behind = lengths.get(&replica.zookeeper_path).copied();
                    }
                }
                Err(error) => {
                    tracing::warn!(node = %node.name, %error, "cannot tell how far some empty tables are behind");
                }
            }
        }
    }
    Ok(replicas)
}

/// The number of entries in the shared log of each table, by the table's path in `keeper`.
async fn log_lengths(
    sql: &dyn Sql,
    node: &Node,
    keeper: &str,
    replicas: impl Iterator<Item = &Replica>,
) -> Result<BTreeMap<String, u64>> {
    #[derive(Deserialize)]
    struct Log {
        path: String,
        entries: u64,
    }
    let paths = replicas.map(|r| literal(&r.zookeeper_path)).collect::<Vec<_>>().join(", ");
    let query = Query::new(
        "SELECT path, numChildren AS entries FROM system.zookeeper
        WHERE zookeeperName = {keeper:String} AND path IN {paths:Array(String)} AND name = 'log'",
    );
    let query = query.param("keeper", keeper).param("paths", format!("[{paths}]"));
    let logs: Vec<Log> = sql.query(node, &query).await?.decode()?;
    Ok(logs.into_iter().map(|log| (log.path, log.entries)).collect())
}

/// The waiting replication work of one table, one row per kind of work.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct QueueSummary {
    pub database: String,
    pub table: String,
    /// `GET_PART`, `MERGE_PARTS`, `MUTATE_PART`, `ALTER_METADATA` and so on.
    pub kind: String,
    pub entries: u64,
    pub executing: u64,
    pub oldest_secs: u64,
    pub max_tries: u64,
    pub max_postponed: u64,
    /// The newest one, even if a later try got further. Empty when nothing failed.
    #[serde(deserialize_with = "error_text")]
    pub last_exception: String,
    pub last_postpone_reason: String,
}

/// # Errors
/// When the node cannot be asked.
pub async fn replication_queue(sql: &dyn Sql, node: &Node) -> Result<Vec<QueueSummary>> {
    read(
        sql,
        node,
        "replication queue",
        "SELECT database, table, type AS kind, count() AS entries, sum(is_currently_executing) AS executing,
            greatest(dateDiff('second', min(create_time), now()), 0) AS oldest_secs,
            max(num_tries) AS max_tries, max(num_postponed) AS max_postponed,
            argMaxIf(q.last_exception, q.last_exception_time, q.last_exception != '') AS last_exception,
            argMaxIf(q.postpone_reason, q.last_postpone_time, q.postpone_reason != '') AS last_postpone_reason
        FROM system.replication_queue AS q GROUP BY database, table, kind ORDER BY database, table, kind",
    )
    .await
}

/// One replica of a cluster, as this node sees it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ClusterMember {
    pub cluster: String,
    /// ClickHouse made the cluster itself, for a `Replicated` database. The others are in `remote_servers`.
    pub of_database: bool,
    pub shard_num: u32,
    pub replica_num: u32,
    pub host_name: String,
    /// Where this node finds that name. Empty when it finds it nowhere.
    pub host_address: String,
    pub port: u16,
    /// This node recognises itself here. `ON CLUSTER` skips a node that has no such line.
    pub is_local: bool,
    pub internal_replication: bool,
}

/// # Errors
/// When the node cannot be asked.
pub async fn clusters(sql: &dyn Sql, node: &Node) -> Result<Vec<ClusterMember>> {
    read(
        sql,
        node,
        "clusters",
        "SELECT cluster, shard_num, replica_num, host_name, host_address, port, toBool(c.is_local) AS is_local,
            toBool(c.internal_replication) AS internal_replication,
            toBool(c.database_shard_name != '') AS of_database
        FROM system.clusters AS c ORDER BY cluster, shard_num, replica_num",
    )
    .await
}

/// # Errors
/// When the node cannot be asked.
pub async fn macros(sql: &dyn Sql, node: &Node) -> Result<BTreeMap<String, String>> {
    let rows = read(sql, node, "macros", "SELECT macro, substitution FROM system.macros");
    #[derive(Deserialize)]
    struct Macro {
        r#macro: String,
        substitution: String,
    }
    Ok(rows.await?.into_iter().map(|m: Macro| (m.r#macro, m.substitution)).collect())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Disk {
    pub name: String,
    pub path: String,
    /// `Local`, `ObjectStorage` and so on.
    pub kind: String,
    /// `None` when it has no size of its own, like object storage, or did not say.
    pub total_bytes: Option<u64>,
    pub free_bytes: Option<u64>,
    /// Free and not set aside for merges and inserts that are running.
    pub unreserved_bytes: Option<u64>,
    /// Space the configuration keeps free on purpose.
    pub keep_free_bytes: u64,
    pub is_remote: bool,
    pub is_read_only: bool,
    pub is_broken: bool,
}

/// # Errors
/// When the node cannot be asked.
pub async fn disks(sql: &dyn Sql, node: &Node) -> Result<Vec<Disk>> {
    read(
        sql,
        node,
        "disks",
        "WITH d.total_space IN (0, 18446744073709551615) AS unsized
        SELECT name, path, type AS kind, if(unsized, NULL, d.total_space) AS total_bytes,
            if(unsized, NULL, d.free_space) AS free_bytes, if(unsized, NULL, d.unreserved_space) AS unreserved_bytes,
            keep_free_space AS keep_free_bytes, toBool(d.is_remote) AS is_remote,
            toBool(d.is_read_only) AS is_read_only, toBool(d.is_broken) AS is_broken
        FROM system.disks AS d ORDER BY name",
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Table {
    pub database: String,
    pub name: String,
    pub uuid: String,
    pub engine: String,
    /// `None` when the engine does not say.
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    /// The table keeps files on this node, rather than reading from somewhere else. ClickHouse says `false` for some that
    /// do: see [`keeps_local_files`].
    pub has_own_data: bool,
    pub storage_policy: String,
}

impl Table {
    #[must_use]
    pub fn is_replicated(&self) -> bool {
        self.engine.starts_with("Replicated") || self.engine.starts_with("Shared")
    }

    /// The node may hold rows of this table that no other replica has. An engine that does not count
    /// its rows, such as `EmbeddedRocksDB`, counts as "may", even when it is empty. So do the rows that a
    /// `Buffer` or `Distributed` table has not passed on yet. The files that a `Distributed` table has set
    /// aside as damaged are not in its size: `system.distribution_queue` has them. A `Memory` table
    /// counts as empty, because any restart empties it.
    #[must_use]
    pub fn may_hold_unreplicated_rows(&self) -> bool {
        match &*self.engine {
            // Their rows are unknown or include those of the table behind them. Their bytes are their own.
            "Buffer" | "Distributed" => self.bytes != Some(0),
            // The bytes of other tables prove nothing: 1000 rows in the memory of an `EmbeddedRocksDB` are 0 bytes.
            engine => {
                let keeps_rows = self.has_own_data || keeps_local_files(engine);
                keeps_rows && !self.is_replicated() && self.rows != Some(0)
            }
        }
    }
}

/// Engines that read and write files on the node itself, although ClickHouse says that their tables have no data of their
/// own. Of `File` it says so when the definition names a path.
#[must_use]
pub fn keeps_local_files(engine: &str) -> bool {
    // `IcebergLocal`, `DeltaLakeLocal`, `PaimonLocal`.
    ["File", "SQLite"].contains(&engine) || engine.ends_with("Local")
}

/// Every table, view and dictionary except temporary ones and those of ClickHouse itself.
///
/// Detached tables and detached parts are not in it, although they take space and may hold rows.
///
/// # Errors
/// When the node cannot be asked.
pub async fn tables(sql: &dyn Sql, node: &Node) -> Result<Vec<Table>> {
    read(
        sql,
        node,
        "tables",
        "SELECT database, name, toString(t.uuid) AS uuid, engine, total_rows AS rows, total_bytes AS bytes,
            toBool(t.has_own_data) AS has_own_data, storage_policy
        FROM system.tables AS t
        WHERE NOT is_temporary AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')
        ORDER BY database, name",
    )
    .await
}

/// The active parts of one table.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PartsSummary {
    pub database: String,
    pub table: String,
    pub partitions: u64,
    pub parts: u64,
    /// Inserts slow down, and then fail, when one partition has too many.
    pub max_parts_in_partition: u64,
    pub rows: u64,
    pub bytes_on_disk: u64,
}

/// Every table with active parts, including ClickHouse's own logs.
///
/// # Errors
/// When the node cannot be asked.
pub async fn parts(sql: &dyn Sql, node: &Node) -> Result<Vec<PartsSummary>> {
    read(
        sql,
        node,
        "parts",
        "SELECT database, table, count() AS partitions, sum(p.n) AS parts, max(p.n) AS max_parts_in_partition,
            sum(p.partition_rows) AS rows, sum(p.partition_bytes) AS bytes_on_disk
        FROM (
            SELECT database, table, partition_id, count() AS n, sum(s.rows) AS partition_rows,
                sum(s.bytes_on_disk) AS partition_bytes
            FROM system.parts AS s WHERE active GROUP BY database, table, partition_id
        ) AS p
        GROUP BY database, table ORDER BY database, table",
    )
    .await
}

/// A mutation this node has not finished.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Mutation {
    pub database: String,
    pub table: String,
    pub mutation_id: String,
    pub command: String,
    pub age_secs: u64,
    /// 0 does not mean done: an insert that is still running may add a part to change.
    pub parts_to_do: u64,
    /// The part that failed last. Empty, like the reason, when none has.
    pub latest_failed_part: String,
    #[serde(deserialize_with = "error_text")]
    pub latest_fail_reason: String,
}

/// # Errors
/// When the node cannot be asked.
pub async fn unfinished_mutations(sql: &dyn Sql, node: &Node) -> Result<Vec<Mutation>> {
    read(
        sql,
        node,
        "mutations",
        "SELECT database, table, mutation_id, command,
            greatest(dateDiff('second', create_time, now()), 0) AS age_secs,
            greatest(m.parts_to_do, 0) AS parts_to_do, latest_failed_part, latest_fail_reason
        FROM system.mutations AS m WHERE NOT is_done ORDER BY database, table, create_time, mutation_id",
    )
    .await
}

/// One host's share of an `ON CLUSTER` statement that has not finished there, or failed there.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DdlTask {
    /// Its name in the queue, such as `query-0000000012`.
    pub entry: String,
    pub cluster: String,
    pub initiator: String,
    /// With `?` for every literal, because one may be a secret that ClickHouse does not recognise.
    pub statement: String,
    pub age_secs: u64,
    pub host: String,
    pub port: u16,
    /// `Inactive`, `Active`, `Finished`, `Removing` or `Unknown`.
    pub status: String,
    /// 0 when it has not failed.
    pub exception_code: i32,
    #[serde(deserialize_with = "error_text")]
    pub exception_text: String,
}

/// Oldest first. ClickHouse itself removes entries after a while, a week by default.
///
/// # Errors
/// When the node cannot be asked, or cannot reach Keeper.
pub async fn unfinished_ddl(sql: &dyn Sql, node: &Node) -> Result<Vec<DdlTask>> {
    read(
        sql,
        node,
        "distributed DDL queue",
        "SELECT entry, cluster, ifNull(initiator_host, '') AS initiator, normalizeQuery(query) AS statement,
            greatest(dateDiff('second', query_create_time, now()), 0) AS age_secs, ifNull(q.host, '') AS host,
            ifNull(q.port, 0) AS port, ifNull(toString(q.status), 'Unknown') AS status,
            ifNull(q.exception_code, 0) AS exception_code, ifNull(q.exception_text, '') AS exception_text
        FROM system.distributed_ddl_queue AS q
        WHERE status != 'Finished' OR exception_code != 0
        ORDER BY entry, host",
    )
    .await
}

/// A running query, other than the one that asks.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Process {
    pub query_id: String,
    /// Differs from `query_id` when another node sent it as part of a larger query.
    pub initial_query_id: String,
    pub user: String,
    /// `Select`, `Insert`, `Alter` and so on.
    pub kind: String,
    pub elapsed_secs: f64,
    pub memory_bytes: i64,
    pub is_cancelled: bool,
    /// With `?` for every literal.
    pub statement: String,
}

/// # Errors
/// When the node cannot be asked.
pub async fn processes(sql: &dyn Sql, node: &Node) -> Result<Vec<Process>> {
    read(
        sql,
        node,
        "running queries",
        "SELECT query_id, initial_query_id, user, query_kind AS kind, elapsed AS elapsed_secs,
            memory_usage AS memory_bytes, toBool(p.is_cancelled) AS is_cancelled, normalizeQuery(query) AS statement
        FROM system.processes AS p WHERE query_id != queryID() ORDER BY elapsed_secs DESC",
    )
    .await
}

/// How often the server hit one kind of error since it started.
///
/// What it said the last time is left out: ClickHouse keeps the words of every failed statement there, with the values
/// in it, also when the statement was a [secret](Query::secret).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ErrorCount {
    pub name: String,
    pub code: i32,
    pub count: u64,
    pub last_secs_ago: u64,
    /// Another server reported it, during a distributed query.
    pub is_remote: bool,
}

/// # Errors
/// When the node cannot be asked.
pub async fn errors(sql: &dyn Sql, node: &Node) -> Result<Vec<ErrorCount>> {
    read(
        sql,
        node,
        "error counts",
        "SELECT name, code, value AS count, greatest(dateDiff('second', last_error_time, now()), 0) AS last_secs_ago,
            toBool(remote) AS is_remote
        FROM system.errors ORDER BY count DESC, name",
    )
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AccessKind {
    User,
    Role,
    /// Everything granted to one user, including roles.
    UserGrants,
    RoleGrants,
}

/// A fingerprint of one user, or of the grants of one user or role. A role itself is only a name, so
/// its fingerprint is empty.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AccessDigest {
    pub kind: AccessKind,
    pub name: String,
    pub digest: String,
}

/// Fingerprints to find users, roles and grants that differ between nodes.
///
/// Compare only nodes that run the same ClickHouse version, because the same grants read
/// differently in another. Password hashes are not part of it: ClickHouse does not show them.
///
/// # Errors
/// When the node cannot be asked, or the user may not read the access tables.
pub async fn access_digests(sql: &dyn Sql, node: &Node) -> Result<Vec<AccessDigest>> {
    // Ids and storage differ between nodes that hold the same users, so they are left out.
    read(
        sql,
        node,
        "users and grants",
        "SELECT kind, name, digest FROM (
        SELECT 'user' AS kind, name, hex(sipHash64(toString(tuple(* EXCEPT (id, storage))))) AS digest
        FROM system.users
        UNION ALL
        SELECT 'role' AS kind, name, '' AS digest FROM system.roles
        UNION ALL
        SELECT if(isNull(user_name), 'role-grants', 'user-grants') AS kind, ifNull(user_name, role_name) AS name,
            hex(sipHash64(toString(arraySort(groupArray(line))))) AS digest
        FROM (
            SELECT user_name, role_name, toString(tuple(* EXCEPT (user_name, role_name))) AS line FROM system.grants
            UNION ALL
            SELECT user_name, role_name, toString(tuple(* EXCEPT (user_name, role_name, granted_role_id))) AS line
            FROM system.role_grants
        )
        GROUP BY user_name, role_name
        ) ORDER BY kind, name",
    )
    .await
}

/// The Keeper member this node is connected to.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct KeeperConnection {
    /// `default`, unless the configuration names auxiliary Keepers.
    pub name: String,
    pub host: String,
    pub port: u16,
    pub is_expired: bool,
    pub session_secs: u64,
}

/// # Errors
/// When the node cannot be asked, and also when it cannot reach Keeper.
pub async fn keeper_connections(sql: &dyn Sql, node: &Node) -> Result<Vec<KeeperConnection>> {
    read(
        sql,
        node,
        "Keeper connection",
        "SELECT name, host, port, toBool(z.is_expired) AS is_expired, session_uptime_elapsed_seconds AS session_secs
        FROM system.zookeeper_connection AS z ORDER BY name",
    )
    .await
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn only_a_plan_without_an_unknown_step_reads_all_rows() {
        let read =
            || json!({"Node Type": "Expression", "Plans": [{"Node Type": "ReadFromSystemTables", "Node Id": "x"}]});
        let whole = |inputs| reads_all_rows(&json!([{"Plan": {"Node Type": "Union", "Plans": inputs}}]).to_string(), 5);
        let mut reads = vec![read(); 5];
        assert!(whole(reads.clone()));
        for odd in ["Filter", "Limit", "SomethingNew", ""] {
            reads[3] = json!({"Node Type": odd, "Plans": [read()]});
            assert!(!whole(reads.clone()), "{odd}");
        }
        reads[3] = json!({"Node Type": "ReadNothing"});
        assert!(whole(reads.clone()), "an empty log");
        let log = json!({"Node Type": "ReadFromMergeTree", "Parts": 1});
        reads[3] = log.clone();
        assert!(whole(reads.clone()));
        reads[3]["Prewhere info"] = json!({"Row level filter": {"Row level filter column": "0"}});
        assert!(!whole(reads.clone()), "a policy on a log");
        reads.remove(3);
        assert!(!whole(reads), "a table is missing");
        for nothing in ["", "[]", "{}", "Union", r#"[{"Plan": {}}]"#] {
            assert!(!reads_all_rows(nothing, 5), "{nothing}");
        }
    }
}
