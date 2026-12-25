//! The table as it is now.

use std::collections::BTreeMap;

use crate::action::Name;
use crate::cluster::{Cluster, Look, Sight};

/// Sizes are those of the replica that has most. A mutation runs on every replica.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Table {
    /// Of all shards.
    pub rows: u64,
    pub bytes: u64,
    /// In parts that hold all columns in one file.
    pub compact_bytes: u64,
    pub largest_part: u64,
    pub parts: u64,
    pub columns: Vec<Column>,
    pub replicated: bool,
    /// Expressions of the skip indexes and queries of the projections, by name.
    pub indexes: BTreeMap<String, String>,
    pub projections: BTreeMap<String, String>,
    /// Materialized views that read the table, with their queries.
    pub views: BTreeMap<String, String>,
    /// On the host that has least.
    pub free: Option<u64>,
    /// Bytes of the merges that are running.
    pub merging: u64,
    /// Mutations that have not ended.
    pub unfinished: u64,
    /// The largest table that the server drops. 0 for no limit.
    pub drop_limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    pub type_name: String,
    /// The expression of a MATERIALIZED column, as the server prints it.
    pub computed: Option<String>,
    /// In wide parts, compressed.
    pub bytes: u64,
    /// In the sorting, primary, partition or sampling key.
    pub in_key: bool,
}

impl Table {
    /// `None` when there is no such table, it keeps no parts, or a host does not answer.
    pub async fn read(cluster: &Cluster, name: &Name) -> Option<Self> {
        let of = "database = {d:String} AND table = {t:String}";
        let look = Look::default()
            .param("d", name.database.as_deref().unwrap_or(cluster.database()))
            .param("t", &name.name)
            .select("SELECT 'table', engine, '' FROM system.tables WHERE database = {d:String} AND name = {t:String}")
            .select(format!(
                "SELECT 'parts', toString(part_type), toJSONString((count(), sum(rows), sum(bytes_on_disk), \
                 max(bytes_on_disk))) FROM system.parts WHERE active AND {of} GROUP BY part_type"
            ))
            .select(format!(
                "SELECT 'column', name, toJSONString((position, type, data_compressed_bytes, \
                 is_in_partition_key + is_in_sorting_key + is_in_primary_key + is_in_sampling_key, \
                 if(default_kind = 'MATERIALIZED', default_expression, NULL))) FROM system.columns WHERE {of}"
            ))
            .select(format!("SELECT 'index', name, expr FROM system.data_skipping_indices WHERE {of}"))
            .select(format!("SELECT 'projection', name, query FROM system.projections WHERE {of}"))
            .select(
                "SELECT 'view', concat(database, '.', name), as_select FROM system.tables WHERE (database, name) IN \
                 (SELECT arrayJoin(arrayZip(dependencies_database, dependencies_table)) FROM system.tables \
                 WHERE database = {d:String} AND name = {t:String})",
            )
            .select(
                "SELECT 'free', '', toString(sum(unreserved_space)) FROM system.disks WHERE name IN \
                 (SELECT arrayJoin(disks) FROM system.storage_policies WHERE policy_name IN \
                 (SELECT storage_policy FROM system.tables WHERE database = {d:String} AND name = {t:String}))",
            )
            .select(format!(
                "SELECT 'merging', '', toString(sum(total_size_bytes_compressed)) FROM system.merges \
                 WHERE NOT is_mutation AND {of}"
            ))
            .select(format!(
                "SELECT 'unfinished', '', toString(count()) FROM system.mutations WHERE NOT is_done AND {of}"
            ))
            .select("SELECT 'drop-limit', '', value FROM system.server_settings WHERE name = 'max_table_size_to_drop'");
        let mut this = Self::default();
        let mut rows: BTreeMap<u32, u64> = BTreeMap::new();
        for (host, sight) in cluster.hosts().iter().zip(cluster.everywhere(&look).await) {
            if host.left_behind {
                continue;
            }
            let here = Self::on_host(&sight.ok()?)?;
            // Replicas have the same rows. Hosts whose tables do not replicate have rows of their own.
            let place = rows.entry(host.shard).or_default();
            *place = if here.replicated { here.rows.max(*place) } else { here.rows + *place };
            this = Self {
                free: this.free.into_iter().chain(here.free).min(),
                merging: this.merging.max(here.merging),
                unfinished: this.unfinished.max(here.unfinished),
                ..if here.bytes >= this.bytes { here } else { this }
            };
        }
        this.rows = rows.values().sum();
        Some(this)
    }

    fn on_host(sight: &Sight) -> Option<Self> {
        let (engine, _) = sight.of("table").find(|(engine, _)| engine.ends_with("MergeTree"))?;
        let number = |kind: &str| sight.of(kind).find_map(|(_, value)| value.parse::<u64>().ok());
        let named = |kind: &str| sight.of(kind).map(|(name, text)| (name.to_owned(), text.to_owned())).collect();
        let mut this = Self {
            replicated: engine.starts_with("Replicated"),
            indexes: named("index"),
            projections: named("projection"),
            views: named("view"),
            free: number("free"),
            merging: number("merging")?,
            unfinished: number("unfinished")?,
            drop_limit: number("drop-limit").unwrap_or(0),
            ..Self::default()
        };
        for (kind, (parts, rows, bytes, largest)) in sight.json::<(u64, u64, u64, u64)>("parts").ok()? {
            this.parts += parts;
            this.rows += rows;
            this.bytes += bytes;
            this.largest_part = this.largest_part.max(largest);
            if kind != "Wide" {
                this.compact_bytes += bytes;
            }
        }
        let mut columns = sight.json::<(u64, String, u64, u8, Option<String>)>("column").ok()?;
        columns.sort_by_key(|(_, (position, ..))| *position);
        let column = |(name, (_, type_name, bytes, keys, computed))| Column {
            name,
            type_name,
            computed,
            bytes,
            in_key: keys > 0,
        };
        this.columns = columns.into_iter().map(column).collect();
        Some(this)
    }
}

/// Bytes per second in the merges and mutations of the last week, on the slowest host. `None` when a
/// host has no record of any that says something.
pub(crate) async fn speed(cluster: &Cluster) -> Option<u64> {
    let look = Look::default().select(
        "SELECT 'speed', '', toString(intDiv(sum(size_in_bytes) * 1000, sum(duration_ms) + 1)) FROM system.part_log \
         WHERE event_date >= today() - 7 AND event_type = 'MergeParts' AND error = 0 AND size_in_bytes > 1000000 \
         HAVING sum(size_in_bytes) > 100000000",
    );
    let mut slowest = None;
    for (host, sight) in cluster.hosts().iter().zip(cluster.everywhere(&look).await) {
        if !host.left_behind {
            let sight = sight.ok()?;
            let speed = sight.of("speed").find_map(|(_, value)| value.parse::<u64>().ok())?;
            slowest = Some(slowest.map_or(speed, |s: u64| s.min(speed)));
        }
    }
    slowest
}
