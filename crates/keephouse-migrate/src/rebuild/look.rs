//! What the hosts say about the tables of a rebuild.

use keephouse_core::text::brief;
use std::collections::{BTreeMap, BTreeSet};

use keephouse_sql::{Lexer, Token, TokenKind};

use super::parts::{Blocks, Landed, Part, Trail};
use crate::action::Name;
use crate::cluster::{Cluster, Look, Sight};
use crate::cost::Scan;
use crate::route::label;

/// A table on one host.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Seen {
    pub uuid: String,
    pub engine: String,
    pub engine_full: String,
    pub partition_key: String,
    pub database_engine: String,
    pub columns: Vec<Column>,
    pub parts: Vec<Part>,
    /// All parts, also those that a merge has replaced a while ago.
    pub landed: Vec<Landed>,
    /// Mutations that have not ended.
    pub unfinished: u64,
    /// What the server says about one that fails.
    pub failing: Option<String>,
    /// Parts that are being merged.
    pub merging: BTreeSet<String>,
    /// Updates that wait in parts of their own.
    pub patches: bool,
    /// Changes of rows, finished or not: by partition, the block up to which rows get them.
    pub changes: Vec<BTreeMap<String, i64>>,
    /// Somebody may see only some of the rows.
    pub policies: bool,
    pub readonly: bool,
    pub free: Option<u64>,
    /// Parts in a partition from which on the server slows writers down.
    pub delay_from: u64,
    /// The clock of the host, in milliseconds.
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    pub type_name: String,
    /// `DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL` or nothing.
    pub kind: String,
    pub expression: String,
}

impl Column {
    pub fn is_stored(&self) -> bool {
        !["ALIAS", "EPHEMERAL"].contains(&self.kind.as_str())
    }
}

type PartRow = (String, u64, u64, u8, String, u8, u8);

impl Seen {
    pub fn replicated(&self) -> bool {
        self.engine.starts_with("Replicated")
    }

    pub fn bytes(&self) -> u64 {
        self.parts.iter().map(|part| part.bytes).sum()
    }

    pub fn rows(&self) -> u64 {
        self.parts.iter().map(|part| part.rows).sum()
    }

    /// Merges keep every row.
    pub fn keeps_rows(&self) -> bool {
        ["MergeTree", "ReplicatedMergeTree"].contains(&self.engine.as_str())
            && Scan::new(&self.engine_full).place_of(&[&["TTL"]]).is_none()
    }

    pub fn read(sight: &Sight) -> Result<Option<Self>, String> {
        let bad = |error: keephouse_core::Error| brief(error);
        let mut tables = sight.json::<(String, String, String, String)>("table").map_err(bad)?;
        let Some((engine, (uuid, engine_full, partition_key, database_engine))) = tables.pop() else {
            return Ok(None);
        };
        let number = |kind: &str| sight.of(kind).find_map(|(_, value)| value.parse::<u64>().ok());
        let names = |kind: &str| sight.of(kind).map(|(name, _)| name.to_owned()).collect::<BTreeSet<_>>();
        let mut this = Self {
            uuid,
            engine,
            engine_full,
            partition_key,
            database_engine,
            unfinished: number("unfinished").ok_or("it does not say which mutations it has")?,
            failing: sight.of("failing").next().map(|(_, why)| why.to_owned()),
            merging: names("merging"),
            policies: number("policies").is_some_and(|count| count > 0),
            readonly: number("readonly").is_some_and(|count| count > 0),
            free: number("free"),
            now: number("now").and_then(|now| now.try_into().ok()).ok_or("it does not say what time it is")?,
            ..Self::default()
        };
        let own = Scan::new(&this.engine_full).settings().into_iter().find(|(name, _)| name == "parts_to_delay_insert");
        this.delay_from = own.and_then(|(_, value)| value.parse().ok()).or_else(|| number("delay")).unwrap_or(1000);

        let mut columns = sight.json::<(u64, String, String, String)>("column").map_err(bad)?;
        columns.sort_by_key(|(_, (position, ..))| *position);
        let column = |(name, (_, type_name, kind, expression))| Column { name, type_name, kind, expression };
        this.columns = columns.into_iter().map(column).collect();

        let mut patches = Vec::new();
        for (name, (partition, rows, bytes, masked, uuid, active, quiet)) in
            sight.json::<PartRow>("part").map_err(bad)?
        {
            let blocks = Blocks::read(&partition, &name).ok_or_else(|| format!("cannot read the part name {name}"))?;
            if partition.starts_with("patch-") {
                if active == 1 {
                    patches.push((partition, blocks));
                }
                continue;
            }
            this.landed.push(Landed { uuid, partition: partition.clone(), blocks, active: active == 1 });
            if active == 1 {
                this.parts.push(Part { name, partition, rows, bytes, masked: masked == 1, quiet: quiet == 1 });
            }
        }
        this.patches = wait(&patches, &this.landed);
        let mutations = sight.json::<(Vec<String>, Vec<i64>)>("change").map_err(bad)?;
        this.changes =
            mutations.into_iter().map(|(_, (names, blocks))| names.into_iter().zip(blocks).collect()).collect();
        this.changes.extend(patches.iter().map(|(name, blocks)| [(changed_by(name), version(blocks))].into()));
        Ok(Some(this))
    }
}

/// Whether a lightweight UPDATE still waits to be written into the parts that it changes. Afterwards its
/// patch part stays for a while, and changes nothing.
fn wait(patches: &[(String, Blocks)], parts: &[Landed]) -> bool {
    patches.iter().any(|(name, patch)| {
        let of = changed_by(name);
        parts.iter().any(|part| part.active && part.partition == of && version(&part.blocks) < version(patch))
    })
}

fn version(blocks: &Blocks) -> i64 {
    if blocks.mutation > 0 { blocks.mutation } else { blocks.min }
}

/// The partition whose rows a patch part changes. Its own is `patch-`, a hash of the columns, and that.
fn changed_by(patch: &str) -> String {
    patch.splitn(3, '-').nth(2).unwrap_or_default().to_owned()
}

/// Everything about a table. [`read`] makes sense of it.
pub(crate) fn table(name: &Name) -> Look {
    let of = "database = {d:String} AND table = {t:String}";
    Look::default()
        .param("d", name.database.as_deref().unwrap_or_default())
        .param("t", &name.name)
        .select(
            "SELECT 'table', engine, toJSONString((toString(uuid), engine_full, partition_key, \
             (SELECT any(engine) FROM system.databases WHERE name = {d:String}))) FROM system.tables \
             WHERE database = {d:String} AND name = {t:String}",
        )
        .select(format!(
            "SELECT 'column', name, toJSONString((position, type, toString(default_kind), default_expression)) \
             FROM system.columns WHERE {of}"
        ))
        .select(format!(
            "SELECT 'part', name, toJSONString((partition_id, rows, bytes_on_disk, has_lightweight_delete, \
             toString(uuid), active, max(modification_time) OVER (PARTITION BY partition_id) < now() - 3600)) \
             FROM system.parts WHERE {of}"
        ))
        .select(format!(
            "SELECT 'failing', mutation_id, latest_fail_reason FROM system.mutations WHERE NOT is_done \
             AND NOT is_killed AND latest_fail_reason != '' AND {of}"
        ))
        .select(format!(
            "SELECT 'unfinished', '', toString(count()) FROM system.mutations WHERE NOT is_done AND NOT is_killed AND {of}"
        ))
        .select(format!(
            "SELECT 'change', mutation_id, toJSONString((block_numbers.partition_id, block_numbers.number)) \
             FROM system.mutations WHERE NOT is_killed AND {of}"
        ))
        .select(format!("SELECT 'merging', arrayJoin(source_part_names), '' FROM system.merges WHERE {of}"))
        .select(format!(
            "SELECT 'merging', arrayJoin(parts_to_merge), '' FROM system.replication_queue \
             WHERE type = 'MERGE_PARTS' AND {of}"
        ))
        .select(
            "SELECT 'policies', '', toString(count()) FROM system.row_policies WHERE database = {d:String} \
             AND table IN ({t:String}, '')",
        )
        .select(format!("SELECT 'readonly', '', toString(countIf(is_readonly)) FROM system.replicas WHERE {of}"))
        .select(
            "SELECT 'free', '', toString(sum(unreserved_space)) FROM system.disks WHERE name IN \
             (SELECT arrayJoin(disks) FROM system.storage_policies WHERE policy_name IN \
             (SELECT storage_policy FROM system.tables WHERE database = {d:String} AND name = {t:String}))",
        )
        .select("SELECT 'delay', '', value FROM system.merge_tree_settings WHERE name = 'parts_to_delay_insert'")
        .select("SELECT 'now', '', toString(toUnixTimestamp64Milli(now64(3)))")
}

/// The table on every host, in the order of the hosts. `None` where there is none.
pub(crate) fn read(cluster: &Cluster, sights: &[Sight]) -> Result<Vec<Option<Seen>>, String> {
    let on = |(sight, host)| Seen::read(sight).map_err(|why| format!("{}: {why}", label(host)));
    sights.iter().zip(cluster.hosts()).map(on).collect()
}

/// The answers of all hosts, or why one of them gave none. From one that is left behind nobody expects any.
pub(crate) async fn answers(cluster: &Cluster, look: &Look) -> Result<Vec<Sight>, String> {
    let sights = cluster.everywhere(look).await;
    let named = |(sight, host): (Result<Sight, String>, &crate::cluster::Host)| match sight {
        Err(_) if host.left_behind => Ok(Sight::default()),
        sight => sight.map_err(|why| format!("{} does not answer: {why}", label(host))),
    };
    sights.into_iter().zip(cluster.hosts()).map(named).collect()
}

/// Statements of any run of this rebuild that a host is still working on.
pub(crate) fn running(tag: &str) -> Look {
    Look::default()
        .select("SELECT 'running', query_id, '' FROM system.processes WHERE startsWith(Settings['log_comment'], {tag:String})")
        .param("tag", tag)
}

/// What the query log says about a copy that was made before `at`, and about every ATTACH of its rows,
/// whose marks begin with `attach` and end with the partition.
pub(crate) fn log(copy: &str, attach: &str, at: i64) -> Look {
    let since = "event_date >= toDate(toDateTime(intDiv({at:Int64}, 1000))) - 1";
    Look::default()
        .param("copy", copy)
        .param("attach", attach)
        .param("at", at)
        .select(format!(
            "SELECT 'copied', '', '' FROM system.query_log WHERE {since} AND log_comment = {{copy:String}} \
             AND type = 'QueryFinish'"
        ))
        .select(format!(
            "SELECT 'attempt', substring(log_comment, length({{attach:String}}) + 1), toString(type) \
             FROM system.query_log WHERE {since} AND startsWith(log_comment, {{attach:String}})"
        ))
        .select(
            "SELECT 'whole', '', '' FROM system.one \
             WHERE toUnixTimestamp64Milli(now64(3)) - toInt64(uptime()) * 1000 < {at:Int64}",
        )
}

/// What the answer to [`log`] says about each of these partitions.
pub(crate) fn trails<'a>(sight: &Sight, partitions: impl Iterator<Item = &'a String>) -> BTreeMap<String, Trail> {
    let there = |kind: &str| sight.of(kind).next().is_some();
    let (copied, whole) = (there("copied"), there("whole"));
    let trail = |partition: &String| {
        let own = sight.of("attempt").filter(|(name, _)| name == partition);
        let attempts = own.map(|(_, end)| end.to_owned()).collect();
        (partition.clone(), Trail { copied, whole, attempts })
    };
    partitions.map(trail).collect()
}

/// Inserts that are under way and may have begun before the exchange. An insert into another table may
/// write to this one through a materialized view, so all of them count.
pub(crate) fn inserts(own: &str) -> Look {
    Look::default()
        .select(
            "SELECT 'insert', query_id, '' FROM system.processes WHERE query_kind IN ('Insert', 'AsyncInsertFlush') \
             AND NOT startsWith(Settings['log_comment'], {tag:String})",
        )
        .param("tag", own)
}

/// Engines that take rows from elsewhere all the time.
const STREAMS: [&str; 6] = ["Kafka", "RabbitMQ", "NATS", "FileLog", "S3Queue", "AzureQueue"];

/// Tables of the engine Merge, which show the rows of every table whose name matches a pattern.
pub(crate) fn merges() -> Look {
    Look::default()
        .select("SELECT 'merge', concat(database, '.', name), engine_full FROM system.tables WHERE engine = 'Merge'")
}

/// A question that is 1 if a Merge table with this definition reads one of the tables `a` and `b` of the
/// database `d`. `None` when the definition is not as expected.
pub(crate) fn reads_too(engine_full: &str) -> Option<String> {
    let string = |text: &str| {
        let mut tokens = Lexer::new(text).filter(Token::is_significant);
        matches!((tokens.next(), tokens.next()), (Some(token), None) if token.kind == TokenKind::String)
    };
    let (_, arguments) = Scan::new(engine_full).engine()?;
    let [database, tables, ..] = arguments[..] else { return None };
    let database = match database.strip_prefix("REGEXP(").and_then(|rest| rest.strip_suffix(')')) {
        Some(pattern) => string(pattern).then(|| format!("match({{d:String}}, {pattern})"))?,
        None => string(database).then(|| format!("{{d:String}} = {database}"))?,
    };
    string(tables)
        .then(|| format!("SELECT {database} AND (match({{a:String}}, {tables}) OR match({{b:String}}, {tables}))"))
}

/// Views around a table.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Views {
    /// Views that read the table, with their queries.
    pub readers: BTreeMap<String, String>,
    /// Views that write to it on a schedule.
    pub refreshed: BTreeSet<String>,
    /// Views that bring rows from a stream to it, maybe through other tables, with the stream.
    pub streams: BTreeMap<String, String>,
}

pub(crate) fn views_look() -> Look {
    Look::default()
        .select(
            "SELECT 'view', concat(database, '.', name), toJSONString((create_table_query, as_select)) \
             FROM system.tables WHERE engine = 'MaterializedView'",
        )
        .select(
            "SELECT 'source', concat(database, '.', name), toJSONString((engine, \
             arrayMap((d, t) -> concat(d, '.', t), dependencies_database, dependencies_table))) \
             FROM system.tables WHERE notEmpty(dependencies_table)",
        )
}

pub(crate) fn views(sight: &Sight, table: &Name) -> Result<Views, String> {
    let bad = |error: keephouse_core::Error| brief(error);
    let views = sight.json("view").map_err(bad)?.into_iter().collect();
    Ok(follow(&views, &sight.json("source").map_err(bad)?, &table.to_string()))
}

/// From all materialized views with their definitions and queries, and all tables that views read, with
/// their engines and those views.
fn follow(
    views: &BTreeMap<String, (String, String)>,
    sources: &[(String, (String, Vec<String>))],
    table: &str,
) -> Views {
    let mut found = Views::default();
    for reader in sources.iter().filter(|(name, _)| name == table).flat_map(|(_, (_, readers))| readers) {
        let query = views.get(reader).map(|(_, query)| query.clone()).unwrap_or_default();
        found.readers.insert(reader.clone(), query);
    }
    let targets: BTreeMap<&String, (String, bool)> =
        views.iter().filter_map(|(name, (ddl, _))| Some((name, Scan::new(ddl).view_target()?))).collect();
    let mut next = vec![table.to_owned()];
    let mut met: BTreeSet<String> = next.iter().cloned().collect();
    while let Some(target) = next.pop() {
        for (view, (_, refreshed)) in targets.iter().filter(|(_, (to, _))| *to == target) {
            if *refreshed && target == table {
                found.refreshed.insert((*view).clone());
            }
            for (source, (engine, _)) in sources.iter().filter(|(_, (_, readers))| readers.contains(view)) {
                if STREAMS.iter().any(|stream| engine.starts_with(stream)) {
                    found.streams.insert((*view).clone(), format!("{source} ({engine})"));
                }
                if met.insert(source.clone()) {
                    next.push(source.clone());
                }
            }
        }
    }
    found
}

/// Tables of any run of this rebuild that hold rows on their way.
pub(crate) fn stagings(prefix: &str) -> Look {
    Look::default()
        .select(
            "SELECT 'staging', name, '' FROM system.tables WHERE database = 'keephouse' \
             AND startsWith(name, {prefix:String})",
        )
        .param("prefix", prefix)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_update_waits_until_every_part_before_it_has_it() {
        let hash = "patch-ea02084b6ef4705d6a6806d81b6e4bb9-";
        let blocks = |partition: &str, name: &str| Blocks::read(partition, &format!("{partition}_{name}")).unwrap();
        let waits = |partition: &str, parts: &[(&str, bool)]| {
            let of = format!("{hash}{partition}");
            let landed: Vec<Landed> = parts
                .iter()
                .map(|(name, active)| Landed {
                    uuid: String::new(),
                    partition: "-1".into(),
                    blocks: blocks("-1", name),
                    active: *active,
                })
                .collect();
            wait(&[(of.clone(), blocks(&of, "6_6_0_5"))], &landed)
        };
        assert!(waits("-1", &[("4_4_0", true), ("8_8_0", true)]));
        assert!(waits("-1", &[("2_4_1_3", true)]));
        assert!(!waits("-1", &[("4_4_0", false), ("4_4_0_9", true), ("8_8_0", true)]));
        assert!(!waits("-2", &[("4_4_0", true)]));
    }

    #[test]
    fn the_pattern_of_a_merge_table_is_asked_about() {
        assert_eq!(
            reads_too("Merge('shop', '^t\\\\d')").unwrap(),
            "SELECT {d:String} = 'shop' AND (match({a:String}, '^t\\\\d') OR match({b:String}, '^t\\\\d'))"
        );
        assert_eq!(
            reads_too("Merge(REGEXP('^s'), 't', 'shop.t')").unwrap(),
            "SELECT match({d:String}, '^s') AND (match({a:String}, 't') OR match({b:String}, 't'))"
        );
        for other in ["Merge(currentDatabase(), 't')", "Merge('a', concat('b', 'c'))", "Merge('a')", ""] {
            assert_eq!(reads_too(other), None, "{other}");
        }
    }

    #[test]
    fn views_are_followed_up_to_the_stream() {
        let view = |name: &str, target: &str, query: &str| {
            let ddl = format!("CREATE MATERIALIZED VIEW d.{name} {target} (`a` UInt8) AS {query}");
            (format!("d.{name}"), (ddl, query.to_owned()))
        };
        let views = [
            view("in", "TO d.mid", "SELECT a FROM d.queue"),
            view("on", "TO d.t", "SELECT a FROM d.mid"),
            view("daily", "REFRESH EVERY 1 DAY TO d.t", "SELECT 1 AS a"),
            view("out", "TO d.sums", "SELECT a FROM d.t"),
            view("other", "TO d.else", "SELECT a FROM d.queue"),
        ];
        let source = |name: &str, engine: &str, readers: &[&str]| {
            (name.to_owned(), (engine.to_owned(), readers.iter().map(ToString::to_string).collect()))
        };
        let sources = [
            source("d.queue", "Kafka", &["d.in", "d.other"]),
            source("d.mid", "MergeTree", &["d.on"]),
            source("d.t", "MergeTree", &["d.out"]),
        ];
        let found = follow(&views.into_iter().collect(), &sources, "d.t");
        assert_eq!(found.readers, [("d.out".to_owned(), "SELECT a FROM d.t".to_owned())].into());
        assert_eq!(found.refreshed, ["d.daily".to_owned()].into());
        assert_eq!(found.streams, [("d.in".to_owned(), "d.queue (Kafka)".to_owned())].into());
    }
}
