//! Data that no running replica holds, and data that is gone.

use std::collections::{BTreeMap, BTreeSet};

use futures_util::future::join_all;
use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::{Query, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node};
use keephouse_server::system::Replica;
use serde::Deserialize;

use super::facts::{Look, array};
use super::replicas::{note_cut_off, quoted, takes_inserts};
use super::{Seen, ago, finding};

/// A part is copied within seconds. While its only holder restarts, a young part may be missing elsewhere.
const YOUNG_SECS: u64 = 300;

/// A lost part is old news after this. The counter never goes back.
const LOST_NEWS_SECS: u64 = 30 * 86400;

/// Names of parts to list per table. The answer has to fit through the provider's command channel.
const LISTED: usize = 100;

/// Tables to ask about in one query. Each costs Keeper a request per part.
const TOGETHER: usize = 50;

/// A table as one of its replicas sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Table {
    path: String,
    database: String,
    name: String,
    /// Replicas whose parts nobody can fetch now.
    offline: Vec<String>,
    /// Replicas that are there to give what they have.
    online: Vec<String>,
}

impl Table {
    fn seen_by(replica: &Replica) -> Self {
        let named = |wanted: bool| {
            let those = replica.replica_is_active.iter().filter(move |(_, active)| **active == wanted);
            those.map(|(name, _)| name.clone()).collect()
        };
        Self {
            path: replica.zookeeper_path.clone(),
            database: replica.database.clone(),
            name: replica.table.clone(),
            offline: named(false),
            online: named(true),
        }
    }

    fn quoted(&self) -> String {
        quoted(&self.database, &self.name)
    }
}

/// Parts of one table that none of the replicas asked about has.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Missing {
    path: String,
    /// The offline replica that has them. Empty for parts that were asked for by name.
    holder: String,
    count: u64,
    /// The first [`LISTED`], in order.
    parts: Vec<String>,
    oldest_secs: u64,
}

/// Which parts to look for.
#[derive(Clone, Copy)]
enum Wanted<'w> {
    /// Those that the offline replicas have registered in Keeper.
    OfOffline,
    /// Path of the table and name of the part.
    Named(&'w [(String, String)]),
}

/// Where to look for them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Depth {
    /// What the asked server has on its disks, which costs next to nothing.
    Own,
    /// Also what the other running replicas have, and what was dropped on purpose.
    Everywhere,
}

/// The query behind [`missing`].
///
/// A part is not missing when one with a wider range of blocks exists. Both kinds are sorted by their first
/// block, and the largest last block seen so far tells whether one of those before covers this one. To
/// compare each with each would need the product of their numbers in memory. The version of a mutation does
/// not matter: whoever has the rows can change them too.
///
/// `ATTACH PARTITION ... FROM` is on record like `REPLACE PARTITION`, but its range is the first block only and it
/// drops nothing.
fn blocks(tables: &[&Table], wanted: Wanted<'_>, depth: Depth) -> Query {
    let wanted_parts = match wanted {
        Wanted::OfOffline => {
            r"SELECT extract(path, '^(.*)/replicas/[^/]+/parts$') AS table_path,
                extract(path, '/replicas/([^/]+)/parts$') AS holder, false AS held, name,
                greatest(dateDiff('second', ctime, now()), 0) AS age
            FROM system.zookeeper WHERE path IN {offline:Array(String)}"
        }
        Wanted::Named(_) => {
            "SELECT w.1 AS table_path, '' AS holder, false AS held, w.2 AS name, 0 AS age
            FROM (SELECT arrayJoin({names:Array(Tuple(String, String))}) AS w)"
        }
    };
    let elsewhere = match depth {
        Depth::Own => "",
        Depth::Everywhere => {
            r"UNION ALL
            SELECT extract(path, '^(.*)/replicas/[^/]+/parts$'), '', true, name, 0
            FROM system.zookeeper WHERE path IN {online:Array(String)}
            UNION ALL
            SELECT extract(path, '^(.*)/(?:log|replicas/[^/]+/queue)$'), '', true,
                extract(value, '\n(?:drop|drop part|detach|REPLACE_RANGE)\n(?:drop_range_name: )?([^\n]+)') AS range, 0
            FROM system.zookeeper WHERE path IN {work:Array(String)} AND range != ''
                AND NOT (position(value, '\nREPLACE_RANGE\n') > 0
                    AND splitByChar('_', range)[2] = splitByChar('_', range)[3])"
        }
    };
    // Names from the time before custom partition keys read otherwise, and match only themselves.
    let sql = format!(
        "WITH tables AS (
            SELECT t.1 AS path, t.2 AS database, t.3 AS name
            FROM (SELECT arrayJoin({{tables:Array(Tuple(String, String, String))}}) AS t)
        ),
        named AS ({wanted_parts} {elsewhere}),
        blocks AS (
            SELECT table_path, holder, held, name, age, if(odd, name, f[1]) AS partition,
                if(odd, 0, toInt64OrZero(f[2])) AS low, if(odd, 0, toInt64OrZero(f[3])) AS high
            FROM (
                SELECT *, extractGroups(name, '^([^_]+)_([0-9]+)_([0-9]+)_[0-9]+(?:_[0-9]+)?$') AS f,
                    empty(f) OR toInt64OrZero(f[2]) > toInt64OrZero(f[3]) AS odd
                FROM named
            )
            UNION ALL
            SELECT t.path, '', true, '', 0, p.partition_id, toInt64(p.min_block_number), toInt64(p.max_block_number)
            FROM system.parts AS p INNER JOIN tables AS t ON t.database = p.database AND t.name = p.table
            WHERE p.active AND (p.database, p.table) IN (SELECT database, name FROM tables)
        )
        SELECT table_path AS path, holder, count() AS count, max(age) AS oldest_secs,
            arraySlice(arraySort(groupArray(name)), 1, {{listed:UInt32}}) AS parts
        FROM (
            SELECT *, max(if(held, high, -1)) OVER (PARTITION BY table_path, partition ORDER BY low, held DESC
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS reached
            FROM blocks
        )
        WHERE NOT held AND reached < high GROUP BY path, holder ORDER BY path, holder"
    );
    let these = tables.iter().map(|t| vec![t.path.as_str(), &t.database, &t.name]);
    let folders = |of: fn(&Table) -> &Vec<String>| {
        array(tables.iter().flat_map(|t| of(t).iter().map(|name| format!("{}/replicas/{name}/parts", t.path))))
    };
    let query = Query::new(sql).param("tables", tuples(these)).param("listed", LISTED);
    let query = match wanted {
        Wanted::OfOffline => query.param("offline", folders(|t| &t.offline)),
        Wanted::Named(names) => {
            let asked = names.iter().filter(|(path, _)| tables.iter().any(|t| t.path == *path));
            query.param("names", tuples(asked.map(|(path, part)| vec![path.as_str(), part])))
        }
    };
    match depth {
        Depth::Own => query,
        Depth::Everywhere => query.param("online", folders(|t| &t.online)).param("work", work(tables)),
    }
}

/// The value of a parameter that is an array of tuples of strings.
fn tuples<'a>(items: impl Iterator<Item = Vec<&'a str>>) -> String {
    let tuple = |fields: Vec<&str>| format!("({})", fields.into_iter().map(literal).collect::<Vec<_>>().join(","));
    format!("[{}]", items.map(tuple).collect::<Vec<_>>().join(","))
}

/// Where Keeper keeps what the replicas still have to do.
fn work(tables: &[&Table]) -> String {
    array(tables.iter().flat_map(|t| {
        let queues = t.offline.iter().chain(&t.online).map(|name| format!("{}/replicas/{name}/queue", t.path));
        queues.chain([format!("{}/log", t.path)])
    }))
}

/// Tables and places that could not be looked at, each with the reason.
type Unseen = Vec<(String, String)>;

/// Ask one server about many tables. When that is too much for it at once, ask table by table, so that one
/// large table does not hide the others.
async fn each_table<T: serde::de::DeserializeOwned>(
    look: &Look<'_>,
    node: &Node,
    tables: &[Table],
    unseen: &mut Unseen,
    query: impl Fn(&[&Table]) -> Query,
) -> Vec<T> {
    let mut rows = Vec::new();
    for some in tables.chunks(TOGETHER) {
        let some: Vec<_> = some.iter().collect();
        match look.rows(node, query(&some)).await {
            Ok(more) => rows.extend(more),
            Err(Error::Sql { code: Some(_), .. }) if some.len() > 1 => {
                for table in some {
                    match look.rows(node, query(&[table])).await {
                        Ok(more) => rows.extend(more),
                        Err(error) => unseen.push((node.name.clone(), format!("{}: {error}", table.quoted()))),
                    }
                }
            }
            Err(error) => {
                let names: Vec<_> = some.iter().map(|table| table.quoted()).collect();
                unseen.push((node.name.clone(), format!("{}: {error}", names.join(", "))));
            }
        }
    }
    rows
}

async fn missing(
    look: &Look<'_>,
    node: &Node,
    tables: &[Table],
    unseen: &mut Unseen,
    wanted: Wanted<'_>,
    depth: Depth,
) -> Vec<Missing> {
    each_table(look, node, tables, unseen, |some| blocks(some, wanted, depth)).await
}

/// A part that a replica still has to get or to make.
#[derive(Debug, Clone, Deserialize)]
struct Task {
    path: String,
    part: String,
    /// What it will be merged from. Empty when the part itself has to be copied.
    sources: Vec<String>,
}

const TASKS: &str = r"SELECT DISTINCT extract(entry.path, '^(.*)/(?:log|replicas/[^/]+/queue)$') AS path,
    extract(value, '\n(?:get|attach|into)\n([^\n]+)') AS part,
    arrayFilter(name -> name != '', splitByChar('\n', extract(value, '(?s)\nmerge\n(.+?)\ninto\n'))) AS sources
FROM system.zookeeper AS entry WHERE entry.path IN {work:Array(String)}
    AND splitByChar('_', part)[1] IN {partitions:Array(String)}
LIMIT 10000";

/// What Keeper says about the replication log of a table and about how far a replica has read it.
#[derive(Debug, Deserialize)]
struct Mark {
    path: String,
    name: String,
    value: String,
}

const MARKS: &str = "SELECT path, name, value FROM system.zookeeper
    WHERE path IN {replicas:Array(String)} AND name IN ('log_pointer', 'is_lost')
UNION ALL
SELECT path, 'start', min(name) FROM system.zookeeper WHERE path IN {logs:Array(String)} GROUP BY path";

/// The entry the log begins with and the one the replica has to read next, when there is a gap between them.
/// Then nobody can say what was dropped while the replica was away.
fn forgotten(marks: &[Mark], path: &str, holder: &str) -> Option<(u64, u64)> {
    let replica = format!("{path}/replicas/{holder}");
    let mark = |path: &str, name: &str| marks.iter().find(|m| m.path == path && m.name == name);
    let start = mark(&format!("{path}/log"), "start")?.value.strip_prefix("log-")?.parse().ok()?;
    let next = mark(&replica, "log_pointer").and_then(|m| m.value.parse().ok()).unwrap_or(0);
    let is_lost = mark(&replica, "is_lost").is_some_and(|m| m.value == "1");
    (is_lost || next < start).then_some((start, next))
}

/// The rows of a part, which stay the same when a mutation changes them: partition, first and last block.
fn blocks_of(part: &str) -> &str {
    part.match_indices('_').nth(2).map_or(part, |(end, _)| &part[..end])
}

/// What has to exist somewhere so that `part` can be made: the part itself, or what the merges that are still
/// to run start from.
fn origins<'t>(part: &'t str, merges: &BTreeMap<&str, &'t Vec<String>>) -> BTreeSet<&'t str> {
    let (mut open, mut seen, mut origins) = (vec![part], BTreeSet::new(), BTreeSet::new());
    while let Some(part) = open.pop() {
        match merges.get(blocks_of(part)) {
            Some(sources) if seen.insert(part) => open.extend(sources.iter().map(String::as_str)),
            _ => drop(origins.insert(part)),
        }
    }
    origins
}

/// Parts that a server tries to copy and finds on no running replica.
#[derive(Debug, Deserialize)]
struct Hopeless {
    path: String,
    count: u64,
    parts: Vec<String>,
    oldest_secs: u64,
}

const HOPELESS: &str = "SELECT r.zookeeper_path AS path, count() AS count,
    arraySlice(arraySort(groupArray(q.new_part_name)), 1, {listed:UInt32}) AS parts,
    max(greatest(dateDiff('second', q.create_time, now()), 0)) AS oldest_secs
FROM system.replication_queue AS q
INNER JOIN (SELECT database, table, zookeeper_path FROM system.replicas) AS r
    ON r.database = q.database AND r.table = q.table
WHERE position(q.last_exception, 'NO_REPLICA_HAS_PART') > 0 AND q.type IN ('GET_PART', 'ATTACH_PART')
    AND NOT q.is_currently_executing
GROUP BY path ORDER BY path";

/// Tables in another Keeper than the usual one, which `system.zookeeper` shows only when asked for by name.
const ELSEWHERE: &str = "SELECT zookeeper_path AS path FROM system.replicas WHERE zookeeper_name != 'default'";

pub(super) async fn nobody_has(look: &Look<'_>) -> Seen {
    #[derive(Deserialize)]
    struct Elsewhere {
        path: String,
    }
    let ask = |node| async move {
        let replicas = look.replicas(node).await?;
        let hopeless = look.rows::<Hopeless>(node, Query::new(HOPELESS).param("listed", LISTED)).await?;
        let elsewhere = look.rows::<Elsewhere>(node, Query::new(ELSEWHERE)).await?;
        Ok((replicas, hopeless, elsewhere))
    };
    let (answers, mut gaps) = look.servers_say(ask).await;

    // Everything else is in Keeper, so one server per table is enough.
    let mut tables: BTreeMap<String, (&Node, Table)> = BTreeMap::new();
    let mut waiting: BTreeMap<&str, Hopeless> = BTreeMap::new();
    let mut cut_off: Vec<(&Node, Vec<Table>)> = Vec::new();
    for (node, (replicas, hopeless, elsewhere)) in &answers {
        note_cut_off(look, &mut gaps, node, replicas);
        if !elsewhere.is_empty() {
            let count = elsewhere.len();
            gaps.add(&node.name, format!("{count} of its tables use another Keeper, which this check does not ask"));
        }
        cut_off.push((node, replicas.iter().filter(|r| !takes_inserts(r)).map(Table::seen_by).collect()));
        for replica in replicas.iter().filter(|r| takes_inserts(r)) {
            if !elsewhere.iter().any(|e| e.path == replica.zookeeper_path) {
                tables.entry(replica.zookeeper_path.clone()).or_insert_with(|| (*node, Table::seen_by(replica)));
            }
        }
        for more in hopeless {
            let all = waiting.entry(&more.path).or_insert_with(|| Hopeless {
                path: more.path.clone(),
                count: 0,
                parts: Vec::new(),
                oldest_secs: 0,
            });
            all.count = all.count.max(more.count);
            all.oldest_secs = all.oldest_secs.max(more.oldest_secs);
            all.parts.extend(more.parts.iter().filter(|p| !all.parts.contains(p)).cloned().collect::<Vec<_>>());
        }
    }

    let mut by_server: BTreeMap<_, (&Node, Vec<Table>)> = BTreeMap::new();
    for (node, table) in tables.into_values() {
        by_server.entry(&node.id).or_insert_with(|| (node, Vec::new())).1.push(table);
    }
    let (waiting, cut_off) = (&waiting, &cut_off);
    let asked = by_server.into_values().map(|(node, tables)| async move {
        tokio::join!(only_offline(look, node, &tables), nowhere(look, node, &tables, waiting, cut_off))
    });
    let mut findings = Vec::new();
    for ((offline, some), (nowhere, others)) in join_all(asked).await {
        findings.extend(offline.into_iter().chain(nowhere));
        for (place, reason) in some.into_iter().chain(others) {
            gaps.add(place, reason);
        }
    }
    (findings, gaps)
}

/// Parts that offline replicas have and no running one does.
async fn only_offline(look: &Look<'_>, node: &Node, tables: &[Table]) -> (Vec<Finding>, Unseen) {
    let mut unseen = Vec::new();
    let mut tables: Vec<_> = tables.iter().filter(|t| !t.offline.is_empty()).cloned().collect();
    let mut found = Vec::new();
    for depth in [Depth::Own, Depth::Everywhere] {
        found = missing(look, node, &tables, &mut unseen, Wanted::OfOffline, depth).await;
        tables.retain(|t| found.iter().any(|m| m.path == t.path));
    }
    if found.is_empty() {
        return (Vec::new(), unseen);
    }

    let partition = |part: &String| part.split('_').next().unwrap_or_default().to_owned();
    let partitions: BTreeSet<_> = found.iter().flat_map(|m| m.parts.iter().map(partition)).collect();
    let partitions = array(partitions);
    let tasks: Vec<Task> = each_table(look, node, &tables, &mut unseen, |some| {
        Query::new(TASKS).param("work", work(some)).param("partitions", &partitions)
    })
    .await;
    let marks: Vec<Mark> = each_table(look, node, &tables, &mut unseen, |some| {
        let replicas = some.iter().flat_map(|t| t.offline.iter().map(|name| format!("{}/replicas/{name}", t.path)));
        let logs = some.iter().map(|t| format!("{}/log", t.path));
        Query::new(MARKS).param("replicas", array(replicas)).param("logs", array(logs))
    })
    .await;

    // The offline replica may have done a merge that the others still have to do. They need only its sources.
    let of = |path: &str| tasks.iter().filter(move |t| t.path == path).collect::<Vec<_>>();
    let origins_of = |m: &Missing| -> BTreeMap<String, BTreeSet<String>> {
        let tasks = of(&m.path);
        let merges = tasks.iter().filter(|t| !t.sources.is_empty()).map(|t| (blocks_of(&t.part), &t.sources)).collect();
        let owned = |part: &String| (part.clone(), origins(part, &merges).into_iter().map(str::to_owned).collect());
        m.parts.iter().map(owned).collect()
    };
    let origins: Vec<_> = found.iter().map(origins_of).collect();
    let wanted: BTreeSet<_> = found
        .iter()
        .zip(&origins)
        .flat_map(|(m, origins)| origins.values().flatten().map(|part| (m.path.clone(), part.clone())))
        .collect();
    let wanted: Vec<_> = wanted.into_iter().collect();
    let gone = missing(look, node, &tables, &mut unseen, Wanted::Named(&wanted), Depth::Everywhere).await;

    let mut findings = Vec::new();
    for (mut missing, origins) in found.into_iter().zip(origins) {
        let Some(table) = tables.iter().find(|t| t.path == missing.path) else { continue };
        let is_gone = |part: &String| gone.iter().any(|m| m.path == missing.path && m.parts.contains(part));
        let before = missing.parts.len();
        let parts = std::mem::take(&mut missing.parts);
        missing.parts =
            parts.into_iter().filter(|part| origins.get(part).is_some_and(|o| o.iter().any(is_gone))).collect();
        missing.count -= (before - missing.parts.len()) as u64;
        if missing.parts.is_empty() {
            // The first ones are no loss, and nobody looked at the rest.
            if missing.count > 0 {
                let (table, more, holder) = (table.quoted(), missing.count, &missing.holder);
                let reason = format!("{table}: {more} more parts of replica `{holder}` were not looked up");
                unseen.push((node.name.clone(), reason));
            }
            continue;
        }
        let mut forgotten = forgotten(&marks, &missing.path, &missing.holder);
        // What a running replica still has to get was not dropped.
        let asked_for = |part: &String| of(&missing.path).iter().any(|t| blocks_of(&t.part) == blocks_of(part));
        if forgotten.is_some() && missing.parts.iter().any(asked_for) {
            let parts = std::mem::take(&mut missing.parts);
            missing.parts = parts.into_iter().filter(asked_for).collect();
            missing.count = missing.parts.len() as u64;
            forgotten = None;
        }
        findings.push(judge_offline(table, &missing, forgotten));
    }
    (findings, unseen)
}

/// Parts that the running replicas wait for, and that not even an offline one has.
///
/// `cut_off` are copies that get no answer from Keeper. When Keeper has no record of one, it does not show its
/// parts either, though they are still on the disk of that server.
async fn nowhere(
    look: &Look<'_>,
    node: &Node,
    tables: &[Table],
    waiting: &BTreeMap<&str, Hopeless>,
    cut_off: &[(&Node, Vec<Table>)],
) -> (Vec<Finding>, Unseen) {
    let mut unseen = Vec::new();
    let tables: Vec<_> = tables.iter().filter(|t| waiting.contains_key(t.path.as_str())).cloned().collect();
    let everybody = |t: &Table| Table { online: t.online.iter().chain(&t.offline).cloned().collect(), ..t.clone() };
    let tables: Vec<_> = tables.iter().map(everybody).collect();
    let named: Vec<_> =
        waiting.values().flat_map(|w| w.parts.iter().map(|part| (w.path.clone(), part.clone()))).collect();
    let mut found = missing(look, node, &tables, &mut unseen, Wanted::Named(&named), Depth::Everywhere).await;
    for (holder, copies) in cut_off {
        let copies: Vec<_> = copies.iter().filter(|c| found.iter().any(|m| m.path == c.path)).cloned().collect();
        let still: Vec<_> =
            found.iter().flat_map(|m| m.parts.iter().map(|part| (m.path.clone(), part.clone()))).collect();
        let lacks = missing(look, holder, &copies, &mut unseen, Wanted::Named(&still), Depth::Own).await;
        let on_disk = |path: &str, part: &String| {
            copies.iter().any(|c| c.path == path) && !lacks.iter().any(|m| m.path == path && m.parts.contains(part))
        };
        for Missing { path, parts, count, .. } in &mut found {
            let before = parts.len();
            parts.retain(|part| !on_disk(path, part));
            *count -= (before - parts.len()) as u64;
        }
        found.retain(|m| !m.parts.is_empty());
    }
    let judged = found.iter().filter_map(|missing| {
        let table = tables.iter().find(|t| t.path == missing.path)?;
        let waiting = waiting.get(missing.path.as_str())?;
        let is_cut = waiting.count > LISTED as u64;
        Some(judge_nowhere(table, &Missing { oldest_secs: waiting.oldest_secs, ..missing.clone() }, is_cut))
    });
    (judged.collect(), unseen)
}

fn listed(missing: &Missing) -> String {
    let shown = missing.parts.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
    let more = if missing.count > 5 { ", ..." } else { "" };
    format!("{} part(s), the oldest {} old: {shown}{more}", missing.count, ago(missing.oldest_secs))
}

fn judge_offline(table: &Table, missing: &Missing, forgotten: Option<(u64, u64)>) -> Finding {
    let holder = &missing.holder;
    let subject = format!("{}.{} on {holder}", table.database, table.name);
    let mut evidence = vec![listed(missing), format!("replica {holder} is offline")];
    if let Some((start, next)) = forgotten {
        evidence.push(format!(
            "the replication log starts at entry {start}, and this replica had read up to entry {next}: what was dropped \
             in between is no longer on record"
        ));
        return finding(
            Severity::Warning,
            subject,
            "an offline replica has parts that no running one has or asks for: either they were dropped while it was \
             away, or these rows are nowhere else",
            evidence,
            format!(
                "Look for the parts by name in system.part_log on the running servers, as far back as it goes. One that is \
                 there was held and then dropped or merged, so nothing is lost. For the others bring {holder} back with its \
                 disk. It then sets them aside in system.detached_parts under names that begin with clone_: take that \
                 prefix off the directory, and run ALTER TABLE {} ATTACH PART with the rest of the name. Do that with no \
                 other part named clone_: the running servers have its rows too. Until then do \
                 not run SYSTEM DROP REPLICA {} and do not delete that disk",
                table.quoted(),
                literal(holder)
            ),
        );
    }
    if missing.oldest_secs < YOUNG_SECS {
        return finding(
            Severity::Info,
            subject,
            "the newest rows are only on a replica that just went offline, as can happen while it restarts",
            evidence,
            "Wait for it to come back. Until then do not drop the replica or its disk",
        );
    }
    finding(
        Severity::Critical,
        subject,
        "some rows are only on a replica that is offline",
        evidence,
        format!(
            "Bring {holder} back with its disk; the others then copy the parts on their own. Until then do not run SYSTEM \
             DROP REPLICA {} and do not delete that disk: either one makes the loss final",
            literal(holder)
        ),
    )
}

fn judge_nowhere(table: &Table, missing: &Missing, is_cut: bool) -> Finding {
    let subject = format!("{}.{}", table.database, table.name);
    let mut evidence = vec![listed(missing)];
    if is_cut {
        evidence.push(format!("only the first {LISTED} parts that a replica waits for were looked up"));
    }
    if missing.oldest_secs < YOUNG_SECS {
        let message = "a replica waits for rows that no running replica has, as can happen while one restarts";
        return finding(Severity::Info, subject, message, evidence, "Run the check again in a few minutes");
    }
    let partition = missing.parts.first().and_then(|part| part.split('_').next()).unwrap_or_default();
    finding(
        Severity::Critical,
        subject,
        "replicas wait for rows that no replica has",
        evidence,
        format!(
            "Look for the parts in system.detached_parts on every server, on the disks of removed machines and in backups. \
             If they are gone and the partition holds nothing else, ALTER TABLE {} DROP PARTITION ID {} ends the wait",
            table.quoted(),
            literal(partition)
        ),
    )
}

pub(super) async fn lost(look: &Look<'_>) -> Seen {
    #[derive(Deserialize)]
    struct Counted {
        path: String,
        secs_ago: u64,
    }
    let ask = |node| async move {
        let replicas = look.replicas(node).await?;
        let mut when = Ok(Vec::new());
        if replicas.iter().any(|r| r.lost_part_count > 0) {
            // Keeper remembers when the counter last changed. Without that the loss is still a fact.
            let query = Query::new(
                "SELECT path, greatest(dateDiff('second', mtime, now()), 0) AS secs_ago FROM system.zookeeper
                WHERE path IN (SELECT zookeeper_path FROM system.replicas WHERE lost_part_count > 0)
                    AND name = 'lost_part_count'",
            );
            when = look.rows::<Counted>(node, query).await.map_err(|error| brief(&error));
        }
        Ok((replicas, when))
    };
    let (answers, mut gaps) = look.servers_say(ask).await;
    // The counter is in Keeper, so every replica of the table reports the same loss.
    let mut tables = BTreeMap::new();
    for (node, (replicas, when)) in &answers {
        note_cut_off(look, &mut gaps, node, replicas);
        for replica in replicas.iter().filter(|r| r.lost_part_count > 0) {
            let when = when.as_ref().map_err(String::as_str).and_then(|counted| {
                let of_table = counted.iter().find(|c| c.path == replica.zookeeper_path);
                of_table.map(|c| c.secs_ago).ok_or("Keeper does not say")
            });
            tables.entry(&replica.zookeeper_path).or_insert_with(|| judge_lost(replica, node, when));
        }
    }
    (tables.into_values().collect(), gaps)
}

/// `when` is how many seconds ago, or why nobody knows.
fn judge_lost(replica: &Replica, node: &Node, when: Result<u64, &str>) -> Finding {
    let last = match when {
        Ok(secs) => format!("the last one {} ago", ago(secs)),
        Err(why) => format!("when the last one was lost is unknown: {why}"),
    };
    let evidence = vec![format!("{} part(s) lost since the table was created", replica.lost_part_count), last];
    finding(
        if when.is_ok_and(|secs| secs > LOST_NEWS_SECS) { Severity::Info } else { Severity::Warning },
        format!("{}.{} on {} and its replicas", replica.database, replica.table, node.name),
        "ClickHouse gave up waiting for parts that no replica had and put empty ones in their place, so rows are missing \
         while every other number looks healthy",
        evidence,
        "The rows may still be on a disk that ClickHouse does not ask: look for them on stopped servers and old disks and \
         in system.detached_parts on every server, and delete none of these before. If they are not there, restore them \
         from a backup or from their source. To insert the same rows again set deduplicate_insert = 'disable', or \
         ClickHouse drops them as duplicates. The counter never goes back; the finding becomes information after 30 days",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> Table {
        Table {
            path: "/ev".into(),
            database: "app".into(),
            name: "ev".into(),
            offline: vec!["r2".into()],
            online: vec!["r1".into()],
        }
    }

    fn missing(oldest_secs: u64) -> Missing {
        Missing { path: "/ev".into(), holder: "r2".into(), count: 1, parts: vec!["all_1_1_0".into()], oldest_secs }
    }

    #[test]
    fn a_part_that_a_merge_makes_needs_only_the_first_parts() {
        let merge = |parts: &[&str]| parts.iter().map(|&p| p.to_owned()).collect::<Vec<_>>();
        let (first, second) = (merge(&["all_1_1_0", "all_2_2_0"]), merge(&["all_1_2_1", "all_3_3_0"]));
        let merges = BTreeMap::from([("all_1_2", &first), ("all_1_3", &second)]);
        assert_eq!(origins("all_1_3_2_9", &merges), BTreeSet::from(["all_1_1_0", "all_2_2_0", "all_3_3_0"]));
        assert_eq!(origins("all_4_4_0", &merges), BTreeSet::from(["all_4_4_0"]));
        // An entry that names itself must not keep this going for ever.
        let itself = merge(&["all_5_5_0"]);
        assert_eq!(origins("all_5_5_0", &BTreeMap::from([("all_5_5", &itself)])), BTreeSet::from(["all_5_5_0"]));
    }

    #[test]
    fn a_log_that_was_cut_after_the_replica_left_proves_nothing() {
        let marks = |start: &str, next: &str, lost: &str| {
            let mark = |path: &str, name: &str, value: &str| Mark {
                path: path.into(),
                name: name.into(),
                value: value.into(),
            };
            [
                mark("/ev/log", "start", start),
                mark("/ev/replicas/r2", "log_pointer", next),
                mark("/ev/replicas/r2", "is_lost", lost),
            ]
        };
        assert_eq!(forgotten(&marks("log-0000000005", "5", "0"), "/ev", "r2"), None);
        assert_eq!(forgotten(&marks("log-0000000006", "5", "0"), "/ev", "r2"), Some((6, 5)));
        assert_eq!(forgotten(&marks("log-0000000002", "5", "1"), "/ev", "r2"), Some((2, 5)));
        let (is_new, old) = (
            judge_offline(&table(), &missing(10), Some((6, 5))),
            judge_offline(&table(), &missing(9000), Some((6, 5))),
        );
        assert_eq!((is_new.severity, old.severity), (Severity::Warning, Severity::Warning));
    }

    #[test]
    fn young_parts_are_no_alarm() {
        let severity = |secs| {
            let m = missing(secs);
            [judge_offline(&table(), &m, None).severity, judge_nowhere(&table(), &m, false).severity]
        };
        assert_eq!(severity(300), [Severity::Critical; 2]);
        assert_eq!(severity(299), [Severity::Info; 2]);
    }

    #[test]
    fn a_loss_is_old_news_after_a_month() {
        let node = keephouse_testkit::SimCluster::shape(1, 2).build().node("s1r1");
        let replica = Replica { lost_part_count: 2, ..super::super::replicas::tests::replica("s1r1") };
        let severity = |secs| judge_lost(&replica, &node, secs).severity;
        assert_eq!(severity(Ok(30 * 86400)), Severity::Warning);
        assert_eq!(severity(Ok(30 * 86400 + 1)), Severity::Info);
        assert_eq!(severity(Err("no answer")), Severity::Warning, "nobody knows when");
    }
}
