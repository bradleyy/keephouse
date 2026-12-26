//! Which data parts one side has and the other does not.
//!
//! A part is covered when the other side has a part of the same partition with at least the same
//! blocks and the same mutations. Comparing names is not enough: replicas merge at different times.
//!
//! This is true of active parts only. A merge also spans the numbers of parts that were detached or
//! dropped before it, so a part that covers a detached one may lack its rows.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use keephouse_core::sql::{Query, Sql, literal};
use keephouse_core::{Node, Result};
use serde::Deserialize;

/// Tables asked about in one query.
const BATCH: usize = 50;

/// The length of a list in one query. The server takes no parameter over 128 KiB.
const LONGEST: usize = 60_000;

/// A Keeper path of a table, with the name of a replica or of a part.
pub type At = (String, String);

pub enum Wanted {
    /// Every part these replicas are registered with.
    Of(Vec<At>),
    Parts(Vec<At>),
}

pub enum Held<'a> {
    /// The active parts of the node that is asked.
    Here,
    /// Every part these replicas are registered with.
    By(&'a [At]),
}

/// Uncovered parts of one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Uncovered {
    pub total: u64,
    /// All of them, or only a few when there are more than was asked for.
    pub names: Vec<String>,
}

impl Uncovered {
    pub fn is_cut_short(&self) -> bool {
        self.names.len() as u64 != self.total
    }
}

/// Those that none of the others contains. A part that was merged stays registered for some minutes next to the one that
/// has its rows now, and whoever counts what is lost must not count both.
pub fn outermost<'a>(names: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
    let read = |name: &'a str| {
        let fields: Vec<&str> = name.split('_').collect();
        let number = |at: usize| fields.get(at).map_or(Some(0), |field| field.parse::<u64>().ok());
        let (partition, first, last) = (*fields.first()?, number(1)?, number(2)?);
        (4..=5).contains(&fields.len()).then_some(())?;
        Some((partition, first, Reverse(last), Reverse(number(4)?), Reverse(number(3)?)))
    };
    let (mut parts, odd): (Vec<_>, Vec<_>) =
        names.into_iter().map(|name| (read(name), name)).partition(|(fields, _)| fields.is_some());
    // They are nested or apart, so one that contains another comes before it.
    parts.sort_unstable();
    let mut cover = None;
    parts.retain(|(fields, _)| {
        let Some((partition, _, Reverse(last), Reverse(mutation), _)) = *fields else { return true };
        let within = cover.filter(|(of, until, _)| *of == partition && last <= *until);
        let is_inside = within.is_some_and(|(_, _, with)| mutation <= with);
        if within.is_none() {
            cover = Some((partition, last, mutation));
        }
        !is_inside
    });
    parts.into_iter().chain(odd).map(|(_, name)| name).collect()
}

fn pair((path, name): &At) -> String {
    format!("({},{})", literal(path), literal(name))
}

fn pairs<'a>(list: impl IntoIterator<Item = &'a At>) -> String {
    format!("[{}]", list.into_iter().map(pair).collect::<Vec<_>>().join(","))
}

/// With the comma after it.
fn length<'a>(list: impl IntoIterator<Item = &'a At>) -> usize {
    list.into_iter().map(|at| pair(at).len() + 1).sum()
}

/// What one query asks about.
#[derive(Default)]
struct Batch<'a> {
    paths: usize,
    wanted: Vec<&'a At>,
    /// Who holds the tables of `wanted`.
    held: BTreeSet<&'a At>,
}

/// Split a question into queries the server accepts. A part or a replica is only ever compared with
/// what is held for the same path, so that much goes together.
fn batches<'a>(wanted: &'a Wanted, held: &'a [At]) -> Vec<Batch<'a>> {
    let by_path = |list: &'a [At]| {
        let mut by_path: BTreeMap<&str, BTreeSet<&At>> = BTreeMap::new();
        for at in list {
            by_path.entry(&at.0).or_default().insert(at);
        }
        by_path
    };
    let (Wanted::Of(list) | Wanted::Parts(list)) = wanted;
    let holders = by_path(held);
    let mut all: Vec<Batch<'a>> = Vec::new();
    for (path, list) in by_path(list) {
        let mut pieces: Vec<Vec<&At>> = Vec::new();
        let mut size = 0;
        for at in list {
            size += pair(at).len() + 1;
            match pieces.last_mut() {
                // A part that two replicas have counts once, so these stay in one query. They are few.
                Some(piece) if size <= LONGEST || matches!(wanted, Wanted::Of(_)) => piece.push(at),
                _ => {
                    size = pair(at).len() + 1;
                    pieces.push(vec![at]);
                }
            }
        }
        let held = holders.get(path).cloned().unwrap_or_default();
        for piece in pieces {
            let fits = |batch: &&mut Batch<'_>| {
                let wanted = batch.wanted.iter().chain(&piece).copied();
                let held = batch.held.iter().chain(&held).copied();
                batch.paths < BATCH && length(wanted) <= LONGEST && length(held) <= LONGEST
            };
            match all.last_mut().filter(fits) {
                Some(batch) => {
                    batch.paths += 1;
                    batch.wanted.extend(piece);
                    batch.held.extend(&held);
                }
                None => all.push(Batch { paths: 1, wanted: piece, held: held.clone() }),
            }
        }
    }
    all
}

/// Partition, first and last block, and mutation. No partition id contains `_`.
const FIELDS: &str = r"extractGroups(name, '^([^_]+)_(\\d+)_(\\d+)_\\d+(?:_(\\d+))?$')";

fn registered(parameter: &str) -> String {
    // The path is part of the join, so that a part never counts for another table. The directories are given as
    // a list, because it depends on many settings whether the server sees the paths that a subquery finds.
    format!(
        "SELECT a.path AS path, z.name AS name FROM (
            SELECT path, name FROM system.zookeeper
            WHERE zookeeperName = {{keeper:String}} AND path IN {{{parameter}_dirs:Array(String)}}
        ) AS z INNER JOIN (
            SELECT p.1 AS path, concat(p.1, '/replicas/', p.2, '/parts') AS dir
            FROM (SELECT arrayJoin({{{parameter}:Array(Tuple(String, String))}}) AS p)
        ) AS a ON a.dir = z.path"
    )
}

/// The Keeper directories with the parts of these replicas.
fn directories<'a>(replicas: impl IntoIterator<Item = &'a At>) -> String {
    let all = replicas.into_iter().map(|(path, replica)| literal(&format!("{path}/replicas/{replica}/parts")));
    format!("[{}]", all.collect::<Vec<_>>().join(","))
}

/// The parts of `wanted` that `held` does not cover, by Keeper path. `node` is the one that is
/// asked. It must be connected to `keeper`, the name of the Keeper all of the paths are in.
///
/// At most `names` names are listed for each table; of longer lists only a few.
async fn uncovered(
    sql: &dyn Sql,
    node: &Node,
    keeper: &str,
    wanted: &Wanted,
    held: &Held<'_>,
    names: usize,
) -> Result<BTreeMap<String, Uncovered>> {
    #[derive(Deserialize)]
    struct Row {
        path: String,
        name: String,
        total: u64,
    }
    let wanted_from = match wanted {
        Wanted::Of(_) => registered("wanted"),
        Wanted::Parts(_) => {
            "SELECT p.1 AS path, p.2 AS name FROM (SELECT arrayJoin({wanted:Array(Tuple(String, String))}) AS p)".into()
        }
    };
    let held_from = match held {
        Held::Here => "SELECT r.zookeeper_path AS path, p.name AS name FROM system.parts AS p
            INNER JOIN system.replicas AS r ON r.database = p.database AND r.table = p.table
            WHERE p.active AND r.zookeeper_name = {keeper:String}"
            .into(),
        Held::By(_) => registered("held"),
    };
    // Parts are nested or apart, and one that covers another has at least its mutation. So of the parts that
    // start no later, the one that ends last decides. Comparing each with each takes gigabytes for a table
    // that gets an insert a second.
    let statement = format!(
        "WITH wanted AS (SELECT DISTINCT path, name, false AS is_held FROM ({wanted_from})),
        parts AS (
            SELECT path, name, is_held, empty(f) AS is_odd, f[1] AS partition,
                toUInt64OrZero(f[2]) AS first, toUInt64OrZero(f[3]) AS last, toUInt64OrZero(f[4]) AS mutation
            FROM (SELECT path, name, is_held, {FIELDS} AS f FROM (
                SELECT path, name, is_held FROM wanted UNION ALL SELECT path, name, true AS is_held FROM ({held_from})
            ))
        )
        SELECT path, name, total FROM (
            SELECT path, name, count() OVER (PARTITION BY path) AS total,
                row_number() OVER (PARTITION BY path ORDER BY name) AS n
            FROM (
                SELECT path, name, is_held, is_odd, last, mutation,
                    max(if(is_held AND NOT is_odd, (last + 1, mutation), (toUInt64(0), toUInt64(0)))) OVER (
                        PARTITION BY path, partition ORDER BY first, last DESC, is_held DESC
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) AS cover
                FROM parts
            ) WHERE NOT is_held AND (is_odd OR cover.1 <= last OR cover.2 < mutation)
        ) WHERE total <= {{names:UInt64}} OR n <= 3 ORDER BY path, name"
    );
    let holders = match held {
        Held::Here => &[],
        Held::By(list) => *list,
    };
    let mut found: BTreeMap<String, Uncovered> = BTreeMap::new();
    for batch in batches(wanted, holders) {
        let mut query = Query::new(&statement).param("names", names).param("keeper", keeper);
        if let Wanted::Of(_) = wanted {
            query = query.param("wanted_dirs", directories(batch.wanted.iter().copied()));
        }
        query = query.param("wanted", pairs(batch.wanted));
        if let Held::By(_) = held {
            query = query.param("held_dirs", directories(batch.held.iter().copied()));
            query = query.param("held", pairs(batch.held));
        }
        let mut totals: BTreeMap<String, u64> = BTreeMap::new();
        for row in sql.query(node, &query).await?.decode::<Row>()? {
            totals.insert(row.path.clone(), row.total);
            found.entry(row.path).or_insert(Uncovered { total: 0, names: Vec::new() }).names.push(row.name);
        }
        // The parts of one table can take several queries.
        for (path, total) in totals {
            if let Some(parts) = found.get_mut(&path) {
                parts.total += total;
            }
        }
    }
    Ok(found)
}

/// Merges and mutations a replica still has to do for its tables in one Keeper: the part each makes, and the
/// parts it needs.
pub type Pending = HashMap<At, Vec<String>>;

/// # Errors
/// When the node cannot be asked.
pub async fn pending(sql: &dyn Sql, node: &Node, keeper: &str) -> Result<Pending> {
    #[derive(Deserialize)]
    struct Row {
        path: String,
        name: String,
        sources: Vec<String>,
    }
    let query = Query::new(
        "SELECT r.zookeeper_path AS path, q.new_part_name AS name, q.parts_to_merge AS sources
        FROM system.replication_queue AS q
        INNER JOIN system.replicas AS r ON r.database = q.database AND r.table = q.table
        WHERE q.type IN ('MERGE_PARTS', 'MUTATE_PART') AND notEmpty(q.parts_to_merge)
            AND r.zookeeper_name = {keeper:String}",
    );
    let query = query.param("keeper", keeper);
    let rows = sql.query(node, &query).await?.decode::<Row>()?;
    Ok(rows.into_iter().map(|row| ((row.path, row.name), row.sources)).collect())
}

/// The parts that `part` will be made from, down to those no pending work makes. `None` when no
/// pending work makes it.
fn sources(pending: &Pending, part: &At) -> Option<BTreeSet<At>> {
    let mut leaves = BTreeSet::new();
    let mut seen: HashSet<At> = HashSet::new();
    let mut open = vec![part.clone()];
    while let Some(at) = open.pop() {
        match pending.get(&at) {
            Some(sources) if seen.insert(at.clone()) => {
                open.extend(sources.iter().map(|name| (at.0.clone(), name.clone())));
            }
            Some(_) => {}
            None if at == *part => return None,
            None => {
                leaves.insert(at);
            }
        }
    }
    Some(leaves)
}

/// Like [`uncovered`], without the parts that `held` can still make itself by a merge or mutation
/// in `pending`. One replica may simply be ahead of the other with those.
pub async fn absent(
    sql: &dyn Sql,
    node: &Node,
    keeper: &str,
    wanted: &Wanted,
    held: &Held<'_>,
    pending: &Pending,
    names: usize,
) -> Result<BTreeMap<String, Uncovered>> {
    let mut found = uncovered(sql, node, keeper, wanted, held, names).await?;
    let mut made_from: HashMap<At, BTreeSet<At>> = HashMap::new();
    for (path, parts) in found.iter().filter(|(_, parts)| !parts.is_cut_short()) {
        for name in &parts.names {
            let at = (path.clone(), name.clone());
            if let Some(leaves) = sources(pending, &at) {
                made_from.insert(at, leaves);
            }
        }
    }
    let leaves: BTreeSet<At> = made_from.values().flatten().cloned().collect();
    if leaves.is_empty() {
        return Ok(found);
    }
    let gone = uncovered(sql, node, keeper, &Wanted::Parts(leaves.into_iter().collect()), held, usize::MAX).await?;
    let gone: HashSet<At> =
        gone.into_iter().flat_map(|(path, parts)| parts.names.into_iter().map(move |n| (path.clone(), n))).collect();
    for (path, parts) in found.iter_mut().filter(|(_, parts)| !parts.is_cut_short()) {
        parts.names.retain(|name| {
            let leaves = made_from.get(&(path.clone(), name.clone()));
            leaves.is_none_or(|leaves| leaves.iter().any(|leaf| gone.contains(leaf)))
        });
        parts.total = parts.names.len() as u64;
    }
    found.retain(|_, parts| parts.total > 0);
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_inside_another_one_does_not_count() {
        let left = |names: &[&'static str]| outermost(names.iter().copied());
        assert_eq!(left(&["all_30_30_1", "all_0_31_7"]), ["all_0_31_7"]);
        assert_eq!(left(&["all_5_5_0", "all_5_5_1", "all_6_6_0"]), ["all_5_5_1", "all_6_6_0"]);
        assert_eq!(left(&["a_0_9_2", "b_3_3_0", "a_10_10_0"]), ["a_0_9_2", "a_10_10_0", "b_3_3_0"]);
        // A mutation that only the inner one has is lost as well.
        assert_eq!(left(&["all_1_4_1_7", "all_2_2_0_9", "all_3_3_0_7"]), ["all_1_4_1_7", "all_2_2_0_9"]);
        // A name that is not understood counts.
        assert_eq!(left(&["all_1_1_0", "patch_x", "all"]), ["all_1_1_0", "patch_x", "all"]);
    }

    #[test]
    fn a_long_list_is_split_and_nothing_is_forgotten() {
        let at = |path: usize, name: String| (format!("/clickhouse/tables/{path}"), name);
        // One table with far too many parts for one query, and more tables than one query asks for.
        let mut parts: Vec<At> = (0..5000).map(|n| at(7, format!("all_{n}_{n}_0"))).collect();
        parts.extend((0..120).map(|n| at(n, "all_1_1_9".into())));
        parts.push(parts[0].clone());
        let holders: Vec<At> = (0..120).flat_map(|n| [at(n, "r1".into()), at(n, "r2".into())]).collect();
        let wanted = Wanted::Parts(parts.clone());
        let found = batches(&wanted, &holders);
        assert!(found.len() > 4, "{}", found.len());
        for batch in &found {
            assert!(pairs(batch.wanted.iter().copied()).len() <= LONGEST + 2);
            // Without the replicas that hold a table, all of its parts would look lost.
            for path in batch.wanted.iter().map(|at| &at.0) {
                assert_eq!(batch.held.iter().filter(|at| at.0 == *path).count(), 2);
            }
            assert!(batch.held.iter().map(|at| &at.0).collect::<BTreeSet<_>>().len() <= BATCH);
        }
        let asked: Vec<&At> = found.iter().flat_map(|batch| batch.wanted.iter().copied()).collect();
        let all: BTreeSet<&At> = parts.iter().collect();
        assert_eq!(asked.len(), all.len());
        assert_eq!(asked.into_iter().collect::<BTreeSet<_>>(), all);

        // The replicas of one table are never asked about apart.
        let wanted = Wanted::Of(holders.clone());
        for batch in batches(&wanted, &[]) {
            assert_eq!(batch.wanted.len(), 2 * batch.paths);
        }
    }

    /// Says of each question that one part is not covered.
    struct OneEach(std::sync::atomic::AtomicU64);

    #[async_trait::async_trait]
    impl Sql for OneEach {
        async fn query(&self, _: &Node, query: &Query) -> Result<keephouse_core::sql::Rows> {
            assert!(query.params["wanted"].len() <= 2 * LONGEST);
            let n = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let columns = ["path", "name", "total"].map(String::from).into();
            Ok(keephouse_core::sql::Rows {
                columns,
                rows: vec![vec!["/t".into(), format!("all_{n}").into(), 1.into()]],
            })
        }

        async fn execute(&self, _: &Node, query: &Query) -> Result<()> {
            panic!("{}", query.sql)
        }
    }

    #[tokio::test]
    async fn the_answers_about_one_table_are_added_up() {
        let wanted = Wanted::Parts((0..9000).map(|n| ("/t".to_owned(), format!("all_{n}_{n}_0"))).collect());
        let (sql, node) = (OneEach(0.into()), crate::inventory::fixtures::machine());
        let found = uncovered(&sql, &node, "default", &wanted, &Held::By(&[]), usize::MAX).await.unwrap();
        let asked = sql.0.into_inner();
        assert!(asked > 2 && found["/t"].total == asked && !found["/t"].is_cut_short(), "{asked}: {found:?}");
    }

    #[test]
    fn pending_work_is_followed_to_the_parts_it_starts_from() {
        let at = |name: &str| ("/t".to_owned(), name.to_owned());
        let pending = Pending::from([
            (at("all_0_2_1_3"), vec!["all_0_0_0_3".into(), "all_1_2_1_3".into()]),
            (at("all_0_0_0_3"), vec!["all_0_0_0".into()]),
            // A part that is its own source must not go on for ever.
            (at("all_7_7_0"), vec!["all_7_7_0".into(), "all_8_8_0".into()]),
        ]);
        let leaves = sources(&pending, &at("all_0_2_1_3")).unwrap();
        assert_eq!(leaves, [at("all_0_0_0"), at("all_1_2_1_3")].into());
        assert_eq!(sources(&pending, &at("all_7_7_0")).unwrap(), [at("all_8_8_0")].into());
        assert_eq!(sources(&pending, &at("all_0_0_0")), None);
        assert_eq!(sources(&pending, &("/other".to_owned(), "all_0_0_0_3".to_owned())), None);
    }
}
