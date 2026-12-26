//! Whether a replica has everything, and what would be lost without it.
//!
//! ClickHouse's own signs of health do not answer either question. An empty queue, no delay and a
//! good `/replicas_status` were all seen on nodes that were empty, cut off from Keeper, or in a
//! replica set of their own.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::guard::{RemovalPolicy, ReplicaObservation};
use keephouse_core::sql::{Query, Sql, ident, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Moment, Node, Result};
use keephouse_server::system;
use serde::Deserialize;
use tokio::time::{Instant, sleep};
use tokio::try_join;

use crate::copy::ANSWER_TIMEOUT;
use crate::inventory::{ReplicaId, check_loaded, detached_tables, is_unfinished, read_own_databases};
use crate::ours::Ours;
use crate::parts::{At, Held, Pending, Uncovered, Wanted, absent, outermost, pending};

/// Longer lists of parts are only counted.
const NAMES: usize = 50;

const TICK: Duration = Duration::from_secs(1);

/// Database and table.
type Name = (String, String);

/// How many parts each table has lost for good, by `database.table`.
pub type LostParts = BTreeMap<String, u64>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Completeness {
    Complete,
    Incomplete {
        reasons: Vec<String>,
    },
    /// It could not be established. Never treat this as complete.
    Unknown {
        reasons: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableProof {
    /// `database.table`.
    pub table: String,
    pub state: Completeness,
}

/// What a replica was found to have, table by table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proof {
    /// Why the question could not be answered at all, or not for every table.
    pub unknown: Vec<String>,
    pub tables: Vec<TableProof>,
}

impl Proof {
    /// Every replicated table of every peer is here, connected, and has all of their data.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.unknown.is_empty() && self.tables.iter().all(|table| table.state == Completeness::Complete)
    }
}

/// One node's replicated tables, as it sees them now.
struct Seen<'a> {
    node: &'a Node,
    tables: BTreeMap<Name, (ReplicaId, system::Replica)>,
    sees_every_table: bool,
}

impl<'a> Seen<'a> {
    /// # Errors
    /// Also when the node has not loaded all of its tables.
    async fn read(sql: &dyn Sql, node: &'a Node) -> Result<Self> {
        check_loaded(sql, node).await?;
        let (sees_every_table, rows) = try_join!(system::sees_every_table(sql, node), system::replicas(sql, node))?;
        let tables = rows.into_iter().filter(|row| !is_unfinished(&row.table)).map(|row| {
            let id = ReplicaId {
                keeper: row.zookeeper_name.clone(),
                path: row.zookeeper_path.clone(),
                replica: row.replica_name.clone(),
            };
            ((row.database.clone(), row.table.clone()), (id, row))
        });
        Ok(Self { node, tables: tables.collect(), sees_every_table })
    }

    fn at(&self, name: &Name) -> Option<&ReplicaId> {
        self.tables.get(name).map(|(id, _)| id)
    }
}

/// Parts lost for good so far. The counter is one for all replicas of a table and never goes back,
/// so read it before an operation to see afterwards whether that lost something.
///
/// # Errors
/// When the node cannot be asked.
pub async fn lost_parts(sql: &dyn Sql, node: &Node) -> Result<LostParts> {
    let rows = system::replicas(&Ours(sql), node).await?;
    Ok(rows.into_iter().map(|row| (format!("{}.{}", row.database, row.table), row.lost_part_count)).collect())
}

/// Check that `node` has every replicated table of `peers`, the other live replicas of its shard,
/// and all the data they had when this started.
///
/// Parts that are still on their way get `patience` to arrive. New ones keep coming while clients
/// insert, so waiting for an empty queue might never end. `lost_before` is what [`lost_parts`] said
/// earlier; a table that is not in it must have lost nothing.
///
/// It is no error when a node cannot be asked: the answer is then unknown, and says why.
pub async fn prove_complete(
    sql: &dyn Sql,
    node: &Node,
    peers: &[Node],
    lost_before: &LostParts,
    patience: Duration,
) -> Proof {
    let sql: &dyn Sql = &Ours(sql);
    let mut proof = Proof { unknown: Vec::new(), tables: Vec::new() };
    let mut seen = Vec::new();
    for answer in join_all(std::iter::once(node).chain(peers).map(|node| Seen::read(sql, node))).await {
        match answer {
            Ok(answer) => {
                if !answer.sees_every_table {
                    proof.unknown.push(format!("the ClickHouse user may not see every table on {}", answer.node.name));
                }
                seen.push(answer);
            }
            Err(error) => proof.unknown.push(brief(error)),
        }
    }
    if peers.is_empty() {
        proof.unknown.push("there is no other replica to compare it with".into());
    }
    if seen.first().is_none_or(|first| first.node.id != node.id) {
        return proof;
    }
    let here = seen.remove(0);
    let names: BTreeSet<&Name> = std::iter::once(&here).chain(&seen).flat_map(|seen| seen.tables.keys()).collect();
    let mut findings: BTreeMap<&Name, Finding> =
        names.into_iter().map(|name| (name, check(name, &here, &seen, lost_before))).collect();
    check_parts(sql, &here, &seen, &mut findings, patience).await;
    proof.tables = findings
        .into_iter()
        .map(|((database, table), finding)| TableProof {
            table: format!("{database}.{table}"),
            state: finding.into_state(),
        })
        .collect();
    proof
}

#[derive(Default)]
struct Finding {
    wrong: Vec<String>,
    unknown: Vec<String>,
}

impl Finding {
    fn into_state(self) -> Completeness {
        match (self.wrong.is_empty(), self.unknown.is_empty()) {
            (true, true) => Completeness::Complete,
            (true, false) => Completeness::Unknown { reasons: self.unknown },
            (false, _) => Completeness::Incomplete { reasons: self.wrong },
        }
    }
}

/// Everything about one table except its parts.
fn check(name: &Name, here: &Seen<'_>, peers: &[Seen<'_>], lost_before: &LostParts) -> Finding {
    let mut finding = Finding::default();
    let wrong = &mut finding.wrong;
    let Some((id, row)) = here.tables.get(name) else {
        wrong.push(format!("{} does not have it", here.node.name));
        return finding;
    };
    if !row.zookeeper_exception.is_empty() || row.total_replicas == 0 || row.is_session_expired {
        let why = if row.zookeeper_exception.is_empty() { "no answer" } else { &row.zookeeper_exception };
        finding.unknown.push(format!("it cannot reach Keeper: {why}"));
        return finding;
    }
    if row.is_readonly {
        wrong.push("it is read-only".into());
    }
    if row.replica_is_active.get(&id.replica) != Some(&true) {
        wrong.push(format!("Keeper does not list its replica {} as active", id.replica));
    }
    for peer in peers {
        match peer.at(name) {
            None => wrong.push(format!("{} does not have it", peer.node.name)),
            Some(other) if (&other.keeper, &other.path) != (&id.keeper, &id.path) => wrong.push(format!(
                "it does not share its rows with {}: it is at {} in Keeper, and there it is at {}",
                peer.node.name, id.path, other.path
            )),
            Some(other) if row.replica_is_active.get(&other.replica) != Some(&true) => {
                wrong.push(format!("the replica on {} is not active", peer.node.name));
            }
            Some(_) => {}
        }
    }
    let before = lost_before.get(&format!("{}.{}", name.0, name.1)).copied().unwrap_or(0);
    if row.lost_part_count > before {
        wrong.push(format!("{} of its parts are lost for good", row.lost_part_count - before));
    }
    finding
}

/// The parts of these replicas that `node` lacks, by Keeper path. Until `deadline` it waits for those that it lacks at
/// first, and not for the ones that come later.
async fn still_missing(
    sql: &dyn Sql,
    node: &Node,
    keeper: &str,
    replicas: &[At],
    deadline: Instant,
) -> Result<BTreeMap<String, Uncovered>> {
    let everything = Wanted::Of(replicas.to_vec());
    let mut first = None;
    let mut looks = 0;
    loop {
        let pending = pending(sql, node, keeper).await?;
        let wanted = first.as_ref().unwrap_or(&everything);
        let mut missing = absent(sql, node, keeper, wanted, &Held::Here, &pending, NAMES).await?;
        if missing.is_empty() {
            return Ok(missing);
        }
        let is_late = Instant::now() >= deadline;
        if !missing.values().any(Uncovered::is_cut_short) {
            let parts = missing.iter().flat_map(|(path, parts)| parts.names.iter().map(|n| (path.clone(), n.clone())));
            let parts = first.insert(Wanted::Parts(parts.collect()));
            // What was dropped since then never comes. That is rare, so it is not asked every time.
            if is_late || looks % 10 == 0 {
                let held = Held::By(replicas);
                let dropped = absent(sql, node, keeper, parts, &held, &Pending::new(), usize::MAX).await?;
                for (path, dropped) in &dropped {
                    if let Some(parts) = missing.get_mut(path) {
                        parts.names.retain(|name| !dropped.names.contains(name));
                        parts.total = parts.names.len() as u64;
                    }
                }
                missing.retain(|_, parts| parts.total > 0);
                if !dropped.is_empty() {
                    // The rows can be in a new part, as after DETACH and ATTACH. So look at everything again.
                    first = None;
                }
            }
        }
        if is_late {
            return Ok(missing);
        }
        looks += 1;
        sleep(TICK).await;
    }
}

/// Add to `findings` the tables whose peers have data that `here` lacks.
async fn check_parts(
    sql: &dyn Sql,
    here: &Seen<'_>,
    peers: &[Seen<'_>],
    findings: &mut BTreeMap<&Name, Finding>,
    patience: Duration,
) {
    let deadline = Instant::now() + patience;
    let mut keepers: BTreeMap<&str, Vec<At>> = BTreeMap::new();
    let mut tables: HashMap<(&str, &str), &Name> = HashMap::new();
    for (&name, finding) in findings.iter() {
        // For the others there is nothing to ask, or nobody to answer.
        let Some(id) = here.at(name).filter(|_| finding.unknown.is_empty()) else { continue };
        tables.insert((&id.keeper, &id.path), name);
        let same = peers.iter().filter_map(|peer| peer.at(name)).filter(|other| other.path == id.path);
        keepers.entry(&id.keeper).or_default().extend(same.map(|other| (other.path.clone(), other.replica.clone())));
    }
    for (keeper, replicas) in keepers {
        match still_missing(sql, here.node, keeper, &replicas, deadline).await {
            Ok(missing) => {
                for (path, parts) in missing {
                    let Some(finding) = tables.get(&(keeper, path.as_str())).and_then(|name| findings.get_mut(name))
                    else {
                        continue;
                    };
                    finding.wrong.push(format!(
                        "{} parts that its peers have are not here yet, such as {}",
                        parts.total,
                        parts.names.first().map_or("", String::as_str)
                    ));
                }
            }
            Err(error) => {
                let error = brief(error);
                for (_, name) in tables.iter().filter(|((other, _), _)| *other == keeper) {
                    if let Some(finding) = findings.get_mut(name) {
                        finding.unknown.push(format!("its parts could not be compared: {error}"));
                    }
                }
            }
        }
    }
}

/// What a shard would lose with one of its replicas. These are the fields of
/// [`RemovalObservation`](keephouse_core::guard::RemovalObservation) that only ClickHouse knows.
#[derive(Debug, Clone)]
pub struct Removal {
    pub peers: Vec<ReplicaObservation>,
    pub shard_replicated_tables: u64,
    /// For the peers alone when the node itself cannot be asked.
    pub sees_every_table: bool,
    /// Rows only this node has. When it cannot be asked these are guesses from its peers. When it answers and
    /// cannot list its tables, one entry says so, with the reason: whatever it has is then at stake, and the
    /// node is not gone.
    pub unreplicated_tables: Vec<String>,
    /// Rows that a flush still moves on, or puts into a table: files of Distributed tables, buffers, and
    /// asynchronous inserts. Empty when the node cannot be asked, because then nothing can be flushed.
    pub rows_waiting: Vec<String>,
    /// `None` when the node cannot be asked, or some of its tables are read-only or not known to
    /// Keeper, so that what it holds cannot be compared.
    pub parts_only_here: Option<u64>,
    pub parts_peers_still_need: Vec<String>,
    /// Taken before the first question.
    pub observed_at: Moment,
}

/// Ask `node` and `peers`, all other replicas of its shard, what would be lost without `node`.
///
/// A replica that cannot be asked is not an error: the parts it is registered with in Keeper are
/// compared with those of the others. Neither is one that answers and cannot list its tables, see
/// [`Removal::unreplicated_tables`].
///
/// # Errors
/// When a node that did answer stops doing so, or cannot read from Keeper.
pub async fn observe_removal(sql: &dyn Sql, node: &Node, peers: &[Node]) -> Result<Removal> {
    let sql: &dyn Sql = &Ours(sql);
    let observed_at = Moment::now();
    let (here, answers) = tokio::join!(Seen::read(sql, node), join_all(peers.iter().map(|peer| Seen::read(sql, peer))));
    let (here, unlisted) = match here {
        Ok(here) => (Some(here), None),
        Err(error) => (None, is_up(sql, node, &error).await.then_some(error)),
    };
    let survivors: Vec<&Seen<'_>> = answers.iter().flatten().collect();
    let everyone: Vec<&Seen<'_>> = survivors.iter().copied().chain(&here).collect();

    let shard = Shard::of(&everyone);
    let mut only_here = here.as_ref().filter(|here| shard.knows_all_of(here)).map(|_| 0);
    let mut lost: BTreeSet<(&str, At)> = BTreeSet::new();
    let mut still_needed = BTreeSet::new();
    let (mut unreplicated, rows_waiting) = match &here {
        Some(here) => (rows_only_here(sql, here, &survivors).await?, rows_waiting(sql, node).await?),
        None => (rows_likely_there(sql, node, &survivors).await?, Vec::new()),
    };
    unreplicated.extend(unlisted.map(|error| {
        format!("whatever else {} has: it answers, and cannot list its tables: {}", node.name, brief(error))
    }));
    let mut queues = Vec::new();
    for survivor in &survivors {
        // In this order, because what it reads from the log in between is in its queue then.
        let current = reads_the_log(sql, survivor).await?;
        queues.push((current, fetches(sql, survivor.node).await?));
    }
    for (keeper, places) in &shard.keepers {
        // Any replica with a session can read what Keeper has about the others.
        let Some(asked) = everyone.iter().find(|seen| seen.has_session(keeper)) else {
            return Err(Error::Sql {
                node: node.name.clone(),
                code: None,
                message: "no replica of this shard can reach Keeper, so their parts cannot be compared".into(),
            });
        };
        let mut waiting = Pending::new();
        for survivor in &survivors {
            waiting.extend(pending(sql, survivor.node, keeper).await?);
        }
        let of = |seen: &[&Seen<'_>]| -> Vec<At> { seen.iter().flat_map(|seen| seen.replicas(keeper)).collect() };
        let (kept, answering) = (of(&survivors), of(&everyone));
        if let (Some(here), Some(count)) = (&here, &mut only_here) {
            let wanted = Wanted::Of(here.replicas(keeper));
            let parts = absent(sql, asked.node, keeper, &wanted, &Held::By(&kept), &waiting, usize::MAX).await?;
            *count += parts.values().map(|parts| parts.total).sum::<u64>();
        }
        let silent: Vec<At> = places
            .iter()
            .flat_map(|(path, place)| place.registered.iter().map(|replica| (path.clone(), replica.clone())))
            .filter(|replica| !answering.contains(replica))
            .collect();
        let fetching = queues
            .iter()
            .flat_map(|(_, fetches)| fetches)
            .filter(|fetch| fetch.keeper == *keeper)
            .map(|fetch| &fetch.part);
        // Some are for tables that do not count, such as unfinished ones.
        let fetching = fetching.filter(|(path, _)| places.contains_key(path));
        for wanted in [Wanted::Of(silent), Wanted::Parts(fetching.cloned().collect())] {
            let parts = absent(sql, asked.node, keeper, &wanted, &Held::By(&answering), &waiting, usize::MAX).await?;
            lost.extend(parts.into_iter().flat_map(|(path, parts)| {
                parts.names.into_iter().map(move |name| (keeper.as_str(), (path.clone(), name)))
            }));
        }
        for (path, place) in places {
            let names = lost.iter().filter(|(of, (table, _))| of == keeper && table == path);
            let names = outermost(names.map(|(_, (_, name))| name.as_str()));
            still_needed.extend(names.into_iter().map(|name| format!("{} {name}", place.table)));
        }
    }
    let mut queues = queues.iter();
    let peers = peers.iter().zip(&answers).map(|(peer, seen)| {
        let seen = seen.as_ref().ok();
        // There is a queue for each peer that answered, in the same order.
        let queue = seen.and_then(|_| queues.next());
        ReplicaObservation {
            waits_only_for_lost_parts: seen
                .zip(queue)
                .is_some_and(|(seen, (current, fetches))| seen.waits_only_for(&lost, current, fetches)),
            ..observation(peer, seen, &shard)
        }
    });
    Ok(Removal {
        peers: peers.collect(),
        shard_replicated_tables: shard.keepers.values().map(|places| places.len() as u64).sum(),
        sees_every_table: everyone.iter().all(|seen| seen.sees_every_table),
        unreplicated_tables: unreplicated.into_iter().collect(),
        rows_waiting,
        parts_only_here: only_here,
        parts_peers_still_need: still_needed.into_iter().collect(),
        observed_at,
    })
}

/// Whether the server of `node` is there, although `error` came instead of an answer. What is on a node that
/// is gone cannot be saved, and what is on this one can.
async fn is_up(sql: &dyn Sql, node: &Node, error: &Error) -> bool {
    let came_from_it = |error: &Error| matches!(error, Error::Refused(_) | Error::Sql { code: Some(_), .. });
    if came_from_it(error) {
        return true;
    }
    let ping = Query::new("SELECT 1").with_timeout(ANSWER_TIMEOUT);
    sql.query(node, &ping).await.map_or_else(|error| came_from_it(&error), |_| true)
}

impl Seen<'_> {
    fn has_session(&self, keeper: &str) -> bool {
        self.tables.values().any(|(id, row)| id.keeper == keeper && row.total_replicas > 0 && !row.is_session_expired)
    }

    fn replicas(&self, keeper: &str) -> Vec<At> {
        let here = self.tables.values().filter(|(id, _)| id.keeper == keeper);
        here.map(|(id, _)| (id.path.clone(), id.replica.clone())).collect()
    }

    /// Whether this replica is late, and nothing but `lost` parts keeps it so. New parts are always on
    /// their way while clients insert, so what it has not waited for longer than the guard allows does
    /// not count. `fetches` is what it wants to copy, and `current` comes from [`reads_the_log`].
    fn waits_only_for(&self, lost: &BTreeSet<(&str, At)>, current: &BTreeSet<At>, fetches: &[Fetch]) -> bool {
        let limit = RemovalPolicy::default().max_peer_delay_secs;
        // Whether all late parts of a table are lost, by its Keeper and path.
        let mut late: HashMap<(&str, &str), bool> = HashMap::new();
        for fetch in fetches.iter().filter(|fetch| fetch.age_secs.is_none_or(|age| age > limit)) {
            let is_lost = lost.contains(&(fetch.keeper.as_str(), fetch.part.clone()));
            *late.entry((&fetch.keeper, &fetch.part.0)).or_insert(true) &= is_lost;
        }
        let mut late_tables =
            self.tables.values().filter(|(_, row)| row.delay_secs.is_none_or(|delay| delay > limit)).peekable();
        late_tables.peek().is_some()
            && late_tables.all(|(id, row)| {
                // What it has not read from the shared log yet, it does not know to be waiting for.
                (row.log_entries_behind == Some(0) || current.contains(&(id.keeper.clone(), id.path.clone())))
                    && late.get(&(id.keeper.as_str(), id.path.as_str())) == Some(&true)
            })
    }
}

/// One replicated table of a shard. Tables with one name in two places are two tables, so a node
/// that has only one of them never counts as having everything.
struct Place {
    /// `database.table`.
    table: String,
    registered: BTreeSet<String>,
}

struct Shard {
    /// By the name of the Keeper, and then by path.
    keepers: BTreeMap<String, BTreeMap<String, Place>>,
}

impl Shard {
    fn of(nodes: &[&Seen<'_>]) -> Self {
        let mut keepers: BTreeMap<String, BTreeMap<String, Place>> = BTreeMap::new();
        for (id, row) in nodes.iter().flat_map(|seen| seen.tables.values()) {
            let place = keepers.entry(id.keeper.clone()).or_default().entry(id.path.clone()).or_insert_with(|| Place {
                table: format!("{}.{}", row.database, row.table),
                registered: BTreeSet::new(),
            });
            place.registered.extend(row.replica_is_active.keys().cloned());
        }
        Self { keepers }
    }

    /// Whether Keeper has a list of parts for each table of the node that can be trusted.
    fn knows_all_of(&self, seen: &Seen<'_>) -> bool {
        seen.tables.values().all(|(id, row)| {
            let place = self.keepers.get(&id.keeper).and_then(|places| places.get(&id.path));
            !row.is_readonly && place.is_some_and(|place| place.registered.contains(&id.replica))
        })
    }
}

fn observation(peer: &Node, seen: Option<&Seen<'_>>, shard: &Shard) -> ReplicaObservation {
    let rows = || seen.iter().flat_map(|seen| seen.tables.values());
    let places: BTreeSet<_> = rows()
        .filter(|(id, _)| shard.keepers.get(&id.keeper).is_some_and(|places| places.contains_key(&id.path)))
        .map(|(id, _)| (&id.keeper, &id.path))
        .collect();
    let delays = rows().map(|(_, row)| row.delay_secs.filter(|_| row.total_replicas > 0));
    ReplicaObservation {
        node: peer.id.clone(),
        reachable: seen.is_some(),
        readonly_tables: rows().filter(|(_, row)| row.is_readonly).count() as u64,
        max_delay_secs: seen
            .and_then(|_| delays.collect::<Option<Vec<u64>>>())
            .map(|d| d.into_iter().max().unwrap_or(0)),
        waits_only_for_lost_parts: false,
        max_log_entries_behind: seen
            .and_then(|_| rows().map(|(_, row)| row.log_entries_behind).collect::<Option<Vec<u64>>>())
            .map(|behind| behind.into_iter().max().unwrap_or(0)),
        replicated_tables: places.len() as u64,
    }
}

/// A part this node wants to copy from another one.
#[derive(Deserialize)]
struct Fetch {
    keeper: String,
    part: At,
    /// How long ago the part was made. The delay of a table is that of its oldest one. `None` when that is in the
    /// future: the clock of the replica that made it is ahead, so nobody knows how long this waits already.
    age_secs: Option<u64>,
}

/// The late tables of a replica, by Keeper and path, that have entries of the shared log to read, all of them
/// new. While clients insert there is nearly always one, so the number of them says nothing. An entry from the future
/// does not count as new: a clock is wrong, and it may be old. A few seconds are normal between two computers.
async fn reads_the_log(sql: &dyn Sql, seen: &Seen<'_>) -> Result<BTreeSet<At>> {
    #[derive(Deserialize)]
    struct Current {
        path: String,
    }
    let limit = RemovalPolicy::default().max_peer_delay_secs;
    let mut keepers: BTreeMap<&str, Vec<&ReplicaId>> = BTreeMap::new();
    for (id, row) in seen.tables.values() {
        if row.log_entries_behind > Some(0) && row.delay_secs.is_none_or(|delay| delay > limit) {
            keepers.entry(&id.keeper).or_default().push(id);
        }
    }
    let list = |texts: Vec<String>| format!("[{}]", texts.join(","));
    let mut current = BTreeSet::new();
    for (keeper, ids) in keepers {
        // The entry it reads next is the oldest one that it does not know. When there are only later ones, the
        // log was cut off before it had read all of it.
        let query = Query::new(
            "SELECT own.path AS path, minIf(log.name, log.name >= own.next) AS oldest,
                maxIf(log.age_secs, log.name = own.next) AS age_secs
            FROM (
                SELECT concat(t.path, '/log') AS dir, t.path AS path,
                    concat('log-', leftPad(toString(toUInt64OrNull(z.value)), 10, '0')) AS next
                FROM (
                    SELECT path, value FROM system.zookeeper
                    WHERE zookeeperName = {keeper:String} AND path IN {replicas:Array(String)} AND name = 'log_pointer'
                ) AS z INNER JOIN (
                    SELECT p.1 AS path, concat(p.1, '/replicas/', p.2) AS dir
                    FROM (SELECT arrayJoin({tables:Array(Tuple(String, String))}) AS p)
                ) AS t ON t.dir = z.path
            ) AS own INNER JOIN (
                SELECT path, name, dateDiff('second', ctime, now()) AS secs,
                    if(secs < -5, NULL, greatest(secs, 0)) AS age_secs
                FROM system.zookeeper
                WHERE zookeeperName = {keeper:String} AND path IN {logs:Array(String)}
            ) AS log ON log.path = own.dir
            WHERE own.next IS NOT NULL
            GROUP BY own.path, own.next
            HAVING oldest = '' OR oldest = own.next AND age_secs <= {max_age:UInt64}",
        );
        let query = query
            .param("keeper", keeper)
            .param("max_age", limit)
            .param("logs", list(ids.iter().map(|id| literal(&format!("{}/log", id.path))).collect()))
            .param(
                "replicas",
                list(ids.iter().map(|id| literal(&format!("{}/replicas/{}", id.path, id.replica))).collect()),
            )
            .param(
                "tables",
                list(ids.iter().map(|id| format!("({},{})", literal(&id.path), literal(&id.replica))).collect()),
            );
        let rows: Vec<Current> = sql.query(seen.node, &query).await?.decode()?;
        current.extend(rows.into_iter().map(|row| (keeper.to_owned(), row.path)));
    }
    Ok(current)
}

async fn fetches(sql: &dyn Sql, node: &Node) -> Result<Vec<Fetch>> {
    let query = Query::new(
        "SELECT r.zookeeper_name AS keeper, [r.zookeeper_path, q.new_part_name] AS part,
            dateDiff('second', q.create_time, now()) AS secs,
            if(secs < -5, NULL, toUInt64(greatest(secs, 0))) AS age_secs
        FROM system.replication_queue AS q
        INNER JOIN system.replicas AS r ON r.database = q.database AND r.table = q.table
        WHERE q.type IN ('GET_PART', 'ATTACH_PART')",
    );
    sql.query(node, &query).await?.decode()
}

#[derive(Deserialize)]
struct DetachedPart {
    database: String,
    table: String,
    /// Of its folder.
    name: String,
    /// It is what somebody detached, as it was. ClickHouse puts a reason such as `broken` before the name of
    /// what it sets aside itself, and `_try1` after a name that is taken.
    is_whole: bool,
    /// The name it had, when ClickHouse set it aside for one of two reasons: the replica had been away for too long and was
    /// copied afresh (`clone_`), or the server ended hard before Keeper knew that it had the part (`ignored_`). Otherwise
    /// empty.
    replaced: String,
}

impl DetachedPart {
    /// What another replica has the same copy of. `None` when nobody can tell.
    fn at(&self, seen: &Seen<'_>) -> Option<(String, At)> {
        let name = if self.is_whole { &self.name } else { &self.replaced };
        let id = seen.at(&(self.database.clone(), self.table.clone())).filter(|_| !name.is_empty())?;
        Some((id.keeper.clone(), (id.path.clone(), name.clone())))
    }
}

async fn detached_parts(sql: &dyn Sql, node: &Node) -> Result<Vec<DetachedPart>> {
    // 26.3 gives no reason for a name that it does not understand.
    let query = Query::new(
        "SELECT database, table, name, toBool(ifNull(reason, 'unknown') = '' AND NOT match(name, '_try[0-9]+$'))
            AS is_whole, extract(name, '^(?:clone|ignored)_(.+?)(?:_try[0-9]+)?$') AS replaced
        FROM system.detached_parts WHERE database != 'system'",
    );
    sql.query(node, &query).await?.decode()
}

/// Engines whose rows are only passing through.
const PASS_ON: [&str; 2] = ["Buffer", "Distributed"];

/// Tables with rows that nobody else may have.
///
/// An engine that does not count its rows, such as EmbeddedRocksDB, is asked for one. A table that does not
/// answer counts as one with rows, and so does an empty answer when a row policy may be the reason for it.
async fn unreplicated_tables(sql: &dyn Sql, node: &Node) -> Result<Vec<system::Table>> {
    let mut found = Vec::new();
    for table in system::tables(sql, node).await? {
        if !table.may_hold_unreplicated_rows() || is_unfinished(&table.name) {
            continue;
        }
        if table.rows.is_none() && !PASS_ON.contains(&table.engine.as_str()) {
            let query = format!("SELECT 1 FROM {}.{} LIMIT 1", ident(&table.database), ident(&table.name));
            let is_empty = sql.query(node, &Query::new(query)).await.is_ok_and(|rows| rows.rows.is_empty());
            if is_empty && shows_every_row(sql, node, &table).await? {
                continue;
            }
        }
        found.push(table);
    }
    Ok(found)
}

/// No row policy can hide rows of `table`. Whom a policy is for does not matter: a server can be set to hide
/// a table with a policy from everybody else.
async fn shows_every_row(sql: &dyn Sql, node: &Node, table: &system::Table) -> Result<bool> {
    // Without this right 26.8 and later show no policies, and no error.
    let right = sql.query(node, &Query::new("CHECK GRANT SHOW ROW POLICIES ON *.*")).await?;
    if right.rows != [[serde_json::json!(1)]] {
        return Ok(false);
    }
    // A policy for a whole database has no table.
    let policies = Query::new(
        "SELECT name FROM system.row_policies WHERE database = {database:String} AND table IN ('', {table:String})",
    );
    let policies = policies.param("database", &table.database).param("table", &table.name);
    Ok(sql.query(node, &policies).await?.rows.is_empty())
}

/// What a flush moves on.
async fn rows_waiting(sql: &dyn Sql, node: &Node) -> Result<Vec<String>> {
    #[derive(Deserialize)]
    struct Row {
        what: String,
    }
    // Without the right to see users, the list of asynchronous inserts has only one's own. The counter has
    // all of them, and those that are being written right now.
    let query = Query::new(
        "SELECT what FROM (
            SELECT concat(database, '.', table, ' (', toString(sum(data_files)), ' files)') AS what
            FROM system.distribution_queue WHERE data_files > 0 GROUP BY database, table
            UNION ALL
            SELECT concat(database, '.', name, ' (buffer)') FROM system.tables
            WHERE engine = 'Buffer' AND total_bytes > 0
            UNION ALL
            SELECT concat(database, '.', table, ' (', toString(sum(length(entries.bytes))), ' asynchronous inserts)')
            FROM system.asynchronous_inserts GROUP BY database, table
            UNION ALL
            SELECT concat(toString(value), ' asynchronous inserts in all') FROM system.metrics
            WHERE metric = 'PendingAsyncInsert'
                AND value > (SELECT sum(length(entries.bytes)) FROM system.asynchronous_inserts)
        ) ORDER BY what",
    );
    Ok(sql.query(node, &query).await?.decode::<Row>()?.into_iter().map(|row| row.what).collect())
}

/// What `here` has that never replicates, and that no flush moves. Also its detached parts, unless a peer has
/// the same one detached. A part of a peer that spans more proves nothing about them, active or detached: a
/// merge also spans the numbers of parts that were detached before it, and does not have their rows. So when
/// only one of two replicas had merged before both detached a partition, parts are listed that nobody would miss.
///
/// It is another matter for a part that ClickHouse set aside when it copied this replica afresh. That one was active until
/// then, so an active part of a peer that spans it was made from it, or from what became of it. The same goes for one that
/// it set aside because the server had ended hard while it fetched or merged that part. If it was a new insert instead, its
/// client was never told that the rows had arrived.
async fn rows_only_here(sql: &dyn Sql, here: &Seen<'_>, peers: &[&Seen<'_>]) -> Result<BTreeSet<String>> {
    #[derive(Deserialize)]
    struct Row {
        what: String,
    }
    // 26.3 forgets the number of damaged files in a restart, and then knows only their size.
    let query = Query::new(
        "SELECT concat(database, '.', table, ' (', if(sum(broken_data_files) > 0,
            concat(toString(sum(broken_data_files)), ' damaged files'), 'damaged files'), ' that were never sent)')
            AS what
        FROM system.distribution_queue WHERE broken_data_files > 0 OR broken_data_compressed_bytes > 0
        GROUP BY database, table",
    );
    let databases = read_own_databases(sql, here.node).await?;
    let (tables, rows, detached) = try_join!(
        unreplicated_tables(sql, here.node),
        sql.query(here.node, &query),
        detached_tables(sql, here.node, &databases)
    )?;
    let tables = tables.iter().filter(|table| !PASS_ON.contains(&table.engine.as_str()));
    let mut found: BTreeSet<String> = tables.map(|table| format!("{}.{}", table.database, table.name)).collect();
    found.extend(rows.decode::<Row>()?.into_iter().map(|row| row.what));
    found.extend(detached.into_iter().map(|key| format!("{} (detached table)", key.table())));

    let (mut detached, mut replaced) = (BTreeMap::new(), BTreeMap::new());
    for part in detached_parts(sql, here.node).await? {
        let what = format!("{}.{} {} (detached part)", part.database, part.table, part.name);
        match part.at(here) {
            Some(at) if part.is_whole => _ = detached.insert(at, what),
            Some(at) => _ = replaced.insert(at, what),
            None => _ = found.insert(what),
        }
    }
    for peer in peers {
        if detached.is_empty() && replaced.is_empty() {
            break;
        }
        for part in detached_parts(sql, peer.node).await?.into_iter().filter(|part| part.is_whole) {
            if let Some(at) = part.at(peer) {
                detached.remove(&at);
                replaced.remove(&at);
            }
        }
        let keepers: BTreeSet<String> = replaced.keys().map(|(keeper, _)| keeper.clone()).collect();
        for keeper in &keepers {
            let parts = replaced.keys().filter(|(k, _)| k == keeper).map(|(_, at)| at.clone()).collect();
            let missing =
                absent(sql, peer.node, keeper, &Wanted::Parts(parts), &Held::Here, &Pending::new(), usize::MAX).await?;
            replaced.retain(|(k, (path, name)), _| {
                k != keeper || missing.get(path).is_some_and(|parts| parts.names.contains(name))
            });
        }
    }
    found.extend(detached.into_values().chain(replaced.into_values()));
    Ok(found)
}

/// The peers have the same tables as a node that cannot be asked, or should have.
async fn rows_likely_there(sql: &dyn Sql, node: &Node, peers: &[&Seen<'_>]) -> Result<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    for peer in peers {
        let tables = unreplicated_tables(sql, peer.node).await?;
        found.extend(tables.iter().map(|table| {
            format!(
                "{}.{} (seen on {}, because {} cannot be asked)",
                table.database, table.name, peer.node.name, node.name
            )
        }));
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use keephouse_core::NodeId;
    use keephouse_core::sql::Rows;
    use serde_json::{Value, json};

    use super::*;
    use crate::inventory::fixtures::machine;

    fn named(name: &str) -> Node {
        Node { id: NodeId::new(name), name: name.into(), ..machine() }
    }

    /// A healthy replica of `db.t`, as `system.replicas` shows it on r1. The other one is r2.
    fn replica() -> Value {
        json!({
            "database": "db", "table": "t", "zookeeper_name": "default", "zookeeper_path": "/t", "replica_name": "r1", "is_readonly": false,
            "readonly_secs": null, "is_session_expired": false, "delay_secs": 0, "queue_size": 0, "inserts_in_queue": 0,
            "merges_in_queue": 0, "part_mutations_in_queue": 0, "queue_oldest_secs": null, "log_entries_behind": 0,
            "total_replicas": 2, "active_replicas": 2, "replica_is_active": {"r1": true, "r2": true},
            "lost_part_count": 3, "parts_to_check": 0, "last_queue_update_exception": "", "zookeeper_exception": ""
        })
    }

    fn with(mut row: Value, field: &str, value: Value) -> Value {
        row[field] = value;
        row
    }

    fn seen<'a>(node: &'a Node, replica: &str, path: &str, row: Value) -> Seen<'a> {
        let id = ReplicaId { keeper: "default".into(), path: path.into(), replica: replica.into() };
        let tables = [(("db".to_owned(), "t".to_owned()), (id, serde_json::from_value(row).unwrap()))].into();
        Seen { node, tables, sees_every_table: true }
    }

    #[test]
    fn every_sign_that_a_table_is_not_whole_counts() {
        let (here, there) = (named("ch1"), named("ch2"));
        let name = ("db".to_owned(), "t".to_owned());
        let judge = |row: Value, peer: Option<&str>| {
            let mut peer_seen = seen(&there, "r2", peer.unwrap_or("/t"), replica());
            if peer.is_none() {
                peer_seen.tables.clear();
            }
            let lost_before = LostParts::from([("db.t".to_owned(), 3)]);
            check(&name, &seen(&here, "r1", "/t", row), &[peer_seen], &lost_before).into_state()
        };
        let same = Some("/t");
        assert_eq!(judge(replica(), same), Completeness::Complete);
        for (row, peer, expected) in [
            (with(replica(), "is_readonly", json!(true)), same, "it is read-only"),
            (
                with(replica(), "replica_is_active", json!({"r1": false, "r2": true})),
                same,
                "Keeper does not list its replica r1 as active",
            ),
            (
                with(replica(), "replica_is_active", json!({"r2": true})),
                same,
                "Keeper does not list its replica r1 as active",
            ),
            (
                with(replica(), "replica_is_active", json!({"r1": true, "r2": false})),
                same,
                "the replica on ch2 is not active",
            ),
            (with(replica(), "replica_is_active", json!({"r1": true})), same, "the replica on ch2 is not active"),
            (with(replica(), "lost_part_count", json!(5)), same, "2 of its parts are lost for good"),
            (replica(), None, "ch2 does not have it"),
            (replica(), Some("/other"), "it does not share its rows with ch2"),
        ] {
            let Completeness::Incomplete { reasons } = judge(row, peer) else { panic!("complete, not: {expected}") };
            assert!(reasons.len() == 1 && reasons[0].starts_with(expected), "{reasons:?}, not: {expected}");
        }
        for row in [
            with(replica(), "zookeeper_exception", json!("no session")),
            with(replica(), "total_replicas", json!(0)),
            with(replica(), "is_session_expired", json!(true)),
        ] {
            assert!(matches!(judge(row, same), Completeness::Unknown { .. }));
        }
        // The other node has it, and this one does not.
        let empty = Seen { node: &here, tables: BTreeMap::new(), sees_every_table: true };
        let finding = check(&name, &empty, &[seen(&there, "r2", "/t", replica())], &LostParts::new());
        assert_eq!(finding.wrong, ["ch1 does not have it"]);
    }

    /// The plan of a query over some tables, when no row policy hides anything in them.
    fn reads_everything(explained: &str) -> String {
        let read = json!({"Node Type": "ReadFromSystem"});
        let reads = vec![read; explained.matches("SELECT 1 FROM ").count()];
        json!([{"Plan": {"Node Type": "Union", "Plans": reads}}]).to_string()
    }

    /// Two healthy servers, ch1 with r1 and ch2 with r2, apart from what `odd` says instead: on which
    /// node, to which query, and what.
    struct Two(Option<(&'static str, &'static str, Value)>);

    #[async_trait]
    impl Sql for Two {
        async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
            assert!(query.settings["log_comment"].starts_with("keephouse:"), "{}", query.sql);
            assert_eq!(query.settings["transform_null_in"], "0", "{}", query.sql);
            let own = if node.name == "ch1" { "r1" } else { "r2" };
            let row = with(replica(), "replica_name", json!(own));
            let usual = [
                // It names tables that other questions are recognised by.
                ("EXPLAIN", json!([{"explain": reads_everything(&query.sql)}])),
                ("asynchronous_loader", json!([{"waiting": 0, "failed": 0, "failures": []}])),
                ("CHECK GRANT", json!([{"result": 1}])),
                ("AS readonly_secs", json!([row])),
            ];
            let odd =
                self.0.iter().filter(|(on, ..)| *on == node.name).map(|(_, part, answer)| (*part, answer.clone()));
            let answer = odd.chain(usual).find(|(part, _)| query.sql.contains(part)).map_or(json!([]), |(_, a)| a);
            let rows: Vec<serde_json::Map<String, Value>> = serde_json::from_value(answer).unwrap();
            let columns = rows.first().map(|row| row.keys().cloned().collect()).unwrap_or_default();
            Ok(Rows { columns, rows: rows.into_iter().map(|row| row.into_iter().map(|(_, v)| v).collect()).collect() })
        }

        async fn execute(&self, _: &Node, query: &Query) -> Result<()> {
            panic!("{}", query.sql)
        }
    }

    #[tokio::test]
    async fn what_a_server_leaves_out_keeps_the_answer_open() {
        let (here, there) = (named("ch1"), [named("ch2")]);
        let lost = LostParts::from([("db.t".to_owned(), 3)]);
        let prove = async |odd| prove_complete(&Two(odd), &here, &there, &lost, Duration::ZERO).await;
        let healthy = prove(None).await;
        assert!(healthy.is_complete() && healthy.tables.len() == 1, "{healthy:?}");
        let refused = json!([{"result": 0}]);
        for (odd, expected) in [
            (("ch1", "CHECK GRANT", refused.clone()), "may not see every table on ch1"),
            (("ch2", "CHECK GRANT", refused.clone()), "may not see every table on ch2"),
        ] {
            let proof = prove(Some(odd)).await;
            assert!(!proof.is_complete() && format!("{proof:?}").contains(expected), "{proof:?}");
        }

        let look = async |odd| observe_removal(&Two(odd), &here, &there).await.unwrap();
        assert!(look(None).await.sees_every_table);
        assert!(!look(Some(("ch1", "CHECK GRANT", refused.clone()))).await.sees_every_table);
        assert!(!look(Some(("ch2", "CHECK GRANT", refused))).await.sees_every_table);
    }

    /// Whoever takes this node for a dead one gives up what is on it.
    #[tokio::test]
    async fn a_node_that_answers_with_an_error_is_not_gone() {
        type Fails = fn() -> Error;
        type Ping = fn() -> Result<Rows>;
        /// ch1 says the first of these to every question, and the other one to `SELECT 1`.
        struct Silent(Fails, Ping);

        #[async_trait]
        impl Sql for Silent {
            async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
                match query.sql.as_str() {
                    _ if node.name != "ch1" => Two(None).query(node, query).await,
                    "SELECT 1" => self.1(),
                    _ => Err(self.0()),
                }
            }

            async fn execute(&self, _: &Node, query: &Query) -> Result<()> {
                panic!("{}", query.sql)
            }
        }

        fn slow() -> Error {
            Error::Timeout { what: "too bad".into(), after: Duration::from_secs(30) }
        }
        fn denied() -> Error {
            Error::Sql { node: "ch1".into(), code: Some(516), message: "too bad".into() }
        }
        fn broke() -> Error {
            Error::Sql { node: "ch1".into(), code: None, message: "too bad".into() }
        }
        fn unsent() -> Error {
            Error::NotSent { node: "ch1".into(), message: "too bad".into() }
        }
        let cases: [(Fails, Ping, bool); 6] = [
            (denied, || panic!("it has answered"), true),
            (slow, || Ok(Rows::default()), true),
            (slow, || Err(denied()), true),
            (slow, || Err(slow()), false),
            (broke, || Err(unsent()), false),
            (unsent, || Err(unsent()), false),
        ];
        for (error, ping, is_up) in cases {
            let seen = observe_removal(&Silent(error, ping), &named("ch1"), &[named("ch2")]).await.unwrap();
            assert_eq!(seen.parts_only_here, None);
            let said = seen.unreplicated_tables.iter().any(|what| what.contains("ch1 has") && what.contains("too bad"));
            assert_eq!((said, seen.unreplicated_tables.len()), (is_up, usize::from(is_up)), "{seen:?}");
        }
    }

    /// 0 would mean that a peer knows of everything there is.
    #[tokio::test]
    async fn how_far_a_peer_is_behind_is_known_for_all_of_its_tables_or_not_at_all() {
        let (here, there) = (named("ch1"), [named("ch2")]);
        let row = |table: &str, behind: Value| {
            let row = with(with(replica(), "table", json!(table)), "zookeeper_path", json!(format!("/{table}")));
            with(with(row, "replica_name", json!("r2")), "log_entries_behind", behind)
        };
        for (first, second, expected) in
            [(json!(0), json!(0), Some(0)), (json!(7), json!(3), Some(7)), (json!(7), json!(null), None)]
        {
            let rows = json!([row("t", first), row("u", second)]);
            let seen = observe_removal(&Two(Some(("ch2", "AS readonly_secs", rows))), &here, &there).await.unwrap();
            assert_eq!(seen.peers[0].max_log_entries_behind, expected);
        }
    }

    /// Some engines do not count their rows, and a few say 0 bytes whatever is in them.
    #[tokio::test]
    async fn a_table_that_does_not_count_its_rows_is_asked_for_one() {
        /// The table and what it answers, `None` for an error. Then whether the user sees row policies, and
        /// those there are for the table.
        struct Asks(Value, Option<Value>, bool, Value);

        #[async_trait]
        impl Sql for Asks {
            async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
                let refused = || Error::NotSent { node: node.name.clone(), message: "no".into() };
                let (part, answer) = match query.sql.as_str() {
                    "SELECT 1 FROM `db`.`x` LIMIT 1" => ("LIMIT 1", self.1.clone().ok_or_else(refused)?),
                    sql if sql.contains("SHOW ROW POLICIES") => ("CHECK GRANT", json!([{"result": u8::from(self.2)}])),
                    sql if sql.contains("system.row_policies") => {
                        assert!(query.params["database"] == "db" && query.params["table"] == "x");
                        ("row_policies", self.3.clone())
                    }
                    _ => ("total_bytes AS bytes", self.0.clone()),
                };
                Two(Some(("ch1", part, answer))).query(node, query).await
            }

            async fn execute(&self, _: &Node, query: &Query) -> Result<()> {
                panic!("{}", query.sql)
            }
        }

        let (one, none) = (Some(json!([{"1": 1}])), Some(json!([])));
        let ask = async |engine: &str,
                         own: bool,
                         rows: Option<u64>,
                         bytes: Option<u64>,
                         answer: &Option<Value>,
                         sees,
                         policies| {
            let table = json!([{"database": "db", "name": "x", "uuid": "", "engine": engine, "rows": rows, "bytes": bytes,
                "has_own_data": own, "storage_policy": ""}]);
            let asks = Asks(table, answer.clone(), sees, policies);
            !unreplicated_tables(&Ours(&asks), &named("ch1")).await.unwrap().is_empty()
        };
        for (engine, own, rows, bytes, answer, listed) in [
            ("EmbeddedRocksDB", true, None, Some(0), &one, true),
            ("EmbeddedRocksDB", true, None, Some(9), &none, false),
            ("File", true, None, None, &none, false),
            ("File", true, None, None, &None, true),
            ("MergeTree", true, Some(0), Some(0), &one, false),
            ("Set", true, Some(1), Some(9), &none, true),
            // To ask this one would ask the whole cluster.
            ("Distributed", true, None, Some(0), &one, false),
            ("Distributed", true, None, Some(9), &none, true),
            // Files on this node, of which ClickHouse says that they are not its own.
            ("File", false, None, None, &one, true),
            ("SQLite", false, None, None, &None, true),
            ("IcebergLocal", false, None, None, &one, true),
            ("IcebergLocal", false, None, None, &none, false),
            ("IcebergLocal", false, Some(2), Some(9), &none, true),
            ("DeltaLakeLocal", false, Some(0), Some(0), &one, false),
            ("IcebergS3", false, None, None, &one, false),
            ("MySQL", false, None, None, &one, false),
        ] {
            let found = ask(engine, own, rows, bytes, answer, true, json!([])).await;
            assert_eq!(found, listed, "{engine} with {rows:?} rows, {bytes:?} bytes, {answer:?}");
        }
        // No answer proves nothing when a policy may hide the rows, or nobody knows whether there is one.
        for (sees, policies) in [(true, json!([{"name": "p ON db.x"}])), (false, json!([]))] {
            assert!(ask("File", true, None, None, &none, sees, policies.clone()).await, "{sees} {policies}");
        }
    }

    /// A wrong yes here lets a replica go that still had data to give.
    #[test]
    fn a_replica_waits_only_for_lost_parts_when_every_late_one_is_lost() {
        let node = named("ch1");
        let part = |name: &str| ("/t".to_owned(), name.to_owned());
        let lost = BTreeSet::from([("default", part("all_1_1_0")), ("default", part("all_2_2_0"))]);
        let fetch = |name: &str, age: i64| Fetch {
            keeper: "default".into(),
            part: part(name),
            age_secs: u64::try_from(age).ok(),
        };
        let future = -1;
        let late = |delay: Value| with(replica(), "delay_secs", delay);
        let (gone, gone_too) = (("all_1_1_0", 500), ("all_2_2_0", 400));
        let (none, current) = (BTreeSet::new(), BTreeSet::from([("default".to_owned(), "/t".to_owned())]));
        for (row, fetches, expected) in [
            (late(json!(500)), vec![gone, gone_too], true),
            // New parts are on their way all the time.
            (late(json!(500)), vec![gone, ("all_9_9_0", 3)], true),
            (late(json!(500)), vec![gone, ("all_8_8_0", 61)], false),
            // Nobody knows how long it waits for this one.
            (late(json!(500)), vec![gone, ("all_8_8_0", future)], false),
            (late(json!(500)), vec![gone, ("all_2_2_0", future)], true),
            // It is late for another reason, or for none that anybody knows.
            (late(json!(500)), vec![], false),
            (late(json!(500)), vec![("all_9_9_0", 3)], false),
            (late(json!(null)), vec![], false),
            // It has not read all of the shared log, so more parts may be missing.
            (with(late(json!(500)), "log_entries_behind", json!(4)), vec![gone], false),
            (with(late(json!(500)), "log_entries_behind", json!(null)), vec![gone], false),
            // It is not late.
            (late(json!(5)), vec![gone], false),
        ] {
            let fetches: Vec<Fetch> = fetches.into_iter().map(|(name, age_secs)| fetch(name, age_secs)).collect();
            let shown = format!("{row} {:?}", fetches.iter().map(|f| (&f.part.1, f.age_secs)).collect::<Vec<_>>());
            assert_eq!(seen(&node, "r1", "/t", row).waits_only_for(&lost, &none, &fetches), expected, "{shown}");
        }
        // Others insert at this moment. That changes nothing for a part that is not lost, or for another table.
        let busy = || with(late(json!(500)), "log_entries_behind", json!(4));
        for (path, fetches, expected) in [
            ("/t", vec![gone, ("all_9_9_0", 3)], true),
            ("/t", vec![gone, ("all_8_8_0", 61)], false),
            ("/t", vec![], false),
            ("/other", vec![gone], false),
        ] {
            let of_path =
                |(name, age_secs)| Fetch { part: (path.to_owned(), String::from(name)), ..fetch(name, age_secs) };
            let fetches: Vec<Fetch> = fetches.into_iter().map(of_path).collect();
            let lost = lost.iter().map(|(keeper, (_, name))| (*keeper, (path.to_owned(), name.clone()))).collect();
            assert_eq!(seen(&node, "r1", path, busy()).waits_only_for(&lost, &current, &fetches), expected, "{path}");
        }
        // One table that waits for lost parts says nothing about the next one.
        for (delay, expected) in [(json!(0), true), (json!(500), false), (json!(null), false)] {
            let mut two = seen(&node, "r1", "/t", late(json!(500)));
            let other = seen(&node, "r1", "/other", late(delay.clone())).tables.into_values().next().unwrap();
            two.tables.insert(("db".into(), "other".into()), other);
            assert_eq!(two.waits_only_for(&lost, &none, &[fetch("all_1_1_0", 500)]), expected, "{delay}");
        }
        // Another Keeper can have another table at the same path.
        let elsewhere = BTreeSet::from([("second", part("all_1_1_0"))]);
        let one = seen(&node, "r1", "/t", late(json!(500)));
        assert!(!one.waits_only_for(&elsewhere, &none, &[fetch("all_1_1_0", 500)]));
    }
}
