//! What each replica says about itself, and what the replicas of a shard say about each other.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::{Query, ident, literal};
use keephouse_core::{Node, Phase, Result};
use keephouse_server::system::{self, Replica};
use serde::Deserialize;

use super::facts::{CHANGES_MACHINES, Look, Place, RESTARTS, array};
use super::{Seen, ago, finding};
use crate::Gaps;
use keephouse_core::text::brief;

/// A table takes no inserts for a moment whenever a server or the Keeper it uses restarts.
const READONLY_SECS: u64 = 60;
/// When the server has its Keeper session back, each table still waits for its next try, once a minute
/// (`initialization_retry_period`, `zookeeper_session_expiration_check_period`).
const RETRYING_SECS: u64 = 180;

const LAG_WARNING_SECS: u64 = 60;
/// From here on Distributed queries avoid a replica (`max_replica_delay_for_distributed_queries`).
const LAG_CRITICAL_SECS: u64 = 300;

/// How long a server may take to catch up after its start.
const SETTLING_SECS: u64 = 600;

/// Failed tries are normal while a peer restarts.
const STUCK_SECS: u64 = 300;

/// `db.table`, quoted for use in SQL.
pub(super) fn quoted(database: &str, table: &str) -> String {
    format!("{}.{}", ident(database), ident(table))
}

fn on(replica: &Replica, node: &Node) -> String {
    format!("{}.{} on {}", replica.database, replica.table, node.name)
}

pub(super) async fn readonly(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.replicas(node)).await;
    let mut findings = Vec::new();
    for (node, replicas) in answers {
        let broken: Vec<_> = replicas.iter().filter(|r| !takes_inserts(r)).collect();
        if broken.is_empty() {
            continue;
        }
        let session = match system::keeper_connections(&*look.cx.sql, node).await {
            Ok(connections) if connections.iter().any(|c| !c.is_expired) => None,
            Ok(_) => Some("its Keeper session has expired".to_owned()),
            Err(error) => Some(brief(error)),
        };
        match ages(look, node).await {
            Ok(ages) => findings.extend(broken.into_iter().filter_map(|r| {
                // A table that is gone from the list was dropped in the meantime.
                let age = ages.iter().find(|a| a.database == r.database && a.name == r.table)?.secs;
                Some(judge_readonly(r, node, age, session.as_deref()))
            })),
            Err(error) => gaps.add(&node.name, error),
        }
    }
    (findings, gaps)
}

/// For how long at most a table can have been read-only.
#[derive(Deserialize)]
struct Age {
    database: String,
    name: String,
    secs: u64,
}

async fn ages(look: &Look<'_>, node: &Node) -> Result<Vec<Age>> {
    let query = Query::new(
        "SELECT database, name, least(uptime(), greatest(dateDiff('second', metadata_modification_time, now()), 0)) AS secs
        FROM system.tables WHERE engine LIKE 'Replicated%'",
    );
    look.rows(node, query).await
}

/// All the other numbers of a replica are 0 when it lost Keeper, and the first sign of that is that it
/// no longer knows any replica, not even itself.
pub(super) fn takes_inserts(replica: &Replica) -> bool {
    !replica.is_readonly && !replica.is_session_expired && replica.total_replicas > 0
}

/// Without Keeper a replica answers 0 to everything that is asked there, which must not pass for healthy. A table that is
/// being created or dropped is without Keeper for a moment, so one that was well in the look before does not count yet.
pub(super) fn note_cut_off(look: &Look<'_>, gaps: &mut Gaps, node: &Node, replicas: &[Replica]) {
    let cut_off: Vec<_> = replicas.iter().filter(|r| !takes_inserts(r) && !look.was_well(node, r)).collect();
    if cut_off.is_empty() {
        return;
    }
    let some: Vec<_> = cut_off.iter().take(3).map(|r| format!("{}.{}", r.database, r.table)).collect();
    let more = if cut_off.len() > some.len() { ", ..." } else { "" };
    let count = cut_off.len();
    gaps.add(
        &node.name,
        format!(
            "{count} table(s) get no answer from Keeper, see replication/readonly-replica: {}{more}",
            some.join(", ")
        ),
    );
}

fn judge_readonly(replica: &Replica, node: &Node, age_secs: u64, no_session: Option<&str>) -> Finding {
    let table = quoted(&replica.database, &replica.table);
    // It does not say since when if it has been so from the start. One that lost Keeper and is not read-only yet lost
    // it within the last minute, because it looks that often.
    let since = replica.readonly_secs.unwrap_or(if replica.is_readonly { age_secs } else { 0 });
    let mut evidence = vec![if replica.is_readonly {
        format!("read-only for {}", ago(since))
    } else {
        format!("not read-only yet, but it sees {} replicas in Keeper", replica.total_replicas)
    }];
    if !replica.zookeeper_exception.is_empty() {
        evidence.push(format!("Keeper's answer: {}", brief(&replica.zookeeper_exception)));
    }
    if !replica.last_queue_update_exception.is_empty() {
        evidence.push(format!("last error reading the log: {}", brief(&replica.last_queue_update_exception)));
    }
    if replica.zookeeper_exception.contains("No node") && no_session.is_none() {
        return finding(
            Severity::Critical,
            on(replica, node),
            "Keeper has no record of this replica, so it cannot take inserts or copy data; its rows are still on disk",
            evidence,
            format!(
                "First see that keeper/config-files finds nothing about this server, because one that uses another Keeper \
                 looks the same. If this happened to every table, Keeper lost its data: do not restart any server. On each \
                 replica in turn run SYSTEM RESTART REPLICA {table}, then SYSTEM RESTORE REPLICA {table}, and look for rows it \
                 set aside in system.detached_parts"
            ),
        );
    }
    if since < if no_session.is_some() { READONLY_SECS } else { RETRYING_SECS } {
        let message = "the table takes no inserts for now, which is normal for a minute or two after a restart of the server \
                       or of Keeper";
        return finding(Severity::Info, on(replica, node), message, evidence, "Run the check again in a minute");
    }
    let message = "the table is read-only: inserts fail, and it no longer copies data from other replicas";
    if let Some(reason) = no_session {
        evidence.push(reason.to_owned());
        let fix = "Bring the connection to Keeper back: see keeper/quorum, and check that this server reaches port 9181 \
                   of each Keeper. The tables recover on their own";
        return finding(Severity::Critical, on(replica, node), message, evidence, fix);
    }
    if replica.last_queue_update_exception.contains("Log pulling is cancelled") {
        // It has to read the log before it takes inserts again, for example after a new session.
        let fix = format!("Reading the log was stopped by hand: run SYSTEM START PULLING REPLICATION LOG {table}");
        return finding(Severity::Critical, on(replica, node), message, evidence, fix);
    }
    finding(
        Severity::Critical,
        on(replica, node),
        message,
        evidence,
        format!(
            "If Keeper was away until a moment ago, wait a minute. Otherwise something else holds this replica's place \
             in Keeper: look for a second server with the same name in cluster/macros. If there is none, run SYSTEM \
             RESTART REPLICA {table}"
        ),
    )
}

pub(super) async fn lag(look: &Look<'_>) -> Seen {
    let ask = |node| async move {
        let (replicas, uptime) = (look.replicas(node).await?, look.basics(node).await?.uptime_secs);
        let unread = unread(look, node, &replicas).await?;
        Ok((replicas, uptime, unread))
    };
    let (answers, mut gaps) = look.servers_say(ask).await;
    let mut findings = Vec::new();
    for (node, (replicas, uptime, unread)) in &answers {
        note_cut_off(look, &mut gaps, node, replicas);
        for replica in replicas.iter().filter(|r| takes_inserts(r)) {
            let unread = unread.iter().find(|u| (&u.database, &u.table) == (&replica.database, &replica.table));
            findings.extend(judge_lag(replica, unread, node, *uptime));
        }
    }
    // The newest rows can be on the server that is down for its restart.
    look.allow_for(RESTARTS, &mut findings).await;
    (findings, gaps)
}

/// A replica that has entries of the replication log to read and does not read them.
///
/// Its delay can be 0: ClickHouse works that out from the entries it has read.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Unread {
    database: String,
    table: String,
    /// The entry to read next.
    log_pointer: u64,
    entries: u64,
    /// Since it last read the log.
    secs: u64,
}

/// Tables under load have entries to read at any moment, so it counts only when nothing moves for a while.
async fn unread(look: &Look<'_>, node: &Node, replicas: &[Replica]) -> Result<Vec<Unread>> {
    const A_WHILE: Duration = Duration::from_secs(5);
    if !replicas.iter().any(|r| takes_inserts(r) && r.log_entries_behind.is_some_and(|n| n > 0)) {
        return Ok(Vec::new());
    }
    let ask = || {
        // One that never read the log has no time of that, and says so in its delay.
        let query = Query::new(
            "SELECT database, table, log_pointer, log_max_index + 1 - log_pointer AS entries,
                toUInt64(dateDiff('second', last_queue_update, now())) AS secs
            FROM system.replicas
            WHERE log_max_index + 1 > log_pointer AND total_replicas > 0 AND toUnixTimestamp(last_queue_update) > 0
                AND last_queue_update <= now() - {secs:UInt32}",
        );
        look.rows::<Unread>(node, query.param("secs", LAG_WARNING_SECS))
    };
    let before = ask().await?;
    if before.is_empty() {
        return Ok(before);
    }
    tokio::time::sleep(A_WHILE).await;
    let mut now = ask().await?;
    let stands_still = |u: &Unread| {
        let same = before.iter().find(|b| (&b.database, &b.table) == (&u.database, &u.table));
        same.is_some_and(|b| b.log_pointer == u.log_pointer)
    };
    now.retain(stands_still);
    Ok(now)
}

fn judge_lag(replica: &Replica, unread: Option<&Unread>, node: &Node, uptime: u64) -> Option<Finding> {
    let table = quoted(&replica.database, &replica.table);
    let Some(said) = replica.delay_secs else {
        return Some(finding(
            Severity::Critical,
            on(replica, node),
            "the replica has never read the replication log, so nobody knows how much it is missing",
            vec![format!("last error: {}", brief(&replica.last_queue_update_exception))],
            format!("Run SYSTEM RESTART REPLICA {table}"),
        ));
    };
    let delay = said.max(unread.map_or(0, |u| u.secs));
    if delay < LAG_WARNING_SECS {
        return None;
    }
    let mut evidence = Vec::new();
    if let Some(unread) = unread {
        evidence.push(format!(
            "has not read the replication log for {}, and {} entries wait there; the delay it reports itself is {said} s",
            ago(unread.secs),
            unread.entries
        ));
    } else {
        evidence.push(format!("{} behind, with {} inserts still to copy", ago(delay), replica.inserts_in_queue));
        if let Some(entries) = replica.log_entries_behind.filter(|n| *n > 0) {
            evidence.push(format!("{entries} entries of the replication log not read yet"));
        }
    }
    if !replica.last_queue_update_exception.is_empty() {
        evidence.push(format!("last error reading the log: {}", brief(&replica.last_queue_update_exception)));
    }
    // It missed what was written while it was down, or before it existed.
    let settling = node.phase == Phase::Joining || (uptime < SETTLING_SECS && uptime <= delay);
    if settling {
        evidence.push(format!("the server started {} ago", ago(uptime)));
        let message = "the replica is catching up after its start";
        let fix = "Wait, and run the check again. Do not stop another replica of this shard until it is done";
        return Some(finding(Severity::Info, on(replica, node), message, evidence, fix));
    }
    let severity = if delay < LAG_CRITICAL_SECS { Severity::Warning } else { Severity::Critical };
    if unread.is_some() {
        return Some(finding(
            severity,
            on(replica, node),
            "the replica has stopped reading the replication log: it does not learn of new rows, and queries on it miss them",
            evidence,
            format!(
                "Run SYSTEM START PULLING REPLICATION LOG {table} on it, in case that was stopped by hand. If the entries \
                 still wait a minute later, run SYSTEM RESTART REPLICA {table}"
            ),
        ));
    }
    Some(finding(
        severity,
        on(replica, node),
        "the replica is behind: queries on it miss recent rows",
        evidence,
        "Look at replication/stuck-queue for what holds it up, and whether this server reaches the others on port 9009. If \
         neither helps, copying may have been stopped by hand: SYSTEM START FETCHES and SYSTEM START REPLICATION QUEUES \
         undo that",
    ))
}

#[derive(Debug, Clone, Deserialize)]
struct Stuck {
    database: String,
    table: String,
    kind: String,
    entries: u64,
    oldest_secs: u64,
    max_tries: u64,
    part: String,
    last_exception: String,
    postpone_reason: String,
}

pub(super) async fn stuck_queue(look: &Look<'_>) -> Seen {
    // A postponed merge can wait for hours and be fine, so only failures count. The exception is a waiting
    // ALTER: it blocks the ones after it, and shows in no other number. Parts nobody has, and merges that
    // wait for them, are reported by the check of that name.
    let ask = |node| async move {
        look.shows_all_tables(node).await?;
        let query = Query::new(
            "SELECT database, table, type AS kind, count() AS entries, max(num_tries) AS max_tries,
                greatest(dateDiff('second', min(create_time), now()), 0) AS oldest_secs,
                any(new_part_name) AS part, argMax(q.last_exception, q.last_exception_time) AS last_exception,
                argMax(q.postpone_reason, q.last_postpone_time) AS postpone_reason
            FROM system.replication_queue AS q
            WHERE create_time < now() - {secs:UInt32} AND NOT is_currently_executing
                AND ((num_tries >= 3 AND q.last_exception != '') OR type = 'ALTER_METADATA')
                AND (type = 'MUTATE_PART' OR position(q.last_exception, 'NO_REPLICA_HAS_PART') = 0)
            GROUP BY database, table, kind ORDER BY database, table, kind",
        )
        .param("secs", STUCK_SECS);
        look.rows::<Stuck>(node, query).await
    };
    let (answers, gaps) = look.servers_say(ask).await;
    let findings = answers.iter().flat_map(|(node, stuck)| stuck.iter().map(|s| judge_stuck(s, node))).collect();
    (findings, gaps)
}

fn judge_stuck(stuck: &Stuck, node: &Node) -> Finding {
    let table = quoted(&stuck.database, &stuck.table);
    let subject = format!("{}.{} on {}", stuck.database, stuck.table, node.name);
    let mut evidence = vec![format!(
        "{} of type {}, the oldest {} old, tried up to {} times",
        stuck.entries,
        stuck.kind,
        ago(stuck.oldest_secs),
        stuck.max_tries
    )];
    let reason = if stuck.last_exception.is_empty() { &stuck.postpone_reason } else { &stuck.last_exception };
    if !reason.is_empty() {
        let part = if stuck.part.is_empty() { String::new() } else { format!("part {}: ", stuck.part) };
        evidence.push(format!("{part}{}", brief(reason)));
    }
    let (severity, message, fix) = match stuck.kind.as_str() {
        "ALTER_METADATA" => (
            Severity::Warning,
            "an ALTER waits on this replica, and every later ALTER waits behind it",
            format!(
                "Look for an unfinished mutation of the table in system.mutations, and let it finish or kill it. If there \
                 is none, run SYSTEM START REPLICATION QUEUES {table}"
            ),
        ),
        "MERGE_PARTS" | "MUTATE_PART" => (
            Severity::Warning,
            "merges or mutations keep failing on this replica",
            format!(
                "Fix what the error names. For a mutation that can never work, find it in system.mutations and run KILL \
                 MUTATION. Then run SYSTEM RESTART REPLICA {table}"
            ),
        ),
        _ => (
            Severity::Critical,
            "the replica keeps failing to copy data, so it is missing rows",
            "Fix what the error names. If it cannot connect, the server that has the part must be reached on port 9009 under \
             its interserver_http_host; if the password is wrong, every server needs the same interserver_http_credentials. \
             It tries again on its own"
                .into(),
        ),
    };
    finding(severity, subject, message, evidence, fix)
}

/// A replica registered in Keeper that no answering server is.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Unclaimed {
    path: String,
    name: String,
    database: String,
    table: String,
    active: bool,
    /// Where to run the fix.
    seen_by: String,
}

impl Unclaimed {
    fn folder(&self) -> String {
        format!("{}/replicas/{}", self.path, self.name)
    }
}

/// What stands behind a replica that no answering server is.
enum Behind<'a> {
    /// A server that gave no answer, which is no reason to call its replica a ghost.
    Silent,
    /// A server that answers and is something else.
    Another(&'a Node, String),
    /// It may be a server that gave no answer.
    Unclear(String),
    /// Every server that it could be answers and is not this replica. With a note when the host tells nothing.
    Nobody(Option<String>),
}

pub(super) async fn ghosts(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.replicas(node)).await;
    for (node, replicas) in &answers {
        note_cut_off(look, &mut gaps, node, replicas);
    }
    let silent: Vec<_> = look.servers().into_iter().filter(|n| !answers.iter().any(|(a, _)| a.id == n.id)).collect();
    let unclaimed = unclaimed(&answers);
    let hosts = hosts_of(look, &unclaimed).await;
    let addressed = hosts.iter().flat_map(BTreeMap::values).map(|host| (host.as_str(), ""));
    let places = look.places(addressed).await;
    let shards = if unclaimed.is_empty() { BTreeMap::new() } else { look.shards().await };
    let (mut live, mut findings) = (Vec::new(), Vec::new());
    for lost in unclaimed {
        let host = hosts.as_ref().ok().and_then(|hosts| hosts.get(&lost.folder())).map(String::as_str);
        let place = match (host, &hosts) {
            (Some(host), _) => places.of(host),
            (None, Ok(_)) => Place::Unclear("Keeper has no host on record for it".into()),
            (None, Err(error)) => Place::Unclear(format!("its host could not be read from Keeper: {error}")),
        };
        let shard = shards.values().find(|nodes| nodes.iter().any(|n| n.name == lost.seen_by));
        let shard = shard.map_or(&[][..], Vec::as_slice);
        match behind(look, &lost, place, &answers, &silent, shard).await {
            Behind::Silent => {}
            Behind::Unclear(why) => {
                gaps.add(&lost.seen_by, format!("whose replica {} is: {why}", lost.folder()));
            }
            Behind::Another(machine, has) if lost.active => {
                live.push(judge_foreign(&lost, host, Some(format!("{} answers, and {has}", machine.name))));
            }
            Behind::Nobody(note) if lost.active => live.push(judge_foreign(&lost, host, note)),
            Behind::Another(machine, has) => match still_deletes(look, machine, &lost).await {
                Ok(true) => findings.push(judge_dropped(&lost, host, machine)),
                Ok(false) => findings.push(judge_ghost(&lost, host, Some((machine, has)))),
                Err(error) => gaps.add(
                    &machine.name,
                    format!("whether it still deletes the table that was the replica {}: {error}", lost.folder()),
                ),
            },
            Behind::Nobody(note) => {
                let mut ghost = judge_ghost(&lost, host, None);
                ghost.evidence.extend(note);
                findings.push(ghost);
            }
        }
    }
    findings.extend(database_ghosts(look, &silent, &mut gaps).await);
    look.allow_for(CHANGES_MACHINES, &mut findings).await;
    findings.extend(live);
    (findings, gaps)
}

async fn behind<'a>(
    look: &Look<'a>,
    lost: &Unclaimed,
    place: Place<'a>,
    answers: &[(&'a Node, std::sync::Arc<Vec<Replica>>)],
    silent: &[&Node],
    shard: &[&'a Node],
) -> Behind<'a> {
    let (machine, unclear) = match place {
        Place::Machine(node) => (Some(node), None),
        Place::Elsewhere => (None, None),
        Place::Unclear(why) => (None, Some(why)),
    };
    let is_silent = |node: &Node| silent.iter().any(|n| n.id == node.id);
    let its = |node: &Node| answers.iter().find(|(n, _)| n.id == node.id).map(|(_, all)| all);
    if machine.is_some_and(is_silent) || silent.iter().any(|n| n.replica.as_ref() == Some(&lost.name)) {
        return Behind::Silent;
    }
    // The name can also be that of a machine which runs, but lost the table with its disk.
    let mut named = None;
    for node in shard.iter().filter(|n| !is_silent(n)) {
        match look.basics(node).await {
            Ok(basics) if basics.macros.get("replica") == Some(&lost.name) => named = Some(*node),
            Ok(_) => {}
            Err(error) => return Behind::Unclear(error.to_string()),
        }
    }
    let Some(machine) = named.or(machine) else {
        // A live one at a host outside of the cluster is none of the servers that gave no answer.
        if silent.is_empty() || (lost.active && unclear.is_none()) {
            return Behind::Nobody(unclear);
        }
        let names: Vec<_> = silent.iter().map(|n| n.name.as_str()).collect();
        let why = unclear.map(|why| format!("; {why}")).unwrap_or_default();
        return Behind::Unclear(format!("it may belong to {}, which gave no answer{why}", names.join(" or ")));
    };
    let all = its(machine);
    if all.is_some_and(|all| all.iter().any(|r| r.zookeeper_path == lost.path)) {
        // The machine has its own copy under another name, so nothing is missing but this name.
        return Behind::Nobody(None);
    }
    let same = all.and_then(|all| all.iter().find(|r| r.database == lost.database && r.table == lost.table));
    let has = same.map(|r| format!("its table of that name uses {}", r.zookeeper_path));
    Behind::Another(machine, has.unwrap_or_else(|| "it has no table of that name".into()))
}

/// The host that each of these replicas wrote into Keeper, by folder.
async fn hosts_of(look: &Look<'_>, unclaimed: &BTreeSet<Unclaimed>) -> Result<BTreeMap<String, String>> {
    #[derive(Deserialize)]
    struct Address {
        path: String,
        host: String,
    }
    let mut hosts = BTreeMap::new();
    let seen_by: BTreeSet<_> = unclaimed.iter().map(|lost| &lost.seen_by).collect();
    for node in look.servers().into_iter().filter(|node| seen_by.contains(&node.name)) {
        let folders = unclaimed.iter().filter(|lost| lost.seen_by == node.name).map(Unclaimed::folder);
        let query = Query::new(
            r"SELECT path, extract(value, '(?m)^host: ([^\n]+)') AS host FROM system.zookeeper
            WHERE path IN {folders:Array(String)} AND name = 'host' AND host != ''",
        );
        let rows = look.rows::<Address>(node, query.param("folders", array(folders))).await?;
        hosts.extend(rows.into_iter().map(|row| (row.path, row.host)));
    }
    Ok(hosts)
}

fn unclaimed(answers: &[(&Node, std::sync::Arc<Vec<Replica>>)]) -> BTreeSet<Unclaimed> {
    let all = || answers.iter().flat_map(|(node, replicas)| replicas.iter().map(move |r| (node, r)));
    let claimed: BTreeSet<_> = all().map(|(_, r)| (r.zookeeper_path.as_str(), r.replica_name.as_str())).collect();
    let mut found: BTreeMap<(&str, &str), Unclaimed> = BTreeMap::new();
    for (node, replica) in all() {
        for (name, active) in &replica.replica_is_active {
            let key = (replica.zookeeper_path.as_str(), name.as_str());
            if !claimed.contains(&key) {
                found.entry(key).or_insert_with(|| Unclaimed {
                    path: replica.zookeeper_path.clone(),
                    name: name.clone(),
                    database: replica.database.clone(),
                    table: replica.table.clone(),
                    active: *active,
                    seen_by: node.name.clone(),
                });
            }
        }
    }
    found.into_values().collect()
}

/// Whether the server has dropped the table of this replica and not yet deleted it. Without `SYNC` that takes eight minutes by default,
/// and only then does the replica give up its place in Keeper.
async fn still_deletes(look: &Look<'_>, node: &Node, lost: &Unclaimed) -> Result<bool> {
    #[derive(Deserialize)]
    struct Dropped {
        database: String,
        table: String,
        uuid: String,
    }
    let dropped = Query::new("SELECT database, table, uuid FROM system.dropped_tables");
    // It may have had another name on this server. Most paths hold the UUID, which is the same on every replica.
    let is_it = |d: &Dropped| (&d.database, &d.table) == (&lost.database, &lost.table) || lost.path.contains(&d.uuid);
    Ok(look.rows::<Dropped>(node, dropped).await?.iter().any(is_it))
}

fn describe(lost: &Unclaimed, host: Option<&str>) -> Vec<String> {
    let host = host.map(|host| format!(" for host {host}")).unwrap_or_default();
    vec![format!("registered in Keeper at {}{host}", lost.folder())]
}

fn judge_foreign(lost: &Unclaimed, host: Option<&str>, note: Option<String>) -> Finding {
    finding(
        Severity::Warning,
        format!("replica {} of {}.{}", lost.name, lost.database, lost.table),
        "a server that is not a machine of this cluster holds a live copy of the table",
        describe(lost, host).into_iter().chain(note).collect(),
        format!(
            "Find it by the host in SELECT value FROM system.zookeeper WHERE path = {} AND name = 'host'. Tag the machine if \
             it belongs to the cluster, or take the table off it",
            literal(&lost.folder())
        ),
    )
}

/// Keeper knows a replica by its path and name only. So the server also deletes the keys of a new replica that has taken this
/// place in the meantime, and no command may be named here that makes room for one.
fn judge_dropped(lost: &Unclaimed, host: Option<&str>, machine: &Node) -> Finding {
    let mut evidence = describe(lost, host);
    evidence.push(format!("{} answers, and lists the table in system.dropped_tables", machine.name));
    finding(
        Severity::Critical,
        format!("replica {} of {}.{}", lost.name, lost.database, lost.table),
        "Keeper lists this replica, but its server dropped the table and has yet to delete it: the shard has a copy less",
        evidence,
        format!(
            "If it was dropped by mistake, UNDROP TABLE {} on {} brings it back with its rows as long as it is listed there. \
             Otherwise wait until it is gone from that list, by default 8 minutes after the drop, and until Keeper no longer \
             lists the replica. Create the table again only then: a new one would lose its place in Keeper when the server \
             deletes the old one",
            quoted(&lost.database, &lost.table),
            machine.name
        ),
    )
}

fn judge_ghost(lost: &Unclaimed, host: Option<&str>, machine: Option<(&Node, String)>) -> Finding {
    let subject = format!("replica {} of {}.{}", lost.name, lost.database, lost.table);
    let evidence = describe(lost, host);
    let table = quoted(&lost.database, &lost.table);
    let drop = format!("SYSTEM DROP REPLICA {} FROM TABLE {table} on {}", literal(&lost.name), lost.seen_by);
    if let Some((machine, has)) = machine {
        return finding(
            Severity::Critical,
            subject,
            "Keeper lists this replica and its server runs, but the server is not that replica: the shard has a copy less",
            evidence.into_iter().chain([format!("{} answers, and {has}", machine.name)]).collect(),
            format!(
                "If the server came up with an empty disk, first see that replication/parts-nobody-has finds nothing. Then \
                 run {drop}, and create the table on {} again with the same UUID. If that fails because the directory for \
                 its data already exists (error 57), there are two causes. The server may still delete a table that was \
                 dropped: wait until it is gone from system.dropped_tables. Or a CREATE was cut short there: move the \
                 directory out of the way first",
                machine.name
            ),
        );
    }
    finding(
        Severity::Warning,
        subject,
        "Keeper still lists a replica that no machine is: ALTERs wait for it, and the replication log grows for it",
        evidence,
        format!("If its machine is gone for good and replication/parts-nobody-has finds nothing, run {drop}"),
    )
}

/// The same for the replicas of `Replicated` databases. A replica is active in Keeper while its server
/// runs, so an inactive one is a ghost unless its server is silent or has other trouble with the database.
async fn database_ghosts(look: &Look<'_>, silent: &[&Node], gaps: &mut Gaps) -> Vec<Finding> {
    #[derive(Deserialize)]
    struct Member {
        database: String,
        shard: String,
        replica: String,
        host: String,
        address: String,
        active: Option<bool>,
    }
    #[derive(Deserialize)]
    struct Own {
        database: String,
        shard: String,
        replica: String,
    }
    let ask = |node| async move {
        let members = Query::new(
            "SELECT d.name AS database, c.database_shard_name AS shard, c.database_replica_name AS replica,
                c.host_name AS host, c.host_address AS address, toBool(c.is_active) AS active
            FROM system.databases AS d LEFT JOIN system.clusters AS c
                ON c.cluster = d.name AND c.database_replica_name != ''
            WHERE d.engine = 'Replicated'",
        );
        let members = look.rows::<Member>(node, members).await?;
        if members.is_empty() {
            return Ok((members, Vec::new()));
        }
        // Two members can have the same host, so the list of members does not say which of them the server is.
        let own =
            Query::new("SELECT database, shard_name AS shard, replica_name AS replica FROM system.database_replicas");
        let own = look.rows::<Own>(node, own).await?;
        Ok((members, own))
    };
    let (answers, unread) = look.servers_say(ask).await;
    gaps.extend(unread);
    let gave_no_answer = |n: &Node| !answers.iter().any(|(a, _)| a.id == n.id);
    let all_answered = !look.servers().into_iter().any(gave_no_answer);
    let is_claimed = |m: &Member| {
        let mut own = answers.iter().flat_map(|(_, (_, own))| own);
        own.any(|o| (&o.database, &o.shard, &o.replica) == (&m.database, &m.shard, &m.replica))
    };
    let hosts = answers.iter().flat_map(|(_, (members, _))| members);
    let hosts =
        hosts.filter(|m| m.active == Some(false) && !is_claimed(m)).map(|m| (m.host.as_str(), m.address.as_str()));
    let places = look.places(hosts).await;
    let mut findings = BTreeMap::new();
    let mut unclear = BTreeSet::new();
    for (node, (members, _)) in &answers {
        for m in members.iter().filter(|m| m.active != Some(true) && !is_claimed(m)) {
            let whose = format!("whose replica {} of database {} is", m.replica, m.database);
            if m.active.is_none() {
                unclear.insert(format!("{whose}: Keeper does not say whether it is active"));
                continue;
            }
            let (machine, note) = match places.of(&m.host) {
                Place::Machine(node) => (Some(node), None),
                Place::Elsewhere => (None, None),
                Place::Unclear(why) if all_answered => (None, Some(why)),
                Place::Unclear(why) => {
                    unclear.insert(format!("{whose}: {why}"));
                    continue;
                }
            };
            if machine.is_some_and(gave_no_answer) || silent.iter().any(|n| n.replica.as_ref() == Some(&m.replica)) {
                continue;
            }
            findings.entry((&m.database, &m.shard, &m.replica)).or_insert_with(|| {
                let mut evidence = vec![format!("shard {}, host {}, offline", m.shard, m.host)];
                evidence.extend(machine.map(|machine| format!("{} answers, and is another replica or none", machine.name)));
                evidence.extend(note);
                finding(
                    Severity::Warning,
                    format!("replica {} of database {}", m.replica, m.database),
                    "a Replicated database still lists a replica that no server is: every DDL in it waits for that replica",
                    evidence,
                    format!(
                        "If its machine is gone for good, run SYSTEM DROP DATABASE REPLICA {} FROM SHARD {} FROM DATABASE \
                         {} on {}",
                        literal(&m.replica),
                        literal(&m.shard),
                        ident(&m.database),
                        node.name
                    ),
                )
            });
        }
    }
    for why in unclear {
        gaps.add("", why);
    }
    findings.into_values().collect()
}

pub(super) async fn different_paths(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.replicas(node)).await;
    let mut findings = Vec::new();
    for (node, replicas) in &answers {
        note_cut_off(look, &mut gaps, node, replicas);
    }
    for (shard, nodes) in look.shards().await {
        let shown = answers.iter().filter(|(node, _)| nodes.iter().any(|n| n.id == node.id));
        let copies: Vec<_> = shown.flat_map(|(node, all)| all.iter().map(move |r| (*node, r))).collect();
        findings.extend(judge_paths(&shard, copies.iter().copied()));
        for (table, twins) in twins(&copies) {
            let mut evidence = Vec::new();
            for (node, replica) in twins {
                evidence.push(describe_copy(look, node, replica).await);
            }
            findings.push(judge_twins(&format!("{table} in shard {shard}"), evidence));
        }
    }
    (findings, gaps)
}

/// Copies of a table on different servers that are one and the same replica.
fn twins<'r>(copies: &[(&'r Node, &'r Replica)]) -> BTreeMap<String, Vec<(&'r Node, &'r Replica)>> {
    let mut same: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (node, r) in copies {
        same.entry((&r.database, &r.table, &r.zookeeper_path, &r.replica_name)).or_default().push((*node, *r));
    }
    let twins = same.into_iter().filter(|(_, copies)| copies.len() > 1);
    twins.map(|((database, table, ..), copies)| (format!("{database}.{table}"), copies)).collect()
}

/// What tells which of two servers has the rows.
async fn describe_copy(look: &Look<'_>, node: &Node, replica: &Replica) -> String {
    #[derive(Deserialize)]
    struct Size {
        parts: u64,
        rows: u64,
    }
    let query = Query::new(
        "SELECT count() AS parts, sum(rows) AS rows FROM system.parts
        WHERE active AND database = {database:String} AND table = {table:String}",
    );
    let query = query.param("database", &replica.database).param("table", &replica.table);
    let size = match look.rows::<Size>(node, query).await.map(|mut rows| rows.pop()) {
        Ok(Some(Size { parts, rows })) => format!("{rows} rows in {parts} parts"),
        _ => "rows unknown".into(),
    };
    let started = look.basics(node).await.map_or_else(|_| "at a time unknown".into(), |b| ago(b.uptime_secs) + " ago");
    format!("{} is {} with {size}, started {started}", node.name, replica.replica_name)
}

/// What to do about two servers under one name. Either may have rows that the other lacks, whichever started
/// last, so nothing may be wiped before they were compared.
/// Inserting into the old table instead looks simpler, but a new replica cannot fetch its parts: the one that the twin
/// lacked has an empty one in its place in Keeper.
pub(super) const SEPARATE_TWINS: &str = "Delete nothing yet: each server can have rows that the other lacks. Stop inserts, \
    and take a snapshot of the data disks of both. On the server that the name belongs to, create every replicated table \
    once more, with another name and a Keeper path of its own. Insert into it all rows of the old table, and with remote() \
    those that only the other server has. Put it in place with EXCHANGE TABLES. Only then stop the other server, give it \
    a replica macro of its own and an empty data directory, and start it as a new replica. Drop the old tables last";

fn judge_twins(subject: &str, evidence: Vec<String>) -> Finding {
    finding(
        Severity::Critical,
        subject,
        "two servers are the same replica: each lacks rows that the other took, without an error",
        evidence,
        SEPARATE_TWINS,
    )
}

fn judge_paths<'a>(shard: &str, replicas: impl Iterator<Item = (&'a Node, &'a Replica)>) -> Vec<Finding> {
    let mut tables: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (node, replica) in replicas {
        tables.entry((&replica.database, &replica.table)).or_default().push((node, replica));
    }
    let mut findings = Vec::new();
    for ((database, table), copies) in tables {
        let subject = format!("{database}.{table} in shard {shard}");
        let paths: BTreeSet<_> = copies.iter().map(|(_, r)| &r.zookeeper_path).collect();
        if paths.len() > 1 {
            findings.push(finding(
                Severity::Critical,
                subject,
                "the replicas of this shard use different Keeper paths, so each has rows that the others never get",
                copies.iter().map(|(n, r)| format!("{}: {}", n.name, r.zookeeper_path)).collect(),
                "Pick the path that the most complete copy uses. On every other node first copy the rows that exist only there \
                 to another table, then DROP TABLE ... SYNC, create the table again with the same UUID and the picked path, \
                 and insert those rows",
            ));
            continue;
        }
        for (i, (node, replica)) in copies.iter().enumerate() {
            for (other, theirs) in &copies[i + 1..] {
                if theirs.replica_name != replica.replica_name
                    && takes_inserts(replica)
                    && takes_inserts(theirs)
                    && !replica.replica_is_active.contains_key(&theirs.replica_name)
                    && !theirs.replica_is_active.contains_key(&replica.replica_name)
                {
                    findings.push(finding(
                        Severity::Critical,
                        subject.clone(),
                        "two replicas use the same Keeper path but do not see each other, so they are connected to \
                         different Keepers",
                        vec![
                            format!("{} sees {:?}", node.name, replica.replica_is_active.keys()),
                            format!("{} sees {:?}", other.name, theirs.replica_is_active.keys()),
                        ],
                        "Compare the <zookeeper> section of the two servers, and correct the one that differs",
                    ));
                }
            }
        }
    }
    findings
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use keephouse_testkit::SimCluster;

    pub fn replica(name: &str) -> Replica {
        Replica {
            database: "app".into(),
            table: "ev".into(),
            zookeeper_name: "default".into(),
            zookeeper_path: "/ev".into(),
            replica_name: name.into(),
            is_readonly: false,
            readonly_secs: None,
            is_session_expired: false,
            delay_secs: Some(0),
            queue_size: 0,
            inserts_in_queue: 0,
            merges_in_queue: 0,
            part_mutations_in_queue: 0,
            queue_oldest_secs: None,
            log_entries_behind: Some(0),
            total_replicas: 2,
            active_replicas: 2,
            replica_is_active: [("s1r1".to_owned(), true), ("s1r2".to_owned(), true)].into(),
            lost_part_count: 0,
            parts_to_check: 0,
            last_queue_update_exception: String::new(),
            zookeeper_exception: String::new(),
        }
    }

    fn node() -> Node {
        SimCluster::shape(1, 2).build().node("s1r1")
    }

    #[test]
    fn a_replica_without_keeper_is_no_replica_that_works() {
        assert!(takes_inserts(&replica("s1r1")));
        // The first thing to change when Keeper is gone. Everything else still looks healthy.
        assert!(!takes_inserts(&Replica { total_replicas: 0, ..replica("s1r1") }));
        assert!(!takes_inserts(&Replica { is_session_expired: true, ..replica("s1r1") }));
    }

    #[test]
    fn read_only_is_an_alarm_when_it_outlasts_a_restart() {
        let severity = |secs, age, no_session| {
            let replica = Replica { is_readonly: true, readonly_secs: secs, ..replica("s1r1") };
            judge_readonly(&replica, &node(), age, no_session).severity
        };
        let gone = Some("its Keeper session has expired");
        assert_eq!(severity(Some(59), 9000, gone), Severity::Info);
        assert_eq!(severity(Some(60), 9000, gone), Severity::Critical);
        assert_eq!(severity(Some(179), 9000, None), Severity::Info);
        assert_eq!(severity(Some(180), 9000, None), Severity::Critical);
        // It was never writable, so it has been read-only as long as it exists.
        assert_eq!(severity(None, 59, gone), Severity::Info);
        assert_eq!(severity(None, 60, gone), Severity::Critical);
        let forgotten = "Coordination error: No node, path /ev".to_owned();
        let replica = Replica { is_readonly: true, zookeeper_exception: forgotten, ..replica("s1r1") };
        assert!(judge_readonly(&replica, &node(), 5, None).fix.unwrap().contains("SYSTEM RESTORE REPLICA"));
    }

    #[test]
    fn lag_is_excused_only_while_a_server_catches_up() {
        let severity = |delay, uptime| {
            judge_lag(&Replica { delay_secs: delay, ..replica("s1r1") }, None, &node(), uptime).map(|f| f.severity)
        };
        assert_eq!(severity(Some(59), 90_000), None);
        assert_eq!(severity(Some(60), 90_000), Some(Severity::Warning));
        assert_eq!(severity(Some(300), 90_000), Some(Severity::Critical));
        assert_eq!(severity(None, 90_000), Some(Severity::Critical));
        assert_eq!(severity(Some(4000), 120), Some(Severity::Info));
        assert_eq!(severity(Some(400), 500), Some(Severity::Critical), "it fell behind after it started");
        assert_eq!(severity(Some(4000), 601), Some(Severity::Critical), "it had time enough");
        let joining = Node { phase: Phase::Joining, ..node() };
        let behind = Replica { delay_secs: Some(4000), log_entries_behind: Some(7), ..replica("s1r1") };
        assert_eq!(judge_lag(&behind, None, &joining, 90_000).unwrap().severity, Severity::Info);
        let found = judge_lag(&behind, None, &node(), 90_000).unwrap();
        assert!(found.evidence.contains(&"7 entries of the replication log not read yet".to_owned()), "{found:?}");
    }

    /// What is said of a table that reads the log `step` entries further between two looks.
    async fn unread_after(step: u64) -> Vec<Unread> {
        use keephouse_core::sql::Rows;
        use serde_json::json;
        use std::sync::atomic::{AtomicU64, Ordering};
        let sim = SimCluster::shape(1, 1).build();
        let next = AtomicU64::new(3);
        sim.on_sql("SELECT database, table, log_pointer, ... FROM system.replicas ...", move |_, _| {
            let columns = ["database", "table", "log_pointer", "entries", "secs"].map(str::to_owned).to_vec();
            let pointer = next.fetch_add(step, Ordering::Relaxed);
            Ok(Rows { columns, rows: vec![vec![json!("app"), json!("ev"), json!(pointer), json!(95), json!(80)]] })
        });
        let (cx, shared) = (sim.check_cx(), super::super::facts::Shared::default());
        let behind = Replica { log_entries_behind: Some(95), ..replica("s1r1") };
        unread(&Look::new(&cx, &shared, None), &sim.node("s1r1"), &[behind]).await.unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn a_replica_that_reads_the_log_slowly_does_read_it() {
        assert_eq!(unread_after(0).await.len(), 1);
        assert_eq!(unread_after(1).await, []);
    }

    #[test]
    fn a_replica_that_does_not_read_the_log_is_behind_whatever_it_says() {
        let unread = |secs| Unread { database: "app".into(), table: "ev".into(), log_pointer: 500, entries: 998, secs };
        let judge = |secs, uptime| judge_lag(&replica("s1r1"), Some(&unread(secs)), &node(), uptime).unwrap();
        assert_eq!(judge(60, 90_000).severity, Severity::Warning);
        assert_eq!(judge(300, 90_000).severity, Severity::Critical);
        assert_eq!(judge(300, 120).severity, Severity::Info, "it has just started");
        let found = judge(300, 90_000);
        assert!(found.evidence[0].contains("5 min, and 998 entries wait"), "{found:?}");
        assert!(found.fix.unwrap().contains("SYSTEM START PULLING REPLICATION LOG `app`.`ev`"));
    }

    #[test]
    fn copies_of_a_table_have_to_know_each_other() {
        let sim = SimCluster::shape(1, 2).build();
        let nodes = [sim.node("s1r1"), sim.node("s1r2")];
        let judged = |a: Replica, b: Replica| -> Vec<_> {
            let found = judge_paths("1", nodes.iter().zip([&a, &b]));
            found.into_iter().map(|f| f.message.split(':').next().unwrap().to_owned()).collect()
        };
        assert_eq!(judged(replica("s1r1"), replica("s1r2")), Vec::<String>::new());
        let elsewhere = Replica { zookeeper_path: "/other".into(), ..replica("s1r2") };
        assert!(judged(replica("s1r1"), elsewhere)[0].contains("different Keeper paths"));
        let (one, other) = (replica("s1r1"), replica("s1r1"));
        assert_eq!(twins(&[(&nodes[0], &one), (&nodes[1], &other)])["app.ev"].len(), 2);
        let other = replica("s1r2");
        assert!(twins(&[(&nodes[0], &one), (&nodes[1], &other)]).is_empty());
        let alone = |name: &str| Replica { replica_is_active: [(name.to_owned(), true)].into(), ..replica(name) };
        assert!(judged(alone("s1r1"), alone("s1r2"))[0].contains("do not see each other"));
        // One that lost Keeper sees nobody, which is another problem.
        let cut_off = Replica { total_replicas: 0, replica_is_active: BTreeMap::new(), ..replica("s1r2") };
        assert_eq!(judged(alone("s1r1"), cut_off), Vec::<String>::new());
    }
}
