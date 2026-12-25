//! Fills the new table.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use keephouse_core::sql::{Query, ident, literal};
use tokio::time::Instant;

use super::look::{self, Seen};
use super::notes::Note;
use super::parts::{Arrival, Chunk, Landing, Part, Trail, arrival, closure, diff, next, places};
use super::{End, Reply, Work, hidden_rows, needs, of_changes, shape};
use crate::action::Name;
use crate::cost::{ident_of, rows_problem, size};
use crate::report::Problem;

const MIB: u64 = 1 << 20;
/// Compressed bytes that are copied at once, if they are more than one part.
const CHUNK: u64 = 16 << 30;
/// Merges leave parts above this size alone, while the rest of a large table is copied.
const FIRST_LIMIT: u64 = 8 << 30;
/// Below this size, copying all that is left is quick.
const LAST_LIMIT: u64 = 16 * MIB;
/// Errors that are about the state of the server and not about the rows: too many queries, memory,
/// read-only table, disk space, killed query, Keeper.
const PASSING: [i32; 6] = [202, 241, 242, 243, 394, 999];
/// The exchange comes once everything new can be copied in this time.
const SHORT: Duration = Duration::from_secs(5);
/// Connections that may break in a row while rows are attached.
const LOSSES: u32 = 5;

fn passes(problem: &Problem) -> bool {
    problem.clickhouse_code.is_some_and(|code| PASSING.contains(&code))
}

impl Work<'_, '_> {
    /// Finish what an earlier run was in the middle of, and remove what it left.
    pub(super) async fn settle(&mut self) -> Result<(), End> {
        if let Some((shard, partitions)) = self.state.emptying.clone() {
            self.empty(shard, &partitions).await?;
        }
        if let Some(chunk) = self.state.open.clone() {
            let host = self.copier(chunk.shard);
            self.publish(host, chunk, true).await?;
        }
        self.drop_stagings().await
    }

    /// Drop every staging table of this rebuild.
    pub(super) async fn drop_stagings(&self) -> Result<(), End> {
        for shard in self.shards() {
            let host = self.copier(shard);
            for name in self.stagings(host, "").await? {
                self.drop_staging(host, &name).await?;
            }
        }
        Ok(())
    }

    /// Copy everything, and go on until so little is left that the tables can change places.
    pub(super) async fn fill(&mut self) -> Result<(), End> {
        let (table, shadow) = (self.names.table.clone(), self.names.shadow.clone());
        let before = self.begun()?.limits.clone();
        // An earlier run may have stopped them.
        self.merges("START", &table).await?;
        let hosts = self.everywhere(&table).await?;
        let largest = hosts.iter().map(Seen::bytes).max().unwrap_or(0);
        // New rows are merged into parts below the limit while larger ones are copied. Each round
        // leaves less, and takes less time in which more can arrive.
        let mut limit = (largest / 8).min(FIRST_LIMIT);
        let now = shape::limits(&hosts[0].engine_full);
        if now != before {
            // A run ended here without a word. Merges below a higher limit could join what it copied
            // with new rows.
            limit = shape::largest_merge(&now).map_or(limit, |now| limit.min(now));
        }
        while limit >= LAST_LIMIT {
            self.limit(&table, limit, &before).await?;
            for shard in self.shards() {
                self.catch_up(shard, Some(limit)).await?;
            }
            limit /= 8;
        }
        self.limit(&table, 1, &before).await?;
        self.wait_for_merges(&table).await?;
        let mut last = Duration::MAX;
        loop {
            let start = Instant::now();
            for shard in self.shards() {
                self.catch_up(shard, None).await?;
            }
            // Each round copies what arrived during the one before. Parts pile up while merges are held
            // back, so go on only while that makes the rounds much shorter.
            let took = start.elapsed();
            if took < SHORT || took > last / 2 {
                break;
            }
            last = took;
        }
        self.verify().await?;
        self.limit(&shadow, 1, &shape::Limits::new()).await?;
        // From the last copy until long after the exchange, not even a person who asks for a merge gets
        // one. It could join copied rows with others, and then nothing can be copied again.
        loop {
            self.wait_for_merges(&table).await?;
            self.merges("STOP", &table).await?;
            for shard in self.shards() {
                self.catch_up(shard, None).await?;
            }
            let hosts = self.everywhere(&table).await?;
            self.same_as_before(&hosts)?;
            if hosts.iter().all(|seen| seen.unfinished == 0 && !seen.patches) {
                return Ok(());
            }
            // A change of rows came meanwhile, and waits.
            self.merges("START", &table).await?;
        }
    }

    /// Stop merges and mutations of a table on every host, or let them go on.
    pub(super) async fn merges(&mut self, word: &str, table: &Name) -> Result<(), End> {
        for host in 0..self.hosts().len() {
            self.must(host, &format!("SYSTEM {word} MERGES {}", ident_of(table))).await?;
        }
        self.held = word == "STOP";
        Ok(())
    }

    /// Until merges and mutations that began before the limit have ended.
    async fn wait_for_merges(&self, table: &Name) -> Result<(), End> {
        let mut told = Instant::now();
        loop {
            let hosts = self.everywhere(table).await?;
            if let Some(refusal) = of_changes(table, &hosts) {
                return Err(refusal.into());
            }
            if hosts.iter().all(|seen| seen.merging.is_empty() && seen.unfinished == 0) {
                return Ok(());
            }
            self.may_go_on()?;
            self.crowded(&hosts)?;
            if told.elapsed() > Duration::from_secs(1) {
                self.cx.say(format!("waiting for merges and mutations of {table}"));
                told = Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Without merges the parts pile up. Stop before the server slows writers down for it.
    fn crowded(&self, hosts: &[Seen]) -> Result<(), End> {
        for seen in hosts {
            let mut count: BTreeMap<&str, u64> = BTreeMap::new();
            for part in &seen.parts {
                *count.entry(&part.partition).or_default() += 1;
            }
            let most = count.into_values().max().unwrap_or(0);
            if most > seen.delay_from / 2 {
                let reason =
                    format!("{} got {most} parts in one partition while merges were held back", self.names.table);
                return Err(Problem::new("too-busy", reason)
                    .with_fix("Run this again when fewer inserts arrive. What was copied is kept")
                    .into());
            }
        }
        Ok(())
    }

    /// Copy the parts of a shard that were not copied yet, but not those that arrive meanwhile. With a
    /// limit, only the parts that merges leave alone.
    pub(super) async fn catch_up(&mut self, shard: u32, limit: Option<u64>) -> Result<(), End> {
        let swapped = self.state.swapping;
        let source = if swapped { self.names.old.clone() } else { self.names.table.clone() };
        let host = self.copier(shard);
        let nothing = BTreeSet::new();
        loop {
            if !swapped {
                self.may_go_on()?;
            }
            self.sync(host, &source).await?;
            let old = self.on(&source, host).await?;
            if old.patches && !swapped {
                let reason = format!("{source} has changes in patch parts, which a copy would not see");
                return Err(Problem::new("patch-parts", reason)
                    .with_fix(format!("ALTER TABLE {source} APPLY PATCHES, then run this again"))
                    .into());
            }
            if old.policies && !swapped {
                return Err(hidden_rows(&source).into());
            }
            if limit.is_none() && !swapped {
                self.crowded(std::slice::from_ref(&old))?;
            }
            let chunks = self.state.of_shard(shard);
            let diff = diff(&old.parts, &chunks, old.keeps_rows(), &old.changes);
            if swapped {
                self.late.insert(shard, diff.changed);
            } else if !diff.stale.is_empty() {
                self.cx.say("rows changed that were copied already, so their partitions are copied again");
                let stale = diff.stale.iter().map(|index| chunks[*index].staging.clone()).collect();
                self.again(shard, &stale).await?;
                continue;
            }
            let parts = next(&diff.new, if self.held { &nothing } else { &old.merging }, limit, CHUNK);
            if parts.is_empty() {
                return Ok(());
            }
            let last = limit.is_none() && parts.len() == diff.new.len();
            if self.copy(shard, &source, &old, &parts).await? && last {
                return Ok(());
            }
        }
    }

    pub(super) async fn sync(&self, host: usize, table: &Name) -> Result<(), End> {
        if self.on(table, host).await?.replicated() {
            self.must(host, &format!("SYSTEM SYNC REPLICA {} LIGHTWEIGHT", ident_of(table))).await?;
        }
        Ok(())
    }

    /// Copy these parts. `false` if that did not work this time.
    async fn copy(&mut self, shard: u32, source: &Name, old: &Seen, parts: &[Part]) -> Result<bool, End> {
        let host = self.copier(shard);
        let target = self.target();
        let bytes: u64 = parts.iter().map(|part| part.bytes).sum();
        let hosts = self.everywhere(&target).await?;
        let free =
            hosts.iter().zip(self.hosts()).filter(|(_, h)| h.shard == shard).filter_map(|(seen, _)| seen.free).min();
        if let Some(free) = free.filter(|free| *free < needs(bytes)) {
            let reason = format!("the next rows need {}, and a host has {} free", size(needs(bytes)), size(free));
            return Err(Problem::new("disk-space", reason).with_fix("Make room, then run this again").into());
        }
        let new = &hosts[host];
        let masked = parts.iter().any(|part| part.masked);
        if masked && old.policies {
            let reason =
                format!("{source} has deleted rows and a row policy, so nobody can count what a copy must have");
            return Err(Problem::new("row-policy", reason)
                .with_fix("Remove the rows with ALTER TABLE ... APPLY DELETED MASK, then run this again")
                .into());
        }
        self.cx.say(format!("copying {} in {} parts", size(bytes), parts.len()));

        self.count += 1;
        let staging = format!("rebuild_{}_{}_{}s", self.id()?, self.cx.session().epoch, self.count);
        let table = staging_table(&staging);
        self.must(host, &shape::staging(&table, &target, &new.engine_full)).await?;
        let names: Vec<&str> = parts.iter().map(|part| part.name.as_str()).collect();
        let settings = [
            ("async_insert", "0"),
            ("optimize_on_insert", "0"),
            ("insert_allow_materialized_columns", "1"),
            ("max_partitions_per_insert_block", "0"),
            // The table may drop inserts that say the same as an earlier one. Here they are other rows.
            ("insert_deduplicate", "0"),
            ("deduplicate_insert", "disable"),
            // The user's settings must not change which rows are read.
            ("final", "0"),
            ("limit", "0"),
            ("offset", "0"),
            ("max_execution_time", "0"),
            ("max_rows_to_read", "0"),
            ("max_bytes_to_read", "0"),
            ("force_primary_key", "0"),
            ("force_index_by_date", "0"),
        ];
        let copy = self.query(shape::copy(&table, source, old, new, &names), &settings)?;
        let copy = copy.setting("log_comment", self.copied(&staging)?);
        match self.tell(host, &copy, rows_problem).await? {
            Reply::Yes => {}
            Reply::No(problem) => {
                self.drop_staging(host, &staging).await?;
                if passes(&problem) {
                    return self.missed(problem).await;
                }
                return Err(self.not_copied(source, &names, problem));
            }
            Reply::Lost(why) => {
                self.quiet(true).await?;
                self.drop_staging(host, &staging).await?;
                return self.missed(Problem::new("no-connection", why)).await;
            }
        }
        let there = self.on(&Name { database: Some("keephouse".into()), name: staging.clone() }, host).await?;
        // With deleted rows, the parts do not say how many are left. Then the copy has to have what a SELECT
        // shows.
        let mut differs = !masked && there.rows() != parts.iter().map(|part| part.rows).sum::<u64>();
        if !differs {
            let same = self.query(shape::same(&table, source, old, new, &names), &settings)?;
            match self.tell(host, &same, rows_problem).await? {
                Reply::Yes => {}
                Reply::No(problem) if problem.clickhouse_code == Some(shape::THROWN) => differs = true,
                Reply::No(problem) => {
                    self.drop_staging(host, &staging).await?;
                    if passes(&problem) {
                        return self.missed(problem).await;
                    }
                    let reason = format!("cannot compare a copy with rows of {source}: {}", problem.message);
                    return Err(Problem { message: reason, ..problem }
                        .with_fix("Run this again when the host is well")
                        .into());
                }
                Reply::Lost(why) => {
                    self.drop_staging(host, &staging).await?;
                    return self.missed(Problem::new("no-connection", why)).await;
                }
            }
        }
        if differs || masked {
            let now = self.on(source, host).await?.parts;
            let whole = parts.iter().all(|part| now.iter().any(|other| other.name == part.name));
            if differs || !whole {
                self.drop_staging(host, &staging).await?;
            }
            if !whole {
                self.cx.say(format!("parts of {source} were merged while they were copied, so they are read again"));
                return Ok(false);
            }
        }
        if differs {
            let reason = format!("a copy of these parts of {source} has other rows than they: {}", names.join(", "));
            return Err(Problem::new("rows-missing", reason)
                .with_fix("The user of the migration must see all rows, so look for a row policy. Then run this again")
                .into());
        }
        self.misses = 0;
        let mut into: BTreeMap<String, Landing> = BTreeMap::new();
        for part in &there.landed {
            let highest = || new.landed.iter().filter(|p| p.partition == part.partition).map(|p| p.blocks.max).max();
            let landing = into
                .entry(part.partition.clone())
                .or_insert_with(|| Landing { uuids: Vec::new(), after: highest().unwrap_or(-1) });
            landing.uuids.push(part.uuid.clone());
        }
        let parts = parts.iter().map(Into::into).collect();
        let chunk = Chunk { shard, staging, parts, rows: there.rows(), into, at: there.now, late: BTreeMap::new() };
        self.note(Note::Staged(chunk.clone())).await?;
        self.publish(host, chunk, false).await?;
        Ok(true)
    }

    /// The server refused to copy these parts.
    fn not_copied(&self, source: &Name, parts: &[&str], problem: Problem) -> End {
        let rule = if problem.clickhouse_code == Some(shape::THROWN) { "values-do-not-fit" } else { &problem.rule };
        let reason = format!("cannot copy rows of {source}: {}", problem.message);
        let again = Problem { rule: rule.to_owned(), message: reason, ..problem };
        if self.state.swapping {
            let fix = format!(
                "The rows of these parts are not in {} yet: {}. Insert them as they should be, and settle the step with \
                 `kh migrate settle`",
                self.names.table,
                parts.join(", ")
            );
            return End::Person(again.with_fix(fix));
        }
        again.with_fix("Correct that, then run this again. Rows that were copied are kept").into()
    }

    /// Where the rows go now.
    fn target(&self) -> Name {
        if self.state.swapping { self.names.table.clone() } else { self.names.shadow.clone() }
    }

    /// Try again after a while, unless it goes wrong every time.
    async fn missed(&mut self, problem: Problem) -> Result<bool, End> {
        self.misses += 1;
        if self.misses < 5 {
            self.cx.say(problem.message);
            tokio::time::sleep(Duration::from_secs(2) * self.misses).await;
            return Ok(false);
        }
        let reason = format!("cannot copy rows of {}: {}", self.names.table, problem.message);
        Err(Problem { message: reason, ..problem }.with_fix("Run this again when the host is well").into())
    }

    /// The mark of the statement that fills a staging table.
    fn copied(&self, staging: &str) -> Result<String, End> {
        Ok(format!("{}copy:{staging}", self.tag()?))
    }

    /// The mark of every ATTACH from a staging table, without the partition. A later run asks the query
    /// log for it, so it keeps the name that the table had first.
    fn attached(&self, staging: &str) -> Result<String, End> {
        Ok(format!("{}attach:{staging}:", self.tag()?))
    }

    /// What the query log of a host says about every ATTACH of these rows, by partition.
    async fn trails(&self, host: usize, chunk: &Chunk) -> Result<BTreeMap<String, Trail>, End> {
        let cluster = self.cx.cluster();
        let flush = Query::new("SYSTEM FLUSH LOGS query_log").with_timeout(Duration::from_secs(60));
        if cluster.tell_host(host, &flush).await.is_err() {
            // The last entries may be missing, so the log cannot tell.
            return Ok(BTreeMap::new());
        }
        let look = look::log(&self.copied(&chunk.staging)?, &self.attached(&chunk.staging)?, chunk.at);
        let sight = cluster.everywhere(&look).await.swap_remove(host);
        Ok(sight.map(|sight| look::trails(&sight, chunk.into.keys())).unwrap_or_default())
    }

    /// Attach the parts of a staging table, unless they are there already. With `doubt`, an earlier
    /// attempt may still be under way.
    async fn publish(&mut self, host: usize, chunk: Chunk, mut doubt: bool) -> Result<(), End> {
        let target = self.target();
        let mark = self.attached(&chunk.staging)?;
        let mut said = None;
        let mut tried = doubt;
        let mut lost = 0;
        // The server said yes to these. It says so too when it finds that it had the parts before.
        let mut arrived: BTreeSet<&String> = BTreeSet::new();
        while lost <= LOSSES {
            let mut staging = Some(chunk.staging.clone());
            let mut trails = BTreeMap::new();
            if doubt {
                // Under another name, nothing that arrives late finds it.
                staging = self.stagings(host, &chunk.staging).await?.into_iter().next();
                if let Some(name) = &staging {
                    self.count += 1;
                    let other = format!("{}{}_{}", chunk.staging, self.cx.session().epoch, self.count);
                    let rename = format!("RENAME TABLE {} TO {}", staging_table(name), staging_table(&other));
                    let _ = self.send(host, rename, &[]).await?;
                    staging = self.stagings(host, &chunk.staging).await?.into_iter().next();
                    if staging.as_ref() != Some(&other) {
                        lost += 1;
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                }
                self.quiet(false).await?;
                self.sync(host, &target).await?;
                trails = self.trails(host, &chunk).await?;
            }
            let there = self.on(&target, host).await?.landed;
            let mut missing = Vec::new();
            let mut unclear = false;
            for (partition, landing) in chunk.into.iter().filter(|(partition, _)| !arrived.contains(partition)) {
                // Before the first attempt, what others did there meanwhile says nothing about these rows.
                let seen = if tried { arrival(partition, landing, &there) } else { Arrival::No };
                // Parts can be merged, dropped and forgotten. Then the server knows whether it attached them.
                let told = trails.get(partition).map_or(Arrival::Unclear, Trail::arrival);
                match if seen == Arrival::Yes || told == Arrival::Unclear { seen } else { told } {
                    Arrival::Yes => {}
                    Arrival::No => missing.push(partition),
                    Arrival::Unclear => unclear = true,
                }
            }
            if missing.is_empty() && !unclear {
                let late = if self.state.swapping { places(&chunk.into, &there) } else { BTreeMap::new() };
                self.note(Note::Attached { staging: chunk.staging.clone(), late }).await?;
                if let Some(staging) = staging {
                    self.drop_staging(host, &staging).await?;
                }
                return Ok(());
            }
            let Some(staging) = staging.filter(|_| !unclear) else {
                for name in self.stagings(host, &chunk.staging).await? {
                    self.drop_staging(host, &name).await?;
                }
                if missing.len() == chunk.into.len() {
                    // The rows are still in the old table.
                    return self.note(Note::Discarded { staging: chunk.staging }).await;
                }
                if self.state.swapping {
                    return Err(End::Person(unclear_rows(&self.names.old, &target, &chunk)));
                }
                return self.again(chunk.shard, &[chunk.staging].into()).await;
            };
            if let Some(problem) = said {
                return Err(End::Problem(problem));
            }
            tried = true;
            for partition in missing {
                let attach = format!(
                    "ALTER TABLE {} ATTACH PARTITION ID {} FROM {}",
                    ident_of(&target),
                    literal(partition),
                    staging_table(&staging)
                );
                match self.send(host, attach, &[("log_comment", &format!("{mark}{partition}"))]).await? {
                    Reply::Yes => {
                        arrived.insert(partition);
                        lost = 0;
                    }
                    Reply::No(mut problem) => {
                        problem.message = format!("cannot attach rows to {target}: {}", problem.message);
                        said = Some(problem.with_fix("Run this again when the host is well"));
                        doubt = true;
                        break;
                    }
                    Reply::Lost(_) => {
                        doubt = true;
                        lost += 1;
                        break;
                    }
                }
            }
        }
        Err(Problem::new("outcome-unknown", format!("nobody can tell whether rows arrived in {target}"))
            .with_fix("Run this again when the hosts are well. It looks before it does anything")
            .into())
    }

    /// Forget chunks whose rows have changed, with everything that shares a partition of the new table
    /// with them. Only while nobody else writes there.
    async fn again(&mut self, shard: u32, stagings: &BTreeSet<String>) -> Result<(), End> {
        let mut chunks = self.state.of_shard(shard);
        chunks.extend(self.state.open.clone());
        let stale = (0..chunks.len()).filter(|index| stagings.contains(&chunks[*index].staging)).collect();
        for (host, seen) in self.everywhere(&self.names.shadow).await?.iter().enumerate() {
            self.has_only_copies(&self.names.shadow, host, seen)?;
        }
        let (lost, partitions) = closure(&chunks, &stale);
        let stagings = lost.iter().map(|index| chunks[*index].staging.clone()).collect();
        self.note(Note::Emptying { shard, partitions: partitions.clone(), stagings }).await?;
        self.empty(shard, &partitions).await
    }

    async fn empty(&mut self, shard: u32, partitions: &BTreeSet<String>) -> Result<(), End> {
        let shadow = self.names.shadow.clone();
        let host = self.copier(shard);
        for _ in 0..4 {
            self.sync(host, &shadow).await?;
            let mut left = self.on(&shadow, host).await?.parts;
            left.retain(|part| part.rows > 0 && partitions.contains(&part.partition));
            let left: BTreeSet<String> = left.into_iter().map(|part| part.partition).collect();
            if left.is_empty() {
                return self.note(Note::Emptied).await;
            }
            for partition in left {
                let drop = format!("ALTER TABLE {} DROP PARTITION ID {}", ident_of(&shadow), literal(&partition));
                if let Reply::No(problem) = self.send(host, drop, &[("max_partition_size_to_drop", "0")]).await? {
                    return Err(End::Problem(problem));
                }
            }
        }
        Err(Problem::new("outcome-unknown", format!("{shadow} still has rows that were removed"))
            .with_fix("Run this again when the hosts are well")
            .into())
    }

    /// Whether the new table has every row that was copied, on every host, and the old one is as it was.
    async fn verify(&mut self) -> Result<(), End> {
        let (table, shadow) = (self.names.table.clone(), self.names.shadow.clone());
        for host in 0..self.hosts().len() {
            self.sync(host, &shadow).await?;
        }
        for (host, seen) in self.everywhere(&shadow).await?.iter().enumerate() {
            let shard = self.hosts()[host].shard;
            let copied: u64 = self.state.chunks.iter().filter(|c| c.shard == shard).map(|c| c.rows).sum();
            if seen.keeps_rows() && seen.rows() != copied {
                let name = crate::route::label(&self.hosts()[host]);
                let reason = format!("{shadow} has {} rows on {name}, but {copied} were copied", seen.rows());
                return Err(Problem::new("rows-differ", reason)
                    .with_fix(format!(
                        "Somebody else may have changed it. Insert into {table} what it lacks, drop {shadow} on every host, and \
                         run this again"
                    ))
                    .into());
            }
        }
        self.same_as_before(&self.everywhere(&table).await?)?;
        self.views(Some(&shadow)).await
    }

    /// Whether the old table still has the definition that the new one was made for.
    fn same_as_before(&self, hosts: &[Seen]) -> Result<(), End> {
        let (table, begun) = (&self.names.table, self.begun()?);
        for seen in hosts {
            if shape::digest(seen) != begun.digest || !begun.uuids.values().any(|uuid| *uuid == seen.uuid) {
                return Err(Problem::new("table-changed", format!("somebody changed {table} during the rebuild"))
                    .with_fix("Run this again. The copy starts from the beginning")
                    .into());
            }
        }
        Ok(())
    }

    /// Staging tables on a host whose names begin like this.
    async fn stagings(&self, host: usize, name: &str) -> Result<Vec<String>, End> {
        let prefix = if name.is_empty() { format!("rebuild_{}_", self.id()?) } else { name.to_owned() };
        let sight = self.answers(&look::stagings(&prefix)).await?.swap_remove(host);
        Ok(sight.of("staging").map(|(name, _)| name.to_owned()).collect())
    }

    async fn drop_staging(&self, host: usize, name: &str) -> Result<(), End> {
        let table = staging_table(name);
        self.must(host, &format!("DROP TABLE IF EXISTS {table} SYNC SETTINGS max_table_size_to_drop = 0")).await
    }
}

fn staging_table(name: &str) -> String {
    format!("keephouse.{}", ident(name))
}

fn unclear_rows(old: &Name, target: &Name, chunk: &Chunk) -> Problem {
    let names: Vec<&str> = chunk.parts.iter().map(|part| part.name.as_str()).collect();
    let reason = format!(
        "nobody can tell whether the {} rows of these parts of {old} are in {target}, because its parts were merged: {}",
        chunk.rows,
        names.join(", ")
    );
    Problem::new("rows-unclear", reason)
        .with_fix(format!("Compare them (`_part IN (...)`) with {target}, insert what is missing, and settle the step with `kh migrate settle`"))
}
