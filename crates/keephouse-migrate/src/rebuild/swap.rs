//! Lets the tables change places and copies what was written meanwhile.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::Moment;
use keephouse_core::sql::Query;
use tokio::time::Instant;

use super::look::{self, Seen};
use super::notes::Note;
use super::parts::{diff, emptied, missed};
use super::places::Stand;
use super::shape::{self, Names};
use super::{End, Lock, PATIENCE, Reply, Work};
use crate::action::Name;
use crate::cluster::{Look, NOT_ENOUGH_PRIVILEGES};
use crate::cost::ident_of;
use crate::facts::server_problem;
use crate::report::Problem;
use crate::route::label;
use crate::run::Halt;

/// How long inserts that began before the exchange may go on before they are cut off.
const INSERTS: Duration = Duration::from_secs(300);
/// How long a host may take to refuse inserts, or to take them again. Clients wait meanwhile.
const MOMENT: Duration = Duration::from_secs(10);
/// True in `system.tables` for a table that is not the old one.
const IS_NEW: &str = "position({old:String}, toString(uuid)) = 0";

impl Work<'_, '_> {
    /// From here on the ledger says that the tables change places, and every later run goes on with
    /// that.
    pub(super) async fn swap(&mut self) -> Result<(), End> {
        let attempt = self.begun()?.attempt;
        let part = format!("exchange-{attempt}");
        let set_aside = format!("set-aside-{attempt}");
        let swapped = self.cx.is_done(&set_aside) || self.have_swapped(&part).await?;
        // Otherwise an earlier run may have sent the EXCHANGE.
        let first = !self.state.swapping;
        if first {
            for host in 0..self.hosts().len() {
                // What is still in the queue at the exchange would fail.
                self.must(host, "SYSTEM FLUSH ASYNC INSERT QUEUE").await?;
            }
        }
        let close = !swapped && !self.around().await?.readers.is_empty();
        if first {
            // Before the tables refuse inserts, so that every run that ends after this lets them in again.
            self.note(Note::Swapping).await?;
        }
        self.hold().await?;
        if close && let Err(end) = self.close().await {
            if first && self.open().await.is_ok() {
                self.note(Note::NotSwapped).await?;
            }
            return Err(end);
        }
        if !swapped {
            let exchange =
                format!("EXCHANGE TABLES {} AND {}", ident_of(&self.names.table), ident_of(&self.names.shadow));
            let exchanged = tokio::select! {
                exchanged = self.cx.statement(&part, &exchange) => exchanged,
                never = self.open_early(), if close => match never {},
            };
            if let Err(halt) = exchanged {
                let said_no = matches!(&halt, Halt::Step(stopped) if stopped.1.clickhouse_code.is_some());
                if said_no && self.open().await.is_ok() && self.nobody_swapped().await? {
                    self.note(Note::NotSwapped).await?;
                }
                return Err(halt.into());
            }
        }
        self.open().await?;
        self.set_aside(&set_aside).await?;
        self.aside = true;
        Ok(())
    }

    /// Whether the tables have changed places. `false` when that is still to come, or an earlier run sent the EXCHANGE and
    /// did not see its end: then the statement itself looks at what became of it.
    async fn have_swapped(&self, exchange: &str) -> Result<bool, End> {
        if self.cx.is_open(exchange) {
            return Ok(false);
        }
        match self.stand().await? {
            Stand::Changed => Ok(true),
            Stand::Before if !self.cx.is_done(exchange) => Ok(false),
            Stand::Before => Err(self.back_again()),
            Stand::Another => Err(self.displaced()),
        }
    }

    fn displaced(&self) -> End {
        let reason = format!("somebody put another table in the place of {}", self.names.table);
        Problem::new("table-changed", reason)
            .with_fix("Give the table of the rebuild its name back, and run this again")
            .into()
    }

    /// The tables changed places, and somebody took that back.
    fn back_again(&self) -> End {
        let Names { table, shadow, .. } = &self.names;
        let reason = format!(
            "{table} is the old table again, although the ledger says that it changed places with {shadow}. Rows that came \
             in between are only in {shadow}"
        );
        Problem::new("changed-places", reason)
            .with_fix(format!(
                "To go on, run EXCHANGE TABLES {} AND {} on every host, and run this again. To keep the old table, insert into \
                 it what it lacks, drop {shadow} on every host and settle the step with `kh migrate settle` as not run",
                ident_of(table),
                ident_of(shadow)
            ))
            .into()
    }

    /// Give the old table its last name. An EXCHANGE that arrives late then finds one of its tables gone.
    async fn set_aside(&self, part: &str) -> Result<(), End> {
        let Names { shadow, old, .. } = &self.names;
        let rename = format!("RENAME TABLE {} TO {}", ident_of(shadow), ident_of(old));
        if !self.cx.is_open(part) && !self.cx.is_done(part) {
            match self.stand().await? {
                Stand::Changed => {}
                Stand::Before => return Err(self.back_again()),
                Stand::Another => return Err(self.displaced()),
            }
            let places = self.places().await?;
            let hosts = self.hosts().iter().zip(&places);
            let left: Vec<String> =
                hosts.filter(|(_, place)| place.old.as_ref() == Some(shadow)).map(|(host, _)| label(host)).collect();
            if left.is_empty() {
                return Ok(());
            }
            if left.len() < places.len() {
                let reason =
                    format!("the old table is called {old} on some hosts, and still {shadow} on {}", left.join(", "));
                return Err(Problem::new("changed-places", reason)
                    .with_fix(format!("Run {rename} on {}, then run this again", left.join(", ")))
                    .into());
            }
        }
        Ok(self.cx.statement(part, &rename).await?)
    }

    /// Make sure of the lock for the moment in which inserts fail. A host that hangs then holds up the
    /// ledger too, and the other hosts must not wait for that before they take inserts again.
    async fn hold(&mut self) -> Result<(), End> {
        let since = Moment::now();
        let lasts = self.cx.session().prove().await? * 5 / 6;
        self.lock = Some(Lock { since, lasts });
        Ok(())
    }

    /// Make both tables refuse inserts on every host. The new one comes first: nobody writes to it yet,
    /// and it shows whether every host answers.
    async fn close(&self) -> Result<(), End> {
        for name in [&self.names.shadow, &self.names.table] {
            let closed = join_all((0..self.hosts().len()).map(|host| self.close_on(host, name))).await;
            for (host, closed) in self.hosts().iter().zip(closed) {
                if let Err(why) = closed? {
                    let reason = format!("{} did not make {name} refuse inserts in time: {why}", label(host));
                    return Err(Problem::new("host-down", reason)
                        .with_fix("Bring the host back, then run this again. The tables have not changed places")
                        .into());
                }
            }
        }
        Ok(())
    }

    async fn close_on(&self, host: usize, name: &Name) -> Result<Result<(), String>, End> {
        match self.quick(host, &shape::close(name)).await? {
            Ok(()) => self.until(host, name, shape::CLOSED).await,
            Err(why) => Ok(Err(why)),
        }
    }

    /// Let the table that has the name now take inserts again.
    pub(super) async fn open(&mut self) -> Result<(), End> {
        let table = self.names.table.clone();
        let start = Instant::now();
        let mut shut: Vec<usize> = (0..self.hosts().len()).collect();
        loop {
            let tried = join_all(shut.iter().map(|host| self.open_on(*host))).await;
            let mut left = Vec::new();
            let mut reasons = Vec::new();
            for (host, opened) in shut.into_iter().zip(tried) {
                if let Err(why) = opened? {
                    left.push(host);
                    reasons.push(format!("{}: {why}", label(&self.hosts()[host])));
                }
            }
            self.opened = Some(left.is_empty());
            if left.is_empty() {
                return Ok(());
            }
            shut = left;
            let why = format!("inserts into {table} may still fail with TOO_MANY_PARTS on {}", reasons.join(", "));
            if start.elapsed() > PATIENCE {
                return Err(Problem::new("inserts-refused", why)
                    .with_fix("Run this again as soon as every host answers")
                    .into());
            }
            self.cx.say(why);
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    async fn open_on(&self, host: usize) -> Result<Result<(), String>, End> {
        let table = &self.names.table;
        let before = match self.is_so(host, table, IS_NEW).await? {
            Ok(true) => shape::limits(&self.cx.step.sql),
            Ok(false) => self.begun()?.limits.clone(),
            Err(why) => return Ok(Err(why)),
        };
        // Even if it looks open: an earlier statement that closes it may still be in a queue.
        match self.quick(host, &shape::open(table, &before)).await? {
            Ok(()) => self.until(host, table, &format!("NOT {}", shape::CLOSED)).await,
            Err(why) => Ok(Err(why)),
        }
    }

    /// Let each host take inserts again as soon as it has the new table. So a host that hangs during the
    /// exchange does not keep the others closed. Whoever waits for the exchange drops this.
    async fn open_early(&self) -> Infallible {
        let table = &self.names.table;
        let open = async |host: usize| {
            while !(matches!(self.is_so(host, table, IS_NEW).await, Ok(Ok(true)))
                && matches!(self.open_on(host).await, Ok(Ok(()))))
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        join_all((0..self.hosts().len()).map(open)).await;
        std::future::pending().await
    }

    /// Send a statement to one host, and do not wait long. The inner error says why it did not work.
    async fn quick(&self, host: usize, sql: &str) -> Result<Result<(), String>, End> {
        // In a database of the engine Replicated, nobody waits for the other hosts.
        let query = self.query(sql, &[("distributed_ddl_task_timeout", "0")])?.with_timeout(MOMENT);
        Ok(match self.soon(host, &query).await? {
            Reply::Yes => Ok(()),
            Reply::No(problem) => Err(problem.message),
            Reply::Lost(why) => Err(why),
        })
    }

    /// After its own timeout the client first cancels the statement, and a host that hangs does not answer
    /// that either.
    async fn soon(&self, host: usize, query: &Query) -> Result<Reply, End> {
        let answer = tokio::time::timeout(MOMENT, self.tell(host, query, server_problem)).await;
        answer.unwrap_or_else(|_| Ok(Reply::Lost(format!("no answer within {} seconds", MOMENT.as_secs()))))
    }

    /// Whether a condition holds for a table on one host. Unlike a look at every host, this waits for no
    /// other.
    async fn is_so(&self, host: usize, name: &Name, condition: &str) -> Result<Result<bool, String>, End> {
        let sql = format!(
            "SELECT throwIf(count() = 0) FROM system.tables WHERE database = {{d:String}} AND name = {{t:String}} \
             AND {condition} FORMAT Null"
        );
        let old: Vec<&str> = self.begun()?.uuids.values().map(String::as_str).collect();
        let query = self
            .query(sql, &[])?
            .with_timeout(MOMENT)
            .param("d", name.database.as_deref().unwrap_or_default())
            .param("t", &name.name)
            .param("old", old.join(" "));
        Ok(match self.soon(host, &query).await? {
            Reply::Yes => Ok(true),
            Reply::No(problem) if problem.clickhouse_code == Some(shape::THROWN) => Ok(false),
            Reply::No(problem) => Err(problem.message),
            Reply::Lost(why) => Err(why),
        })
    }

    /// Wait until it is so. A database of the engine Replicated does everything a moment later.
    async fn until(&self, host: usize, name: &Name, condition: &str) -> Result<Result<(), String>, End> {
        let start = Instant::now();
        loop {
            match self.is_so(host, name, condition).await? {
                Ok(true) => return Ok(Ok(())),
                Ok(false) if start.elapsed() < MOMENT => tokio::time::sleep(Duration::from_millis(50)).await,
                Ok(false) => return Ok(Err(format!("{name} has not changed yet"))),
                Err(why) => return Ok(Err(why)),
            }
        }
    }

    async fn nobody_swapped(&self) -> Result<bool, End> {
        let begun = self.begun()?;
        let known: BTreeSet<&String> = begun.uuids.values().collect();
        Ok(self.everywhere(&self.names.table).await?.iter().all(|seen| known.contains(&seen.uuid)))
    }

    /// Copy what the old table got meanwhile, until nothing can write to it any more.
    pub(super) async fn finish(&mut self) -> Result<(), End> {
        let (table, old) = (self.names.table.clone(), self.names.old.clone());
        let since = Instant::now();
        for (host, seen) in self.look(&old).await?.into_iter().enumerate() {
            if seen.is_none() {
                // An earlier run ended between the two statements of `let_go`.
                self.must(host, &format!("ATTACH TABLE IF NOT EXISTS {}", ident_of(&old))).await?;
            }
        }
        self.merges("STOP", &old).await?;
        self.settle().await?;
        self.copy_rest().await?;
        self.wait_for_inserts().await?;
        for host in 0..self.hosts().len() {
            self.let_go(host).await?;
        }
        // It may have been forgotten with the table.
        self.merges("STOP", &old).await?;
        loop {
            for host in 0..self.hosts().len() {
                self.sync(host, &old).await?;
            }
            self.copy_rest().await?;
            if self.nothing_left().await? {
                break;
            }
            self.cx.say(format!("waiting until every host has all of {old}"));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        self.changed_late().await?;
        self.set_free().await?;
        self.tell_lost_inserts(since.elapsed()).await;
        let digest = &self.begun()?.digest;
        if self.everywhere(&old).await?.iter().any(|seen| shape::digest(seen) != *digest) {
            let reason = format!("somebody changed the definition of {old} right before the tables changed places");
            return Err(Problem::new("changed-late", reason)
                .with_fix(format!(
                    "Its rows are in {table}. Do the same change there, copy the values of new columns, and settle the step \
                     with `kh migrate settle`"
                ))
                .into());
        }
        self.cx.say(format!("{table} has its new shape. The old table is kept as {old}: drop it when nobody needs it"));
        Ok(())
    }

    /// What is left is for a person to do, and running this again does not help. So leave the tables as they should be.
    pub(super) async fn hand_over(&mut self) -> Result<(), End> {
        self.set_free().await?;
        self.note(Note::HandedOver).await
    }

    /// Somebody may have changed copied rows in the moment before the exchange, when it could not be
    /// noticed any more. Or rows of the new table, before the last ones arrived there.
    async fn changed_late(&self) -> Result<(), End> {
        let (table, old) = (&self.names.table, &self.names.old);
        let new = self.everywhere(table).await?;
        let without = self.state.chunks.iter().filter(|chunk| {
            let mut hosts = self.hosts().iter().zip(&new).filter(|(host, _)| host.shard == chunk.shard);
            hosts.any(|(_, seen)| seen.changes.iter().any(|change| missed(&chunk.late, change)))
        });
        let without: Vec<&str> = without.flat_map(|chunk| &chunk.parts).map(|part| part.name.as_str()).collect();
        if !without.is_empty() {
            let reason = format!(
                "right after the tables changed places, somebody changed rows of {table}. The rows of these parts of {old} \
                 came later and do not have that change: {}",
                without.join(", ")
            );
            let fix = "See system.mutations for what it was, do it to those rows too, and settle the step with \
                       `kh migrate settle`";
            return Err(End::Person(Problem::new("changed-late", reason).with_fix(fix)));
        }
        let hosts = self.hosts().iter().zip(&new).filter(|(_, seen)| seen.keeps_rows());
        let emptied: BTreeSet<String> =
            hosts.flat_map(|(host, seen)| emptied(&self.state.of_shard(host.shard), &seen.parts)).collect();
        if !emptied.is_empty() {
            let reason = format!(
                "right after the tables changed places, somebody dropped rows of {table}. In these partitions, some rows \
                 of {old} came later and are still there: {}",
                emptied.into_iter().collect::<Vec<_>>().join(", ")
            );
            let fix = "Drop the partitions again if nothing in them is wanted, and settle the step with \
                       `kh migrate settle`";
            return Err(End::Person(Problem::new("changed-late", reason).with_fix(fix)));
        }
        let hosts = self.everywhere(old).await?;
        let parts: Vec<&str> = self.late.values().flatten().map(String::as_str).collect();
        let what = if hosts.iter().any(|seen| seen.unfinished > 0 || seen.patches) {
            "somebody changed rows".to_owned()
        } else if !parts.is_empty() {
            format!("rows were changed, dropped or merged with others in these parts: {}", parts.join(", "))
        } else {
            return Ok(());
        };
        let reason =
            format!("right before the tables changed places, {what}. The parts of {old} do not show which rows");
        let fix = format!(
            "All that was written later is in {table}. See system.mutations and system.part_log for what happened, do the \
             same to {table}, and settle the step with `kh migrate settle`"
        );
        Err(End::Person(Problem::new("changed-late", reason).with_fix(fix)))
    }

    async fn copy_rest(&mut self) -> Result<(), End> {
        for shard in self.shards() {
            self.catch_up(shard, None).await?;
        }
        Ok(())
    }

    /// Whether every part that any host has of the old table was copied.
    async fn nothing_left(&self) -> Result<bool, End> {
        let hosts = self.everywhere(&self.names.old).await?;
        Ok(hosts.iter().zip(self.hosts()).all(|(seen, host)| self.is_copied(host.shard, seen)))
    }

    /// Whether every part that a host has of the old table was copied.
    pub(super) fn is_copied(&self, shard: u32, old: &Seen) -> bool {
        diff(&old.parts, &self.state.of_shard(shard), old.keeps_rows(), &old.changes).new.is_empty()
    }

    /// Give inserts that began before the exchange time to end by themselves.
    async fn wait_for_inserts(&mut self) -> Result<(), End> {
        let look = look::inserts(&self.tag()?);
        let start = Instant::now();
        let mut waiting: Option<BTreeSet<(usize, String)>> = None;
        loop {
            let sights = self.answers(&look).await?;
            let now: BTreeSet<(usize, String)> = sights
                .iter()
                .enumerate()
                .flat_map(|(host, sight)| sight.of("insert").map(move |(id, _)| (host, id.to_owned())))
                .collect();
            let left: BTreeSet<_> = match &waiting {
                None => now,
                Some(before) => before.intersection(&now).cloned().collect(),
            };
            if left.is_empty() || start.elapsed() > INSERTS {
                return Ok(());
            }
            if start.elapsed() > Duration::from_secs(1) {
                self.cx.say(format!("waiting for {} inserts that began before the tables changed places", left.len()));
            }
            waiting = Some(left);
            tokio::time::sleep(Duration::from_millis(300)).await;
            // What they wrote so far is wanted in the new table.
            self.copy_rest().await?;
        }
    }

    /// Make a host close the old table and open it again. Afterwards no insert from before can write to
    /// it: a replicated table fails those that still run, and the other kind waits for them.
    async fn let_go(&mut self, host: usize) -> Result<(), End> {
        let old = ident_of(&self.names.old);
        let replicated = self.on(&self.names.old, host).await?.replicated();
        // A SELECT that began before the exchange holds the table too.
        let wait = [("lock_acquire_timeout", "600")];
        loop {
            let reply = if replicated {
                self.send(host, format!("SYSTEM RESTART REPLICA {old}"), &wait).await?
            } else {
                let reply = self.send(host, format!("DETACH TABLE {old} SYNC"), &wait).await?;
                self.must(host, &format!("ATTACH TABLE IF NOT EXISTS {old}")).await?;
                reply
            };
            match reply {
                Reply::Yes => break,
                // Waiting does not help here.
                Reply::No(problem) if problem.clickhouse_code == Some(NOT_ENOUGH_PRIVILEGES) => {
                    return Err(problem.with_fix("Give the user this right and run this again").into());
                }
                Reply::No(problem) => {
                    self.cx
                        .say(format!("waiting for statements that still use {}: {}", self.names.old, problem.message));
                }
                Reply::Lost(why) => {
                    self.cx.say(why);
                    // Gives up when the host stays away.
                    self.look(&self.names.old).await?;
                }
            }
            self.may_go_on()?;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        while self.on(&self.names.old, host).await?.readonly {
            self.cx.say(format!("waiting until {} is open again", self.names.old));
            self.may_go_on()?;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Ok(())
    }

    /// Asynchronous inserts that were in the queue at the exchange fail. A client that waits for them
    /// learns so, and one that does not has lost them.
    async fn tell_lost_inserts(&self, during: Duration) {
        let cluster = self.cx.cluster();
        let flush = Query::new("SYSTEM FLUSH LOGS asynchronous_insert_log").with_timeout(Duration::from_secs(20));
        for host in 0..self.hosts().len() {
            let _ = cluster.tell_host(host, &flush).await;
        }
        let look = Look::default()
            .select(
                "SELECT 'lost', '', toString(count()) FROM system.asynchronous_insert_log WHERE status != 'Ok' \
                 AND flush_time >= now() - {seconds:UInt32} AND database = {d:String} AND table = {t:String}",
            )
            .param("seconds", during.as_secs() + 5)
            .param("d", self.names.table.database.as_deref().unwrap_or_default())
            .param("t", &self.names.table.name);
        // The log may be off. Then nobody knows, and docs/migrations.md says what can happen.
        let sights = cluster.everywhere(&look).await;
        let lost: u64 =
            sights.iter().flatten().flat_map(|s| s.of("lost")).filter_map(|(_, n)| n.parse::<u64>().ok()).sum();
        if lost > 0 {
            self.cx.warn(format!(
                "{lost} asynchronous inserts failed when the tables changed places. See system.asynchronous_insert_log, and \
                 send those again whose client did not wait for them"
            ));
        }
    }
}
