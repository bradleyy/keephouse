//! Rows that a server has accepted and that no table has yet, although the client was told that they
//! are written.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::event::Event;
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Result};
use serde::Deserialize;

use super::job::without_limit;
use super::missing::{few, table};
use super::store::running;

/// Tables that pass their rows on. ClickHouse throws the rows of a `Buffer` table away when it is
/// flushed and there is no table behind it.
pub(super) const PASS_ON: &str = "SELECT database, name, toBool(engine = 'Buffer') AS is_buffer,
        toBool(ifNull(total_bytes, 0) > 0) AS has_rows, toBool(arrayExists(target -> startsWith(engine_full, target), (
            SELECT groupArray(concat('Buffer(', quoted[1], ', ', quoted[2], ', ')) FROM (
                SELECT arrayMap(x -> substring(toString([x]), 2, length(toString([x])) - 2), [database, name]) AS quoted
                FROM system.tables
            )
        ))) AS has_target
    FROM system.tables WHERE engine IN ('Buffer', 'Distributed') ORDER BY database, name";

/// `Distributed` tables with rows for other servers, also with those that are on their way.
pub(super) const WAITING: &str = "SELECT DISTINCT database, table AS name FROM system.distribution_queue WHERE data_files > 0 ORDER BY database, name";

/// The flush of asynchronous inserts succeeds also when the rows could not be written.
pub(super) const LOST: &str = "SELECT sum(value) AS n FROM system.events WHERE event = 'FailedAsyncInsertQuery'";

const PATIENCE: Duration = Duration::from_secs(1200);

#[derive(Deserialize)]
struct Holder {
    database: String,
    name: String,
    is_buffer: bool,
    has_rows: bool,
    has_target: bool,
}

#[derive(Deserialize)]
struct Waiting {
    database: String,
    name: String,
}

/// Make the servers write out all these rows. Returns what could not be written, one sentence each.
///
/// Rows that a `Distributed` table passes on may wait again on the next server, for example in its queue
/// of asynchronous inserts, where the settings of the first insert send them. So everything is flushed
/// once more for every table that can pass rows on: none gets the same row twice. Looking whether
/// something is left would not do, because clients go on writing.
pub(super) async fn flush(cx: &OpCx) -> Result<Vec<String>> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let mut servers = join_all(running(&topology).into_iter().map(|node| Server::look(cx, node))).await;
    let holders = servers.iter().flat_map(|server| &server.holders);
    let hops = holders.map(|h| (&h.database, &h.name)).collect::<BTreeSet<_>>().len();
    for _ in 0..=hops {
        join_all(servers.iter_mut().map(|server| server.pass(cx))).await;
    }
    let notes: Vec<_> = join_all(servers.iter().map(|server| server.notes(cx))).await.into_iter().flatten().collect();
    for message in &notes {
        cx.events.emit(Event::Warning { message: message.clone() });
    }
    Ok(notes)
}

struct Server<'a> {
    node: &'a Node,
    holders: Vec<Holder>,
    lost_before: u64,
    /// What could not be flushed, and why.
    failed: BTreeMap<String, String>,
    /// Why it was not asked any more.
    silent: Option<String>,
}

impl<'a> Server<'a> {
    async fn look(cx: &OpCx, node: &'a Node) -> Self {
        let looked = async { Ok::<_, Error>((holders(cx, node).await?, lost(cx, node).await?)) };
        let (holders, lost_before, silent) = match looked.await {
            Ok((holders, lost)) => (holders, lost, None),
            Err(error) => (vec![], 0, Some(brief(error))),
        };
        Self { node, holders, lost_before, failed: BTreeMap::new(), silent }
    }

    async fn pass(&mut self, cx: &OpCx) {
        // The list of waiting inserts leaves out those that are being written just now. This waits for them.
        self.run(cx, "asynchronous inserts".into(), "SYSTEM FLUSH ASYNC INSERT QUEUE".into()).await;
        if self.silent.is_some() {
            return;
        }
        // Again each time, because there may be hundreds of them, and most are empty.
        match holders(cx, self.node).await {
            Err(error) => self.silent = Some(brief(error)),
            Ok(holders) => self.holders = holders,
        }
        let buffers = self.holders.iter().filter(|h| h.is_buffer && h.has_target && h.has_rows);
        for buffer in buffers.map(|h| table(&h.database, &h.name)).collect::<Vec<_>>() {
            self.run(cx, format!("the rows of {buffer}"), format!("OPTIMIZE TABLE {buffer}")).await;
        }
        if self.silent.is_some() {
            return;
        }
        // Last, because the others may have written into these.
        let waiting = cx.sql.query(self.node, &Query::new(WAITING)).await.and_then(|rows| rows.decode::<Waiting>());
        match waiting {
            Err(error) => self.silent = Some(brief(error)),
            Ok(waiting) => {
                for sender in waiting.iter().map(|w| table(&w.database, &w.name)) {
                    self.run(cx, format!("the rows of {sender}"), format!("SYSTEM FLUSH DISTRIBUTED {sender}")).await;
                }
            }
        }
    }

    /// What failed is not tried again: another shard may be down, and every try waits for it.
    async fn run(&mut self, cx: &OpCx, what: String, statement: String) {
        if self.silent.is_some() || self.failed.contains_key(&what) {
            return;
        }
        let query = without_limit(Query::new(statement).with_timeout(PATIENCE));
        match cx.sql.execute(self.node, &query).await {
            Ok(()) => {}
            Err(Error::Sql { code: Some(_), message, .. }) => _ = self.failed.insert(what, brief(message)),
            Err(error) => self.silent = Some(brief(error)),
        }
    }

    async fn notes(&self, cx: &OpCx) -> Vec<String> {
        let name = &self.node.name;
        let lost_after = lost(cx, self.node).await;
        let silent = self.silent.clone().or(lost_after.as_ref().err().map(brief));
        if let Some(why) = silent {
            return vec![format!(
                "{name} did not answer before the backup, so rows that it had accepted and not written yet may not be in \
                 it: {}",
                why
            )];
        }
        let mut notes = Vec::new();
        if let Some(why) = self.failed.values().next() {
            let what: Vec<_> = self.failed.keys().cloned().collect();
            notes.push(format!("{name} could not pass on {}: {}", few(&what), why));
        }
        let lone = self.holders.iter().filter(|h| h.is_buffer && !h.has_target && h.has_rows);
        let lone: Vec<_> = lone.map(|h| format!("{}.{}", h.database, h.name)).collect();
        if !lone.is_empty() {
            notes.push(format!(
                "rows in Buffer tables on {name} that have no table behind them are not in the backup: {}",
                few(&lone)
            ));
        }
        let lost = lost_after.unwrap_or_default().saturating_sub(self.lost_before);
        if lost > 0 {
            notes.push(format!(
                "{lost} asynchronous insert(s) on {name} had been confirmed and could not be written, so their rows are \
                 lost; system.asynchronous_insert_log may say why"
            ));
        }
        notes
    }
}

async fn holders(cx: &OpCx, node: &Node) -> Result<Vec<Holder>> {
    cx.sql.query(node, &Query::new(PASS_ON)).await?.decode()
}

async fn lost(cx: &OpCx, node: &Node) -> Result<u64> {
    #[derive(Deserialize)]
    struct Lost {
        n: u64,
    }
    Ok(cx.sql.query(node, &Query::new(LOST)).await?.decode::<Lost>()?.iter().map(|lost| lost.n).sum())
}
