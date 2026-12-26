//! Emptying a server before it stops, so that a stop loses nothing and cuts nobody off.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::{join_all, try_join_all};
use keephouse_core::event::Event;
use keephouse_core::exec::Script;
use keephouse_core::guard::{RemovalPolicy, permit_data_loss_of};
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::{Query, ident, literal};
use keephouse_core::text::{brief, few};
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Topology};
use keephouse_server::system;
use serde::Deserialize;
use tokio::time::{Instant, sleep};

use super::{
    Leaving, MINUTE, SECOND, Target, blocked_by, despite_keeper_loss, done_when, halt, leaving, patiently, refusals_of,
    until,
};
use crate::begin::OperationId;
use crate::observe::{Listeners, PATIENCE, listeners, observe_removal, or_late, shard_peers};
use crate::scale::is_half_made;

/// A change to any configuration file makes ClickHouse open the ports again that `SYSTEM STOP LISTEN`
/// closed. That works without a connection, so it is the way back in.
const REOPEN: &str = "touch /etc/clickhouse-server/config.xml\nrm -f /run/keephouse/kept-open\n";
pub(crate) const REOPEN_LABEL: &str = "open the ports for clients again";

/// Says which operation had to keep a port open, and which one: see [`CloseListeners`].
const KEPT_OPEN: &str = "/run/keephouse/kept-open";

/// How keephouse itself reaches the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    Native,
    Http,
}

/// Interfaces are numbered: 1 is the native protocol and 2 is HTTP.
pub(crate) const OWN_INTERFACE: &str =
    "SELECT toUInt8(interface) AS interface FROM system.processes WHERE query_id = queryID()";
pub(crate) const HOLD_CONNECTION: &str = "SELECT sleep(0.5)";

async fn own_way(cx: &OpCx, node: &Node) -> Result<Way> {
    #[derive(Deserialize)]
    struct Own {
        interface: u8,
    }
    let own = cx.sql.query(node, &Query::new(OWN_INTERFACE)).await?.decode::<Own>()?;
    Ok(if own.first().is_some_and(|own| own.interface == 1) { Way::Native } else { Way::Http })
}

/// Whether new connections still get through. One that is open already survives the closing of its
/// port, and HTTP connections are used again. Many queries at the same time need new ones.
///
/// One failure proves nothing, and the answer decides whether a port stays open or the drain ends. So
/// it asks three times.
async fn gets_in(cx: &OpCx, node: &Node, way: Way) -> Result<()> {
    let queries = match way {
        // Every query is a connection of its own.
        Way::Native => 1,
        Way::Http => 16,
    };
    let query = Query::new(HOLD_CONNECTION).with_timeout(10 * SECOND);
    let ask = || try_join_all((0..queries).map(|_| cx.sql.query(node, &query)));
    for _ in 0..2 {
        if ask().await.is_ok() {
            return Ok(());
        }
        sleep(2 * SECOND).await;
    }
    ask().await.map(|_| ())
}

/// Closes the ports for clients. The port for replication stays open, because peers fetch the last
/// parts through it.
///
/// When keephouse has no other way in than one of these ports, that one has to stay open too. The
/// operator is told, and [`WaitQuiet`] then ignores what other servers of the cluster read.
pub struct CloseListeners {
    id: String,
    target: Target,
    operation: OperationId,
}

impl CloseListeners {
    #[must_use]
    pub fn new(target: Target, operation: &OperationId) -> Self {
        Self { id: format!("close-listeners:{}", target.name()), target, operation: operation.clone() }
    }

    async fn is_closed(&self, cx: &OpCx, node: &Node) -> Result<bool> {
        let ports = listeners(cx.exec.as_ref(), node).await?;
        if ports.other_open().next().is_some() {
            return Ok(false);
        }
        let (native, http) = (ports.any_open(&ports.native), ports.any_open(&ports.http));
        if !native && !http {
            // Closed for everybody. It must not include us.
            return Ok(own_way(cx, node).await.is_ok());
        }
        let kept = kept_open(cx, node, &self.operation).await?;
        Ok(matches!((kept, native, http), (Some(Way::Native), true, false) | (Some(Way::Http), false, true)))
    }
}

/// The way that this operation had to keep open on the node.
async fn kept_open(cx: &OpCx, node: &Node, operation: &OperationId) -> Result<Option<Way>> {
    let script = Script::new("look at the port kept open", format!("cat {KEPT_OPEN}\nexit 0\n"));
    let output = cx.exec.run(node, &script).await?;
    let (way, by) = output.stdout.trim().split_once(' ').unwrap_or_default();
    Ok(match way {
        "native" if by == operation.as_str() => Some(Way::Native),
        "http" if by == operation.as_str() => Some(Way::Http),
        _ => None,
    })
}

/// The server looks for changed configuration files every two seconds.
const RELOAD: Duration = Duration::from_secs(3);

/// Open the ports for clients again and wait for that.
pub(crate) async fn reopen(cx: &OpCx, step: &str, node: &Node) -> Result<()> {
    let what = format!("the ports of {} to open", node.name);
    let opened = until(cx, step, &what, (MINUTE, SECOND), || async {
        cx.exec.run(node, &Script::new(REOPEN_LABEL, REOPEN)).await?;
        // Not once more at every look: a late reload would open what was closed in the meantime.
        let mut closed = Vec::new();
        for _ in 0..10 {
            sleep(SECOND).await;
            let ports = listeners(cx.exec.as_ref(), node).await?;
            closed = ports.closed().map(|port| format!("nothing listens on port {port}")).collect();
            if closed.is_empty() {
                break;
            }
        }
        Ok(closed)
    })
    .await;
    let Err(error @ Error::Timeout { .. }) = opened else { return opened };
    let reason = format!("the ports of {} for clients stay closed: {error}", node.name);
    let fix = "ClickHouse opens them when it can load its configuration files, and when it starts. Its log says what is \
               wrong with the files. Correct them, and if that does not help, restart ClickHouse there. Then run the \
               command again";
    Err(halt(step, Refusal::new("ports-closed", reason).with_fix(fix)))
}

/// Closes every port that clients can use but `keep`. `QUERIES DEFAULT` would leave those under
/// `<protocols>` open. Of these, the ones that only the machine itself can reach stay: one of them may
/// be ours.
fn stop_listen(ports: &Listeners, keep: Option<Way>) -> Query {
    let kept: &[&str] = match keep {
        None => &[],
        Some(Way::Native) => &["TCP", "TCP SECURE"],
        Some(Way::Http) => &["HTTP", "HTTPS"],
    };
    let local = ports.local.iter().map(|name| format!("CUSTOM {}", literal(name)));
    let except: Vec<_> = kept.iter().map(ToString::to_string).chain(local).collect();
    let except = if except.is_empty() { String::new() } else { format!(" EXCEPT {}", except.join(", ")) };
    Query::new(format!("SYSTEM STOP LISTEN QUERIES ALL{except}"))
}

/// Close the ports for clients, and see them stay closed. `keep` is ours.
async fn close(cx: &OpCx, step: &str, node: &Node, keep: Option<Way>) -> Result<()> {
    let statement = stop_listen(&listeners(cx.exec.as_ref(), node).await?, keep);
    let open = || async {
        let ports = listeners(cx.exec.as_ref(), node).await?;
        let native = (keep != Some(Way::Native) && ports.any_open(&ports.native)).then_some("the native port".into());
        let http = (keep != Some(Way::Http) && ports.any_open(&ports.http)).then_some("the HTTP port".into());
        let still = native.into_iter().chain(http).chain(ports.other_open());
        Ok(still.map(|port: String| format!("{port} is still open")).collect::<Vec<_>>())
    };
    until(cx, step, &format!("the ports of {} to close", node.name), (MINUTE, SECOND), || async {
        if !open().await?.is_empty() {
            // Whatever comes back, the open ports tell what happened.
            cx.sql.execute(node, &statement).await?;
        }
        let still = open().await?;
        if !still.is_empty() {
            return Ok(still);
        }
        // A reload that was on its way opens them again.
        sleep(RELOAD).await;
        open().await
    })
    .await
}

#[async_trait]
impl Step for CloseListeners {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Close the ports for clients on {}", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Disruptive
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        match leaving(cx, &self.target, &self.operation).await? {
            Ok(leaving) if leaving.is_down() => Ok(StepState::Done),
            Ok(Leaving { node, .. }) => Ok(done_when(self.is_closed(cx, &node).await?)),
            Err(state) => Ok(state),
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let ports = listeners(cx.exec.as_ref(), &node).await?;
        if !ports.any_open(&ports.native) && !ports.any_open(&ports.http) {
            // A run that died right here may have locked itself out.
            reopen(cx, &self.id, &node).await?;
        }
        let way = own_way(cx, &node).await?;
        close(cx, &self.id, &node, None).await?;
        if gets_in(cx, &node, way).await.is_ok() {
            return Ok(());
        }

        reopen(cx, &self.id, &node).await?;
        close(cx, &self.id, &node, Some(way)).await?;
        if let Err(error) = gets_in(cx, &node, way).await {
            reopen(cx, &self.id, &node).await?;
            let reason = format!(
                "keephouse cannot reach ClickHouse on {} while its ports are closed: {}",
                node.name,
                brief(error)
            );
            let fix = "Give keephouse a way in that stays open, like the port on 127.0.0.1 that its installer sets up";
            return Err(Refusal::new("locked-out", reason).with_fix(fix).into());
        }
        let name = match way {
            Way::Native => "native",
            Way::Http => "http",
        };
        let message = format!(
            "the {name} port of {} stays open while it is drained, because keephouse has no other way in; clients that \
             connect to it directly can still send queries",
            node.name
        );
        cx.events.emit(Event::Warning { message });
        let note = format!("{name} {}", self.operation);
        cx.exec.put_file(&node, KEPT_OPEN, note.as_bytes(), 0o644, "root:root").await
    }
}

/// Waits until no query runs. Views that refresh themselves count: they show up as inserts. When it
/// takes too long it undoes the drain, names the queries and stops the operation. It never cancels a
/// query.
pub struct WaitQuiet {
    id: String,
    target: Target,
    operation: OperationId,
    patience: Duration,
}

impl WaitQuiet {
    #[must_use]
    pub fn new(target: Target, operation: &OperationId, patience: Duration) -> Self {
        Self { id: format!("wait-quiet:{}", target.name()), target, operation: operation.clone(), patience }
    }

    /// What runs now, longest first.
    async fn busy(&self, cx: &OpCx, node: &Node) -> Result<Vec<String>> {
        let kept = kept_open(cx, node, &self.operation).await?;
        let mut running = system::processes(cx.sql.as_ref(), node).await?;
        if kept == Some(Way::Native) {
            // Other servers go on sending their share of distributed queries. When the server stops they
            // read from another replica. An insert has no such way out: it fails, and part of it stays.
            running.retain(|p| p.query_id == p.initial_query_id || p.kind != "Select");
        }
        let name =
            |p: &system::Process| format!("{} by {} for {:.0}s ({})", p.kind, p.user, p.elapsed_secs, p.query_id);
        Ok(running.iter().map(name).collect())
    }

    /// Several looks in a row: one alone can fall between two queries of a busy client.
    async fn is_quiet(&self, cx: &OpCx, node: &Node) -> Result<Vec<String>> {
        for look in 0..3 {
            if look > 0 {
                sleep(SECOND).await;
            }
            let busy = self.busy(cx, node).await?;
            if !busy.is_empty() {
                return Ok(busy);
            }
        }
        Ok(vec![])
    }

    async fn give_up(&self, cx: &OpCx, node: &Node, busy: &[String]) -> Result<()> {
        // Nobody has seen that a new server has its data, so it never gets clients here.
        let is_new = is_half_made(node);
        let undone = async {
            reopen(cx, &self.id, node).await?;
            if is_new { Ok(()) } else { cx.cloud.attach_traffic(&node.id, 10 * MINUTE).await }
        };
        let undone = match undone.await {
            Ok(()) if is_new => "Its ports are open again, and it stays out of client traffic".to_owned(),
            Ok(()) => "It got its clients back".to_owned(),
            Err(error) => format!("It is still out of traffic, because the way back failed: {}", brief(error)),
        };
        let reason = format!(
            "after {} minutes {} queries still run on {}: {}. {undone}",
            self.patience.as_secs() / 60,
            busy.len(),
            node.name,
            few(busy)
        );
        let refusal = Refusal::new("still-busy", reason);
        Err(halt(&self.id, refusal.with_fix("Wait for these queries or cancel them, then run the command again")))
    }
}

#[async_trait]
impl Step for WaitQuiet {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Wait until no query runs on {}", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        self.patience + 15 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        match leaving(cx, &self.target, &self.operation).await? {
            Ok(leaving) if leaving.is_down() => Ok(StepState::Done),
            Ok(Leaving { node, .. }) => Ok(done_when(self.is_quiet(cx, &node).await?.is_empty())),
            Err(state) => Ok(state),
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let deadline = Instant::now() + self.patience;
        let mut busy = vec!["nobody knows which".to_owned()];
        while Instant::now() < deadline {
            // A server that does not say what runs is not quiet.
            if let Ok(now) = self.is_quiet(cx, &node).await {
                if now.is_empty() {
                    return Ok(());
                }
                if now != busy {
                    let message = format!("{} queries run: {}", now.len(), now.first().map_or("", String::as_str));
                    cx.events.emit(Event::StepProgress { step: self.id.clone(), message });
                }
                busy = now;
            }
            sleep(2 * SECOND).await;
        }
        self.give_up(cx, &node, &busy).await
    }
}

/// What a server has accepted and not passed on yet. The list of asynchronous inserts leaves out those that are
/// being written just now, and the counter has them. The target of a `Buffer` table is known only as text.
pub(crate) const PENDING: &str = "SELECT 'async' AS kind, '' AS database, '' AS table, \
         toUInt64(greatest((SELECT toInt64(sum(length(entries.bytes))) FROM system.asynchronous_inserts), \
             (SELECT toInt64(sum(value)) FROM system.metrics WHERE metric = 'PendingAsyncInsert'))) AS n WHERE n > 0 \
     UNION ALL SELECT if(arrayExists(target -> startsWith(engine_full, target), ( \
             SELECT groupArray(concat('Buffer(', quoted[1], ', ', quoted[2], ', ')) FROM ( \
                 SELECT arrayMap(x -> substring(toString([x]), 2, length(toString([x])) - 2), [database, name]) \
                     AS quoted FROM system.tables \
             ) \
         )), 'buffer', 'dead-end') AS kind, database, name AS table, 1 AS n \
     FROM system.tables WHERE engine = 'Buffer' AND total_bytes > 0 \
     UNION ALL SELECT 'distributed' AS kind, database, table, sum(data_files) AS n \
     FROM system.distribution_queue WHERE data_files > 0 GROUP BY database, table";

/// Tables that take no rows. ClickHouse drops asynchronous inserts for them and says `OK`.
pub(crate) const READ_ONLY: &str =
    "SELECT concat(database, '.', table) AS name FROM system.replicas WHERE is_readonly ORDER BY name";

/// Rows of one table that wait on a server.
#[derive(Debug, Deserialize)]
struct Pending {
    kind: String,
    database: String,
    table: String,
    n: u64,
}

impl fmt::Display for Pending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind.as_str() {
            "async" => write!(f, "{} asynchronous inserts", self.n),
            "buffer" => write!(f, "{}.{} (rows in a buffer)", self.database, self.table),
            _ => write!(f, "{}.{} ({} files for other shards)", self.database, self.table, self.n),
        }
    }
}

/// The rows that wait on a server.
pub(crate) struct Waiting {
    /// What a flush moves on.
    moves: Vec<Pending>,
    /// Why a flush would lose rows, one reason each.
    dead_ends: Vec<String>,
}

impl Waiting {
    /// Rows on this node that no flush can save. `goes` is whether the node is destroyed afterwards. Only the
    /// commands that do that have the flag.
    pub fn refusal(&self, node: &str, goes: bool) -> Option<Refusal> {
        let reason = format!("rows that wait on {node} would get lost: {}", self.dead_ends.join(", "));
        let mut fix = "Repair these tables first. A Buffer table whose rows nobody needs can be dropped".to_owned();
        if goes {
            fix += ". If you give up what is only on this node, pass --accept-unreplicated-loss";
        }
        (!self.dead_ends.is_empty()).then(|| Refusal::new("rows-cannot-be-flushed", reason).with_fix(fix))
    }
}

/// Damaged files of a `Distributed` table are not among them. ClickHouse never sends them, and they stay on
/// the disk: [`observe_removal`] counts them as data that is on this node only.
pub(crate) async fn waiting(cx: &OpCx, node: &Node) -> Result<Waiting> {
    #[derive(Deserialize)]
    struct ReadOnly {
        name: String,
    }
    // Some callers look at more than this, and all of it together must not be old before they are done.
    let ask = |sql| Query::new(sql).with_timeout(PATIENCE);
    let pending = cx.sql.query(node, &ask(PENDING)).await?.decode::<Pending>()?;
    let (dead, moves): (Vec<_>, Vec<_>) = pending.into_iter().partition(|p| p.kind == "dead-end");
    let mut dead_ends: Vec<_> =
        dead.iter().map(|p| format!("{}.{} has no table behind it", p.database, p.table)).collect();
    // The rows may reach any table of this server, also through a view.
    if moves.iter().any(|p| p.kind != "distributed") {
        let tables = cx.sql.query(node, &ask(READ_ONLY)).await?.decode::<ReadOnly>()?;
        dead_ends.extend(tables.into_iter().map(|table| format!("{} is read-only", table.name)));
    }
    Ok(Waiting { moves, dead_ends })
}

/// Counts the asynchronous inserts that were confirmed and then could not be written.
pub(crate) const LOST_INSERTS: &str =
    "SELECT sum(value) AS n FROM system.events WHERE event = 'FailedAsyncInsertQuery'";
/// Which tables did not take them. Only the name of the error: its text may quote the rows.
pub(crate) const FLUSH_ERRORS: &str = "SELECT DISTINCT concat(database, '.', table, ' (', \
     extract(exception, '\\\\(([A-Z_]+)\\\\)'), ')') AS why FROM system.asynchronous_insert_log \
     WHERE status = 'FlushError' AND flush_time >= now() - {secs:UInt64} ORDER BY why LIMIT 10";

pub(crate) async fn lost_inserts(cx: &OpCx, node: &Node) -> Result<u64> {
    #[derive(Deserialize)]
    struct Lost {
        n: u64,
    }
    Ok(cx.sql.query(node, &Query::new(LOST_INSERTS)).await?.decode::<Lost>()?.iter().map(|lost| lost.n).sum())
}

/// The tables behind the lost inserts since `began`. `None` when the server keeps no log of them.
async fn flush_errors(cx: &OpCx, node: &Node, began: Instant) -> Option<Vec<String>> {
    #[derive(Deserialize)]
    struct Failed {
        why: String,
    }
    cx.sql.execute(node, &Query::new("SYSTEM FLUSH LOGS asynchronous_insert_log")).await.ok()?;
    let errors = Query::new(FLUSH_ERRORS).param("secs", (began.elapsed().as_secs() + 2).to_string());
    let errors = cx.sql.query(node, &errors).await.ok()?.decode::<Failed>().ok()?;
    Some(errors.into_iter().map(|failed| failed.why).collect())
}

/// Makes a server pass on what it holds for others: asynchronous inserts, rows in `Buffer` tables and
/// rows for other shards.
///
/// It refuses before it loses rows that have nowhere to go: a `Buffer` table without a table behind it, and
/// rows that wait while a table is read-only. ClickHouse says `OK` also when a table did not take the inserts
/// that waited for it. Those were lost before this step, which can only tell the operator.
pub struct Flush {
    id: String,
    target: Target,
    operation: OperationId,
    /// The node is destroyed afterwards.
    goes: bool,
    accepts_loss: bool,
}

impl Flush {
    #[must_use]
    pub fn new(target: Target, operation: &OperationId) -> Self {
        let id = format!("flush:{}", target.name());
        Self { id, target, operation: operation.clone(), goes: false, accepts_loss: false }
    }

    /// Before the node is destroyed. When the operator gives up what is only on it, rows that have nowhere to go
    /// are left where they are.
    #[must_use]
    pub fn before_removal(target: Target, operation: &OperationId, policy: &RemovalPolicy) -> Self {
        Self { goes: true, accepts_loss: policy.accept_unreplicated_loss, ..Self::new(target, operation) }
    }

    async fn look(&self, cx: &OpCx, node: &Node) -> Result<std::result::Result<Vec<Pending>, Refusal>> {
        let waiting = waiting(cx, node).await?;
        let refusal = waiting.refusal(&node.name, self.goes).filter(|_| !self.accepts_loss);
        Ok(refusal.map_or(Ok(waiting.moves), Err))
    }
}

#[async_trait]
impl Step for Flush {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Flush buffered inserts on {}", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        35 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        match leaving(cx, &self.target, &self.operation).await? {
            // Nothing can be flushed any more. What may be lost is for `HandOver` to judge.
            Ok(leaving) if leaving.is_down() => Ok(StepState::Done),
            Ok(Leaving { node, .. }) => Ok(match self.look(cx, &node).await? {
                Ok(moves) => done_when(moves.is_empty()),
                Err(refusal) => StepState::Blocked(vec![refusal]),
            }),
            Err(state) => Ok(state),
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let (began, lost_before) = (Instant::now(), lost_inserts(cx, &node).await?);
        until(cx, &self.id, &format!("{} to flush", node.name), (30 * MINUTE, 2 * SECOND), || async {
            let look = async || self.look(cx, &node).await?.map_err(|refusal| halt(&self.id, refusal));
            let mut moves = look().await?;
            // A buffer may empty itself into a table that sends rows on, so those come last.
            moves.sort_by_key(|p| ["async", "buffer", "distributed"].iter().position(|kind| *kind == p.kind));
            for Pending { kind, database, table, .. } in &moves {
                let table = format!("{}.{}", ident(database), ident(table));
                let flush = match kind.as_str() {
                    "async" => "SYSTEM FLUSH ASYNC INSERT QUEUE".to_owned(),
                    "buffer" => format!("OPTIMIZE TABLE {table}"),
                    _ => format!("SYSTEM FLUSH DISTRIBUTED {table}"),
                };
                cx.sql.execute(&node, &Query::new(flush).with_timeout(20 * MINUTE)).await?;
            }
            // What was flushed may wait again, in the next table on its way. Then this goes round once more.
            Ok(look().await?.iter().map(ToString::to_string).collect())
        })
        .await?;
        let lost = lost_inserts(cx, &node).await?.saturating_sub(lost_before);
        if lost > 0 {
            let tables = match flush_errors(cx, &node, began).await {
                Some(tables) if !tables.is_empty() => format!("These tables did not take them: {}", tables.join(", ")),
                _ => "The server keeps no log that says which tables did not take them".into(),
            };
            let message = format!(
                "{lost} asynchronous inserts on {} were confirmed earlier and could not be written. Their rows are \
                 lost. {tables}",
                node.name
            );
            cx.events.emit(Event::Warning { message });
        }
        Ok(())
    }
}

/// Which operation has handed the parts over.
pub(crate) const HANDED_OVER: &str = "/run/keephouse/clickhouse-server.handed-over-by";
pub(crate) const NOTE_LABEL: &str = "look which operation was here";

/// Lets the peers fetch the last parts from a node that goes down.
///
/// A node that is destroyed must hold nothing in the end that no other replica has. One that comes back with
/// its data needs less, and on a busy cluster can have no more, because other servers send rows until it
/// stops: a peer has fetched everything that was there when the step began.
pub struct HandOver {
    id: String,
    target: Target,
    operation: OperationId,
    policy: RemovalPolicy,
    comes_back: bool,
}

impl HandOver {
    /// For a node that comes back with its data. Tables that do not replicate are just away meanwhile, and
    /// without another replica there is nothing to do.
    #[must_use]
    pub fn before_restart(target: Target, operation: &OperationId) -> Self {
        let policy = RemovalPolicy { accept_unreplicated_loss: true, ..RemovalPolicy::default() };
        Self { comes_back: true, ..Self::before_removal(target, operation, policy) }
    }

    /// For a node that is destroyed. The policy says what the operator has agreed to lose.
    #[must_use]
    pub fn before_removal(target: Target, operation: &OperationId, policy: RemovalPolicy) -> Self {
        let id = format!("hand-over:{}", target.name());
        Self { id, target, operation: operation.clone(), policy, comes_back: false }
    }

    /// ClickHouse went down by itself, so nobody can ask it what only this node has.
    fn down(&self, node: &Node) -> Refusal {
        let name = &node.name;
        let mut fix = format!("Start clickhouse-server on {name}, then run the command again");
        if !self.comes_back {
            fix += ". If it does not start and you give up what may be on it, pass --accept-unknown-parts";
        }
        let reason = format!("ClickHouse on {name} does not run, so what it still holds is unknown");
        Refusal::new("server-down", reason).with_fix(fix)
    }

    async fn check(&self, cx: &OpCx, topology: &Topology, node: &Node) -> Result<StepState> {
        if self.comes_back && shard_peers(topology, node).is_empty() {
            return Ok(StepState::Done);
        }
        let seen = refusals_of(observe_removal(cx, topology, node, &self.operation, None).await)?;
        let allowed = seen.and_then(|mut seen| {
            // `StopService` flushes what still comes in, and notes what is left.
            seen.rows_waiting.clear();
            permit_data_loss_of(&seen, &self.policy)
                .map_err(|refusals| or_late(refusals, &seen, topology, &self.policy))
        });
        Ok(match allowed {
            Ok(()) => StepState::Done,
            // This is what the step can change.
            Err(refusals) if refusals.iter().all(|r| r.rule == "parts-only-here") => {
                done_when(self.comes_back && self.has_note(cx, node).await?)
            }
            Err(refusals) => StepState::Blocked(refusals),
        })
    }

    async fn has_note(&self, cx: &OpCx, node: &Node) -> Result<bool> {
        let look = Script::new(NOTE_LABEL, format!("cat {HANDED_OVER} 2>/dev/null\nexit 0\n"));
        Ok(cx.exec.run(node, &look).await?.stdout.trim() == self.operation.as_str())
    }

    /// Until one peer has everything that is here now.
    async fn hand_over_once(&self, cx: &OpCx) -> Result<()> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let node = self.target.find(&topology)?.ok_or_else(|| self.target.missing())?;
        let own = system::replicas(cx.sql.as_ref(), node).await?;
        until(cx, &self.id, "one peer to have every part", (60 * MINUTE, 2 * SECOND), || async {
            let topology = cx.cloud.topology(&cx.cluster).await?;
            let peers = shard_peers(&topology, node).into_iter().filter(|p| p.state == NodeState::Running);
            let mut missing = Vec::new();
            for fetched in join_all(peers.map(|peer| fetch_all(cx, peer, &own))).await {
                match fetched {
                    Ok(()) => return Ok(vec![]),
                    Err(error) => missing.push(brief(error)),
                }
            }
            if missing.is_empty() {
                missing.push("no other replica of the shard runs".into());
            }
            Ok(missing)
        })
        .await?;
        // Whatever else there is, such as a peer without some of the tables, still counts.
        let look = || async {
            let topology = cx.cloud.topology(&cx.cluster).await?;
            let node = self.target.find(&topology)?.ok_or_else(|| self.target.missing())?;
            self.check(cx, &topology, node).await
        };
        match patiently(cx, &self.id, look, blocked_by).await? {
            StepState::Blocked(refusals) => Err(Error::Refused(refusals)),
            _ => cx.exec.put_file(node, HANDED_OVER, self.operation.as_str().as_bytes(), 0o644, "root:root").await,
        }
    }

    async fn look(&self, cx: &OpCx) -> Result<StepState> {
        match leaving(cx, &self.target, &self.operation).await? {
            Ok(leaving) if leaving.is_down() && self.policy.accept_unknown_parts => Ok(StepState::Done),
            Ok(leaving) if leaving.is_down() => Ok(StepState::Blocked(vec![self.down(&leaving.node)])),
            Ok(Leaving { node, .. }) => self.check(cx, &cx.cloud.topology(&cx.cluster).await?, &node).await,
            Err(state) => Ok(state),
        }
    }
}

#[async_trait]
impl Step for HandOver {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Hand the last parts of {} to its peers", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        65 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        patiently(cx, &self.id, || self.look(cx), blocked_by).await
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        if self.comes_back {
            return self.hand_over_once(cx).await;
        }
        until(cx, &self.id, "the peers to have every part", (60 * MINUTE, 2 * SECOND), || async {
            let topology = cx.cloud.topology(&cx.cluster).await?;
            let node = self.target.find(&topology)?.ok_or_else(|| self.target.missing())?;
            let peers = shard_peers(&topology, node).into_iter().filter(|p| p.state == NodeState::Running);
            let own = system::replicas(cx.sql.as_ref(), node).await?;
            let fetches: Vec<_> = peers.map(|peer| fetch(cx, peer, &own)).collect();
            // One peer with everything is enough, so a peer that fails here is no failure yet.
            let fetched = join_all(fetches).await;
            let failed: Vec<_> = fetched.into_iter().filter_map(Result::err).map(brief).collect();
            Ok(match self.check(cx, &topology, node).await? {
                StepState::Done => vec![],
                StepState::Blocked(refusals) => refusals.iter().map(ToString::to_string).collect(),
                StepState::Ready if failed.is_empty() => vec!["no peer has all parts yet".into()],
                StepState::Ready => failed,
            })
        })
        .await
    }
}

/// Let a peer fetch what the replicas in `from` have and it has not, table by table.
async fn fetch(cx: &OpCx, peer: &Node, from: &[system::Replica]) -> Result<()> {
    for table in system::replicas(cx.sql.as_ref(), peer).await? {
        let Some(from) = from.iter().find(|r| r.zookeeper_path == table.zookeeper_path) else { continue };
        if table.queue_size == 0 && table.log_entries_behind == Some(0) {
            continue;
        }
        sync(cx, peer, &table, &format!(" FROM {}", literal(&from.replica_name))).await?;
    }
    Ok(())
}

/// Let a peer fetch all that exists by now of these tables.
async fn fetch_all(cx: &OpCx, peer: &Node, tables: &[system::Replica]) -> Result<()> {
    let there = system::replicas(cx.sql.as_ref(), peer).await?;
    for table in tables {
        let same = there.iter().find(|replica| replica.zookeeper_path == table.zookeeper_path);
        let missing = || Error::NotFound(format!("a replica of {}.{} on {}", table.database, table.table, peer.name));
        sync(cx, peer, same.ok_or_else(missing)?, "").await?;
    }
    Ok(())
}

/// ClickHouse waits for the entries that are in the log when it is asked, and not for later ones.
async fn sync(cx: &OpCx, on: &Node, table: &system::Replica, from: &str) -> Result<()> {
    let name = format!("{}.{}", ident(&table.database), ident(&table.table));
    let sync = Query::new(format!("SYSTEM SYNC REPLICA {name} LIGHTWEIGHT{from}")).with_timeout(10 * MINUTE);
    despite_keeper_loss(|| cx.sql.execute(on, &sync)).await
}
