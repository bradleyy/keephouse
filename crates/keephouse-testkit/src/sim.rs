//! [`SimCluster`]: one shared state behind the provider traits.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::ThreadId;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::check::CheckCx;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::error::{Error, Refusal, Result};
use keephouse_core::event::Silent;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::lease::{Holder, KeeperLease, NoLease};
use keephouse_core::plan::{OpCx, StopFlag};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, DiskKind, Node, NodeId, NodeState, Role, Topology, tags};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::crash::CrashPoint;
use crate::fault::{Fault, Faults, On};
use crate::journal::{Call, Journal, Kind, Outcome};
use crate::respond::{Ask, Responders, expand, normalise};
use crate::state::{Disk, File, Machine, SERVER_UNIT, State, read_tags};
use crate::{builtin, shell};

/// A simulated cluster. Clones share the cluster and count as the same caller.
#[derive(Clone)]
pub struct SimCluster {
    world: Arc<World>,
    caller: Arc<Caller>,
}

struct World {
    state: Mutex<State>,
    /// The thread that has `state` locked.
    user: Mutex<Option<ThreadId>>,
    responders: Mutex<Responders>,
    faults: Mutex<Faults>,
    journal: Mutex<Vec<Call>>,
    /// Calls ever made, to give each one an id.
    calls: AtomicUsize,
}

/// One run of `kh`. When it crashes, none of its calls is ever answered again.
#[derive(Default)]
struct Caller {
    calls: AtomicUsize,
    crash: Option<CrashPoint>,
    dead: AtomicBool,
    died: Notify,
}

impl Caller {
    /// Die here if this is the point, or if already dead.
    async fn pass(&self, point: CrashPoint) {
        if self.crash == Some(point) {
            self.dead.store(true, Ordering::SeqCst);
            self.died.notify_one();
        }
        if self.dead.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }
}

/// What the cluster says to a call at one moment.
pub(crate) enum Effect<T> {
    /// The answer. `done` tells whether the cluster did what was asked: a script that exits with an
    /// error is an answer too.
    Answer { result: Result<T>, done: bool },
    /// No responder knew the statement or script.
    Unanswered(Error),
    /// Nothing to say yet. Look at the cluster again after this long.
    Wait(Duration),
}

impl<T> From<Result<T>> for Effect<T> {
    fn from(result: Result<T>) -> Self {
        Self::Answer { done: result.is_ok(), result }
    }
}

/// How often to look again at something that no clock can tell the end of.
pub(crate) const POLL: Duration = Duration::from_secs(1);

/// More calls than any sound operation makes in one run. A run that polls for something that never
/// comes would otherwise go on for ever, because waiting costs nothing on a paused clock.
const MOST_CALLS: usize = 10_000;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A failed assertion inside `with` poisons the lock. The test is already failing by then.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl SimCluster {
    pub(crate) fn new(state: State) -> Self {
        Self {
            world: Arc::new(World {
                state: Mutex::new(state),
                user: Mutex::default(),
                responders: Mutex::default(),
                faults: Mutex::default(),
                journal: Mutex::default(),
                calls: AtomicUsize::default(),
            }),
            caller: Arc::default(),
        }
    }

    /// Look at the state, or change it behind the back of the code under test.
    ///
    /// # Panics
    /// When it is called inside itself or inside a responder, which has the state in `ask.state`. The
    /// same goes for `node`, `op_cx` and `check_cx`.
    pub fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        struct Using<'a>(&'a Mutex<Option<ThreadId>>);
        impl Drop for Using<'_> {
            fn drop(&mut self) {
                *lock(self.0) = None;
            }
        }
        let me = std::thread::current().id();
        assert!(
            *lock(&self.world.user) != Some(me),
            "the cluster is in use by this very thread: inside `with` or a responder, use the state that it was given"
        );
        let mut state = lock(&self.world.state);
        *lock(&self.world.user) = Some(me);
        let _using = Using(&self.world.user);
        state.refresh(Instant::now());
        let result = f(&mut state);
        state.run_sessions(Instant::now());
        result
    }

    /// The node as the provider reports it.
    ///
    /// # Panics
    /// When there is no such node.
    #[must_use]
    pub fn node(&self, id_or_name: &str) -> Node {
        self.with(|state| state.machine(id_or_name).node())
    }

    /// Answer a statement. `pattern` must match the whole statement as it was sent, ignoring comments
    /// and extra spaces; `...` stands for any text. The newest matching responder wins, also over
    /// the built-in ones. The responder must not use the cluster itself, only `ask.state`.
    pub fn on_sql(&self, pattern: &str, reply: impl Fn(&mut Ask, &Query) -> Result<Rows> + Send + Sync + 'static) {
        lock(&self.world.responders).add_sql(pattern, Arc::new(reply));
    }

    /// Answer a script. `pattern` must match its whole label or its whole body, as in
    /// [`SimCluster::on_sql`].
    pub fn on_script(
        &self,
        pattern: &str,
        reply: impl Fn(&mut Ask, &Script) -> Result<Output> + Send + Sync + 'static,
    ) {
        lock(&self.world.responders).add_script(pattern, Arc::new(reply));
    }

    /// Give a system table, such as `system.mutations`, for the built-in SELECT to read. A query of
    /// `keephouse_server::system` that reads the same table is then an error: answer it with
    /// [`SimCluster::on_sql`].
    pub fn on_table(&self, name: &str, rows: impl Fn(&State, &Machine) -> Rows + Send + Sync + 'static) {
        lock(&self.world.responders).add_table(name, Arc::new(rows));
    }

    /// Make matching calls go wrong.
    pub fn inject(&self, on: On, fault: Fault) {
        lock(&self.world.faults).add(on, fault);
    }

    /// # Panics
    /// When an injected fault never hit a call, so the test did not test it.
    #[track_caller]
    pub fn assert_faults_used(&self) {
        let unused = lock(&self.world.faults).unused();
        assert!(unused.is_empty(), "faults that never hit a call: {}\n{}", unused.join("; "), self.journal());
    }

    #[must_use]
    pub fn journal(&self) -> Journal {
        Journal(lock(&self.world.journal).clone())
    }

    pub fn clear_journal(&self) {
        lock(&self.world.journal).clear();
    }

    /// What an operation needs, all backed by this cluster. It takes no lock.
    #[must_use]
    pub fn op_cx(&self) -> OpCx {
        let cluster = self.with(|state| state.cluster.clone());
        OpCx {
            clickhouse_cluster: cluster.to_string(),
            cluster,
            cloud: Arc::new(self.clone()),
            exec: Arc::new(self.clone()),
            sql: Arc::new(self.clone()),
            keeper: Arc::new(self.clone()),
            lease: Arc::new(NoLease),
            events: Arc::new(Silent),
            stop: StopFlag::default(),
        }
    }

    /// The same, holding the lock as `operation`. When the last run died with the lock, this waits
    /// one lease period and takes it over. The caller releases it at the end:
    /// `cx.lease.release().await`.
    ///
    /// # Errors
    /// When another run holds the lock, or Keeper does not answer.
    pub async fn locked_cx(&self, operation: &str) -> Result<OpCx> {
        let cx = self.op_cx();
        let topology = self.with(|state| state.topology(&cx.cluster, Instant::now()))?;
        let nodes: Vec<_> = topology.with_role(Role::Keeper).cloned().collect();
        let run = uuid::Uuid::new_v4().to_string();
        let (operation, place) = (operation.to_owned(), format!("test {}", &run[..8]));
        let holder = Holder { run, operation, place, step: "start".into(), beat: 0, finished: false };
        let lease = KeeperLease::acquire(cx.keeper.clone(), nodes, &cx.clickhouse_cluster, holder, &cx.stop).await?;
        Ok(OpCx { lease: Arc::new(lease), ..cx })
    }

    /// What a health check needs. The topology is read without a journal entry.
    ///
    /// # Panics
    /// When the tags of a machine do not say what it is.
    #[must_use]
    pub fn check_cx(&self) -> CheckCx {
        let OpCx { cluster, clickhouse_cluster, sql, exec, keeper, .. } = self.op_cx();
        let topology = self.with(|state| state.topology(&cluster, Instant::now())).unwrap_or_else(|e| panic!("{e}"));
        CheckCx { topology, clickhouse_cluster, sql, exec, keeper }
    }

    /// The same cluster, used by a new run of `kh`.
    pub(crate) fn new_caller(&self, crash: Option<CrashPoint>) -> Self {
        Self { world: self.world.clone(), caller: Arc::new(Caller { crash, ..Caller::default() }) }
    }

    pub(crate) async fn died(&self) {
        self.caller.died.notified().await;
    }

    /// Send one call. `effect` is asked again for as long as it says [`Effect::Wait`].
    pub(crate) async fn call<T>(
        &self,
        call: Call,
        timeout: Option<Duration>,
        exits: Option<fn(i32, String) -> T>,
        mut effect: impl FnMut(&mut State, Instant) -> Effect<T>,
    ) -> Result<T> {
        let number = self.caller.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let next = || format!("{} on {}", call.kind.as_str(), call.node);
        assert!(number <= MOST_CALLS, "one run made {MOST_CALLS} calls and did not end; the next is {}", next());
        self.caller.pass(CrashPoint::Before(number)).await;

        self.note_what_went_on();
        let fault = lock(&self.world.faults).hit(&call);
        let id = self.world.calls.fetch_add(1, Ordering::SeqCst);
        lock(&self.world.journal).push(Call { id, ..call.clone() });
        let limit = timeout.unwrap_or(Duration::MAX);
        let started = Instant::now();
        let failed = |message: &str| failure(&call, message);
        let mut look = || match &fault {
            Some(Fault::Fails(message)) => Err(failed(message)).into(),
            Some(Fault::NotSent(message)) => match call.kind {
                Kind::Run | Kind::PutFile | Kind::Query | Kind::Execute => Err(not_sent(&call.node, message)).into(),
                _ => Err(failed("`Fault::NotSent` is for scripts, files and SQL only")).into(),
            },
            Some(Fault::Exits(status, stderr)) => match exits {
                Some(output) => Effect::Answer { result: Ok(output(*status, stderr.clone())), done: false },
                None => Err(failed("`Fault::Exits` is for scripts only")).into(),
            },
            Some(Fault::Hangs) => Effect::Wait(Duration::MAX),
            Some(Fault::ReplyLost) | None => self.with(|state| effect(state, Instant::now())),
        };
        let result = loop {
            let seen = look();
            self.note(id, |entry, calls| {
                entry.under_way = matches!(seen, Effect::Wait(_)) && fault != Some(Fault::Hangs);
                if let Effect::Answer { done: true, .. } = seen {
                    entry.done_at.get_or_insert(calls);
                }
            });
            // Dies here, or stops here when another call of the same caller has died in the meantime.
            self.caller.pass(CrashPoint::After(number)).await;
            match seen {
                Effect::Answer { .. } if fault == Some(Fault::ReplyLost) => {
                    break Err(failed("the connection was lost before the reply"));
                }
                Effect::Answer { result, .. } => break result,
                Effect::Unanswered(error) => {
                    self.note(id, |entry, _| entry.outcome = Outcome::Unanswered(error.to_string()));
                    return Err(error);
                }
                Effect::Wait(time) => {
                    let left = limit.saturating_sub(started.elapsed());
                    if time > left {
                        tokio::time::sleep(left).await;
                        let what = format!("{} on {}: {}", call.kind.as_str(), call.node, call.text);
                        break Err(Error::Timeout { what, after: limit });
                    }
                    if time == Duration::MAX {
                        std::future::pending::<()>().await;
                    }
                    tokio::time::sleep(time).await;
                }
            }
        };
        self.note(id, |entry, _| {
            entry.outcome = result.as_ref().map_or_else(|e| Outcome::Failed(e.to_string()), |_| Outcome::Ok);
        });
        result
    }

    /// The provider finishes what it began, also when nobody waits for it any more. The next run then
    /// finds it done and does not ask again.
    fn note_what_went_on(&self) {
        self.with(|state| {
            let mut journal = lock(&self.world.journal);
            let calls = journal.len();
            for entry in journal.iter_mut().filter(|call| call.under_way && call.done_at.is_none()) {
                entry.done_at = finished(state, entry, Instant::now()).then_some(calls);
            }
        });
    }

    /// Change the journal entry of a call, unless a test has cleared the journal since. The closure
    /// also gets the number of calls made so far.
    fn note(&self, id: usize, change: impl FnOnce(&mut Call, usize)) {
        let mut journal = lock(&self.world.journal);
        let calls = journal.len();
        if let Some(entry) = journal.iter_mut().rev().find(|call| call.id == id) {
            change(entry, calls);
        }
    }

    pub(crate) fn describe(
        &self,
        kind: Kind,
        node: Option<&NodeId>,
        text: impl Into<String>,
        full: Option<String>,
    ) -> Call {
        let text = text.into();
        let name =
            node.map(|id| self.with(|state| state.find(id.as_str()).map_or(id.to_string(), |m| m.name().into())));
        Call {
            kind,
            node: name.unwrap_or_else(|| "-".into()),
            node_id: node.cloned(),
            full: full.unwrap_or_else(|| text.clone()),
            text,
            outcome: Outcome::NoReply,
            done_at: None,
            under_way: false,
            id: 0,
        }
    }

    async fn sql(&self, kind: Kind, node: &Node, query: &Query) -> Result<Rows> {
        let sent = normalise(&query.sql);
        let full = expand(node, query).ok().and_then(Result::ok).unwrap_or_else(|| sent.clone());
        let reads = returns_rows(&sent);
        let call = self.describe(kind, Some(&node.id), shown(&sent, query), Some(full));
        // ClickHouse repeats the statement and its values in many messages.
        let without_secret = |error| match error {
            Error::Sql { node, code, .. } if query.secret => {
                Error::Sql { node, code, message: "(no message, because the statement is secret)".into() }
            }
            error => error,
        };
        let (mut session, mut began, mut answered) = (None, None, None);
        self.call(call, Some(query.timeout), None, |state, now| {
            let error = |code, message: String| Error::Sql { node: node.name.clone(), code, message };
            let Some(server) = state.find(node.id.as_str()).filter(|m| m.runs(SERVER_UNIT)) else {
                return match session {
                    None => Err(not_sent(&node.name, &format!("cannot connect to {}:8123", node.host))),
                    Some(_) => Err(error(None, "the connection was lost before the answer came".into())),
                }
                .into();
            };
            let started = server.server_started_at;
            if *session.get_or_insert(started) != started {
                return Err(error(None, "ClickHouse restarted before it had answered".into())).into();
            }
            if let Some(answer) = answered.take() {
                return answer;
            }
            let sql = match expand(node, query) {
                Ok(sql) => sql,
                Err(error) => return Err(without_secret(error)).into(),
            };
            if kind == Kind::Query && !reads {
                return Err(error(Some(164), "Cannot execute query in readonly mode (READONLY)".into())).into();
            }
            let mut ask = Ask::new(state, node.id.clone(), now);
            ask.began = *began.get_or_insert(now);
            let responder = lock(&self.world.responders).sql_for(query);
            let answer = match (responder, sql) {
                (Some(reply), _) => reply(&mut ask, query).map(Ok),
                (None, Err(why)) => Ok(Err(why)),
                (None, Ok(sql)) => builtin::answer(&mut ask, &sql, query, &|name, state, machine| {
                    let table = lock(&self.world.responders).table(name);
                    table.map(|rows| rows(state, machine))
                }),
            };
            let (takes, again) = (ask.takes, ask.again);
            let answer = match answer {
                Ok(Ok(rows)) => Ok(rows).into(),
                Ok(Err(why)) => {
                    let text = shown(&query.sql, query);
                    Effect::Unanswered(unanswered("statement", &node.name, "on_sql", &why, &text))
                }
                Err(error) => Err(without_secret(error)).into(),
            };
            if again { Effect::Wait(takes) } else { after(takes, answer, &mut answered) }
        })
        .await
    }
}

/// Give `answer` when `takes` has passed and the node is still there: until then it waits in `answered`.
fn after<T>(takes: Duration, answer: Effect<T>, answered: &mut Option<Effect<T>>) -> Effect<T> {
    if takes.is_zero() {
        return answer;
    }
    *answered = Some(answer);
    Effect::Wait(takes)
}

/// `SELEC` stands for any syntax error, which a server finds before it looks at the rights.
fn returns_rows(sql: &str) -> bool {
    const READS: [&str; 9] = ["SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "EXISTS", "CHECK", "SELEC"];
    let first = sql.trim_start_matches('(').split_whitespace().next().unwrap_or_default().to_uppercase();
    READS.contains(&&*first)
}

/// What may be printed of a statement: of a secret one only what stands before its first value.
fn shown(sql: &str, query: &Query) -> String {
    match sql.split(['\'', '$']).next() {
        Some(head) if query.secret => format!("{head}... (secret)"),
        _ => sql.to_owned(),
    }
}

/// `text` is the statement, or the label of the script. A script itself may hold a secret.
fn unanswered(what: &str, node: &str, method: &str, why: &str, text: &str) -> Error {
    Error::Other(
        format!(
            "the simulator has no responder for this {what} on {node}; add one with `SimCluster::{method}`. \
             (Built in, it does not support {why}.)\n{text}"
        )
        .into(),
    )
}

fn failure(call: &Call, message: &str) -> Error {
    let (node, message) = (call.node.clone(), message.to_owned());
    match call.kind {
        Kind::Query | Kind::Execute => Error::Sql { node, code: None, message },
        kind if kind == Kind::Run || kind == Kind::PutFile || kind.as_str().starts_with("keeper_") => {
            Error::Exec { node, status: "no status".into(), stderr: message }
        }
        kind => Error::Cloud { operation: format!("{} {node}", kind.as_str()), message, retryable: true },
    }
}

fn not_sent(node: &str, message: &str) -> Error {
    Error::NotSent { node: node.to_owned(), message: message.to_owned() }
}

fn live<'a>(state: &'a mut State, id: &NodeId) -> Result<&'a mut Machine> {
    state
        .machines
        .iter_mut()
        .find(|m| m.id == *id && m.is_live())
        .ok_or_else(|| Error::NotFound(format!("machine {id}")))
}

/// Whether the machine can run commands.
pub(crate) fn reach(state: &State, node: &Node) -> Result<()> {
    let up = |m: &&Machine| m.state == NodeState::Running && m.reachable;
    let machine = state.machines.iter().find(|m| m.id == node.id).filter(up);
    machine.map(drop).ok_or_else(|| not_sent(&node.name, "the machine cannot be reached"))
}

#[async_trait]
impl Cloud for SimCluster {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        let call = self.describe(Kind::Topology, None, cluster.as_str(), None);
        self.call(call, None, None, |state, now| state.topology(cluster, now).into()).await
    }

    async fn mirror_blockers(&self, id: &NodeId) -> Result<Vec<Refusal>> {
        let call = self.describe(Kind::MirrorBlockers, Some(id), "", None);
        self.call(call, None, None, |state, _| live(state, id).map(|m| m.mirror_blockers.clone()).into()).await
    }

    async fn launch(&self, request: &LaunchRequest) -> Result<Node> {
        let call = self.describe(Kind::Launch, None, &request.name, None);
        self.call(call, None, None, |state, now| launch(state, request, now).into()).await
    }

    async fn wait_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node> {
        let call = self.describe(Kind::WaitReady, Some(id), "", None);
        self.call(call, Some(timeout), None, |state, now| match live(state, id) {
            Ok(m) if m.state == NodeState::Running && m.reachable => Ok(m.node()).into(),
            Ok(m) if m.state == NodeState::Pending => Effect::Wait(m.wait_until_booted(now)),
            Ok(_) => Effect::Wait(POLL),
            Err(error) => Err(error).into(),
        })
        .await
    }

    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        let list: Vec<_> = tags.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let call = self.describe(Kind::SetTags, Some(id), list.join(", "), None);
        self.call(call, None, None, |state, now| {
            state.keep_history(now);
            live(state, id).map(|m| m.tags.extend(tags.clone())).into()
        })
        .await
    }

    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        let call = self.describe(Kind::Traffic, Some(id), "", None);
        self.call(call, None, None, |state, _| {
            let balanced = state.has_load_balancer;
            live(state, id).map(|m| if balanced { m.traffic() } else { Traffic::NoLoadBalancer }).into()
        })
        .await
    }

    async fn detach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.switch_traffic(Kind::DetachTraffic, id, timeout, false).await
    }

    async fn attach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        self.switch_traffic(Kind::AttachTraffic, id, timeout, true).await
    }

    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        let call = self.describe(Kind::PointName, Some(id), host, None);
        self.call(call, None, None, |state, _| {
            if let Err(error) = live(state, id) {
                return Err(error).into();
            }
            if !state.manages_names {
                return Ok(NameUpdate::NotManaged).into();
            }
            state.names.insert(host.to_owned(), id.clone());
            Ok(NameUpdate::Updated).into()
        })
        .await
    }

    async fn stop(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        let call = self.describe(Kind::Stop, Some(id), "", None);
        self.call(call, Some(timeout), None, |state, now| stop(state, id, now)).await
    }

    async fn detach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        let call = self.describe(Kind::DetachDisk, Some(id), disk, None);
        self.call(call, Some(timeout), None, |state, now| detach_disk(state, id, disk, now)).await
    }

    async fn attach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        let call = self.describe(Kind::AttachDisk, Some(id), disk, None);
        self.call(call, Some(timeout), None, |state, now| attach_disk(state, id, disk, now)).await
    }

    async fn terminate(&self, permit: RemovalPermit) -> Result<()> {
        let call = self.describe(Kind::Terminate, Some(permit.node()), "", None);
        let mut permit = Some(permit);
        self.call(call, None, None, |state, now| {
            // It never waits, so it is asked only once.
            let Some(permit) = permit.take() else { return Ok(()).into() };
            let refused = |refusal: Refusal| Err(refusal.into()).into();
            let tag = match live(state, permit.node()) {
                Ok(machine) => machine.tags.get(tags::CLUSTER).cloned(),
                Err(error) => return Err(error).into(),
            };
            if tag.as_deref() != Some(permit.cluster().as_str()) {
                let reason = format!("{} is tagged for cluster {tag:?}, not `{}`", permit.node(), permit.cluster());
                return refused(Refusal::new("wrong-cluster", reason));
            }
            let id = match permit.redeem() {
                Ok(id) => id,
                Err(stale) => return refused(stale),
            };
            state.keep_history(now);
            state.terminate_machine(id.as_str());
            Ok(()).into()
        })
        .await
    }
}

/// Whether the provider has done what this call asked for, if it goes on without the caller.
fn finished(state: &State, call: &Call, now: Instant) -> bool {
    let machine = || state.machines.iter().find(|m| Some(&m.id) == call.node_id.as_ref());
    let attached = |here: bool| {
        let disk = state.disk(&call.text).filter(|(disk, _)| !disk.is_moving(now));
        disk.is_some_and(|(_, user)| user.is_some_and(|m| Some(&m.id) == call.node_id.as_ref()) == here)
    };
    match call.kind {
        Kind::AttachTraffic => machine().is_some_and(|m| m.traffic().serves()),
        Kind::DetachTraffic => machine().is_some_and(|m| m.traffic().left()),
        Kind::Stop => machine().is_some_and(|m| m.state == NodeState::Stopped),
        Kind::AttachDisk => attached(true),
        Kind::DetachDisk => attached(false),
        _ => false,
    }
}

fn cloud_error(operation: String, message: String) -> Error {
    Error::Cloud { operation, message, retryable: false }
}

/// `Ok` when nothing is left to wait for.
fn done_in(left: Duration) -> Effect<()> {
    if left.is_zero() { Ok(()).into() } else { Effect::Wait(left) }
}

fn stop(state: &mut State, id: &NodeId, now: Instant) -> Effect<()> {
    let machine = match live(state, id) {
        Ok(machine) => machine,
        Err(error) => return Err(error).into(),
    };
    if machine.disks_unknown || machine.disks.iter().any(|d| d.kind != DiskKind::Network) {
        let reason = format!("stopping {id} would erase a data disk, or it is unknown what disks it has");
        let refusal = Refusal::new("local-disk", reason).with_fix("Replace the node instead of stopping it");
        return Err(refusal.into()).into();
    }
    if !matches!(machine.state, NodeState::Stopping | NodeState::Stopped) {
        state.keep_history(now);
        let stopped_at = now + state.timing.stop;
        let machine = state.machine_mut(id.as_str());
        (machine.state, machine.stopped_at) = (NodeState::Stopping, stopped_at);
        state.refresh(now);
    }
    done_in(state.machine(id.as_str()).stopped_at.saturating_duration_since(now))
}

fn detach_disk(state: &mut State, id: &NodeId, disk: &str, now: Instant) -> Effect<()> {
    let operation = format!("detach {disk} from {id}");
    let Some((found, user)) = state.disk(disk) else {
        return Err(Error::NotFound(format!("disk {disk}"))).into();
    };
    if user.is_none_or(|m| m.id != *id) || found.is_moving(now) {
        return done_in(found.settled_at.saturating_duration_since(now));
    }
    if found.kind == DiskKind::Local {
        return Err(cloud_error(operation, "a local disk is part of its machine".into())).into();
    }
    if let Some(state) = user.map(|m| m.state).filter(|s| *s != NodeState::Stopped) {
        return Err(cloud_error(operation, format!("the machine is {state:?}, not stopped"))).into();
    }
    state.keep_history(now);
    let takes = state.timing.disk;
    let loose = state.machine_mut(id.as_str()).detach(disk);
    state.loose_disks.extend(loose.map(|disk| Disk { settled_at: now + takes, ..disk }));
    done_in(takes)
}

fn attach_disk(state: &mut State, id: &NodeId, disk: &str, now: Instant) -> Effect<()> {
    let operation = format!("attach {disk} to {id}");
    let zone = match live(state, id) {
        Ok(machine) => machine.zone.clone(),
        Err(error) => return Err(error).into(),
    };
    let Some((found, user)) = state.disk(disk) else {
        return Err(Error::NotFound(format!("disk {disk}"))).into();
    };
    if let Some(user) = user.filter(|m| m.id != *id) {
        return Err(cloud_error(operation, format!("it is attached to {}", user.id))).into();
    }
    if found.kind == DiskKind::Local {
        return Err(cloud_error(operation, "a local disk is part of its machine".into())).into();
    }
    if found.zone != zone {
        return Err(cloud_error(operation, format!("the disk is in {} and the machine in {zone}", found.zone))).into();
    }
    // Still on its way here, or away from its last machine.
    if found.is_moving(now) {
        return Effect::Wait(found.settled_at - now);
    }
    let found_dies = found.dies_with_node;
    let (takes, start) = (state.timing.disk, state.timing.start);
    if let Some(at) = state.loose_disks.iter().position(|d| d.id == disk) {
        state.keep_history(now);
        let disk = Disk { settled_at: now + takes, dies_with_node: false, ..state.loose_disks.remove(at) };
        state.machine_mut(id.as_str()).attach(disk, now + takes, start);
        return done_in(takes);
    }
    // A new attachment on EC2 outlives the machine, but one that came with a launch may not.
    if found_dies {
        state.keep_history(now);
        state.machine_mut(id.as_str()).disks.iter_mut().filter(|d| d.id == disk).for_each(|d| d.dies_with_node = false);
    }
    Ok(()).into()
}

impl SimCluster {
    async fn switch_traffic(&self, kind: Kind, id: &NodeId, timeout: Duration, on: bool) -> Result<()> {
        let call = self.describe(kind, Some(id), "", None);
        let mut began = false;
        self.call(call, Some(timeout), None, |state, now| {
            let (done_at, balanced) = (now + state.timing.traffic, state.has_load_balancer);
            match live(state, id) {
                Ok(_) if !balanced => return Ok(()).into(),
                Ok(machine) if !began => machine.switch_traffic(on, done_at),
                Ok(_) => {}
                Err(error) => return Err(error).into(),
            }
            began = true;
            state.refresh(now);
            let machine = state.machine(id.as_str());
            let traffic = machine.traffic();
            match machine.traffic_switch {
                _ if if on { traffic.serves() } else { traffic.left() } => Ok(()).into(),
                Some((_, done_at)) if done_at > now => Effect::Wait(done_at - now),
                // The health check does not pass, or somebody switched it back.
                _ => Effect::Wait(POLL),
            }
        })
        .await
    }
}

fn launch(state: &mut State, request: &LaunchRequest, now: Instant) -> Result<Node> {
    let same_token =
        |m: &&Machine| m.request.as_ref().is_some_and(|earlier| earlier.idempotency_token == request.idempotency_token);
    // EC2 does both: it answers with the first machine even when that is terminated by now, and
    // refuses a token that comes back with other parameters.
    if let Some(machine) = state.machines.iter().find(same_token) {
        if machine.request.as_ref() == Some(request) {
            return Ok(machine.node());
        }
        return Err(Error::Cloud {
            operation: format!("launch {}", request.name),
            message: "IdempotentParameterMismatch: this token was used for a different request".into(),
            retryable: false,
        });
    }
    let like = live(state, &request.like)?;
    let (image, version, zone) = (like.image.clone(), like.clickhouse.version.clone(), like.zone.clone());
    let remote_servers = like.clickhouse.remote_servers.clone();
    let disk = like.disks.first().map(|d| (d.kind, d.dies_with_node)).filter(|_| request.new_data_disk);
    let tags = tags_of_copy(like, request);
    read_tags(&request.name, &tags)?;
    state.keep_history(now);
    let disk = disk.map(|(kind, dies_with_node)| state.new_disk(kind, dies_with_node, &zone));
    let machine = state.boot(tags, &version, request.image.as_ref().unwrap_or(&image), &zone, disk, now);
    machine.clickhouse.remote_servers = remote_servers;
    machine.request = Some(request.clone());
    Ok(machine.node())
}

/// The tags of the other machine, then those of the request. The marks of an operation are about one machine, and a
/// node must not claim the shard or the Keeper id that go with a role it does not have.
fn tags_of_copy(like: &Machine, request: &LaunchRequest) -> BTreeMap<String, String> {
    let mut copy = like.tags.clone();
    copy.retain(|key, _| !key.starts_with(tags::OP_PREFIX));
    copy.extend(request.tags.clone());
    copy.insert(tags::NAME.into(), request.name.clone());
    let roles = copy.get(tags::ROLES).cloned().unwrap_or_default();
    for (role, keys) in [("server", &[tags::SHARD, tags::REPLICA][..]), ("keeper", &[tags::KEEPER_ID])] {
        if !roles.split('+').any(|r| r == role) {
            copy.retain(|key, _| !keys.contains(&key.as_str()) || request.tags.contains_key(key));
        }
    }
    copy
}

#[async_trait]
impl NodeExec for SimCluster {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let call = self.describe(Kind::Run, Some(&node.id), &script.label, Some(script.body.clone()));
        let exits = |status, stderr| Output { status, stdout: String::new(), stderr, truncated: false };
        let (mut answered, lost) = (None, call.clone());
        self.call(call, Some(script.timeout), Some(exits), |state, now| {
            let reached = reach(state, node);
            if let Some(answer) = answered.take() {
                // It began, so nobody knows how far it came.
                return if reached.is_ok() { answer } else { Err(failure(&lost, "the machine went away")).into() };
            }
            if let Err(error) = reached {
                return Err(error).into();
            }
            let mut ask = Ask::new(state, node.id.clone(), now);
            let responder = lock(&self.world.responders).script_for(script);
            let answer = match responder {
                Some(reply) => reply(&mut ask, script).map(Ok),
                None => Ok(shell::run(&mut ask, &script.body)),
            };
            let answer = match answer {
                Ok(Ok(output)) => Effect::Answer { done: output.success(), result: Ok(output) },
                Ok(Err(why)) => Effect::Unanswered(unanswered("script", &node.name, "on_script", &why, &script.label)),
                Err(error) => Err(error).into(),
            };
            after(ask.takes, answer, &mut answered)
        })
        .await
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let call = self.describe(Kind::PutFile, Some(&node.id), path, None);
        self.call(call, None, None, |state, _| {
            let file = File { contents: contents.to_vec(), mode, owner: owner.to_owned() };
            reach(state, node)
                .map(|()| drop(state.machine_mut(node.id.as_str()).files.insert(path.into(), file)))
                .into()
        })
        .await
    }
}

#[async_trait]
impl Sql for SimCluster {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.sql(Kind::Query, node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.sql(Kind::Execute, node, query).await.map(drop)
    }
}
