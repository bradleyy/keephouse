//! Starting an operation: only one at a time, and the same one again after a crash.

mod abandon;

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

pub use abandon::{abandon, begin_abandon, preview_abandon};
use async_trait::async_trait;
use jiff::Timestamp;
use keephouse_core::cloud::Cloud;
use keephouse_core::event::{Event, EventSink};
use keephouse_core::lease::{self, Holder, KeeperLease, Lease, lock_path};
use keephouse_core::plan::{OpCx, Plan};
use keephouse_core::sql::{Query, Sql};
use keephouse_core::text::brief;
use keephouse_core::{ClusterName, Error, Moment, Node, NodeState, Phase, Refusal, Result, Role, Topology};
use tokio::time::{Instant, sleep, timeout};
use uuid::Uuid;

use crate::observe::{self, Activity, Service, service_state};
use crate::steps::leaves_id;

/// How long the lock alone counts as the trace of an unfinished operation. What a machine carries has
/// no such limit. But a run that died before it marked one must not swallow tomorrow's backup.
const LOCK_TRACE: Duration = Duration::from_secs(24 * 3600);

/// How long a run tries to give the lock back. Keeper needs a few seconds to elect a new leader.
const RELEASE_PATIENCE: Duration = Duration::from_secs(60);

/// How long the provider may take to answer a question that only makes a message better.
const ANSWER: Duration = Duration::from_secs(20);

/// Names one operation from its first run to its last: what it does, to what, and a number of its
/// own. It is a legal tag value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OperationId {
    text: String,
    began: Timestamp,
}

impl OperationId {
    /// A new operation.
    ///
    /// Two runs with the same `kind` and `subject` are the same operation as long as the first is not
    /// finished. So `subject` must hold everything that the second run has to agree on. Use the name
    /// of a node, not the id of its machine: the machine may be gone when the command is run again.
    ///
    /// # Errors
    /// When a part cannot be written into a tag.
    pub fn new(kind: &str, subject: &str) -> Result<Self> {
        let legal = |c: char| c.is_ascii_alphanumeric() || " +-=._:/@".contains(c);
        let fits = !kind.is_empty() && !kind.contains(':') && !subject.is_empty() && subject.len() <= 180;
        if !fits || !kind.chars().chain(subject.chars()).all(legal) {
            return Err(Error::Config(format!(
                "`{kind}` of `{subject}` cannot be written into a tag; use up to 180 letters, digits, spaces and \
                 + - = . _ : / @"
            )));
        }
        let id = format!("{kind}:{subject}:{}", Uuid::now_v7().simple());
        Self::parse(&id).ok_or_else(|| Error::Config(format!("the clock of this computer is wrong, see `{id}`")))
    }

    /// Read an id from a tag or from the lock. `None` when keephouse did not write it.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let (_, nonce) = text.rsplit_once(':').filter(|(name, _)| name.contains(':'))?;
        let (secs, nanos) = Uuid::try_parse(nonce).ok()?.get_timestamp()?.to_unix();
        let began = Timestamp::new(secs.try_into().ok()?, nanos.try_into().ok()?).ok()?;
        Some(Self { text: text.to_owned(), began })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    #[must_use]
    pub fn kind(&self) -> &str {
        self.text.split(':').next().unwrap_or_default()
    }

    #[must_use]
    pub fn subject(&self) -> &str {
        let rest = self.text.split_once(':').map_or("", |(_, rest)| rest);
        rest.rsplit_once(':').map_or("", |(subject, _)| subject)
    }

    /// Whether this operation is working on the node.
    #[must_use]
    pub fn owns(&self, node: &Node) -> bool {
        node.operation.as_deref() == Some(self.as_str())
    }

    fn is_for(&self, kind: &str, subject: &str) -> bool {
        self.kind() == kind && self.subject() == subject
    }

    /// When its first run began, by the clock of the computer that this was on. The number in the id has it.
    #[must_use]
    pub fn began(&self) -> Timestamp {
        self.began
    }

    /// Since its first run began.
    #[must_use]
    pub fn age(&self) -> Duration {
        // A start in the future is a clock that was set back. That is young, not old.
        Timestamp::now().duration_since(self.began).try_into().unwrap_or_default()
    }
}

impl fmt::Display for OperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

/// The lock of schema migrations. They can reach ClickHouse but not Keeper, so they have a lock of
/// their own, and each side looks at the other's after taking its own.
#[async_trait]
pub trait MigrationLock: Send + Sync {
    /// Who holds it, in words for the operator. `None` when it is free.
    ///
    /// # Errors
    /// When that cannot be found out. The operation does not start then.
    async fn holder(&self, sql: &dyn Sql, servers: &[Node]) -> Result<Option<String>>;
}

/// An operation that holds the lock.
pub struct Begun {
    pub cx: OpCx,
    pub operation: OperationId,
    /// Read after the lock was taken.
    pub topology: Topology,
    /// An earlier run of this operation did not finish. Its machines carry the operation's id. Say so
    /// to the operator.
    pub resumed: bool,
}

impl Begun {
    /// Run the plan and give the lock back, however it ended.
    ///
    /// # Errors
    /// Those of [`Plan::execute`].
    pub async fn execute(&self, plan: &Plan) -> Result<()> {
        let ended = plan.execute(&self.cx).await;
        match &ended {
            Ok(()) => release(&self.cx).await,
            Err(_) => self.release().await,
        }
        ended
    }

    /// Give the lock back without running anything, as when there is no plan. Nothing is lost when it fails:
    /// the next run waits a minute and takes it over. It stays on purpose while the provider shows no trace of
    /// a launch.
    ///
    /// The operator hears of servers that this operation has taken out of client traffic and leaves there.
    pub async fn release(&self) {
        release(&self.cx).await;
        self.tell_of_stopped_keepers().await;
        // A run that is refused may be the second one, and the first has drained a server.
        match timeout(ANSWER, self.idle_servers()).await {
            Ok(Ok(idle)) if idle.is_empty() => {}
            Ok(Ok(idle)) => {
                let message = format!(
                    "{} because of {}, which is not finished. Run the same command again to go on with it, or \
                     give it up with `kh abandon` to get clients back there",
                    idle.join(", "),
                    self.operation
                );
                self.cx.events.emit(Event::Warning { message });
            }
            Ok(Err(_)) | Err(_) => {
                let message = format!(
                    "the provider does not say whether {} has left a server out of client traffic",
                    self.operation
                );
                self.cx.events.emit(Event::Warning { message });
            }
        }
    }

    /// Without its leader Keeper has no lock to give, so the same command cannot bring back a member that this
    /// operation has stopped.
    async fn tell_of_stopped_keepers(&self) {
        let Ok(Ok(topology)) = timeout(ANSWER, self.cx.cloud.topology(&self.cx.cluster)).await else { return };
        for node in topology.with_role(Role::Keeper) {
            if !self.operation.owns(node) || node.state != NodeState::Running {
                continue;
            }
            let state = timeout(ANSWER, service_state(self.cx.exec.as_ref(), node, Service::Keeper)).await;
            if matches!(state, Ok(Ok(state)) if state.was_stopped_by(self.operation.as_str())
                && state.activity == Activity::Stopped)
            {
                let message = format!(
                    "clickhouse-keeper on {} is stopped because of {}, which is not finished. Run the same command again. \
                     When Keeper has no leader, that cannot work: start it by hand first, with `systemctl start \
                     clickhouse-keeper`",
                    node.name, self.operation
                );
                self.cx.events.emit(Event::Warning { message });
            }
        }
    }

    /// Servers in service that this operation keeps from their clients, in words. A new machine never had any.
    async fn idle_servers(&self) -> Result<Vec<String>> {
        let topology = self.cx.cloud.topology(&self.cx.cluster).await?;
        let mut idle = Vec::new();
        for node in topology.with_role(Role::Server) {
            let is_ours = self.operation.owns(node) && node.phase != Phase::Joining;
            if is_ours && node.state == NodeState::Running && !self.cx.cloud.traffic(&node.id).await?.joined() {
                idle.push(format!("{} gets no clients", node.name));
            }
        }
        Ok(idle)
    }
}

async fn release(cx: &OpCx) {
    if let Err(error) = cx.lease.release().await {
        let error = brief(error);
        let message = format!("the lock could not be given back; the next command waits a minute for it ({error})");
        cx.events.emit(Event::Warning { message });
    }
}

/// The lock of an operation, which also keeps the operation's id where nothing else has it.
///
/// A lock that is left over makes the next run of the same command go on with this operation. That is
/// right after a crash, and wrong when all is done. So giving it back is tried for a while.
struct Lock {
    lease: KeeperLease,
    cloud: Arc<dyn Cloud>,
    events: Arc<dyn EventSink>,
    cluster: ClusterName,
    operation: OperationId,
    /// The last step may have left the id on a machine that the provider does not show yet.
    has_left_id: AtomicBool,
    /// The lock says that the operation is over, and everybody takes it for a free one.
    is_finished: AtomicBool,
    sql: Arc<dyn Sql>,
    /// `None` for an operation that may run beside a migration.
    migrations: Option<&'static dyn MigrationLock>,
    /// The last proof before a renewal that is not over. When the renewal came late, a migration may have taken this
    /// run for dead, so the old proof counts until somebody has looked.
    before_renewal: Mutex<Option<Moment>>,
}

impl Lock {
    fn before_renewal(&self) -> MutexGuard<'_, Option<Moment>> {
        self.before_renewal.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether others may have taken this run for dead since that proof.
    fn is_late(&self, proof: Option<Moment>) -> bool {
        proof.is_some_and(|at| at.elapsed() >= self.lease.ttl() * 5 / 6)
    }

    /// Fails when a migration is running. When one died without giving its lock back, it takes a minute to see that.
    /// This run would then be late itself, and have to look again at its next renewal, so it keeps its lock meanwhile.
    async fn give_way(&self, step: &str) -> Result<()> {
        let Some(migrations) = self.migrations else { return Ok(()) };
        loop {
            let look = async {
                let topology = self.cloud.topology(&self.cluster).await?;
                refuse_migration(self.sql.as_ref(), &topology, migrations).await
            };
            tokio::select! {
                free = look => free?,
                late = self.keep(step) => {
                    late?;
                    continue;
                }
            }
            if !self.is_late(self.lease.renewed_at()) {
                return Ok(());
            }
            // The answer may be from before the silence.
            self.lease.renew(step).await?;
        }
    }

    /// Renew the lock until it is lost, or until a renewal came so late that a migration may have begun before it.
    async fn keep(&self, step: &str) -> Result<()> {
        loop {
            sleep(self.lease.ttl() / 12).await;
            let before = self.lease.renewed_at();
            if before.is_some_and(|at| at.elapsed() < self.lease.ttl() / 4) {
                continue;
            }
            match self.lease.renew(step).await {
                Err(error) if matches!(error, Error::Locked(_)) || self.is_late(before) => return Err(error),
                Ok(()) if self.is_late(before) => return Ok(()),
                // Keeper may be electing a leader, and there is time to try again.
                Ok(()) | Err(_) => {}
            }
        }
    }

    /// Whether the lock is the only trace of a launch or a mark. Without it the next run would launch a
    /// second machine.
    async fn is_only_trace(&self) -> Result<bool> {
        if !self.has_left_id.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let topology = timeout(RELEASE_PATIENCE, self.cloud.topology(&self.cluster)).await;
        let slow = |_| Error::Timeout { what: "the provider to list the machines".into(), after: RELEASE_PATIENCE };
        Ok(!topology.map_err(slow)??.live().any(|node| self.operation.owns(node)))
    }
}

#[async_trait]
impl Lease for Lock {
    async fn renew(&self, step: &str) -> Result<()> {
        self.has_left_id.store(leaves_id(step), Ordering::Relaxed);
        self.is_finished.store(false, Ordering::Relaxed);
        let before = self.renewed_at();
        *self.before_renewal() = before;
        self.lease.renew(step).await?;
        // The computer may have slept, or Keeper was away. Another node operation would have the lock now. A migration
        // only looks at it once: it was told that nobody works on the nodes, and may be running.
        if self.is_late(before) {
            self.give_way(step).await?;
        }
        *self.before_renewal() = None;
        Ok(())
    }

    async fn finished(&self) -> Result<()> {
        self.lease.finished().await?;
        self.is_finished.store(true, Ordering::Relaxed);
        Ok(())
    }

    async fn release(&self) -> Result<()> {
        if self.is_finished.load(Ordering::Relaxed) {
            // Whether this works makes no difference to the next command.
            let _ = self.lease.release().await;
            return Ok(());
        }
        let same_command = "the same command goes on with this operation when it is run again";
        if self.is_only_trace().await? {
            let why = format!("the provider shows no machine with its id yet, so it is kept: {same_command}");
            return Err(Error::Other(why.into()));
        }
        let deadline = Instant::now() + RELEASE_PATIENCE;
        loop {
            let Err(error) = self.lease.release().await else { return Ok(()) };
            if Instant::now() >= deadline {
                return Err(Error::Other(format!("{}; {same_command}", brief(error)).into()));
            }
            let message = format!("trying for a minute to give the lock back: {}", brief(error));
            self.events.emit(Event::StepProgress { step: "release the lock".into(), message });
            sleep(Duration::from_secs(5)).await;
        }
    }

    fn ttl(&self) -> Duration {
        self.lease.ttl()
    }

    fn renewed_at(&self) -> Option<Moment> {
        self.before_renewal().or_else(|| self.lease.renewed_at())
    }
}

/// What a run of a command would go on with, found without the lock.
pub struct Preview {
    pub operation: OperationId,
    pub topology: Topology,
    /// As [`Begun::resumed`].
    pub resumed: bool,
}

/// Look what [`begin`] would find, to show a plan before anybody takes the lock. It changes nothing. Make the
/// plan again after [`begin`]: another run may be at work now.
///
/// # Errors
/// [`Error::Refused`] when another operation was started and is not finished.
pub async fn preview(cx: &OpCx, kind: &str, subject: &str) -> Result<Preview> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let earlier = Earlier::find(cx, &topology, kind, subject).await?;
    let resumed = earlier.operation.is_some();
    let operation = earlier.operation.map_or_else(|| OperationId::new(kind, subject), Ok)?;
    Ok(Preview { operation, topology, resumed })
}

/// The traces of an earlier run of the same command.
struct Earlier {
    /// Whoever holds the lock, whatever for.
    holder: Option<Holder>,
    operation: Option<OperationId>,
    /// Where that run was, when the lock names its operation.
    step: Option<String>,
    is_marked: bool,
}

impl Earlier {
    async fn find(cx: &OpCx, topology: &Topology, kind: &str, subject: &str) -> Result<Self> {
        let holder = read_lock(cx, &keepers(topology)).await;
        let is_trace = |id: &OperationId| id.is_for(kind, subject) && id.age() < LOCK_TRACE;
        let in_lock = holder.as_ref().and_then(|holder| OperationId::parse(&holder.operation)).filter(is_trace);
        let on_machines = unfinished(topology, kind, subject)?;
        let is_marked = on_machines.is_some();
        let operation = on_machines.or(in_lock.clone());
        let step = holder.as_ref().filter(|_| in_lock.is_some() && in_lock == operation).map(|h| h.step.clone());
        Ok(Self { holder, operation, step, is_marked })
    }
}

/// Take the lock and find out whether this operation was started before.
///
/// `cx` may hold any lease; the lock replaces it. `place` is the host and process this runs on, shown
/// to whoever finds the lock taken.
///
/// # Errors
/// [`Error::Locked`] when another operation or a migration is running, and [`Error::Refused`] when
/// another one was started and is not finished.
pub async fn begin(
    cx: OpCx,
    kind: &str,
    subject: &str,
    place: &str,
    migrations: &'static dyn MigrationLock,
) -> Result<Begun> {
    let before = cx.cloud.topology(&cx.cluster).await?;
    let earlier = Earlier::find(&cx, &before, kind, subject).await?;
    if let Some(holder) = &earlier.holder {
        wait_for(&cx, holder);
    }
    if let (Some(step), false) = (&earlier.step, earlier.is_marked) {
        let message = format!(
            "that run did not give the lock back, so this one goes on where it was: at `{step}`. If it had come to its \
             end, nothing is left to do now. To do it once more, run the command again after this"
        );
        cx.events.emit(Event::Warning { message });
    }
    let resumed = earlier.operation.is_some();
    let operation = earlier.operation.map_or_else(|| OperationId::new(kind, subject), Ok)?;
    // This run may die before it gets to that step, and the next one has to know it as well.
    let step = earlier.step.filter(|step| leaves_id(step));
    let step = step.unwrap_or_else(|| "begin".into());
    let (lock, cx) = lock(cx, &before, &operation, place, &step, Some(migrations)).await?;
    match look_around(&lock, &operation, &step).await {
        Ok(topology) => {
            if servers_miss_lock(&cx, &topology).await {
                let message = "the servers do not see the lock of this operation in Keeper, as when <zookeeper> in their \
                               configuration has a <root>. So a migration that starts now will not wait for it. Start none \
                               until this has ended";
                cx.events.emit(Event::Warning { message: message.into() });
            }
            Ok(Begun { cx, operation, topology, resumed })
        }
        Err(error) => {
            release(&cx).await;
            Err(error)
        }
    }
}

/// Whether a server says that our lock is not there. Migrations can look for it only through a server. One that gives no
/// answer says nothing: then no migration gets one either.
async fn servers_miss_lock(cx: &OpCx, topology: &Topology) -> bool {
    let path = lock_path(&cx.clickhouse_cluster);
    let Some((folder, name)) = path.rsplit_once('/') else { return false };
    let query = Query::new(LOCK_SEEN).param("folder", folder).param("name", name).with_timeout(ANSWER);
    for node in topology.with_role(Role::Server).filter(|node| node.state == NodeState::Running) {
        for tries in 1.. {
            match cx.sql.query(node, &query).await {
                // The member of Keeper that this server talks to may be a moment behind.
                Ok(rows) if rows.rows.is_empty() && tries < 5 => sleep(Duration::from_secs(1)).await,
                Ok(rows) => return rows.rows.is_empty(),
                Err(_) => break,
            }
        }
    }
    false
}

const LOCK_SEEN: &str = "SELECT name FROM system.zookeeper WHERE path = {folder:String} AND name = {name:String}";

fn wait_for(cx: &OpCx, holder: &Holder) {
    let message = format!("waiting a minute to see whether {} from {} is alive", holder.operation, holder.place);
    cx.events.emit(Event::Warning { message });
}

/// Take the lock for an operation. `step` is where an earlier run was that may have left the id on a machine
/// which nobody sees yet.
async fn lock(
    cx: OpCx,
    topology: &Topology,
    operation: &OperationId,
    place: &str,
    step: &str,
    migrations: Option<&'static dyn MigrationLock>,
) -> Result<(Arc<Lock>, OpCx)> {
    let keepers = keepers(topology);
    if keepers.is_empty() {
        return Err(Error::NotFound(format!("a running Keeper node of cluster `{}`, to hold the lock", cx.cluster)));
    }
    let has_left_id = AtomicBool::new(leaves_id(step));
    let holder = Holder {
        run: Uuid::new_v4().to_string(),
        operation: operation.to_string(),
        place: place.to_owned(),
        step: step.to_owned(),
        beat: 0,
        finished: false,
    };
    let lease = KeeperLease::acquire(cx.keeper.clone(), keepers, &cx.clickhouse_cluster, holder, &cx.stop).await?;
    let lease = Arc::new(Lock {
        lease,
        cloud: cx.cloud.clone(),
        events: cx.events.clone(),
        cluster: cx.cluster.clone(),
        operation: operation.clone(),
        has_left_id,
        is_finished: AtomicBool::new(false),
        sql: cx.sql.clone(),
        migrations,
        before_renewal: Mutex::new(None),
    });
    Ok((lease.clone(), OpCx { lease, ..cx }))
}

async fn refuse_migration(sql: &dyn Sql, topology: &Topology, migrations: &dyn MigrationLock) -> Result<()> {
    // Also those that are off: only one of them may have the record of a lock, and then the others must not say "nobody".
    let servers: Vec<_> = topology.with_role(Role::Server).cloned().collect();
    match migrations.holder(sql, &servers).await {
        Ok(None) => Ok(()),
        Ok(Some(holder)) => Err(Error::Locked(format!("a schema migration is running: {holder}"))),
        Err(error) => {
            let reason = format!("nobody can say whether a schema migration is running: {}", brief(error));
            Err(Refusal::new("migration-lock-unknown", reason)
                .with_fix("Make sure that ClickHouse answers and Keeper has a leader, then run the command again")
                .into())
        }
    }
}

/// What must hold once the lock is ours.
async fn look_around(lock: &Lock, operation: &OperationId, step: &str) -> Result<Topology> {
    lock.give_way(step).await?;
    let topology = lock.cloud.topology(&lock.cluster).await?;
    // Another run may have started and stopped again while this one waited for the lock.
    match unfinished(&topology, operation.kind(), operation.subject())? {
        Some(other) if other != *operation => Err(Error::Locked(format!("{other} was started in the meantime"))),
        _ => Ok(topology),
    }
}

/// Keeper nodes that can hold the lock, the most trustworthy first. A machine that joins or leaves may
/// not belong to the ensemble; then it does not answer, and the others are asked before it.
fn keepers(topology: &Topology) -> Vec<Node> {
    let mut nodes = observe::keepers(topology);
    nodes.sort_by_key(|node| match node.phase {
        Phase::Active => 0,
        Phase::Retiring => 1,
        Phase::Joining => 2,
    });
    nodes
}

/// Who has the lock. `None` also when nobody answers: taking it fails right after, with the reason.
async fn read_lock(cx: &OpCx, nodes: &[Node]) -> Option<Holder> {
    let path = lock_path(&cx.clickhouse_cluster);
    for node in nodes {
        if let Ok(found) = cx.keeper.get(node, &path).await {
            return match lease::Lock::read(&found?.data) {
                lease::Lock::Held(holder) => Some(holder),
                lease::Lock::Free | lease::Lock::Unreadable => None,
            };
        }
    }
    None
}

/// The id that an interrupted run of this very operation left on its machines.
fn unfinished(topology: &Topology, kind: &str, subject: &str) -> Result<Option<OperationId>> {
    let mut mine: Option<OperationId> = None;
    let mut others = Vec::new();
    for node in topology.live() {
        let id = match node.operation.as_deref() {
            None if node.phase == Phase::Active => continue,
            None => None,
            Some(tag) => OperationId::parse(tag),
        };
        match id {
            Some(id) if id.is_for(kind, subject) && mine.as_ref().is_none_or(|mine| *mine == id) => mine = Some(id),
            Some(id) => others.push(
                Refusal::new("operation-in-progress", format!("{} on {} is not finished", id, node.name)).with_fix(
                    format!(
                        "Finish it first: run the command for `{}` of `{}` again. If that cannot be done, \
                         give it up with `kh abandon`",
                        id.kind(),
                        id.subject()
                    ),
                ),
            ),
            None => others.push(
                Refusal::new(
                    "operation-in-progress",
                    format!(
                        "{} is marked as {} by something that is not a known operation",
                        node.name,
                        format!("{:?}", node.phase).to_lowercase()
                    ),
                )
                .with_fix("Find out who set its keephouse-op tags, and remove them if nobody is working on it"),
            ),
        }
    }
    if others.is_empty() { Ok(mine) } else { Err(Error::Refused(others)) }
}

#[cfg(test)]
mod tests {
    use keephouse_core::cloud::LaunchRequest;
    use keephouse_core::lease::FREE;
    use keephouse_core::plan::{Danger, Step, StepState};
    use keephouse_core::sql::Rows;
    use keephouse_core::tags;
    use keephouse_testkit::{Fault, Kind, On, SimCluster, crash_everywhere};

    use super::*;
    use crate::steps::{Launch, Mark, Target};
    use crate::testing::{cluster, rules, set};

    /// The fact `migration` on the first server is who holds the lock of the migrations.
    struct InSim(SimCluster);

    #[async_trait]
    impl MigrationLock for InSim {
        async fn holder(&self, _sql: &dyn Sql, servers: &[Node]) -> Result<Option<String>> {
            assert!(servers.len() >= 4);
            match crate::testing::get(&self.0, "s1r1", "migration").as_deref() {
                Some("unknown") => Err(Error::NotFound("the lock table".into())),
                holder => Ok(holder.map(Into::into)),
            }
        }
    }

    fn in_sim(sim: &SimCluster) -> &'static InSim {
        Box::leak(Box::new(InSim(sim.clone())))
    }

    pub(super) async fn start(sim: &SimCluster, kind: &str, subject: &str) -> Result<Begun> {
        begin(sim.op_cx(), kind, subject, "test", in_sim(sim)).await
    }

    fn lock(sim: &SimCluster) -> Option<Holder> {
        sim.with(|state| state.keeper.keys.get("/keephouse/sim/lock").and_then(|k| serde_json::from_str(&k.data).ok()))
    }

    #[test]
    fn an_id_survives_the_way_through_a_tag() {
        let id = OperationId::new("replace", "s1r1:x").unwrap();
        assert_eq!((id.kind(), id.subject()), ("replace", "s1r1:x"));
        assert_eq!(OperationId::parse(id.as_str()), Some(id.clone()));
        assert!(id.age() < Duration::from_secs(60));
        assert_ne!(OperationId::new("replace", "s1r1:x").unwrap(), id);
        for wrong in ["", "replace", "replace:s1r1", "replace:s1r1:7", "someone else"] {
            assert_eq!(OperationId::parse(wrong), None, "{wrong}");
        }
        for (kind, subject) in [("", "a"), ("a:b", "c"), ("a", ""), ("a", "b\nc"), ("a", &"x".repeat(200))] {
            assert!(OperationId::new(kind, subject).is_err(), "{kind} {subject}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_lock_keeps_a_second_operation_out() {
        let sim = cluster();
        let first = start(&sim, "restart", "s1r1").await.unwrap();
        assert!(!first.resumed);
        let hold = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                first.cx.lease.renew("work").await.unwrap();
            }
        });
        let Err(Error::Locked(who)) = start(&sim, "restart", "s2r1").await.map(|_| ()) else { panic!("it got in") };
        assert!(who.contains("restart:s1r1"), "{who}");
        hold.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn an_operation_that_is_not_finished_keeps_others_out_and_is_found_again() {
        let sim = cluster();
        let first = start(&sim, "replace", "s1r1").await.unwrap();
        let mark = Mark::retiring(Target::of(&sim.node("s1r1")), &first.operation);
        mark.run(&first.cx).await.unwrap();
        first.release().await;
        assert_eq!(lock(&sim), None);

        assert_eq!(rules(start(&sim, "replace", "s2r1").await.map(|_| ())), ["operation-in-progress"]);
        assert_eq!(rules(start(&sim, "remove", "s1r1").await.map(|_| ())), ["operation-in-progress"]);
        assert_eq!(lock(&sim), None, "a refused run must not keep the lock");
        let again = start(&sim, "replace", "s1r1").await.unwrap();
        assert!(again.resumed);
        assert_eq!(again.operation, first.operation);
    }

    /// With a root in their settings the servers see another part of Keeper, and a migration would not see the lock.
    #[tokio::test(start_paused = true)]
    async fn a_lock_that_the_servers_do_not_see_is_warned_about() {
        for (sees_it, warned) in [(true, 0), (false, 1)] {
            let sim = cluster();
            if !sees_it {
                sim.on_sql(LOCK_SEEN, |_, _| Ok(Rows { columns: vec!["name".into()], rows: vec![] }));
            }
            let warnings = Arc::new(crate::testing::Warnings::default());
            let cx = OpCx { events: warnings.clone(), ..sim.op_cx() };
            begin(cx, "restart", "s1r1", "test", in_sim(&sim)).await.unwrap();
            let said = warnings.all().iter().filter(|text| text.contains("<root>")).count();
            assert_eq!(said, warned, "{:?}", warnings.all());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_marks_keep_everybody_out() {
        for (tag, value) in [(tags::OP_ID, "terraform"), (tags::OP_PHASE, "joining")] {
            let sim = cluster();
            sim.with(|state| state.machine_mut("s2r2").tags.insert(tag.into(), value.into()));
            assert_eq!(rules(start(&sim, "restart", "s1r1").await.map(|_| ())), ["operation-in-progress"]);
        }
        let sim = cluster();
        sim.with(|state| state.machine_mut("s2r2").tags.insert(tags::OP_ID.into(), String::new()));
        assert!(start(&sim, "restart", "s1r1").await.is_ok(), "an empty id is what `Mark::finished` leaves");
    }

    #[tokio::test(start_paused = true)]
    async fn the_lock_of_a_dead_run_gives_its_operation_back() {
        let sim = cluster();
        let first = start(&sim, "replace", "s1r1").await.unwrap();
        let again = start(&sim, "replace", "s1r1").await.unwrap();
        assert!(again.resumed, "it died before it could mark a machine");
        assert_eq!(again.operation, first.operation);
        let other = start(&sim, "restart", "s1r1").await.unwrap();
        assert!(!other.resumed);
        assert_ne!(other.operation, first.operation);

        // An old trace is no unfinished work.
        let old = "restart:s1r1:017f22e279b07cc398c4dc0c0c07398f";
        let holder = Holder { operation: old.into(), ..lock(&sim).unwrap() };
        sim.with(|state| {
            let key = state.keeper.keys.get_mut("/keephouse/sim/lock").unwrap();
            key.data = serde_json::to_string(&holder).unwrap();
        });
        assert!(!start(&sim, "restart", "s1r1").await.unwrap().resumed);
    }

    /// A laptop that sleeps in the middle of a step.
    struct Sleeps(Arc<AtomicBool>);

    #[async_trait]
    impl Step for Sleeps {
        fn id(&self) -> &'static str {
            "sleeps"
        }
        fn title(&self) -> String {
            "Sleep".into()
        }
        fn danger(&self) -> Danger {
            Danger::Reversible
        }
        fn timeout(&self) -> Duration {
            3 * HOUR
        }
        async fn state(&self, _: &OpCx) -> Result<StepState> {
            Ok(if self.0.load(Ordering::Relaxed) { StepState::Done } else { StepState::Ready })
        }
        async fn run(&self, _: &OpCx) -> Result<()> {
            tokio::time::advance(HOUR).await;
            tokio::time::sleep(Duration::from_secs(600)).await;
            self.0.store(true, Ordering::Relaxed);
            Ok(())
        }
    }

    const HOUR: Duration = Duration::from_secs(3600);

    /// Whoever was told "nobody" in the meantime may be at work. Another node operation shows in the lock itself.
    #[tokio::test(start_paused = true)]
    async fn a_run_that_was_silent_for_too_long_looks_for_a_migration_again() {
        for (holder, goes_on) in [(None, true), (Some("migrate from host 2"), false), (Some("unknown"), false)] {
            let sim = cluster();
            let begun = start(&sim, "restart", "s1r1").await.unwrap();
            if let Some(holder) = holder {
                set(&sim, "s1r1", "migration", holder);
            }
            let woke = Arc::new(AtomicBool::new(false));
            let plan = Plan { operation: "test".into(), steps: vec![Box::new(Sleeps(woke.clone()))], will_not: vec![] };
            let ended = begun.execute(&plan).await;
            match holder {
                None => ended.unwrap(),
                Some("unknown") => assert_eq!(rules(ended), ["lock-not-renewed"]),
                Some(holder) => {
                    assert!(matches!(&ended, Err(Error::Locked(why)) if why.contains(holder)), "{ended:?}");
                }
            }
            assert_eq!(woke.load(Ordering::Relaxed), goes_on);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_question_about_a_migration_stays_until_it_is_answered() {
        let sim = cluster();
        let lease = start(&sim, "restart", "s1r1").await.unwrap().cx.lease;
        let age = || lease.renewed_at().unwrap().elapsed().as_secs();
        set(&sim, "s1r1", "migration", "unknown");
        // It looks only after a long silence.
        tokio::time::advance(Duration::from_secs(45)).await;
        lease.renew("work").await.unwrap();
        assert_eq!(age(), 0);
        // This one is still in time when it begins, and too late when Keeper has it.
        tokio::time::advance(Duration::from_secs(45)).await;
        sim.inject(On::next(Kind::KeeperSet), Fault::Hangs);
        assert_eq!(rules(lease.renew("work").await), ["migration-lock-unknown"]);
        assert!(age() > 50);
        sim.with(|state| drop(state.machine_mut("s1r1").files.remove("/sim/migration")));
        lease.renew("work").await.unwrap();
        set(&sim, "s1r1", "migration", "unknown");

        tokio::time::advance(Duration::from_secs(50)).await;
        assert_eq!(rules(lease.renew("work").await), ["migration-lock-unknown"]);
        assert_eq!(age(), 50, "the lock is ours, and nobody knows what happened before");
        // The renewal can also be dropped right after it.
        assert_eq!(rules(lease.renew("work").await), ["migration-lock-unknown"]);
        sim.inject(On::next(Kind::Topology), Fault::Hangs);
        assert!(timeout(Duration::from_secs(5), lease.renew("work")).await.is_err());
        assert_eq!(age(), 55);

        sim.with(|state| drop(state.machine_mut("s1r1").files.remove("/sim/migration")));
        lease.renew("work").await.unwrap();
        assert_eq!(age(), 0);
        set(&sim, "s1r1", "migration", "unknown");
        lease.renew("work").await.unwrap();
    }

    /// A migration was killed and its lock is still there. Whoever asks has to watch it for a minute, as the real answer
    /// does, and hears then that nobody is at work.
    struct LeftBehind(SimCluster);

    #[async_trait]
    impl MigrationLock for LeftBehind {
        async fn holder(&self, _sql: &dyn Sql, _servers: &[Node]) -> Result<Option<String>> {
            tokio::time::sleep(Duration::from_secs(63)).await;
            Ok(crate::testing::get(&self.0, "s1r1", "migration"))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_migration_that_died_keeps_no_operation_from_its_work() {
        for is_late in [false, true] {
            let sim = cluster();
            let migrations = Box::leak(Box::new(LeftBehind(sim.clone())));
            let begun = begin(sim.op_cx(), "restart", "s1r1", "test", migrations).await.unwrap();
            if is_late {
                tokio::time::sleep(Duration::from_secs(55)).await;
            }
            let start = Instant::now();
            let is_done = Arc::new(AtomicBool::new(false));
            let steps: Vec<Box<dyn Step>> = vec![Box::new(TakesMinutes(is_done.clone()))];
            begun.execute(&Plan { operation: "test".into(), steps, will_not: vec![] }).await.unwrap();
            // Nobody has to ask again as long as this run was never silent.
            let limit = MINUTES + Duration::from_secs(if is_late { 70 } else { 5 });
            assert!(is_done.load(Ordering::Relaxed) && start.elapsed() < limit, "{:?}", start.elapsed());
        }
    }

    const MINUTES: Duration = Duration::from_secs(200);

    struct TakesMinutes(Arc<AtomicBool>);

    #[async_trait]
    impl Step for TakesMinutes {
        fn id(&self) -> &'static str {
            "takes-minutes"
        }
        fn title(&self) -> String {
            "Take minutes".into()
        }
        fn danger(&self) -> Danger {
            Danger::Reversible
        }
        fn timeout(&self) -> Duration {
            HOUR
        }
        async fn state(&self, _: &OpCx) -> Result<StepState> {
            Ok(if self.0.load(Ordering::Relaxed) { StepState::Done } else { StepState::Ready })
        }
        async fn run(&self, _: &OpCx) -> Result<()> {
            tokio::time::sleep(MINUTES).await;
            self.0.store(true, Ordering::Relaxed);
            Ok(())
        }
    }

    /// The minute in which a run watches the lock of a migration is long enough to be taken for dead.
    #[tokio::test(start_paused = true)]
    async fn the_lock_is_kept_while_somebody_looks_for_a_migration() {
        let sim = cluster();
        let migrations = Box::leak(Box::new(LeftBehind(sim.clone())));
        let first = tokio::spawn(begin(sim.op_cx(), "add", "s2r3", "test", migrations));
        tokio::time::sleep(Duration::from_secs(1)).await;
        let second = start(&sim, "restart", "s1r1").await.map(|_| ());
        assert!(matches!(&second, Err(Error::Locked(who)) if who.contains("add:s2r3")), "{second:?}");
        first.await.unwrap().unwrap();
    }

    /// The laptop sleeps while it asks. The answer may be older than what began meanwhile.
    #[tokio::test(start_paused = true)]
    async fn an_answer_from_before_a_long_silence_does_not_count() {
        // When both are due at once, it is chance whether the answer or the renewal comes first.
        for slept_at in [[5; 20], [62; 20]].concat() {
            let sim = cluster();
            let migrations = Box::leak(Box::new(LeftBehind(sim.clone())));
            let run = tokio::spawn(begin(sim.op_cx(), "restart", "s1r1", "test", migrations));
            tokio::time::sleep(Duration::from_secs(slept_at)).await;
            tokio::time::advance(HOUR).await;
            // The first answer has been given by now.
            tokio::time::sleep(Duration::from_millis(100)).await;
            set(&sim, "s1r1", "migration", "migrate from host 2");
            let ended = run.await.unwrap().map(|_| ());
            assert!(matches!(&ended, Err(Error::Locked(who)) if who.contains("host 2")), "{slept_at}: {ended:?}");
            assert_eq!(lock(&sim), None);
        }
    }

    /// An operation that got to its end, but has not given the lock back.
    async fn finished(sim: &SimCluster) -> Begun {
        let begun = start(sim, "restart", "s1r1").await.unwrap();
        let target = Target::of(&sim.node("s1r1"));
        let steps: Vec<Box<dyn Step>> =
            vec![Box::new(Mark::working(target.clone(), &begun.operation)), Box::new(Mark::finished(target))];
        let plan = Plan { operation: begun.operation.to_string(), steps, will_not: vec![] };
        plan.execute(&begun.cx).await.unwrap();
        begun
    }

    /// The step that restarts a server tells by the id whether that was done.
    #[tokio::test(start_paused = true)]
    async fn a_run_that_ended_does_not_swallow_the_next_one() {
        let sim = cluster();
        let first = finished(&sim).await;
        // It has written down that it is over, so the next one is new whether the lock was given back or not.
        assert!(lock(&sim).unwrap().finished);
        let writes = sim.journal().0.iter().filter(|call| call.kind == Kind::KeeperSet).count() as u32;
        let second = start(&sim, "restart", "s1r1").await.unwrap();
        assert!(!second.resumed);
        assert_ne!(second.operation, first.operation);

        // Nothing could be written any more from its last step on. There is no way to tell the next run, so both say
        // what that means.
        let sim = cluster();
        sim.inject(On::next(Kind::KeeperSet).after(writes - 1).always(), Fault::Fails("no leader".into()));
        let first = finished(&sim).await;
        assert!(!lock(&sim).unwrap().finished);
        let error = first.cx.lease.release().await.unwrap_err().to_string();
        assert!(error.contains("the same command goes on with this operation"), "{error}");
        let warnings = Arc::new(crate::testing::Warnings::default());
        let cx = OpCx { events: warnings.clone(), ..sim.op_cx() };
        drop(begin(cx, "restart", "s1r1", "test", in_sim(&sim)).await);
        let told = warnings.all();
        assert!(told.iter().any(|w| w.contains("run the command again after this")), "{told:?}");
    }

    /// Somebody wants to see the plan before taking the lock.
    #[tokio::test(start_paused = true)]
    async fn a_look_finds_what_the_command_would_find() {
        let sim = cluster();
        let look = async |kind: &str, subject: &str| preview(&sim.op_cx(), kind, subject).await;
        let new = look("replace", "s1r1").await.unwrap();
        assert!(!new.resumed && new.operation.is_for("replace", "s1r1"));
        assert_eq!(lock(&sim), None);

        // First the lock is the only trace, then a machine.
        let first = start(&sim, "replace", "s1r1").await.unwrap();
        let seen = look("replace", "s1r1").await.unwrap();
        assert_eq!((seen.resumed, &seen.operation), (true, &first.operation));
        assert!(!look("restart", "s1r1").await.unwrap().resumed);
        Mark::retiring(Target::of(&sim.node("s1r1")), &first.operation).run(&first.cx).await.unwrap();
        first.release().await;
        let seen = look("replace", "s1r1").await.unwrap();
        assert_eq!((seen.resumed, &seen.operation), (true, &first.operation));
        let refused = look("restart", "s1r1").await.map(|_| ());
        assert!(refused.as_ref().is_err_and(|error| error.to_string().contains("`kh abandon`")), "{refused:?}");
        assert_eq!(rules(refused), ["operation-in-progress"]);
        assert_eq!(lock(&sim), None, "a look takes no lock");
    }

    /// A run may drain a server and then stop. Nobody else would say that its clients are gone.
    #[tokio::test(start_paused = true)]
    async fn the_operator_hears_of_a_server_that_is_left_without_clients() {
        let warnings = Arc::new(crate::testing::Warnings::default());
        let left = async |sim: &SimCluster, unfinished: &OperationId| {
            let cx = OpCx { events: warnings.clone(), ..sim.op_cx() };
            let before = warnings.all().len();
            let begun = begin(cx, "restart", "s1r1", "test", in_sim(sim)).await.unwrap();
            assert_eq!(&begun.operation, unfinished);
            begun.release().await;
            warnings.all().split_off(before)
        };
        let sim = cluster();
        let first = start(&sim, "restart", "s1r1").await.unwrap();
        for node in ["s1r1", "s2r1"] {
            Mark::working(Target::of(&sim.node(node)), &first.operation).run(&first.cx).await.unwrap();
        }
        first.release().await;
        assert_eq!(left(&sim, &first.operation).await, [""; 0], "both still have theirs");

        sim.with(|state| state.machine_mut("s2r1").in_traffic = false);
        let told = left(&sim, &first.operation).await;
        assert!(told.len() == 1 && told[0].starts_with("s2r1 gets no clients"), "{told:?}");
        assert!(told[0].contains("`kh abandon`"), "{told:?}");
        // This one is not the work of the operation.
        sim.with(|state| {
            state.machine_mut("s2r1").in_traffic = true;
            state.machine_mut("s2r2").in_traffic = false;
        });
        assert_eq!(left(&sim, &first.operation).await, [""; 0]);

        // Unknown is not fine.
        sim.inject(On::next(Kind::Traffic).always(), Fault::Fails("no answer".into()));
        let told = left(&sim, &first.operation).await;
        assert!(told.len() == 1 && told[0].contains("does not say whether"), "{told:?}");
    }

    /// The second run dies before it gets to the launch, or is refused.
    #[tokio::test(start_paused = true)]
    async fn the_only_trace_of_a_launch_survives_runs_that_do_not_get_to_it() {
        let sim = cluster();
        let first = start(&sim, "add", "s2r3").await.unwrap();
        first.cx.lease.renew("launch:s2r3").await.unwrap();
        set(&sim, "s1r1", "migration", "manage.py on web 3");
        for _ in 0..2 {
            assert!(start(&sim, "add", "s2r3").await.is_err());
            assert_eq!(lock(&sim).unwrap().operation, first.operation.as_str());
        }
    }

    fn launch(sim: &SimCluster, operation: &OperationId) -> Launch {
        let tags = [(tags::REPLICA, "s2r3"), (tags::HOST, "s2r3.sim"), (tags::ROLES, "server")];
        let request = LaunchRequest {
            like: sim.node("s2r2").id,
            name: "s2r3".into(),
            tags: tags.map(|(key, value)| (key.to_owned(), value.to_owned())).into(),
            user_data: String::new(),
            new_data_disk: true,
            image: None,
            idempotency_token: String::new(),
        };
        Launch::new(request, None, operation)
    }

    #[tokio::test(start_paused = true)]
    async fn a_launch_that_nobody_confirmed_is_found_again() {
        let sim = cluster();
        sim.with(|state| state.timing.topology_lag = Duration::from_secs(400));
        let go = async || {
            let begun = start(&sim, "add", "s2r3").await.unwrap();
            let steps: Vec<Box<dyn Step>> = vec![Box::new(launch(&sim, &begun.operation))];
            let plan = Plan { operation: begun.operation.to_string(), steps, will_not: vec![] };
            let ended = plan.execute(&begun.cx).await;
            // This is all that the command line does at the end.
            let released = begun.cx.lease.release().await;
            (begun, ended, released)
        };
        // One run asks fewer times than that, and two ask more often.
        sim.inject(On::next(Kind::Launch).times(40), Fault::ReplyLost);
        let (first, ended, released) = go().await;
        assert!(ended.is_err() && released.is_err(), "it asked for minutes and got no answer: {ended:?} {released:?}");
        assert_eq!(lock(&sim).map(|holder| holder.operation).as_deref(), Some(first.operation.as_str()));

        // The provider still does not list the machine. Without the id this would launch another one.
        let (second, ended, released) = go().await;
        assert!(second.resumed);
        assert_eq!(second.operation, first.operation);
        ended.unwrap();
        released.unwrap();
        sim.assert_faults_used();
        assert_eq!(sim.with(|state| state.machines.iter().filter(|m| m.name() == "s2r3").count()), 1);
        let free = sim.with(|state| state.keeper.keys["/keephouse/sim/lock"].data.clone());
        assert_eq!(free, FREE);
    }

    /// Whoever had the lock while this run waited for it may have started something.
    #[tokio::test(start_paused = true)]
    async fn what_somebody_started_in_the_meantime_is_seen() {
        let sim = cluster();
        drop(start(&sim, "restart", "s1r1").await.unwrap());
        let other = sim.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            let id = OperationId::new("restart", "s2r1").unwrap();
            other.with(|state| state.machine_mut("s2r1").tags.insert(tags::OP_ID.into(), id.to_string()));
        });
        assert_eq!(rules(start(&sim, "restart", "s1r1").await.map(|_| ())), ["operation-in-progress"]);
        assert_eq!(lock(&sim), None);

        // The same command, but not the same run of it.
        let sim = cluster();
        drop(start(&sim, "restart", "s1r1").await.unwrap());
        let other = sim.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            let id = OperationId::new("restart", "s1r1").unwrap();
            other.with(|state| state.machine_mut("s1r1").tags.insert(tags::OP_ID.into(), id.to_string()));
        });
        let error = start(&sim, "restart", "s1r1").await.map(|_| ()).unwrap_err();
        assert!(matches!(&error, Error::Locked(why) if why.contains("in the meantime")), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_keeper_that_joins_is_asked_last() {
        let sim = cluster();
        sim.with(|state| {
            state.machine_mut("s1r1").tags.insert(tags::OP_PHASE.into(), "joining".into());
            state.machine_mut("s1r2").tags.insert(tags::OP_PHASE.into(), "retiring".into());
        });
        let cx = sim.op_cx();
        let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
        let names: Vec<_> = keepers(&topology).into_iter().map(|node| node.name).collect();
        assert_eq!(names, ["s2r1", "s1r2", "s1r1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_migration_keeps_operations_out() {
        let sim = cluster();
        set(&sim, "s1r1", "migration", "manage.py on web 3");
        let Err(Error::Locked(who)) = start(&sim, "restart", "s1r1").await.map(|_| ()) else { panic!("it got in") };
        assert!(who.contains("manage.py on web 3"), "{who}");
        assert_eq!(lock(&sim), None, "it has to give way");
        set(&sim, "s1r1", "migration", "unknown");
        assert_eq!(rules(start(&sim, "restart", "s1r1").await.map(|_| ())), ["migration-lock-unknown"]);
        assert_eq!(lock(&sim), None);
    }

    #[tokio::test(start_paused = true)]
    async fn any_crash_ends_with_the_lock_free_and_one_id() {
        let build = || {
            let sim = cluster();
            sim.with(|state| state.timing.topology_lag = Duration::from_secs(5));
            sim
        };
        let operation = async |sim: SimCluster| {
            let begun = start(&sim, "restart", "s1r1").await?;
            let target = Target::of(&sim.node("s1r1"));
            let steps: Vec<Box<dyn Step>> = vec![Box::new(Mark::working(target, &begun.operation))];
            begun.execute(&Plan { operation: begun.operation.to_string(), steps, will_not: vec![] }).await
        };
        let crashes = crash_everywhere(build, operation, |sim| {
            assert_eq!(lock(sim), None);
            let journal = sim.journal();
            let ids: std::collections::BTreeSet<_> =
                journal.0.iter().filter(|c| c.kind == Kind::SetTags).map(|c| c.text.clone()).collect();
            assert!(ids.len() <= 1, "two ids for one operation: {ids:?}");
        });
        assert!(crashes.await > 20);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dead_keeper_node_does_not_stop_it() {
        let sim = cluster();
        sim.with(|state| state.machine_mut("s1r1").reachable = false);
        sim.inject(On::next(Kind::KeeperGet).matching("s1r2"), Fault::ReplyLost);
        assert!(start(&sim, "replace", "s1r1").await.is_ok());
    }
}
