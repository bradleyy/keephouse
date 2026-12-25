//! The parts that operations are made of.
//!
//! Every step decides from the live cluster whether it is done, can run, or must not run, so a plan
//! can be started again after a crash at any point. A step that was right to do once but not twice,
//! such as stopping a server, leaves a trace on the node.
//!
//! ## Orders that matter
//!
//! Taking a server down: [`CheckFit`], [`CanReload`], [`LeaveTraffic`], [`CloseListeners`], [`WaitQuiet`], [`Flush`],
//! [`HandOver`], [`StopService`]. The last one looks for new work once more right before it stops the
//! server, because a plan can be held up between two steps. Once it is done, all the steps before it
//! count as done, unless the node is leaving the cluster and its server runs again. A changed file
//! under `/etc/clickhouse-server` opens closed ports again, so [`UpdateClusterLists`] must not run in
//! between.
//!
//! Bringing one back: [`StartService`], [`WaitReady`], [`JoinTraffic`].
//!
//! A new replica: [`Launch`], [`MoveName`], [`WaitBoot`], [`StartService`], [`CopySchema`],
//! [`WaitComplete`], [`UpdateClusterLists`], [`WaitDdl`], then [`CopySchema`] and [`WaitComplete`]
//! [again](Named::again) for what `ON CLUSTER` statements made before the lists had the new server, [`JoinTraffic`] and
//! [`Finish`]. After [`WaitBoot`] ClickHouse may still be starting, and [`StartService`] waits for that.
//!
//! Removing one: [`CheckRemovable`] before anything changes, [`Mark::retiring`], everything for taking
//! it down, [`Terminate`], then [`ForgetReplica`]. In the other order the old machine could come back
//! and take over a replica that has the same name. What is on a stopped server is known only from the
//! note that [`StopService`] left. A server that went down in another way, or was cut off, needs the
//! operator's word. So does a machine that is off, and one that hangs has to be switched off first.
//!
//! A replacement that keeps the data disk: [`Launch`] without a disk, [`WaitBoot::before_disk`],
//! everything for taking the old one down, [`RemoveKeeper`], [`PowerOff`], [`MoveDisk`], [`MoveName`],
//! [`AddKeeper`], [`WaitBoot::new`], and then as for one that comes back. [`WaitBoot::new`] before
//! [`MoveDisk`] would wait for ever. The data of Keeper is not on that disk, so the new machine needs a
//! Keeper id that was never used. [`UpdateClusterLists`] and [`Terminate`] come last.
//!
//! Keeper: add a member before removing a live one, and remove a dead one before adding. Before a node
//! with a member on it stops, [`MoveLeadership`]. [`RemoveKeeper`] also stops the member's process and
//! waits until its clients have moved, so it can take a minute when the machine is dead. After
//! [`AddKeeper`] and [`RemoveKeeper`] the servers still have the old list until [`UpdateClusterLists`].
//!
//! A step can end in `stale-observation` when the cluster is so slow that looking at it took more than
//! a minute. Nothing was destroyed, and the same command can be run again.

mod checks;
mod data;
mod ddl;
mod drain;
mod finish;
mod keeper;
mod keeper_list;
mod lists;
mod machine;
mod named;
mod reload;
mod service;
#[cfg(test)]
mod tests;
mod traffic;

use std::time::Duration;

use keephouse_core::event::Event;
use keephouse_core::plan::{OpCx, StepState};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeId, NodeState, Phase, Refusal, Result, Topology, tags};
use tokio::time::{Instant, sleep, timeout, timeout_at};

pub use checks::{CheckFit, CheckRemovable};
pub use data::{CopySchema, ForgetReplica, WaitComplete};
pub use ddl::WaitDdl;
pub use drain::{CloseListeners, Flush, HandOver, WaitQuiet};
pub(crate) use drain::{HANDED_OVER, reopen, waiting};
pub use finish::Finish;
pub use keeper::{AddKeeper, MoveLeadership, RemoveKeeper};
pub use keeper_list::{Change, UpdateLists};
pub use lists::UpdateClusterLists;
pub use machine::{Launch, Mark, MoveDisk, MoveName, PowerOff, Terminate, WaitBoot};
pub(crate) use machine::{RUNS_AGAIN, leaves_id};
pub use named::Named;
pub use reload::CanReload;
pub use service::{StartService, StopService, WaitReady};
pub(crate) use traffic::last_in_traffic;
pub use traffic::{JoinTraffic, LeaveTraffic};

#[cfg(test)]
pub(crate) use {
    data::{DATABASE_REPLICAS, INTERSERVER, REACH_LABEL},
    ddl::PASSED_BY,
    drain::{FLUSH_ERRORS, HOLD_CONNECTION, LOST_INSERTS, NOTE_LABEL, OWN_INTERFACE, PENDING, READ_ONLY, REOPEN_LABEL},
    keeper_list::HOSTS_LABEL,
    machine::RESOLVE_LABEL,
    service::{BACKUPS, LEFT_LABEL, LOCAL_FILES, MARK_LABEL},
};

use crate::begin::OperationId;
use crate::observe::{Activity, ONLY_HEARD, PATIENCE, PEER_LATE, Service, ServiceState, service_state};

/// The machine that a step works on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A machine that is there already.
    Machine { id: NodeId, name: String },
    /// The one that [`Launch`] makes in the same plan, whose id nobody knows yet. It is found by its
    /// name and by what it replaces, also after the operation has ended.
    Launched { name: String, replaces: Option<NodeId> },
}

impl Target {
    #[must_use]
    pub fn of(node: &Node) -> Self {
        Self::Machine { id: node.id.clone(), name: node.name.clone() }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Machine { name, .. } | Self::Launched { name, .. } => name,
        }
    }

    /// The machine, unless it is terminated or not there.
    ///
    /// # Errors
    /// When the name fits more than one machine.
    pub fn find<'a>(&self, topology: &'a Topology) -> Result<Option<&'a Node>> {
        let (name, replaces) = match self {
            Self::Machine { id, .. } => return Ok(topology.live().find(|n| n.id == *id)),
            Self::Launched { name, replaces } => (name, replaces),
        };
        let fits = |n: &&Node| {
            n.name == *name
                && replaces.as_ref().is_none_or(|old| {
                    n.id != *old && n.tags.get(tags::OP_REPLACES).is_some_and(|id| id == old.as_str())
                })
        };
        let mut found = topology.live().filter(fits);
        match (found.next(), found.next()) {
            (Some(one), Some(two)) => Err(Refusal::new(
                "ambiguous-node",
                format!("both {} and {} are the new machine `{name}`", one.id, two.id),
            )
            .with_fix("Find out which of them is in use, and give the other one another Name tag")
            .into()),
            (one, _) => Ok(one),
        }
    }

    /// [`Target::find`] in a fresh topology.
    async fn look(&self, cx: &OpCx) -> Result<Option<Node>> {
        Ok(self.find(&cx.cloud.topology(&cx.cluster).await?)?.cloned())
    }

    pub(crate) async fn get(&self, cx: &OpCx) -> Result<Node> {
        self.look(cx).await?.ok_or_else(|| self.missing())
    }

    pub(crate) fn missing(&self) -> Error {
        Error::NotFound(format!("machine `{}`", self.name()))
    }
}

pub(crate) fn done_when(done: bool) -> StepState {
    if done { StepState::Done } else { StepState::Ready }
}

pub(crate) fn done_unless(refusals: Vec<Refusal>) -> StepState {
    if refusals.is_empty() { StepState::Done } else { StepState::Blocked(refusals) }
}

pub(crate) fn ready_unless(refusals: Vec<Refusal>) -> StepState {
    if refusals.is_empty() { StepState::Ready } else { StepState::Blocked(refusals) }
}

/// The refusals inside an error, so that they can block a step. Any other error stays one.
pub(crate) fn refusals_of<T>(result: Result<T>) -> Result<std::result::Result<T, Vec<Refusal>>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(Error::Refused(refusals)) => Ok(Err(refusals)),
        Err(error) => Err(error),
    }
}

/// A server on its way down.
struct Leaving {
    node: Node,
    server: ServiceState,
}

impl Leaving {
    /// It takes no queries, and this operation did not stop it.
    fn is_down(&self) -> bool {
        self.server.activity != Activity::Running
    }
}

/// A machine that runs, and what a service on it does. `None` when the machine is off or gone.
///
/// A machine that hangs is refused. Nobody can say what still runs there, and waiting for it does not
/// help: only the provider can end that.
async fn service_on(cx: &OpCx, target: &Target, service: Service) -> Result<Option<(Node, ServiceState)>> {
    // The provider shows a machine for a while after its end. So one that cannot be asked is looked
    // up again. A busy one may miss one deadline or two.
    let deadline = Instant::now() + 15 * SECOND;
    let mut tries = 0;
    loop {
        tries += 1;
        let Some(node) = target.look(cx).await?.filter(|n| n.state == NodeState::Running) else { return Ok(None) };
        let why = match timeout(PATIENCE, service_state(cx.exec.as_ref(), &node, service)).await {
            Ok(Ok(state)) => return Ok(Some((node, state))),
            Ok(Err(error)) => brief(error),
            Err(_) => format!("no answer within {}s", PATIENCE.as_secs()),
        };
        if tries >= 3 && Instant::now() >= deadline {
            let name = &node.name;
            return Err(Refusal::new("node-silent", format!("the machine of {name} takes no commands: {why}"))
                .with_fix(format!(
                    "Repair it. If you give it up, stop machine {} at the provider first, then run the command again",
                    node.id
                ))
                .into());
        }
        sleep(3 * SECOND).await;
    }
}

/// A server that leaves the cluster runs again after it was stopped. It may have taken rows since then,
/// so it has to be emptied and stopped once more. One that stays is up because it should be.
fn is_back(node: &Node, server: &ServiceState) -> bool {
    node.phase == Phase::Retiring && matches!(server.activity, Activity::Running | Activity::Starting)
}

/// The server that is still to stop, or the state of every step that prepares the stop. That is done
/// when this operation has stopped the server already, or the machine is off or gone.
async fn leaving(
    cx: &OpCx,
    target: &Target,
    operation: &OperationId,
) -> Result<std::result::Result<Leaving, StepState>> {
    Ok(match refusals_of(service_on(cx, target, Service::Server).await)? {
        Err(refusals) => Err(StepState::Blocked(refusals)),
        Ok(Some((node, server))) if is_back(&node, &server) || !server.was_stopped_by(operation.as_str()) => {
            Ok(Leaving { node, server })
        }
        Ok(_) => Err(StepState::Done),
    })
}

/// Stop here and let the operator act. Running the command again continues. This is for a step that has changed
/// something itself. One that has not gives its refusal back as it is, and the plan knows what came before it.
pub(crate) fn halt(step: &str, refusal: Refusal) -> Error {
    Error::Halted { next: step.to_owned(), refusals: vec![refusal] }
}

/// Comes directly before each call that nobody can take back. The computer may have slept since the last look at the
/// lock, and whoever has it now may count on what this would destroy.
pub(crate) async fn still_ours(cx: &OpCx, step: &str) -> Result<()> {
    cx.lease.renew(step).await
}

/// Refusals are words of ours, and the operator needs all of them.
pub(crate) fn words(error: &Error) -> String {
    if matches!(error, Error::Refused(_) | Error::Halted { .. }) { error.to_string() } else { brief(error) }
}

/// Look every `every` until nothing is missing. `look` returns what still is. An error counts as
/// "unknown yet", except [`halt`] and a lost lock. What is missing is shown while it lasts.
async fn until<Fut>(
    cx: &OpCx,
    step: &str,
    what: &str,
    (patience, every): (Duration, Duration),
    look: impl Fn() -> Fut,
) -> Result<()>
where
    Fut: Future<Output = Result<Vec<String>>>,
{
    let deadline = Instant::now() + patience;
    let mut shown = String::new();
    loop {
        let missing = match tokio::time::timeout_at(deadline, look()).await {
            Ok(Ok(missing)) if missing.is_empty() => return Ok(()),
            Ok(Ok(missing)) => missing.join("; "),
            Ok(Err(end @ (Error::Halted { .. } | Error::Locked(_)))) => return Err(end),
            Ok(Err(error)) => brief(error),
            Err(_) => shown.clone(),
        };
        if missing != shown {
            cx.events.emit(Event::StepProgress { step: step.to_owned(), message: missing.clone() });
            shown = missing;
        }
        if Instant::now() + every >= deadline {
            return Err(Error::Timeout { what: format!("{what}; last seen: {shown}"), after: patience });
        }
        sleep(every).await;
    }
}

/// ClickHouse puts a copy that failed off for up to a minute.
pub(super) const LATE_PEER: Duration = Duration::from_secs(90);

/// Takes a look again while a peer is late, see [`or_late`](crate::observe::or_late), or only others hear of a server
/// that may just have died. `look` has to read everything anew. Only its last answer counts, so what stays is a
/// refusal in the end too. `refusals` are those of an answer.
pub(crate) async fn patiently<T, Fut>(look: impl Fn() -> Fut, refusals: impl Fn(&T) -> &[Refusal]) -> Result<T>
where
    Fut: Future<Output = Result<T>>,
{
    let began = Instant::now();
    loop {
        let answer = look().await?;
        let may_pass = |refusal: &Refusal| [PEER_LATE, ONLY_HEARD].contains(&refusal.rule.as_str());
        if began.elapsed() >= LATE_PEER || !refusals(&answer).iter().any(may_pass) {
            return Ok(answer);
        }
        sleep(SECOND).await;
    }
}

pub(crate) fn blocked_by(state: &StepState) -> &[Refusal] {
    if let StepState::Blocked(refusals) = state { refusals } else { &[] }
}

/// Like [`until`], but gives back what is still missing when the time is up. What cannot be found out is
/// missing too.
pub(crate) async fn wait<Fut>(cx: &OpCx, step: &str, patience: Duration, look: impl Fn() -> Fut) -> Vec<String>
where
    Fut: Future<Output = Result<Vec<String>>>,
{
    let deadline = Instant::now() + patience;
    let mut last = vec!["the cluster did not answer in time".to_owned()];
    loop {
        let Ok(answer) = timeout_at(deadline, look()).await else { return last };
        let missing = answer.unwrap_or_else(|error| vec![brief(error)]);
        if missing.is_empty() {
            return missing;
        }
        if missing != last {
            cx.events.emit(Event::StepProgress { step: step.to_owned(), message: missing.join("; ") });
            last = missing;
        }
        if Instant::now() + 3 * SECOND >= deadline {
            return last;
        }
        sleep(3 * SECOND).await;
    }
}

pub(crate) const SECOND: Duration = Duration::from_secs(1);
pub(crate) const MINUTE: Duration = Duration::from_secs(60);
