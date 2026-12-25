//! Giving up an operation that is not finished.
//!
//! An operation leaves its mark on the machines it works on, and nobody else can start one until it is gone.
//! That is a trap when the operation can never be finished: a node that breaks in the middle of a restart
//! cannot be replaced before the restart is over. So the marks can be taken away. What the operation has
//! done stays as it is, except that servers which are fit get their clients back.

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Phase, Refusal, Result, Role, Topology};
use keephouse_keeper::Ensemble;
use tokio::time::timeout;

use super::{Begun, OperationId, Preview, lock, read_lock, wait_for};
use crate::observe::{Activity, PATIENCE, Service, confirm_target, ensemble, fitness, listeners, service_state};
use crate::replace;
use crate::roll::views::StartViews;
use crate::scale::is_half_made;
use crate::steps::{JoinTraffic, Mark, MoveName, Named, Target, UpdateClusterLists, WaitReady, reopen};

/// Take the lock to give up the operation that the marks on the machines name. [`abandon`] plans the rest, and
/// [`Begun::execute`] runs it. When more than one operation is unfinished, this is for one of them, and the
/// next call for the next one.
///
/// # Errors
/// [`Error::Locked`] while somebody is at work, and [`Error::Refused`] when no machine has such a mark.
pub async fn begin_abandon(cx: OpCx, place: &str) -> Result<Begun> {
    let before = cx.cloud.topology(&cx.cluster).await?;
    let holder = read_lock(&cx, &super::keepers(&before)).await;
    // Without a mark the lock may be the only trace of a launch, so it is not touched.
    let operation = marked(&before)?;
    if let Some(holder) = &holder {
        wait_for(&cx, holder);
    }
    // Under an id of its own: the command that is given up must not go on with its old one afterwards.
    let own = OperationId::new("abandon", operation.subject())?;
    // A migration does not keep anybody from this, so none is looked for.
    let (_, cx) = lock(cx, &before, &own, place, "begin", None).await?;
    // Whoever had the lock may have finished it, or started another one.
    let seen = async {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        Ok((marked(&topology)?, topology))
    };
    match seen.await {
        // It is the other operation that was begun before, and not this one.
        Ok((operation, topology)) => Ok(Begun { cx, operation, topology, resumed: false }),
        Err(error) => {
            super::release(&cx).await;
            Err(error)
        }
    }
}

/// What [`begin_abandon`] would find, to show the plan of [`abandon`] before anybody takes the lock. It changes
/// nothing.
///
/// # Errors
/// [`Error::Refused`] when no machine has the mark of an unfinished operation.
pub async fn preview_abandon(cx: &OpCx) -> Result<Preview> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    Ok(Preview { operation: marked(&topology)?, topology, resumed: false })
}

/// The first unfinished operation that a machine names.
fn marked(topology: &Topology) -> Result<OperationId, Refusal> {
    let mut found: BTreeSet<_> = topology.live().filter_map(|n| OperationId::parse(n.operation.as_deref()?)).collect();
    if let Some(operation) = found.pop_first() {
        return Ok(operation);
    }
    let strange = topology.live().filter(|n| n.operation.is_some() || n.phase != Phase::Active);
    let strange: Vec<_> = strange.map(|n| format!("{} ({})", n.name, n.id)).collect();
    if strange.is_empty() {
        return Err(Refusal::new("nothing-to-abandon", "no machine has the mark of an unfinished operation"));
    }
    let reason = format!("keephouse did not write the marks on {}", strange.join(", "));
    Err(Refusal::new("unknown-mark", reason)
        .with_fix("Find out who set the keephouse-op tags there, and remove them if nobody is working on it"))
}

/// Plan the end of an operation that nobody will finish: a server that is fit gets its clients back, and the
/// marks go. The title of each step says how the machine is, and [`Plan::will_not`] what is left to do by hand.
///
/// No machine, no disk and no data is deleted. A machine that is only half made keeps its mark, because as a
/// normal node it would get queries without having the data, and so does one whose place another machine has
/// taken.
///
/// # Errors
/// [`Error::Refused`] when all marks have to stay. Any other error means that the provider could not be asked.
pub async fn abandon(cx: &OpCx, topology: &Topology, operation: &OperationId) -> Result<Plan> {
    let mut will_not = vec![format!("Undo what {operation} has changed so far, apart from the steps above")];
    let mut stay = Vec::new();
    let mut leaving = Vec::new();
    for node in topology.live().filter(|n| operation.owns(n)) {
        match keeps_its_mark(cx, topology, node).await {
            Some(refusal) => stay.push(refusal),
            None => leaving.push(node),
        }
    }
    if leaving.is_empty() {
        return Err(Error::Refused(stay));
    }
    for Refusal { reason, fix, .. } in stay {
        let fix = fix.unwrap_or_default();
        will_not.push(format!("Take the mark away where it still means something: {reason}. {fix}"));
    }

    let ensemble = ensemble(cx, topology).await.map_err(brief);
    let mut open: Vec<Box<dyn Step>> = Vec::new();
    let mut join: Vec<Box<dyn Step>> = Vec::new();
    let mut marks: Vec<Box<dyn Step>> = Vec::new();
    let mut lists = UpdateClusterLists::new();
    let mut is_unlisted = false;
    for node in leaving {
        let target = Target::of(node);
        let mut state = Vec::new();
        if node.state != NodeState::Running {
            state.push(format!("its machine is {:?}", node.state).to_lowercase());
            will_not.push(format!("Start the machine of {} ({})", node.name, node.id));
        } else if node.has_role(Role::Server) {
            if topology.live().any(|other| replaces(other, node)) {
                let title = format!("Make sure that {} leads to {} ({})", node.host, node.name, node.id);
                open.push(Box::new(Named::new(MoveName::new(&node.host, target.clone()), title)));
            }
            if node.phase == Phase::Retiring {
                lists = lists.with(target.clone());
                is_unlisted = true;
            }
            let server = look_at_server(cx, topology, node).await?;
            if server.is_closed {
                open.push(Box::new(OpenPorts::new(target.clone())));
            }
            if server.gets_clients_back {
                join.push(Box::new(WaitReady::new(target.clone(), Duration::from_secs(10 * 60))));
                join.push(Box::new(JoinTraffic::new(target.clone())));
            }
            let views = StartViews::new(&target, operation);
            if matches!(timeout(PATIENCE, views.state(cx)).await, Ok(Ok(StepState::Ready))) {
                if server.by_hand.is_none() {
                    open.push(Box::new(views));
                } else {
                    will_not.push(format!(
                        "Start the refreshable views on {} that this operation has paused. SYSTEM START VIEW does that",
                        node.name
                    ));
                }
            }
            state.push(server.state);
            will_not.extend(server.by_hand);
        }
        if node.has_role(Role::Keeper) && node.state == NodeState::Running {
            let (how, by_hand) = look_at_keeper(node, ensemble.as_ref());
            state.push(how);
            will_not.extend(by_hand);
        }
        let title = format!("Take the mark of this operation off {}: {}", node.name, state.join(", and "));
        marks.push(Box::new(Named::new(Mark::finished(target), title)));
    }

    let mut steps = open;
    if is_unlisted {
        // Lists that somebody else keeps, or a server that does not answer, must not stop the rest.
        match lists.state(cx).await {
            Ok(StepState::Done) => {}
            Ok(StepState::Ready) => steps.push(Box::new(lists)),
            Ok(StepState::Blocked(why)) => will_not.push(format!("Update the lists of servers: {}", in_words(&why))),
            Err(error) => will_not.push(format!("Update the lists of servers: {}", brief(error))),
        }
    }
    steps.extend(join);
    steps.extend(marks);
    Ok(Plan { operation: format!("give up {operation}"), steps, will_not })
}

fn in_words(refusals: &[Refusal]) -> String {
    refusals.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ")
}

fn replaces(new: &Node, old: &Node) -> bool {
    new.tags.get(keephouse_core::tags::OP_REPLACES).is_some_and(|id| id == old.id.as_str())
}

/// Why the mark has to stay on this machine.
async fn keeps_its_mark(cx: &OpCx, topology: &Topology, node: &Node) -> Option<Refusal> {
    let name = &node.name;
    if node.phase == Phase::Joining || is_half_made(node) {
        let id = &node.id;
        let disk = node.tags.get(replace::MOVES_DISK).filter(|disk| !disk.is_empty());
        let has_it = |disk: &String| node.data_disks.as_ref().is_none_or(|disks| disks.iter().any(|d| d.id == *disk));
        let (what, fix) = match disk {
            Some(disk) if has_it(disk) => {
                (format!("gets the disk {disk} with the data"), "Do not destroy it".to_owned())
            }
            // With the name of the old machine it cannot be removed as a node of its own.
            Some(_) => ("is not finished".into(), format!("If you give it up, terminate {id} at the provider")),
            None => ("is not finished".into(), format!("If you give it up, remove it with `kh node remove {name}`")),
        };
        let reason = format!("{name} ({id}) is a new machine that {what}");
        let fix = format!("Finish it with the command that began it. {fix}");
        return Some(Refusal::new("half-made", reason).with_fix(fix));
    }
    let new = topology.live().find(|other| replaces(other, node))?;
    let why = if node.state != NodeState::Running {
        format!("{name} ({}) is off", node.id)
    } else if new.has_role(Role::Server) && !is_down(cx, new).await {
        format!("ClickHouse may run on {}", new.id)
    } else {
        return None;
    };
    let reason = format!("{} takes the place of {} ({name}), and {why}", new.id, node.id);
    Some(Refusal::new("being-replaced", reason).with_fix(format!("Finish it: run the replacement of {name} again")))
}

/// Whether ClickHouse certainly does not run there.
async fn is_down(cx: &OpCx, node: &Node) -> bool {
    let server = timeout(PATIENCE, service_state(cx.exec.as_ref(), node, Service::Server)).await;
    node.state != NodeState::Running || matches!(server, Ok(Ok(server)) if server.activity == Activity::Stopped)
}

struct ServerSeen {
    /// In words, for the operator.
    state: String,
    /// keephouse has closed its ports.
    is_closed: bool,
    gets_clients_back: bool,
    by_hand: Option<String>,
}

async fn look_at_server(cx: &OpCx, topology: &Topology, node: &Node) -> Result<ServerSeen> {
    let name = &node.name;
    let has_clients = cx.cloud.traffic(&node.id).await?.joined();
    let but = if has_clients { "" } else { " and gets no clients" };
    let unfit = |state: String, by_hand: String| ServerSeen {
        state: format!("ClickHouse {state}{but}"),
        is_closed: false,
        gets_clients_back: false,
        by_hand: Some(by_hand),
    };
    let server = timeout(PATIENCE, service_state(cx.exec.as_ref(), node, Service::Server)).await;
    let why = match server {
        Ok(Ok(server)) if server.activity == Activity::Running => {
            let ports = timeout(PATIENCE, listeners(cx.exec.as_ref(), node)).await;
            let is_closed = matches!(ports, Ok(Ok(ports)) if ports.closed().next().is_some());
            let (_, mut why) = fitness(cx, topology, node).await;
            why.extend(confirm_target(cx, topology, node).await.into_iter().map(|refusal| refusal.reason));
            if !why.is_empty() {
                let why = why.join("; ");
                let what = if has_clients { "Repair" } else { "Get clients back to" };
                let by_hand = format!("{what} {name}, which is not fit: {why}");
                return Ok(ServerSeen { is_closed, ..unfit("runs and is not fit".into(), by_hand) });
            }
            let state = match (has_clients, is_closed) {
                (true, false) => "ClickHouse runs and has its clients",
                _ => "ClickHouse runs, and its clients come back first",
            };
            let gets_clients_back = !has_clients || is_closed;
            return Ok(ServerSeen { state: state.into(), is_closed, gets_clients_back, by_hand: None });
        }
        Ok(Ok(server)) => {
            let activity = format!("{:?}", server.activity).to_lowercase();
            let start = format!("Start ClickHouse on {name}, or put it into client traffic once it runs");
            return Ok(unfit(format!("is {activity}"), start));
        }
        Ok(Err(error)) => brief(error),
        Err(_) => format!("no answer within {}s", PATIENCE.as_secs()),
    };
    Ok(unfit("cannot be asked".into(), format!("Repair the machine of {name}, which takes no commands: {why}")))
}

/// How the Keeper on the node is, and what somebody has to do about it.
fn look_at_keeper(node: &Node, ensemble: Result<&Ensemble, &String>) -> (String, Option<String>) {
    let name = &node.name;
    let ensemble = match ensemble {
        Ok(ensemble) => ensemble,
        Err(why) => return ("nobody can say how its Keeper is".into(), Some(format!("Repair Keeper: {why}"))),
    };
    match node.keeper_id {
        Some(id) if ensemble.up.contains(&id) => ("its Keeper takes part".into(), None),
        Some(id) if ensemble.members.iter().any(|m| m.id == id) => {
            let why = ensemble.down.get(&id).map_or("it has no vote", String::as_str);
            ("its Keeper takes no part".into(), Some(format!("Bring Keeper member {id} on {name} back: {why}")))
        }
        _ => {
            let add = format!("Make {name} a Keeper member again. It has left, and its old id must not be used again");
            ("its Keeper is no member any more".into(), Some(add))
        }
    }
}

/// Opens the ports for clients again that the operation closed.
struct OpenPorts {
    id: String,
    target: Target,
}

impl OpenPorts {
    fn new(target: Target) -> Self {
        Self { id: format!("open-ports:{}", target.name()), target }
    }

    async fn node(&self, cx: &OpCx) -> Result<Node> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let node = self.target.find(&topology)?;
        node.cloned().ok_or_else(|| Error::NotFound(format!("machine `{}`", self.target.name())))
    }
}

#[async_trait]
impl Step for OpenPorts {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Open the ports for clients on {} again", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let ports = listeners(cx.exec.as_ref(), &self.node(cx).await?).await?;
        Ok(if ports.closed().next().is_none() { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        reopen(cx, &self.id, &self.node(cx).await?).await
    }
}

#[cfg(test)]
mod tests;
