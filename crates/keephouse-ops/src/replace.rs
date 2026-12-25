//! Replace a node: `kh node replace`.
//!
//! What is true in the cluster decides how, and the plan says it:
//!
//! 1. **The data disk can move.** The node goes on under its name on a new machine with the same disk. The
//!    new machine is installed first. Then the old one is emptied, stopped and switched off. A machine that
//!    does not answer is switched off without that: what it had is on the disk.
//! 2. **The disk is part of the machine, and ClickHouse on it answers.** A new replica under a new name
//!    gets everything from the others while the old one still serves. Then the old one is emptied and
//!    stopped, the gate proves that the new one has every part, and only then the old one is destroyed.
//! 3. **The data is lost with the machine.** Every other node is identified, and what only the lost one had
//!    is counted: giving it up takes the operator's word. Keeper forgets the lost replica, and a new one
//!    under a new name gets everything from the others. Should the lost server show a sign of life before its
//!    machine is destroyed, the command stops. The next run then goes the second way.
//!
//! A node that runs only Keeper is replaced by a new member.
//!
//! ## Keeper on the same machine
//!
//! A live member goes only after the new one has joined, a dead one before. When the disk moves, the new
//! machine has the host name of the old one, and Keeper takes no two members on one host. So there the old
//! one goes first, and it does so only while the others are a majority of what remains. The new member
//! always gets an id that was never used.
//!
//! ## The version
//!
//! A new replica runs what its shard runs now, and the older version when an upgrade is under way there. A disk that
//! moves needs the version that wrote it, or a newer one. The machine is compared with that before it gets any data, and
//! the server again before the old machine goes. When an upgrade is not finished, the new server gets the same
//! compatibility pin as the others.
//!
//! ## Running it again
//!
//! [`plan`] looks at the cluster every time and leaves out nothing that matters: steps that are done show
//! as done. Tags on the machines carry what a later run cannot find out any more, such as the id of a disk
//! that is between two machines, or that the new server has everything.
//!
//! A new machine that dies is replaced by another one. What it left in Keeper goes, and a disk that it had
//! already moves on.
//!
//! When the old server cannot be emptied or stopped, or the gate stays shut, it goes back into service. The gate
//! also stays shut when the log does not show that ClickHouse wrote everything out before it ended. After the
//! gate the command only goes forward. A run that is killed in between leaves the server closed until the next
//! run, and that one gets to the gate or brings the server back before it waits for anything else.
//!
//! ```no_run
//! # use keephouse_core::{Result, guard::RemovalPolicy, plan::OpCx};
//! # use keephouse_ops::begin::{MigrationLock, begin};
//! # use keephouse_ops::replace::{self, Setup};
//! # async fn example(cx: OpCx, setup: Setup<'_>, migrations: &'static dyn MigrationLock) -> Result<()> {
//! let begun = begin(cx, replace::KIND, "s1r1", "host 1", migrations).await?;
//! match replace::plan(&begun, RemovalPolicy::default(), &setup).await {
//!     Ok(ready) => begun.execute(&ready.plan).await,
//!     Err(error) => {
//!         begun.release().await;
//!         Err(error)
//!     }
//! }
//! # }
//! ```

mod facts;
mod lost;
mod steps;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use keephouse_bootstrap::{Disk, Layout, NodeSpec, ServerSpec, Version};
use keephouse_core::cloud::LaunchRequest;
use keephouse_core::config::NewNodes;
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::keeper::Member;
use keephouse_core::plan::{OpCx, Plan, Step};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Phase, Refusal, Result, Role, tags};
use keephouse_schema::{LostParts, lost_parts};

use crate::begin::{self, Begun, OperationId};
use crate::observe::Service;
use crate::steps::{
    AddKeeper, CanReload, Change, CheckFit, CloseListeners, CopySchema, Finish, Flush, ForgetReplica, HandOver,
    JoinTraffic, Launch, LeaveTraffic, Mark, MoveDisk, MoveName, Named, PowerOff, RemoveKeeper, StartService,
    StopService, Target, Terminate, UpdateClusterLists, UpdateLists, WaitBoot, WaitComplete, WaitDdl, WaitQuiet,
    WaitReady,
};
use crate::version::{NOTED, Release, service_of};
use facts::{Condition, Facts, Found, Identity, Way};
pub(crate) use facts::{MOVES_DISK, SERVES};
use lost::WhileLost;
use steps::{Advised, BringBack, CheckDisk, CheckLog, CheckLoss, Gate, Note, OrBack, TerminateBehind, WaitMissedDdl};

/// The kind of operation for [`begin`](crate::begin::begin). Its subject is the name of the node.
pub const KIND: &str = "replace";

/// How long running queries get to end.
const QUIET: Duration = Duration::from_secs(15 * 60);
const READY: Duration = Duration::from_secs(60 * 60);
/// Terabytes take their time, and stopping half way gains nothing.
const COPYING: Duration = Duration::from_secs(48 * 60 * 60);

/// How long another replica gets to fetch the last parts of a server that is out of service. It had everything
/// a moment ago, so more would only keep the server out.
const LAST_PARTS: Duration = Duration::from_secs(5 * 60);

/// Between leader and follower. The same port as everywhere in keephouse.
const RAFT_PORT: u16 = 9234;

/// What the new machine needs and nobody can read from the cluster.
pub struct Setup<'a> {
    /// Turns the description of the node into what the machine runs at its first boot. For EC2 this is
    /// [`NodeSpec::user_data`]. The same description must give the same text, or a launch cannot be repeated.
    pub user_data: &'a (dyn Fn(&NodeSpec) -> Result<String> + Send + Sync),
    /// They must be those of the nodes that are there already.
    pub settings: NewNodes,
}

/// A replacement that is ready to run.
pub struct Replacement {
    pub plan: Plan,
    /// The node that goes. When no machine has its name any more, this is what ClickHouse and Keeper still
    /// know of it.
    pub node: Node,
}

/// Plan the replacement without the lock, to show it. It changes nothing.
///
/// # Errors
/// Those of [`begin::preview`] and of [`plan`].
pub async fn preview(cx: &OpCx, node: &str, policy: RemovalPolicy, setup: &Setup<'_>) -> Result<Replacement> {
    let begin::Preview { operation, .. } = begin::preview(cx, KIND, node).await?;
    build(cx, &operation, policy, setup).await
}

/// Plan the replacement of the node that is the subject of `begun`. The caller runs it with
/// [`Begun::execute`], and gives the lock back with [`Begun::release`] when this fails.
///
/// # Errors
/// [`Error::Refused`] when the node cannot be replaced as it is, and [`Error::NotFound`] when nothing in
/// the cluster has that name. What the steps refuse shows when they are asked.
pub async fn plan(begun: &Begun, policy: RemovalPolicy, setup: &Setup<'_>) -> Result<Replacement> {
    build(&begun.cx, &begun.operation, policy, setup).await
}

async fn build(cx: &OpCx, operation: &OperationId, policy: RemovalPolicy, setup: &Setup<'_>) -> Result<Replacement> {
    let facts = match facts::read(cx, operation).await? {
        Found::Finished { old, new } => return Ok(finished(operation, *old, &new)),
        Found::Open(facts) => facts,
    };
    let way = facts.way(&policy)?;
    let identity = facts.identity(&way, operation)?;
    if matches!(way, Way::TakeOver | Way::Rebuild) {
        let refusals = facts.listed_elsewhere(cx).await?;
        if !refusals.is_empty() {
            return Err(Error::Refused(refusals));
        }
    }
    // Once the new replica serves, it has everything and needs nobody.
    if way == Way::Rebuild && facts.source().is_none() && !facts.new_serves {
        return Err(no_source(&facts).into());
    }

    let release = facts.release(cx, &way, operation).await?;
    let launch = match &facts.new {
        Some(_) => None,
        None => Some(request(cx, &facts, &way, &identity, operation, setup, release.version)?),
    };
    let counted_on = facts.source().or((facts.condition == Condition::Answers).then_some(&facts.old));
    let mut lost_before = match counted_on.filter(|_| way != Way::KeeperOnly) {
        Some(node) => lost_parts(cx.sql.as_ref(), node).await?,
        None => LostParts::new(),
    };
    // They are lost for good only in the course of this operation.
    lost_before.values_mut().for_each(|lost| *lost += policy.accept_lost_parts as u64);
    let new = Target::Launched { name: identity.name.clone(), replaces: Some(facts.old.id.clone()) };
    let old = Target::of(&facts.old);
    let dead_members = facts.dead_members(operation)?;
    let planner = Planner { operation, policy, old, new, identity, release, lost_before, dead_members, facts: &facts };
    let steps = match &way {
        Way::MoveDisk { disk } => planner.move_disk(launch, disk),
        Way::TakeOver => planner.take_over(launch),
        Way::Rebuild => planner.rebuild(launch),
        Way::KeeperOnly => planner.keeper_only(launch),
    };
    let will_not = planner.will_not(&way);
    Ok(Replacement { plan: Plan { operation: operation.to_string(), steps, will_not }, node: facts.old })
}

fn no_source(facts: &Facts) -> Refusal {
    let old = &facts.old;
    let shard = old.shard.as_deref().unwrap_or("?");
    let peers: Vec<_> = facts.peers().into_iter().map(|n| n.name.as_str()).collect();
    if peers.is_empty() {
        let reason = format!("{} was the last replica of shard {shard}, and its disk is gone", old.name);
        return Refusal::new("no-replica-left", reason).with_fix("Restore the shard from a backup");
    }
    let reason = format!("no other replica of shard {shard} answers to copy from: {}", peers.join(", "));
    Refusal::new("no-source", reason).with_fix("Bring one of them back first")
}

/// Everything is done, and the last run died before it could say so.
fn finished(operation: &OperationId, old: Node, new: &Node) -> Replacement {
    let steps: Steps = vec![Box::new(UpdateClusterLists::new()), Box::new(Finish::new(Target::of(new)))];
    Replacement { plan: Plan { operation: operation.to_string(), steps, will_not: vec![] }, node: old }
}

/// What to launch. It depends only on the cluster: a run that died right after the launch asks for the
/// same machine again.
fn request(
    cx: &OpCx,
    facts: &Facts,
    way: &Way,
    identity: &Identity,
    operation: &OperationId,
    setup: &Setup<'_>,
    version: Version,
) -> Result<LaunchRequest> {
    let old = &facts.old;
    let model = facts.model()?;
    let disk = match way {
        Way::MoveDisk { disk } => Some(Disk::Existing { id: disk.clone() }),
        Way::TakeOver | Way::Rebuild => Some(facts::new_disk(model)?),
        Way::KeeperOnly => None,
    };
    let own = Node { host: identity.host.clone(), ..old.clone() };
    let stays = |n: &&Node| n.id != old.id && n.phase == Phase::Active;
    let mut servers: Vec<&Node> = facts.topology.with_role(Role::Server).filter(stays).collect();
    if matches!(way, Way::MoveDisk { .. }) || servers.is_empty() {
        servers.push(&own);
    }
    let dead_members = facts.dead_members(operation)?;
    let mut members: Vec<Member> = facts.ensemble.members.clone();
    members.retain(|m| Some(m.id) != old.keeper_id && !dead_members.contains(&m.id));
    members.extend(identity.keeper_id.map(|id| Member {
        id,
        host: identity.host.clone(),
        raft_port: RAFT_PORT,
        votes: true,
    }));
    let spec = NodeSpec {
        cluster: cx.cluster.clone(),
        host: identity.host.clone(),
        version,
        server: old.shard.clone().zip(identity.replica.clone()).zip(disk).map(|((shard, replica), disk)| ServerSpec {
            shard,
            replica,
            disk,
        }),
        keeper_id: identity.keeper_id,
        layout: Layout::new(&cx.clickhouse_cluster, servers, &members)?,
        settings: setup.settings.clone(),
    };

    let roles: Vec<&str> = [(Role::Server, "server"), (Role::Keeper, "keeper")]
        .into_iter()
        .filter(|(role, _)| old.has_role(*role))
        .map(|(_, name)| name)
        .collect();
    let mut tags = BTreeMap::from([
        (tags::CLUSTER, cx.cluster.to_string()),
        (tags::ROLES, roles.join("+")),
        (tags::HOST, identity.host.clone()),
        (tags::OP_LAUNCHED_BY, operation.to_string()),
        (facts::OLD_REPLICA, old.replica.clone().unwrap_or_default()),
        (facts::OLD_KEEPER, old.keeper_id.map(|id| id.to_string()).unwrap_or_default()),
        (facts::MOVES_DISK, String::new()),
        (facts::SERVES, String::new()),
    ]);
    tags.extend(spec.server.as_ref().map(|server| (tags::SHARD, server.shard.clone())));
    tags.extend(spec.server.as_ref().map(|server| (tags::REPLICA, server.replica.clone())));
    tags.extend(identity.keeper_id.map(|id| (tags::KEEPER_ID, id.to_string())));
    if let Way::MoveDisk { disk } = way {
        tags.insert(facts::MOVES_DISK, disk.clone());
    }
    Ok(LaunchRequest {
        like: model.id.clone(),
        name: identity.name.clone(),
        tags: tags.into_iter().map(|(key, value)| (key.to_owned(), value)).collect(),
        user_data: (setup.user_data)(&spec)?,
        new_data_disk: match way {
            Way::MoveDisk { .. } => false,
            Way::TakeOver | Way::Rebuild => true,
            // The disk of a server is for ClickHouse.
            Way::KeeperOnly => !model.has_role(Role::Server),
        },
        // `Launch` finds one for the version, and makes a token from the operation.
        image: None,
        idempotency_token: String::new(),
    })
}

type Steps = Vec<Box<dyn Step>>;

struct Planner<'a> {
    facts: &'a Facts,
    operation: &'a OperationId,
    policy: RemovalPolicy,
    old: Target,
    new: Target,
    identity: Identity,
    release: Release,
    lost_before: LostParts,
    /// Keeper ids of machines that earlier runs launched and that are gone.
    dead_members: BTreeSet<u32>,
}

fn add(steps: &mut Steps, step: impl Step + 'static) {
    steps.push(Box::new(step));
}

impl Planner<'_> {
    /// The same replica on a new machine, with the same disk.
    fn move_disk(&self, launch: Option<LaunchRequest>, disk: &str) -> Steps {
        let (old, new, facts) = (&self.old, &self.new, self.facts);
        let mut steps = Steps::new();
        if self.is_leaving() && facts.new.is_none() {
            // The last run may have pointed the name at a new machine, and that is gone.
            let title = format!("Point {} at the old machine, which goes on for now", facts.old.host);
            add(&mut steps, Named::new(MoveName::new(&facts.old.host, old.clone()), title));
            add(&mut steps, self.bring_back());
        }
        steps.extend(self.check_fit());
        let silence = self.cannot_be_emptied();
        let operation = self.operation.clone();
        let (policy, disk_id) = (self.policy, disk.to_owned());
        add(
            &mut steps,
            CheckDisk {
                old: facts.old.clone(),
                operation,
                policy,
                disk: disk_id,
                silence: silence.clone(),
                answers: facts.condition == Condition::Answers,
            },
        );
        if silence.is_none() {
            add(&mut steps, CanReload::new(old.clone(), self.operation));
        }
        self.launch(&mut steps, launch);
        if facts.new.as_ref().is_none_or(|n| !facts.has_disk(n, disk)) {
            // Until then the old node serves, so its absence is as short as it can be.
            steps.push(self.on_new_machine(WaitBoot::before_disk(new.clone())));
            steps.extend(self.release.prepare(new, Service::Server, false));
        }
        add(&mut steps, Mark::retiring(old.clone(), self.operation));
        let title = format!("Note on the old machine that disk {disk} moves");
        let version = self.release.version.to_string();
        let tags = [(facts::MOVES_DISK, disk.to_owned()), (NOTED, version)];
        let tags = tags.map(|(key, value)| (key.to_owned(), value)).into();
        add(&mut steps, Note { id: format!("note-disk:{disk}"), title, on: old.clone(), tags });
        if silence.is_none() {
            // Without a peer nobody waits for its parts, and they come back with the disk.
            let hand_over = self.has_peers().then(|| HandOver::before_restart(old.clone(), self.operation));
            self.empty_and_stop(&mut steps, hand_over);
        }
        if let Some(id) = facts.old.keeper_id {
            add(&mut steps, RemoveKeeper::new(id));
        }
        add(&mut steps, PowerOff::new(old.clone()));
        // The name goes before the disk, because ClickHouse starts when the disk comes. It then looks once
        // which `ON CLUSTER` statements are for a host that is itself, and skips all others for good.
        add(&mut steps, MoveName::new(&self.identity.host, new.clone()));
        steps.push(self.move_it(disk));
        if self.identity.keeper_id.is_some() {
            add(&mut steps, AddKeeper::new(new.clone()));
        }
        add(&mut steps, WaitBoot::new(new.clone()));
        self.start(&mut steps);
        add(&mut steps, WaitMissedDdl::new(new.clone()));
        add(&mut steps, self.ready());
        if self.has_peers() {
            add(&mut steps, WaitComplete::new(new.clone(), self.lost_before.clone(), COPYING));
        }
        add(&mut steps, JoinTraffic::new(new.clone()));
        add(&mut steps, Terminate::new(&facts.old, self.operation, self.policy).after_moving(disk));
        add(&mut steps, UpdateClusterLists::new().with(new.clone()));
        add(&mut steps, Finish::new(new.clone()));
        steps
    }

    /// A new replica, while the old one still serves.
    fn take_over(&self, launch: Option<LaunchRequest>) -> Steps {
        let (old, new, facts) = (&self.old, &self.new, self.facts);
        let name = &facts.old.name;
        let gate = Gate {
            old: facts.old.clone(),
            new: new.clone(),
            operation: self.operation.clone(),
            lost_before: self.lost_before.clone(),
            policy: self.policy,
        };
        let hand_over = HandOver::before_removal(old.clone(), self.operation, self.policy);
        let mut steps = Steps::new();
        if self.is_leaving() && facts.new_serves {
            // Whatever has gone wrong with the new one since, the gate finds it, and the steps up to it bring the
            // old one back. Any other step would keep it waiting.
            self.empty_and_stop(&mut steps, Some(hand_over));
            add(&mut steps, gate.clone());
            steps.extend(self.check_fit());
        } else {
            // Until the new one serves, the old one does, also when an earlier run had given it up.
            if self.is_leaving() || facts.condition == Condition::Down {
                add(&mut steps, self.bring_back());
            }
            steps.extend(self.check_fit());
            if !self.policy.accept_unknown_parts {
                add(&mut steps, CheckLog::new(&facts.old));
            }
            let title = |check: &str| {
                format!(
                    "{check} that {} can take over from {name}, whose disk is part of its machine",
                    self.identity.name
                )
            };
            if facts.new.is_none() {
                add(&mut steps, self.check_loss("check-loss", title("Check"), true));
            }
            self.launch(&mut steps, launch);
            self.install(&mut steps, self.has_new_network_disk());
            self.join_keeper(&mut steps, facts.old_member_is_up());
            self.start(&mut steps);
            self.copy(&mut steps, Some(&facts.old));
            self.serve(&mut steps);

            // Copying can take days. Until here the old one serves.
            add(&mut steps, self.check_loss("check-loss-again", title("Check again"), true));
            add(&mut steps, CanReload::new(old.clone(), self.operation));
            add(&mut steps, Mark::retiring(old.clone(), self.operation));
            self.empty_and_stop(&mut steps, Some(hand_over));
            add(&mut steps, gate.clone());
        }
        if let Some(id) = facts.old.keeper_id.filter(|_| facts.old_member_is_up()) {
            add(&mut steps, RemoveKeeper::new(id));
        }
        let terminate = Terminate::new(&facts.old, self.operation, self.policy);
        add(&mut steps, TerminateBehind { gate, terminate });
        add(&mut steps, ForgetReplica::new(&facts.old, self.operation, self.policy));
        let title = format!("Take {name} out of the lists of servers and Keeper nodes on every node");
        let left = facts.old.keeper_id.map(|_| self.left());
        let lists = UpdateClusterLists::new().with(new.clone());
        add(&mut steps, Named::again(UpdateLists::new(lists, left), title));
        add(&mut steps, Finish::new(new.clone()));
        steps
    }

    /// A new replica from the others, because the old one is lost with its data.
    fn rebuild(&self, launch: Option<LaunchRequest>) -> Steps {
        let (old, new, facts) = (&self.old, &self.new, self.facts);
        let name = &facts.old.name;
        let mut steps = self.check_fit();
        if facts.new.is_none() {
            let why = self.cannot_be_emptied().unwrap_or_else(|| format!("{name} is given up"));
            let title = format!(
                "Check what is lost with {name}, and identify every other node, before {} replaces it: {why}",
                self.identity.name
            );
            steps.push(self.while_lost(self.check_loss("check-loss", title, false)));
        }
        self.launch(&mut steps, launch);
        if facts.condition != Condition::Gone {
            // From here on nobody waits for its answer.
            add(&mut steps, Mark::retiring(old.clone(), self.operation));
        }
        self.install(&mut steps, self.has_new_network_disk());
        self.join_keeper(&mut steps, facts.old_member_is_up());
        if let Some(id) = facts.old.keeper_id.filter(|_| facts.old_member_is_up()) {
            add(&mut steps, RemoveKeeper::new(id));
        }
        self.start(&mut steps);

        // The new machine took minutes to come. So everything is looked at again.
        let title = format!("Check again that {name} is lost, what is lost with it, and who every other node is");
        steps.push(self.while_lost(self.check_loss("check-loss-again", title, false)));
        if facts.condition != Condition::Gone {
            // Should it come back at the last moment, no client finds it.
            steps.push(self.while_lost(LeaveTraffic::new(old.clone(), self.operation)));
            steps.push(self.while_lost(Terminate::new(&facts.old, self.operation, self.policy)));
        }
        // Before the new replica gets its tables: it would take over the work that waits for the lost one.
        add(&mut steps, ForgetReplica::new(&facts.old, self.operation, self.policy));
        self.copy(&mut steps, None);
        self.serve(&mut steps);
        add(&mut steps, Finish::new(new.clone()));
        steps
    }

    /// A new Keeper member. Its data comes from the others.
    fn keeper_only(&self, launch: Option<LaunchRequest>) -> Steps {
        let (old, new, facts) = (&self.old, &self.new, self.facts);
        let mut steps = self.check_fit();
        let title = format!("Check that a new Keeper node {} can replace {}", self.identity.name, facts.old.name);
        add(&mut steps, self.check_loss("check-loss", title, true));
        self.launch(&mut steps, launch);
        if facts.condition != Condition::Gone {
            add(&mut steps, Mark::retiring(old.clone(), self.operation));
        }
        self.install(&mut steps, false);
        let old_is_up = facts.old_member_is_up();
        self.join_keeper(&mut steps, old_is_up);
        if let Some(id) = facts.old.keeper_id.filter(|_| old_is_up) {
            add(&mut steps, RemoveKeeper::new(id));
        }
        if facts.condition != Condition::Gone {
            add(&mut steps, Terminate::new(&facts.old, self.operation, self.policy));
        }
        add(&mut steps, UpdateLists::new(UpdateClusterLists::new(), [Change::Joined(new.clone()), self.left()]));
        add(&mut steps, Finish::new(new.clone()));
        steps
    }

    /// For the servers that have a list of Keeper nodes which keephouse did not write.
    fn left(&self) -> Change {
        Change::Left(Box::new(self.facts.old.clone()))
    }

    /// An earlier run has begun to take the old server out of service. `bring_back` ends that.
    fn is_leaving(&self) -> bool {
        let old = &self.facts.old;
        let can_return = matches!(self.facts.condition, Condition::Answers | Condition::LockedOut | Condition::Drained);
        can_return && old.phase == Phase::Retiring && self.operation.owns(old)
    }

    fn bring_back(&self) -> BringBack {
        BringBack { old: self.facts.old.clone(), operation: self.operation.clone() }
    }

    /// The step gives the old server back to its clients when it does not succeed.
    fn or_back(&self, step: impl Step + 'static) -> Box<dyn Step> {
        let limit = step.timeout();
        Box::new(OrBack::new(step, limit, &self.facts.old, self.operation))
    }

    /// The step refuses, and gives the old server back to its clients, when that turns out to be alive.
    fn while_lost(&self, step: impl Step + 'static) -> Box<dyn Step> {
        Box::new(WhileLost::new(step, &self.facts.old, self.operation))
    }

    /// A step that waits for the new machine. As long as that holds nothing, the operator may throw it away.
    fn on_new_machine(&self, step: impl Step + 'static) -> Box<dyn Step> {
        if self.facts.new.as_ref().is_some_and(|new| self.facts.is_known(new)) {
            return Box::new(step);
        }
        let advice = |error: &Error, id: &str| {
            let is_unclear = !matches!(error, Error::Refused(_) | Error::Halted { .. } | Error::Locked(_));
            is_unclear.then(|| {
                Refusal::new("new-machine-stuck", brief(error)).with_fix(format!(
                    "If machine {id} does not answer, look at its console output at the provider. It is the new one \
                     and holds nothing yet, so you can also terminate it. Then run the command again"
                ))
            })
        };
        Box::new(Advised { step: Box::new(step), new: self.new.clone(), advice: Box::new(advice) })
    }

    fn move_it(&self, disk: &str) -> Box<dyn Step> {
        let step = Box::new(MoveDisk::new(disk, self.old.clone(), self.new.clone()));
        let (gone, old, name) = (format!("disk {disk}"), self.facts.old.id.clone(), self.facts.old.name.clone());
        let advice = move |error: &Error, id: &str| {
            let is_gone = matches!(error, Error::NotFound(what) if *what == gone);
            is_gone.then(|| {
                Refusal::new("disk-lost", format!("{gone} does not exist any more, and it had the data of {name}"))
                    .with_fix(format!(
                        "Look for it at the provider. If it is lost, terminate the new machine {id}, which holds \
                         nothing, and {old} if that is still there. Then run the command again: it builds a new \
                         replica from the others"
                    ))
            })
        };
        Box::new(Advised { step, new: self.new.clone(), advice: Box::new(advice) })
    }

    /// The cluster has to be healthy but for the old node, and nothing may be left of machines that earlier
    /// runs launched and that died.
    fn check_fit(&self) -> Steps {
        let facts = self.facts;
        let old = facts.old.keeper_id.filter(|_| facts.condition == Condition::Gone);
        let gone = old.into_iter().chain(self.dead_members.iter().copied());
        let mut steps = Steps::new();
        let fit = CheckFit::without(self.operation, &self.old).with_leaving(gone);
        // When another node has failed since the old server was closed, the cluster needs that one again.
        steps.push(if self.is_leaving() { self.or_back(fit) } else { Box::new(fit) });
        for member in &self.dead_members {
            add(&mut steps, RemoveKeeper::new(*member));
        }
        for lost in facts.leftovers() {
            if lost.replica != facts.old.replica {
                add(&mut steps, ForgetReplica::new(lost, self.operation, self.policy));
            }
        }
        steps
    }

    fn check_loss(&self, id: &'static str, title: String, hands_over: bool) -> CheckLoss {
        CheckLoss {
            id,
            title,
            old: self.facts.old.clone(),
            operation: self.operation.clone(),
            policy: self.policy,
            hands_over,
        }
    }

    fn launch(&self, steps: &mut Steps, request: Option<LaunchRequest>) {
        if let Some(request) = request {
            let launch = Launch::new(request, Some(self.facts.old.id.clone()), self.operation);
            add(steps, launch.with_version(self.release.version));
        }
    }

    /// The new machine gets its name and installs itself.
    fn install(&self, steps: &mut Steps, format_new_disk: bool) {
        steps.push(self.on_new_machine(MoveName::new(&self.identity.host, self.new.clone())));
        let boot = if format_new_disk {
            WaitBoot::with_new_disk(self.new.clone(), self.operation)
        } else {
            WaitBoot::new(self.new.clone())
        };
        steps.push(self.on_new_machine(boot));
        // Once it serves, nobody starts it again for a file.
        if !self.facts.new_serves {
            steps.extend(self.release.prepare(&self.new, service_of(&self.facts.old), true));
        }
    }

    fn start(&self, steps: &mut Steps) {
        add(steps, StartService::new(self.new.clone(), Service::Server));
        steps.extend(self.release.proof(&self.new));
    }

    /// An older version may have come up on data that it cannot read, and still look healthy.
    fn ready(&self) -> WaitReady {
        WaitReady::new(self.new.clone(), READY).with_version(self.release.version.to_string())
    }

    /// The new server has everything, so it gets clients. The next run has to know that.
    fn serve(&self, steps: &mut Steps) {
        let name = self.new.name();
        add(steps, self.ready());
        add(steps, JoinTraffic::new(self.new.clone()));
        let title = format!("Note that {name} has everything and serves");
        let tags = BTreeMap::from([(facts::SERVES.to_owned(), self.operation.to_string())]);
        add(steps, Note { id: format!("note-serves:{name}"), title, on: self.new.clone(), tags });
    }

    /// A live member goes after the new one has come. A dead one goes first: with it the new ensemble would
    /// need more members than it has.
    fn join_keeper(&self, steps: &mut Steps, old_is_up: bool) {
        if let Some(id) = self.facts.old.keeper_id.filter(|_| !old_is_up) {
            add(steps, RemoveKeeper::new(id));
        }
        if self.identity.keeper_id.is_some() {
            add(steps, AddKeeper::new(self.new.clone()));
        }
    }

    /// Everything that takes a server down in order.
    fn empty_and_stop(&self, steps: &mut Steps, hand_over: Option<HandOver>) {
        let (old, operation) = (&self.old, self.operation);
        // Without another server nobody can take the clients, and the step would wait for one.
        if hand_over.is_some() || !self.is_only_server() {
            steps.push(self.or_back(LeaveTraffic::new(old.clone(), operation)));
        }
        steps.push(self.or_back(CloseListeners::new(old.clone(), operation)));
        steps.push(self.or_back(WaitQuiet::new(old.clone(), operation, QUIET)));
        steps.push(self.or_back(Flush::before_removal(old.clone(), operation, &self.policy)));
        let mut stop = StopService::new(old.clone(), Service::Server, operation).before_removal(self.policy);
        if let Some(hand_over) = hand_over {
            steps.push(Box::new(OrBack::new(hand_over, LAST_PARTS, &self.facts.old, operation)));
            stop = stop.after_hand_over();
        }
        steps.push(self.or_back(stop));
    }

    /// Give the new replica its tables and its data, and tell every node about it.
    fn copy(&self, steps: &mut Steps, old: Option<&Node>) {
        let new = &self.new;
        let mut changes = Vec::new();
        if self.identity.keeper_id.is_some() {
            changes.push(Change::Joined(new.clone()));
        }
        // A member that is up leaves later, unless the old server is lost.
        if self.facts.old.keeper_id.is_some() && old.is_none() {
            changes.push(self.left());
        }
        let lists = UpdateLists::new(UpdateClusterLists::new().with(new.clone()), changes);
        let Some(from) = old.or(self.facts.source()) else {
            // It had everything before the last other replica went.
            add(steps, lists);
            return;
        };
        let complete = || WaitComplete::new(new.clone(), self.lost_before.clone(), COPYING);
        add(steps, CopySchema::new(from, new.clone()));
        add(steps, complete());
        add(steps, lists);
        // Until now `ON CLUSTER` statements passed the new server by.
        add(steps, WaitDdl::new(new.clone()));
        let title = format!("Create on {} what was added to {} in the meantime", new.name(), from.name);
        add(steps, Named::again(CopySchema::new(from, new.clone()), title));
        add(steps, Named::again(complete(), format!("Wait until {} has the data of that too", new.name())));
    }

    fn has_peers(&self) -> bool {
        self.facts.source().is_some()
    }

    /// Apart from the machine that this operation launched.
    fn is_only_server(&self) -> bool {
        let mut servers = self.facts.topology.with_role(Role::Server);
        servers.all(|n| n.id == self.facts.old.id || self.operation.owns(n))
    }

    fn has_new_network_disk(&self) -> bool {
        let model = self.facts.new.as_ref().or(self.facts.model().ok());
        model.is_some_and(|n| matches!(facts::new_disk(n), Ok(Disk::New)))
    }

    /// Why the old node goes without being emptied first.
    fn cannot_be_emptied(&self) -> Option<String> {
        let name = &self.facts.old.name;
        match self.facts.condition {
            Condition::Answers | Condition::LockedOut | Condition::Drained => None,
            Condition::Down => Some(format!("ClickHouse on {name} is down")),
            Condition::Silent => Some(format!("{name} does not answer")),
            Condition::Off => Some(format!("the machine of {name} is off")),
            Condition::Gone => Some(format!("the machine of {name} is gone")),
        }
    }

    /// What somebody might expect, and what may surprise.
    fn will_not(&self, way: &Way) -> Vec<String> {
        let (old, new, facts) = (&self.facts.old, &self.identity, self.facts);
        let name = &old.name;
        let shard = old.shard.as_deref().unwrap_or("-");
        let mut will_not = vec!["Take a second node out of service".to_owned()];
        match way {
            Way::MoveDisk { disk } => {
                will_not.push(format!("Destroy the old machine before the new one serves with disk {disk}"));
                will_not.push(format!("Repair disk {disk}. It moves as it is"));
                if self.cannot_be_emptied().is_some() {
                    will_not.push(format!("Save rows that {name} had only in memory, such as asynchronous inserts"));
                }
                if !self.has_peers() {
                    will_not.push(format!("Keep shard {shard} available. It has no other replica that answers"));
                }
                if new.keeper_id.is_some() {
                    will_not.push(
                        "Keep all Keeper members in service. The new one can join only after the old one has left"
                            .into(),
                    );
                }
            }
            Way::TakeOver => {
                will_not.push(format!("Destroy {name} before {} has every data part that {name} had", new.name));
                will_not.push(self.new_name());
            }
            Way::Rebuild => {
                will_not.push(format!("Bring back anything that only {name} had"));
                will_not.push(format!("Use a disk that {name} may have left behind. Look for it at the provider"));
                will_not.push(self.new_name());
            }
            Way::KeeperOnly => will_not.push(self.new_name()),
        }
        if matches!(way, Way::TakeOver | Way::Rebuild) {
            will_not
                .push("Hold back CREATE, ALTER and DROP statements of others. Wait with them until it is done".into());
        }
        if new.keeper_id.is_some() {
            will_not.push("Leave Keeper without a majority".into());
        }
        if let (Some(from), Some(to)) = (&old.zone, facts.model().ok().and_then(|n| n.zone.as_ref()))
            && from != to
            && facts.new.is_none()
        {
            will_not.push(format!("Stay in {from}. The new machine is made in {to}"));
        }
        will_not.extend(self.release.will_not());
        will_not.push(format!("Copy settings, certificates or users that somebody put into files on {name} by hand"));
        will_not
    }

    fn new_name(&self) -> String {
        let (old, new) = (&self.facts.old, &self.identity);
        format!("Keep the name {}. Whoever uses {} directly needs {}", old.name, old.host, new.host)
    }
}
