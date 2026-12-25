//! `kh restart` and `kh upgrade`: one node at a time, so that the cluster goes on serving.
//!
//! [`restart`], [`upgrade`] and [`finish_upgrade`] look at the live cluster, refuse what is not safe, and
//! return the plan for what is left to do. Nodes that are done already are not in it, so the same command
//! goes on after an interruption. Call them with the lock held, on the context that
//! [`crate::begin::begin`] returns, and give `begin` the constant and the subject that belong to the
//! request:
//!
//! ```no_run
//! # use keephouse_core::plan::OpCx;
//! # use keephouse_core::Result;
//! # use keephouse_ops::begin::{MigrationLock, begin};
//! # use keephouse_ops::observe::Service;
//! # use keephouse_ops::roll::{UPGRADE, Upgrade, resolve, upgrade};
//! # async fn example(cx: OpCx, migrations: &'static dyn MigrationLock) -> Result<()> {
//! // Once: the plan and every later run have to mean the same version.
//! let version = resolve(&cx, Service::Server, "26.8").await?;
//! let request = Upgrade { service: Service::Server, version, downgrade: false, accept_outage: false };
//! let begun = begin(cx, UPGRADE, &request.subject(), "host 1", migrations).await?;
//! match upgrade(&begun.cx, &begun.operation, &request).await {
//!     Ok(plan) => begun.execute(&plan).await,
//!     Err(refused) => {
//!         begun.release().await;
//!         Err(refused)
//!     }
//! }
//! # }
//! ```
//!
//! ## After an interruption
//!
//! A run that was killed can leave a node down or without clients. The next run brings that node back in
//! any case. When something speaks against going on with the others, the plan says so in its first
//! `will_not` line, and its last step stops with the reasons. Otherwise the reasons are an error at once.
//!
//! ## An upgrade has two halves
//!
//! While servers of two versions share tables, the new ones must not write what the old ones cannot
//! read. So [`upgrade`] first puts a file with ClickHouse's `compatibility` setting on every server, and
//! leaves it there. Until it goes, the old version can be installed again. [`finish_upgrade`] removes it
//! and restarts the servers once more; after that there is no way back.
//!
//! Keeper is upgraded by a run of its own, after the servers. On a machine that has both, the packages of
//! the server bring the new Keeper along, and it starts to run with the next start of
//! `clickhouse-keeper`.

mod blockers;
mod empty;
pub(crate) mod keeper;
mod packages;
mod permit;
pub(crate) mod pin;
mod survey;
mod tables;
#[cfg(test)]
mod tests;
mod trial;
mod unfinished;
mod upgrade;
pub(crate) mod views;

use std::fmt::Write as _;
use std::time::Duration;

use keephouse_bootstrap::Version;
use keephouse_core::exec::Script;
use keephouse_core::plan::{OpCx, Plan, Step};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Refusal, Result, Role, Topology};
use keephouse_server::system;
use tokio::time::{Instant, sleep};

use self::empty::{BeforeStop, HowItStopped, LastLook, Patient};
use self::permit::permit;
use self::survey::{Survey, survey};
use self::tables::HasTables;
use self::trial::{PinFile, Trial};
use self::unfinished::{NoteFirst, progress};
pub use self::upgrade::{finish_upgrade, resolve, upgrade};
use self::views::PauseViews;
use crate::begin::OperationId;
use crate::observe::{Service, ensemble, keeps_rows_alone, shard_peers};
use crate::steps::{
    CanReload, CheckFit, CloseListeners, Flush, HandOver, JoinTraffic, LeaveTraffic, Mark, MoveLeadership,
    StartService, StopService, Target, WaitQuiet, WaitReady,
};

/// The kind of a restart, for [`crate::begin::begin`].
pub const RESTART: &str = "restart";
/// The kind of an upgrade.
pub const UPGRADE: &str = "upgrade";
/// The kind of the second half of an upgrade.
pub const FINISH_UPGRADE: &str = "finish-upgrade";
/// The subject of the second half of an upgrade.
pub const FINISH_UPGRADE_SUBJECT: &str = "servers";

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
/// How long queries may take to end before a server gets its clients back.
const QUERIES: Duration = Duration::from_secs(30 * 60);
/// For a server that loads large tables or fetches what it missed.
const READY: Duration = Duration::from_secs(60 * 60);

/// Stop and start a service on every node that has it, or on one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Restart {
    pub service: Service,
    /// Name or id. `None` is every node.
    pub node: Option<String>,
    /// Go on although some rows cannot be read meanwhile, because no other server has them.
    pub accept_outage: bool,
}

impl Restart {
    /// The subject for [`crate::begin::begin`].
    #[must_use]
    pub fn subject(&self) -> String {
        match &self.node {
            Some(node) => format!("{} {node}", word(self.service)),
            None => word(self.service).to_owned(),
        }
    }
}

/// Put another version on every node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Upgrade {
    pub service: Service,
    /// From [`resolve`].
    pub version: Version,
    /// The operator has asked by name to go back to an older version.
    pub downgrade: bool,
    /// See [`Restart::accept_outage`].
    pub accept_outage: bool,
}

impl Upgrade {
    /// The subject for [`crate::begin::begin`].
    #[must_use]
    pub fn subject(&self) -> String {
        let way = if self.downgrade { "back to" } else { "to" };
        format!("{} {way} {}", word(self.service), self.version)
    }
}

fn word(service: Service) -> &'static str {
    match service {
        Service::Server => "servers",
        Service::Keeper => "keeper",
    }
}

fn boxed(step: impl Step + 'static) -> Box<dyn Step> {
    Box::new(step)
}

/// What a script prints. A script that fails is an error.
pub(crate) async fn said(cx: &OpCx, node: &Node, script: &Script) -> Result<String> {
    let output = cx.exec.run(node, script).await?;
    if output.success() && !output.truncated {
        return Ok(output.stdout);
    }
    let stderr = format!("{}: {}", script.label, output.stderr.trim());
    Err(Error::Exec { node: node.name.clone(), status: output.status.to_string(), stderr })
}

/// Look every two seconds until `look` finds what it wants. Before that it says what is missing. An
/// error may pass.
pub(crate) async fn wait_until<T, Fut>(what: &str, patience: Duration, look: impl Fn() -> Fut) -> Result<T>
where
    Fut: Future<Output = Result<std::result::Result<T, String>>>,
{
    let deadline = Instant::now() + patience;
    loop {
        let missing = match look().await {
            Ok(Ok(found)) => return Ok(found),
            Ok(Err(missing)) => missing,
            Err(error) => brief(error),
        };
        if Instant::now() >= deadline {
            return Err(Error::Timeout { what: format!("{what}; last seen: {missing}"), after: patience });
        }
        sleep(2 * SECOND).await;
    }
}

pub(crate) fn line(version: Version) -> (u32, u32) {
    let text = version.line();
    let (major, minor) = text.split_once('.').unwrap_or_default();
    (major.parse().unwrap_or_default(), minor.parse().unwrap_or_default())
}

/// The running nodes with a service. A machine that is off is the business of `CheckFit`, and of
/// [`machines_off`].
fn nodes_with(topology: &Topology, service: Service) -> Vec<&Node> {
    topology.with_role(service.role()).filter(|n| n.state == NodeState::Running).collect()
}

/// One shard after the other. A node that an interrupted run has taken out of service comes first: it is
/// the one that is missing.
fn in_order<'a>(mut surveys: Vec<&'a Survey>, operation: &OperationId) -> Vec<&'a Survey> {
    surveys.sort_by_key(|s| (!operation.owns(&s.node), s.node.shard.clone(), s.node.name.clone()));
    surveys
}

/// Followers first, so that the leadership moves once and not at every member.
async fn leader_last<'a>(
    cx: &OpCx,
    topology: &Topology,
    surveys: Vec<&'a Survey>,
    operation: &OperationId,
) -> Result<Vec<&'a Survey>> {
    let mut surveys = in_order(surveys, operation);
    let leader = ensemble(cx, topology).await?.leader;
    surveys.sort_by_key(|s| (!operation.owns(&s.node), s.node.keeper_id == Some(leader)));
    Ok(surveys)
}

/// Refuses when the next start runs another version than now. Nobody has prepared the cluster for a newer one, and an
/// older one cannot read all that is there. It may be one that keephouse does not know at all.
fn refuse_other_start(survey: &Survey, service: Service) -> Option<Refusal> {
    let running = survey.running.filter(|running| survey.binary() != Some(*running))?;
    let (name, unit) = (&survey.node.name, service.unit());
    let reason = match survey.fact("binary") {
        Some(binary) => format!("{unit} on {name} runs {running}, and would start again as {binary}"),
        None => format!("{unit} on {name} runs {running}, and nobody knows which version would start again there"),
    };
    let fix = match survey.binary().filter(|binary| *binary > running) {
        Some(binary) => {
            let only = if service == Service::Keeper { " --keeper" } else { "" };
            format!("That is an upgrade: use `kh upgrade {binary}{only}`, which prepares the cluster for it")
        }
        None => format!("Install the packages of ClickHouse {running} there again"),
    };
    Some(Refusal::new("version-changed", reason).with_fix(fix))
}

/// Nobody can ask a machine that is off which version and which pins it has. When all others are through, nothing else
/// in the plan would look at the cluster, and the plan would say that all is done.
fn unseen(topology: &Topology, roles: &[Role], operation: &OperationId) -> Vec<Refusal> {
    let off = topology.live().filter(|n| n.state != NodeState::Running && !operation.owns(n));
    let off = off.filter(|n| roles.iter().any(|role| n.has_role(*role)));
    let refuse = |n: &Node| {
        let reason = format!("the machine of {} is {:?}, so nobody knows which version it has", n.name, n.state);
        Refusal::new("node-not-running", reason).with_fix("Start it, or remove the node first")
    };
    off.map(refuse).collect()
}

/// `CheckFit` excuses the nodes of this operation. One whose machine is off is no part of the plan
/// either, so without this the next replica of its shard would go down.
fn machines_off(topology: &Topology, operation: &OperationId) -> Vec<Refusal> {
    let off = topology.live().filter(|n| operation.owns(n) && n.state != NodeState::Running);
    let refuse = |n: &Node| {
        let reason =
            format!("an earlier run of this command worked on {}, and its machine is {:?} now", n.name, n.state);
        Refusal::new("node-not-running", reason).with_fix("Start it, or replace the node first")
    };
    off.map(refuse).collect()
}

/// A look that fails speaks against the operation like what it could have found. It must not end the
/// run: a node that is down has to come back all the same.
fn or_why(found: Result<Vec<Refusal>>) -> Vec<Refusal> {
    match found {
        Ok(refusals) | Err(Error::Refused(refusals)) => refusals,
        Err(error) => {
            let refusal = Refusal::new("cluster-unknown", format!("a look at the cluster failed: {}", brief(error)));
            vec![refusal.with_fix("Repair that, then run the command again")]
        }
    }
}

/// Why these servers should not be restarted now, whatever it is for.
async fn before_restart(cx: &OpCx, topology: &Topology, surveys: &[&Survey], accept_outage: bool) -> Vec<Refusal> {
    let mut refusals = Vec::new();
    for survey in surveys.iter().filter(|s| s.running.is_some()) {
        let lacking = tables::lacking(cx, topology, &survey.node).await;
        refusals.extend(or_why(lacking.map(|refusal| refusal.into_iter().collect())));
    }
    if !accept_outage {
        refusals.extend(or_why(outage(cx, topology, surveys).await));
    }
    refusals
}

/// Rows that nobody can read while this server is away.
async fn outage(cx: &OpCx, topology: &Topology, surveys: &[&Survey]) -> Result<Vec<Refusal>> {
    let mut refusals = Vec::new();
    for Survey { node, running, .. } in surveys {
        let name = &node.name;
        if shard_peers(topology, node).is_empty() {
            let reason =
                format!("{name} is the only server of its shard, so nobody can read or write the shard meanwhile");
            refusals.push(
                Refusal::new("only-replica", reason)
                    .with_fix("Add a replica first, or accept the outage with --accept-outage"),
            );
        } else if running.is_some() {
            let tables = system::tables(cx.sql.as_ref(), node).await?;
            let alone: Vec<_> =
                tables.iter().filter(|t| keeps_rows_alone(t)).map(|t| format!("{}.{}", t.database, t.name)).collect();
            if !alone.is_empty() {
                let shown = alone.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
                let reason = format!(
                    "{} tables on {name} do not replicate, so nobody can read them meanwhile: {shown}",
                    alone.len()
                );
                refusals.push(
                    Refusal::new("unreplicated-data", reason)
                        .with_fix("Replicate them, or accept the outage with --accept-outage"),
                );
            }
        }
    }
    Ok(refusals)
}

/// What an operation does to one server between its stop and its return.
#[derive(Default)]
struct Turn {
    while_stopped: Vec<Box<dyn Step>>,
    after_start: Vec<Box<dyn Step>>,
    at_the_end: Vec<Box<dyn Step>>,
    version: Option<Version>,
}

fn server_turn(operation: &OperationId, topology: &Topology, node: &Node, turn: Turn) -> Vec<Box<dyn Step>> {
    let target = &Target::of(node);
    let has_peers = !shard_peers(topology, node).is_empty();
    // Without its only server nobody can tell about the cluster, so that one has to be fit itself. Once it
    // has the mark, it is left out as well.
    let is_lone = topology.with_role(Role::Server).count() == 1;
    let fit = || if is_lone { CheckFit::all(operation) } else { CheckFit::without(operation, target) };
    let flush = || Flush::new(target.clone(), operation);
    let hand_over = || HandOver::before_restart(target.clone(), operation);
    let quiet = || WaitQuiet::new(target.clone(), operation, QUERIES);
    let close = || CloseListeners::new(target.clone(), operation);

    let mut again = vec![boxed(close()), boxed(quiet()), boxed(flush())];
    let mut steps = Vec::new();
    if !is_lone {
        again.insert(0, boxed(fit()));
    }
    if !is_lone || !operation.owns(node) {
        steps.push(BeforeStop::check(target, Service::Server, operation, fit()));
    }
    steps.push(BeforeStop::check(target, Service::Server, operation, HasTables::new(target)));
    steps.push(BeforeStop::check(target, Service::Server, operation, CanReload::new(target.clone(), operation)));
    steps.extend([
        Patient::boxed(boxed(Mark::working(target.clone(), operation))),
        BeforeStop::drain(target, operation, LeaveTraffic::new(target.clone(), operation)),
        BeforeStop::drain(target, operation, close()),
        BeforeStop::drain(target, operation, PauseViews::new(target, operation)),
        BeforeStop::drain(target, operation, quiet()),
        BeforeStop::drain(target, operation, flush()),
    ]);
    if has_peers {
        again.push(boxed(HasTables::new(target)));
        again.push(boxed(hand_over()));
        steps.push(BeforeStop::drain(target, operation, hand_over()));
    }
    let last_look = LastLook { id: format!("last-look:{}", target.name()), target: target.clone(), steps: again };
    steps.push(BeforeStop::drain(target, operation, last_look));
    steps.push(BeforeStop::stop(target, operation, (!is_lone).then(fit)));
    let mut way_back = vec![boxed(HowItStopped::new(target, operation))];
    way_back.extend(turn.while_stopped);
    way_back.push(boxed(StartService::new(target.clone(), Service::Server)));
    way_back.extend(turn.after_start);
    let ready = WaitReady::new(target.clone(), READY);
    way_back.push(boxed(match turn.version {
        Some(version) => ready.with_version(version.to_string()),
        None => ready,
    }));
    way_back.push(boxed(JoinTraffic::new(target.clone())));
    way_back.extend(turn.at_the_end);
    way_back.push(boxed(Mark::finished(target.clone())));
    steps.extend(way_back.into_iter().map(Patient::boxed));
    steps
}

/// The server on the same machine keeps running, and finds another member by itself.
fn keeper_turn(operation: &OperationId, node: &Node, turn: Turn) -> Vec<Box<dyn Step>> {
    let target = &Target::of(node);
    let mut steps = vec![
        BeforeStop::check(target, Service::Keeper, operation, CheckFit::without(operation, target)),
        BeforeStop::check(target, Service::Keeper, operation, MoveLeadership::new(target.clone())),
    ];
    let mut stop_and_start = vec![
        boxed(Mark::working(target.clone(), operation)),
        boxed(StopService::new(target.clone(), Service::Keeper, operation)),
    ];
    stop_and_start.extend(turn.while_stopped);
    stop_and_start.push(boxed(StartService::new(target.clone(), Service::Keeper)));
    stop_and_start.extend(turn.after_start);
    stop_and_start.push(boxed(WaitReady::new(target.clone(), READY)));
    stop_and_start.extend(turn.at_the_end);
    stop_and_start.push(boxed(Mark::finished(target.clone())));
    steps.extend(stop_and_start.into_iter().map(Patient::boxed));
    steps
}

/// Plan the restart of one node or of all, one at a time.
///
/// A run that stopped half way is continued for a day, also when it left no mark: nodes that it has
/// restarted are left alone, unless their configuration has changed since.
///
/// # Errors
/// [`Error::Refused`] when a restart would lose rows, cut off a shard or start another version, and
/// [`Error::NotFound`] when there is no such node.
pub async fn restart(cx: &OpCx, operation: &OperationId, request: &Restart) -> Result<Plan> {
    let service = request.service;
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let mut nodes = nodes_with(&topology, service);
    if let Some(name) = &request.node {
        nodes.retain(|node| node.name == *name || node.id.as_str() == name);
    }
    if nodes.is_empty() {
        let name = request.node.as_deref().unwrap_or("any node");
        return Err(Error::NotFound(format!("a running machine of `{name}` with {}", service.unit())));
    }
    let (surveys, mut refusals) = survey(cx, &nodes, service).await;
    refusals.extend(machines_off(&topology, operation));
    refusals.extend(surveys.iter().flat_map(|s| s.refusals(service, operation)));
    refusals.extend(surveys.iter().filter_map(|s| refuse_other_start(s, service)));
    let progress = progress(&surveys, operation);
    let (done, left): (Vec<_>, Vec<_>) = surveys.iter().partition(|s| progress.done.contains(&&s.node));
    if service == Service::Server {
        refusals.extend(before_restart(cx, &topology, &left, request.accept_outage).await);
    }
    let permit = permit(operation, service, left, refusals)?;

    let mut will_not: Vec<_> = permit.will_not.into_iter().collect();
    will_not.extend(left_alone(service));
    let mut steps = Vec::new();
    let turn = |s: &Survey| {
        let target = &Target::of(&s.node);
        let note = NoteFirst::new(target, service, operation, &progress.first);
        let note = (progress.first != *operation).then(|| BeforeStop::check(target, service, operation, note));
        let turn = match service {
            Service::Server => server_turn(operation, &topology, &s.node, Turn::default()),
            Service::Keeper => keeper_turn(operation, &s.node, Turn::default()),
        };
        note.into_iter().chain(turn)
    };
    if service == Service::Server {
        let left = in_order(permit.left, operation);
        for survey in &left {
            // Another version is refused above. A server that is down has only its binary to go by.
            if let Some(version) = survey.binary() {
                let trial = Trial::new(&Target::of(&survey.node), version, profile(survey)?, PinFile::Keep);
                steps.push(BeforeStop::check(&Target::of(&survey.node), service, operation, trial));
            }
        }
        steps.extend(left.iter().flat_map(|s| turn(s)));
        will_not.extend(views::told(cx, &left, left.iter().filter_map(|s| s.binary()).min()).await);
        will_not.extend(cut_off(&topology, &surveys));
    } else {
        let left = leader_last(cx, &topology, permit.left, operation).await?;
        steps.extend(left.iter().flat_map(|s| turn(s)));
    }
    steps.extend(permit.rest);

    will_not.extend(done.iter().map(|s| {
        let name = &s.node.name;
        // This very run has stopped it, and stops no service twice.
        let again = if s.fact("changed").is_some() {
            ". Its configuration has changed since: restart it afterwards"
        } else {
            ""
        };
        format!(
            "Restart {name} again. An earlier run of this command did that, and stopped before it was through{again}"
        )
    }));
    will_not.extend(pin_left(&surveys));
    Ok(Plan { operation: operation.to_string(), steps, will_not })
}

/// What a rolling stop leaves alone, whatever it is for. The CLI puts "It will not:" before the list.
fn left_alone(service: Service) -> Vec<String> {
    let lines: &[&str] = match service {
        Service::Server => &[
            "Take two servers out of service at the same time",
            "Cancel a query or the refresh of a view. When some still run after 30 minutes, their server gets its \
             clients back and the command stops there",
            "Stop Keeper, also where it runs beside a server",
            "Pause tables that read from Kafka, RabbitMQ, NATS or S3Queue. They go on where they had committed, and may \
             read some messages twice",
        ],
        Service::Keeper => &[
            "Take two Keeper members out of service at the same time",
            "Restart a ClickHouse server. They connect to another Keeper member by themselves",
        ],
    };
    lines.iter().map(|line| (*line).to_owned()).collect()
}

/// Other servers do not ask the load balancer, and their queries can come until the end. ClickHouse that waits for its
/// queries still turns away one that comes after the signal on a connection that was open before.
fn cut_off(topology: &Topology, surveys: &[Survey]) -> Option<String> {
    let waits = |s: &&Survey| matches!(s.fact("waits-for-queries"), Some("1" | "true"));
    let names: Vec<_> = surveys.iter().filter(|s| !waits(s)).map(|s| s.node.name.as_str()).collect();
    let mut line =
        "Wait for a query that another server sends in the moment of the stop. Such a query can fail once, and works \
                    when it is sent again"
            .to_owned();
    if !names.is_empty() {
        let names = names.join(", ");
        let _ = write!(line, ". It is likely for {names}, where `shutdown_wait_unfinished_queries` is not 1");
    }
    (topology.with_role(Role::Server).count() > 1).then_some(line)
}

fn pin_left(surveys: &[Survey]) -> Option<String> {
    let (major, minor) = surveys.iter().filter_map(Survey::pin).min()?;
    Some(format!(
        "Remove the compatibility pin for {major}.{minor} that an upgrade has left. `kh upgrade --finish` does that when you \
         do not need the way back any more"
    ))
}

/// The profile that tables take their settings from. It becomes the name of an XML element.
fn profile(survey: &Survey) -> Result<&str> {
    let name = survey.fact("profile").unwrap_or("default");
    let plain = |c: char| c.is_ascii_alphanumeric() || "_-.".contains(c);
    if name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') && name.chars().all(plain) {
        return Ok(name);
    }
    let reason = format!("the default profile of {} has the name `{name}`", survey.node.name);
    Err(Refusal::new("profile-name", reason).with_fix("Use a name of letters, digits, `_`, `-` and `.`").into())
}
