//! Machines, their disks, tags and names.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_bootstrap::{Progress, Version, format_permit, progress_script, resume_script};
use keephouse_core::cloud::{LaunchRequest, NameUpdate};
use keephouse_core::event::Event;
use keephouse_core::exec::Script;
use keephouse_core::guard::{RemovalPermit, RemovalPolicy, permit_removal};
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{DiskKind, Error, Node, NodeState, Phase, Refusal, Result, Role, Topology, tags};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, sleep, timeout};

use super::{
    MINUTE, SECOND, StopService, Target, done_when, halt, patiently, ready_unless, refusals_of, still_ours, until,
};
use crate::begin::OperationId;
use crate::observe::{
    Activity, PATIENCE, Service, Sign, confirm_target, ensemble, find_or_gone, has_moved, is_unknown, observe_removal,
    only_heard, or_late, service_state, sign_of_life,
};
use crate::version::NOTED;

/// Whether the step with this id puts the operation's id on a machine. The provider may show that only
/// some time later.
pub(crate) fn leaves_id(step: &str) -> bool {
    ["launch:", "mark-working:", "mark-retiring:"].iter().any(|start| step.starts_with(start))
}

/// Writes on a machine what the operation is doing with it. This is how the operation is found again
/// after a crash, so mark a machine before touching it.
pub struct Mark {
    id: String,
    target: Target,
    phase: Phase,
    operation: Option<OperationId>,
}

impl Mark {
    /// In service, and being worked on.
    #[must_use]
    pub fn working(target: Target, operation: &OperationId) -> Self {
        Self::new("mark-working", target, Phase::Active, Some(operation))
    }

    /// About to be removed.
    #[must_use]
    pub fn retiring(target: Target, operation: &OperationId) -> Self {
        Self::new("mark-retiring", target, Phase::Retiring, Some(operation))
    }

    /// In service, and nobody works on it. The last step for every machine that stays.
    #[must_use]
    pub fn finished(target: Target) -> Self {
        Self::new("mark-finished", target, Phase::Active, None)
    }

    fn new(verb: &str, target: Target, phase: Phase, operation: Option<&OperationId>) -> Self {
        Self { id: format!("{verb}:{}", target.name()), target, phase, operation: operation.cloned() }
    }

    async fn is_there(&self, cx: &OpCx) -> Result<bool> {
        match self.target.look(cx).await? {
            Some(node) => {
                let id = node.operation.as_deref().filter(|id| !id.is_empty());
                Ok(node.phase == self.phase && id == self.operation.as_ref().map(OperationId::as_str))
            }
            None if self.phase == Phase::Retiring => Ok(true),
            None => Err(self.target.missing()),
        }
    }

    /// For [`Mark::finished`]. Once that is on a machine, nothing connects it with this run any more. After a mere
    /// error the operator would run the command again, and get one more node.
    fn unknown(&self, error: Error) -> Error {
        let name = self.target.name();
        let reason = format!("nobody can say whether {name} is marked as in service: {}", brief(error));
        let refusal = Refusal::new("mark-unknown", reason).with_fix(format!(
            "Look at the tags of {name} when the provider answers again. With keephouse-op:phase = active the operation \
             is over, and the same command would begin another one"
        ));
        halt(&self.id, refusal)
    }
}

/// How long [`Mark::finished`] asks a provider that does not answer.
const LAST_MARK: Duration = Duration::from_secs(10 * 60);

/// One answer of the provider.
async fn answer<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    let silent = |_| Err(Error::Timeout { what: "the provider".into(), after: MINUTE });
    timeout(MINUTE, call).await.unwrap_or_else(silent)
}

#[async_trait]
impl Step for Mark {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        let what = match (self.phase, &self.operation) {
            (Phase::Retiring, _) => "as leaving",
            (_, Some(_)) => "as being worked on",
            (_, None) => "as in service",
        };
        format!("Mark {} {what}", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        LAST_MARK + 5 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let began = Instant::now();
        loop {
            match answer(self.is_there(cx)).await {
                Err(error) if self.operation.is_none() => {
                    if began.elapsed() >= LAST_MARK {
                        return Err(self.unknown(error));
                    }
                    sleep(5 * SECOND).await;
                }
                seen => return Ok(done_when(seen?)),
            }
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let phase = match self.phase {
            Phase::Joining => "joining",
            Phase::Active => "active",
            Phase::Retiring => "retiring",
        };
        // There is no way to delete a tag, so an empty id stands for none.
        let id = self.operation.as_ref().map_or("", OperationId::as_str);
        let mut tags = BTreeMap::from([(tags::OP_PHASE.into(), phase.into()), (tags::OP_ID.into(), id.into())]);
        if self.phase == Phase::Retiring {
            // The operation that launched this machine noted what it was to have then. It may have been upgraded since,
            // and what stands there from now on counts as the choice of the operation that removes it.
            tags.insert(NOTED.into(), String::new());
        }
        let is_last = self.operation.is_none();
        let patience = if is_last { LAST_MARK } else { 2 * MINUTE };
        let send = async || {
            let node = self.target.get(cx).await?;
            answer(cx.cloud.set_tags(&node.id, &tags)).await
        };
        if !is_last {
            send().await?;
        }
        let sent = AtomicBool::new(!is_last);
        let marked = until(cx, &self.id, "the provider to show the new tags", (patience, 2 * SECOND), || async {
            if !sent.load(Ordering::Relaxed) {
                send().await?;
                sent.store(true, Ordering::Relaxed);
            }
            let is_there = answer(self.is_there(cx)).await?;
            Ok(if is_there { vec![] } else { vec![format!("{} still has its old tags", self.target.name())] })
        });
        match marked.await {
            Err(error) if is_last => Err(self.unknown(error)),
            marked => marked,
        }
    }
}

/// Launches a machine that carries the operation's id from its first moment, and never two.
pub struct Launch {
    id: String,
    target: Target,
    request: LaunchRequest,
    operation: OperationId,
    version: Option<Version>,
}

impl Launch {
    /// The tags of the operation are added to those in `request`, and its token is replaced. When the
    /// new machine takes the place of a node, `replaces` is that node's id.
    ///
    /// The request must be the same when the operation is run again: the provider refuses to launch
    /// something else for the same operation.
    #[must_use]
    pub fn new(mut request: LaunchRequest, replaces: Option<keephouse_core::NodeId>, operation: &OperationId) -> Self {
        request.tags.insert(tags::OP_PHASE.into(), "joining".into());
        request.tags.insert(tags::OP_ID.into(), operation.to_string());
        // Tags are copied from the model machine, so an old value has to be overwritten.
        request.tags.insert(tags::OP_REPLACES.into(), replaces.as_ref().map_or("", |id| id.as_str()).into());
        let target = Target::Launched { name: request.name.clone(), replaces };
        Self { id: format!("launch:{}", request.name), target, request, operation: operation.clone(), version: None }
    }

    /// The ClickHouse that the machine has to run. Without this it gets what the model machine was made with, and that
    /// may have been upgraded since.
    ///
    /// The provider may have to make an image for it first. That is the same one when the operation is run again. A
    /// tag keeps the version, for the runs that come after the old machine is gone.
    #[must_use]
    pub fn with_version(mut self, version: Version) -> Self {
        self.request.tags.insert(NOTED.into(), version.to_string());
        self.version = Some(version);
        self
    }

    /// The machine this step makes, for the steps that follow.
    #[must_use]
    pub fn target(&self) -> Target {
        self.target.clone()
    }

    /// Tags are copied from the model machine, and so is its Keeper id. A member that starts again under
    /// its old id with an empty disk can vote away changes that the others have confirmed.
    async fn refuse_second_member(&self, cx: &OpCx, topology: &Topology) -> Result<Vec<Refusal>> {
        let like = topology.nodes.iter().find(|n| n.id == self.request.like);
        let tag = |key: &str| self.request.tags.get(key).or_else(|| like?.tags.get(key));
        if !tag(tags::ROLES).is_some_and(|roles| roles.split('+').any(|role| role == "keeper")) {
            return Ok(vec![]);
        }
        let ensemble = match refusals_of(ensemble(cx, topology).await)? {
            Ok(ensemble) => ensemble,
            Err(refusals) => return Ok(refusals),
        };
        let id = tag(tags::KEEPER_ID);
        let member = ensemble.members.iter().find(|m| Some(&m.id.to_string()) == id);
        Ok(member
            .map(|m| {
                let reason = format!("{} would start with an empty disk as Keeper member {}", self.request.name, m.id);
                Refusal::new("keeper-id-taken", format!("{reason}, which is {} already", m.host))
                    .with_fix("Give it an id that was never used, or only the role server")
            })
            .into_iter()
            .collect())
    }

    /// Ask until the provider has given a clear answer. After a lost reply the machine may be on its
    /// way, and the same request leads to it.
    async fn ask(&self, cx: &OpCx, request: &LaunchRequest) -> Result<Node> {
        let deadline = Instant::now() + 3 * MINUTE;
        loop {
            let error = match cx.cloud.launch(request).await {
                Ok(node) => return Ok(node),
                Err(error) => error,
            };
            let is_clear = matches!(
                error,
                Error::Config(_) | Error::NotFound(_) | Error::Refused(_) | Error::Cloud { retryable: false, .. }
            );
            if is_clear || Instant::now() >= deadline {
                return Err(error);
            }
            let message = format!("asking again: {}", brief(error));
            cx.events.emit(Event::StepProgress { step: self.id.clone(), message });
            sleep(5 * SECOND).await;
        }
    }

    /// The same for the same attempt of the same operation, and at most 64 characters. A machine that is launched
    /// in place of one that died has another Keeper id, and the provider refuses another request with the same token.
    fn token(&self, attempt: u8) -> String {
        let member = self.request.tags.get(tags::KEEPER_ID).map_or("", String::as_str);
        let hash = Sha256::digest(format!("{}\n{}\n{member}\n{attempt}", self.operation, self.request.name));
        hash.iter().fold(String::new(), |mut hex, byte| {
            // A write to a String cannot fail.
            let _ = write!(hex, "{byte:02x}");
            hex
        })
    }
}

#[async_trait]
impl Step for Launch {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Launch a machine for {}", self.request.name)
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    /// An image may have to be downloaded and built first.
    fn timeout(&self) -> Duration {
        60 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        if let Some(node) = self.target.find(&topology)? {
            // Once the operation has ended, the machine no longer carries its id. It is still the one
            // that was asked for when it is the same replica or the same Keeper member.
            let replacement = matches!(&self.target, Target::Launched { replaces: Some(_), .. });
            let mut wanted = self.request.tags.iter().filter(|(name, _)| !name.starts_with(tags::OP_PREFIX));
            if replacement || self.operation.owns(node) || wanted.all(|(name, tag)| node.tags.get(name) == Some(tag)) {
                return Ok(StepState::Done);
            }
            let reason = format!("there is another node {} already ({})", node.name, node.id);
            return Ok(StepState::Blocked(vec![Refusal::new("name-taken", reason).with_fix("Choose another name")]));
        }
        let mut refusals = cx.cloud.mirror_blockers(&self.request.like).await?;
        refusals.extend(self.refuse_second_member(cx, &topology).await?);
        Ok(ready_unless(refusals))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        const ATTEMPTS: u8 = 3;
        let mut request = self.request.clone();
        if let Some(version) = self.version {
            request.image = cx.cloud.image_for(&request.like, &version.to_string()).await?;
        }
        for attempt in 0..ATTEMPTS {
            request.idempotency_token = self.token(attempt);
            let node = self.ask(cx, &request).await?;
            // The same token leads to the same machine, also when that has died. Then it takes a new one.
            if node.state == NodeState::Terminated {
                let message = format!("machine {} for {} is terminated; launching another one", node.id, node.name);
                cx.events.emit(Event::Warning { message });
                continue;
            }
            return until(cx, &self.id, "the provider to list the new machine", (5 * MINUTE, 2 * SECOND), || async {
                let shown = cx.cloud.topology(&cx.cluster).await?;
                let missing = self.target.find(&shown)?.is_none_or(|found| found.id != node.id);
                Ok(if missing { vec![format!("{} is not listed yet", node.id)] } else { vec![] })
            })
            .await;
        }
        Err(Error::Cloud {
            operation: format!("launch {}", self.request.name),
            message: format!(
                "{ATTEMPTS} machines were launched and all of them are terminated; look for the reason at the provider"
            ),
            retryable: false,
        })
    }
}

/// Waits until a new machine has installed everything and started its services. It says nothing about
/// their health.
pub struct WaitBoot {
    id: String,
    target: Target,
    /// The operation that launched it for a new disk.
    formats_for: Option<OperationId>,
    without_disk: bool,
}

impl WaitBoot {
    /// The machine has its data disk, or gets it from another one.
    #[must_use]
    pub fn new(target: Target) -> Self {
        Self { id: format!("wait-boot:{}", target.name()), target, formats_for: None, without_disk: false }
    }

    /// [`Launch`] asked for a new disk in this operation, so the machine may format its one network disk. The
    /// provider has to say that the disk is younger than the operation, and empty.
    #[must_use]
    pub fn with_new_disk(target: Target, operation: &OperationId) -> Self {
        Self { formats_for: Some(operation.clone()), ..Self::new(target) }
    }

    /// Wait only until everything but the data disk is there. Put this before the old machine of a
    /// replacement goes down: from then on only the move of the disk takes time.
    #[must_use]
    pub fn before_disk(target: Target) -> Self {
        Self { id: format!("wait-install:{}", target.name()), without_disk: true, ..Self::new(target) }
    }

    fn is_enough(&self, progress: &Progress) -> bool {
        *progress == Progress::Done || self.without_disk && *progress == Progress::WaitingForDisk
    }

    async fn progress(cx: &OpCx, node: &Node) -> Result<Progress> {
        Progress::parse(&cx.exec.run(node, &progress_script()).await?)
    }

    async fn permit_format(cx: &OpCx, node: &Node, operation: &OperationId) -> Result<()> {
        let disks = node.data_disks.as_deref().unwrap_or_default();
        let [disk] = disks else {
            let reason = format!("{} should have one new data disk, and the provider shows {}", node.name, disks.len());
            return Err(Refusal::new("unclear-disk", reason)
                .with_fix("Look at the machine's disks and their tags; none of them was formatted")
                .into());
        };
        if disk.kind == DiskKind::Local {
            return Ok(());
        }
        let file = format_permit(&node.id, disk, operation.began())?;
        cx.exec.put_file(node, file.path, file.contents.as_bytes(), file.mode, file.owner).await
    }
}

#[async_trait]
impl Step for WaitBoot {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        let but = if self.without_disk { ", but for its disk" } else { "" };
        format!("Wait until {} is installed{but}", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        60 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        if node.state != NodeState::Running {
            return Ok(StepState::Ready);
        }
        // A machine that does not take commands yet is still booting.
        Ok(done_when(Self::progress(cx, &node).await.is_ok_and(|progress| self.is_enough(&progress))))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        cx.cloud.wait_ready(&node.id, 15 * MINUTE).await?;
        // The disk may have been attached while the machine booted.
        let node = self.target.get(cx).await?;
        let resumed = AtomicBool::new(false);
        if let Some(operation) = &self.formats_for
            && Self::progress(cx, &node).await? != Progress::Done
        {
            Self::permit_format(cx, &node, operation).await?;
        }
        until(cx, &self.id, &format!("{} to be installed", node.name), (40 * MINUTE, 5 * SECOND), || async {
            match Self::progress(cx, &node).await? {
                progress if self.is_enough(&progress) => {
                    // The machine may answer before the provider shows that it runs.
                    let runs = self.target.get(cx).await?.state == NodeState::Running;
                    Ok(if runs { vec![] } else { vec!["the provider does not show it as running yet".into()] })
                }
                Progress::Done | Progress::WaitingForDisk => Ok(vec!["it waits for its data disk".into()]),
                Progress::Running => Ok(vec!["the installation is running".into()]),
                Progress::NotRunning => Ok(vec!["the installation has not started".into()]),
                Progress::Failed(_) if !resumed.swap(true, Ordering::Relaxed) => {
                    cx.exec.run(&node, &resume_script()).await?;
                    Ok(vec!["the installation had failed and was tried again".into()])
                }
                Progress::Failed(why) => {
                    let refusal = Refusal::new("installation-failed", format!("{} is not installed: {why}", node.name));
                    Err(halt(&self.id, refusal.with_fix("Repair the cause, then run the command again")))
                }
            }
        })
        .await
    }
}

/// Switches a machine off and keeps its network disks. That also makes sure that a machine which does
/// not answer is really down before its disk moves.
pub struct PowerOff {
    id: String,
    target: Target,
}

impl PowerOff {
    #[must_use]
    pub fn new(target: Target) -> Self {
        Self { id: format!("power-off:{}", target.name()), target }
    }

    async fn refusals(&self, cx: &OpCx, node: &Node) -> Result<Vec<Refusal>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let mut refusals = confirm_target(cx, &topology, node).await;
        let server = service_state(cx.exec.as_ref(), node, Service::Server);
        if node.has_role(Role::Server) && server.await.is_ok_and(|s| s.activity != Activity::Stopped) {
            refusals.push(Refusal::new("server-running", format!("ClickHouse on {} still runs", node.name)));
        }
        if let Some(id) = node.keeper_id {
            refusals.extend(ensemble(cx, &topology).await?.can_lose(id).err());
        }
        Ok(refusals)
    }
}

#[async_trait]
impl Step for PowerOff {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Switch the machine of {} off", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Disruptive
    }

    fn timeout(&self) -> Duration {
        20 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        match self.target.look(cx).await? {
            None => Ok(StepState::Done),
            Some(node) if node.state == NodeState::Stopped => Ok(StepState::Done),
            Some(node) if node.state == NodeState::Stopping => Ok(StepState::Ready),
            Some(node) => {
                Ok(refusals_of(self.refusals(cx, &node).await)?.map_or_else(StepState::Blocked, ready_unless))
            }
        }
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        cx.cloud.stop(&node.id, 15 * MINUTE).await?;
        until(cx, &self.id, &format!("{} to be off", node.name), (3 * MINUTE, 2 * SECOND), || async {
            let state = self.target.look(cx).await?.map(|n| n.state);
            Ok(match state {
                None | Some(NodeState::Stopped) => vec![],
                Some(state) => vec![format!("the provider shows it as {state:?}")],
            })
        })
        .await
    }
}

/// Moves a network disk from a machine that is off to another one.
pub struct MoveDisk {
    id: String,
    disk: String,
    from: Target,
    to: Target,
}

impl MoveDisk {
    #[must_use]
    pub fn new(disk: impl Into<String>, from: Target, to: Target) -> Self {
        let disk = disk.into();
        Self { id: format!("move-disk:{disk}"), disk, from, to }
    }

    fn has_disk(&self, node: &Node) -> bool {
        node.data_disks.iter().flatten().any(|disk| disk.id == self.disk)
    }
}

#[async_trait]
impl Step for MoveDisk {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Move disk {} to the new machine of {}", self.disk, self.to.name())
    }

    fn danger(&self) -> Danger {
        Danger::Disruptive
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let to = self.to.find(&topology)?.ok_or_else(|| self.to.missing())?;
        if self.has_disk(to) {
            return Ok(StepState::Done);
        }
        let mut refusals = Vec::new();
        if let Some(from) = self.from.find(&topology)? {
            // A provider that does not say which disks it has does not say that this one is free.
            if (self.has_disk(from) || from.data_disks.is_none()) && from.state != NodeState::Stopped {
                let reason = format!("{} may still use disk {}: the machine is {:?}", from.name, self.disk, from.state);
                refusals.push(Refusal::new("disk-in-use", reason).with_fix("Switch the machine off first"));
            }
            if from.data_disks.iter().flatten().any(|d| d.id == self.disk && d.kind == DiskKind::Local) {
                let reason = format!("disk {} is part of the machine of {}", self.disk, from.name);
                refusals
                    .push(Refusal::new("local-disk", reason).with_fix("Replace the node with an empty disk instead"));
            }
            if from.zone != to.zone {
                let reason = format!("{} and its new machine are in different zones", from.name);
                refusals.push(Refusal::new("other-zone", reason).with_fix("A disk cannot leave its zone"));
            }
        }
        Ok(ready_unless(refusals))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let to = self.to.get(cx).await?;
        let moved = async {
            if let Some(from) = self.from.look(cx).await? {
                cx.cloud.detach_disk(&from.id, &self.disk, 4 * MINUTE).await?;
            }
            cx.cloud.attach_disk(&to.id, &self.disk, 4 * MINUTE).await
        };
        let gone = format!("disk {}", self.disk);
        match moved.await {
            Err(Error::NotFound(what)) if what == gone => {
                let name = self.from.name();
                let reason = format!("{gone} does not exist any more, and it had the data of {name}");
                let refusal = Refusal::new("disk-lost", reason).with_fix(format!(
                    "Look for it at the provider. If it is lost, terminate the new machine {}, which holds nothing, and \
                     the old machine of {name} if that is still there. Then run the command again: it builds a new \
                     replica from the others",
                    to.id
                ));
                return Err(halt(&self.id, refusal));
            }
            moved => moved?,
        }
        until(cx, &self.id, "the provider to show the disk", (MINUTE, 2 * SECOND), || async {
            let there = self.to.look(cx).await?.is_some_and(|node| self.has_disk(&node));
            Ok(if there { vec![] } else { vec![format!("{} is not on the new machine", self.disk)] })
        })
        .await
    }
}

/// Points a host name at another machine and waits until every node sees that.
pub struct MoveName {
    id: String,
    host: String,
    to: Target,
    is_set: AtomicBool,
}

pub(crate) const RESOLVE_LABEL: &str = "look up a host name";

impl MoveName {
    #[must_use]
    pub fn new(host: impl Into<String>, to: Target) -> Self {
        let host = host.into();
        Self { id: format!("move-name:{host}"), host, to, is_set: AtomicBool::new(false) }
    }

    /// The nodes that are led to another address, or cannot say.
    async fn misled(&self, cx: &OpCx) -> Result<Vec<String>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let to = self.to.find(&topology)?.ok_or_else(|| self.to.missing())?;
        let address = to.address.as_deref();
        let address = address.ok_or_else(|| Error::NotFound(format!("the address of {}", to.name)))?;
        // A script of its own line for each name: a host name cannot hold a quote.
        let script = Script::new(RESOLVE_LABEL, format!("getent ahostsv4 '{}'\n", self.host));
        let nodes = topology.live().filter(|n| n.state == NodeState::Running && n.phase != Phase::Retiring);
        let answers = join_all(nodes.map(|node| {
            let script = &script;
            async move { (node, cx.exec.run(node, script).await) }
        }));
        let wrong = |(node, answer): (&Node, Result<keephouse_core::exec::Output>)| {
            let stdout = match answer {
                Ok(output) => output.stdout,
                Err(error) => return Some(format!("{} cannot be asked: {}", node.name, brief(error))),
            };
            let mut seen: Vec<_> = stdout.lines().filter_map(|line| line.split_whitespace().next()).collect();
            seen.dedup();
            let there = !seen.is_empty() && seen.iter().all(|a| *a == address);
            (!there).then(|| format!("on {} the name leads to {:?}", node.name, seen.join(", ")))
        };
        Ok(answers.await.into_iter().filter_map(wrong).collect())
    }

    fn check_name(&self) -> Result<()> {
        let plain = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
        if !self.host.is_empty() && self.host.chars().all(plain) {
            return Ok(());
        }
        Err(Error::Config(format!("`{}` is not a host name", self.host)))
    }
}

#[async_trait]
impl Step for MoveName {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Point {} at the new machine", self.host)
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        20 * MINUTE
    }

    /// A resolver that is asked for a name before it exists goes on denying it, in a Route 53 zone for 15 minutes unless
    /// somebody changed that. So nobody asks before the name is set. To set it again does no harm.
    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        self.check_name()?;
        Ok(done_when(self.is_set.load(Ordering::Relaxed) && self.misled(cx).await?.is_empty()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        self.check_name()?;
        let to = self.to.get(cx).await?;
        let update = cx.cloud.point_name(&self.host, &to.id).await?;
        self.is_set.store(true, Ordering::Relaxed);
        let address = to.address.as_deref().unwrap_or("the new machine");
        if update == NameUpdate::NotManaged && !self.misled(cx).await?.is_empty() {
            let reason = format!("{} is not a name that keephouse can move", self.host);
            let fix = format!("Point it at {address} yourself, then run the command again");
            return Err(Refusal::new("name-not-managed", reason).with_fix(fix).into());
        }
        until(cx, &self.id, &format!("{} to lead to {address}", self.host), (15 * MINUTE, 5 * SECOND), || {
            self.misled(cx)
        })
        .await?;
        // ClickHouse has a cache of its own, which empties by itself after a while.
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let drop = Query::new("SYSTEM DROP DNS CACHE");
        let servers = topology.with_role(Role::Server).filter(|n| n.state == NodeState::Running);
        join_all(servers.map(|node| cx.sql.execute(node, &drop))).await;
        Ok(())
    }
}

/// What the guard says about a machine.
type Decision = std::result::Result<RemovalPermit, Vec<Refusal>>;

/// Destroys a machine for good, when the rules in [`keephouse_core::guard`] allow it.
pub struct Terminate {
    id: String,
    node: Node,
    operation: OperationId,
    policy: RemovalPolicy,
    moved_disk: Option<String>,
    is_unused: bool,
}

/// The rule for a server that runs although this operation has stopped it or given it up.
pub(crate) const RUNS_AGAIN: &str = "runs-again";

impl Terminate {
    /// The machine must have been marked with [`Mark::retiring`] by the same operation.
    #[must_use]
    pub fn new(node: &Node, operation: &OperationId, policy: RemovalPolicy) -> Self {
        let id = format!("terminate:{}", node.name);
        Self { id, node: node.clone(), operation: operation.clone(), policy, moved_disk: None, is_unused: false }
    }

    /// Its data disk is in use by another machine now, so nothing is lost with this one. That is
    /// checked, and also that it was the only one.
    #[must_use]
    pub fn after_moving(mut self, disk: impl Into<String>) -> Self {
        self.moved_disk = Some(disk.into());
        self
    }

    /// Nobody has stopped its server, because no other server ever sent anything to it. That is checked too.
    #[must_use]
    pub(crate) fn unused(self) -> Self {
        Self { is_unused: true, ..self }
    }

    /// The stop of its server, when this operation died before it saw how that ended. Without its end
    /// nobody knows what is on the node, and to find out may take longer than [`Step::state`] should.
    async fn unfinished_stop(&self, cx: &OpCx) -> Result<Option<StopService>> {
        let target = Target::of(&self.node);
        let Some(node) = target.look(cx).await? else { return Ok(None) };
        if node.state != NodeState::Running {
            return Ok(None);
        }
        let server = timeout(PATIENCE, service_state(cx.exec.as_ref(), &node, Service::Server)).await;
        let is_unfinished = matches!(&server, Ok(Ok(state)) if state.is_unfinished_stop(self.operation.as_str()));
        let stop = || StopService::new(target, Service::Server, &self.operation).before_removal(self.policy);
        Ok(is_unfinished.then(stop))
    }

    /// `None` when it is gone already.
    async fn permit(&self, cx: &OpCx) -> Result<Option<Decision>> {
        patiently(
            cx,
            self.id(),
            || self.look(cx),
            |decision| match decision {
                Some(Err(refusals)) => refusals,
                _ => &[],
            },
        )
        .await
    }

    async fn look(&self, cx: &OpCx) -> Result<Option<Decision>> {
        let (topology, Some(node)) = find_or_gone(cx, &self.node.id).await? else { return Ok(None) };
        let node = &node;
        if node.phase != Phase::Retiring || !self.operation.owns(node) {
            let reason = format!("{} ({}) is not marked as leaving by this operation", node.name, node.id);
            return Ok(Some(Err(vec![Refusal::new("not-retiring", reason)])));
        }
        let mistaken = confirm_target(cx, &topology, node).await;
        if !mistaken.is_empty() {
            return Ok(Some(Err(mistaken)));
        }
        let seen =
            refusals_of(observe_removal(cx, &topology, node, &self.operation, self.moved_disk.as_deref()).await)?;
        // Last, because until the machine is gone every moment counts.
        if seen.as_ref().is_ok_and(|seen| seen.is_server)
            && let Some(refusal) = self.alive(cx, &topology, node).await?
        {
            return Ok(Some(Err(vec![refusal])));
        }
        let mut permit = seen.and_then(|seen| {
            permit_removal(&seen, &self.policy).map_err(|refusals| or_late(refusals, &seen, &topology, &self.policy))
        });
        if let Err(refusals) = &mut permit
            && node.state == NodeState::Running
        {
            for refusal in refusals.iter_mut().filter(|refusal| refusal.rule == "unknown-parts") {
                refusal.fix = Some(format!(
                    "Start clickhouse-server on {} and run the command again: then it is emptied and stopped once more. \
                     If you give up what may be on it, pass --accept-unknown-parts",
                    node.name
                ));
            }
        }
        Ok(Some(permit))
    }

    /// A server that runs takes rows from everybody who knows its address, and they would be gone with it. What was
    /// true of its data when it was stopped is not true any more.
    async fn alive(&self, cx: &OpCx, topology: &Topology, node: &Node) -> Result<Option<Refusal>> {
        let has_moved = self.moved_disk.as_deref().map(|disk| has_moved(topology, node, disk)).transpose()?;
        if has_moved == Some(true) || self.is_unused && is_unknown(cx, topology, node).await? {
            return Ok(None);
        }
        Ok(sign_of_life(cx, topology, node).await.map(|sign| match sign {
            Sign::Reachable(why) => {
                let name = &node.name;
                let reason = format!(
                    "ClickHouse on {name} had been stopped or given up, and is back: {why}. It may have taken new rows, \
                     so its machine stays"
                );
                Refusal::new(RUNS_AGAIN, reason).with_fix(format!(
                    "Find out what starts it. Then run the command again: {name} is emptied and stopped once more"
                ))
            }
            Sign::Heard(why) => only_heard(node, &why),
        }))
    }
}

#[async_trait]
impl Step for Terminate {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Destroy the machine of {} ({})", self.node.name, self.node.id)
    }

    fn danger(&self) -> Danger {
        Danger::Destructive
    }

    fn timeout(&self) -> Duration {
        65 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let mut refusals = match self.permit(cx).await? {
            None => return Ok(StepState::Done),
            Some(Ok(_)) => return Ok(StepState::Ready),
            Some(Err(refusals)) => refusals,
        };
        // `run` waits for its end.
        let is_open = |refusal: &Refusal| ["unknown-parts", RUNS_AGAIN].contains(&refusal.rule.as_str());
        if refusals.iter().any(is_open) && self.unfinished_stop(cx).await?.is_some() {
            refusals.retain(|refusal| !is_open(refusal));
        }
        Ok(ready_unless(refusals))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        if let Some(stop) = self.unfinished_stop(cx).await? {
            stop.run(cx).await?;
        }
        match self.permit(cx).await? {
            None => return Ok(()),
            Some(Err(refusals)) => return Err(Error::Refused(refusals)),
            Some(Ok(permit)) => {
                still_ours(cx, &self.id).await?;
                match cx.cloud.terminate(permit).await {
                    Ok(()) | Err(Error::NotFound(_)) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        until(cx, &self.id, "the machine to be gone", (8 * MINUTE, 2 * SECOND), || async {
            let left = cx.cloud.topology(&cx.cluster).await?.live().find(|n| n.id == self.node.id).map(|n| n.state);
            Ok(left.map(|state| format!("the provider shows it as {state:?}")).into_iter().collect())
        })
        .await
    }
}
