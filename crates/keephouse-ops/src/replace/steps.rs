//! The steps that only a replacement needs.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::exec::Script;
use keephouse_core::guard::{RemovalPolicy, permit_data_loss_of};
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Phase, Refusal, Result};
use keephouse_schema::{Completeness, LostParts, lost_parts, prove_complete};
use keephouse_server::system;
use tokio::time::{Instant, sleep, timeout};

use super::{LAST_PARTS, READY};
use crate::begin::OperationId;
use crate::observe::{
    Activity, Service, confirm_target, ensemble, find_or_gone, listeners, observe_removal, or_late, readiness,
    service_state, shard_peers,
};
use crate::steps::{
    HANDED_OVER, JoinTraffic, MINUTE, Mark, SECOND, StartService, Target, Terminate, WaitReady, blocked_by,
    done_unless, done_when, patiently, ready_unless, refusals_of, reopen, wait, waiting, words,
};

/// More than all waiting in [`bring_back`] together, because that says best why it did not work.
pub(super) const BRINGING_BACK: Duration = Duration::from_secs(3 * 60 * 60);

/// Refuses to move a disk away from a machine that is not certainly the right one, or when Keeper would
/// not survive it.
pub(super) struct CheckDisk {
    pub old: Node,
    pub operation: OperationId,
    pub disk: String,
    pub policy: RemovalPolicy,
    /// How the old node is, in words, when it cannot be emptied first.
    pub silence: Option<String>,
    /// ClickHouse on it answers. An earlier run may have stopped it, and then said what was waiting there.
    pub answers: bool,
}

#[async_trait]
impl Step for CheckDisk {
    fn id(&self) -> &'static str {
        "check-disk"
    }

    fn title(&self) -> String {
        let (name, disk) = (&self.old.name, &self.disk);
        match &self.silence {
            None => format!("Check that {name} can go on on a new machine with its disk {disk}"),
            Some(why) => format!("Check that {name} can go on on a new machine with its disk {disk}, although {why}"),
        }
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let old = topology.live().find(|n| n.id == self.old.id);
        let Some(old) = old.filter(|n| n.data_disks.iter().flatten().any(|d| d.id == self.disk)) else {
            // It is on its way already.
            return Ok(StepState::Done);
        };
        if old.phase == Phase::Retiring && self.operation.owns(old) {
            // This was asked before it was marked. The step that switches it off asks again.
            return Ok(StepState::Done);
        }
        let mut refusals = confirm_target(cx, &topology, old).await;
        if let Some(id) = old.keeper_id {
            // The new member has the same host name, so the old one has to go first.
            refusals.extend(match refusals_of(ensemble(cx, &topology).await)? {
                Ok(ensemble) => ensemble.can_remove(id).err().into_iter().collect(),
                Err(unknown) => unknown,
            });
        }
        if self.answers && !self.policy.accept_unreplicated_loss {
            // The disk does not have what is only in memory. This would come up again with the server closed.
            refusals.extend(waiting(cx, old).await?.refusal(&old.name, true));
        }
        Ok(done_unless(refusals))
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Ok(())
    }
}

/// Refuses early when the old node holds something that no other one has, or when it may not be the node
/// that the operator means. A dead node is given up only when every other node has been identified.
pub(super) struct CheckLoss {
    pub id: &'static str,
    pub title: String,
    pub old: Node,
    pub operation: OperationId,
    pub policy: RemovalPolicy,
    /// The old node is still there and passes its data on to the new one, so that no other healthy replica
    /// is needed.
    pub hands_over: bool,
}

impl CheckLoss {
    async fn look(&self, cx: &OpCx) -> Result<StepState> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let gone = Node { state: NodeState::Terminated, ..self.old.clone() };
        let old = topology.live().find(|n| n.id == self.old.id).unwrap_or(&gone);
        let mut refusals = confirm_target(cx, &topology, old).await;
        match refusals_of(observe_removal(cx, &topology, old, &self.operation, None).await)? {
            Ok(mut seen) => {
                if self.hands_over {
                    seen.parts_only_here = seen.parts_only_here.map(|_| 0);
                    // The steps that empty the server move them on, unless they have nowhere to go.
                    if !seen.rows_waiting.is_empty() && !self.policy.accept_unreplicated_loss {
                        refusals.extend(waiting(cx, old).await?.refusal(&old.name, true));
                    }
                    seen.rows_waiting.clear();
                }
                let mut lost = permit_data_loss_of(&seen, &self.policy).err().unwrap_or_default();
                if self.hands_over {
                    lost.retain(|r| r.rule != "last-healthy-replica");
                }
                refusals.extend(or_late(lost, &seen, &topology, &self.policy));
            }
            Err(unknown) => refusals.extend(unknown),
        }
        Ok(done_unless(refusals))
    }
}

#[async_trait]
impl Step for CheckLoss {
    fn id(&self) -> &str {
        self.id
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        patiently(|| self.look(cx), blocked_by).await
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Ok(())
    }
}

pub(super) const LOG_LABEL: &str = "look at the settings of the log";

/// Refuses early when the log of the old server cannot show that it stopped in order. After the stop it would
/// be too late: then nobody may destroy the machine, and the server was down for nothing.
pub(super) struct CheckLog {
    id: String,
    old: Node,
}

impl CheckLog {
    pub fn new(old: &Node) -> Self {
        Self { id: format!("check-log:{}", old.name), old: old.clone() }
    }
}

#[async_trait]
impl Step for CheckLog {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Check that the log of {} will show how ClickHouse ended", self.old.name)
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        const LOOK: &str = "of() { clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml \
                            --key \"logger.$1\" --try; }\n\
                            level=$(of level) && file=$(of log) && echo \"level $level\" && echo \"file $file\"\n";
        let name = &self.old.name;
        let output = cx.exec.run(&self.old, &Script::new(LOG_LABEL, LOOK)).await?;
        let lines: Vec<_> = output.stdout.lines().map(str::trim_end).collect();
        let (level, file) = match lines[..] {
            [level, file] if output.success() => (level.strip_prefix("level"), file.strip_prefix("file")),
            _ => (None, None),
        };
        let (Some(level), Some(file)) = (level, file) else {
            return Err(Error::Exec {
                node: name.clone(),
                status: output.status.to_string(),
                stderr: format!("cannot read the settings of its log: {}", output.stderr.trim()),
            });
        };
        let what = match (level.trim().to_ascii_lowercase().as_str(), file.trim()) {
            (_, "") => "ClickHouse on it writes no log file (logger.log)".to_owned(),
            // Nothing stands for `trace`.
            ("" | "information" | "debug" | "trace" | "test", _) => return Ok(StepState::Done),
            (level, _) => format!("its log has the level `{level}` (logger.level)"),
        };
        let reason = format!("nobody could see whether ClickHouse on {name} stops in order: {what}");
        let refusal = Refusal::new("log-too-quiet", reason).with_fix(format!(
            "Set logger.level to `information` and logger.log to a file in /etc/clickhouse-server/config.d on {name}, \
             then run the command again. A new level needs no restart. If you give up what may be only on {name}, pass \
             --accept-unknown-parts"
        ));
        Ok(StepState::Blocked(vec![refusal]))
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Ok(())
    }
}

/// Writes something on a machine that a later run has to know.
pub(super) struct Note {
    pub id: String,
    pub title: String,
    pub on: Target,
    pub tags: BTreeMap<String, String>,
}

impl Note {
    async fn missing(&self, cx: &OpCx) -> Result<Vec<String>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        // Nobody has to know it when the machine is gone.
        let Some(node) = self.on.find(&topology)? else { return Ok(vec![]) };
        let missing = self.tags.iter().filter(|(key, value)| node.tags.get(*key) != Some(value));
        Ok(missing.map(|(key, _)| format!("the provider does not show the tag {key} yet")).collect())
    }
}

#[async_trait]
impl Step for Note {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(done_when(self.missing(cx).await?.is_empty()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        cx.cloud.set_tags(&self.on.get(cx).await?.id, &self.tags).await?;
        // When it is still not shown after this, the plan says so.
        wait(cx, &self.id, 2 * MINUTE, || self.missing(cx)).await;
        Ok(())
    }
}

/// What to do about an error, when that lies with the new machine. It has this id.
type Advice = Box<dyn Fn(&Error, &str) -> Option<Refusal> + Send + Sync>;

/// A step whose error does not say what the operator can do.
pub(super) struct Advised {
    pub step: Box<dyn Step>,
    pub new: Target,
    pub advice: Advice,
}

#[async_trait]
impl Step for Advised {
    fn id(&self) -> &str {
        self.step.id()
    }

    fn title(&self) -> String {
        self.step.title()
    }

    fn danger(&self) -> Danger {
        self.step.danger()
    }

    fn timeout(&self) -> Duration {
        self.step.timeout()
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        self.step.state(cx).await
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let Err(error) = self.step.run(cx).await else { return Ok(()) };
        let topology = cx.cloud.topology(&cx.cluster).await;
        let new = topology.ok().and_then(|topology| self.new.find(&topology).ok()?.map(|new| new.id.clone()));
        let advice = new.and_then(|id| (self.advice)(&error, id.as_str()));
        Err(advice.map_or(error, |refusal| Error::Halted { next: self.id().to_owned(), refusals: vec![refusal] }))
    }
}

async fn forget_stop(cx: &OpCx, node: &Node) -> Result<()> {
    // What the peers had got from it does not count either, once it takes new rows.
    let script = format!("rm -f {}\nrm -f {HANDED_OVER}\n", Service::Server.note_file());
    let script = Script::new("forget the last stop", script);
    let output = cx.exec.run(node, &script).await?;
    if output.success() {
        return Ok(());
    }
    Err(Error::Exec {
        node: node.name.clone(),
        status: output.status.to_string(),
        stderr: format!("cannot remove the note about the last stop: {}", output.stderr.trim()),
    })
}

/// The server gets its clients back. The note goes first: a run that dies here must not find a server that
/// takes rows and is said to be empty.
async fn bring_back(cx: &OpCx, node: &Node, operation: &OperationId) -> Result<()> {
    let target = Target::of(node);
    let node = &target.get(cx).await?;
    forget_stop(cx, node).await?;
    StartService::new(target.clone(), Service::Server).run(cx).await?;
    // One that was not stopped yet may still keep its clients out.
    if listeners(cx.exec.as_ref(), node).await?.closed().next().is_some() {
        reopen(cx, "bring-back", node).await?;
    }
    WaitReady::new(target.clone(), READY).run(cx).await?;
    JoinTraffic::new(target.clone()).run(cx).await?;
    // The next run sees by this that nobody has begun to take it out of service.
    Mark::working(target, operation).run(cx).await
}

/// One of the steps that empty and stop a server. While they run nobody uses it, so when one of them fails
/// the server gets its clients back.
pub(super) struct OrBack {
    step: Box<dyn Step>,
    /// How long it may take.
    limit: Duration,
    old: Node,
    operation: OperationId,
    /// This run did it. Merges go on, so a moment later the peers may lack a new part again. All its rows are
    /// in parts that they have, and the gate looks at everything once more.
    did_it: AtomicBool,
}

impl OrBack {
    pub fn new(step: impl Step + 'static, limit: Duration, old: &Node, operation: &OperationId) -> Self {
        Self {
            step: Box::new(step),
            limit,
            old: old.clone(),
            operation: operation.clone(),
            did_it: AtomicBool::new(false),
        }
    }

    /// A lost reply, or a peer that is behind for a moment, is no reason to give up.
    async fn attempt(&self, cx: &OpCx) -> Result<()> {
        let mut failing_since = None;
        loop {
            let problem = match self.step.state(cx).await {
                Ok(StepState::Done) => return Ok(()),
                Ok(StepState::Ready) => match self.step.run(cx).await {
                    Ok(()) => return Ok(()),
                    Err(error) => error,
                },
                Ok(StepState::Blocked(refusals)) => Error::Refused(refusals),
                Err(error) => error,
            };
            let since = *failing_since.get_or_insert_with(Instant::now);
            // A step that halts has been patient itself.
            if matches!(problem, Error::Halted { .. }) || since.elapsed() >= MINUTE {
                return Err(problem);
            }
            sleep(3 * SECOND).await;
        }
    }
}

#[async_trait]
impl Step for OrBack {
    fn id(&self) -> &str {
        self.step.id()
    }

    fn title(&self) -> String {
        self.step.title()
    }

    fn danger(&self) -> Danger {
        self.step.danger()
    }

    fn timeout(&self) -> Duration {
        self.limit + BRINGING_BACK
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        if self.did_it.load(Ordering::Relaxed) {
            return Ok(StepState::Done);
        }
        // `run` decides what becomes of the server when this is blocked, or when nobody can tell.
        let is_done = self.step.state(cx).await.is_ok_and(|state| state == StepState::Done);
        Ok(done_when(is_done))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let error = match timeout(self.limit, self.attempt(cx)).await {
            Ok(Ok(())) => {
                self.did_it.store(true, Ordering::Relaxed);
                return Ok(());
            }
            Ok(Err(error)) => words(&error),
            Err(_) => format!("it takes longer than {} minutes", self.limit.as_secs() / 60),
        };
        let title = self.title();
        let reason = format!("this did not work: {title}: {error}. {}", outcome(cx, &self.old, &self.operation).await);
        let refusal = Refusal::new("not-emptied", reason).with_fix("Repair the cause, then run the command again");
        Err(Error::Halted { next: self.id().to_owned(), refusals: vec![refusal] })
    }
}

/// Bring the server back, and say in words how that went.
pub(super) async fn outcome(cx: &OpCx, old: &Node, operation: &OperationId) -> String {
    match bring_back(cx, old, operation).await {
        Ok(()) => format!("{} is back in service", old.name),
        Err(error) => {
            format!("{} is still out of service, because it could not be brought back: {}", old.name, words(&error))
        }
    }
}

/// Puts the old server back into service, because only a running one can pass its data on.
pub(super) struct BringBack {
    pub old: Node,
    pub operation: OperationId,
}

#[async_trait]
impl Step for BringBack {
    fn id(&self) -> &'static str {
        "bring-back"
    }

    fn title(&self) -> String {
        format!("Bring {} back into service, so that it can pass its data on", self.old.name)
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        BRINGING_BACK
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let server = service_state(cx.exec.as_ref(), &self.old, Service::Server).await?;
        let is_up = server.activity == Activity::Running && server.note.is_none();
        let is_leaving = Target::of(&self.old).get(cx).await?.phase == Phase::Retiring;
        Ok(done_when(is_up && !is_leaving && cx.cloud.traffic(&self.old.id).await?.joined()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        bring_back(cx, &self.old, &self.operation).await
    }
}

/// Waits until a server that was away has run its share of the `ON CLUSTER` statements.
pub(super) struct WaitMissedDdl {
    id: String,
    target: Target,
}

impl WaitMissedDdl {
    pub fn new(target: Target) -> Self {
        Self { id: format!("wait-missed-ddl:{}", target.name()), target }
    }

    async fn missing(&self, cx: &OpCx) -> Result<Vec<String>> {
        let node = self.target.get(cx).await?;
        let tasks = system::unfinished_ddl(cx.sql.as_ref(), &node).await?;
        // One that has failed here stays in the list for days. The comparison with the peers finds what it left.
        let open = tasks.iter().filter(|t| t.host == node.host && t.status != "Finished" && t.exception_code == 0);
        Ok(open.map(|t| format!("the ON CLUSTER statement {} has not run on {}", t.entry, node.name)).collect())
    }
}

#[async_trait]
impl Step for WaitMissedDdl {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Wait until {} has run the ON CLUSTER statements it missed", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        31 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        Ok(done_when(self.missing(cx).await?.is_empty()))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let missing = wait(cx, &self.id, 30 * MINUTE, || self.missing(cx)).await;
        if missing.is_empty() {
            return Ok(());
        }
        let refusal = Refusal::new("ddl-running", missing.join("; "))
            .with_fix(format!(
                "When {0} did not find itself under its own name at its start, it has skipped them: then restart \
                 clickhouse-server on {0}. Otherwise look into system.distributed_ddl_queue. Then run the command again",
                self.target.name()
            ));
        Err(Error::Halted { next: self.id.clone(), refusals: vec![refusal] })
    }
}

/// How long a part may be on its way to a replica that is up to date.
const ON_ITS_WAY: Duration = Duration::from_secs(20);

/// The gate between what can be undone and what cannot. The old server is down and takes no more rows, so
/// now it can be proved that the new one has all of them. When it has not, the old one goes back into
/// service.
///
/// A drained server and healthy peers do not prove that. The new replica may have stopped fetching, and an
/// idle queue looks the same as a finished one. So the parts that Keeper lists for the old replica are
/// compared with those of the new one.
#[derive(Clone)]
pub(super) struct Gate {
    pub old: Node,
    pub new: Target,
    pub operation: OperationId,
    pub lost_before: LostParts,
    pub policy: RemovalPolicy,
}

impl Gate {
    /// The old server is down, and nobody saw it write everything out before. Nobody may destroy it then, so
    /// nothing is taken apart either.
    async fn unseen_end(&self, cx: &OpCx) -> Result<bool> {
        if self.policy.accept_unknown_parts {
            return Ok(false);
        }
        let (_, Some(old)) = find_or_gone(cx, &self.old.id).await? else { return Ok(false) };
        let server = service_state(cx.exec.as_ref(), &old, Service::Server).await?;
        let operation = self.operation.as_str();
        let is_down = server.activity == Activity::Stopped && server.was_stopped_by(operation);
        Ok(is_down && server.proven_stop(operation).is_none())
    }

    /// What the new replica lacks. Nothing once the old machine is gone: whoever destroyed it had looked.
    async fn missing(&self, cx: &OpCx) -> Result<Vec<String>> {
        let (topology, Some(old)) = find_or_gone(cx, &self.old.id).await? else { return Ok(vec![]) };
        let old = &old;
        let server = service_state(cx.exec.as_ref(), old, Service::Server).await?;
        if server.activity != Activity::Stopped || !server.was_stopped_by(self.operation.as_str()) {
            return Ok(vec![format!("ClickHouse on {} runs again and may have taken new rows", old.name)]);
        }
        if self.unseen_end(cx).await? {
            return Ok(vec![format!("nobody saw how ClickHouse on {} ended", old.name)]);
        }
        let new = self.new.find(&topology)?.ok_or_else(|| self.new.missing())?;
        let sql = cx.sql.as_ref();
        let (_, mut missing) = readiness(cx, &topology, new).await;

        let others = shard_peers(&topology, new).into_iter();
        let others: Vec<Node> = others.filter(|n| n.id != old.id && n.state == NodeState::Running).cloned().collect();
        // First: what the old one had is on some replica that stays. It is down, so what Keeper lists for it does
        // not change any more. What the others get from clients is not asked about here: there is always a part
        // that has not arrived yet.
        let stay: Vec<Node> = std::iter::once(new).chain(&others).cloned().collect();
        match keephouse_schema::observe_removal(sql, old, &stay).await {
            Ok(left) => {
                if !left.sees_every_table {
                    missing.push(format!("the ClickHouse user may not see every table on {}", new.name));
                }
                let parts = &left.parts_peers_still_need;
                if let Some(first) = parts.first().filter(|_| parts.len() > self.policy.accept_lost_parts) {
                    missing.push(format!("{} parts of {} are nowhere else, such as {first}", parts.len(), old.name));
                }
            }
            Err(error) => missing.push(format!("the parts of {} could not be compared: {}", old.name, brief(error))),
        }
        if !missing.is_empty() {
            return Ok(missing);
        }

        // Then: what those have now reaches the new one. So it gets what the old one had, too.
        if others.is_empty() {
            for (table, lost) in lost_parts(sql, new).await? {
                let before = self.lost_before.get(&table).copied().unwrap_or(0);
                if lost > before {
                    missing.push(format!("{table}: {} of its parts are lost for good", lost - before));
                }
            }
        } else {
            let proof = prove_complete(sql, new, &others, &self.lost_before, ON_ITS_WAY).await;
            missing.extend(proof.unknown);
            for table in proof.tables {
                if let Completeness::Incomplete { reasons } | Completeness::Unknown { reasons } = table.state {
                    missing.push(format!("{}: {}", table.table, reasons.join(", ")));
                }
            }
        }
        Ok(missing)
    }

    fn refusal(&self, missing: &[String], outcome: &str) -> Refusal {
        let reason = format!(
            "{} does not have everything that {} had: {}. {outcome}",
            self.new.name(),
            self.old.name,
            missing.join("; ")
        );
        Refusal::new("new-replica-incomplete", reason).with_fix(format!(
            "Find out why {} does not fetch these parts, then run the command again. Nothing was destroyed",
            self.new.name()
        ))
    }
}

#[async_trait]
impl Step for Gate {
    fn id(&self) -> &'static str {
        "gate"
    }

    fn title(&self) -> String {
        let old = &self.old.name;
        format!("Prove that {} has every part that {} had, or bring {} back", self.new.name(), old, old)
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        LAST_PARTS + BRINGING_BACK
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        // When the new replica does not answer, the old one has to come back. That is for `run`.
        let missing = self.missing(cx).await;
        Ok(done_when(missing.is_ok_and(|missing| missing.is_empty())))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        // Waiting would not change how it ended.
        let refusal = if self.unseen_end(cx).await.unwrap_or(false) {
            let name = &self.old.name;
            let reason = format!(
                "nobody can say whether ClickHouse on {name} wrote everything out before it ended, because its log \
                 does not show an orderly end. {}",
                outcome(cx, &self.old, &self.operation).await
            );
            Refusal::new("unseen-end", reason).with_fix(format!(
                "Look for the reason at the end of its log on {name}. If ClickHouse needs longer to stop than systemd \
                 waits, raise TimeoutStopSec. Then run the command again. If you give up what may be only on {name}, \
                 pass --accept-unknown-parts"
            ))
        } else {
            let missing = wait(cx, self.id(), LAST_PARTS, || self.missing(cx)).await;
            if missing.is_empty() {
                return Ok(());
            }
            self.refusal(&missing, &outcome(cx, &self.old, &self.operation).await)
        };
        Err(Error::Halted { next: self.id().to_owned(), refusals: vec![refusal] })
    }
}

/// [`Terminate`] behind the gate: what it proved is old by now, so it is proved again right before the
/// machine is destroyed.
pub(super) struct TerminateBehind {
    pub gate: Gate,
    pub terminate: Terminate,
}

impl TerminateBehind {
    async fn refusals(&self, cx: &OpCx) -> Result<Vec<Refusal>> {
        let missing = wait(cx, self.terminate.id(), MINUTE, || self.gate.missing(cx)).await;
        let outcome = format!("{} was not destroyed", self.gate.old.name);
        Ok(if missing.is_empty() { vec![] } else { vec![self.gate.refusal(&missing, &outcome)] })
    }
}

#[async_trait]
impl Step for TerminateBehind {
    fn id(&self) -> &str {
        self.terminate.id()
    }

    fn title(&self) -> String {
        self.terminate.title()
    }

    fn danger(&self) -> Danger {
        self.terminate.danger()
    }

    fn timeout(&self) -> Duration {
        self.terminate.timeout()
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let state = self.terminate.state(cx).await?;
        if state != StepState::Ready {
            return Ok(state);
        }
        let refusals = self.refusals(cx).await?;
        Ok(ready_unless(refusals))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let refusals = self.refusals(cx).await?;
        if !refusals.is_empty() {
            return Err(Error::Refused(refusals));
        }
        self.terminate.run(cx).await
    }
}
