//! Stopping and starting ClickHouse and Keeper.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::Event;
use keephouse_core::exec::Script;
use keephouse_core::guard::{RemovalPolicy, permit_data_loss_of};
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Phase, Refusal, Result, Role, Topology, tags};
use serde::Deserialize;
use tokio::time::{Instant, sleep};

use super::{
    CheckFit, CloseListeners, Flush, LATE_PEER, MINUTE, SECOND, Target, WaitQuiet, blocked_by, done_when, halt,
    is_back, ready_unless, refusals_of, service_on, until,
};
use crate::begin::OperationId;
use crate::observe::{
    Activity, LastStop, Note, Service, ServiceState, confirm_target, ensemble, lacking, observe_removal, or_late,
    readiness_to_return, service_state,
};

/// Runs until its files are copied, and a stop waits for it without a limit.
pub(crate) const BACKUPS: &str =
    "SELECT count() AS running FROM system.backups WHERE status IN ('CREATING_BACKUP', 'RESTORING')";

/// Whether a backup or a restore runs on this server.
pub(super) async fn backup_running(cx: &OpCx, node: &Node) -> Result<Option<Refusal>> {
    #[derive(Deserialize)]
    struct Backups {
        running: u64,
    }
    let rows = cx.sql.query(node, &Query::new(BACKUPS)).await?.decode::<Backups>()?;
    let idle = rows.first().is_some_and(|b| b.running == 0);
    Ok((!idle).then(|| {
        Refusal::new("backup-running", format!("a backup or a restore is running on {}", node.name))
            .with_fix("Wait until it has finished, or cancel it with KILL QUERY")
    }))
}

/// The folders of the tables that do not replicate. A view with `TO` and an alias name those of their target
/// as their own. When the target replicates, a part that the server fetches while it stops would look like
/// rows that exist nowhere else.
pub(crate) const LOCAL_FILES: &str = "SELECT name, path FROM ( \
     SELECT replaceRegexpAll(concat(database, '.', name), '[[:cntrl:]]', ' ') AS name, \
     arrayJoin(data_paths) AS path FROM system.tables \
     WHERE NOT startsWith(engine, 'Replicated') AND NOT startsWith(engine, 'Shared') \
     AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') \
     ) WHERE path NOT IN (SELECT arrayJoin(data_paths) FROM system.tables \
     WHERE startsWith(engine, 'Replicated') OR startsWith(engine, 'Shared')) ORDER BY name, path";
/// Its time tells which files came after the last look. The folders are in files next to it.
const MARK: &str = "/run/keephouse/clickhouse-server.last-look";
pub(crate) const MARK_LABEL: &str = "mark the last look";
pub(crate) const LEFT_LABEL: &str = "look at what ClickHouse has left";

/// How long the last look before a stop waits for queries. They had ended a moment ago.
const LAST_QUIET: Duration = Duration::from_secs(5 * 60);

/// Stops a service exactly once, however often the operation is run.
///
/// A second signal ends ClickHouse at once, without the rest of an orderly stop, so a service that is
/// stopping already is only waited for. The operation leaves its id on the node before and after the
/// stop: with it there, a service that runs has been started again and must stay up, unless the node
/// is leaving.
///
/// [`WaitQuiet`] has to come before. A server without `shutdown_wait_unfinished_queries`, which
/// keephouse sets on its own servers, kills its queries at the first signal. Whatever came in since
/// then is looked for right before the signal, and for a node that leaves, what only it has is
/// listed. The end of ClickHouse is no proof that it wrote everything out, so its log is read too, and
/// the operator is told when it does not say so.
pub struct StopService {
    id: String,
    target: Target,
    service: Service,
    operation: OperationId,
    /// For a node that is destroyed afterwards.
    policy: Option<RemovalPolicy>,
    /// What the rest of the cluster has to be like at the very moment of the stop.
    others: Option<CheckFit>,
    /// The peers have taken everything over, and have to have it still at that moment.
    handed_over: bool,
}

impl StopService {
    #[must_use]
    pub fn new(target: Target, service: Service, operation: &OperationId) -> Self {
        let id = format!("stop-{}:{}", service.unit(), target.name());
        Self { id, target, service, operation: operation.clone(), policy: None, others: None, handed_over: false }
    }

    /// The node is destroyed afterwards, and this is what the operator has agreed to lose with it.
    #[must_use]
    pub fn before_removal(self, policy: RemovalPolicy) -> Self {
        Self { policy: Some(policy), ..self }
    }

    /// The server is about to come back, and until then the others have to do without it.
    #[must_use]
    pub(crate) fn while_others_are_fit(self, others: CheckFit) -> Self {
        Self { others: Some(others), ..self }
    }

    /// [`HandOver`] comes before this. For a node that is destroyed afterwards.
    ///
    /// [`HandOver`]: super::HandOver
    #[must_use]
    pub(crate) fn after_hand_over(self) -> Self {
        Self { handed_over: true, ..self }
    }

    async fn look(&self, cx: &OpCx, node: &Node) -> Result<ServiceState> {
        service_state(cx.exec.as_ref(), node, self.service).await
    }

    async fn leave_note(&self, cx: &OpCx, node: &Node, note: &Note, stop: &LastStop) -> Result<()> {
        cx.exec.put_file(node, self.service.note_file(), stop.with(note).as_bytes(), 0o644, "root:root").await
    }

    async fn refusals(&self, cx: &OpCx, topology: &Topology, node: &Node) -> Result<Vec<Refusal>> {
        let mut refusals = confirm_target(cx, topology, node).await;
        match self.service {
            Service::Server => refusals.extend(backup_running(cx, node).await?),
            Service::Keeper => {
                if let Some(id) = node.keeper_id {
                    refusals.extend(ensemble(cx, topology).await?.can_lose(id).err());
                }
            }
        }
        Ok(refusals)
    }

    /// The last look can take half an hour, and an order that got lost goes out again. Another node may have gone down
    /// since the plan asked, and then this one has to stay.
    async fn ask_again(&self, cx: &OpCx, node: &Node, activity: Activity) -> Result<()> {
        let mut refusals = Vec::new();
        if self.service == Service::Keeper || self.others.is_some() && activity == Activity::Running {
            let topology = cx.cloud.topology(&cx.cluster).await?;
            refusals = self.refusals(cx, &topology, node).await?;
        }
        if let Some(others) = &self.others {
            refusals.extend(blocked_by(&others.state(cx).await?).iter().cloned());
        }
        if let Some(policy) = self.policy.filter(|_| self.handed_over && activity == Activity::Running) {
            // One answer that got lost is no reason to give up after all that waiting.
            let began = Instant::now();
            let mut lack = self.peers_lack(cx, node, &policy).await?;
            while !lack.is_empty() && began.elapsed() < LATE_PEER {
                sleep(2 * SECOND).await;
                lack = self.peers_lack(cx, node, &policy).await?;
            }
            refusals.extend(lack);
        }
        if refusals.is_empty() { Ok(()) } else { Err(Error::Halted { next: self.id.clone(), refusals }) }
    }

    /// What speaks against leaving the data to the peers. What came in since they took over is not counted: the
    /// operation has a note of it, and asks once more before it destroys anything.
    async fn peers_lack(&self, cx: &OpCx, node: &Node, policy: &RemovalPolicy) -> Result<Vec<Refusal>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let seen = match refusals_of(observe_removal(cx, &topology, node, &self.operation, None).await)? {
            Ok(seen) => seen,
            Err(refusals) => return Ok(refusals),
        };
        let mut refusals = permit_data_loss_of(&seen, policy).err().unwrap_or_default();
        refusals.retain(|r| !["parts-only-here", "unreplicated-data", "rows-waiting"].contains(&r.rule.as_str()));
        Ok(or_late(refusals, &seen, &topology, policy))
    }

    /// Go through the drain again until nothing is left to do, and note what the operation has to know
    /// once the server is down.
    async fn last_look(&self, cx: &OpCx, node: &Node, stop: &mut LastStop) -> Result<()> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let replaces = |n: &&Node| n.tags.get(tags::OP_REPLACES).is_some_and(|id| id == node.id.as_str());
        let successor = topology.live().find(replaces).filter(|n| n.state == NodeState::Running);
        if node.phase != Phase::Retiring || successor.is_some() {
            let lacks = lacking(cx, &topology, node).await;
            if !lacks.is_empty() {
                let list = lacks.values().cloned().collect::<Vec<_>>().join("; ");
                let message = format!("{} is not like its peers, and will not be after this: {list}", node.name);
                cx.events.emit(Event::Warning { message });
            }
            stop.lacks = lacks.into_keys().collect();
        }
        if let Some(new) = successor {
            // It gets the disk of this one, and so lacks the same.
            let file = self.service.note_file();
            cx.exec.put_file(new, file, stop.for_successor().as_bytes(), 0o644, "root:root").await?;
        }
        if node.phase != Phase::Retiring {
            return self.drain_again(cx).await;
        }
        self.mark_files(cx, node).await?;
        self.drain_again(cx).await?;
        let seen = observe_removal(cx, &topology, node, &self.operation, None).await?;
        if seen.parts_only_here.is_none() {
            let message = "it does not say what only it has".to_owned();
            return Err(Error::Sql { node: node.name.clone(), code: None, message });
        }
        stop.holds = seen.unreplicated_tables.into_iter().chain(seen.rows_waiting).collect();
        stop.emptied = true;
        Ok(())
    }

    async fn drain_again(&self, cx: &OpCx) -> Result<()> {
        let (target, operation) = (|| self.target.clone(), &self.operation);
        let flush = match &self.policy {
            Some(policy) => Flush::before_removal(target(), operation, policy),
            None => Flush::new(target(), operation),
        };
        let steps: [Box<dyn Step>; 3] = [
            Box::new(CloseListeners::new(target(), operation)),
            Box::new(WaitQuiet::new(target(), operation, LAST_QUIET)),
            Box::new(flush),
        ];
        for _ in 0..10 {
            let mut changed = false;
            for step in &steps {
                match step.state(cx).await? {
                    StepState::Done => {}
                    StepState::Blocked(refusals) => return Err(Error::Halted { next: self.id.clone(), refusals }),
                    StepState::Ready => {
                        changed = true;
                        step.run(cx).await?;
                    }
                }
            }
            if !changed {
                return Ok(());
            }
        }
        let reason = format!("{} got new work ten times in a row while it was drained", self.target.name());
        let fix = "Find out what sends it queries past the load balancer";
        Err(halt(&self.id, Refusal::new("never-quiet", reason).with_fix(fix)))
    }

    /// Leave a mark on the node by which files of tables that do not replicate can be told from later
    /// ones, when nobody can ask ClickHouse any more.
    async fn mark_files(&self, cx: &OpCx, node: &Node) -> Result<()> {
        #[derive(Deserialize)]
        struct Files {
            name: String,
            path: String,
        }
        let files = cx.sql.query(node, &Query::new(LOCAL_FILES)).await?.decode::<Files>()?;
        let mark =
            Script::new(MARK_LABEL, format!("set -e\nmkdir -p /run/keephouse\nrm -f {MARK} {MARK}.*\ntouch {MARK}\n"));
        let output = cx.exec.run(node, &mark).await?;
        if !output.success() {
            let (status, stderr) = (output.status.to_string(), output.stderr);
            return Err(Error::Exec { node: node.name.clone(), status, stderr });
        }
        // Providers limit the size of one file.
        for (part, files) in files.chunks(200).enumerate() {
            let list: String = files.iter().map(|file| format!("{}\t{}\n", file.name, file.path)).collect();
            cx.exec.put_file(node, &format!("{MARK}.{part}"), list.as_bytes(), 0o644, "root:root").await?;
        }
        Ok(())
    }

    /// Find out how the server ended and what came in after the last look.
    async fn examine(&self, cx: &OpCx, node: &Node, stop: &mut LastStop) -> Result<()> {
        let mark = if stop.emptied { MARK } else { "" };
        let script = Script::new(LEFT_LABEL, format!("mark={mark}\n{}", include_str!("left.sh")));
        let output = cx.exec.run(node, &script.with_timeout(10 * MINUTE)).await?;
        let lines: Vec<_> = output.stdout.lines().collect();
        let [ending, new @ .., "end"] = lines.as_slice() else {
            let stderr = format!("cannot see what ClickHouse has left: {}", output.stderr.trim());
            return Err(Error::Exec { node: node.name.clone(), status: output.status.to_string(), stderr });
        };
        stop.orderly = *ending == "orderly";
        let name = &node.name;
        let warning = match *ending {
            "orderly" => None,
            "cut" => Some(format!(
                "ClickHouse on {name} was cut off while it stopped. Rows that it had confirmed at the very end may be \
                 lost"
            )),
            _ => Some(format!(
                "the log of ClickHouse on {name} does not tell whether it wrote everything out before it ended. It \
                 needs the level `information` for that"
            )),
        };
        if let Some(message) = warning {
            cx.events.emit(Event::Warning { message });
        }
        for table in new.iter().filter_map(|line| line.strip_prefix("new ")) {
            if !stop.holds.iter().any(|held| held.starts_with(table)) {
                stop.holds.insert(format!("{table} (written at the very end)"));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Step for StopService {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Stop {} on {}", self.service.unit(), self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Disruptive
    }

    fn timeout(&self) -> Duration {
        55 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let (node, server) = match refusals_of(service_on(cx, &self.target, self.service).await)? {
            Ok(Some(found)) => found,
            Ok(None) => return Ok(StepState::Done),
            Err(refusals) => return Ok(StepState::Blocked(refusals)),
        };
        let is_back = self.service == Service::Server && is_back(&node, &server);
        if server.note == Some(Note::Stopped(self.operation.to_string())) && !is_back {
            return Ok(StepState::Done);
        }
        if server.activity != Activity::Running {
            return Ok(StepState::Ready);
        }
        let topology = cx.cloud.topology(&cx.cluster).await?;
        Ok(refusals_of(self.refusals(cx, &topology, &node).await)?.map_or_else(StepState::Blocked, ready_unless))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let unit = self.service.unit();
        let stopping = Note::Stopping(self.operation.to_string());
        let order = Script::new(format!("stop {unit}"), format!("systemctl stop {unit}\n")).with_timeout(20 * MINUTE);
        until(cx, &self.id, &format!("{unit} on {} to stop", node.name), (40 * MINUTE, 2 * SECOND), || async {
            let seen = self.look(cx, &node).await?;
            if matches!(seen.activity, Activity::Running | Activity::Starting) {
                let mut stop = LastStop { start: seen.start, ..LastStop::default() };
                // One that is still starting has taken nothing yet, and cannot be asked.
                if self.service == Service::Server && seen.activity == Activity::Running {
                    self.last_look(cx, &node, &mut stop).await?;
                }
                self.ask_again(cx, &node, seen.activity).await?;
                self.leave_note(cx, &node, &stopping, &stop).await?;
                // When the reply is lost, the next look tells whether the order arrived.
                let output = cx.exec.run(&node, &order).await?;
                if !output.success() {
                    let reason = format!("systemctl does not stop {unit}: {}", brief(output.stderr));
                    let fix = format!("Look at `systemctl status {unit}` on {}", node.name);
                    return Err(halt(&self.id, Refusal::new("stop-failed", reason).with_fix(fix)));
                }
            }
            Ok(match self.look(cx, &node).await?.activity {
                Activity::Stopped => vec![],
                activity => vec![format!("it is {activity:?}").to_lowercase()],
            })
        })
        .await?;

        let seen = self.look(cx, &node).await?;
        let was_ordered = seen.note == Some(stopping) && seen.last_stop.start == seen.start;
        let mut stop = LastStop { start: seen.start, ..LastStop::default() };
        // One that went down by itself was not emptied, and then the note does not say so.
        if was_ordered {
            stop = seen.last_stop;
            if self.service == Service::Server {
                self.examine(cx, &node, &mut stop).await?;
            }
        }
        self.leave_note(cx, &node, &Note::Stopped(self.operation.to_string()), &stop).await
    }
}

/// Starts a service and waits until systemd says that it is up. ClickHouse reports itself up when it
/// accepts connections. Whether it is healthy is for [`WaitReady`] to say.
pub struct StartService {
    id: String,
    target: Target,
    service: Service,
}

impl StartService {
    #[must_use]
    pub fn new(target: Target, service: Service) -> Self {
        Self { id: format!("start-{}:{}", service.unit(), target.name()), target, service }
    }
}

#[async_trait]
impl Step for StartService {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Start {} on {}", self.service.unit(), self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        65 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        let state = service_state(cx.exec.as_ref(), &node, self.service).await?;
        Ok(done_when(state.activity == Activity::Running))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let unit = self.service.unit();
        let start = Script::new(format!("start {unit}"), format!("systemctl start {unit}\n"));
        // Large tables take long to load.
        let start = start.with_timeout(60 * MINUTE);
        until(cx, &self.id, &format!("{unit} on {} to start", node.name), (60 * MINUTE, 2 * SECOND), || async {
            match service_state(cx.exec.as_ref(), &node, self.service).await?.activity {
                Activity::Running => return Ok(vec![]),
                Activity::Stopped => {}
                activity => return Ok(vec![format!("it is {activity:?}").to_lowercase()]),
            }
            let output = cx.exec.run(&node, &start).await?;
            if output.success() {
                return Ok(vec!["it was started and is not up yet".into()]);
            }
            // Trying again would only repeat the failure.
            let reason = format!("{unit} does not start: {}", brief(output.stderr));
            let fix = format!("Look at `journalctl -u {unit}` and its error log on {}", node.name);
            Err(halt(&self.id, Refusal::new("start-failed", reason).with_fix(fix)))
        })
        .await
    }
}

/// Waits until a node may get traffic: everything is loaded, writable and in step with its peers, all
/// its tables are like theirs, no `ON CLUSTER` statement waits for it, and a Keeper member follows the
/// leader. What it lacked already when [`StopService`] stopped it does not keep it waiting.
pub struct WaitReady {
    id: String,
    target: Target,
    version: Option<String>,
    patience: Duration,
}

impl WaitReady {
    #[must_use]
    pub fn new(target: Target, patience: Duration) -> Self {
        Self { id: format!("wait-ready:{}", target.name()), target, version: None, patience }
    }

    /// Also wait until it runs exactly this version, like `26.8.74.6`.
    #[must_use]
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    async fn missing(&self, cx: &OpCx) -> Result<Vec<String>> {
        let topology = cx.cloud.topology(&cx.cluster).await?;
        let node = self.target.find(&topology)?.ok_or_else(|| self.target.missing())?;
        let (report, mut missing) = readiness_to_return(cx, &topology, node).await;
        if let (Some(wanted), Some(facts)) = (&self.version, report.facts())
            && facts.server.version != *wanted
        {
            missing.push(format!("it runs {}, not {wanted}", facts.server.version));
        }
        if let Some(id) = node.keeper_id.filter(|_| node.has_role(Role::Keeper)) {
            let ensemble = ensemble(cx, &topology).await?;
            // A node that has not been added to the ensemble yet is as ready as it can be.
            if let Some(why) = ensemble.down.get(&id) {
                missing.push(format!("Keeper member {id} does not take part: {why}"));
            }
        }
        Ok(missing)
    }
}

#[async_trait]
impl Step for WaitReady {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Wait until {} is ready", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    fn timeout(&self) -> Duration {
        self.patience + MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        // Without a Keeper leader nothing is ready, and it may come back while this step waits.
        Ok(done_when(refusals_of(self.missing(cx).await)?.is_ok_and(|missing| missing.is_empty())))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let what = format!("{} to be ready", self.target.name());
        until(cx, &self.id, &what, (self.patience, 3 * SECOND), || self.missing(cx)).await
    }
}
