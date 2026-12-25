//! A made-up cluster to run the shell against.

#![allow(dead_code, clippy::unwrap_used)] // Each test file uses its own part of this.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_cli::backend::{
    Backend, BackupPlace, Change, Details, Live, Made, Migrations, Prepared, Target, Verdict, Wish, backup, doctor,
    local, migrate,
};
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::event::Event;
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::keeper::{Keeper, Member, MemberStatus, Versioned};
use keephouse_core::lease::{Lease, NoLease};
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState, StopFlag};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, Error, Moment, Node, NodeId, NodeState, Phase, Refusal, Result, Role, Topology};
use keephouse_testkit::SimCluster;
use tokio::sync::mpsc::UnboundedSender;

/// The shell must never reach a provider itself.
struct Untouchable;

#[async_trait]
impl Cloud for Untouchable {
    async fn topology(&self, _: &ClusterName) -> Result<Topology> {
        unreachable!()
    }
    async fn mirror_blockers(&self, _: &NodeId) -> Result<Vec<Refusal>> {
        unreachable!()
    }
    async fn launch(&self, _: &LaunchRequest) -> Result<Node> {
        unreachable!()
    }
    async fn wait_ready(&self, _: &NodeId, _: Duration) -> Result<Node> {
        unreachable!()
    }
    async fn set_tags(&self, _: &NodeId, _: &BTreeMap<String, String>) -> Result<()> {
        unreachable!()
    }
    async fn traffic(&self, _: &NodeId) -> Result<Traffic> {
        unreachable!()
    }
    async fn detach_traffic(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn attach_traffic(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn point_name(&self, _: &str, _: &NodeId) -> Result<NameUpdate> {
        unreachable!()
    }
    async fn stop(&self, _: &NodeId, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn detach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn attach_disk(&self, _: &NodeId, _: &str, _: Duration) -> Result<()> {
        unreachable!()
    }
    async fn terminate(&self, _: RemovalPermit) -> Result<()> {
        unreachable!()
    }
}

#[async_trait]
impl Keeper for Untouchable {
    async fn members(&self, _: &Node) -> Result<Vec<Member>> {
        unreachable!()
    }
    async fn status(&self, _: &Node) -> Result<MemberStatus> {
        unreachable!()
    }
    async fn request_add(&self, _: &Node, _: &Member, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn request_remove(&self, _: &Node, _: u32) -> Result<()> {
        unreachable!()
    }
    async fn request_leadership(&self, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn get(&self, _: &Node, _: &str) -> Result<Option<Versioned>> {
        unreachable!()
    }
    async fn create(&self, _: &Node, _: &str, _: &str) -> Result<bool> {
        unreachable!()
    }
    async fn set(&self, _: &Node, _: &str, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
    async fn remove(&self, _: &Node, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
}

#[async_trait]
impl NodeExec for Untouchable {
    async fn run(&self, _: &Node, _: &Script) -> Result<Output> {
        unreachable!()
    }
    async fn put_file(&self, _: &Node, _: &str, _: &[u8], _: u32, _: &str) -> Result<()> {
        unreachable!()
    }
}

#[async_trait]
impl Sql for Untouchable {
    async fn query(&self, _: &Node, _: &Query) -> Result<Rows> {
        unreachable!()
    }
    async fn execute(&self, _: &Node, _: &Query) -> Result<()> {
        unreachable!()
    }
}

#[derive(Debug, Clone, Default)]
pub enum Does {
    #[default]
    Works,
    Fails,
    /// Is blocked before it runs.
    Refuses,
    /// Refuses when it runs, as a last check right before a machine is destroyed does.
    RefusesWhenRun,
    /// Loses the lock while it runs.
    LosesTheLock,
    /// Presses Ctrl-C while it looks at the cluster, and then says that it is ready.
    PressesCtrlCWhileLooking(UnboundedSender<()>),
    PressesCtrlCOnTheSecondLook(UnboundedSender<()>, Arc<AtomicBool>),
    /// Presses Ctrl-C, waits until that was noticed, and then finishes its work.
    PressesCtrlC(UnboundedSender<()>),
    /// Presses Ctrl-C twice and never ends.
    PressesCtrlCTwice(UnboundedSender<()>),
    /// Waits for a stop request and then finishes.
    WaitsForStop,
    Hangs,
    /// Hangs, and is given little time.
    RunsOutOfTime,
}

/// Outlives a run, as a real cluster does.
#[derive(Default)]
pub struct Cluster {
    pub done: Mutex<BTreeSet<String>>,
    /// Every step that ran, in order.
    pub ran: Mutex<Vec<String>>,
}

#[derive(Clone)]
pub struct FakeStep {
    pub id: &'static str,
    pub title: String,
    pub danger: Danger,
    pub does: Does,
    pub cluster: Arc<Cluster>,
}

#[async_trait]
impl Step for FakeStep {
    fn id(&self) -> &str {
        self.id
    }
    fn title(&self) -> String {
        self.title.clone()
    }
    fn danger(&self) -> Danger {
        self.danger
    }
    fn timeout(&self) -> Duration {
        if matches!(self.does, Does::RunsOutOfTime) { Duration::from_millis(20) } else { Duration::from_secs(600) }
    }
    async fn state(&self, _: &OpCx) -> Result<StepState> {
        if self.cluster.done.lock().unwrap().contains(self.id) {
            return Ok(StepState::Done);
        }
        match &self.does {
            Does::Refuses => return Ok(StepState::Blocked(vec![refusal()])),
            Does::PressesCtrlCOnTheSecondLook(_, looked) if !looked.swap(true, Ordering::SeqCst) => {}
            Does::PressesCtrlCWhileLooking(keyboard) | Does::PressesCtrlCOnTheSecondLook(keyboard, _) => {
                keyboard.send(()).unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            _ => {}
        }
        Ok(StepState::Ready)
    }
    async fn run(&self, cx: &OpCx) -> Result<()> {
        self.cluster.ran.lock().unwrap().push(self.id.into());
        cx.events.emit(Event::StepProgress { step: self.id.into(), message: "working on it".into() });
        match &self.does {
            Does::Fails => {
                return Err(Error::Exec {
                    node: "ch-1-2".into(),
                    status: "exit 1".into(),
                    stderr: "disk is full".into(),
                });
            }
            Does::RefusesWhenRun => return Err(refusal().into()),
            Does::LosesTheLock => return Err(Error::Locked("kh on host b".into())),
            Does::PressesCtrlC(keyboard) => {
                keyboard.send(()).unwrap();
                stopped(&cx.stop).await;
            }
            Does::PressesCtrlCTwice(keyboard) => {
                keyboard.send(()).unwrap();
                stopped(&cx.stop).await;
                keyboard.send(()).unwrap();
                std::future::pending::<()>().await;
            }
            Does::WaitsForStop => stopped(&cx.stop).await,
            Does::Hangs | Does::RunsOutOfTime => std::future::pending::<()>().await,
            _ => {}
        }
        self.cluster.done.lock().unwrap().insert(self.id.into());
        Ok(())
    }
}

fn refusal() -> Refusal {
    Refusal::new("last-healthy-replica", "only 0 other healthy replica(s) would remain")
        .with_fix("Add or repair a replica of this shard first")
}

async fn stopped(stop: &StopFlag) {
    while !stop.is_stopped() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A lock that cannot be given back, because Keeper is gone by then.
struct Unreturnable {
    /// Keeper does not even refuse.
    hangs: bool,
}

#[async_trait]
impl Lease for Unreturnable {
    async fn renew(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn finished(&self) -> Result<()> {
        Ok(())
    }
    async fn release(&self) -> Result<()> {
        if self.hangs {
            std::future::pending::<()>().await;
        }
        Err(Error::NotFound("a Keeper node to hold the lock".into()))
    }

    fn renewed_at(&self) -> Option<Moment> {
        None
    }
}

/// A lock that needs a while to write down that the operation reached its end. Somebody presses Ctrl-C meanwhile.
struct SlowEnd {
    lease: Arc<dyn Lease>,
    does: Does,
    stop: StopFlag,
}

#[async_trait]
impl Lease for SlowEnd {
    async fn renew(&self, step: &str) -> Result<()> {
        self.lease.renew(step).await
    }
    async fn finished(&self) -> Result<()> {
        match &self.does {
            Does::PressesCtrlC(keyboard) => {
                keyboard.send(()).unwrap();
                stopped(&self.stop).await;
            }
            Does::PressesCtrlCTwice(keyboard) => {
                keyboard.send(()).unwrap();
                stopped(&self.stop).await;
                keyboard.send(()).unwrap();
                std::future::pending::<()>().await;
            }
            _ => {}
        }
        self.lease.finished().await
    }
    async fn release(&self) -> Result<()> {
        self.lease.release().await
    }

    fn renewed_at(&self) -> Option<Moment> {
        self.lease.renewed_at()
    }
}

/// Answers from prepared values. What is not prepared is an error.
#[derive(Default)]
pub struct FakeBackend {
    pub cluster: Arc<Cluster>,
    pub steps: Vec<FakeStep>,
    pub will_not: Vec<String>,
    pub node: Option<Node>,
    pub resumed: bool,
    pub details: Option<Details>,
    pub status: Option<doctor::ClusterStatus>,
    pub report: Option<doctor::Report>,
    pub listed: Vec<doctor::Listed>,
    pub catalogue: Option<backup::Catalogue>,
    pub verified: Option<backup::Report>,
    pub plan: Option<migrate::Plan>,
    pub migrations: Option<migrate::Status>,
    pub check: Option<migrate::CheckReport>,
    pub comparison: Option<migrate::Comparison>,
    /// What happens while the hosts are compared.
    pub comparing: Does,
    pub new_file: Option<PathBuf>,
    pub made: Option<Made>,
    /// What making a migration still needs to know.
    pub question: Option<Refusal>,
    /// The schema that came with the last wish. It may hold keys, so it is not in `asked`.
    pub schema: Mutex<String>,
    pub local: Option<Vec<local::LocalNode>>,
    /// Never answer a question.
    pub hangs: bool,
    /// Keeps the lock. Without it there is none.
    pub keeper: Option<SimCluster>,
    /// What happens once the lock is taken.
    pub locking: Does,
    /// What happens while the end of the operation is written down.
    pub finishing: Does,
    /// What the cluster has become by the time the lock is taken.
    pub later: Option<Box<FakeBackend>>,
    /// How often the lock was asked for.
    pub begun: AtomicUsize,
    /// Everything it was asked for, after the name of the cluster.
    pub asked: Mutex<Vec<String>>,
}

impl FakeBackend {
    #[must_use]
    pub fn step(mut self, id: &'static str, title: &str, danger: Danger, does: Does) -> Self {
        self.steps.push(FakeStep { id, title: title.into(), danger, does, cluster: self.cluster.clone() });
        self
    }

    /// A replacement in five steps, the last of which cannot be undone.
    #[must_use]
    pub fn replacement() -> Self {
        let will_not = [
            "Destroy ch-1-2 unless another replica of its shard is healthy and has all of its data",
            "Take a second node out of service",
        ];
        let will_not = will_not.map(Into::into).into();
        Self { node: Some(node("ch-1-2", "1")), will_not, ..Self::default() }
            .step("check", "Check that shard 1 keeps a healthy replica", Danger::None, Does::Works)
            .step("launch", "Launch a machine like ch-1-2", Danger::Reversible, Does::Works)
            .step("copy", "Copy the schema and wait for all data parts", Danger::Reversible, Does::Works)
            .step("detach", "Stop sending clients to ch-1-2", Danger::Disruptive, Does::Works)
            .step("destroy", "Destroy the old machine i-0ch-1-2 and its disks", Danger::Destructive, Does::Works)
    }

    #[must_use]
    pub fn but(mut self, id: &str, does: Does) -> Self {
        self.steps.iter_mut().find(|s| s.id == id).unwrap().does = does;
        self
    }

    pub fn already(self, ids: &[&str]) -> Self {
        self.cluster.done.lock().unwrap().extend(ids.iter().map(ToString::to_string));
        self
    }

    pub fn ran(&self) -> Vec<String> {
        self.cluster.ran.lock().unwrap().clone()
    }

    /// `what` is all that the shell passed on.
    async fn answer<T: Clone>(&self, target: &Target, what: impl Debug, value: Option<&T>) -> Result<T> {
        self.asked.lock().unwrap().push(format!("{}: {what:?}", target.cluster));
        self.reply(value).await
    }

    async fn reply<T: Clone>(&self, value: Option<&T>) -> Result<T> {
        if self.hangs {
            std::future::pending::<()>().await;
        }
        value.cloned().ok_or_else(|| Error::NotFound("the answer".into()))
    }
}

#[async_trait]
impl Backend for FakeBackend {
    async fn prepare(&self, target: &Target, change: &Change, live: Live) -> Result<Prepared> {
        self.answer(target, change, Some(&())).await?;
        let steps = self.steps.iter().map(|s| Box::new(s.clone()) as Box<dyn Step>).collect();
        Ok(Prepared {
            plan: Plan { operation: "fake".into(), steps, will_not: self.will_not.clone() },
            cx: OpCx {
                cluster: target.cluster.clone(),
                clickhouse_cluster: target.config.clickhouse_cluster.clone(),
                cloud: Arc::new(Untouchable),
                exec: Arc::new(Untouchable),
                sql: Arc::new(Untouchable),
                keeper: Arc::new(Untouchable),
                lease: Arc::new(NoLease),
                events: live.events,
                stop: live.stop,
            },
            node: self.node.clone(),
            resumed: self.resumed,
            details: self.details.clone(),
        })
    }
    async fn begin(&self, target: &Target, change: &Change, _shown: &Prepared, live: Live) -> Result<Prepared> {
        self.begun.fetch_add(1, Ordering::SeqCst);
        let mut prepared = self.later.as_deref().unwrap_or(self).prepare(target, change, live).await?;
        if let Some(keeper) = &self.keeper {
            prepared.cx.lease = keeper.locked_cx("replace").await?.lease;
        }
        match &self.locking {
            Does::Fails | Does::Hangs => {
                prepared.cx.lease = Arc::new(Unreturnable { hangs: matches!(self.locking, Does::Hangs) });
            }
            Does::PressesCtrlC(keyboard) => {
                keyboard.send(()).unwrap();
                stopped(&prepared.cx.stop).await;
            }
            Does::PressesCtrlCTwice(keyboard) => {
                keyboard.send(()).unwrap();
                stopped(&prepared.cx.stop).await;
                keyboard.send(()).unwrap();
                std::future::pending::<()>().await;
            }
            _ => {}
        }
        let (does, stop) = (self.finishing.clone(), prepared.cx.stop.clone());
        prepared.cx.lease = Arc::new(SlowEnd { lease: prepared.cx.lease, does, stop });
        Ok(prepared)
    }
    async fn status(&self, target: &Target) -> Result<doctor::ClusterStatus> {
        self.answer(target, "status", self.status.as_ref()).await
    }
    fn checks(&self) -> Result<Vec<doctor::Listed>> {
        Ok(self.listed.clone())
    }
    async fn doctor(&self, target: &Target, wanted: &[String]) -> Result<doctor::Report> {
        self.answer(target, ("doctor", wanted), self.report.as_ref()).await
    }
    async fn backups(&self, target: &Target, place: &BackupPlace) -> Result<backup::Catalogue> {
        self.answer(target, ("backups", place), self.catalogue.as_ref()).await
    }
    async fn verify_backup(
        &self,
        target: &Target,
        place: &BackupPlace,
        name: &str,
        depth: backup::Depth,
    ) -> Result<backup::Report> {
        self.answer(target, ("verify", place, name, depth), self.verified.as_ref()).await
    }
    async fn plan_migrations(
        &self,
        target: &Target,
        files: &Migrations,
        goal: &migrate::Goal,
    ) -> Result<migrate::Plan> {
        self.answer(target, ("plan", files, goal), self.plan.as_ref()).await
    }
    async fn migrations(&self, target: &Target, files: &Migrations) -> Result<migrate::Status> {
        self.answer(target, ("migrations", files), self.migrations.as_ref()).await
    }
    async fn check_migrations(&self, target: &Target, files: &Migrations) -> Result<migrate::CheckReport> {
        self.answer(target, ("check", files), self.check.as_ref()).await
    }
    async fn compare_hosts(&self, target: &Target, files: &Migrations) -> Result<migrate::Comparison> {
        match &self.comparing {
            Does::Refuses => return Err(refusal().into()),
            Does::PressesCtrlC(keyboard) => {
                keyboard.send(()).unwrap();
                std::future::pending::<()>().await;
            }
            _ => {}
        }
        self.answer(target, ("compare", files), self.comparison.as_ref()).await
    }
    async fn settle_migration(&self, target: &Target, files: &Migrations, verdict: &Verdict) -> Result<()> {
        self.answer(target, ("settle", files, verdict), Some(&())).await
    }
    async fn new_migration(&self, dir: &Path, name: &str) -> Result<PathBuf> {
        self.asked.lock().unwrap().push(format!("no cluster: {:?}", ("new", dir, name)));
        self.reply(self.new_file.as_ref()).await
    }
    async fn make_migration(&self, target: &Target, files: &Migrations, wish: &Wish) -> Result<Made> {
        self.schema.lock().unwrap().clone_from(&wish.schema);
        if let Some(question) = &self.question {
            return Err(question.clone().into());
        }
        self.answer(target, ("make", files, wish), self.made.as_ref()).await
    }
    async fn local_status(&self, target: &Target) -> Result<Vec<local::LocalNode>> {
        self.answer(target, "local status", self.local.as_ref()).await
    }
}

pub fn node(name: &str, shard: &str) -> Node {
    Node {
        id: NodeId::new(format!("i-0{name}")),
        cluster: ClusterName::new("prod"),
        name: name.into(),
        roles: [Role::Server].into(),
        shard: Some(shard.into()),
        replica: Some(name.into()),
        keeper_id: None,
        host: format!("{name}.internal"),
        address: None,
        phase: Phase::Active,
        operation: None,
        data_disks: None,
        zone: Some("eu-west-1a".into()),
        machine_type: None,
        image: None,
        state: NodeState::Running,
        launched_at: None,
        tags: BTreeMap::new(),
    }
}

/// What a config file needs before a machine can be made.
pub const NEW_NODES: &str = "new_nodes = { interserver_password = \"/a\", cluster_secret = \"/b\" }\n";

/// A plan to run these migrations.
pub fn plans(migrations: Vec<migrate::PlannedMigration>) -> migrate::Plan {
    migrate::Plan {
        format: migrate::FORMAT,
        cluster: Some("main".into()),
        database: "shop".into(),
        hosts: vec!["ch-1-1:9000".into(), "ch-1-2:9000".into()],
        direction: migrate::Direction::Up,
        migrations,
        refusals: vec![],
        waits: vec![],
        warnings: vec![],
    }
}

/// A migration with one step.
pub fn planned(id: &str, undo: migrate::Undo) -> migrate::PlannedMigration {
    let step = migrate::PlannedStep {
        step: 1,
        line: 3,
        title: "ALTER TABLE events ADD COLUMN sku String".into(),
        fingerprint: "a1".into(),
        route: Some(migrate::Route::Once),
        rewrites: migrate::Rewrites::Nothing,
        undo,
        destroys: false,
        unsettled: false,
        cost: None,
        notes: vec![],
    };
    let file = format!("migrations/{id}.sql").into();
    migrate::PlannedMigration { id: id.into(), file, resumes: false, steps: vec![step] }
}

pub fn comparison(gaps: Vec<migrate::Gap>) -> migrate::Comparison {
    migrate::Comparison {
        format: migrate::FORMAT,
        cluster: Some("main".into()),
        database: "shop".into(),
        compared: vec!["ch-1-1:9000".into(), "ch-1-2:9000".into()],
        gaps,
        outstanding: vec![],
    }
}

pub fn gap(host: &str, message: &str, remedy: migrate::Remedy) -> migrate::Gap {
    migrate::Gap {
        host: host.into(),
        object: "shop.events".into(),
        what: migrate::What::Missing,
        cause: migrate::Cause::Joined,
        message: message.into(),
        remedy,
    }
}

pub fn draft() -> migrate::Draft {
    let step = migrate::DraftStep {
        title: "Give events the column code".into(),
        sql: "ALTER TABLE events ADD COLUMN code String".into(),
        rebuild: false,
        destroys: false,
        notes: vec!["Old rows get an empty text.".into()],
    };
    let copy = migrate::DraftStep {
        title: "Sort events by code".into(),
        sql: "CREATE TABLE events_new ...".into(),
        rebuild: true,
        destroys: true,
        notes: vec![],
    };
    migrate::Draft {
        format: migrate::FORMAT,
        name: "add_code".into(),
        steps: vec![step, copy],
        questions: vec![],
        notes: vec!["The setting index_granularity is not compared.".into()],
        contents: "ALTER TABLE events ADD COLUMN code String;\n".into(),
    }
}
