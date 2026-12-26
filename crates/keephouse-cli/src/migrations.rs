//! `kh migrate`: keephouse-migrate, over the connections of this cluster.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use keephouse_core::plan::{OpCx, StopFlag};
use keephouse_core::{Error, Refusal, Result, Role};
use keephouse_migrate::catchup::CatchUp;
use keephouse_migrate::cluster::Target as Servers;
use keephouse_migrate::generate::Schema;
use keephouse_migrate::operation::forward;
use keephouse_migrate::report::Event;
use keephouse_migrate::{Engine, Listener, Options, Request, Set, Source, files};

use crate::backend::migrate::{CheckReport, Comparison, Goal, Plan, Status};
use crate::backend::{Change, Details, Live, Made, Migrations, Prepared, Target, Verdict, Wish};
use crate::ops::here;
use crate::reach::{Reach, warn_of_open_password};

const TEMPLATE: &str = "\
-- What this changes, and why.

-- Statements end with ; and each is one step. Write no ON CLUSTER: it is added where it belongs.
";

/// Read the files. In a deployment an empty folder was forgotten, so it is no reason to say that all is done.
pub(crate) fn read(files: &Migrations) -> Result<Arc<Set>> {
    let set = read_if_there(files)?;
    if set.migrations.is_empty() {
        let reason = format!("there are no migrations in the folder {}", files.dir.display());
        let fix = "Name the folder with --dir. In a deployment, see whether it was left out of the image";
        return Err(Refusal::new("no-files", reason).with_fix(fix).into());
    }
    Ok(Arc::new(set))
}

/// As [`read`], for a command that writes the first file.
fn read_if_there(files: &Migrations) -> Result<Set> {
    if !files.dir.exists() {
        return Ok(Set::default());
    }
    Set::read(&[Source { scope: None, folder: files.dir.clone() }])
}

/// The plan of [`Change::Migrate`] or [`Change::RepairHosts`]. Its lease takes the lock when the first step starts, so
/// this serves before and after the operator has agreed.
pub(crate) async fn prepare(
    reach: &Reach,
    target: &Target,
    change: &Change,
    set: &Arc<Set>,
    live: Live,
) -> Result<Prepared> {
    let (operation, details, resumed) = match change {
        Change::Migrate { files, goal } => {
            let engine = Arc::new(engine(reach, target, files, Some(&live)).await?);
            let request = request(goal);
            let plan = engine.plan(set, &request).await?;
            let resumed = plan.migrations.iter().any(|migration| migration.resumes);
            (engine.operation(set.clone(), &request, &plan)?, Details::Migrations(plan), resumed)
        }
        Change::RepairHosts(files) => {
            let hosts = Arc::new(hosts(reach, target, files, Some(&live)).await?);
            let comparison = hosts.compare(set).await?;
            (hosts.operation(set.clone(), &comparison), Details::Hosts(comparison), false)
        }
        other => unreachable!("not a change of migrations: {other:?}"),
    };
    let cx = OpCx { lease: operation.lease, ..reach.op_cx(target, live) };
    Ok(Prepared { plan: operation.plan, cx, node: None, resumed, details: Some(details) })
}

pub(crate) async fn plan(reach: &Reach, target: &Target, files: &Migrations, set: &Set, goal: &Goal) -> Result<Plan> {
    engine(reach, target, files, None).await?.plan(set, &request(goal)).await
}

pub(crate) async fn status(reach: &Reach, target: &Target, files: &Migrations, set: &Set) -> Result<Status> {
    engine(reach, target, files, None).await?.status(set).await
}

pub(crate) async fn check(reach: &Reach, target: &Target, files: &Migrations, set: &Set) -> Result<CheckReport> {
    engine(reach, target, files, None).await?.check(set).await
}

pub(crate) async fn compare(reach: &Reach, target: &Target, files: &Migrations, set: &Set) -> Result<Comparison> {
    hosts(reach, target, files, None).await?.compare(set).await
}

pub(crate) async fn settle(
    reach: &Reach,
    target: &Target,
    files: &Migrations,
    set: &Set,
    verdict: &Verdict,
) -> Result<()> {
    let engine = engine(reach, target, files, None).await?;
    engine.settle(set, &verdict.migration, verdict.step, verdict.ruling).await
}

pub(crate) fn new(folder: &Path, name: &str) -> Result<PathBuf> {
    files::create(folder, name, TEMPLATE)
}

/// What `kh migrate make` is asked for, once its files and its schema are known to be good.
pub(crate) struct Declared {
    set: Set,
    schema: Schema,
}

pub(crate) fn declared(files: &Migrations, wish: &Wish) -> Result<Declared> {
    Ok(Declared { set: read_if_there(files)?, schema: Schema::parse(&wish.schema)? })
}

pub(crate) async fn make(
    reach: &Reach,
    target: &Target,
    files: &Migrations,
    declared: &Declared,
    wish: &Wish,
) -> Result<Made> {
    let engine = engine(reach, target, files, None).await?;
    let draft = engine.make(&declared.set, None, &declared.schema, &wish.answers).await?;
    let file = if wish.check {
        draft.check()?;
        None
    } else {
        draft.write(&files.dir, wish.name.as_deref())?
    };
    Ok(Made { draft, file })
}

fn request(goal: &Goal) -> Request {
    Request { goal: goal.clone(), ..Request::default() }
}

async fn engine(reach: &Reach, target: &Target, files: &Migrations, live: Option<&Live>) -> Result<Engine> {
    let (servers, options) = servers(reach, target, files, live).await?;
    Engine::connect(servers, options, listener(live)).await
}

async fn hosts(reach: &Reach, target: &Target, files: &Migrations, live: Option<&Live>) -> Result<CatchUp> {
    let (servers, options) = servers(reach, target, files, live).await?;
    CatchUp::connect(servers, options, listener(live)).await
}

/// Every server of the cluster with a connection of its own.
async fn servers(
    reach: &Reach,
    target: &Target,
    files: &Migrations,
    live: Option<&Live>,
) -> Result<(Servers, Options)> {
    let topology = reach.cloud.topology(&target.cluster).await?;
    warn_of_open_password(target, &topology);
    let nodes: Vec<_> = topology.with_role(Role::Server).cloned().collect();
    if nodes.is_empty() {
        return Err(Error::NotFound(format!("a ClickHouse server in the cluster {}", target.cluster)));
    }
    let cluster = Some(target.config.clickhouse_cluster.clone()).filter(|name| !name.is_empty());
    let servers = Servers { sql: reach.sql.clone(), nodes, cluster };
    let defaults = Options::default();
    let options = Options {
        place: here().await,
        wait_for_lock: files.wait.unwrap_or(defaults.wait_for_lock),
        // ClickHouse knows a host by its address, and people know it by the name that `kh status` shows.
        leave_behind: files
            .leave_behind
            .iter()
            .map(|name| topology.find(name).map_or_else(|| name.clone(), |node| node.host.clone()))
            .collect(),
        stop: live.map_or_else(StopFlag::default, |live| live.stop.clone()),
        ..defaults
    };
    Ok((servers, options))
}

/// A command that only looks shows no events, and its warnings go where all of `kh` go.
fn listener(live: Option<&Live>) -> Listener {
    match live {
        Some(live) => forward(live.events.clone()),
        None => Arc::new(|event| match event {
            Event::WaitingForLock { holder } => tracing::warn!("waiting for {holder}, who has the lock"),
            Event::Warning { message } => tracing::warn!("{message}"),
            _ => {}
        }),
    }
}
