//! What keephouse-ops does to a cluster: replace, add, remove, restart and upgrade nodes, back up and restore, and give up
//! an operation.
//!
//! Every plan is made twice. [`prepare`] makes the one that is shown, and takes no lock. [`begin`] takes the lock and
//! makes it again.

mod first_boot;
mod held;

use async_trait::async_trait;
pub(crate) use first_boot::one_role;
use first_boot::{first_boot, settings};
use held::hold;
use keephouse_bootstrap::NodeSpec;
use keephouse_core::plan::{OpCx, Plan};
use keephouse_core::sql::Sql;
use keephouse_core::text::one_line;
use keephouse_core::{Error, Node, Result, tags};
use keephouse_ops::backup::{self, Place};
use keephouse_ops::begin::{self, Begun, MigrationLock, OperationId, abandon, begin_abandon};
use keephouse_ops::replace::{self, Replacement, Setup};
use keephouse_ops::roll::{self, Upgrade};
use keephouse_ops::scale::{self, Removal};

use crate::backend::{BackupPlace, Change, Details, Live, Prepared, Target};
use crate::blocking;
use crate::config::setting;
use crate::plan::changed;
use crate::reach::{Reach, warn_of_open_password};

pub(crate) fn place(target: &Target, place: &BackupPlace) -> Result<Place> {
    let region = target.config.region.as_deref();
    if place.location.starts_with("s3://") && region.is_none() {
        let setting = setting(target, "region");
        return Err(Error::Config(format!("an address with s3:// needs the region of the bucket. Set {setting}")));
    }
    Place::new(&place.location, region, &place.cluster)
}

pub(crate) async fn prepare(reach: &Reach, target: &Target, change: &Change, live: Live) -> Result<Prepared> {
    let cx = reach.op_cx(target, live);
    let details = match change {
        Change::CreateBackup { place: at, kind } => {
            Some(Details::Backup { name: backup::next_name(&cx, &place(target, at)?, *kind).await? })
        }
        Change::Upgrade { service, version, .. } => {
            Some(Details::Version { version: roll::resolve(&cx, *service, version).await? })
        }
        _ => None,
    };
    let begun = look(cx, target, change, details.as_ref()).await?;
    warn_of_open_password(target, &begun.topology);
    let (plan, node) = plan(target, change, &begun, details.as_ref()).await?;
    Ok(Prepared { plan, cx: begun.cx, node, resumed: begun.resumed, details })
}

pub(crate) async fn begin(
    reach: &Reach,
    target: &Target,
    change: &Change,
    shown: &Prepared,
    live: Live,
) -> Result<Prepared> {
    let settled = shown.details.as_ref();
    let begun = take(reach.op_cx(target, live), target, change, settled).await?;
    let planned = async {
        // To plan can take minutes, and somebody waits for the lock to be given back.
        if begun.cx.stop.is_stopped() {
            return Err(Error::Stopped { next: "the plan".into() });
        }
        if let (Change::CreateBackup { place: at, kind }, Some(Details::Backup { name })) = (change, settled)
            && !is_still_next(&begun.cx, &place(target, at)?, *kind, name).await?
        {
            return Err(changed().into());
        }
        plan(target, change, &begun, settled).await
    };
    match planned.await {
        Ok((plan, node)) => {
            let resumed = begun.resumed;
            Ok(Prepared { plan, cx: hold(begun), node, resumed, details: shown.details.clone() })
        }
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// What [`take`] would find, without the lock.
async fn look(cx: OpCx, target: &Target, change: &Change, settled: Option<&Details>) -> Result<Begun> {
    let begin::Preview { operation, topology, resumed } = match change {
        Change::RemoveNode { node, .. } => scale::preview_removal(&cx, node).await?,
        Change::Abandon => begin::preview_abandon(&cx).await?,
        _ => {
            let (kind, subject) = key(&cx, target, change, settled).await?;
            begin::preview(&cx, kind, &subject).await?
        }
    };
    Ok(Begun { cx, operation, topology, resumed })
}

/// Take the lock.
async fn take(cx: OpCx, target: &Target, change: &Change, settled: Option<&Details>) -> Result<Begun> {
    let here = here().await;
    match change {
        Change::RemoveNode { node, .. } => scale::begin_removal(cx, node, &here, &Migrations).await,
        Change::Abandon => begin_abandon(cx, &here).await,
        _ => {
            let (kind, subject) = key(&cx, target, change, settled).await?;
            begin::begin(cx, kind, &subject, &here, &Migrations).await
        }
    }
}

/// Kind and subject, by which a second run finds what the first one has begun.
async fn key(cx: &OpCx, target: &Target, change: &Change, settled: Option<&Details>) -> Result<(&'static str, String)> {
    Ok(match change {
        Change::ReplaceNode { node, .. } => (replace::KIND, name_of(cx, node).await?),
        Change::AddNode(roles) => (scale::ADD, roles.subject()),
        Change::Restart(request) => (roll::RESTART, request.subject()),
        Change::Upgrade { .. } => (roll::UPGRADE, upgrade(change, settled).subject()),
        Change::FinishUpgrade { .. } => (roll::FINISH_UPGRADE, roll::FINISH_UPGRADE_SUBJECT.to_owned()),
        Change::CreateBackup { .. } => (backup::CREATE, name(settled).to_owned()),
        Change::RestoreBackup { backup, wanted, .. } => (backup::RESTORE, wanted.subject(backup)),
        Change::PruneBackups { .. } => (backup::PRUNE, target.cluster.to_string()),
        other => unreachable!("not an operation of keephouse-ops: {other:?}"),
    })
}

/// The name of the backup that [`prepare`] has thought of.
fn name(settled: Option<&Details>) -> &str {
    match settled {
        Some(Details::Backup { name }) => name,
        other => unreachable!("not the name of a backup: {other:?}"),
    }
}

/// With the version that [`prepare`] has found.
fn upgrade(change: &Change, settled: Option<&Details>) -> Upgrade {
    match (change, settled) {
        (&Change::Upgrade { service, downgrade, accept_outage, .. }, Some(&Details::Version { version })) => {
            Upgrade { service, version, downgrade, accept_outage }
        }
        other => unreachable!("not an upgrade: {other:?}"),
    }
}

/// A replacement is found again by the name of its node. Whoever gave an id gives it again when that machine is gone,
/// and then the new one knows whose place it has.
async fn name_of(cx: &OpCx, node: &str) -> Result<String> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    if let Some(found) = topology.find(node) {
        return Ok(found.name.clone());
    }
    let successor = topology.live().find(|n| n.tags.get(tags::OP_REPLACES).is_some_and(|id| id == node));
    let operation = successor.and_then(|n| OperationId::parse(n.operation.as_deref()?));
    let replacement = operation.filter(|operation| operation.kind() == replace::KIND);
    Ok(replacement.map_or_else(|| node.to_owned(), |operation| operation.subject().to_owned()))
}

/// Whether a backup may still have the name that was shown. An hour may have passed, and others make backups too. A
/// name is a moment, so the next free one is always later.
async fn is_still_next(cx: &OpCx, place: &Place, kind: backup::Kind, name: &str) -> Result<bool> {
    let catalogue = backup::list(cx, place).await?;
    let newest = catalogue.backups.last().map(|backup| backup.name.as_str());
    // An older name is a backup that somebody has begun and not finished.
    Ok(newest.is_none_or(|newest| newest < name) && *backup::next_name(cx, place, kind).await? >= *name)
}

/// The steps, and the node that they are about.
async fn plan(
    target: &Target,
    change: &Change,
    begun: &Begun,
    settled: Option<&Details>,
) -> Result<(Plan, Option<Node>)> {
    let Begun { cx, operation, topology, .. } = begun;
    let plan = match change {
        Change::ReplaceNode { policy, .. } => {
            let user_data = |spec: &NodeSpec| first_boot(target, spec);
            let setup = Setup { user_data: &user_data, settings: settings(target)? };
            let Replacement { plan, node } = replace::plan(begun, *policy, &setup).await?;
            return Ok((plan, Some(node)));
        }
        Change::RemoveNode { node, policy } => {
            let Removal { plan, node } = scale::remove(cx, topology, operation, node, *policy).await?;
            return Ok((plan, Some(node)));
        }
        Change::AddNode(roles) => {
            let user_data = |spec: &NodeSpec| first_boot(target, spec);
            let setup = Setup { user_data: &user_data, settings: settings(target)? };
            scale::add(cx, topology, operation, roles, &setup).await?
        }
        Change::Restart(request) => {
            let node = request.node.as_ref().and_then(|node| topology.find(node)).cloned();
            return Ok((roll::restart(cx, operation, request).await?, node));
        }
        Change::Upgrade { .. } => roll::upgrade(cx, operation, &upgrade(change, settled)).await?,
        Change::FinishUpgrade { accept_outage } => roll::finish_upgrade(cx, operation, *accept_outage).await?,
        Change::Abandon => abandon(cx, topology, operation).await?,
        Change::CreateBackup { place: at, .. } => backup::create(cx, &place(target, at)?, name(settled)).await?,
        Change::RestoreBackup { place: at, backup, wanted } => {
            backup::restore(cx, topology, operation, &place(target, at)?, backup, wanted).await?
        }
        Change::PruneBackups { place: at, keep } => backup::prune(cx, &place(target, at)?, *keep).await?,
        other => unreachable!("not an operation of keephouse-ops: {other:?}"),
    };
    Ok((plan, None))
}

/// The lock of schema migrations is in ClickHouse, because they cannot reach Keeper.
struct Migrations;

#[async_trait]
impl MigrationLock for Migrations {
    async fn holder(&self, sql: &dyn Sql, servers: &[Node]) -> Result<Option<String>> {
        keephouse_migrate::at_work(sql, servers).await
    }
}

/// Where this runs, for whoever finds the lock taken.
pub(crate) async fn here() -> String {
    let name = blocking(|| std::process::Command::new("uname").arg("-n").output()).await;
    let name = name
        .ok()
        .and_then(|name| name.ok())
        .map(|name| one_line(String::from_utf8_lossy(&name.stdout)))
        .filter(|name| !name.is_empty());
    format!("process {} on {}", std::process::id(), name.as_deref().unwrap_or("a computer without a name"))
}
