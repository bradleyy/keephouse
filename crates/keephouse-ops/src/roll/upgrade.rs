//! From one version to another, in two halves. See [`crate::roll`].

use std::collections::BTreeSet;

use futures_util::future::join_all;
use keephouse_bootstrap::{NodeFile, OLD_JOINS, RENAMED_JOIN, Version, compatibility_pin, keeper_compatibility_pin};
use keephouse_core::plan::{OpCx, Plan};
use keephouse_core::{Error, Node, Refusal, Result, Role};
use keephouse_server::system;

use super::blockers::{blockers, jumped_over};
use super::empty::BeforeStop;
use super::keeper::{FreshSnapshot, KeeperRuns, NEW_SNAPSHOTS};
use super::packages::{Packages, available};
use super::permit::permit;
use super::pin::{ConfigFile, PIN_PATH, ProvePin, WhileStopped, is_pinned};
use super::survey::{Survey, survey};
use super::trial::{PinFile, Trial};
use super::{
    Turn, UPGRADE, Upgrade, before_restart, boxed, cut_off, in_order, keeper_turn, leader_last, left_alone, line,
    machines_off, nodes_with, or_why, profile, refuse_other_start, server_turn, unseen, views,
};
use crate::begin::OperationId;
use crate::observe::Service;
use crate::steps::{CheckFit, Target};

/// The exact version that `wanted` stands for: four numbers, or a release line such as `26.8`.
///
/// A line means the version that is on its way already, if there is one, and otherwise the newest that
/// every node can install. Ask once, and use the answer from then on.
///
/// # Errors
/// When it is no version, too old, or when some node cannot install it.
pub async fn resolve(cx: &OpCx, service: Service, wanted: &str) -> Result<Version> {
    if wanted.split('.').count() != 2 {
        return wanted.parse();
    }
    let fits = |version: &Version| version.line() == wanted;
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let started = topology.live().filter_map(|n| OperationId::parse(n.operation.as_deref()?));
    let started =
        started.filter(|id| id.kind() == UPGRADE).filter_map(|id| id.subject().rsplit(' ').next()?.parse().ok());
    if let Some(version) = started.into_iter().find(fits) {
        return Ok(version);
    }
    let servers = nodes_with(&topology, Service::Server);
    let running = join_all(servers.iter().map(|node| system::server(cx.sql.as_ref(), node))).await;
    let running: BTreeSet<Version> =
        running.into_iter().filter_map(|server| server.ok()?.version.parse().ok()).collect();
    // Servers of two versions are half way to one of them, and Keeper follows the servers.
    if (running.len() > 1 || service == Service::Keeper)
        && let Some(version) = running.iter().rev().find(|version| fits(version))
    {
        return Ok(*version);
    }
    let found = available(cx, &nodes_with(&topology, service)).await?.into_iter().rev().find(fits);
    found.ok_or_else(|| {
        Error::NotFound(format!("a version `{wanted}` that is 26.3 or newer in the package repository of every node"))
    })
}

/// Plan the way to another version, one node at a time.
///
/// # Errors
/// [`Error::Refused`] when the step is too large, a changelog entry stands in the way, the version cannot
/// be installed everywhere, or rows could be lost.
pub async fn upgrade(cx: &OpCx, operation: &OperationId, request: &Upgrade) -> Result<Plan> {
    match request.service {
        Service::Server => upgrade_servers(cx, operation, request).await,
        Service::Keeper => upgrade_keeper(cx, operation, request).await,
    }
}

/// Refuses a cluster of more versions than an unfinished upgrade leaves, and steps that are too large.
fn refuse_versions(running: &BTreeSet<Version>, request: &Upgrade) -> Vec<Refusal> {
    let to = request.version;
    let mut refusals = Vec::new();
    let others: Vec<_> = running.iter().filter(|version| **version != to).map(ToString::to_string).collect();
    if others.len() > 1 {
        let reason = format!("nodes run {} already, and {to} would be one version more", others.join(" and "));
        refusals.push(
            Refusal::new("mixed-versions", reason)
                .with_fix("Finish the upgrade that was started: choose one of the versions that run"),
        );
    }
    let Some(oldest) = running.first() else { return refusals };
    if let Some((major, minor)) = jumped_over(line(*oldest), line(to)) {
        let reason = format!("from {} to {} is too far for servers that share a cluster", oldest.line(), to.line());
        let fix = format!("Go to {major}.{minor} first: `kh upgrade {major}.{minor}`");
        refusals.push(Refusal::new("version-gap", reason).with_fix(fix));
    }
    refusals
}

/// Refuses a version that some of these nodes cannot install.
async fn refuse_missing(cx: &OpCx, nodes: &[&Node], version: Version) -> Result<Vec<Refusal>> {
    if nodes.is_empty() || available(cx, nodes).await?.contains(&version) {
        return Ok(vec![]);
    }
    let reason = format!("the package repository of some node does not have ClickHouse {version}");
    let refusal = Refusal::new("version-not-available", reason);
    Ok(vec![refusal.with_fix("Check the version, and the repositories of the nodes")])
}

fn refuse_unmanaged(survey: &Survey) -> Option<Refusal> {
    let reason = format!("ClickHouse on {} was not installed with apt or dnf", survey.node.name);
    let refusal = Refusal::new("not-from-packages", reason);
    survey.fact("manager").is_none().then(|| refusal.with_fix("Install it from the ClickHouse repository first"))
}

/// Going back is possible only while the new version has written what the old one can read.
async fn refuse_downgrade(cx: &OpCx, surveys: &[Survey], request: &Upgrade) -> Vec<Refusal> {
    let to = request.version;
    let mut refusals = Vec::new();
    for survey in surveys {
        let Some(running) = survey.running.filter(|running| *running > to) else { continue };
        let name = &survey.node.name;
        if !request.downgrade {
            let reason = format!("{name} runs {running}, which is newer than {to}");
            refusals.push(Refusal::new("downgrade", reason).with_fix(
                "Ask for a downgrade by name, with --downgrade, if you mean it. The older version cannot read everything that the newer one \
                 writes: rows changed by a lightweight UPDATE can go back to their old values without an error, and parts \
                 with new formats do not load",
            ));
        } else if line(running) != line(to) {
            let pinned = match survey.pin() {
                Some(pin) if pin <= line(to) => is_pinned(cx, &survey.node, pin).await.unwrap_or(false),
                _ => false,
            };
            if !pinned {
                let reason = format!(
                    "{name} runs {running} without a compatibility pin for {}, so it may have written parts that {to} cannot \
                     read. Updates would be gone on every replica",
                    to.line()
                );
                refusals.push(
                    Refusal::new("no-way-back", reason)
                        .with_fix("Restore a backup into a cluster of the older version"),
                );
            }
        }
    }
    refusals
}

/// The pin for the time in which the servers do not all run the same version.
struct Pin {
    /// The oldest line that has to read what the others write.
    oldest: (u32, u32),
    file: Version,
}

/// Which pin the servers need, or already have.
fn choose_pin(surveys: &[Survey], running: &BTreeSet<Version>, to: Version) -> Result<Option<Pin>> {
    let lines = || running.iter().map(|version| line(*version));
    let left = surveys.iter().filter_map(Survey::pin).min();
    if let Some((major, minor)) = left
        && lines().min().is_some_and(|oldest| oldest > (major, minor))
        && lines().max().is_some_and(|newest| line(to) > newest)
    {
        let reason =
            format!("the last upgrade is not finished: its compatibility pin for {major}.{minor} is still there");
        return Err(Refusal::new("upgrade-not-finished", reason).with_fix("Run `kh upgrade --finish` first").into());
    }
    let needed = lines().min().filter(|oldest| *oldest < line(to));
    let Some(oldest) = left.or(needed) else { return Ok(None) };
    let file = format!("{}.{}.0.0", oldest.0, oldest.1).parse()?;
    Ok(Some(Pin { oldest, file }))
}

/// Refuses to pin a server again that has run without the pin of a finished upgrade. That is what a second half leaves
/// that was cut off: `kh` would take the pin for a way back, and the old version would lose rows on every replica.
fn refuse_released(
    surveys: &[Survey],
    running: &BTreeSet<Version>,
    loose: &[&str],
    (major, minor): (u32, u32),
    to: Version,
) -> Option<Refusal> {
    let is_left = surveys.iter().any(|s| s.pin().is_some());
    // On the way back each of them is refused by itself.
    let is_over = running.iter().chain([&to]).all(|version| line(*version) > (major, minor));
    let names = loose.join(", ");
    let reason = format!(
        "every server runs a newer version than {major}.{minor}, and {names} did so without the compatibility pin, as after a \
         `kh upgrade --finish` that was cut off. What was written there cannot be read by {major}.{minor} any more"
    );
    let refusal = Refusal::new("upgrade-not-finished", reason).with_fix("Run `kh upgrade --finish` first");
    (is_left && is_over && !loose.is_empty()).then_some(refusal)
}

async fn upgrade_servers(cx: &OpCx, operation: &OperationId, request: &Upgrade) -> Result<Plan> {
    let to = request.version;
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let (surveys, mut refusals) = survey(cx, &nodes_with(&topology, Service::Server), Service::Server).await;
    let (keepers, silent) = survey(cx, &nodes_with(&topology, Service::Keeper), Service::Keeper).await;
    refusals.extend(silent);
    refusals.extend(machines_off(&topology, operation));
    refusals.extend(unseen(&topology, &[Role::Server], operation));
    let running: BTreeSet<Version> = surveys.iter().filter_map(|s| s.running).collect();
    refusals.extend(surveys.iter().flat_map(|s| s.refusals(Service::Server, operation)));
    refusals.extend(keepers.iter().flat_map(|s| s.refusals(Service::Keeper, operation)));
    refusals.extend(refuse_versions(&running, request));
    refusals.extend(refuse_downgrade(cx, &surveys, request).await);
    refusals.extend(surveys.iter().filter_map(refuse_unmanaged));
    if let Some(oldest) = running.first() {
        refusals.extend(or_why(blockers(cx, &surveys, line(*oldest), to).await));
    }
    let old_keepers = keepers.iter().any(|s| s.running.is_none_or(|version| line(version) < NEW_SNAPSHOTS));
    let keeper_pin = line(to) >= NEW_SNAPSHOTS && old_keepers;
    if keeper_pin {
        refusals.extend(keepers.iter().filter_map(refuse_keeper_flags));
    }
    refusals.extend(keepers.iter().filter(|s| s.node.has_role(Role::Server)).filter_map(|s| {
        let running = s.running.filter(|running| line(*running) >= NEW_SNAPSHOTS && line(to) < NEW_SNAPSHOTS)?;
        let reason = format!(
            "Keeper on {} runs {running} and would start next as {to}, which cannot read its data",
            s.node.name
        );
        Some(Refusal::new("keeper-newer", reason).with_fix("There is no way back for Keeper"))
    }));
    let pin = match choose_pin(&surveys, &running, to) {
        Ok(pin) => pin,
        Err(Error::Refused(more)) => {
            refusals.extend(more);
            None
        }
        Err(error) => return Err(error),
    };
    // Whoever set `compatibility` himself keeps it, if it is old enough.
    let own = |s: &Survey| s.pin().is_none().then(|| s.fact("compatibility").map(ToOwned::to_owned)).flatten();
    let renames_join = pin.as_ref().is_some_and(|pin| pin.oldest < RENAMED_JOIN)
        && running.iter().chain([&to]).any(|version| line(*version) >= RENAMED_JOIN);
    if let Some(pin) = &pin {
        for survey in &surveys {
            let Some(value) = own(survey) else { continue };
            let mut numbers = value.split('.').map(str::parse::<u32>);
            let fits = matches!((numbers.next(), numbers.next()), (Some(Ok(a)), Some(Ok(b))) if (a, b) <= pin.oldest);
            if !fits {
                let reason = format!("the default profile of {} sets `compatibility` to {value}", survey.node.name);
                let fix = format!("Remove it for the upgrade, which needs {}.{} there", pin.oldest.0, pin.oldest.1);
                refusals.push(Refusal::new("compatibility-set", reason).with_fix(fix));
            } else if renames_join && survey.fact("join-algorithm").is_none() {
                let name = &survey.node.name;
                let reason = format!(
                    "with `compatibility` = {value} in the default profile of {name}, servers of 26.12 and older ones cannot \
                     query each other"
                );
                let fix = format!("Set `join_algorithm` to `{OLD_JOINS}` beside it until every server is upgraded");
                refusals.push(Refusal::new("join-algorithm", reason).with_fix(fix));
            }
        }
    }

    let mut loose = Vec::new();
    if let Some(Pin { oldest, .. }) = pin {
        let is_newer = |s: &&Survey| s.running.is_some_and(|version| line(version) > oldest);
        for survey in surveys.iter().filter(is_newer).filter(|s| !operation.owns(&s.node)) {
            match is_pinned(cx, &survey.node, oldest).await {
                Ok(true) => {}
                Ok(false) => loose.push(survey.node.name.as_str()),
                Err(error) => refusals.extend(or_why(Err(error))),
            }
        }
        refusals.extend(refuse_released(&surveys, &running, &loose, oldest, to));
    }
    let is_done =
        |s: &&Survey| s.running == Some(to) && !operation.owns(&s.node) && !loose.contains(&s.node.name.as_str());
    let (done, left): (Vec<_>, Vec<_>) = surveys.iter().partition(is_done);
    refusals.extend(before_restart(cx, &topology, &left, request.accept_outage).await);
    refusals.extend(or_why(refuse_missing(cx, &left.iter().map(|s| &s.node).collect::<Vec<_>>(), to).await));
    let permit = permit(operation, Service::Server, left, refusals)?;
    let left = in_order(permit.left, operation);

    // The pin on a server, for the version that starts there next. The operator's own one stays.
    let pin_for = |survey: &Survey, reader: Version| -> Result<Option<NodeFile>> {
        let Some(pin) = pin.as_ref().filter(|_| own(survey).is_none()) else { return Ok(None) };
        let is_free = survey.fact("join-algorithm").is_none_or(|own| own == OLD_JOINS);
        Ok(Some(compatibility_pin(pin.file, profile(survey)?, renames_join && is_free, reader)))
    };
    // An interrupted run has left the first ones. Every pin was in place before it touched a server.
    let (mut first, mut prepare, mut turns) = (Vec::new(), Vec::new(), Vec::new());
    for survey in &left {
        let target = &Target::of(&survey.node);
        let mut turn = Turn { version: Some(to), ..Turn::default() };
        turn.while_stopped.push(boxed(Packages::install(target, Service::Server, to, request.downgrade)));
        let (early, late) = (pin_for(survey, early_reader(survey, to))?, pin_for(survey, to)?);
        if let Some(late) = late.clone().filter(|_| late != early || operation.owns(&survey.node)) {
            turn.while_stopped.push(boxed(ConfigFile::place(target, &format!("compatibility pin for {to}"), late)));
        }
        if survey.node.has_role(Role::Keeper) {
            // The Keeper beside it runs the new version from its next start on, planned or not.
            let file = keeper_compatibility_pin();
            if keeper_pin {
                turn.while_stopped.push(boxed(ConfigFile::place(target, "Keeper compatibility pin", file)));
            } else if line(to) < NEW_SNAPSHOTS {
                turn.while_stopped.push(boxed(ConfigFile::remove(target, "Keeper compatibility pin", file.path)));
            }
        }
        if let Some(pin) = &pin {
            turn.after_start.push(boxed(ProvePin::new(target, pin.oldest, true)));
        }
        turn.at_the_end.push(boxed(Packages::hold(target, Service::Server, to)));
        let turn = server_turn(operation, &topology, &survey.node, turn);

        let file = late.map_or(PinFile::Keep, |file| PinFile::Write(file.contents));
        let mut trial = Trial::new(target, to, profile(survey)?, file);
        if let Some(pin) = &pin {
            trial = trial.proving(pin.oldest);
        }
        let get_ready = [
            boxed(Packages::download(target, Service::Server, to, request.downgrade)),
            BeforeStop::check(target, Service::Server, operation, trial),
        ];
        if operation.owns(&survey.node) {
            first.extend(get_ready.into_iter().chain(turn));
        } else {
            prepare.extend(get_ready);
            turns.extend(turn);
        }
    }
    let mut pins = Vec::new();
    if !turns.is_empty() {
        prepare.insert(0, boxed(CheckFit::all(operation)));
        // On all of them, before the first new server writes anything. An old server can start again at any
        // time until its turn comes, so each has to be able to start with its pin.
        for survey in surveys.iter().filter(|s| !operation.owns(&s.node)) {
            let target = &Target::of(&survey.node);
            let reader = early_reader(survey, to);
            let Some(file) = pin_for(survey, reader)? else { continue };
            if let Some(old) = survey.binary().filter(|binary| *binary != to) {
                // Going back, the pin is for the older version, and the newer one takes it as well.
                let trial = Trial::new(target, old, profile(survey)?, PinFile::Write(file.contents.clone()));
                prepare.push(BeforeStop::check(target, Service::Server, operation, trial));
            }
            pins.push(boxed(ConfigFile::place(target, "compatibility pin", file)));
        }
    }
    let steps = first.into_iter().chain(prepare).chain(pins).chain(turns).chain(permit.rest).collect();

    let mut will_not: Vec<_> = permit.will_not.into_iter().collect();
    will_not.extend(left_alone(Service::Server));
    will_not.extend(views::told(cx, &left, Some(to)).await);
    will_not.extend(cut_off(&topology, &surveys));
    if let Some(oldest) = running.first().filter(|oldest| line(**oldest) < line(to)) {
        will_not.push(format!(
            "Check your queries against the changelog from {} to {}. Only what stops a server or a table is checked",
            oldest.line(),
            to.line()
        ));
        will_not.push(
            "Check how long the cluster has run its version. Stay on each LTS line for at least \
             `replicated_deduplication_window_seconds`, or inserts that are sent again can count twice"
                .into(),
        );
    }
    if let Some(newest) = running.last().filter(|newest| **newest > to) {
        will_not.push(format!(
            "Undo what the compatibility pin does not cover. Tables, users and settings that only {newest} knows do not \
             load on {to}, and {to} cannot merge parts with the column statistics of {newest}"
        ));
    }
    if keepers.iter().any(|s| s.running.is_some_and(|version| version < to)) {
        will_not.push(format!("Upgrade Keeper. Run `kh upgrade {to} --keeper` afterwards"));
    }
    if let Some(Pin { oldest: (major, minor), .. }) = &pin {
        let way_back = if loose.is_empty() {
            "While it is there, you can go back to the old version, and new formats stay off".to_owned()
        } else {
            format!(
                "While it is there, new formats stay off. Do not go back to the old version all the same: {} ran without the \
                 pin, and may have written what {major}.{minor} cannot read",
                loose.join(", ")
            )
        };
        will_not.push(format!(
            "Remove the compatibility pin for {major}.{minor}. {way_back}. When you are sure, `kh upgrade --finish` removes it \
             and restarts the servers once more"
        ));
    }
    if renames_join {
        will_not.push(
            "Use the join algorithm `ie_join` while the pin is there. 26.12 has another name for it, which older servers do \
             not know"
                .into(),
        );
    }
    will_not.extend(surveys.iter().filter(|_| pin.is_some()).filter_map(|s| {
        Some(format!("Change `compatibility` = {} in the default profile of {}", own(s)?, s.node.name))
    }));
    will_not.extend(done.iter().map(|s| format!("Touch {}. It runs {to} already", s.node.name)));
    Ok(Plan { operation: operation.to_string(), steps, will_not })
}

/// The oldest version that may start on a server before or while its packages are replaced.
fn early_reader(survey: &Survey, to: Version) -> Version {
    survey.binary().into_iter().chain(survey.running).chain([to]).min().unwrap_or(to)
}

fn refuse_keeper_flags(survey: &Survey) -> Option<Refusal> {
    survey.fact("keeper-flags")?;
    let reason = format!(
        "Keeper on {} has the feature flag create_ttl or create_container on, and snapshots with such nodes cannot be read by \
         an old member",
        survey.node.name
    );
    Some(Refusal::new("keeper-flags", reason).with_fix("Switch the flag off until every member runs the new version"))
}

async fn upgrade_keeper(cx: &OpCx, operation: &OperationId, request: &Upgrade) -> Result<Plan> {
    let to = request.version;
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let (surveys, mut refusals) = survey(cx, &nodes_with(&topology, Service::Keeper), Service::Keeper).await;
    let running: BTreeSet<Version> = surveys.iter().filter_map(|s| s.running).collect();
    let is_shared = |s: &Survey| s.node.has_role(Role::Server);
    refusals.extend(machines_off(&topology, operation));
    refusals.extend(unseen(&topology, &[Role::Keeper], operation));
    refusals.extend(surveys.iter().flat_map(|s| s.refusals(Service::Keeper, operation)));
    refusals.extend(refuse_versions(&running, request));
    for survey in &surveys {
        let name = &survey.node.name;
        if let Some(running) = survey.running.filter(|running| *running > to) {
            let reason =
                format!("Keeper on {name} runs {running}, and an older Keeper cannot read the data of a newer one");
            refusals.push(Refusal::new("keeper-downgrade", reason).with_fix("Choose that version or a newer one"));
        } else if is_shared(survey) && survey.binary() != Some(to) {
            let binary = survey.binary().map_or_else(|| "an unknown version".into(), |version| version.to_string());
            let reason = format!("Keeper on {name} belongs to the server packages, and they have {binary}, not {to}");
            let fix = format!("Upgrade the servers first: `kh upgrade {to}`");
            refusals.push(Refusal::new("servers-first", reason).with_fix(fix));
        } else {
            refusals.extend(Some(survey).filter(|s| !is_shared(s)).and_then(refuse_unmanaged));
        }
    }
    // Those with a Keeper and other packages have been named already.
    let is_named = |node: &Node| surveys.iter().any(|s| s.node.id == node.id && s.binary() != Some(to));
    for node in nodes_with(&topology, Service::Server).into_iter().filter(|node| !is_named(node)) {
        let version = match system::server(cx.sql.as_ref(), node).await {
            Ok(server) => server.version,
            Err(error) => {
                refusals.extend(or_why(Err(error)));
                continue;
            }
        };
        if version.parse::<Version>().is_ok_and(|version| version < to) {
            let reason = format!("{} still runs {version}", node.name);
            let fix = format!("Upgrade the servers first: `kh upgrade {to}`");
            refusals.push(Refusal::new("servers-first", reason).with_fix(fix));
        }
    }
    let is_old = |version: Option<Version>| version.is_none_or(|version| line(version) < NEW_SNAPSHOTS);
    let pinned =
        line(to) >= NEW_SNAPSHOTS && surveys.iter().any(|s| is_old(s.running) || s.fact("keeper-pin").is_some());
    if pinned {
        refusals.extend(surveys.iter().filter_map(refuse_keeper_flags));
    }
    let (done, left): (Vec<_>, Vec<_>) =
        surveys.iter().partition(|s| s.running == Some(to) && !operation.owns(&s.node));
    let alone: Vec<_> = left.iter().filter(|s| !is_shared(s)).map(|s| &s.node).collect();
    refusals.extend(or_why(refuse_missing(cx, &alone, to).await));
    let permit = permit(operation, Service::Keeper, left, refusals)?;
    let left = leader_last(cx, &topology, permit.left, operation).await?;

    let pin = |survey: &Survey| {
        boxed(ConfigFile::place(&Target::of(&survey.node), "Keeper compatibility pin", keeper_compatibility_pin()))
    };
    let mut steps = Vec::new();
    if left.iter().any(|s| !operation.owns(&s.node)) && !left.iter().any(|s| operation.owns(&s.node)) {
        steps.push(boxed(CheckFit::all(operation)));
    }
    // They were started without the pin, so an old member could not take a snapshot from them.
    let mut early = surveys.iter().filter(|s| !is_old(s.running) && !operation.owns(&s.node)).collect::<Vec<_>>();
    early.retain(|_| pinned && permit.rest.is_empty() && surveys.iter().any(|s| is_old(s.running)));
    for survey in &early {
        steps.push(pin(survey));
        steps.push(boxed(FreshSnapshot::new(&Target::of(&survey.node))));
    }
    for survey in left.iter().filter(|s| !is_shared(s)) {
        steps.push(boxed(Packages::download(&Target::of(&survey.node), Service::Keeper, to, false)));
    }
    for survey in &left {
        let target = &Target::of(&survey.node);
        let mut turn = Turn::default();
        if !is_shared(survey) {
            turn.while_stopped.push(boxed(Packages::install(target, Service::Keeper, to, false)));
            turn.at_the_end.push(boxed(Packages::hold(target, Service::Keeper, to)));
        }
        if pinned && !early.iter().any(|s| s.node.id == survey.node.id) {
            // Not earlier: the old version does not start with it.
            turn.while_stopped.push(pin(survey));
        }
        turn.after_start.push(boxed(KeeperRuns::new(target, to)));
        steps.extend(keeper_turn(operation, &survey.node, turn));
    }
    steps.extend(permit.rest);

    let mut will_not: Vec<_> = permit.will_not.into_iter().collect();
    will_not.extend(left_alone(Service::Keeper));
    if pinned {
        will_not.push(
            "Remove the pin that keeps Keeper snapshots readable for the old version. `kh upgrade --finish` does that"
                .into(),
        );
    }
    will_not.push("Leave a way back. An older Keeper cannot read the data of a newer one".into());
    will_not.extend(done.iter().map(|s| format!("Touch {}. Its Keeper runs {to} already", s.node.name)));
    Ok(Plan { operation: operation.to_string(), steps, will_not })
}

/// Plan the second half of an upgrade: remove the pins, and restart the servers one at a time so that
/// their tables follow. There is no way back to the old version after that.
///
/// # Errors
/// [`Error::Refused`] while a server still runs another version, or a mutation is not finished.
pub async fn finish_upgrade(cx: &OpCx, operation: &OperationId, accept_outage: bool) -> Result<Plan> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    let (surveys, mut refusals) = survey(cx, &nodes_with(&topology, Service::Server), Service::Server).await;
    let (keepers, silent) = survey(cx, &nodes_with(&topology, Service::Keeper), Service::Keeper).await;
    refusals.extend(silent);
    refusals.extend(machines_off(&topology, operation));
    refusals.extend(unseen(&topology, &[Role::Server, Role::Keeper], operation));
    refusals.extend(surveys.iter().flat_map(|s| s.refusals(Service::Server, operation)));
    refusals.extend(keepers.iter().flat_map(|s| s.refusals(Service::Keeper, operation)));

    let running: BTreeSet<Version> = surveys.iter().filter_map(|s| s.running).collect();
    if running.len() > 1 {
        let versions: Vec<_> = running.iter().map(ToString::to_string).collect();
        let reason = format!("the servers run {}", versions.join(" and "));
        let fix = "Bring all of them to the new version with `kh upgrade` first";
        refusals.push(Refusal::new("mixed-versions", reason).with_fix(fix));
    }
    let left: Vec<_> = surveys.iter().filter(|s| s.pin().is_some() || operation.owns(&s.node)).collect();
    refusals.extend(left.iter().filter_map(|s| refuse_other_start(s, Service::Server)));
    for Survey { node, .. } in left.iter().filter(|s| s.running.is_some()) {
        let mutations = match system::unfinished_mutations(cx.sql.as_ref(), node).await {
            Ok(mutations) => mutations,
            Err(error) => {
                refusals.extend(or_why(Err(error)));
                continue;
            }
        };
        if !mutations.is_empty() {
            let reason = format!("{} mutations are not finished on {}", mutations.len(), node.name);
            let fix = "Wait for them, or cancel them with KILL MUTATION. `system.mutations` lists them";
            refusals.push(Refusal::new("mutations-running", reason).with_fix(fix));
        }
    }
    refusals.extend(before_restart(cx, &topology, &left, accept_outage).await);
    let permit = permit(operation, Service::Server, left, refusals)?;
    let left = in_order(permit.left, operation);
    let version = running.first().copied().or_else(|| surveys.iter().find_map(Survey::binary));
    let Some(version) = version else { return Err(Error::NotFound("a running server".into())) };

    let mut steps = Vec::new();
    for survey in &left {
        let target = &Target::of(&survey.node);
        // A setting that the pin has overridden comes back with the next start.
        let trial = Trial::new(target, version, profile(survey)?, PinFile::Drop);
        steps.push(BeforeStop::check(target, Service::Server, operation, trial));
    }
    let pinned_since = surveys.iter().filter_map(Survey::pin).min();
    for survey in &left {
        let target = &Target::of(&survey.node);
        // While it is stopped, so that its queries and its tables change together.
        let mut turn = Turn { version: Some(version), ..Turn::default() };
        turn.while_stopped
            .push(boxed(WhileStopped::new(target, ConfigFile::remove(target, "compatibility pin", PIN_PATH))));
        if let Some(line) = pinned_since {
            turn.after_start.push(boxed(ProvePin::new(target, line, false)));
        }
        steps.extend(server_turn(operation, &topology, &survey.node, turn));
    }

    let mut will_not: Vec<_> = permit.will_not.into_iter().collect();
    will_not.extend(left_alone(Service::Server));
    will_not.extend(views::told(cx, &left, Some(version)).await);
    will_not.extend(cut_off(&topology, &surveys));
    let waits = !permit.rest.is_empty();
    let old = keepers.iter().find(|s| s.running.is_none_or(|version| line(version) < NEW_SNAPSHOTS));
    let with_pin = keepers.iter().filter(|s| s.fact("keeper-pin").is_some() && !waits);
    match old {
        Some(old) if with_pin.clone().next().is_some() => will_not.push(format!(
            "Remove the pin of Keeper, because {} {}, then run this again",
            old.node.name,
            // Only one of this operation can be silent here. Others have been refused.
            old.running.map_or("does not say which version it runs. Look at it", |_| {
                "still runs an old version. Upgrade Keeper"
            })
        )),
        _ => steps.extend(with_pin.map(|s| {
            let path = keeper_compatibility_pin().path;
            boxed(ConfigFile::remove(&Target::of(&s.node), "Keeper compatibility pin", path))
        })),
    }
    steps.extend(permit.rest);
    if !left.is_empty() {
        will_not.push("Leave a way back. The old version cannot read what the servers write from now on".into());
    } else if !waits {
        will_not.push("Restart a server. None has the compatibility pin of an upgrade".into());
    }
    Ok(Plan { operation: operation.to_string(), steps, will_not })
}
