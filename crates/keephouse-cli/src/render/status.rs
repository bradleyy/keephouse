//! `kh status`.

use keephouse_core::cloud::Traffic;
use keephouse_core::keeper::MemberRole;
use keephouse_core::{NodeState, Phase};

use super::{NOT_CHECKED, Page, Tone, list};
use crate::backend::doctor::{ClusterStatus, DiskStatus, Health, KeeperStatus, NodeStatus, Probe, TableStatus};
use crate::terminal::Look;

/// Replication always trails a little under writes.
const BRIEF_SECS: u64 = 60;

pub fn cluster(status: &ClusterStatus, look: Look) -> String {
    let mut page = Page::new(look);
    page.line(Tone::Heading, &format!("Cluster {}, {:.0}", status.cluster, status.checked_at));
    page.blank();
    if status.nodes.is_empty() {
        page.line(Tone::Caution, "No nodes found. Check the cluster name and the tags on the machines.");
        return page.finish();
    }
    let members = status.nodes.iter().filter(|n| n.keeper.is_some()).count();
    let leads = |n: &&NodeStatus| matches!(&n.keeper, Some(Probe::Seen(k)) if k.role == MemberRole::Leader);
    let leaders = status.nodes.iter().filter(leads).count();
    let rows: Vec<_> = status.nodes.iter().map(|n| row(n, members, leaders)).collect();
    page.table(&["SHARD", "NODE", "MACHINE", "VERSION", "REPLICA", "CLIENTS", "KEEPER"], &rows);
    page.blank();
    for shard in &status.shards {
        page.item(tone(shard.health), &format!("Shard {}: ", shard.shard), &shard.line);
    }
    page.item(tone(status.keeper.health), "Keeper: ", &status.keeper.line);
    for note in &status.notes {
        page.item(Tone::Caution, "Note: ", note);
    }
    list(&mut page, Tone::Caution, "Look at these:", &oddities(status));
    list(&mut page, Tone::Caution, "Could not check:", &unanswered(status));
    page.finish()
}

fn tone(health: Health) -> Tone {
    match health {
        Health::Healthy => Tone::Good,
        Health::Degraded | Health::Unknown => Tone::Caution,
        Health::Failing => Tone::Danger,
    }
}

type Cell = (Tone, String);

fn row(status: &NodeStatus, members: usize, leaders: usize) -> Vec<Cell> {
    let node = &status.node;
    let machine = match node.state {
        NodeState::Pending => (Tone::Caution, "starting"),
        NodeState::Running => (Tone::Plain, "running"),
        NodeState::Stopping => (Tone::Caution, "stopping"),
        NodeState::Stopped => (Tone::Danger, "stopped"),
        NodeState::Terminated => (Tone::Quiet, "gone"),
    };
    let none = || (Tone::Quiet, "-".to_owned());
    let unknown = || (Tone::Caution, NOT_CHECKED.to_owned());
    let (version, replica) = match &status.server {
        None => (none(), none()),
        Some(Probe::Unknown(_)) => ((Tone::Caution, "unknown".into()), unknown()),
        Some(Probe::Seen(server)) => (
            (Tone::Plain, server.version.clone()),
            match &server.tables {
                Probe::Seen(tables) => replica(tables),
                Probe::Unknown(_) => unknown(),
            },
        ),
    };
    let clients = match &status.traffic {
        // Who sends clients to a cluster without a load balancer is not known here.
        None | Some(Probe::Seen(Traffic::NoLoadBalancer)) => none(),
        Some(Probe::Unknown(_)) => unknown(),
        Some(Probe::Seen(Traffic::Serving)) => (Tone::Plain, "yes".into()),
        Some(Probe::Seen(Traffic::Registered(_))) => (Tone::Danger, "not all".into()),
        Some(Probe::Seen(Traffic::Draining)) => (Tone::Caution, "leaving".into()),
        Some(Probe::Seen(Traffic::Out)) => (Tone::Caution, "no".into()),
    };
    let keeper = match &status.keeper {
        None => none(),
        Some(Probe::Unknown(_)) => unknown(),
        Some(Probe::Seen(member)) => keeper(member, members, leaders),
    };
    vec![
        node.shard.clone().map_or_else(none, |s| (Tone::Plain, s)),
        (Tone::Plain, node.name.clone()),
        match node.phase {
            Phase::Active => (machine.0, machine.1.into()),
            Phase::Joining => (Tone::Caution, format!("{}, joining", machine.1)),
            Phase::Retiring => (Tone::Caution, format!("{}, retiring", machine.1)),
        },
        version,
        replica,
        clients,
        keeper,
    ]
}

/// The worst that is known. A replica that stopped reading the log has no delay and an empty queue, and one that lacks a
/// table has nothing to say about it, so no number proves anything alone.
fn replica(tables: &TableStatus) -> Cell {
    let all = tables.replicated;
    if !tables.same_replica_as.is_empty() {
        return (Tone::Danger, format!("same replica as {}", tables.same_replica_as.join(", ")));
    }
    if tables.readonly > 0 {
        return (Tone::Danger, format!("read-only: {} of {all} tables", tables.readonly));
    }
    if let Probe::Seen(missing @ 1..) = tables.missing {
        return (Tone::Danger, format!("lacks {missing} of {} tables", all + missing));
    }
    if let Probe::Seen(apart @ 1..) = tables.apart {
        return (Tone::Danger, format!("{apart} of {all} tables do not replicate"));
    }
    let queued = if tables.queue_size > 0 { format!(", {} queued", tables.queue_size) } else { String::new() };
    if let Probe::Seen(unread @ 1..) = tables.log_unread {
        return (Tone::Danger, format!("not pulling its log: {unread} unread{queued}"));
    }
    let (Probe::Seen(lag), Probe::Seen(_), Probe::Seen(waiting)) =
        (&tables.lag_secs, &tables.log_unread, &tables.waiting_secs)
    else {
        return (Tone::Caution, format!("lag unknown{queued}"));
    };
    if *lag > 0 {
        return (Tone::Caution, format!("{lag} s behind{queued}"));
    }
    if *waiting > BRIEF_SECS {
        return (Tone::Caution, format!("work waits for {waiting} s{queued}"));
    }
    let may_lack_some = matches!((&tables.missing, &tables.apart), (Probe::Unknown(_), _) | (_, Probe::Unknown(_)));
    match (all, may_lack_some) {
        (0, false) => (Tone::Plain, "no replicated tables".into()),
        (0, true) => (Tone::Caution, "no replicated tables".into()),
        (_, true) => (Tone::Caution, format!("keeps up, may lack tables{queued}")),
        (_, false) if queued.is_empty() => (Tone::Good, "in sync".into()),
        (_, false) => (Tone::Plain, format!("in sync{queued}")),
    }
}

/// `members` is how many nodes of the cluster run Keeper, and `leaders` how many of them say that they lead.
fn keeper(member: &KeeperStatus, members: usize, leaders: usize) -> Cell {
    let (tone, role) = match member.role {
        MemberRole::Leader if leaders > 1 => (Tone::Danger, "leader, not the only one"),
        MemberRole::Leader => (Tone::Plain, "leader"),
        MemberRole::Follower => (Tone::Plain, "follower"),
        MemberRole::Observer => (Tone::Plain, "observer"),
        MemberRole::Alone if members < 2 => (Tone::Plain, "the only member"),
        MemberRole::Alone => (Tone::Danger, "stuck: nobody follows"),
        MemberRole::Waiting => (Tone::Danger, "waits: serves nobody"),
    };
    // A member that was removed goes on calling itself a follower.
    match member.votes {
        Probe::Seen(false) if member.role != MemberRole::Observer => (Tone::Danger, format!("{role}, without a vote")),
        _ => (tone, role.into()),
    }
}

/// What was seen and does not fit together.
fn oddities(status: &ClusterStatus) -> Vec<String> {
    let mut odd = Vec::new();
    for NodeStatus { node, server, traffic, differences, .. } in &status.nodes {
        let disks = server.as_ref().and_then(seen).and_then(|server| seen(&server.disks));
        odd.extend(disks.into_iter().flatten().filter_map(|disk| {
            let fault = match disk {
                DiskStatus { is_broken: true, .. } => "is broken",
                DiskStatus { is_read_only: true, .. } => "is read-only",
                _ => return None,
            };
            Some(format!("{}: the disk {} at {} {fault}", node.name, disk.name, disk.path))
        }));
        if let Some(Probe::Seen(Traffic::Registered(why))) = traffic {
            odd.push(format!("{}: clients do not reach it through every load balancer: {why}", node.name));
        }
        if let Probe::Seen(differences) = differences {
            let or_none = |value: &Option<String>| value.clone().unwrap_or_else(|| "none".into());
            odd.extend(differences.iter().map(|d| {
                let (tags, live) = (or_none(&d.tags), or_none(&d.live));
                format!("{}: its tags say {} {tags}, and what runs there says {live}", node.name, d.what)
            }));
        }
    }
    odd
}

/// Every part of the status that nobody answered for, and why. Parts with the same reason are named together.
fn unanswered(status: &ClusterStatus) -> Vec<String> {
    let mut unknown = Vec::new();
    for NodeStatus { node, server, keeper, traffic, differences } in &status.nodes {
        let server = server.as_ref();
        let tables = server.and_then(seen).map(|server| &server.tables);
        let known = tables.and_then(seen);
        let parts = [
            ("ClickHouse", server.and_then(why)),
            ("disks", server.and_then(seen).and_then(|server| why(&server.disks))),
            ("tables", tables.and_then(why)),
            ("lag", known.and_then(|t| why(&t.lag_secs).or(why(&t.log_unread)).or(why(&t.waiting_secs)))),
            ("missing tables", known.and_then(|t| why(&t.missing))),
            ("Keeper paths", known.and_then(|t| why(&t.apart))),
            ("clients", traffic.as_ref().and_then(why)),
            ("Keeper", keeper.as_ref().and_then(why)),
            ("Keeper vote", keeper.as_ref().and_then(seen).and_then(|member| why(&member.votes))),
            ("tags", why(differences)),
        ];
        let mut told: Vec<(&str, Vec<&str>)> = Vec::new();
        for (part, reason) in parts.into_iter().filter_map(|(part, reason)| Some((part, reason?))) {
            match told.iter_mut().find(|(other, _)| *other == reason) {
                Some((_, parts)) => parts.push(part),
                None => told.push((reason, vec![part])),
            }
        }
        unknown.extend(told.into_iter().map(|(why, parts)| format!("{}, {}: {why}", node.name, parts.join(" and "))));
    }
    unknown
}

fn seen<T>(probe: &Probe<T>) -> Option<&T> {
    match probe {
        Probe::Seen(value) => Some(value),
        Probe::Unknown(_) => None,
    }
}

fn why<T>(probe: &Probe<T>) -> Option<&str> {
    match probe {
        Probe::Seen(_) => None,
        Probe::Unknown(reason) => Some(reason),
    }
}

/// The members of Keeper can all answer, and still nobody knows whether it works.
pub fn all_answered(status: &ClusterStatus) -> bool {
    !status.nodes.is_empty() && unanswered(status).is_empty() && status.keeper.health != Health::Unknown
}
