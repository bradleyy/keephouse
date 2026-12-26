//! Who each server thinks it is, who its peers think it is, and what its machine's tags say.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::Query;
use keephouse_core::{Error, Node, Phase, Result};
use keephouse_server::system::{self, ClusterMember};
use serde::Deserialize;

use super::facts::{Basics, CHANGES_MACHINES, Look, NO_ADDRESS, Place, is_loopback};
use super::replicas::SEPARATE_TWINS;
use super::{Seen, ago, finding, names};
use crate::common::shell;
use crate::gaps::shows_all_rows;

pub(super) async fn macros(look: &Look<'_>) -> Seen {
    let ask = |node| async move {
        shows_all_rows(&*look.cx.sql, node, &["macros"]).await?;
        look.basics(node).await
    };
    let (answers, gaps) = look.servers_say(ask).await;
    let known: Vec<_> = answers.iter().map(|(node, basics)| (*node, &**basics)).collect();
    let mut findings = judge_macros(&known);
    for ((shard, replica), twins) in identities(&known).into_iter().filter(|(_, nodes)| nodes.len() > 1) {
        let mut evidence = vec![format!("shard {shard}, replica {replica}")];
        for (node, basics) in &twins {
            let holds = holds(look, node).await;
            evidence.push(format!("{} has {holds}, started {} ago", node.name, ago(basics.uptime_secs)));
        }
        findings.push(judge_twins(names(twins.iter().map(|(node, _)| *node)), evidence));
    }
    (findings, gaps)
}

/// What the replicated tables of a server hold.
async fn holds(look: &Look<'_>, node: &Node) -> String {
    #[derive(Deserialize)]
    struct Size {
        parts: u64,
        rows: u64,
    }
    let query = Query::new(
        "SELECT count() AS parts, sum(rows) AS rows FROM system.parts WHERE active
            AND (database, table) IN (SELECT database, name FROM system.tables WHERE engine LIKE 'Replicated%')",
    );
    match look.rows::<Size>(node, query).await.map(|mut rows| rows.pop()) {
        Ok(Some(Size { parts, rows })) => format!("{rows} rows in {parts} parts of replicated tables"),
        _ => "an unknown number of rows".into(),
    }
}

type Identities<'a> = BTreeMap<(&'a String, &'a String), Vec<(&'a Node, &'a Basics)>>;

fn identities<'a>(servers: &[(&'a Node, &'a Basics)]) -> Identities<'a> {
    let mut identities = Identities::new();
    for (node, basics) in servers {
        if let (Some(shard), Some(replica)) = (basics.macros.get("shard"), basics.macros.get("replica")) {
            identities.entry((shard, replica)).or_default().push((*node, *basics));
        }
    }
    identities
}

fn judge_twins(subject: String, evidence: Vec<String>) -> Finding {
    finding(
        Severity::Critical,
        subject,
        "two servers have the same shard and replica name: one stays read-only, or both take inserts and lack each \
         other's rows without an error",
        evidence,
        format!("Find out by the tags and the data which server the name belongs to. {SEPARATE_TWINS}"),
    )
}

fn judge_macros(servers: &[(&Node, &Basics)]) -> Vec<Finding> {
    let mut findings = Vec::new();
    for (node, basics) in servers {
        let missing: Vec<_> = ["shard", "replica"].into_iter().filter(|m| !basics.macros.contains_key(*m)).collect();
        if !missing.is_empty() {
            findings.push(finding(
                Severity::Warning,
                &node.name,
                "the server does not know its shard or replica name, so CREATE TABLE with {shard} or {replica} fails on it",
                vec![format!("missing macros: {}", missing.join(", "))],
                "Add them to <macros> in the server's configuration, with the values on the machine's tags",
            ));
        }
    }
    let identities = identities(servers);
    let mut uuids: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (node, basics) in servers {
        uuids.entry(&basics.server_uuid).or_default().push(*node);
    }
    let shared = |nodes: &Vec<&Node>| {
        identities.values().any(|same| nodes.iter().all(|n| same.iter().any(|(m, _)| m.id == n.id)))
    };
    for (uuid, nodes) in uuids.iter().filter(|(_, nodes)| nodes.len() > 1 && !shared(nodes)) {
        findings.push(finding(
            Severity::Warning,
            names(nodes.iter().copied()),
            "two servers have the same server UUID, so one was started from a copy of the other's disk or image",
            vec![format!("server UUID {uuid}")],
            "Stop the copy, delete the file uuid in its data directory, and start it again",
        ));
    }
    findings
}

pub(super) async fn remote_servers(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.hosts(node)).await;
    let known: Vec<_> = answers.iter().map(|(node, hosts)| (*node, hosts.as_slice())).collect();
    let lines = known.iter().flat_map(|(_, hosts)| hosts.iter());
    let places = look.places(lines.map(|h| h.host_name.as_str())).await;
    // While a machine comes or goes, the servers read the new list one after the other.
    let mut passing = judge_differences(&known);
    let mut findings = Vec::new();

    // A cluster without a single machine of ours describes something else.
    let ours: BTreeSet<_> = known
        .iter()
        .flat_map(|(_, hosts)| hosts.iter())
        .filter(|h| places.machine(&h.host_name).is_some())
        .map(|h| h.cluster.as_str())
        .collect();
    let mut strangers: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut unsafe_writes: BTreeSet<(&str, u32)> = BTreeSet::new();
    let mut unclear = BTreeSet::new();
    for (node, hosts) in &known {
        let mut shards: BTreeMap<_, Vec<&ClusterMember>> = BTreeMap::new();
        for host in hosts.iter().filter(|h| ours.contains(h.cluster.as_str())) {
            shards.entry((host.cluster.as_str(), host.shard_num)).or_default().push(host);
            match places.of(&host.host_name) {
                Place::Machine(_) => {}
                Place::Elsewhere => drop(strangers.entry(&host.host_name).or_default().insert(&node.name)),
                Place::Unclear(why) => drop(unclear.insert(why)),
            }
        }
        let doubled =
            shards.iter().filter(|(_, hosts)| hosts.len() > 1 && hosts.iter().any(|h| !h.internal_replication));
        unsafe_writes.extend(doubled.map(|(shard, _)| *shard));
        let own =
            hosts.iter().filter_map(|h| Some((h, places.machine(&h.host_name)?))).filter(|(_, n)| n.id == node.id);
        let own: Vec<_> = own.map(|(host, _)| host).collect();
        if own.is_empty()
            && let Some(Place::Unclear(why)) =
                hosts.iter().map(|h| places.of(&h.host_name)).find(|p| matches!(p, Place::Unclear(_)))
        {
            unclear.insert(why);
            continue;
        }
        if own.iter().any(|h| h.is_local) {
            continue;
        }
        let address = match own.first() {
            Some(own) => address_of(look, node, &own.host_name).await,
            None => Ok(String::new()),
        };
        passing.push(judge_own_place(node, own.first().copied(), address));
    }
    for why in unclear {
        gaps.add("", why);
    }
    passing.extend(strangers.into_iter().map(|(host, nodes)| {
        finding(
            Severity::Warning,
            host,
            "remote_servers names a host that is not a machine of this cluster: every ON CLUSTER statement waits for it, \
             and Distributed queries try it first",
            vec![format!("named on {}", nodes.into_iter().collect::<Vec<_>>().join(", "))],
            "Take the host out of remote_servers on every node, or tag its machine if it belongs to the cluster",
        )
    }));
    findings.extend(unsafe_writes.into_iter().map(|(cluster, shard)| {
        finding(
            Severity::Warning,
            format!("cluster {cluster}, shard {shard}"),
            "internal_replication is off: a Distributed table writes every row to each replica itself, so replicated tables \
             do the work twice and can end up with duplicates",
            vec!["internal_replication = false with more than one replica".into()],
            "Set <internal_replication>true</internal_replication> for the shard on every node",
        )
    }));
    look.allow_for(CHANGES_MACHINES, &mut passing).await;
    findings.extend(passing);
    (findings, gaps)
}

/// Lines of `remote_servers` that some servers have and others lack.
fn judge_differences(servers: &[(&Node, &[ClusterMember])]) -> Vec<Finding> {
    let mut lines: BTreeMap<_, BTreeMap<_, Vec<&Node>>> = BTreeMap::new();
    for (node, hosts) in servers {
        for h in *hosts {
            let line = (h.shard_num, &h.host_name, h.port, h.internal_replication);
            lines.entry(&h.cluster).or_default().entry(line).or_default().push(node);
        }
    }
    let mut findings = Vec::new();
    for (cluster, lines) in lines {
        let mut evidence = Vec::new();
        for ((shard, host, port, internal), nodes) in lines {
            let lacking: Vec<_> =
                servers.iter().map(|(n, _)| *n).filter(|n| !nodes.iter().any(|m| m.id == n.id)).collect();
            if !lacking.is_empty() {
                let mode = if internal { "" } else { ", internal_replication off" };
                evidence.push(format!(
                    "shard {shard}, {host}:{port}{mode}: on {}, not on {}",
                    names(nodes),
                    names(lacking)
                ));
            }
        }
        if !evidence.is_empty() {
            findings.push(finding(
                Severity::Warning,
                format!("cluster {cluster}"),
                "remote_servers differs between nodes, so the same Distributed query or ON CLUSTER statement reaches \
                 different servers depending on where it starts",
                evidence,
                "Give every node the same remote_servers. ClickHouse reads the change without a restart",
            ));
        }
    }
    findings
}

async fn address_of(look: &Look<'_>, node: &Node, host: &str) -> Result<String> {
    let asked = system::address_of(&*look.cx.sql, node, host);
    let late = |_| Error::Other("no answer within 5 s".into());
    tokio::time::timeout(Duration::from_secs(5), asked).await.map_err(late)?
}

/// `ON CLUSTER` runs on a server only when the server recognises itself in the list. `own` is its line there, and
/// `address` what the server finds for the host in it.
fn judge_own_place(node: &Node, own: Option<&ClusterMember>, address: Result<String>) -> Finding {
    let severity = if node.phase == Phase::Active { Severity::Warning } else { Severity::Info };
    let Some(own) = own else {
        return finding(
            severity,
            &node.name,
            "the server is not in its own remote_servers, so ON CLUSTER statements and Distributed queries leave it out",
            vec![format!("no line names {}", node.host)],
            "Add the node to remote_servers on every node",
        );
    };
    let name = format!("{}:{}", own.host_name, own.port);
    let leads = match address.as_deref() {
        Ok("") => format!("the server finds no address for {name}"),
        Ok(address) => format!("{name} resolved to {address}, which is not an address of this server"),
        Err(error) => format!("the server did not say where {name} leads: {error}"),
    };
    finding(
        severity,
        &node.name,
        "the server does not recognise itself in remote_servers, so it runs no ON CLUSTER statement",
        vec![leads],
        "The name must resolve to the machine itself, and the port must be the server's tcp_port. Correct the name service, \
         then restart the server",
    )
}

pub(super) async fn tags(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.basics(node)).await;
    let known: Vec<_> = answers.iter().map(|(node, basics)| (*node, &**basics)).collect();
    let mut findings = judge_tags(&known);
    for (node, _) in &answers {
        let hosts = match look.hosts(node).await {
            Ok(hosts) => hosts,
            Err(error) => {
                gaps.add(&node.name, error);
                continue;
            }
        };
        let Some(found) = judge_host_tag(node, &hosts) else { continue };
        match is_another_name(look, node, &hosts).await {
            Ok(true) => {}
            Ok(false) => findings.push(found),
            Err(error) => gaps.add(&node.name, format!("cannot compare the host on its tag: {error}")),
        }
    }
    if !look.keepers().is_empty() {
        match look.listed_ensemble().await {
            Ok(ensemble) => {
                ensemble.note_silent(look, &mut gaps);
                for node in look.keepers() {
                    let member = ensemble.members().iter().find(|m| ensemble.runs(m) == Some(&node.id));
                    if let Some(member) = member.filter(|m| Some(m.id) != node.keeper_id) {
                        let tag = node.keeper_id.map_or_else(|| "missing".into(), |id| id.to_string());
                        findings.push(mismatch(
                            node,
                            vec![format!("keeper-id: the tag is {tag}, Keeper has {}", member.id)],
                        ));
                    }
                }
            }
            Err(error) => gaps.add("", format!("the keeper-id tags were not compared: {error}")),
        }
    }

    let marked: Vec<_> =
        look.cx.topology.live().filter(|n| n.phase != Phase::Active || n.operation.is_some()).collect();
    if !marked.is_empty() {
        match look.operation().await {
            Ok(Some(_)) => {}
            Ok(None) => findings.extend(marked.into_iter().map(judge_leftover)),
            Err(error) => {
                gaps.add("", format!("nodes are marked by an operation, and its lock cannot be read: {error}"))
            }
        }
    }
    (findings, gaps)
}

fn judge_tags(servers: &[(&Node, &Basics)]) -> Vec<Finding> {
    let identities = identities(servers);
    let mut findings = Vec::new();
    for (node, basics) in servers {
        let pairs = [("shard", &node.shard), ("replica", &node.replica)];
        let evidence: Vec<_> = pairs
            .into_iter()
            .filter_map(|(name, tag)| {
                let said = basics.macros.get(name)?;
                let tagged = tag.as_deref().unwrap_or("missing");
                (tag.as_ref() != Some(said)).then(|| format!("{name}: the tag is {tagged}, the server says {said}"))
            })
            .collect();
        if evidence.is_empty() {
            continue;
        }
        let mut found = mismatch(node, evidence);
        if identities.values().any(|same| same.len() > 1 && same.iter().any(|(n, _)| n.id == node.id)) {
            found.fix = Some(
                "Leave the tags as they are: another server has the same shard and replica name, so it may be this server \
                 that is wrong. Correct what cluster/macros says about the two first"
                    .into(),
            );
        }
        findings.push(found);
    }
    findings
}

/// Whether a name that the server has for itself leads to the same place as the one on its tag.
async fn is_another_name(look: &Look<'_>, node: &Node, hosts: &[ClusterMember]) -> Result<bool> {
    let own = hosts.iter().filter(|h| h.is_local).map(|h| h.host_name.clone());
    let names: BTreeSet<_> = own.chain([node.host.clone()]).collect();
    let addresses = look.addresses(names.clone()).await?;
    let mut tagged = addresses.get(&node.host).cloned().unwrap_or_default();
    tagged.extend(node.address.clone());
    if addresses.iter().any(|(host, found)| *host != node.host && !found.is_disjoint(&tagged)) {
        return Ok(true);
    }
    match names.iter().find(|name| !addresses.contains_key(*name)) {
        Some(name) => Err(Error::Other(format!("nobody could say where {name} leads: {NO_ADDRESS}").into())),
        None => Ok(false),
    }
}

/// The name that peers use must lead to this machine, because kh moves it when it replaces the node.
fn judge_host_tag(node: &Node, hosts: &[ClusterMember]) -> Option<Finding> {
    // The stock configuration has a cluster of `localhost`, which is every machine's name for itself.
    let local = |h: &&ClusterMember| h.is_local && h.host_name != "localhost" && !is_loopback(&h.host_name);
    let own: BTreeSet<_> = hosts.iter().filter(local).map(|h| h.host_name.as_str()).collect();
    if own.is_empty() || own.contains(node.host.as_str()) || node.address.as_deref().is_some_and(|a| own.contains(a)) {
        return None;
    }
    let own = own.into_iter().collect::<Vec<_>>().join(", ");
    Some(mismatch(node, vec![format!("host: the tag is {}, remote_servers calls this server {own}", node.host)]))
}

fn mismatch(node: &Node, evidence: Vec<String>) -> Finding {
    finding(
        Severity::Critical,
        &node.name,
        "the machine's tags do not describe the server on it, so kh could act on the wrong machine",
        evidence,
        "Trust the server, and correct the keephouse: tags of this machine. If the values of two machines are swapped, \
         correct both before running any other kh command",
    )
}

fn judge_leftover(node: &Node) -> Finding {
    let phase = match node.phase {
        Phase::Joining => "joining",
        Phase::Active => "active",
        Phase::Retiring => "retiring",
    };
    let operation = node.operation.as_deref().unwrap_or("not recorded");
    finding(
        Severity::Warning,
        &node.name,
        "an operation started on this node and did not finish, and no kh is running",
        vec![format!("phase {phase}, operation {operation}")],
        "Run the same kh command again; it continues where it stopped",
    )
}

pub(super) async fn auto_scaling(look: &Look<'_>) -> Seen {
    let findings = look.cx.topology.live().filter_map(|node| {
        let group = node.tags.get("aws:autoscaling:groupName")?;
        Some(finding(
            Severity::Warning,
            &node.name,
            "the machine belongs to an Auto Scaling group, which can terminate it at any time and start an empty one",
            vec![format!("Auto Scaling group {group}")],
            format!(
                "Detach it and lower the group's size: aws autoscaling detach-instances --instance-ids {} \
                 --auto-scaling-group-name {} --should-decrement-desired-capacity",
                shell(node.id.as_str()),
                shell(group)
            ),
        ))
    });
    (findings.collect(), crate::Gaps::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use keephouse_testkit::SimCluster;

    fn line(host: &str) -> ClusterMember {
        ClusterMember {
            cluster: "main".into(),
            of_database: false,
            shard_num: 1,
            replica_num: 1,
            host_name: host.into(),
            port: 9000,
            is_local: true,
            internal_replication: true,
        }
    }

    #[test]
    fn a_server_that_does_not_find_itself_says_what_its_name_leads_to() {
        let node = SimCluster::shape(1, 2).build().node("s1r1");
        let evidence = |address| judge_own_place(&node, Some(&line("s1r1")), address).evidence.join("; ");
        let found = evidence(Ok("10.0.0.9".into()));
        assert_eq!(found, "s1r1:9000 resolved to 10.0.0.9, which is not an address of this server");
        assert_eq!(evidence(Ok(String::new())), "the server finds no address for s1r1:9000");
        let silent = evidence(Err(Error::Other("no answer".into())));
        assert_eq!(silent, "the server did not say where s1r1:9000 leads: no answer");
    }

    #[test]
    fn a_host_tag_is_not_compared_with_localhost() {
        let node = Node { host: "db-1.internal".into(), address: None, ..SimCluster::shape(1, 2).build().node("s1r1") };
        assert!(judge_host_tag(&node, &[line("localhost"), line("127.0.0.1")]).is_none());
        assert!(judge_host_tag(&node, &[line("localhost"), line("db-1.internal")]).is_none());
        let found = judge_host_tag(&node, &[line("localhost"), line("db-2.internal")]).unwrap();
        assert!(found.evidence[0].ends_with("remote_servers calls this server db-2.internal"), "{found:?}");
    }

    #[test]
    fn a_tag_is_not_corrected_to_a_name_that_two_servers_have() {
        let sim = SimCluster::shape(1, 2).build();
        let nodes = [sim.node("s1r1"), sim.node("s1r2")];
        let fixes = |names: [&str; 2]| -> Vec<_> {
            let basics = names.map(|name| Basics {
                version: String::new(),
                server_uuid: String::new(),
                uptime_secs: 1,
                time_zone: String::new(),
                utc_offset_secs: 0,
                macros: [("shard", "1"), ("replica", name)].map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
            });
            judge_tags(&nodes.iter().zip(&basics).collect::<Vec<_>>())
                .into_iter()
                .map(|f| (f.subject, f.fix.unwrap().split_whitespace().next().unwrap().to_owned()))
                .collect()
        };
        let said = |node: &str, first: &str| (node.to_owned(), first.to_owned());
        assert_eq!(fixes(["s1r1", "s1r2"]), []);
        assert_eq!(fixes(["s1r2", "s1r1"]), [said("s1r1", "Trust"), said("s1r2", "Trust")]);
        assert_eq!(fixes(["s1r1", "s1r1"]), [said("s1r2", "Leave")]);
    }
}
