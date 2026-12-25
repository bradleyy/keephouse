//! Versions and time zones that differ between nodes.

use std::collections::BTreeMap;

use keephouse_core::Node;
use keephouse_core::check::{Finding, Severity};

use super::facts::{Look, RESTARTS};
use super::{Seen, finding, names};

pub(super) async fn mixed(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.basics(node)).await;
    let mut findings = Vec::new();
    findings.extend(judge_versions("ClickHouse", answers.iter().map(|(node, b)| (*node, b.version.as_str()))));
    match look.ensemble().await {
        Ok(ensemble) => {
            ensemble.note_silent(look, &mut gaps);
            let known = ensemble.statuses.iter().filter_map(|(id, s)| Some((id, s.as_ref().ok()?)));
            let nodes = known.filter_map(|(id, s)| Some((look.keepers().into_iter().find(|n| n.id == *id)?, s)));
            findings.extend(judge_versions("Keeper", nodes.map(|(node, s)| (node, s.version.as_str()))));
        }
        Err(error) => gaps.add("Keeper", error),
    }
    look.allow_for(RESTARTS, &mut findings).await;
    (findings, gaps)
}

fn judge_versions<'a>(what: &str, versions: impl Iterator<Item = (&'a Node, &'a str)>) -> Option<Finding> {
    let mut nodes: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (node, version) in versions {
        nodes.entry(version).or_default().push(node);
    }
    (nodes.len() > 1).then(|| {
        finding(
            Severity::Warning,
            what,
            "the nodes run different versions, which is safe only during an upgrade",
            nodes.into_iter().map(|(version, nodes)| format!("{version}: {}", names(nodes))).collect(),
            "Finish the upgrade: kh upgrade continues where it stopped",
        )
    })
}

pub(super) async fn time_zones(look: &Look<'_>) -> Seen {
    let (answers, gaps) = look.servers_say(|node| look.basics(node)).await;
    let mut zones: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (node, basics) in &answers {
        zones.entry(basics.utc_offset_secs).or_default().push((*node, &basics.time_zone));
    }
    if zones.len() < 2 {
        return (Vec::new(), gaps);
    }
    let found = finding(
        Severity::Critical,
        "time zones",
        "the servers use different time zones, so replicas count their delay wrong by hours and a replica that is behind \
         can look healthy",
        zones
            .into_values()
            .map(|nodes| format!("{}: {}", nodes[0].1, names(nodes.iter().map(|(node, _)| *node))))
            .collect(),
        "Set the same <timezone> on every server, UTC by preference, and restart them one at a time",
    );
    (vec![found], gaps)
}
