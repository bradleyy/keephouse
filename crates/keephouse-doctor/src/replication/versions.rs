//! Versions, the setting that keeps data readable while they differ, and clocks.

use std::collections::BTreeMap;

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::{Query, literal};
use keephouse_core::{Error, Node, Result};
use serde::Deserialize;

use super::facts::{Look, RESTARTS};
use super::{Seen, finding, names};
use crate::Gaps;
use crate::gaps::shows_all_rows;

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

/// Year and month of a release, which is what decides about formats and defaults.
fn release(version: &str) -> Option<(u32, u32)> {
    let mut fields = version.trim_start_matches('v').split('.');
    Some((fields.next()?.parse().ok()?, fields.next()?.parse().ok()?))
}

pub(super) async fn compatibility_pin(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.basics(node)).await;
    let mut releases = Vec::new();
    for (node, basics) in &answers {
        match release(&basics.version) {
            Some(release) => releases.push((*node, release, basics)),
            None => gaps.add(&node.name, format!("cannot read its version `{}`", basics.version)),
        }
    }
    let Some(oldest) = releases.iter().map(|(_, release, _)| *release).min() else { return (Vec::new(), gaps) };
    let mut findings = Vec::new();
    for (node, _, basics) in releases.into_iter().filter(|(_, release, _)| *release > oldest) {
        match writes(look, node, oldest).await {
            Ok(writes) if writes.new_settings.is_empty() => {}
            Ok(writes) => findings.push(judge_pin(node, &basics.version, oldest, &writes)),
            Err(error) => gaps.add(&node.name, error),
        }
    }
    (findings, gaps)
}

#[derive(Deserialize)]
struct Writes {
    /// Settings for data on disk that came with a release after the oldest one and are in use.
    new_settings: Vec<String>,
    /// `compatibility` in each settings profile that has it.
    pins: Vec<String>,
}

/// How a server that is newer than `oldest` writes its data.
///
/// The configuration does not prove much: ClickHouse settles these settings when it starts, and only from the
/// profile that `<default_profile>` names, which no system table shows. So this asks for the values in use.
async fn writes(look: &Look<'_>, node: &Node, oldest: (u32, u32)) -> Result<Writes> {
    let query = Query::new(
        "SELECT
            (SELECT groupArray(concat(profile_name, ': ', ifNull(value, ''))) FROM system.settings_profile_elements
                WHERE setting_name = 'compatibility' AND profile_name IS NOT NULL) AS pins,
            arraySort(groupArray(s.name)) AS new_settings
        FROM system.merge_tree_settings AS s INNER JOIN (
            SELECT change.1 AS name, argMin(change.2, release) AS old, argMax(change.3, release) AS new
            FROM (
                SELECT arrayMap(n -> toUInt32OrZero(n), splitByChar('.', version)) AS release, arrayJoin(changes) AS change
                FROM system.settings_changes WHERE type = 'MergeTree'
            )
            WHERE release > [{year:UInt32}, {month:UInt32}] AND name NOT LIKE 'shared\\_merge\\_tree\\_%'
            GROUP BY name HAVING old != new
        ) AS c ON c.name = s.name
        WHERE s.value = c.new AND NOT s.changed",
    );
    let query = query.param("year", oldest.0).param("month", oldest.1);
    let read = ["merge_tree_settings", "settings_changes", "settings_profile_elements"];
    shows_all_rows(&*look.cx.sql, node, &read).await?;
    look.rows(node, query).await?.pop().ok_or_else(|| Error::Other("the server showed no settings".into()))
}

fn judge_pin(node: &Node, version: &str, oldest: (u32, u32), writes: &Writes) -> Finding {
    let old = format!("{}.{}", oldest.0, oldest.1);
    let pins = if writes.pins.is_empty() {
        "no settings profile has compatibility".to_owned()
    } else {
        format!(
            "compatibility per settings profile: {}. It is too new, was set after the server started, or is not in the \
             profile that <default_profile> names",
            writes.pins.join(", ")
        )
    };
    // From 26.12 on, `compatibility` alone would stop every query between the two versions.
    let joins = if oldest < (26, 12) && release(version).is_some_and(|own| own >= (26, 12)) {
        " and, beside it, <join_algorithm>direct,parallel_hash,hash</join_algorithm>"
    } else {
        ""
    };
    let count = writes.new_settings.len();
    let some = writes.new_settings.iter().take(5).map(String::as_str).collect::<Vec<_>>().join(", ");
    finding(
        Severity::Warning,
        &node.name,
        "this server is newer than others and writes data in formats that they may not be able to read",
        vec![
            format!("it runs {version}, the oldest server {old}"),
            pins,
            format!(
                "{count} settings for data on disk have values that came after {old}: {some}{}",
                if count > 5 { ", ..." } else { "" }
            ),
        ],
        format!(
            "Set <compatibility>{old}</compatibility>{joins} in the default profile and restart this server, or finish the \
             upgrade soon. On servers that are still to be upgraded set it before the new version starts for the first time"
        ),
    )
}

/// Replication, TTL and logs count in whole seconds, and time synchronisation keeps clocks far closer.
const SKEW_WARNING_MS: i64 = 1000;
const SKEW_CRITICAL_MS: i64 = 10_000;

pub(super) async fn clocks(look: &Look<'_>) -> Seen {
    let (answers, mut gaps) = look.servers_say(|node| look.basics(node)).await;
    let mut findings = Vec::new();
    let mut zones: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (node, basics) in &answers {
        zones.entry(basics.utc_offset_secs).or_default().push((*node, &basics.time_zone));
    }
    if zones.len() > 1 {
        findings.push(finding(
            Severity::Critical,
            "time zones",
            "the servers use different time zones, so replicas count their delay wrong by hours and a replica that is \
             behind can look healthy",
            zones
                .into_values()
                .map(|nodes| {
                    let zone = nodes.first().map_or("", |(_, zone)| zone.as_str());
                    format!("{zone}: {}", names(nodes.iter().map(|(node, _)| *node)))
                })
                .collect(),
            "Set the same <timezone> on every server, UTC by preference, and restart them one at a time",
        ));
    }

    if let Some(offsets) =
        offsets(look, &answers.iter().map(|(n, b)| (*n, b.server_uuid.as_str())).collect::<Vec<_>>(), &mut gaps).await
    {
        findings.extend(judge_offsets(&offsets));
    }
    (findings, gaps)
}

/// How far each server's clock is ahead of one of them, in milliseconds.
///
/// One server asks the others, because an answer that travels through the provider's command channel can
/// be seconds old. `now64()` is taken where the query starts and `nowInBlock64()` where it runs.
async fn offsets<'a>(look: &Look<'_>, servers: &[(&'a Node, &str)], gaps: &mut Gaps) -> Option<Vec<(&'a Node, i64)>> {
    #[derive(Deserialize)]
    struct Clock {
        server_uuid: String,
        ahead_ms: i64,
    }
    if servers.len() < 2 {
        return None;
    }
    // The servers may know different clusters. The one with the most machines reaches the most clocks.
    let mut clusters = Vec::new();
    let mut last = "no remote_servers has more than one machine of this cluster".to_owned();
    for (node, _) in servers {
        let hosts = match look.hosts(node).await {
            Ok(hosts) => hosts,
            // Another server may know them.
            Err(error) => {
                last = error.to_string();
                continue;
            }
        };
        let places = look.places(hosts.iter().map(|h| (h.host_name.as_str(), h.host_address.as_str()))).await;
        let mut sizes: BTreeMap<&str, usize> = BTreeMap::new();
        for host in hosts.iter().filter(|h| places.machine(&h.host_name).is_some()) {
            *sizes.entry(&host.cluster).or_default() += 1;
        }
        clusters.extend(sizes.into_iter().map(|(cluster, size)| (size, *node, cluster.to_owned())));
    }
    clusters.sort_by_key(|(size, ..)| std::cmp::Reverse(*size));
    for (_, node, cluster) in clusters.into_iter().filter(|(size, ..)| *size > 1).take(3) {
        let query = Query::new(format!(
            "SELECT toString(serverUUID()) AS server_uuid,
                min(toInt64(round((toFloat64(nowInBlock64(3)) - toFloat64(now64(3))) * 1000))) AS ahead_ms
            FROM clusterAllReplicas({}, system.one) GROUP BY server_uuid",
            literal(&cluster)
        ))
        // A server that hangs takes the connection and never says a word.
        .setting("skip_unavailable_shards", 1)
        .setting("connections_with_failover_max_tries", 1)
        .setting("connect_timeout_with_failover_ms", 2000)
        .setting("handshake_timeout_ms", 2000)
        .setting("receive_timeout", 5);
        match look.rows::<Clock>(node, query).await {
            Ok(clocks) => {
                let mut offsets = Vec::new();
                for (server, uuid) in servers {
                    match clocks.iter().find(|c| c.server_uuid == *uuid) {
                        Some(clock) => offsets.push((*server, clock.ahead_ms)),
                        None => {
                            gaps.add(&server.name, format!("{} got no answer from it over the native port", node.name))
                        }
                    }
                }
                return Some(offsets);
            }
            Err(error) => last = error.to_string(),
        }
    }
    gaps.add("", format!("the servers could not compare their clocks: {last}"));
    None
}

fn judge_offsets(offsets: &[(&Node, i64)]) -> Vec<Finding> {
    let mut sorted: Vec<_> = offsets.iter().map(|(_, ms)| *ms).collect();
    sorted.sort_unstable();
    // Most clocks are right, so the one in the middle is the one to compare with.
    let Some(middle) = sorted.get(sorted.len().saturating_sub(1) / 2).copied() else { return Vec::new() };
    let off = offsets.iter().map(|(node, ms)| (*node, ms - middle)).filter(|(_, ms)| ms.abs() > SKEW_WARNING_MS);
    off.map(|(node, ms)| {
        let severity = if ms.abs() > SKEW_CRITICAL_MS { Severity::Critical } else { Severity::Warning };
        let direction = if ms > 0 { "ahead of" } else { "behind" };
        finding(
            severity,
            &node.name,
            "the clock differs from the other servers, so replication delay, TTL and log times are wrong",
            vec![format!("{:.1} s {direction} the middle of {} servers", ms.abs() as f64 / 1000.0, offsets.len())],
            "Start time synchronisation on the machine, for example chronyd, and see that chronyc tracking reports a \
             small offset",
        )
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use keephouse_testkit::SimCluster;

    #[test]
    fn releases_are_compared_by_year_and_month() {
        assert_eq!(release("26.3.84.3"), Some((26, 3)));
        assert_eq!(release("v26.12.5.12-stable-ed34b36"), Some((26, 12)));
        assert_eq!(release("26.3"), Some((26, 3)));
        assert_eq!(release("latest"), None);
        assert!(release("26.12.1.1") > release("26.8.1.1"));
    }

    #[test]
    fn a_pin_for_26_12_also_keeps_the_old_join_algorithms() {
        let sim = SimCluster::shape(1, 1).build();
        let writes = Writes { new_settings: vec!["a".into()], pins: vec![] };
        let advice = |version, oldest| judge_pin(&sim.node("s1r1"), version, oldest, &writes).fix.unwrap();
        assert!(advice("26.12.5.12", (26, 8)).contains("</compatibility> and, beside it, <join_algorithm>direct,"));
        assert!(!advice("26.8.74.6", (26, 3)).contains("join_algorithm"));
        assert!(!advice("27.3.1.1", (26, 12)).contains("join_algorithm"));
    }

    #[test]
    fn the_odd_clock_out_is_named() {
        let sim = SimCluster::shape(2, 2).build();
        let nodes = ["s1r1", "s1r2", "s2r1", "s2r2"].map(|name| sim.node(name));
        let judged = |ms: [i64; 4]| -> Vec<_> {
            let found = judge_offsets(&nodes.iter().zip(ms).collect::<Vec<_>>());
            found.into_iter().map(|f| (f.subject, f.severity)).collect()
        };
        assert_eq!(judged([0, 12, 900, 30]), []);
        assert_eq!(judged([0, 12, 1100, 30]), [("s2r1".to_owned(), Severity::Warning)]);
        assert_eq!(judged([0, 12, -90_000, 30]), [("s2r1".to_owned(), Severity::Critical)]);
        // The server that asked is the one that is off.
        assert_eq!(judged([0, 5000, 5010, 5020]), [("s1r1".to_owned(), Severity::Warning)]);
    }
}
