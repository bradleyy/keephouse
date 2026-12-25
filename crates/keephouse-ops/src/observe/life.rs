//! Whether a server that this operation has stopped, or given up, is alive all the same.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::plan::OpCx;
use keephouse_core::text::brief;
use keephouse_core::{Node, NodeId, NodeState, Refusal, Result, Topology};
use keephouse_server::system;
use tokio::time::{sleep, timeout};

use super::{Activity, PATIENCE, Service, hosts, is_its_name, replica_path, service_state, shard_peers};

/// What shows that a server is alive, or may be.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Sign {
    /// It can be asked, so it can be emptied.
    Reachable(String),
    /// Nobody here reaches it. This is what its peers see of it, or why they cannot tell.
    Heard(String),
}

/// The rule of [`only_heard`]. It may be gone in a moment: Keeper shows a server that has died as active until its
/// session ends, half a minute later.
pub(crate) const ONLY_HEARD: &str = "server-is-back";

/// For [`Sign::Heard`].
pub(crate) fn only_heard(node: &Node, why: &str) -> Refusal {
    Refusal::new(ONLY_HEARD, format!("{} does not answer here, and {why}", node.name)).with_fix(format!(
        "Repair the way to machine {}, or stop it at the provider if you give it up. Then run the command again",
        node.id
    ))
}

/// One look at the machine, and at what its peers see in Keeper when it cannot be asked. The way from here to it
/// may be broken while everybody else can use it.
pub(crate) async fn sign_of_life(cx: &OpCx, topology: &Topology, node: &Node) -> Option<Sign> {
    match node.state {
        NodeState::Pending => return Some(Sign::Reachable("its machine starts".into())),
        NodeState::Running => {}
        NodeState::Stopping | NodeState::Stopped | NodeState::Terminated => return None,
    }
    let (answer, service) = tokio::join!(
        timeout(PATIENCE, system::server(cx.sql.as_ref(), node)),
        timeout(PATIENCE, service_state(cx.exec.as_ref(), node, Service::Server))
    );
    if matches!(answer, Ok(Ok(_))) {
        return Some(Sign::Reachable("ClickHouse on it answers".into()));
    }
    match service {
        Ok(Ok(state)) if state.activity == Activity::Stopped => None,
        Ok(Ok(_)) => Some(Sign::Reachable("ClickHouse on it runs".into())),
        _ => heard(cx, topology, node).await.map(Sign::Heard),
    }
}

/// Tables may call their replicas something else than the tag of the machine does. So a replica belongs to it also
/// when Keeper has its host for it.
async fn heard(cx: &OpCx, topology: &Topology, node: &Node) -> Option<String> {
    let peers: Vec<_> = shard_peers(topology, node).into_iter().filter(|n| n.state == NodeState::Running).collect();
    let answers = join_all(peers.iter().map(|peer| timeout(PATIENCE, system::replicas(cx.sql.as_ref(), peer)))).await;
    let answers = peers.into_iter().zip(answers).filter_map(|(peer, tables)| Some((peer, tables.ok()?.ok()?)));
    // One without Keeper knows of nobody.
    let knows = |tables: &Vec<system::Replica>| tables.iter().any(|table| table.total_replicas > 0);
    let answers: Vec<_> = answers.filter(|(_, tables)| knows(tables)).collect();
    if answers.is_empty() {
        return Some("no server of its shard can say whether Keeper hears of it".into());
    }
    let tables = || answers.iter().flat_map(|(peer, tables)| tables.iter().map(move |table| (*peer, table)));
    let used: BTreeSet<_> = tables().map(|(_, t)| (t.zookeeper_path.as_str(), t.replica_name.as_str())).collect();
    let mut others = BTreeMap::new();
    for (peer, table) in tables() {
        for (name, active) in &table.replica_is_active {
            let key = (table.zookeeper_path.as_str(), name.as_str());
            if !used.contains(&key) {
                others.entry(key).or_insert((peer, table, *active));
            }
        }
    }
    let asked = hosts(cx, others.iter().map(|(key, (peer, ..))| (*peer, *key)));
    let hosts = match timeout(PATIENCE, asked).await {
        Ok(Ok(hosts)) => hosts,
        Ok(Err(error)) => return Some(format!("nobody can say which replicas are on it: {}", brief(error))),
        Err(_) => return Some("nobody can say in time which replicas are on it".into()),
    };
    let (mut has_any, mut unclear) = (false, None);
    for ((path, name), (peer, table, active)) in others {
        let host = hosts.get(&replica_path(path, name));
        let is_its = is_its_name(node, name) || host == Some(&node.host);
        has_any |= is_its;
        if is_its && active {
            return Some(format!("{} sees in Keeper that it is alive. It may take rows", peer.name));
        }
        let mut machines = topology.live().filter(|n| n.id != node.id);
        if active && !machines.any(|n| Some(&n.host) == host || is_its_name(n, name)) {
            let (table, of) = (format!("{}.{}", table.database, table.table), host.map_or("an unknown host", |h| h));
            unclear = Some(format!("the replica {name} of {table}, on {of}, is active and may be the one on it"));
        }
    }
    unclear.or_else(|| (!has_any).then(|| "Keeper has no replica that is known to be on it".into()))
}

/// The machine with this id in a fresh topology. `None` when it is gone.
///
/// The provider shows a machine for a while after its end. When it does not list one at all, it may have left it out
/// of one answer, so it is asked again.
pub(crate) async fn find_or_gone(cx: &OpCx, id: &NodeId) -> Result<(Topology, Option<Node>)> {
    let mut topology = cx.cloud.topology(&cx.cluster).await?;
    if topology.nodes.iter().all(|n| n.id != *id) {
        sleep(Duration::from_secs(5)).await;
        topology = cx.cloud.topology(&cx.cluster).await?;
    }
    let node = topology.live().find(|n| n.id == *id).cloned();
    Ok((topology, node))
}

#[cfg(test)]
mod tests {
    use keephouse_testkit::{Fault, Kind, On, SimCluster};

    use super::*;
    use crate::testing::{cluster, set};

    async fn sign(sim: &SimCluster) -> Option<Sign> {
        let cx = sim.op_cx();
        let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
        sign_of_life(&cx, &topology, topology.find("s1r1").unwrap()).await
    }

    /// Nobody here reaches `s1r1`, and nobody knows why.
    fn cut_off() -> SimCluster {
        let sim = cluster();
        for kind in [Kind::Run, Kind::Query] {
            sim.inject(On::next(kind).matching("s1r1 ").always(), Fault::Fails("no way there".into()));
        }
        sim
    }

    #[tokio::test(start_paused = true)]
    async fn a_server_is_dead_only_when_somebody_knows_that() {
        let runs = |sim: &SimCluster, runs: bool| {
            sim.with(|state| state.machine_mut("s1r1").services.insert("clickhouse-server".into(), runs));
        };
        let sim = cluster();
        assert!(matches!(sign(&sim).await, Some(Sign::Reachable(why)) if why.contains("answers")));
        sim.inject(On::next(Kind::Query).matching("s1r1").always(), Fault::Hangs);
        assert!(matches!(sign(&sim).await, Some(Sign::Reachable(why)) if why.contains("runs")));
        runs(&sim, false);
        assert_eq!(sign(&sim).await, None);

        let heard = async |sim: &SimCluster| match sign(sim).await {
            Some(Sign::Heard(why)) => why,
            other => panic!("{other:?}"),
        };
        let sim = cut_off();
        assert_eq!(heard(&sim).await, "s1r2 sees in Keeper that it is alive. It may take rows");
        runs(&sim, false);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(sign(&sim).await, None, "its session has ended");

        // Whoever could tell cannot be asked.
        for (question, why) in [
            ("s1r2 query SELECT path, value FROM system.zookeeper", "nobody can say which replicas are on it: "),
            ("s1r2 query", "no server of its shard can say whether Keeper hears of it"),
        ] {
            let sim = cut_off();
            sim.with(|state| {
                state.machine_mut("s1r1").tags.insert(keephouse_core::tags::REPLICA.into(), "other".into())
            });
            sim.inject(On::next(Kind::Query).matching(question).always(), Fault::Fails("not now".into()));
            assert!(heard(&sim).await.starts_with(why), "{why}");
        }
        let sim = cut_off();
        sim.with(|state| state.stop_machine("s1r2"));
        assert_eq!(heard(&sim).await, "no server of its shard can say whether Keeper hears of it");

        // Neither its name nor its host is in Keeper, so what is there says nothing about it.
        let sim = cut_off();
        runs(&sim, false);
        tokio::time::sleep(Duration::from_secs(60)).await;
        sim.with(|state| state.machine_mut("s1r1").tags.insert(keephouse_core::tags::REPLICA.into(), "other".into()));
        set(&sim, "s1r2", "host-of-s1r1", "10.0.0.7");
        assert_eq!(heard(&sim).await, "Keeper has no replica that is known to be on it");
    }

    /// A machine that starts may have its server up in a moment.
    #[tokio::test(start_paused = true)]
    async fn a_machine_that_is_off_is_dead_until_it_starts() {
        let sim = cluster();
        let state = |state: NodeState| sim.with(|s| s.machine_mut("s1r1").state = state);
        for (now, is_dead) in [(NodeState::Stopped, true), (NodeState::Stopping, true), (NodeState::Pending, false)] {
            state(now);
            assert_eq!(sign(&sim).await.is_none(), is_dead, "{now:?}");
        }
    }

    /// The provider leaves a living machine out of one answer.
    #[tokio::test(start_paused = true)]
    async fn a_machine_that_is_missing_once_is_not_gone() {
        for (away, is_gone) in [(3, false), (60, true)] {
            let sim = cluster();
            let id = sim.node("s1r1").id;
            let machine = sim.with(|state| {
                let at = state.machines.iter().position(|m| m.id == id).unwrap();
                state.machines.remove(at)
            });
            let back = sim.clone();
            tokio::spawn(async move {
                sleep(Duration::from_secs(away)).await;
                back.with(|state| state.machines.push(machine));
            });
            let (_, found) = find_or_gone(&sim.op_cx(), &id).await.unwrap();
            assert_eq!(found.is_none(), is_gone, "away for {away} s");
        }
    }
}
