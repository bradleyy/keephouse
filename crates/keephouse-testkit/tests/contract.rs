//! The simulator keeps the promises of `Cloud` and `Keeper`. Those of `NodeExec` and `Sql` need a real shell and a real
//! server.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::FutureExt;
use keephouse_core::cloud::{Cloud, LaunchRequest};
use keephouse_core::{ClusterName, Node, tags};
use keephouse_testkit::{SimCluster, contract};

/// The disk of `s1r1` goes with it, as one does that EC2 made at launch. An operation works on it.
fn sim() -> SimCluster {
    let sim = SimCluster::shape(1, 2).colocated_keepers(1).table("app.events", 2).slow().build();
    sim.with(|s| {
        let machine = s.machine_mut("s1r1");
        machine.disks[0].dies_with_node = true;
        machine.tags.insert("team".into(), "data".into());
        machine.tags.insert(tags::OP_ID.into(), "op-of-s1r1".into());
    });
    sim
}

fn request(sim: &SimCluster) -> LaunchRequest {
    LaunchRequest {
        like: sim.node("s1r1").id,
        name: "contract-1".into(),
        tags: BTreeMap::from([(tags::HOST.into(), "contract-1.sim".into())]),
        user_data: "#!/bin/sh\n".into(),
        new_data_disk: true,
        image: Some("ami-new".into()),
        idempotency_token: "token-1".into(),
    }
}

/// The members of the ensemble, and a node whose Keeper has not joined it.
async fn ensemble(sim: &SimCluster) -> (Vec<Node>, Node) {
    let names = [(tags::HOST, "k4.sim"), (tags::KEEPER_ID, "4")];
    let request = LaunchRequest {
        like: sim.node("k1").id,
        name: "k4".into(),
        tags: names.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        idempotency_token: "k4".into(),
        ..request(sim)
    };
    let joiner = sim.launch(&request).await.unwrap();
    sim.point_name("k4.sim", &joiner.id).await.unwrap();
    let joiner = sim.wait_ready(&joiner.id, Duration::from_secs(300)).await.unwrap();
    (["k1", "k2", "k3"].map(|name| sim.node(name)).into(), joiner)
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_cloud_contract() {
    let sim = sim();
    contract::cloud::all(&sim, &ClusterName::new("sim"), &request(&sim)).await;
    let same_image = LaunchRequest { name: "contract-2".into(), image: None, ..request(&sim) };
    let same_image = LaunchRequest { idempotency_token: "token-2".into(), ..same_image };
    contract::cloud::all(&sim, &ClusterName::new("sim"), &same_image).await;
    let sim = SimCluster::shape(1, 2).local_disks().slow().build();
    contract::cloud::all(&sim, &ClusterName::new("sim"), &request(&sim)).await;
}

fn without_a_load_balancer() -> SimCluster {
    let sim = sim();
    sim.with(|s| s.has_load_balancer = false);
    sim
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_traffic_contract() {
    let sim = sim();
    sim.with(|s| s.machine_mut("s1r2").traffic_problem = Some("not in the target group for HTTPS".into()));
    contract::cloud::a_half_registered_node_is_neither_in_nor_out(&sim, &sim.node("s1r2")).await;
    let sim = self::sim();
    contract::cloud::a_node_whose_clients_stay_is_draining(&sim, &sim.node("s1r2")).await;
    let sim = without_a_load_balancer();
    contract::cloud::all_without_a_load_balancer(&sim, &ClusterName::new("sim"), &request(&sim)).await;
}

/// Whoever runs the wrong suite hears of it. The other way round, a provider that forgot its load balancers would pass.
#[tokio::test(start_paused = true)]
async fn the_suite_must_fit_the_cluster() {
    let name = ClusterName::new("sim");
    let sim = without_a_load_balancer();
    let request = request(&sim);
    let all = contract::cloud::all(&sim, &name, &request);
    let panic = std::panic::AssertUnwindSafe(all).catch_unwind().await.unwrap_err();
    assert!(panic.downcast_ref::<String>().unwrap().contains("all_without_a_load_balancer"));
    let sim = self::sim();
    let all = contract::cloud::all_without_a_load_balancer(&sim, &name, &request);
    assert!(std::panic::AssertUnwindSafe(all).catch_unwind().await.is_err());
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_keeper_contract() {
    for version in ["26.8.74.6", "26.12.5.12"] {
        let sim = SimCluster::shape(1, 2).version(version).slow().build();
        let (nodes, joiner) = ensemble(&sim).await;
        contract::keeper::all(&sim, &nodes).await;
        contract::keeper::membership(&sim, &nodes, &joiner).await;
        for node in &nodes {
            sim.with(|s| s.stop_machine(node.id.as_str()));
        }
        contract::keeper::a_member_without_a_leader_waits(&sim, &joiner).await;
    }
}
