//! `kh node add` and `kh node remove` on real machines, while clients read and write all the time and
//! the operation is killed in every step.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;
#[path = "scale/trouble.rs"]
mod trouble;

use std::sync::Arc;
use std::time::Duration;

use common::clients::{Clients, HOSTS, KEEPERS, KINDS, first_keeper_node, is_closed_door, setup, with_tables};
use common::killer::{Killer, Watch, is_crowded};
use common::{Docker, Idle, on_versions, rules};
use keephouse_core::event::{Event, EventSink};
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::plan::{OpCx, Plan};
use keephouse_core::{Error, NodeId, NodeState, Result};
use keephouse_ops::begin::{OperationId, begin};
use keephouse_ops::scale::{self, NewRoles, begin_removal};
use tokio::sync::mpsc;
use tokio::time::sleep;

async fn plan_add(cx: &OpCx, op: &OperationId, roles: &NewRoles) -> Result<Plan> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    scale::add(cx, &topology, op, roles, &setup()).await
}

async fn plan_removal(cx: &OpCx, op: &OperationId, node: &str, policy: RemovalPolicy) -> Result<Plan> {
    let topology = cx.cloud.topology(&cx.cluster).await?;
    scale::remove(cx, &topology, op, node, policy).await.map(|removal| removal.plan)
}

/// Kill the command once in every step that it runs, and run it again, with a new plan, until it ends by itself.
async fn with_crashes(cluster: &Docker, plan: impl AsyncFn(&OpCx) -> Result<Plan>) -> Result<()> {
    let mut killer = Killer::new(|| cluster.op_cx());
    // Run again after that, the command adds another node.
    killer.killed.insert("mark-finished".into(), true);
    killer.run(async |cx| plan(&cx).await?.execute(&cx).await).await
}

#[test]
fn only_a_door_that_has_just_closed_is_an_excuse() {
    let lists = ["100 s1r1 s1r2 ", "200 s1r2 ", "300 s1r1 s1r2 "].map(ToOwned::to_owned);
    let refused = |at: u64, host: &str| format!("{at} {host} plain curl: (7) Failed to connect to {host} port 8123");
    for at in [191, 200, 202] {
        assert!(is_closed_door(&refused(at, "s1r1"), &lists), "{at}");
    }
    for at in [150, 189, 303] {
        assert!(!is_closed_door(&refused(at, "s1r1"), &lists), "{at}");
    }
    assert!(!is_closed_door(&refused(200, "s1r2"), &lists), "it is in every list");
    assert!(!is_closed_door("200 s1r1 plain curl: (28) Operation timed out", &lists));
}

on_versions! {
    [OLDEST MIDDLE NEWEST]
    joins_and_leaves
    both_roles
    keeper_nodes
}

on_versions! {
    [OLDEST MIDDLE]
    rows_wait
}

async fn joins_and_leaves(version: &str) {
    let cluster = Docker::start("scale", version, 2, 2).await;
    with_tables(&cluster, 2).await;
    let clients = Clients::start(&cluster, "s1r1", 2, KINDS).await;

    let (op, roles) = (OperationId::new(scale::ADD, "shard 2").unwrap(), NewRoles::Server { shard: "2".into() });
    // A table that comes while the new node is on its way.
    let late = {
        let cluster = cluster.clone();
        tokio::spawn(async move {
            sleep(Duration::from_secs(12)).await;
            let create = "CREATE TABLE app.late ON CLUSTER sim (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/late', '{replica}') ORDER BY id";
            cluster.sql("s1r2", create).await;
            cluster.sql("s2r1", "INSERT INTO app.late VALUES (1)").await;
        })
    };
    with_crashes(&cluster, async |cx| plan_add(cx, &op, &roles).await).await.unwrap();
    late.await.unwrap();
    assert_eq!(cluster.nodes().await.iter().filter(|n| n.name == "s2r3").count(), 1, "one machine");
    let new = cluster.node("s2r3").await;
    assert_eq!((new.operation.clone(), new.replica.as_deref()), (None, Some("s2r3")));
    for server in ["s1r1", "s1r2", "s2r1", "s2r2", "s2r3"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r1 s1r2 s2r1 s2r2 s2r3", "{server}");
    }
    cluster.eventually("s2r3", "SELECT count() FROM app.late", "1").await;
    cluster.eventually("s2r3", "SELECT count() FROM system.tables WHERE database = 'rep'", "1").await;
    // Long enough for the clients to use it.
    sleep(Duration::from_secs(10)).await;

    let op = OperationId::new(scale::REMOVE, "s2r2").unwrap();
    let policy = RemovalPolicy::default();
    with_crashes(&cluster, async |cx| plan_removal(cx, &op, "s2r2", policy).await).await.unwrap();
    let left = cluster.nodes().await;
    assert!(left.iter().all(|n| n.name != "s2r2" || n.state == NodeState::Terminated));
    for server in ["s1r1", "s1r2", "s2r1", "s2r3"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r1 s1r2 s2r1 s2r3", "{server}");
    }
    let known = "SELECT count() FROM system.replicas WHERE mapContains(replica_is_active, 's2r2')";
    assert_eq!(cluster.sql("s2r1", known).await, "0");
    let known = "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/databases/rep/replicas' ORDER BY name";
    assert_eq!(cluster.sql("s1r2", known).await, "1|s1r1\n1|s1r2\n2|s2r1\n2|s2r3");
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3]);
    // Nobody waits for the node that is gone, and the new one is one of them.
    cluster.sql("s1r1", "CREATE TABLE app.after ON CLUSTER sim (id UInt8) ENGINE = Memory").await;
    assert_eq!(cluster.sql("s2r3", "EXISTS app.after").await, "1");
    sleep(Duration::from_secs(5)).await;
    assert_eq!(clients.check(&[]).await, ["s1r1", "s1r2", "s2r1", "s2r2", "s2r3"], "every server was used");

    // What is left says no to the next one that would go.
    let op = OperationId::new(scale::REMOVE, "s2r3").unwrap();
    let cx = cluster.op_cx();
    plan_removal(&cx, &op, "s2r1", policy).await.map(|_| ()).unwrap_err();
    plan_removal(&cx, &op, "s2r3", policy).await.unwrap();
    // The same command for a node that is gone already has nothing to do.
    let op = OperationId::new(scale::REMOVE, "s2r2").unwrap();
    plan_removal(&cx, &op, "s2r2", policy).await.unwrap().execute(&cx).await.unwrap();
}

/// The node that goes leads Keeper, and the one that comes takes its place there too.
async fn both_roles(version: &str) {
    let cluster = Docker::start("both", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let cx = cluster.op_cx();
    let policy = RemovalPolicy::default();
    let op = OperationId::new(scale::REMOVE, "s1r1").unwrap();
    let early = plan_removal(&cx, &op, "s1r1", policy).await.map(|_| ());
    assert_eq!(rules(early), ["keeper-spare"]);

    cx.keeper.request_leadership(&cluster.node("s1r1").await).await.unwrap();
    let clients = Clients::start(&cluster, "s1r2", 1, KINDS).await;
    let roles = NewRoles::Both { shard: "1".into() };
    let add = OperationId::new(scale::ADD, &roles.subject()).unwrap();
    with_crashes(&cluster, async |cx| plan_add(cx, &add, &roles).await).await.unwrap();
    let id = scale::new_keeper_id(&add).unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, id]);
    sleep(Duration::from_secs(10)).await;

    with_crashes(&cluster, async |cx| plan_removal(cx, &op, "s1r1", policy).await).await.unwrap();
    assert_eq!(cluster.keeper_ids().await, [2, 3, id]);
    for server in ["s1r2", "s1r3", "s1r4"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r2 s1r3 s1r4", "{server}");
        assert_eq!(cluster.shell(server, KEEPERS).await, "s1r2 s1r3 s1r4", "{server}");
    }
    sleep(Duration::from_secs(5)).await;
    assert_eq!(clients.check(&[]).await, ["s1r1", "s1r2", "s1r3", "s1r4"]);
}

async fn keeper_nodes(version: &str) {
    let cluster = Docker::start("keepers", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let cx = cluster.op_cx();
    let op = OperationId::new(scale::ADD, "keeper").unwrap();
    assert_eq!(rules(plan_add(&cx, &op, &NewRoles::Keeper).await.map(|_| ())), ["no-keeper-node"]);

    first_keeper_node(&cluster).await;
    with_crashes(&cluster, async |cx| plan_add(cx, &op, &NewRoles::Keeper).await).await.unwrap();
    let id = scale::new_keeper_id(&op).unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, 4, id]);
    let new = cluster.node("k2").await;
    assert_eq!((new.host.as_str(), new.keeper_id), ("k2", Some(id)));

    let op = OperationId::new(scale::REMOVE, "k1").unwrap();
    with_crashes(&cluster, async |cx| plan_removal(cx, &op, "k1", RemovalPolicy::default()).await).await.unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, id]);
    assert!(cluster.nodes().await.iter().all(|n| n.name != "k1" || n.state == NodeState::Terminated));
    assert_eq!(cluster.sql("s1r2", "SELECT count() FROM app.events").await, "30");
}

/// The whole command, with its lock.
async fn remove(cluster: &Docker, node: &str, policy: RemovalPolicy) -> Result<()> {
    remove_with(cluster.op_cx(), node, policy).await
}

async fn remove_with(cx: OpCx, node: &str, policy: RemovalPolicy) -> Result<()> {
    let begun = begin_removal(cx, node, "test", &Idle).await?;
    match scale::remove(&begun.cx, &begun.topology, &begun.operation, node, policy).await {
        Ok(removal) => begun.execute(&removal.plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

async fn add_with(cx: OpCx, roles: &NewRoles) -> Result<()> {
    let begun = begin(cx, scale::ADD, &roles.subject(), "test", &Idle).await?;
    let plan = scale::add(&begun.cx, &begun.topology, &begun.operation, roles, &setup()).await;
    match plan {
        Ok(plan) => begun.execute(&plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// A cluster that somebody else configures, and that writes to every replica by itself. Then a server keeps
/// rows for one replica only.
async fn rows_wait(version: &str) {
    let cluster = Docker::start("queues", version, 2, 2).await;
    with_tables(&cluster, 2).await;
    let servers = ["s1r1", "s1r2", "s2r1", "s2r2"];
    let write = async |servers: &[&str], second: &str, more: &str| {
        let list = format!(
            "<clickhouse><remote_servers replace=\"1\"><sim>
               <shard><replica><host>s1r1</host><port>9000</port></replica>
                      <replica><host>s1r2</host><port>9000</port></replica></shard>
               <shard><replica><host>s2r1</host><port>9000</port></replica>{second}</shard>
             </sim>{more}</remote_servers>
             <zookeeper replace=\"1\"><node><host>s1r1</host><port>9181</port></node>
               <node><host>s1r2</host><port>9181</port></node><node><host>s2r1</host><port>9181</port></node></zookeeper>
             </clickhouse>"
        );
        for server in servers {
            let write = format!(
                "cd /etc/clickhouse-server/config.d; echo '{list}' >yy-mine.xml; rm -f zz-keephouse-cluster.xml
                 clickhouse-client -q 'SYSTEM RELOAD CONFIG'"
            );
            cluster.shell(server, &write).await;
        }
    };
    let second = "<replica><host>s2r2</host><port>9000</port></replica>";
    let alone = "<metrics><shard><replica><host>s2r2</host><port>9000</port></replica></shard></metrics>";
    write(&servers, second, alone).await;
    let policy = RemovalPolicy::default();
    assert_eq!(rules(remove(&cluster, "s2r2", policy).await), ["listed-elsewhere"]);
    write(&servers, second, "").await;

    for statement in [
        "CREATE TABLE app.local ON CLUSTER sim (id UInt64) ENGINE = MergeTree ORDER BY id",
        "CREATE TABLE app.each ON CLUSTER sim AS app.local ENGINE = Distributed(sim, app, local, id)",
        "SYSTEM STOP DISTRIBUTED SENDS app.each",
        // Odd ids belong to shard 2.
        "INSERT INTO app.each SELECT number * 2 + 1 FROM numbers(5)",
        "INSERT INTO app.each SETTINGS use_compact_format_in_distributed_parts_names = 0
            SELECT number * 2 + 101 FROM numbers(5)",
    ] {
        cluster.sql("s1r1", statement).await;
    }
    let waits = "SELECT count() FROM system.distribution_queue WHERE data_files > 0";
    assert_eq!(cluster.sql("s1r1", waits).await, "4", "two replicas and two ways to name a folder");

    // The table holds rows that do not replicate, so the operator has to agree. That is found before anything
    // changes.
    let agreed = RemovalPolicy { accept_unreplicated_loss: true, ..policy };
    // The peer is given its rows, and so is the node that goes. Then it is up to the operator.
    assert_eq!(rules(remove(&cluster, "s2r2", agreed).await), ["unmanaged-lists"]);
    assert_eq!(cluster.sql("s1r1", waits).await, "0");
    assert_eq!(cluster.sql("s2r1", "SELECT count() FROM app.local").await, "10");
    assert_eq!(cluster.sql("s2r2", "SELECT count() FROM app.local").await, "10");

    write(&servers[..3], "", "").await;
    remove(&cluster, "s2r2", agreed).await.unwrap();
    assert!(cluster.nodes().await.iter().all(|n| n.name != "s2r2" || n.state == NodeState::Terminated));
    assert_eq!(cluster.sql("s1r1", HOSTS).await, "s1r1 s1r2 s2r1");
    assert_eq!(rules(remove(&cluster, "s2r1", agreed).await), ["last-replica", "keeper-spare"]);
}
