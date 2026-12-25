mod again;
mod gone;
mod last;
mod refuse;
mod version;

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::config::{NewNodes, SqlObjects};
use keephouse_core::plan::{Danger, StepState};
use keephouse_core::sql::{Rows, Sql};
use keephouse_core::{ClusterName, DataDisk, DiskKind};
use keephouse_testkit::{CrashPoint, Fault, Kind, On, SimCluster, crash_everywhere};
use serde_json::{Value, json};

use super::*;
use crate::begin::{MigrationLock, begin};
use crate::nodes::{OLD_NAMES, OTHER_LISTS};
use crate::testing::{get, op, rules, set, teach};

/// No migration is running.
struct Idle;

#[async_trait]
impl MigrationLock for Idle {
    async fn holder(&self, _: &dyn Sql, _: &[Node]) -> Result<Option<String>> {
        Ok(None)
    }
}

const LISTS_FILE: &str = "/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml";

fn table(column: &'static str, values: impl IntoIterator<Item = Value>) -> Rows {
    Rows { columns: vec![column.into()], rows: values.into_iter().map(|value| vec![value]).collect() }
}

/// The statements of this module, and a cluster so slow that a run can die while something is under way.
fn ready(builder: keephouse_testkit::Builder) -> SimCluster {
    let sim = teach(builder.table("app.events", 5));
    let lines = |ask: &keephouse_testkit::Ask, fact: &str| -> Vec<Value> {
        let file = ask.machine().files.get(&format!("/sim/{fact}"));
        let text = file.map(|f| String::from_utf8(f.contents.clone()).unwrap()).unwrap_or_default();
        text.lines().map(|line| json!(line)).collect()
    };
    // The fact `queued` is the folder of the files that `pending` tells of, and `broken` how many are damaged.
    sim.on_sql(queues::QUEUES, move |ask, _| {
        let folder = lines(ask, "queued").pop();
        let folder = folder.as_ref().and_then(Value::as_str).unwrap_or("shard1_all_replicas").to_owned();
        let waiting = lines(ask, "pending");
        let waiting = waiting.iter().filter_map(|line| line.as_str()?.strip_prefix("distributed ")?.split_once('.'));
        let row = |(database, table): (&str, &str)| {
            let path = format!("/var/lib/clickhouse/store/{folder}/");
            let broken: u32 = lines(ask, "broken").pop().map_or(0, |n| n.as_str().unwrap().parse().unwrap());
            vec![json!(database), json!(table), json!(path), json!(if broken > 0 { 0 } else { 3 }), json!(broken)]
        };
        let columns = ["database", "table", "data_path", "files", "broken"].map(Into::into).into();
        Ok(Rows { columns, rows: waiting.map(row).collect() })
    });
    // The fact `used-names` has what Keeper remembers, and `other-list` a cluster with every server.
    sim.on_sql(OLD_NAMES, move |ask, query| {
        assert!(!query.params["shard"].is_empty());
        Ok(table("name", lines(ask, "used-names")))
    });
    sim.on_sql(OTHER_LISTS, move |ask, query| {
        assert!(!query.params["host"].is_empty() && query.params["own"] == "sim");
        Ok(table("cluster", lines(ask, "other-list")))
    });
    sim.with(|state| {
        state.timing.stop = Duration::from_secs(7);
        state.timing.start = Duration::from_secs(4);
        state.timing.traffic = Duration::from_secs(5);
        state.timing.topology_lag = Duration::from_secs(5);
        state.timing.boot = Duration::from_secs(12);
        state.timing.disk = Duration::from_secs(3);
        state.timing.fetch = Duration::from_secs(12);
        state.timing.keeper_catch_up = Duration::from_secs(4);
    });
    sim
}

/// One shard of servers without Keeper, and three Keeper nodes.
fn shard_of(replicas: u32) -> SimCluster {
    ready(SimCluster::shape(1, replicas).separate_keepers(3))
}

fn setup() -> Setup<'static> {
    Setup {
        user_data: &|spec| Ok(format!("version {}, {spec:?}", spec.version)),
        settings: NewNodes {
            interserver_password: "/kh/interserver".into(),
            cluster_secret: "/kh/cluster".into(),
            sql_objects: SqlObjects::InKeeper,
            metrics: false,
        },
    }
}

/// Every run is one of the same operation. Without that, the run after one that died when all was done would
/// add one more node, as it should.
async fn added(sim: SimCluster, roles: NewRoles) -> Result<()> {
    let plan = planned_add(&sim, &roles).await?;
    plan.execute(&sim.op_cx()).await
}

/// The whole command, as `kh` runs it.
async fn added_with_lock(sim: SimCluster, roles: NewRoles) -> Result<()> {
    let begun = begin(sim.op_cx(), ADD, &roles.subject(), "test", &Idle).await?;
    // The operation began by the real clock, and disks are made by that of the simulator, which stands still.
    tokio::time::advance(Duration::from_secs(1)).await;
    let plan = add(&begun.cx, &begun.topology, &begun.operation, &roles, &setup()).await;
    match plan {
        Ok(plan) => begun.execute(&plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// The same.
async fn removed(sim: SimCluster, node: &str, policy: RemovalPolicy) -> Result<()> {
    let begun = begin_removal(sim.op_cx(), node, "test", &Idle).await?;
    match remove(&begun.cx, &begun.topology, &begun.operation, node, policy).await {
        Ok(removal) => begun.execute(&removal.plan).await,
        Err(error) => {
            begun.release().await;
            Err(error)
        }
    }
}

/// Kill the command at every call, and then lose every single reply. In the end `check` must hold.
async fn torture<Fut: Future<Output = Result<()>>>(
    build: impl Fn() -> SimCluster,
    command: impl Fn(SimCluster) -> Fut,
    check: impl Fn(&SimCluster),
) {
    let crashes = crash_everywhere(&build, &command, &check).await;
    assert!(crashes > 200, "only {crashes} crashes were tried, so the command did next to nothing");

    let sim = build();
    command(sim.clone()).await.unwrap();
    let mut before = BTreeMap::new();
    for call in sim.journal().0 {
        let skip: &mut u32 = before.entry(call.kind.as_str()).or_default();
        let sim = build();
        sim.inject(On::next(call.kind).after(*skip), Fault::ReplyLost);
        *skip += 1;
        let mut result = command(sim.clone()).await;
        if result.is_err() {
            result = command(sim.clone()).await;
        }
        if let Err(error) = result {
            panic!("the reply to `{call}` was lost, and running it again failed: {error}\n{}", sim.journal());
        }
        sim.journal().assert_all_answered();
        check(&sim);
    }
}

fn live(sim: &SimCluster) -> Vec<String> {
    let mut live: Vec<_> =
        sim.with(|state| state.machines.iter().filter(|m| m.is_live()).map(|m| m.name().to_owned()).collect());
    live.sort();
    live
}

fn members(sim: &SimCluster) -> Vec<u32> {
    sim.with(|state| {
        assert!(state.has_quorum());
        state.keeper.members.keys().copied().collect()
    })
}

/// The hosts that a server lists, first the servers and then the Keeper nodes.
fn lists(sim: &SimCluster, server: &str) -> (Vec<String>, Vec<String>) {
    let file = sim.with(|state| String::from_utf8(state.machine(server).files[LISTS_FILE].contents.clone()).unwrap());
    let (servers, keepers) = file.split_once("</remote_servers>").unwrap();
    let hosts = |text: &str| text.split("<host>").skip(1).map(|h| h.split('<').next().unwrap().to_owned()).collect();
    (hosts(servers), hosts(keepers))
}

fn is_in_service(sim: &SimCluster, node: &str) {
    sim.with(|state| {
        let machine = state.machine(node);
        assert_eq!((machine.tags[tags::OP_PHASE].as_str(), machine.tags[tags::OP_ID].as_str()), ("active", ""));
        if machine.has_role(Role::Server) {
            assert!(machine.in_traffic, "{node} gets no traffic");
            assert_eq!(machine.table("app.events").unwrap().parts.len(), 5);
        }
    });
}

fn destroyed_nothing(sim: &SimCluster) {
    let journal = sim.journal();
    for call in ["terminate", "keeper_remove", "DROP REPLICA", "DROP TABLE", "DROP DATABASE", " stop i-"] {
        assert_eq!(journal.count(call), 0, "{call}\n{journal}");
    }
}

/// The new replica had all tables and all parts before any other server listed it, and only a listed one
/// gets traffic.
fn came_in_order(sim: &SimCluster, new: &str) {
    let journal = sim.journal();
    let first = |what: &dyn Fn(&keephouse_testkit::Call) -> bool| journal.0.iter().position(what).unwrap();
    let created = first(&|c| c.node == new && c.kind == Kind::Execute && c.text.starts_with("CREATE TABLE"));
    let compared = first(&|c| c.node == new && c.text.starts_with("WITH wanted AS"));
    let listed = first(&|c| c.kind == Kind::PutFile && c.node != new && c.text == LISTS_FILE);
    let serves = first(&|c| c.node == new && c.kind == Kind::AttachTraffic);
    assert!(created < compared && compared < listed && listed < serves, "{journal}");
}

#[tokio::test(start_paused = true)]
async fn a_new_replica_is_complete_before_anybody_uses_it() {
    let build = || {
        let sim = shard_of(2);
        // Keeper remembers a replica that was removed by hand.
        set(&sim, "s1r1", "used-names", "s1r3.sim");
        sim
    };
    let roles = NewRoles::Server { shard: "1".into() };
    torture(
        build,
        |sim| added(sim, roles.clone()),
        |sim| {
            assert_eq!(live(sim), ["k1", "k2", "k3", "s1r1", "s1r2", "s1r4"]);
            is_in_service(sim, "s1r4");
            came_in_order(sim, "s1r4");
            for server in ["s1r1", "s1r2", "s1r4"] {
                assert_eq!(lists(sim, server).0, ["s1r1.sim", "s1r2.sim", "s1r4.sim"], "{server}");
            }
            assert_eq!(members(sim), [1, 2, 3]);
            assert_eq!(sim.node("s1r4").replica.as_deref(), Some("s1r4"));
            destroyed_nothing(sim);
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_new_keeper_node_gets_an_id_that_nobody_had() {
    torture(
        || shard_of(1),
        |sim| added(sim, NewRoles::Keeper),
        |sim| {
            assert_eq!(live(sim), ["k1", "k2", "k3", "k4", "s1r1"]);
            is_in_service(sim, "k4");
            let id = sim.node("k4").keeper_id.unwrap();
            assert!(id > 1000, "{id} may have been used");
            assert_eq!(members(sim), [1, 2, 3, id]);
            assert_eq!(lists(sim, "s1r1").1, ["k1.sim", "k2.sim", "k3.sim", "k4.sim"]);
            destroyed_nothing(sim);
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_node_can_come_with_both_roles() {
    let roles = NewRoles::Both { shard: "1".into() };
    torture(
        || ready(SimCluster::shape(1, 3)),
        |sim| added(sim, roles.clone()),
        |sim| {
            assert_eq!(live(sim), ["s1r1", "s1r2", "s1r3", "s1r4"]);
            is_in_service(sim, "s1r4");
            came_in_order(sim, "s1r4");
            sim.journal().assert_order(&["keeper_add", "s1r4 execute CREATE TABLE"]);
            assert_eq!(members(sim), [1, 2, 3, sim.node("s1r4").keeper_id.unwrap()]);
            for server in ["s1r1", "s1r2", "s1r3", "s1r4"] {
                let all = ["s1r1.sim", "s1r2.sim", "s1r3.sim", "s1r4.sim"].map(ToOwned::to_owned).to_vec();
                assert_eq!(lists(sim, server), (all.clone(), all), "{server}");
            }
        },
    )
    .await;
}

/// The second run finds the operation of the first by itself.
#[tokio::test(start_paused = true)]
async fn an_addition_that_died_is_found_again_and_launches_no_second_machine() {
    let roles = NewRoles::Server { shard: "1".into() };
    let mut runs = 0;
    for call in (1..).step_by(3) {
        let sim = shard_of(1);
        let run = |sim| added_with_lock(sim, roles.clone());
        let first = sim.run_until(CrashPoint::Before(call), run).await;
        if let Some(ended) = first {
            ended.unwrap();
            break;
        }
        let machine_is_there = live(&sim).len() == 5;
        // A run that has written down its end is over. The next one adds a machine of its own, as `begin` has it.
        let lock = sim.with(|state| state.keeper.keys.get("/keephouse/sim/lock").map(|key| key.data.clone()));
        let has_ended = lock.is_some_and(|lock| lock.contains(r#""finished":true"#));
        // Half of the time the provider still shows what was before.
        tokio::time::advance(Duration::from_secs(call as u64 % 2 * 600)).await;
        run(sim.clone()).await.unwrap_or_else(|error| panic!("killed before call {call}: {error}\n{}", sim.journal()));
        let mut nodes = vec!["k1", "k2", "k3", "s1r1", "s1r2"];
        nodes.extend(has_ended.then_some("s1r3"));
        assert_eq!(live(&sim), nodes, "killed before call {call}\n{}", sim.journal());
        is_in_service(&sim, "s1r2");
        runs += usize::from(machine_is_there);
    }
    assert!(runs > 50, "only {runs} runs died with a machine there");
}

/// Before the node hands over its last parts, nothing sends it anything more.
fn went_in_order(sim: &SimCluster, node: &str) {
    let journal = sim.journal();
    journal.assert_order(&[
        &format!("{node} detach_traffic"),
        &format!("{node} execute SYSTEM STOP LISTEN"),
        &format!("{node} run systemctl stop clickhouse-server"),
        &format!("{node} terminate"),
        &format!("SYSTEM DROP REPLICA '{node}'"),
    ]);
    let first = |kind, text: &str| journal.0.iter().position(|c| c.kind == kind && c.full.contains(text));
    let unlisted = first(Kind::PutFile, LISTS_FILE).unwrap();
    assert!(unlisted < first(Kind::DetachTraffic, "").unwrap(), "the others still list it\n{journal}");
    sim.with(|state| assert!(state.keeper.replicas.values().all(|names| !names.contains(node))));
}

#[tokio::test(start_paused = true)]
async fn a_replica_leaves_when_nothing_is_on_its_way_to_it() {
    let build = || {
        let sim = shard_of(3);
        set(&sim, "s1r1", "pending", "async .\nbuffer app.b\ndistributed app.d");
        set(&sim, "s1r2", "pending", "distributed app.to_it");
        set(&sim, "s1r2", "queued", "shard1_replica1");
        // Any replica may take these.
        set(&sim, "s1r3", "pending", "distributed app.to_all");
        sim
    };
    torture(
        build,
        |sim| removed(sim, "s1r1", RemovalPolicy::default()),
        |sim| {
            assert_eq!(live(sim), ["k1", "k2", "k3", "s1r2", "s1r3"]);
            went_in_order(sim, "s1r1");
            for server in ["s1r2", "s1r3"] {
                assert_eq!(lists(sim, server).0, ["s1r2.sim", "s1r3.sim"], "{server}");
            }
            sim.journal().assert_order(&[
                "s1r2 execute SYSTEM FLUSH DISTRIBUTED `app`.`to_it`",
                "put_file",
                "s1r1 terminate",
            ]);
            assert_eq!(get(sim, "s1r2", "pending").unwrap(), "");
            assert_eq!(get(sim, "s1r3", "pending").unwrap(), "distributed app.to_all");
            assert_eq!(members(sim), [1, 2, 3]);
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_node_with_both_roles_leaves_keeper_too() {
    let build = || {
        let sim = ready(SimCluster::shape(1, 4).colocated_keepers(4));
        sim.with(|state| state.set_leader(1));
        set(&sim, "s1r2", "uses", "s1r1");
        sim
    };
    torture(
        build,
        |sim| removed(sim, "s1r1", RemovalPolicy::default()),
        |sim| {
            assert_eq!(live(sim), ["s1r2", "s1r3", "s1r4"]);
            went_in_order(sim, "s1r1");
            sim.journal().assert_order(&["run systemctl stop clickhouse-server", "keeper_remove", "s1r1 terminate"]);
            assert_eq!(members(sim), [2, 3, 4]);
            for server in ["s1r2", "s1r3", "s1r4"] {
                let left = ["s1r2.sim", "s1r3.sim", "s1r4.sim"].map(ToOwned::to_owned).to_vec();
                assert_eq!(lists(sim, server), (left.clone(), left), "{server}");
            }
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_keeper_node_leaves() {
    let build = || {
        let sim = ready(SimCluster::shape(1, 1).separate_keepers(4));
        sim.with(|state| state.set_leader(4));
        set(&sim, "s1r1", "uses", "k4");
        sim
    };
    torture(
        build,
        |sim| removed(sim, "k4", RemovalPolicy::default()),
        |sim| {
            assert_eq!(live(sim), ["k1", "k2", "k3", "s1r1"]);
            assert_eq!(members(sim), [1, 2, 3]);
            assert_eq!(lists(sim, "s1r1").1, ["k1.sim", "k2.sim", "k3.sim"]);
            sim.journal().assert_order(&["keeper_remove", "k4 terminate"]);
            assert_eq!(sim.journal().count("detach_traffic"), 0);
        },
    )
    .await;
}

async fn planned_add(sim: &SimCluster, roles: &NewRoles) -> Result<Plan> {
    let cx = sim.op_cx();
    let topology = cx.cloud.topology(&cx.cluster).await?;
    add(&cx, &topology, &op(), roles, &setup()).await
}

async fn planned_removal(sim: &SimCluster, node: &str) -> Result<Plan> {
    let cx = sim.op_cx();
    let topology = cx.cloud.topology(&cx.cluster).await?;
    remove(&cx, &topology, &op(), node, RemovalPolicy::default()).await.map(|removal| removal.plan)
}

fn titles(plan: &Plan) -> Vec<String> {
    let ids: BTreeSet<_> = plan.steps.iter().map(|s| s.id()).collect();
    assert_eq!(ids.len(), plan.steps.len(), "ids are unique");
    plan.steps.iter().map(|s| s.title()).collect()
}

#[tokio::test(start_paused = true)]
async fn a_plan_says_what_it_does_and_what_it_leaves_alone() {
    let sim = ready(SimCluster::shape(1, 3));
    sim.with(|state| {
        state.add_local_table("s1r1", "app.local", 7);
        state.machine_mut("s1r3").disks[0].dies_with_node = true;
    });
    let plan = planned_add(&sim, &NewRoles::Both { shard: "1".into() }).await.unwrap();
    assert_eq!(plan.operation, op().to_string());
    assert_eq!(
        titles(&plan),
        [
            "Check that the rest of the cluster is healthy",
            "Launch a machine for s1r4",
            "Point s1r4.sim at the new machine",
            "Wait until s1r4 is installed",
            "Check that s1r4 has ClickHouse 26.8.74.6",
            "Start clickhouse-keeper on s1r4",
            "Add s1r4 to Keeper",
            "Start clickhouse-server on s1r4",
            "Create the tables of s1r1 on s1r4",
            "Wait until s1r4 has all data of its shard",
            "Update the lists of servers and Keeper nodes on every node",
            "Wait for the ON CLUSTER statements that do not know s1r4",
            "Look again for tables that s1r1 got in the meantime",
            "Wait until s1r4 has the data of those too",
            "Put s1r4 into client traffic",
            "Mark s1r4 as in service",
        ]
    );
    assert_eq!(
        plan.will_not,
        [
            "Restart ClickHouse or Keeper on any other node",
            "Choose a zone for s1r4. It is a copy of s1r1 and will run in sim-1a",
            "Move rows from one shard to another. s1r4 gets a copy of shard 1",
            "Send queries or clients to s1r4 before it has all tables and data of its shard",
            "Copy the rows of tables that do not replicate: app.local",
            "Bring Keeper to an odd number of members. 4 keep working when 1 of them fail, and so do 3. Add one more",
        ]
    );
    assert!(plan.steps.iter().all(|s| s.danger() < Danger::Destructive));

    let sim = ready(SimCluster::shape(1, 5).colocated_keepers(5));
    sim.with(|state| state.machine_mut("s1r3").disks[0].dies_with_node = true);
    let plan = planned_removal(&sim, "s1r3").await.unwrap();
    assert_eq!(
        titles(&plan),
        [
            "Check that the rest of the cluster is healthy".to_owned(),
            "Check that nothing is lost with s1r3".into(),
            "Check that nothing was made on s1r3 alone".into(),
            "Check that the running ClickHouse on s1r3 can load its configuration files again".into(),
            "Mark s1r3 as leaving".into(),
            "Send on the rows that other servers hold for s1r3".into(),
            "Update the lists of servers and Keeper nodes on every node".into(),
            "Take s1r3 out of client traffic".into(),
            "Close the ports for clients on s1r3".into(),
            "Wait until no query runs on s1r3".into(),
            "Flush buffered inserts on s1r3".into(),
            "Hand the last parts of s1r3 to its peers".into(),
            "Stop clickhouse-server on s1r3".into(),
            "Remove member 3 from Keeper and stop it".into(),
            "Take s1r3 off the list of Keeper nodes on every node".into(),
            format!("Destroy the machine of s1r3 ({})", sim.node("s1r3").id),
            "Forget replica s1r3 of shard 1 in Keeper".into(),
        ]
    );
    assert_eq!(
        plan.will_not,
        [
            "Restart ClickHouse or Keeper on any other node",
            "Remove shard 1 or move its rows. They stay on s1r1, s1r2, s1r4, s1r5",
            "Destroy s1r3 before another server has its rows, and every table, view, user and function that is on it",
            "Save the logs of s1r3, such as system.query_log",
            "Take s1r3 out of Keeper while the other members are no working majority",
            "Bring Keeper to an odd number of members. 4 keep working when 1 of them fail, and so do 3. Add one more",
            "Remove the name s1r3.sim from your DNS",
        ]
    );
    let disk = sim.node("s1r1").data_disks.unwrap().remove(0).id;
    let stays = planned_removal(&sim, "s1r1").await.unwrap().will_not.pop().unwrap();
    assert_eq!(stays, format!("Delete the disk {disk}. It stays when the machine is gone"));
}

#[tokio::test(start_paused = true)]
async fn an_addition_is_refused_when_it_cannot_end_well() {
    let refused = async |sim: &SimCluster, roles: NewRoles| {
        let error = planned_add(sim, &roles).await.map(|_| ());
        assert!(sim.journal().0.iter().all(|c| c.kind != Kind::Launch));
        rules(error)
    };
    let shard = |name: &str| NewRoles::Server { shard: name.into() };

    let sim = ready(SimCluster::shape(2, 2));
    assert_eq!(refused(&sim, shard("3")).await, ["unknown-shard"]);
    assert_eq!(refused(&sim, NewRoles::Keeper).await, ["no-keeper-node"]);

    let sim = shard_of(2);
    sim.with(|state| ["s1r1", "s1r2"].map(|name| state.stop_machine(name)));
    assert_eq!(refused(&sim, shard("1")).await, ["shard-down"]);

    let sim = shard_of(1);
    sim.with(|state| drop(state.machine_mut("s1r1").tags.insert(tags::NAME.into(), "web".into())));
    assert_eq!(refused(&sim, shard("1")).await, ["unclear-name"]);

    let sim = shard_of(1);
    sim.with(|state| state.machine_mut("s1r1").disks_unknown = true);
    assert_eq!(refused(&sim, shard("1")).await, ["unclear-disk"]);
}

#[test]
fn a_disk_is_copied_only_when_it_is_clear_which() {
    let disk = |kind| DataDisk { id: "d".into(), kind, dies_with_node: false, created_at: None, from_snapshot: None };
    let (network, local) = (disk(DiskKind::Network), disk(DiskKind::Local));
    let like = |disks: &[&DataDisk]| {
        let disks = Some(disks.iter().map(|d| (*d).clone()).collect());
        disk_like(&Node { data_disks: disks, ..crate::testing::cluster().node("s1r1") }, "unclear-disk").ok()
    };
    assert_eq!(like(&[&network]), Some(Disk::New));
    assert_eq!(like(&[&local, &local]), Some(Disk::Local { count: 2 }));
    for unclear in [&[][..], &[&network, &network], &[&network, &local]] {
        assert_eq!(like(unclear), None);
    }
}

#[tokio::test(start_paused = true)]
async fn a_removal_is_refused_when_something_would_be_lost() {
    let refused = async |sim: &SimCluster, node: &str| rules(planned_removal(sim, node).await.map(|_| ()));

    let sim = ready(SimCluster::shape(1, 1));
    assert_eq!(refused(&sim, "s1r1").await, ["last-replica"]);
    assert_eq!(refused(&sim, "k2").await, ["keeper-spare"], "two members cannot lose any");

    let sim = ready(SimCluster::shape(1, 1).separate_keepers(1));
    assert_eq!(refused(&sim, "k1").await, ["keeper-quorum"]);

    let sim = ready(SimCluster::shape(1, 3));
    set(&sim, "s1r2", "other-list", "metrics");
    assert_eq!(refused(&sim, "s1r1").await, ["listed-elsewhere", "keeper-spare"]);

    let sim = shard_of(3);
    sim.with(|state| drop(state.machine_mut("s1r2").tags.insert(tags::NAME.into(), "s1r1".into())));
    assert_eq!(refused(&sim, "s1r1").await, ["ambiguous-node"]);
    let id = sim.with(|state| state.machines.iter().find(|m| m.host() == "s1r2.sim").unwrap().id.clone());
    assert!(planned_removal(&sim, id.as_str()).await.is_ok());

    // This is found by the first steps, before anything has changed.
    let sim = shard_of(3);
    sim.with(|state| state.add_local_table("s1r1", "app.local", 7));
    let refused = removed(sim.clone(), "s1r1", RemovalPolicy::default()).await;
    assert_eq!(rules(refused), ["unreplicated-data"]);
    assert_eq!((sim.node("s1r1").phase, sim.journal().count("s1r1 set_tags")), (Phase::Active, 0));

    let Err(Error::NotFound(what)) = planned_removal(&sim, "s1r9").await.map(|_| ()) else { panic!("there is none") };
    assert!(what.contains("s1r9"), "{what}");
}

/// The machines that had these names are gone, and other places still know them.
#[tokio::test(start_paused = true)]
async fn a_name_is_not_used_twice() {
    let keeper_knows = || {
        let sim = shard_of(2);
        sim.with(|state| state.keeper.replicas.values_mut().for_each(|names| names.extend(["s1r3".to_owned()])));
        sim
    };
    let is_member = || {
        let sim = shard_of(2);
        sim.with(|state| state.keeper.members.get_mut(&3).unwrap().host = "s1r3.sim".into());
        sim
    };
    let is_destroyed = || {
        let sim = shard_of(3);
        sim.with(|state| {
            state.stop_machine("s1r3");
            state.machine_mut("s1r3").state = NodeState::Terminated;
            state.keeper.replicas.values_mut().for_each(|names| names.retain(|name| name != "s1r3"));
        });
        sim
    };
    let cases: [(&str, &dyn Fn() -> SimCluster, &str); 4] = [
        ("nothing", &|| shard_of(2), "s1r3"),
        ("a replica in Keeper", &keeper_knows, "s1r4"),
        ("a Keeper member", &is_member, "s1r4"),
        ("a destroyed machine", &is_destroyed, "s1r4"),
    ];
    for (what, build, name) in cases {
        let plan = planned_add(&build(), &NewRoles::Server { shard: "1".into() }).await.unwrap();
        assert_eq!(titles(&plan)[1], format!("Launch a machine for {name}"), "{what}");
    }
}

/// Members that are down already are no spare ones, so nothing is lost with them.
#[tokio::test(start_paused = true)]
async fn a_dead_keeper_member_can_go_from_three() {
    let sim = shard_of(2);
    sim.with(|state| state.stop_machine("k3"));
    let plan = planned_removal(&sim, "k3").await.unwrap();
    assert!(
        plan.will_not.iter().any(|line| line.contains("2 keep working when 0 of them fail")),
        "{:?}",
        plan.will_not
    );
    removed(sim.clone(), "k3", RemovalPolicy::default()).await.unwrap();
    assert_eq!(members(&sim), [1, 2]);
    assert_eq!(live(&sim), ["k1", "k2", "s1r1", "s1r2"]);
}

#[tokio::test(start_paused = true)]
async fn a_dead_server_goes_when_the_operator_accepts_the_loss() {
    let build = || {
        let sim = shard_of(3);
        set(&sim, "s1r2", "pending", "distributed app.to_it");
        set(&sim, "s1r2", "queued", "default@s1r1%2Esim:9000");
        sim.with(|state| state.stop_machine("s1r1"));
        sim
    };
    let strict = build();
    let refused = rules(removed(strict.clone(), "s1r1", RemovalPolicy::default()).await);
    assert!(refused.contains(&"unknown-parts".to_owned()), "{refused:?}");
    assert_eq!(live(&strict).len(), 6);
    assert_eq!(strict.with(|state| state.machine("s1r1").tags.get(tags::OP_ID).cloned()), None, "nothing was touched");

    let queued = SendQueued::new(&strict.node("s1r1"), RemovalPolicy::default());
    let StepState::Blocked(why) = queued.state(&strict.op_cx()).await.unwrap() else { panic!("rows are stuck") };
    assert_eq!(why[0].rule, "rows-for-node");
    assert!(why[0].reason.contains("app.to_it on s1r2 (3 files)"), "{}", why[0]);

    let policy =
        RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    let sim = build();
    let topology = sim.op_cx().cloud.topology(&ClusterName::new("sim")).await.unwrap();
    let plan = remove(&sim.op_cx(), &topology, &op(), "s1r1", policy).await.unwrap().plan;
    assert!(plan.will_not.iter().all(|line| !line.starts_with("Destroy")), "{:?}", plan.will_not);
    removed(sim.clone(), "s1r1", policy).await.unwrap();
    assert_eq!(live(&sim), ["k1", "k2", "k3", "s1r2", "s1r3"]);
    sim.with(|state| assert!(state.keeper.replicas.values().all(|names| !names.contains("s1r1"))));
}

/// Providers forget a destroyed machine after a while. The run that comes back later has only Keeper to go
/// by.
#[tokio::test(start_paused = true)]
async fn a_removal_goes_on_when_the_provider_has_forgotten_the_machine() {
    let sim = shard_of(3);
    let point = {
        let trial = shard_of(3);
        removed(trial.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
        trial.journal().0.iter().position(|c| c.full.contains("SYSTEM DROP REPLICA")).unwrap()
    };
    let killed =
        sim.run_until(CrashPoint::Before(point + 1), |sim| removed(sim, "s1r1", RemovalPolicy::default())).await;
    assert!(killed.is_none());
    sim.with(|state| state.machines.retain(|m| m.is_live()));
    assert!(sim.with(|state| state.keeper.replicas.values().any(|names| names.contains("s1r1"))));

    tokio::time::advance(Duration::from_secs(7200)).await;
    // Nothing in the cluster has the id of the machine. Whoever gave that hears what to give instead.
    let by_id = removed(sim.clone(), "i-0001", RemovalPolicy::default()).await.unwrap_err();
    assert!(by_id.to_string().contains("no machine has replica s1r1 of shard 1; if one of them was"), "{by_id}");
    tokio::time::advance(Duration::from_secs(120)).await;
    let (cx, op) = (sim.op_cx(), op());
    let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
    let removal = remove(&cx, &topology, &op, "s1r1", RemovalPolicy::default()).await.unwrap();
    assert_eq!((removal.node.replica.as_deref(), removal.node.state), (Some("s1r1"), NodeState::Terminated));
    removed(sim.clone(), "s1r1", RemovalPolicy::default()).await.unwrap();
    assert!(sim.with(|state| state.keeper.replicas.values().all(|names| !names.contains("s1r1"))));
    assert_eq!(live(&sim), ["k1", "k2", "k3", "s1r2", "s1r3"]);
    let Err(Error::NotFound(_)) = removed(sim, "s1r1", RemovalPolicy::default()).await else { panic!("it is gone") };
}

/// The provider may not show a machine that is there, for example because somebody has changed its tags.
#[tokio::test(start_paused = true)]
async fn a_replica_that_is_active_is_not_taken_for_a_destroyed_one() {
    let sim = shard_of(3);
    sim.with(|state| state.machine_mut("s1r1").tags.remove(tags::CLUSTER));
    let Err(Error::NotFound(_)) = planned_removal(&sim, "s1r1").await else { panic!("nobody has destroyed it") };
}

/// A table that appears after the copy, and before anybody lists the new server, was not made there by
/// `ON CLUSTER`.
#[tokio::test(start_paused = true)]
async fn a_table_that_comes_in_between_is_copied_too() {
    let sim = shard_of(2);
    let world = sim.clone();
    let copied = std::sync::atomic::AtomicBool::new(false);
    sim.on_script("compare a configuration file", move |ask, script| {
        if !copied.swap(true, std::sync::atomic::Ordering::Relaxed) {
            let new = ask.state.machines.iter().position(|m| m.name() == "s1r3").unwrap();
            let new = ask.state.machines.remove(new);
            ask.state.add_replicated_table("app.late", 2);
            ask.state.machines.push(new);
        }
        let _ = &world;
        let file = script.body.split_whitespace().nth(1).unwrap().to_owned();
        let found = ask.machine().files.get(&file).map(|f| sha256(&f.contents));
        let (stdout, stderr) = match found {
            Some(hash) => (format!("{hash}  {file}\n"), String::new()),
            None => (String::new(), "No such file".into()),
        };
        Ok(keephouse_core::exec::Output { status: 0, stdout, stderr, truncated: false })
    });
    added(sim.clone(), NewRoles::Server { shard: "1".into() }).await.unwrap();
    assert_eq!(sim.with(|state| state.machine("s1r3").table("app.late").unwrap().parts.len()), 2);
    let journal = sim.journal();
    let on_new = |what: &dyn Fn(&keephouse_testkit::Call) -> bool| {
        journal.0.iter().rposition(|c| c.node == "s1r3" && what(c)).unwrap()
    };
    let created = on_new(&|c| c.kind == Kind::Execute && c.full.contains("late"));
    let compared = on_new(&|c| c.text.starts_with("WITH wanted AS"));
    let serves = on_new(&|c| c.kind == Kind::AttachTraffic);
    assert!(created < compared && compared < serves, "{journal}");
}

fn sha256(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

#[tokio::test(start_paused = true)]
async fn the_new_machine_is_told_who_it_is() {
    let sim = ready(SimCluster::shape(2, 2));
    let cx = sim.op_cx();
    let topology = cx.cloud.topology(&cx.cluster).await.unwrap();
    let seen = std::sync::Mutex::new(None);
    let keep = |new: &NodeSpec| {
        *seen.lock().unwrap() = Some(new.clone());
        new.user_data()
    };
    let roles = NewRoles::Both { shard: "2".into() };
    add(&cx, &topology, &op(), &roles, &Setup { user_data: &keep, ..setup() }).await.unwrap();
    let new = seen.into_inner().unwrap().unwrap();
    assert_eq!((new.host.as_str(), new.version.to_string().as_str()), ("s2r3.sim", "26.8.74.6"));
    let server = ServerSpec { shard: "2".into(), replica: "s2r3".into(), disk: Disk::New };
    assert_eq!((new.server, new.keeper_id), (Some(server), Some(new_keeper_id(&op()).unwrap())));
    let file = new.layout.cluster_file().contents;
    let (servers, keepers) = file.split_once("</remote_servers>").unwrap();
    assert!(!servers.contains("s2r3") && servers.contains("s2r2.sim"), "{servers}");
    assert!(keepers.contains("s2r3.sim") && keepers.contains("s1r1.sim"), "{keepers}");
}

#[test]
fn both_plans_can_be_made_on_any_thread() {
    fn is_send(_: impl Send) {}
    let sim = crate::testing::cluster();
    let (cx, op, roles) = (sim.op_cx(), op(), NewRoles::Keeper);
    let topology = Topology { cluster: ClusterName::new("sim"), nodes: vec![] };
    let setup = setup();
    is_send(add(&cx, &topology, &op, &roles, &setup));
    is_send(remove(&cx, &topology, &op, "s1r1", RemovalPolicy::default()));
}
