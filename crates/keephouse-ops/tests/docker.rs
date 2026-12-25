//! The steps that can do harm, on real machines: systemd, ClickHouse and Keeper in containers.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Docker, MIDDLE, NEWEST, OLDEST};
use keephouse_core::cloud::LaunchRequest;
use keephouse_core::event::{Event, EventSink};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPolicy;
use keephouse_core::keeper::Keeper as _;
use keephouse_core::lease::FREE;
use keephouse_core::plan::{OpCx, Plan, Step, StepState};
use keephouse_core::sql::Sql;
use keephouse_core::{Error, Node, NodeState, Result, tags};
use keephouse_keeper::KeeperClient;
use keephouse_ops::begin::{Begun, MigrationLock, OperationId, begin};
use keephouse_ops::observe::Service;
use keephouse_ops::steps::*;
use keephouse_schema::LostParts;

const PATIENCE: Duration = Duration::from_secs(240);

fn boxed(step: impl Step + 'static) -> Box<dyn Step> {
    Box::new(step)
}

async fn blocked(cluster: &Docker, step: &impl Step) -> Vec<String> {
    match step.state(&cluster.op_cx()).await.unwrap() {
        StepState::Blocked(refusals) => {
            eprintln!("{} is blocked: {refusals:#?}", step.id());
            refusals.into_iter().map(|r| r.rule).collect()
        }
        state => panic!("{} is {state:?}", step.id()),
    }
}

fn rules(result: Result<()>) -> Vec<String> {
    match result {
        Err(Error::Refused(refusals) | Error::Halted { refusals, .. }) => {
            eprintln!("refused: {refusals:#?}");
            refusals.into_iter().map(|r| r.rule).collect()
        }
        other => panic!("it should have been refused, and gave {other:?}"),
    }
}

/// Two shards with a replicated table of 30 rows each, and on s1r1 rows that only it knows: in a
/// buffer, in the queue of asynchronous inserts, and on their way to the other shard.
async fn with_tables(cluster: &Docker) {
    let on_cluster = [
        "CREATE DATABASE app ON CLUSTER sim",
        "CREATE TABLE app.events ON CLUSTER sim (id UInt64, what String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/events', '{replica}') ORDER BY id",
        "CREATE TABLE app.all ON CLUSTER sim AS app.events ENGINE = Distributed(sim, app, events, id)",
        "CREATE DATABASE rep ON CLUSTER sim ENGINE = Replicated('/clickhouse/databases/rep', '{shard}', '{replica}')",
    ];
    for statement in on_cluster {
        cluster.sql("s1r1", statement).await;
    }
    cluster.sql("s1r1", "CREATE TABLE rep.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id").await;
    for shard in ["s1r1", "s2r1"] {
        for from in [0, 10, 20] {
            let insert = format!("INSERT INTO app.events SELECT number + {from}, 'plain' FROM numbers(10)");
            cluster.sql(shard, &insert).await;
        }
    }
}

async fn with_rows_in_flight(cluster: &Docker) {
    let statements = [
        "CREATE TABLE app.buffer AS app.events ENGINE = Buffer(app, events, 1, 600, 600, 1000000, 1000000, 1000000000, 1000000000)",
        "INSERT INTO app.buffer SELECT number + 100, 'buffered' FROM numbers(7)",
        "INSERT INTO app.events SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_busy_timeout_max_ms = 600000,
            async_insert_busy_timeout_min_ms = 600000, async_insert_use_adaptive_busy_timeout = 0 VALUES (200, 'async')",
        "SYSTEM STOP DISTRIBUTED SENDS app.all",
        // Odd ids belong to shard 2.
        "INSERT INTO app.all SELECT number * 2 + 1001, 'distributed' FROM numbers(5)",
    ];
    for statement in statements {
        cluster.sql("s1r1", statement).await;
    }
    let held = "SELECT (SELECT count() FROM system.asynchronous_inserts), (SELECT sum(data_files) > 0 FROM
        system.distribution_queue), (SELECT total_bytes > 0 FROM system.tables WHERE name = 'buffer') FORMAT TSV";
    assert_eq!(cluster.sql("s1r1", held).await, "1\t1\t1", "the test holds nothing back");
}

/// The name leads to this machine, wherever one asks.
async fn leads_to(cluster: &Docker, name: &str, node: &Node) {
    for from in ["s1r2", "s2r2"] {
        let found = cluster.shell(from, &format!("getent ahostsv4 {name} | cut -d' ' -f1 | sort -u")).await;
        assert_eq!(Some(found), node.address, "{name} on {from}");
    }
}

/// Connect `server` to the Keeper on `keeper`.
async fn use_keeper(cluster: &Docker, server: &str, keeper: &str) {
    for _ in 0..60 {
        if cluster.sql(server, "SELECT host FROM system.zookeeper_connection").await == keeper {
            return;
        }
        // It picks one of the members at random.
        cluster.sql(server, "SYSTEM RECONNECT ZOOKEEPER").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    panic!("{server} does not connect to {keeper}");
}

fn drain(target: &Target, op: &OperationId, policy: Option<RemovalPolicy>) -> Vec<Box<dyn Step>> {
    let hand_over = match policy {
        Some(policy) => HandOver::before_removal(target.clone(), op, policy),
        None => HandOver::before_restart(target.clone(), op),
    };
    vec![
        boxed(MoveLeadership::new(target.clone())),
        boxed(LeaveTraffic::new(target.clone(), op)),
        boxed(CloseListeners::new(target.clone(), op)),
        boxed(WaitQuiet::new(target.clone(), op, PATIENCE)),
        boxed(Flush::new(target.clone(), op)),
        boxed(hand_over),
        boxed(StopService::new(target.clone(), Service::Server, op)),
    ]
}

async fn restart(version: &str) {
    let cluster = Docker::start("restart", version, 2, 2).await;
    with_tables(&cluster).await;
    with_rows_in_flight(&cluster).await;
    let node = cluster.node("s1r1").await;
    let (target, op) = (Target::of(&node), OperationId::new("restart", "s1r1").unwrap());

    // A client that is in the middle of something.
    let query = "SELECT sum(sleepEachRow(1)) FROM numbers(25) SETTINGS max_block_size = 1, \
                 function_sleep_max_microseconds_per_block = 0";
    let client = {
        let (cluster, script) = (cluster.clone(), format!("clickhouse-client -q '{query}' && echo finished"));
        tokio::spawn(async move { cluster.shell("s1r1", &script).await })
    };
    cluster.eventually("s1r1", "SELECT count() FROM system.processes WHERE query LIKE '%sleepEachRow(1)%25%' AND query NOT LIKE '%processes%'", "1").await;

    let steps = || {
        let mut steps = vec![boxed(CheckFit::without(&op, &target)), boxed(Mark::working(target.clone(), &op))];
        steps.extend(drain(&target, &op, None));
        steps.extend([
            boxed(StartService::new(target.clone(), Service::Server)),
            boxed(WaitReady::new(target.clone(), PATIENCE)),
            boxed(JoinTraffic::new(target.clone())),
            boxed(Mark::finished(target.clone())),
        ]);
        steps
    };
    cluster.run_with_crashes(steps).await.unwrap();

    assert!(client.await.unwrap().ends_with("finished"), "the drain cut a query off");
    // A second signal ends the server at once: queries are dropped, and it never gets to its last words.
    let stops = "log=/var/log/clickhouse-server/clickhouse-server.log
        echo $(grep -cF 'Received termination signal (Terminated)' $log) begun, \
             $(grep -cF 'Stop SignalListener thread' $log) finished";
    assert_eq!(cluster.shell("s1r1", stops).await, "1 begun, 1 finished");
    for node in ["s1r1", "s1r2"] {
        cluster
            .eventually(
                node,
                "SELECT what, count() FROM app.events GROUP BY what ORDER BY what FORMAT TSV",
                "async\t1\nbuffered\t7\nplain\t30",
            )
            .await;
    }
    cluster.eventually("s2r2", "SELECT count() FROM app.events WHERE what = 'distributed'", "5").await;
    let connect = "clickhouse-client -h s1r1 -q 'SELECT 1'; curl -s 'http://s1r1:8123/?query=SELECT+2'";
    assert_eq!(cluster.shell("s1r2", connect).await, "1\n2", "clients can connect again");
    let node = cluster.node("s1r1").await;
    assert_eq!((node.operation, node.state), (None, NodeState::Running));

    // This is how two signals look. The query would keep the server up for 20 more seconds, and the second
    // signal ends it at once. Whether it still logs that signal is a matter of luck.
    let twice = format!(
        "(clickhouse-client -q '{query}' >/dev/null 2>&1 &); sleep 4
        pid=$(systemctl show -p MainPID --value clickhouse-server)
        kill -TERM $pid; sleep 1; kill -0 $pid && echo still there; kill -TERM $pid; sleep 3; kill -0 $pid || echo gone"
    );
    assert_eq!(cluster.shell("s1r1", &twice).await, "still there\ngone");
    let seen = cluster.shell("s1r1", stops).await;
    assert!(["2 begun, 1 finished", "3 begun, 1 finished"].contains(&seen.as_str()), "a second signal gives {seen}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_busy_server_restarts_once_and_loses_nothing_on_the_oldest_version() {
    restart(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_busy_server_restarts_once_and_loses_nothing() {
    restart(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_busy_server_restarts_once_and_loses_nothing_on_the_newest_version() {
    restart(NEWEST).await;
}

async fn remove_and_add(version: &str) {
    let cluster = Docker::start("remove", version, 2, 2).await;
    with_tables(&cluster).await;
    let node = cluster.node("s1r1").await;
    let (target, op) = (Target::of(&node), OperationId::new("remove", "s1r1").unwrap());

    let policy = RemovalPolicy::default();
    let early = Terminate::new(&node, &op, policy);
    assert_eq!(blocked(&cluster, &early).await, ["not-retiring"]);
    assert_eq!(blocked(&cluster, &ForgetReplica::new(&node, &op, policy)).await, ["machine-exists"]);

    // The peer does not get the last part before it is allowed to.
    cluster.sql("s1r2", "SYSTEM STOP FETCHES app.events").await;
    cluster.sql("s1r1", "INSERT INTO app.events VALUES (300, 'last')").await;
    let release = {
        let cluster = cluster.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            cluster.sql("s1r2", "SYSTEM START FETCHES app.events").await;
        })
    };
    let hand_over = || vec![boxed(HandOver::before_removal(target.clone(), &op, policy))];
    cluster.run_with_crashes(hand_over).await.unwrap();
    assert!(release.is_finished(), "it did not wait for the part");
    assert_eq!(cluster.sql("s1r2", "SELECT count() FROM app.events").await, "31");

    // The member that goes leaves clients behind.
    use_keeper(&cluster, "s1r2", "s1r1").await;
    use_keeper(&cluster, "s2r2", "s1r1").await;
    let steps = || {
        let mut steps = vec![
            boxed(CheckFit::without(&op, &target)),
            boxed(CheckRemovable::new(target.clone(), &op, policy)),
            boxed(Mark::retiring(target.clone(), &op)),
        ];
        steps.extend(drain(&target, &op, Some(policy)));
        steps.extend([
            boxed(RemoveKeeper::new(1)),
            boxed(Terminate::new(&node, &op, policy)),
            boxed(ForgetReplica::new(&node, &op, policy)),
            boxed(UpdateClusterLists::new()),
        ]);
        steps
    };
    cluster.run_with_crashes(steps).await.unwrap();

    assert!(cluster.nodes().await.iter().all(|n| n.name != "s1r1" || n.state == NodeState::Terminated));
    assert_eq!(cluster.keeper_ids().await, [2, 3]);
    assert_eq!(cluster.sql("s1r2", "SELECT count(), max(id) FROM app.events FORMAT TSV").await, "31\t300");
    let left = "SELECT count() FROM system.replicas WHERE mapContains(replica_is_active, 's1r1')";
    assert_eq!(cluster.sql("s1r2", left).await, "0");
    let left = "SELECT name FROM system.zookeeper WHERE path = '/clickhouse/databases/rep/replicas' ORDER BY name";
    assert_eq!(cluster.sql("s1r2", left).await, "1|s1r2\n2|s2r1\n2|s2r2");
    let hosts = "SELECT groupArray(host_name) FROM (SELECT host_name FROM system.clusters WHERE cluster = 'sim' ORDER BY host_name)";
    for name in ["s1r2", "s2r1", "s2r2"] {
        assert_eq!(cluster.sql(name, hosts).await, "['s1r2','s2r1','s2r2']");
    }
    // Nobody waits for the node that is gone.
    cluster.sql("s2r1", "CREATE TABLE app.after ON CLUSTER sim (id UInt8) ENGINE = Memory").await;
    cluster.sql("s2r2", "CREATE TABLE rep.after (id UInt8) ENGINE = Memory").await;

    // A new one takes its place, and Keeper gets its third member back.
    let op = OperationId::new("add", "s1r3").unwrap();
    let tags = [(tags::REPLICA, "s1r3"), (tags::HOST, "s1r3"), (tags::ROLES, "server+keeper"), (tags::KEEPER_ID, "4")];
    let request = LaunchRequest {
        like: cluster.node("s1r2").await.id,
        name: "s1r3".into(),
        tags: tags.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        user_data: String::new(),
        new_data_disk: true,
        image: None,
        idempotency_token: String::new(),
    };
    let from = cluster.node("s1r2").await;
    let steps = || {
        let launch = Launch::new(request.clone(), None, &op);
        let new = launch.target();
        vec![
            boxed(CheckFit::all(&op)),
            boxed(launch),
            boxed(MoveName::new("s1r3", new.clone())),
            boxed(WaitBoot::new(new.clone())),
            boxed(StartService::new(new.clone(), Service::Keeper)),
            boxed(AddKeeper::new(new.clone())),
            boxed(StartService::new(new.clone(), Service::Server)),
            boxed(CopySchema::new(&from, new.clone())),
            boxed(UpdateClusterLists::new().with(new.clone())),
            boxed(WaitReady::new(new.clone(), PATIENCE)),
            boxed(WaitComplete::new(new.clone(), LostParts::new(), PATIENCE)),
            boxed(JoinTraffic::new(new.clone())),
            boxed(Mark::finished(new)),
        ]
    };
    cluster.run_with_crashes(steps).await.unwrap();
    assert_eq!(cluster.nodes().await.iter().filter(|n| n.name == "s1r3").count(), 1);
    leads_to(&cluster, "s1r3", &cluster.node("s1r3").await).await;
    assert_eq!(cluster.keeper_ids().await, [2, 3, 4]);
    assert_eq!(cluster.sql("s1r3", "SELECT count(), max(id) FROM app.events FORMAT TSV").await, "31\t300");
    cluster.sql("s1r3", "INSERT INTO app.events VALUES (400, 'new')").await;
    cluster.eventually("s1r2", "SELECT count() FROM app.events WHERE id = 400", "1").await;
    cluster.eventually("s1r3", "SELECT count() FROM system.tables WHERE database = 'rep'", "2").await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replica_leaves_and_another_joins_on_the_oldest_version() {
    remove_and_add(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replica_leaves_and_another_joins() {
    remove_and_add(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_replica_leaves_and_another_joins_on_the_newest_version() {
    remove_and_add(NEWEST).await;
}

#[derive(Default)]
struct Warnings(Mutex<Vec<String>>);

impl EventSink for Warnings {
    fn emit(&self, event: Event) {
        eprintln!("{event:?}");
        if let Event::Warning { message } = event {
            self.0.lock().unwrap().push(message);
        }
    }
}

/// Runs something on the machine in the last moment before the order to stop.
struct LastMoment(Docker, &'static str);

#[async_trait]
impl NodeExec for LastMoment {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        if script.label == "stop clickhouse-server" {
            self.0.shell(&node.name, self.1).await;
        }
        NodeExec::run(&self.0, node, script).await
    }

    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        self.0.put_file(node, path, contents, mode, owner).await
    }
}

/// Rows that come in after the drain are on this machine only, and nobody can ask a stopped server.
async fn leave_late(version: &str) {
    let cluster = Docker::start("late", version, 1, 3).await;
    let extra = "echo '<clickhouse>
            <protocols><more><type>tcp</type><host>0.0.0.0</host><port>9500</port></more></protocols>
            <asynchronous_insert_log><database>system</database><table>asynchronous_insert_log</table></asynchronous_insert_log>
            <shutdown_wait_unfinished>5</shutdown_wait_unfinished>
        </clickhouse>' >/etc/clickhouse-server/config.d/zz-more.xml; systemctl restart clickhouse-server";
    cluster.shell("s1r1", extra).await;
    cluster.eventually("s1r1", "SELECT 1", "1").await;
    for table in ["notes", "moment", "quiet"] {
        cluster.sql("s1r1", "CREATE DATABASE IF NOT EXISTS app").await;
        cluster.sql("s1r1", &format!("CREATE TABLE app.{table} (id UInt64) ENGINE = MergeTree ORDER BY id")).await;
    }
    cluster
        .sql("s1r1", "CREATE TABLE app.strict (id UInt64, CONSTRAINT few CHECK id < 10) ENGINE = MergeTree ORDER BY id")
        .await;
    let accepted = "INSERT INTO app.strict SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0,
        async_insert_busy_timeout_max_ms = 600000, async_insert_busy_timeout_min_ms = 600000 VALUES (100)";
    cluster.sql("s1r1", accepted).await;

    let node = cluster.node("s1r1").await;
    let (target, op) = (Target::of(&node), OperationId::new("remove", "s1r1").unwrap());
    let policy = RemovalPolicy::default();
    let execute = async |steps, exec: Arc<dyn NodeExec>| {
        let warnings = Arc::new(Warnings::default());
        let plan = Plan { operation: op.to_string(), steps, will_not: vec![] };
        let result = plan.execute(&OpCx { events: warnings.clone(), exec, ..cluster.op_cx() }).await;
        let warnings = warnings.0.lock().unwrap().join("\n");
        (result, warnings)
    };
    let plain: Arc<dyn NodeExec> = Arc::new(cluster.clone());
    let last_moment = |what| -> Arc<dyn NodeExec> { Arc::new(LastMoment(cluster.clone(), what)) };
    let open = "netstat -ltn | grep -c ':9500 '";
    assert_eq!(cluster.shell("s1r1", open).await, "1");
    let mut steps = drain(&target, &op, Some(policy));
    let stop = steps.pop().unwrap();
    steps.insert(0, boxed(Mark::retiring(target.clone(), &op)));
    steps.push(boxed(RemoveKeeper::new(1)));
    let (result, warnings) = execute(steps, plain.clone()).await;
    result.unwrap();
    assert!(warnings.contains("app.strict (VIOLATED_CONSTRAINT)"), "{warnings}");
    assert_eq!(cluster.shell("s1r1", open).await, "0", "clients can still come in");

    // Now the operator reads the plan for a while, or the run was killed.
    cluster.sql("s1r1", "INSERT INTO app.notes VALUES (1), (2)").await;
    let (result, warnings) =
        execute(vec![stop], last_moment("clickhouse-client -q 'INSERT INTO app.moment VALUES (3), (4)'")).await;
    result.unwrap();
    assert_eq!(warnings, "", "it ended in an orderly way");
    let terminate = Terminate::new(&node, &op, policy);
    let StepState::Blocked(refusals) = terminate.state(&cluster.op_cx()).await.unwrap() else { panic!("it may go") };
    assert_eq!(refusals.iter().map(|r| r.rule.as_str()).collect::<Vec<_>>(), ["unreplicated-data"]);
    let reason = &refusals[0].reason;
    assert!(reason.contains("app.notes") && reason.contains("app.moment") && !reason.contains("app.quiet"), "{reason}");
    assert_eq!(rules(cluster.run(vec![boxed(terminate)]).await), ["unreplicated-data"]);

    // A connection that never says a word holds the end up, until ClickHouse gives up and drops
    // everything it has not done yet. Version 26.12 hangs up on such a client after 30 seconds, so it
    // comes at the end.
    cluster.run(vec![boxed(StartService::new(target.clone(), Service::Server))]).await.unwrap();
    assert_eq!(cluster.sql("s1r1", "SELECT count() FROM app.moment").await, "2");
    for table in ["notes", "moment"] {
        cluster.sql("s1r1", &format!("TRUNCATE TABLE app.{table}")).await;
    }
    let silent = "bash -c '(exec 3<>/dev/tcp/127.0.0.1/9000; sleep 600) >/dev/null 2>&1 & sleep 1'";
    let (result, warnings) = execute(drain(&target, &op, Some(policy)), last_moment(silent)).await;
    result.unwrap();
    assert!(warnings.contains("was cut off while it stopped"), "{warnings}");
    assert_eq!(blocked(&cluster, &Terminate::new(&node, &op, policy)).await, ["unknown-parts"]);

    // What the refusal advises.
    let mut steps = vec![boxed(StartService::new(target.clone(), Service::Server))];
    steps.extend(drain(&target, &op, Some(policy)));
    steps.push(boxed(Terminate::new(&node, &op, policy)));
    let (result, warnings) = execute(steps, plain).await;
    result.unwrap();
    assert!(!warnings.contains("ClickHouse on s1r1"), "{warnings}");
    assert!(cluster.nodes().await.iter().all(|n| n.name != "s1r1" || n.state == NodeState::Terminated));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_come_late_are_not_destroyed_on_the_oldest_version() {
    leave_late(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_come_late_are_not_destroyed() {
    leave_late(MIDDLE).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rows_that_come_late_are_not_destroyed_on_the_newest_version() {
    leave_late(NEWEST).await;
}

/// A new machine under the old name, with the old disk and so with the data. Its Keeper is a new member.
async fn replace_by_hand(version: &str) {
    let cluster = Docker::start("replace", version, 2, 2).await;
    with_tables(&cluster).await;
    cluster.sql("s1r1", "CREATE TABLE app.local (id UInt8) ENGINE = MergeTree ORDER BY id").await;
    cluster.sql("s1r1", "INSERT INTO app.local VALUES (7)").await;
    let uuid = cluster.sql("s1r1", "SELECT serverUUID()").await;
    let node = cluster.node("s1r1").await;
    let (old, op) = (Target::of(&node), OperationId::new("replace", "s1r1").unwrap());
    let disk = node.data_disks.clone().unwrap().remove(0).id;
    let request = LaunchRequest {
        like: node.id.clone(),
        name: "s1r1".into(),
        tags: BTreeMap::from([(tags::KEEPER_ID.to_owned(), "4".to_owned())]),
        user_data: String::new(),
        new_data_disk: false,
        image: None,
        idempotency_token: String::new(),
    };
    let steps = || {
        let launch = Launch::new(request.clone(), Some(node.id.clone()), &op);
        let new = launch.target();
        let mut steps = vec![
            boxed(CheckFit::without(&op, &old)),
            boxed(Mark::retiring(old.clone(), &op)),
            boxed(launch),
            boxed(WaitBoot::before_disk(new.clone())),
        ];
        steps.extend(drain(&old, &op, None));
        steps.extend([
            boxed(RemoveKeeper::new(1)),
            boxed(PowerOff::new(old.clone())),
            boxed(MoveDisk::new(disk.clone(), old.clone(), new.clone())),
            boxed(MoveName::new("s1r1", new.clone())),
            boxed(AddKeeper::new(new.clone())),
            boxed(WaitBoot::new(new.clone())),
            boxed(StartService::new(new.clone(), Service::Server)),
            boxed(WaitReady::new(new.clone(), PATIENCE)),
            boxed(JoinTraffic::new(new.clone())),
            boxed(Terminate::new(&node, &op, RemovalPolicy::default()).after_moving(disk.clone())),
            boxed(UpdateClusterLists::new()),
            boxed(Mark::finished(new)),
        ]);
        steps
    };
    cluster.run_with_crashes(steps).await.unwrap();

    let all = cluster.nodes().await;
    let live: Vec<_> = all.iter().filter(|n| n.name == "s1r1" && n.state != NodeState::Terminated).collect();
    assert_eq!((live.len(), live[0].state), (1, NodeState::Running));
    assert_ne!(live[0].id, node.id);
    leads_to(&cluster, "s1r1", live[0]).await;
    assert_eq!(cluster.sql("s1r1", "SELECT serverUUID()").await, uuid, "the server came along with its disk");
    assert_eq!(cluster.sql("s1r1", "SELECT id FROM app.local").await, "7");
    assert_eq!(cluster.keeper_ids().await, [2, 3, 4]);
    // Its peer reaches it by name, and replication goes both ways.
    cluster.sql("s1r2", "INSERT INTO app.events VALUES (500, 'to the new one')").await;
    cluster.eventually("s1r1", "SELECT count() FROM app.events", "31").await;
    cluster.sql("s1r1", "INSERT INTO app.events VALUES (501, 'from the new one')").await;
    cluster.eventually("s1r2", "SELECT count() FROM app.events", "32").await;
    assert_eq!(cluster.sql("s2r2", "SELECT count() FROM clusterAllReplicas(sim, system.one)").await, "4");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_is_replaced_and_keeps_its_disk_and_name_on_the_oldest_version() {
    replace_by_hand(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_is_replaced_and_keeps_its_disk_and_name() {
    replace_by_hand(MIDDLE).await;
}

async fn dead_with_the_last_copy(version: &str) {
    let cluster = Docker::start("dead", version, 2, 2).await;
    with_tables(&cluster).await;
    let node = cluster.node("s1r1").await;
    let (target, op) = (Target::of(&node), OperationId::new("remove", "s1r1").unwrap());
    cluster.sql("s1r2", "SYSTEM STOP FETCHES app.events").await;
    cluster.sql("s1r1", "INSERT INTO app.events VALUES (300, 'only here')").await;
    let paused = "SELECT count() FROM system.replication_queue WHERE type = 'GET_PART'";
    cluster.eventually("s1r2", paused, "1").await;
    cluster.kill("s1r1").await;
    cluster.sql("s1r2", "SYSTEM START FETCHES app.events").await;

    // Until Keeper forgets s1r1 its peer waits for that part, and falls behind for ever.
    cluster.eventually("s1r2", "SELECT max(absolute_delay) > 60 FROM system.replicas", "1").await;
    assert!(blocked(&cluster, &CheckFit::all(&op)).await.contains(&"node-not-ready".to_owned()));

    // The machine may come back, and nobody can ask it what it has.
    let policy = RemovalPolicy::default();
    let refused = blocked(&cluster, &CheckRemovable::new(target.clone(), &op, policy)).await;
    for rule in ["unknown-parts", "parts-peers-need", "last-healthy-replica"] {
        assert!(refused.contains(&rule.to_owned()), "{rule}: {refused:?}");
    }
    assert_eq!(blocked(&cluster, &ForgetReplica::new(&node, &op, policy)).await, ["machine-exists"]);

    let steps = |accept_lost_parts| {
        let policy = RemovalPolicy {
            accept_unknown_parts: true,
            accept_unreplicated_loss: true,
            accept_lost_parts,
            ..RemovalPolicy::default()
        };
        vec![
            boxed(CheckFit::without(&op, &target)),
            boxed(Mark::retiring(target.clone(), &op)),
            boxed(RemoveKeeper::new(1)),
            boxed(Terminate::new(&node, &op, policy)),
            boxed(ForgetReplica::new(&node, &op, policy)),
            boxed(UpdateClusterLists::new()),
        ]
    };
    // As long as nobody gives the part up, the peer that waits for it does not count as healthy.
    let refused = rules(cluster.run_with_crashes(|| steps(0)).await);
    assert_eq!(refused, ["last-healthy-replica", "parts-peers-need"]);
    assert_eq!(cluster.node("s1r1").await.state, NodeState::Stopped, "nothing was destroyed");
    cluster.run_with_crashes(|| steps(1)).await.unwrap();
    assert_eq!(cluster.keeper_ids().await, [2, 3]);
    cluster.eventually("s1r2", "SELECT max(absolute_delay) FROM system.replicas", "0").await;
    cluster.sql("s1r2", "INSERT INTO app.events VALUES (301, 'after')").await;
    assert_eq!(cluster.sql("s1r2", "SELECT count() FROM app.events").await, "31");
    assert_eq!(CheckFit::all(&op).state(&cluster.op_cx()).await.unwrap(), StepState::Done);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_dead_machine_with_the_last_copy_of_a_part_needs_the_operators_word_on_the_oldest_version() {
    dead_with_the_last_copy(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_dead_machine_with_the_last_copy_of_a_part_needs_the_operators_word() {
    dead_with_the_last_copy(MIDDLE).await;
}

async fn tags_of_another(version: &str) {
    let cluster = Docker::start("tags", version, 2, 2).await;
    with_tables(&cluster).await;
    let (one, two) = (cluster.node("s1r1").await, cluster.node("s2r1").await);
    for key in [tags::NAME, tags::HOST, tags::SHARD, tags::REPLICA, tags::KEEPER_ID] {
        cluster.tag(&one.id, key, &two.tags[key]);
        cluster.tag(&two.id, key, &one.tags[key]);
    }
    let op = OperationId::new("remove", "s1r1").unwrap();
    let node = cluster.node("s1r1").await;
    assert_eq!(node.id, two.id);
    let target = Target::of(&node);
    assert_eq!(blocked(&cluster, &StopService::new(target.clone(), Service::Server, &op)).await, ["wrong-machine"]);
    assert!(blocked(&cluster, &CheckFit::without(&op, &target)).await.contains(&"wrong-machine".to_owned()));
    cluster.run(vec![boxed(Mark::retiring(target, &op))]).await.unwrap();
    let terminate = Terminate::new(&node, &op, RemovalPolicy::default());
    assert_eq!(rules(cluster.run(vec![boxed(terminate)]).await), ["wrong-machine"]);
    assert_eq!(cluster.nodes().await.iter().filter(|n| n.state == NodeState::Running).count(), 4);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_with_the_tags_of_another_is_not_touched_on_the_oldest_version() {
    tags_of_another(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_machine_with_the_tags_of_another_is_not_touched() {
    tags_of_another(MIDDLE).await;
}

/// What stands in for the lock of the migrations.
struct Migrations(Option<&'static str>);

#[async_trait]
impl MigrationLock for Migrations {
    async fn holder(&self, _sql: &dyn Sql, servers: &[Node]) -> Result<Option<String>> {
        assert_eq!(servers.len(), 3);
        Ok(self.0.map(Into::into))
    }
}

/// With the lock in a real Keeper.
async fn killed_and_found(version: &str) {
    let cluster = Docker::start("begin", version, 1, 3).await;
    let start = async |subject: &str, migration| {
        begin(cluster.op_cx(), "restart", subject, "test", Box::leak(Box::new(Migrations(migration)))).await
    };
    let lock = async || {
        let client = KeeperClient::new(Arc::new(cluster.clone()));
        let found = client.get(&cluster.node("s1r2").await, "/keephouse/sim/lock").await.unwrap();
        found.map(|lock| lock.data).filter(|data| data != FREE)
    };
    let mark = async |begun: &Begun, step: Mark| {
        let plan = Plan { operation: begun.operation.to_string(), steps: vec![boxed(step)], will_not: vec![] };
        begun.execute(&plan).await.unwrap();
    };
    let target = Target::of(&cluster.node("s1r1").await);

    let Err(Error::Locked(who)) = start("s1r1", Some("manage.py on web 3")).await.map(|_| ()) else {
        panic!("it began during a migration")
    };
    assert!(who.contains("manage.py on web 3"), "{who}");
    assert_eq!(lock().await, None, "it has to give way");

    // Killed after it marked its machine, with the lock in its hands.
    let first = start("s1r1", None).await.unwrap();
    assert!(!first.resumed);
    Mark::working(target.clone(), &first.operation).run(&first.cx).await.unwrap();
    assert!(lock().await.unwrap().contains(first.operation.as_str()));
    let killed = first.operation.clone();
    drop(first);

    assert_eq!(rules(start("s1r2", None).await.map(|_| ())), ["operation-in-progress"]);
    let again = start("s1r1", None).await.unwrap();
    assert!(again.resumed);
    assert_eq!(again.operation, killed);
    mark(&again, Mark::finished(target)).await;
    assert_eq!(lock().await, None);

    let next = start("s1r2", None).await.unwrap();
    assert!(!next.resumed);
    next.release().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_operation_that_was_killed_is_found_again_and_keeps_others_out_on_the_oldest_version() {
    killed_and_found(OLDEST).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_operation_that_was_killed_is_found_again_and_keeps_others_out() {
    killed_and_found(MIDDLE).await;
}
