//! The steps that can do harm, on real machines: systemd, ClickHouse and Keeper in containers.
#![allow(clippy::unwrap_used, clippy::print_stderr)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Docker, on_versions, rules};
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

const PATIENCE: Duration = Duration::from_secs(240);

on_versions! {
    [OLDEST MIDDLE NEWEST]
    leave_late
}

on_versions! {
    [OLDEST MIDDLE]
    tags_of_another
    killed_and_found
}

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

fn drain(target: &Target, op: &OperationId, policy: RemovalPolicy) -> Vec<Box<dyn Step>> {
    vec![
        boxed(MoveLeadership::new(target.clone())),
        boxed(LeaveTraffic::new(target.clone(), op)),
        boxed(CloseListeners::new(target.clone(), op)),
        boxed(WaitQuiet::new(target.clone(), op, PATIENCE)),
        boxed(Flush::new(target.clone(), op)),
        boxed(HandOver::before_removal(target.clone(), op, policy)),
        boxed(StopService::new(target.clone(), Service::Server, op)),
    ]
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
    let mut steps = drain(&target, &op, policy);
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
    let (result, warnings) = execute(drain(&target, &op, policy), last_moment(silent)).await;
    result.unwrap();
    assert!(warnings.contains("was cut off while it stopped"), "{warnings}");
    assert_eq!(blocked(&cluster, &Terminate::new(&node, &op, policy)).await, ["unknown-parts"]);

    // What the refusal advises.
    let mut steps = vec![boxed(StartService::new(target.clone(), Service::Server))];
    steps.extend(drain(&target, &op, policy));
    steps.push(boxed(Terminate::new(&node, &op, policy)));
    let (result, warnings) = execute(steps, plain).await;
    result.unwrap();
    assert!(!warnings.contains("ClickHouse on s1r1"), "{warnings}");
    assert!(cluster.nodes().await.iter().all(|n| n.name != "s1r1" || n.state == NodeState::Terminated));
}

async fn tags_of_another(version: &str) {
    let cluster = Docker::start("tags", version, 2, 2).await;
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
