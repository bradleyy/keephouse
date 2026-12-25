//! What goes wrong around an operation: machines that are destroyed by hand, statements in the queue, and
//! what somebody made on one server only.

use std::process::Command;

use super::*;
use crate::common::in_node;

/// Every test here on each supported version.
macro_rules! on_each_version {
    ($($test:ident)*) => {
        on_each_version!(@oldest OLDEST $($test)*);
        on_each_version!(@middle MIDDLE $($test)*);
        on_each_version!(@newest NEWEST $($test)*);
    };
    (@$name:ident $version:ident $($test:ident)*) => {
        mod $name {
            $(#[tokio::test]
            #[ignore = "needs Docker"]
            async fn $test() {
                super::$test(super::$version).await;
            })*
        }
    };
}

on_each_version! {
    a_view_into_a_replicated_table_keeps_nobody
    rows_that_come_at_the_very_end_are_not_destroyed
    what_was_made_on_one_server_only_is_named
    statements_that_passed_the_new_node_by_are_waited_for
    a_part_that_only_the_dead_node_had_is_given_up_by_number
    keeper_nodes_in_a_list_of_the_operator_are_checked
    a_dead_node_goes_with_the_operators_word
    destroyed_nodes_can_be_removed
    a_machine_that_died_while_it_was_added_does_not_stop_the_next
    an_addition_can_be_given_up
    a_server_that_somebody_starts_again_is_not_destroyed
}

const ONE_SHARD: &str = "1";

async fn is_gone(cluster: &Docker, node: &str) {
    assert!(cluster.nodes().await.iter().all(|n| n.name != node || n.state == NodeState::Terminated));
    let known = format!("SELECT count() FROM system.replicas WHERE mapContains(replica_is_active, '{node}')");
    assert_eq!(cluster.sql("s1r1", &known).await, "0");
}

/// Runs `then` once, when this step starts.
fn at_step(cluster: &Docker, step: &'static str, then: impl Future<Output = ()> + Send + 'static) -> OpCx {
    let (tell, mut starts) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(started) = starts.recv().await {
            if started == step {
                return then.await;
            }
        }
    });
    OpCx { events: Arc::new(Watch(tell)), ..cluster.op_cx() }
}

/// The view names the folders of its target as its own, and the server fetches parts until it stops.
async fn a_view_into_a_replicated_table_keeps_nobody(version: &str) {
    let cluster = Docker::start("view", version, 1, 4).await;
    with_tables(&cluster, 1).await;
    let paths = "SELECT count() FROM system.tables WHERE name = 'counted' AND notEmpty(data_paths)";
    assert_eq!(cluster.sql("s1r4", paths).await, "1", "there is nothing to be mistaken about");
    let writers: Vec<_> = ["s1r1", "s1r2"]
        .map(|on| {
            let cluster = cluster.clone();
            let write = "rm -f /tmp/stop; n=0; while [ ! -e /tmp/stop ]; do
                clickhouse-client -q \"INSERT INTO app.events SELECT 1000 + number, 'new' FROM numbers(5)\"; done";
            tokio::spawn(async move { cluster.shell(on, write).await })
        })
        .into();
    let removed = remove(&cluster, "s1r4", RemovalPolicy::default()).await;
    for (on, writer) in ["s1r1", "s1r2"].into_iter().zip(writers) {
        cluster.shell(on, "touch /tmp/stop").await;
        writer.await.unwrap();
    }
    removed.unwrap();
    is_gone(&cluster, "s1r4").await;
}

/// And the same look still finds rows of a table that does not replicate.
async fn rows_that_come_at_the_very_end_are_not_destroyed(version: &str) {
    let cluster = Docker::start("end", version, 1, 4).await;
    with_tables(&cluster, 1).await;
    cluster.sql("s1r1", "CREATE TABLE app.notes ON CLUSTER sim (id UInt64) ENGINE = MergeTree ORDER BY id").await;
    // Between the last look at the tables and the order to stop.
    let world = cluster.clone();
    let insert = tokio::spawn(async move {
        let insert = "until [ -e /run/keephouse/clickhouse-server.stopped-by ]; do sleep 0.02; done
            curl -sS --fail-with-body http://127.0.0.1:8124/ -d 'INSERT INTO app.notes VALUES (1)' && echo written";
        world.shell("s1r4", insert).await
    });
    let refused = remove(&cluster, "s1r4", RemovalPolicy::default()).await;
    assert_eq!(insert.await.unwrap(), "written");
    let text = refused.as_ref().unwrap_err().to_string();
    assert!(text.contains("app.notes (written at the very end)") && !text.contains("app.counted"), "{text}");
    assert_eq!(rules(refused), ["unreplicated-data"]);
    assert_eq!(cluster.node("s1r4").await.state, NodeState::Running, "its rows are still there");
}

async fn what_was_made_on_one_server_only_is_named(version: &str) {
    let cluster = Docker::start("alone", version, 1, 4).await;
    with_tables(&cluster, 1).await;
    let make = [
        ("user", "reporting", "CREATE USER reporting IDENTIFIED WITH sha256_password BY 'x1'"),
        ("grant", "GRANT SELECT ON app", "GRANT SELECT ON app.* TO reporting"),
        ("function", "plus_one", "CREATE FUNCTION plus_one AS (x) -> x + 1"),
        ("view", "app.daily", "CREATE VIEW app.daily AS SELECT count() AS n FROM app.events"),
        ("row policy", "hide", "CREATE ROW POLICY hide ON app.events USING id < 5 TO reporting"),
    ];
    for (_, _, statement) in make {
        cluster.sql("s1r4", statement).await;
    }
    let refused = remove(&cluster, "s1r4", RemovalPolicy::default()).await;
    let text = refused.as_ref().unwrap_err().to_string();
    assert_eq!(rules(refused), ["only-on-node"]);
    for (kind, name, _) in make {
        assert!(text.contains(name), "the {kind} is not named: {text}");
    }
    assert!(!text.contains("x1") && !text.to_lowercase().contains("sha256"), "{text}");
    assert_eq!(cluster.node("s1r4").await.operation, None, "nothing has changed");
    assert_eq!(cluster.sql("s1r1", HOSTS).await, "s1r1 s1r2 s1r3 s1r4");

    // What another server has too goes without a word.
    for (_, _, statement) in make {
        cluster.sql("s1r1", statement).await;
    }
    remove(&cluster, "s1r4", RemovalPolicy::default()).await.unwrap();
    is_gone(&cluster, "s1r4").await;
}

/// The first statement takes a minute, and the one behind it makes a table that the new server has to have.
async fn statements_that_passed_the_new_node_by_are_waited_for(version: &str) {
    let cluster = Docker::start("ddl", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let world = cluster.clone();
    let cx = at_step(&cluster, "copy-schema:s1r4", async move {
        for statement in [
            "CREATE TABLE app.report ON CLUSTER sim ENGINE = MergeTree ORDER BY x
                AS SELECT number + sleepEachRow(1) AS x FROM numbers(60) SETTINGS max_block_size = 1,
                distributed_ddl_task_timeout = 0, function_sleep_max_microseconds_per_block = 0",
            "CREATE TABLE app.orders ON CLUSTER sim (id UInt64)
                ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/orders', '{replica}') ORDER BY id
                SETTINGS distributed_ddl_task_timeout = 0",
        ] {
            world.sql("s1r1", statement).await;
        }
    });
    add_with(cx, &NewRoles::Both { shard: ONE_SHARD.into() }).await.unwrap();
    let tables = "SELECT arrayStringConcat(arraySort(groupArray(name)), ' ') FROM system.tables WHERE database = 'app'";
    let all = "all counted events orders per_kind report";
    assert_eq!(cluster.sql("s1r1", tables).await, all);
    assert_eq!(cluster.sql("s1r4", tables).await, all, "it gets traffic without them");
    cluster.sql("s1r1", "INSERT INTO app.orders VALUES (1)").await;
    cluster.eventually("s1r4", "SELECT count() FROM app.orders", "1").await;
}

/// The peers know of the part and wait for it, so they seem to be far behind.
async fn a_part_that_only_the_dead_node_had_is_given_up_by_number(version: &str) {
    let cluster = Docker::start("part", version, 1, 4).await;
    with_tables(&cluster, 1).await;
    let peers = ["s1r1", "s1r2", "s1r3"];
    for peer in peers {
        cluster.sql(peer, "SYSTEM STOP FETCHES app.events").await;
    }
    cluster.sql("s1r4", "INSERT INTO app.events SELECT number + 100, 'only here' FROM numbers(10)").await;
    cluster.kill("s1r4").await;
    cluster.eventually("s1r1", "SELECT max(active_replicas) FROM system.replicas", "3").await;
    for peer in peers {
        cluster.sql(peer, "SYSTEM START FETCHES app.events").await;
    }
    let late = "SELECT max(absolute_delay) > 60 FROM system.replicas";
    cluster.eventually("s1r1", late, "1").await;

    let policy =
        RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    let refused = remove(&cluster, "s1r4", policy).await;
    let text = refused.unwrap_err().to_string();
    assert!(text.contains("--accept-lost-parts 1"), "{text}");
    remove(&cluster, "s1r4", RemovalPolicy { accept_lost_parts: 1, ..policy }).await.unwrap();
    is_gone(&cluster, "s1r4").await;
}

/// Lists that somebody else keeps, in a file with a name that is not ours.
async fn own_lists(cluster: &Docker, servers: &[&str], listed: &[&str], keepers: &[&str]) {
    let replica = |host: &&str| format!("<replica><host>{host}</host><port>9000</port></replica>");
    let node = |host: &&str| format!("<node><host>{host}</host><port>9181</port></node>");
    let list = format!(
        "<clickhouse><remote_servers replace=\"1\"><sim><shard><internal_replication>true</internal_replication>
         {}</shard></sim></remote_servers><!-- <zookeeper><node><host>nobody</host></node></zookeeper> -->
         <zookeeper replace=\"1\">{}</zookeeper></clickhouse>",
        listed.iter().map(replica).collect::<String>(),
        keepers.iter().map(node).collect::<String>()
    );
    for server in servers {
        let write = format!(
            "cd /etc/clickhouse-server/config.d; echo '{list}' >yy-mine.xml; rm -f zz-keephouse-cluster.xml
             clickhouse-client -q 'SYSTEM RELOAD CONFIG'"
        );
        cluster.shell(server, &write).await;
    }
}

async fn keeper_nodes_in_a_list_of_the_operator_are_checked(version: &str) {
    let cluster = Docker::start("mine", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    first_keeper_node(&cluster).await;
    let servers = ["s1r1", "s1r2", "s1r3"];
    own_lists(&cluster, &servers, &servers, &["s1r1", "s1r2", "s1r3", "k1"]).await;

    let refused = remove(&cluster, "k1", RemovalPolicy::default()).await;
    let text = refused.as_ref().unwrap_err().to_string();
    assert_eq!(rules(refused), ["keeper-list"]);
    assert!(text.contains("s1r1, s1r2, s1r3") && text.contains("are now: s1r1, s1r2, s1r3"), "{text}");
    assert_eq!(cluster.node("k1").await.state, NodeState::Running);
    own_lists(&cluster, &servers, &servers, &servers).await;
    remove(&cluster, "k1", RemovalPolicy::default()).await.unwrap();
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3]);
    is_gone(&cluster, "k1").await;

    let both = NewRoles::Both { shard: ONE_SHARD.into() };
    let refused = rules(add_with(cluster.op_cx(), &both).await);
    assert_eq!(refused, ["unmanaged-lists", "keeper-list"], "both in one go");
    let all = ["s1r1", "s1r2", "s1r3", "s1r4"];
    own_lists(&cluster, &servers, &all, &servers).await;
    assert_eq!(rules(add_with(cluster.op_cx(), &both).await), ["keeper-list"]);
    own_lists(&cluster, &servers, &all, &all).await;
    add_with(cluster.op_cx(), &both).await.unwrap();
    assert_eq!(cluster.nodes().await.iter().filter(|n| n.name == "s1r4").count(), 1);
    assert_eq!(cluster.keeper_ids().await.len(), 4);
}

/// Two of three Keeper members decide only together, and either of them can stand still on a crowded Docker
/// host.
async fn remove_patiently(cluster: &Docker, node: &str, policy: RemovalPolicy) -> Result<()> {
    for _ in 0..5 {
        match remove(cluster, node, policy).await {
            Err(error) if is_passing(&error) => eprintln!("---- {error} ----"),
            ended => return ended,
        }
        sleep(Duration::from_secs(5)).await;
    }
    remove(cluster, node, policy).await
}

/// The machine is off and still there. It runs Keeper too.
async fn a_dead_node_goes_with_the_operators_word(version: &str) {
    let cluster = Docker::start("gone", version, 2, 2).await;
    with_tables(&cluster, 2).await;
    cluster.kill("s2r1").await;
    cluster.eventually("s2r2", "SELECT max(active_replicas) FROM system.replicas", "1").await;
    // It may hold what nobody else has.
    let refused = rules(remove(&cluster, "s2r1", RemovalPolicy::default()).await);
    assert!(refused.contains(&"unknown-parts".to_owned()), "{refused:?}");
    assert_eq!(cluster.node("s2r1").await.operation, None);

    let policy =
        RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() };
    // Killed in the middle, with the lock in its hands.
    let killed = async {
        while cluster.nodes().await.iter().all(|n| n.operation.is_none()) {
            sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::select! {
        () = killed => {}
        ended = remove_patiently(&cluster, "s2r1", policy) => panic!("it was too fast to be killed: {ended:?}"),
    }
    remove_patiently(&cluster, "s2r1", policy).await.unwrap();
    for server in ["s1r1", "s1r2", "s2r2"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r1 s1r2 s2r2", "{server}");
    }
    assert_eq!(cluster.keeper_ids().await, [1, 2]);
    let known = "SELECT count() FROM system.replicas WHERE mapContains(replica_is_active, 's2r1')";
    assert_eq!(cluster.sql("s2r2", known).await, "0");
    cluster.sql("s2r2", "INSERT INTO app.events VALUES (500, 'after')").await;
    assert_eq!(cluster.sql("s2r2", "SELECT count() FROM app.events").await, "31");
}

/// Both of them are members of Keeper. One is still listed by the provider, the other one is not.
async fn destroyed_nodes_can_be_removed(version: &str) {
    let cluster = Docker::start("dead", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    first_keeper_node(&cluster).await;
    let agreed =
        RemovalPolicy { accept_unknown_parts: true, accept_unreplicated_loss: true, ..RemovalPolicy::default() };

    cluster.lose("s1r3").await;
    cluster.eventually("s1r1", "SELECT max(active_replicas) FROM system.replicas", "2").await;
    remove_patiently(&cluster, "s1r3", agreed).await.unwrap();
    is_gone(&cluster, "s1r3").await;
    assert_eq!(cluster.keeper_ids().await, [1, 2, 4]);
    assert_eq!(cluster.sql("s1r1", HOSTS).await, "s1r1 s1r2");

    let both = NewRoles::Both { shard: ONE_SHARD.into() };
    add_with(cluster.op_cx(), &both).await.unwrap();
    for (node, members) in [("s1r4", vec![1, 2, 4]), ("k1", vec![1, 2])] {
        cluster.lose(node).await;
        cluster.forget().await;
        cluster.eventually("s1r1", "SELECT max(active_replicas) FROM system.replicas", "2").await;
        remove_patiently(&cluster, node, agreed).await.unwrap();
        is_gone(&cluster, node).await;
        assert_eq!(cluster.keeper_ids().await, members, "{node}");
    }
    let Err(Error::NotFound(_)) = remove(&cluster, "s1r4", agreed).await else { panic!("nothing of it is left") };
}

/// Killed when the others know the new replica, and then its machine is destroyed.
async fn half_added(cluster: &Docker, roles: &NewRoles) {
    let is_known = async {
        loop {
            let asked = cluster.node("s1r1").await;
            let replicas = cluster.try_sql(&asked, "SELECT max(total_replicas) FROM system.replicas").await;
            if replicas.as_deref() == Ok("4") {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::select! {
        () = is_known => {}
        ended = add_with(cluster.op_cx(), roles) => panic!("it was too fast to be killed: {ended:?}"),
    }
}

async fn a_machine_that_died_while_it_was_added_does_not_stop_the_next(version: &str) {
    let cluster = Docker::start("half", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let both = NewRoles::Both { shard: ONE_SHARD.into() };
    half_added(&cluster, &both).await;
    let first = cluster.node("s1r4").await.keeper_id.unwrap();
    cluster.lose("s1r4").await;
    add_with(cluster.op_cx(), &both).await.unwrap();
    let second = cluster.node("s1r5").await;
    assert_eq!((second.phase, second.replica.as_deref()), (keephouse_core::Phase::Active, Some("s1r5")));
    let second = second.keeper_id.unwrap();
    assert_ne!(first, second);
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3, second]);
    is_gone(&cluster, "s1r4").await;
    for server in ["s1r1", "s1r2", "s1r3", "s1r5"] {
        assert_eq!(cluster.sql(server, HOSTS).await, "s1r1 s1r2 s1r3 s1r5", "{server}");
    }
    cluster.eventually("s1r5", "SELECT count() FROM app.events", "30").await;
}

async fn an_addition_can_be_given_up(version: &str) {
    let cluster = Docker::start("up", version, 1, 3).await;
    with_tables(&cluster, 1).await;
    let both = NewRoles::Both { shard: ONE_SHARD.into() };
    half_added(&cluster, &both).await;
    remove(&cluster, "s1r4", RemovalPolicy::default()).await.unwrap();
    is_gone(&cluster, "s1r4").await;
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3]);

    // Its machine is there, and ClickHouse never came to it.
    let op_cx = at_step(&cluster, "wait-boot:s1r4", std::future::pending());
    let launched = async {
        while !cluster.nodes().await.iter().any(|n| n.name.ends_with("r5") && n.state == NodeState::Running) {
            sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::select! {
        () = launched => {}
        ended = add_with(op_cx, &both) => panic!("it was too fast to be killed: {ended:?}"),
    }
    cluster.shell("s1r5", "systemctl mask --now clickhouse-server clickhouse-keeper").await;
    remove(&cluster, "s1r5", RemovalPolicy::default()).await.unwrap();
    is_gone(&cluster, "s1r5").await;
    assert_eq!(cluster.keeper_ids().await, [1, 2, 3]);
    assert_eq!(cluster.sql("s1r1", HOSTS).await, "s1r1 s1r2 s1r3");
}

/// Starts ClickHouse on s1r4 when the step is over that has stopped it, and writes a row there that nobody else has.
struct StartsAgain(NodeId);

impl EventSink for StartsAgain {
    fn emit(&self, event: Event) {
        eprintln!("{event:?}");
        if !matches!(&event, Event::StepFinished { step, .. } if step == "stop-clickhouse-server:s1r4") {
            return;
        }
        // The command waits for the end of this, so the row is there before it looks again.
        let script = "systemctl start clickhouse-server
            ask() { curl -sS --fail-with-body http://127.0.0.1:8124/ --data-binary \"$1\"; }
            until ask 'SYSTEM STOP REPLICATED SENDS app.events' && ask \"INSERT INTO app.events VALUES (100, 'late')\"
            do sleep 0.3; done; echo written";
        let done = Command::new("docker").args(in_node(self.0.as_str(), &["bash", "-c", script])).output().unwrap();
        assert_eq!(String::from_utf8_lossy(&done.stdout).lines().last(), Some("written"), "{done:?}");
    }
}

/// A package, an operator or a reboot can start it, and clients that know its address write to it.
async fn a_server_that_somebody_starts_again_is_not_destroyed(version: &str) {
    let cluster = Docker::start("again", version, 1, 4).await;
    with_tables(&cluster, 1).await;
    let events = Arc::new(StartsAgain(cluster.node("s1r4").await.id));
    let refused = remove_with(OpCx { events, ..cluster.op_cx() }, "s1r4", RemovalPolicy::default()).await;
    assert!(matches!(&refused, Err(Error::Halted { next, .. }) if next == "terminate:s1r4"), "{refused:?}");
    eprintln!("{}", refused.as_ref().unwrap_err());
    assert_eq!(rules(refused)[0], "runs-again");
    let rows = "SELECT count() FROM app.events WHERE id = 100";
    assert_eq!(cluster.sql("s1r4", rows).await, "1");
    assert_eq!(cluster.sql("s1r1", rows).await, "0", "then nothing would be lost");

    cluster.sql("s1r4", "SYSTEM START REPLICATED SENDS app.events").await;
    remove(&cluster, "s1r4", RemovalPolicy::default()).await.unwrap();
    is_gone(&cluster, "s1r4").await;
    assert_eq!(cluster.sql("s1r1", rows).await, "1");
}
