//! Whether real replicas are complete, and what would be lost without one.
#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::slice::from_ref;
use std::time::{Duration, Instant};

use common::{As, Cluster};
use keephouse_core::guard::{MAX_LOG_BEHIND, RemovalObservation, RemovalPolicy, permit_data_loss_of};
use keephouse_core::sql::{Query, Sql as _};
use keephouse_core::{ClusterName, Node};
use keephouse_schema::{
    Completeness, Inventory, LostParts, Proof, Removal, Secrets, TableProof, lost_parts, observe_removal,
    prove_complete,
};

const CREATE: &str = "CREATE DATABASE db ON CLUSTER main;
    CREATE TABLE db.t ON CLUSTER main (p UInt8, id UInt64) ENGINE = ReplicatedMergeTree PARTITION BY p ORDER BY id;
    CREATE TABLE db.quiet ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
    INSERT INTO db.quiet VALUES (1);";

/// The rules that forbid removing `node`.
fn refusals(node: &Node, seen: Removal) -> Vec<String> {
    refusals_under(&RemovalPolicy::default(), node, seen)
}

fn refusals_under(policy: &RemovalPolicy, node: &Node, seen: Removal) -> Vec<String> {
    let seen = RemovalObservation {
        cluster: ClusterName::new("test"),
        node: node.id.clone(),
        node_cluster_tag: Some("test".into()),
        is_server: true,
        peers: seen.peers,
        shard_replicated_tables: seen.shard_replicated_tables,
        sees_every_table: seen.sees_every_table,
        unreplicated_tables: seen.unreplicated_tables,
        rows_waiting: seen.rows_waiting,
        parts_only_here: seen.parts_only_here,
        parts_peers_still_need: seen.parts_peers_still_need,
        keeper_member: false,
        observed_at: seen.observed_at,
    };
    let refused = permit_data_loss_of(&seen, policy).err().unwrap_or_default();
    refused.into_iter().map(|refusal| refusal.rule).collect()
}

/// Such as by a TTL, or by an operator who drops a partition.
async fn a_part_that_is_dropped_is_not_waited_for(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&first, CREATE).await;
    cluster.until(&second, "SELECT count() FROM db.quiet", "1").await;
    let patience = Duration::from_secs(60);
    let none = LostParts::new();
    let proven = prove_complete(&cluster, &second, from_ref(&first), &none, patience);

    cluster.run(&second, "SYSTEM STOP FETCHES db.t").await;
    cluster.run(&first, "INSERT INTO db.t VALUES (1, 1), (2, 1)").await;
    let changes = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        cluster.run(&first, "ALTER TABLE db.t DROP PARTITION 1").await;
        // The rows of the other one get a new part. That one still has to come.
        cluster.run(&first, "ALTER TABLE db.t DETACH PARTITION 2").await;
        cluster.run(&first, "ALTER TABLE db.t ATTACH PARTITION 2").await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        cluster.run(&second, "SYSTEM START FETCHES db.t").await;
        Instant::now()
    };
    let (proof, allowed) = tokio::join!(async { (proven.await, Instant::now()) }, changes);
    assert!(proof.0.is_complete(), "{proof:?}");
    assert!(proof.1 > allowed, "the row that was attached again had not come yet");
    assert_eq!(cluster.value(&second, "SELECT count() FROM db.t").await, "1");
}

async fn missing_data_is_found(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&first, CREATE).await;
    let none = LostParts::new();
    let prove = async |patience| prove_complete(&cluster, &second, from_ref(&first), &none, patience).await;
    let removal = async || observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();

    // Both have everything, also when one replica is ahead with a merge and a mutation.
    cluster.run(&second, "SYSTEM STOP MERGES db.t").await;
    for id in 1..4 {
        cluster.run(&first, &format!("INSERT INTO db.t VALUES (1, {id}), (2, {id})")).await;
    }
    cluster.until(&second, "SELECT count() FROM db.t", "6").await;
    cluster.run(&first, "ALTER TABLE db.t DELETE WHERE id = 1 SETTINGS mutations_sync = 1").await;
    cluster.run(&first, "OPTIMIZE TABLE db.t PARTITION 1 FINAL SETTINGS alter_sync = 1").await;
    cluster
        .until(&first, "SELECT count() FROM system.parts WHERE active AND database = 'db' AND table = 't'", "4")
        .await;
    cluster.until(&second, "SELECT max(length(parts_to_merge)) FROM system.replication_queue", "3").await;
    let proof = prove(Duration::ZERO).await;
    assert!(proof.is_complete() && proof.tables.len() == 2, "{proof:?}");
    let seen = removal().await;
    assert_eq!((seen.parts_only_here, &seen.unreplicated_tables), (Some(0), &vec![]), "{seen:?}");
    assert_eq!(refusals(&first, seen), [""; 0]);

    // A part the second does not have. ClickHouse shows it as healthy: writable, and with no delay
    // for the first seconds.
    cluster.run(&second, "SYSTEM STOP FETCHES db.t").await;
    cluster.run(&first, "INSERT INTO db.t VALUES (3, 1)").await;
    let proof = prove(Duration::ZERO).await;
    let incomplete: Vec<&str> = proof
        .tables
        .iter()
        .filter(
            |table| matches!(&table.state, Completeness::Incomplete { reasons } if reasons[0].starts_with("1 parts")),
        )
        .map(|table| table.table.as_str())
        .collect();
    assert_eq!(incomplete, ["db.t"], "{proof:?}");
    let seen = removal().await;
    assert_eq!(seen.parts_only_here, Some(1));
    assert!(refusals(&first, seen).contains(&"parts-only-here".to_owned()));

    // It arrives while the proof waits. More inserts do not make the wait longer.
    cluster.run(&second, "SYSTEM START MERGES db.t").await;
    let arrive = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        cluster.run(&second, "SYSTEM START FETCHES db.t").await;
    };
    let (proof, ()) = tokio::join!(prove(Duration::from_secs(60)), arrive);
    assert!(proof.is_complete(), "{proof:?}");

    // A mutation the second has not heard of. It has the same blocks, with the old rows in them.
    cluster.run(&second, "SYSTEM STOP PULLING REPLICATION LOG db.t").await;
    cluster.run(&first, "ALTER TABLE db.t DELETE WHERE id = 2 SETTINGS mutations_sync = 1").await;
    let proof = prove(Duration::ZERO).await;
    assert!(!proof.is_complete(), "{proof:?}");
    assert!(removal().await.parts_only_here > Some(0));
    cluster.run(&second, "SYSTEM START PULLING REPLICATION LOG db.t").await;
    let proof = prove(Duration::from_secs(60)).await;
    assert!(proof.is_complete(), "{proof:?}");

    // Rows that are nowhere else, in every place they can hide. Each replica detaches the parts that it has at
    // that moment, so both must have done their merges.
    let settle = "OPTIMIZE TABLE db.t FINAL SETTINGS alter_sync = 2, optimize_skip_merged_partitions = 1";
    cluster.run(&first, settle).await;
    cluster
        .script(
            &first,
            "ALTER TABLE db.t DETACH PARTITION 1 SETTINGS alter_sync = 2;
        ALTER TABLE db.t DETACH PARTITION 2 SETTINGS alter_sync = 2;
        CREATE TABLE db.local (id UInt64) ENGINE = MergeTree ORDER BY id;
        INSERT INTO db.local VALUES (1);
        CREATE TABLE db.gone (id UInt64) ENGINE = MergeTree ORDER BY id;
        DETACH TABLE db.gone PERMANENTLY;
        CREATE DATABASE elsewhere ENGINE = PostgreSQL('nohost:5432', 'db', 'u', 'p');
        CREATE TABLE db.d AS db.t ENGINE = Distributed(main, db, t);
        SYSTEM STOP DISTRIBUTED SENDS db.d;
        INSERT INTO db.d SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0 VALUES (4, 1);
        CREATE TABLE db.rocks (id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY id SETTINGS optimize_for_bulk_insert = 0;
        INSERT INTO db.rocks VALUES (1);
        CREATE TABLE db.no_rocks (id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY id SETTINGS optimize_for_bulk_insert = 0;
        CREATE MATERIALIZED VIEW db.view TO db.t AS SELECT id FROM db.local;
        CREATE TABLE db.`_tmp_replace_6f7a_1` (id UInt64) ENGINE = MergeTree ORDER BY id;
        INSERT INTO db.`_tmp_replace_6f7a_1` VALUES (1);
        CREATE TABLE db.buffer AS db.t ENGINE = Buffer(db, t, 1, 1000, 1000, 1000, 1000, 1000000, 1000000);
        INSERT INTO db.buffer VALUES (4, 2);
        CREATE TABLE db.no_buffer AS db.t ENGINE = Buffer(db, t, 1, 1000, 1000, 1000, 1000, 1000000, 1000000);
        CREATE TABLE db.damaged AS db.t ENGINE = Distributed(main, db, t);
        SYSTEM STOP DISTRIBUTED SENDS db.damaged;
        INSERT INTO db.damaged SELECT 1, number + 100 FROM numbers(1000)
            SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0",
        )
        .await;
    // The rows in a damaged file are in no table, and it is not sent again.
    let folder = "SELECT data_path FROM system.distribution_queue WHERE table = 'damaged'";
    let folder = cluster.value(&first, folder).await;
    cluster.shell(&first, &format!("dd if=/dev/zero of=$(ls {folder}*.bin) bs=1 seek=200 count=40 conv=notrunc")).await;
    cluster.run(&first, "SYSTEM START DISTRIBUTED SENDS db.damaged").await;
    // This fails when it is the first to notice, and succeeds afterwards.
    let _ = cluster.execute(&first, &Query::new("SYSTEM FLUSH DISTRIBUTED db.damaged")).await;
    let noticed = "SELECT sum(broken_data_files) FROM system.distribution_queue WHERE table = 'damaged'";
    cluster.until(&first, noticed, "1").await;
    let damaged = removal().await.unreplicated_tables;
    assert!(damaged.contains(&"db.damaged (1 damaged files that were never sent)".to_owned()), "{damaged:?}");
    // 26.3 forgets how many there are when the table is loaded again.
    cluster.script(&first, "DETACH TABLE db.damaged SYNC; ATTACH TABLE db.damaged").await;
    // Both replicas keep what is detached, until somebody cleans up one of them.
    let detached = "SELECT count() FROM system.detached_parts WHERE table = 't' AND partition_id = '1'";
    cluster.until(&second, detached, "1").await;
    cluster.run(&second, "ALTER TABLE db.t DROP DETACHED PARTITION 1 SETTINGS allow_drop_detached = 1").await;
    let seen = removal().await;
    let mut found = seen.unreplicated_tables.clone();
    let part = found.iter().position(|table| table.starts_with("db.t 1_") && table.ends_with(" (detached part)"));
    found.remove(part.unwrap_or_else(|| panic!("{found:?}")));
    let damaged = found
        .iter()
        .position(|table| table.starts_with("db.damaged (") && table.ends_with("damaged files that were never sent)"));
    found.remove(damaged.unwrap_or_else(|| panic!("{found:?}")));
    assert_eq!(found, ["db.gone (detached table)", "db.local", "db.rocks"]);
    assert_eq!(seen.parts_only_here, Some(0));

    // Rows that a flush still moves are told apart, because there the advice is another one.
    for id in 3..5 {
        let later = Query::new(format!("INSERT INTO db.t VALUES (4, {id})"))
            .setting("async_insert", 1)
            .setting("wait_for_async_insert", 0)
            .setting("async_insert_use_adaptive_busy_timeout", 0)
            .setting("async_insert_busy_timeout_max_ms", 600_000)
            .setting("async_insert_busy_timeout_ms", 600_000);
        cluster.execute(&first, &later).await.unwrap();
    }
    let seen = removal().await;
    assert_eq!(seen.rows_waiting, ["db.buffer (buffer)", "db.d (1 files)", "db.t (2 asynchronous inserts)"]);
    assert!(refusals(&first, seen).contains(&"rows-waiting".to_owned()));
    // Without this right ClickHouse shows only the inserts of the user who asks.
    let few = "CREATE USER few IDENTIFIED WITH plaintext_password BY 'pw'; GRANT ALL ON *.* TO few;
        REVOKE SHOW USERS ON *.* FROM few";
    cluster.script(&first, few).await;
    cluster.script(&second, few).await;
    let seen = observe_removal(&As(&cluster, "few", "pw"), &first, from_ref(&second)).await.unwrap();
    assert_eq!(seen.rows_waiting, ["2 asynchronous inserts in all", "db.buffer (buffer)", "db.d (1 files)"]);
    cluster
        .script(
            &first,
            "SYSTEM START DISTRIBUTED SENDS db.d; SYSTEM FLUSH DISTRIBUTED db.d; OPTIMIZE TABLE db.buffer;
        SYSTEM FLUSH ASYNC INSERT QUEUE",
        )
        .await;
    cluster.until(&second, "SELECT count() FROM db.t WHERE p = 4", "4").await;
    let seen = removal().await;
    assert_eq!(seen.rows_waiting, [""; 0]);
    assert_eq!(seen.unreplicated_tables.len(), 5, "{seen:?}");

    // A replica that lost its table is not caught up, however short its queue is.
    cluster.run(&second, "DROP TABLE db.quiet SYNC").await;
    let seen = removal().await;
    assert_eq!((seen.shard_replicated_tables, seen.peers[0].replicated_tables), (2, 1));
    let rules = refusals(&first, seen);
    assert!(rules.contains(&"last-healthy-replica".to_owned()), "{rules:?}");
    let proof = prove(Duration::ZERO).await;
    assert_eq!(proof.tables[0].state, Completeness::Incomplete { reasons: vec!["s01r2 does not have it".into()] });

    // Without Keeper nobody can say anything, and that is not good news.
    cluster.stop("keeper").await;
    let unknown = |table: &TableProof| matches!(table.state, Completeness::Unknown { .. });
    let stopped = std::time::Instant::now();
    loop {
        let proof = prove(Duration::ZERO).await;
        assert!(!proof.is_complete(), "{proof:?}");
        if !proof.tables.is_empty() && proof.tables.iter().any(unknown) {
            break;
        }
        assert!(stopped.elapsed() < Duration::from_secs(90), "{proof:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let seen = observe_removal(&cluster, &first, from_ref(&second)).await;
    assert!(seen.is_err(), "{seen:?}");
}

async fn what_only_a_dead_replica_has_is_found(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2"), ("01", "r3")]).await;
    let [dead, second, third]: [Node; 3] = cluster.nodes.clone().try_into().unwrap();
    let peers = [second.clone(), third.clone()];
    cluster.script(&dead, CREATE).await;
    cluster.run(&dead, "INSERT INTO db.t VALUES (1, 1)").await;
    // A part the dead one attached, and the others have to copy from it.
    cluster
        .run(&dead, "CREATE TABLE db.attached ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id")
        .await;
    cluster.run(&dead, "INSERT INTO db.attached VALUES (1)").await;
    for peer in &peers {
        cluster.until(peer, "SELECT count() FROM db.attached", "1").await;
    }
    cluster.run(&dead, "ALTER TABLE db.attached DETACH PARTITION ALL SETTINGS alter_sync = 2").await;
    for peer in &peers {
        cluster.run(peer, "ALTER TABLE db.attached DROP DETACHED PARTITION ALL SETTINGS allow_drop_detached = 1").await;
        cluster.run(peer, "SYSTEM STOP FETCHES db.attached").await;
    }
    cluster.run(&dead, "ALTER TABLE db.attached ATTACH PARTITION ALL").await;
    for peer in &peers {
        let waits = "SELECT any(type) FROM system.replication_queue WHERE table = 'attached'";
        cluster.until(peer, waits, "ATTACH_PART").await;
    }
    // A table that does not replicate. The dead one most likely had rows in it too.
    cluster
        .script(
            &second,
            "CREATE TABLE db.local (id UInt64) ENGINE = MergeTree ORDER BY id; INSERT INTO db.local VALUES (1)",
        )
        .await;
    for peer in &peers {
        cluster.until(peer, "SELECT count() FROM db.t", "1").await;
        cluster.run(peer, "SYSTEM STOP FETCHES db.t").await;
    }
    cluster.run(&dead, "INSERT INTO db.t VALUES (2, 1)").await;
    cluster.run(&dead, "INSERT INTO db.t VALUES (2, 2)").await;
    // The others know that they have to fetch these two, and nothing about the next one.
    for peer in &peers {
        cluster.until(peer, "SELECT queue_size FROM system.replicas WHERE table = 't'", "2").await;
        cluster.run(peer, "SYSTEM STOP PULLING REPLICATION LOG db.t").await;
    }
    cluster.run(&dead, "INSERT INTO db.t VALUES (2, 3)").await;
    cluster.stop(&dead.name).await;

    // Three parts are gone with it. ClickHouse shows no error before a fetch is tried.
    let seen = observe_removal(&cluster, &dead, &peers).await.unwrap();
    let need = |part: &str| seen.parts_peers_still_need.iter().any(|needed| needed == part);
    assert!(["db.t 2_0_0_0", "db.t 2_1_1_0", "db.t 2_2_2_0"].iter().all(|part| need(part)), "{seen:?}");
    assert_eq!(seen.parts_peers_still_need.len(), 4, "{seen:?}");
    assert!(seen.parts_peers_still_need.iter().any(|part| part.starts_with("db.attached all_")), "{seen:?}");
    assert_eq!(seen.unreplicated_tables, ["db.local (seen on s01r2, because s01r1 cannot be asked)"]);
    assert_eq!(seen.parts_only_here, None);
    assert!(seen.peers.iter().all(|peer| peer.reachable && peer.replicated_tables == 3), "{seen:?}");
    let rules = refusals(&dead, seen);
    assert!(rules.iter().any(|rule| rule == "parts-peers-need"), "{rules:?}");

    // The dead one is only a peer here: what the others have still counts, and it is unreachable.
    let seen = observe_removal(&cluster, &second, &[dead.clone(), third.clone()]).await.unwrap();
    assert_eq!((seen.peers[0].reachable, seen.peers[1].reachable), (false, true));
    assert_eq!((seen.parts_only_here, seen.parts_peers_still_need.len()), (Some(0), 4));

    let lost_before = lost_parts(&cluster, &second).await.unwrap();
    // Both replicas try to put an empty part in the place of a lost one. The one that comes second
    // tries again after 30 seconds, and until then it does lack a part.
    let prove = async |peers: &[Node], before: &LostParts| {
        prove_complete(&cluster, &third, peers, before, Duration::from_secs(180)).await
    };
    // A peer that cannot be asked leaves the answer open.
    let proof = prove(&[second.clone(), dead.clone()], &lost_before).await;
    assert!(!proof.is_complete() && proof.unknown.len() == 1, "{proof:?}");

    // Once Keeper forgets the replica, its parts are lost, and the others look healthy again. It refuses to as
    // long as the session of the dead one lives.
    let active = "SELECT max(toUInt64(active_replicas)) FROM system.replicas WHERE database = 'db'";
    cluster.until(&second, active, "2").await;
    cluster.run(&second, "SYSTEM DROP REPLICA 'r1' FROM DATABASE db").await;
    let seen = observe_removal(&cluster, &second, from_ref(&third)).await.unwrap();
    // Nobody but the queue of the others knows of these now. One is there because it was attached.
    assert_eq!(seen.parts_peers_still_need.len(), 3, "{seen:?}");
    assert!(seen.parts_peers_still_need[0].starts_with("db.attached all_"), "{seen:?}");
    assert_eq!(seen.parts_peers_still_need[1..], ["db.t 2_0_0_0", "db.t 2_1_1_0"]);
    for peer in &peers {
        cluster.run(peer, "SYSTEM START PULLING REPLICATION LOG db.t").await;
        cluster.run(peer, "SYSTEM START FETCHES db.t").await;
        cluster.run(peer, "SYSTEM START FETCHES db.attached").await;
    }
    for peer in &peers {
        cluster.until(peer, "SELECT queue_size FROM system.replicas WHERE table = 'attached'", "0").await;
        let lost = "SELECT lost_part_count FROM system.replicas WHERE table = 't'";
        cluster.until(peer, lost, "3").await;
        cluster.until(peer, "SELECT queue_size FROM system.replicas WHERE table = 't'", "0").await;
    }
    let proof = prove(from_ref(&second), &lost_before).await;
    let lost = Completeness::Incomplete { reasons: vec!["3 of its parts are lost for good".into()] };
    assert!(proof.tables.iter().any(|table| table.table == "db.t" && table.state == lost), "{proof:?}");
    let lost_now = lost_parts(&cluster, &second).await.unwrap();
    let proof = prove(from_ref(&second), &lost_now).await;
    assert!(proof.is_complete(), "{proof:?}");
}

/// The delay of a replica that waits for a part nobody has any more grows for ever.
async fn a_delay_because_of_lost_parts_is_told_apart(images: [&'static str; 2]) {
    const WRITE: &str = "<allow_zookeeper_write>1</allow_zookeeper_write>";
    let nodes = [("01", "r1"), ("01", "r2")];
    let mut cluster = Cluster::with_config(images, &nodes, [("s01r2", WRITE)].into()).await;
    let [dead, peer]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&dead, CREATE).await;
    cluster.until(&peer, "SELECT count() FROM db.quiet", "1").await;
    cluster.run(&peer, "SYSTEM STOP FETCHES db.t").await;
    cluster.run(&dead, "INSERT INTO db.t VALUES (1, 1)").await;
    cluster.until(&peer, "SELECT queue_size FROM system.replicas WHERE table = 't'", "1").await;
    cluster.stop(&dead.name).await;
    let look = async |cluster: &Cluster| observe_removal(cluster, &dead, from_ref(&peer)).await.unwrap();

    // As if the part had been made a year ago. The server reads its queue again only for a new replica.
    let queue = "SELECT concat(path, '/queue') FROM system.zookeeper
        WHERE path = (SELECT replica_path FROM system.replicas WHERE table = 't') AND name = 'queue'";
    let queue = cluster.value(&peer, queue).await;
    let old = format!(
        "INSERT INTO system.zookeeper (path, name, value)
        SELECT path, name, replaceRegexpOne(value, 'create_time: [^\n]+', 'create_time: 2026-01-01 00:00:00')
        FROM system.zookeeper WHERE path = '{queue}'"
    );
    cluster.run(&peer, &old).await;
    cluster.run(&peer, "SYSTEM RESTART REPLICA db.t").await;
    cluster.until(&peer, "SELECT absolute_delay > 86400 FROM system.replicas WHERE table = 't'", "1").await;

    let seen = look(&cluster).await;
    assert_eq!(seen.parts_peers_still_need, ["db.t 1_0_0_0"]);
    assert!(seen.peers[0].waits_only_for_lost_parts && seen.peers[0].max_delay_secs > Some(86400), "{seen:?}");
    let rules = refusals(&dead, seen.clone());
    assert!(rules.contains(&"last-healthy-replica".to_owned()), "{rules:?}");
    // The operator gives up that part, and says that nothing is known about the dead node.
    let policy = RemovalPolicy { accept_lost_parts: 1, accept_unknown_parts: true, ..RemovalPolicy::default() };
    assert_eq!(refusals_under(&policy, &dead, seen), [""; 0]);

    // While clients insert, there is always something in the shared log that the peer has not read yet. It is no
    // reason to wait as long as it is new.
    cluster.run(&peer, "SYSTEM STOP PULLING REPLICATION LOG db.t").await;
    cluster.run(&peer, "INSERT INTO db.t VALUES (2, 2)").await;
    let seen = look(&cluster).await;
    assert_eq!(seen.peers[0].max_log_entries_behind, Some(1), "{seen:?}");
    assert!(seen.peers[0].waits_only_for_lost_parts, "{seen:?}");
    assert_eq!(refusals_under(&policy, &dead, seen), [""; 0]);
    // What has stood there for longer may be about parts that nobody has compared, also when more follows.
    tokio::time::sleep(Duration::from_secs(policy.max_peer_delay_secs + 2)).await;
    cluster.run(&peer, "INSERT INTO db.t VALUES (2, 3)").await;
    let seen = look(&cluster).await;
    assert_eq!(seen.peers[0].max_log_entries_behind, Some(2), "{seen:?}");
    assert!(!seen.peers[0].waits_only_for_lost_parts, "{seen:?}");
    cluster.run(&peer, "SYSTEM START PULLING REPLICATION LOG db.t").await;
    cluster.until(&peer, "SELECT log_max_index + 1 - log_pointer FROM system.replicas WHERE table = 't'", "0").await;
    assert!(look(&cluster).await.peers[0].waits_only_for_lost_parts);

    // The node is back, and with it the part.
    cluster.run(&peer, "SYSTEM STOP FETCHES db.t").await;
    cluster.restart(&dead.name).await;
    let seen = look(&cluster).await;
    assert_eq!((seen.parts_peers_still_need.len(), seen.parts_only_here), (0, Some(1)), "{seen:?}");
    assert!(!seen.peers[0].waits_only_for_lost_parts, "{seen:?}");
    let rules = refusals_under(&policy, &dead, seen);
    assert!(rules.contains(&"last-healthy-replica".to_owned()), "{rules:?}");
}

/// A node that has just started answers queries before it has loaded its tables.
async fn a_node_that_is_starting_is_not_judged(images: [&'static str; 2]) {
    let mut cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&first, CREATE).await;
    cluster.until(&second, "SELECT count() FROM db.quiet", "1").await;
    cluster.stop(&second.name).await;
    let ask = async |cluster: &Cluster| {
        prove_complete(cluster, &second, from_ref(&first), &LostParts::new(), Duration::ZERO).await
    };
    let proof = ask(&cluster).await;
    assert!(!proof.is_complete() && !proof.unknown.is_empty() && proof.tables.is_empty(), "{proof:?}");
    cluster.restart(&second.name).await;
    cluster.execute(&second, &Query::new("SYSTEM SYNC REPLICA db.quiet")).await.unwrap();
    let proof = ask(&cluster).await;
    assert!(proof.is_complete(), "{proof:?}");
}

/// More tables than one query asks about, and more parts than one request can name.
async fn many_tables_and_many_parts_are_all_compared(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    const TABLES: usize = 60;
    let mut script = "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.parts ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id PARTITION BY id;"
        .to_owned();
    for n in 0..TABLES {
        script.push_str(&format!(
            "CREATE TABLE db.t{n:02} ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;"
        ));
    }
    cluster.script(&first, &script).await;
    cluster.run(&second, "SYSTEM STOP FETCHES").await;
    let mut script = "INSERT INTO db.parts SELECT number FROM numbers(70);".to_owned();
    for n in 0..TABLES {
        script.push_str(&format!("INSERT INTO db.t{n:02} VALUES (1);"));
    }
    cluster.script(&first, &script).await;

    let prove = async |patience| prove_complete(&cluster, &second, from_ref(&first), &LostParts::new(), patience).await;
    let proof = prove(Duration::ZERO).await;
    let incomplete = |table: &TableProof| matches!(table.state, Completeness::Incomplete { .. });
    assert_eq!(proof.tables.iter().filter(|table| incomplete(table)).count(), TABLES + 1, "{proof:?}");
    let lacks_parts = |proof: &Proof| {
        let state = proof.tables.iter().find(|table| table.table == "db.parts").map(|table| &table.state);
        matches!(state, Some(Completeness::Incomplete { reasons }) if reasons[0].starts_with("70 parts that its peers"))
    };
    assert!(lacks_parts(&proof), "{proof:?}");
    let removal = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    assert_eq!(removal.parts_only_here, Some(TABLES as u64 + 70));
    // While one table misses more parts than are listed by name, none of them is forgotten.
    let proof = prove(Duration::from_secs(3)).await;
    assert!(lacks_parts(&proof), "{proof:?}");
    let arrive = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        cluster.run(&second, "SYSTEM START FETCHES").await;
    };
    let (proof, ()) = tokio::join!(prove(Duration::from_secs(60)), arrive);
    assert!(proof.is_complete() && proof.tables.len() == TABLES + 1, "{proof:?}");

    // The names of these take 300 KB. The server accepts 128 KiB in one value.
    let folder = "SELECT data_paths[1] FROM system.tables WHERE database = 'db' AND name = 't00'";
    let folder = cluster.value(&first, folder).await;
    let make = format!("cd {folder}detached && for i in $(seq 1000 5999); do mkdir all_${{i}}_${{i}}_0; done");
    cluster.shell(&first, &make).await;
    let removal = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    assert_eq!(removal.unreplicated_tables.len(), 5000);
    assert_eq!(removal.parts_only_here, Some(0));
}

/// A table that gets many small inserts has thousands of parts in one partition. To compare each part
/// with each takes more than this user may have: 0.2 GB for 2000 parts, and 1.6 GB for 5000.
async fn thousands_of_parts_take_little_memory(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    const PARTS: u64 = 2000;
    let mut script = "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.t ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id
            SETTINGS parts_to_delay_insert = 1000000, parts_to_throw_insert = 1000000;
        SYSTEM STOP MERGES ON CLUSTER main db.t;
        SYSTEM STOP FETCHES ON CLUSTER main db.t;"
        .to_owned();
    for start in (0..PARTS).step_by(250) {
        script.push_str(&format!(
            "INSERT INTO db.t SELECT number FROM numbers({start}, 250)
                SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_threads = 1;"
        ));
    }
    cluster.script(&first, &script).await;
    for node in [&first, &second] {
        let user =
            "CREATE USER frugal IDENTIFIED WITH plaintext_password BY 'pw' SETTINGS max_memory_usage = 100000000;
            GRANT CURRENT GRANTS ON *.* TO frugal";
        cluster.script(node, user).await;
    }
    let frugal = As(&cluster, "frugal", "pw");
    // The second one has all of them in its queue, next to merges that nobody runs.
    let queue = "SELECT count() FROM system.replication_queue WHERE table = 't' AND type = 'GET_PART'";
    cluster.until(&second, queue, &PARTS.to_string()).await;
    let removal = async || observe_removal(&frugal, &first, from_ref(&second)).await.unwrap();
    assert_eq!(removal().await.parts_only_here, Some(PARTS));
    cluster.run(&second, "SYSTEM START FETCHES db.t").await;
    let patience = Duration::from_secs(180);
    let proof = prove_complete(&frugal, &second, from_ref(&first), &LostParts::new(), patience).await;
    assert!(proof.is_complete(), "{proof:?}");
    let parts = "SELECT count() FROM system.parts WHERE database = 'db' AND table = 't' AND active";
    assert_eq!(cluster.value(&second, parts).await, PARTS.to_string());
    assert_eq!(removal().await.parts_only_here, Some(0));

    // Detached on both, and then on one of them only.
    cluster.run(&first, "ALTER TABLE db.t DETACH PARTITION ALL SETTINGS alter_sync = 2").await;
    let detached = "SELECT count() FROM system.detached_parts WHERE table = 't'";
    for node in [&first, &second] {
        cluster.until(node, detached, &PARTS.to_string()).await;
    }
    assert_eq!(removal().await.unreplicated_tables, [""; 0]);
    let drop = "ALTER TABLE db.t DROP DETACHED PARTITION ALL SETTINGS allow_drop_detached = 1";
    cluster.run(&second, drop).await;
    assert_eq!(removal().await.unreplicated_tables.len(), PARTS as usize);
}

/// A table in a second Keeper, and one whose rows were changed by a patch part.
async fn other_keepers_and_patch_parts_count_too(images: [&'static str; 2]) {
    const SECOND: &str = "<auxiliary_zookeepers><second><node><host>keeper</host><port>9181</port></node>
        </second></auxiliary_zookeepers>";
    let nodes = [("01", "r1"), ("01", "r2")];
    let cluster = Cluster::with_config(images, &nodes, [("s01r1", SECOND), ("s01r2", SECOND)].into()).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &first,
            "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.far ON CLUSTER main (id UInt64)
            ENGINE = ReplicatedMergeTree('second:/far/{shard}', '{replica}') ORDER BY id;
        CREATE TABLE db.patched ON CLUSTER main (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree ORDER BY id
            SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
        INSERT INTO db.patched VALUES (1, 1), (2, 2)",
        )
        .await;
    let prove = async |patience| prove_complete(&cluster, &second, from_ref(&first), &LostParts::new(), patience).await;
    let proof = prove(Duration::from_secs(30)).await;
    assert!(proof.is_complete() && proof.tables.len() == 2, "{proof:?}");

    cluster.run(&second, "SYSTEM STOP FETCHES").await;
    cluster.run(&first, "INSERT INTO db.far VALUES (1)").await;
    let update = "UPDATE db.patched SET v = 5 WHERE id = 1 SETTINGS allow_experimental_lightweight_update = 1";
    cluster.run(&first, update).await;
    let proof = prove(Duration::ZERO).await;
    let incomplete = |table: &TableProof| matches!(table.state, Completeness::Incomplete { .. });
    assert!(proof.tables.len() == 2 && proof.tables.iter().all(incomplete), "{proof:?}");
    let removal = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    assert_eq!((removal.parts_only_here, removal.shard_replicated_tables), (Some(2), 2), "{removal:?}");

    cluster.run(&second, "SYSTEM START FETCHES").await;
    let proof = prove(Duration::from_secs(60)).await;
    assert!(proof.is_complete(), "{proof:?}");
    cluster.until(&second, "SELECT v FROM db.patched WHERE id = 1", "5").await;
}

/// Their parts have the same names too, and say nothing about each other.
async fn one_path_in_two_keepers_is_two_places(images: [&'static str; 2]) {
    const SECOND: &str = "<auxiliary_zookeepers><second><node><host>keeper</host><port>9181</port></node>
        <root>/second</root></second></auxiliary_zookeepers><allow_zookeeper_write>1</allow_zookeeper_write>";
    let nodes = [("01", "r1"), ("01", "r2")];
    let cluster = Cluster::with_config(images, &nodes, [("s01r1", SECOND), ("s01r2", SECOND)].into()).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&first, "INSERT INTO system.zookeeper (name, path, value) VALUES ('second', '/', '')").await;
    cluster
        .script(
            &first,
            "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.near ON CLUSTER main (id UInt64, v UInt64)
            ENGINE = ReplicatedMergeTree('/t/{shard}', '{replica}') ORDER BY id;
        CREATE TABLE db.far ON CLUSTER main (id UInt64, v UInt64)
            ENGINE = ReplicatedMergeTree('second:/t/{shard}', '{replica}_far') ORDER BY id;
        INSERT INTO db.far VALUES (1, 1)",
        )
        .await;
    cluster.until(&second, "SELECT count() FROM db.far", "1").await;
    cluster.run(&second, "SYSTEM STOP FETCHES db.near").await;
    cluster.run(&first, "INSERT INTO db.near VALUES (2, 2)").await;
    let incomplete = async || {
        let proof = prove_complete(&cluster, &second, from_ref(&first), &LostParts::new(), Duration::ZERO).await;
        let tables = proof.tables.into_iter().filter(|table| table.state != Completeness::Complete);
        tables.map(|table| table.table).collect::<Vec<_>>()
    };
    let queued = "SELECT queue_size FROM system.replicas WHERE table = 'near'";
    cluster.until(&second, queued, "1").await;
    assert_eq!(incomplete().await, ["db.near"]);
    cluster.run(&second, "SYSTEM START FETCHES db.near").await;
    cluster.until(&second, "SELECT count() FROM db.near", "1").await;
    assert_eq!(incomplete().await, [""; 0]);

    // The second node knows that it still has to change `far`, and does not know it of `near`.
    cluster.run(&second, "SYSTEM STOP MERGES db.far").await;
    cluster.run(&second, "SYSTEM STOP PULLING REPLICATION LOG db.near").await;
    for table in ["far", "near"] {
        let update = format!("ALTER TABLE db.{table} UPDATE v = 5 WHERE 1 SETTINGS mutations_sync = 1");
        cluster.run(&first, &update).await;
    }
    cluster.until(&second, "SELECT queue_size FROM system.replicas WHERE table = 'far'", "1").await;
    assert_eq!(incomplete().await, ["db.near"]);
}

/// ClickHouse leaves out the tables a user may not see, and says nothing about it.
async fn a_partial_view_proves_nothing(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&first, CREATE).await;
    cluster.until(&second, "SELECT count() FROM db.quiet", "1").await;
    for node in &cluster.nodes {
        let user = "CREATE USER half IDENTIFIED WITH plaintext_password BY 'pw'; GRANT ALL ON *.* TO half;
            REVOKE ALL ON db.t FROM half";
        cluster.script(node, user).await;
    }
    let half = As(&cluster, "half", "pw");
    let proof = prove_complete(&half, &second, from_ref(&first), &LostParts::new(), Duration::ZERO).await;
    assert!(proof.tables.iter().all(|table| table.state == Completeness::Complete), "{proof:?}");
    assert!(!proof.is_complete() && proof.unknown.len() == 2, "{proof:?}");
    let removal = observe_removal(&half, &first, from_ref(&second)).await.unwrap();
    assert!(!removal.sees_every_table, "{removal:?}");
    assert!(!refusals(&first, removal).is_empty());
}

/// A merge spans the number of a part that was detached before it, and has none of its rows. A damaged copy
/// has none that anybody can read.
async fn a_detached_part_is_safe_only_when_a_peer_has_the_same_one(images: [&'static str; 2]) {
    let mut cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &first,
            "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.t ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
        CREATE TABLE db.torn ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
        SYSTEM STOP MERGES ON CLUSTER main db.t;
        INSERT INTO db.torn SELECT number FROM numbers(1000);
        INSERT INTO db.t SELECT number FROM numbers(1000);
        INSERT INTO db.t SELECT number + 1000 FROM numbers(1000);
        INSERT INTO db.t SELECT number + 2000 FROM numbers(1000)",
        )
        .await;
    cluster.until(&second, "SELECT count() FROM db.t", "3000").await;
    cluster.until(&second, "SELECT count() FROM db.torn", "1000").await;
    cluster.run(&first, "ALTER TABLE db.t DETACH PART 'all_1_1_0' SETTINGS alter_sync = 2").await;
    for node in [&first, &second] {
        cluster.run(node, "SYSTEM START MERGES db.t").await;
    }
    cluster.run(&first, "OPTIMIZE TABLE db.t FINAL SETTINGS alter_sync = 2, optimize_throw_if_noop = 1").await;
    let parts = "SELECT toString(groupArray(name)) FROM system.parts WHERE table = 't' AND active";
    for node in [&first, &second] {
        cluster.until(node, parts, "['all_0_2_1']").await;
    }
    let removal = async |cluster: &Cluster| observe_removal(cluster, &first, from_ref(&second)).await.unwrap();
    let seen = removal(&cluster).await;
    assert_eq!((&seen.unreplicated_tables, seen.parts_only_here), (&vec![], Some(0)));
    assert_eq!(refusals(&first, seen), [""; 0]);

    // ClickHouse makes such a name when the right one is taken, so it does not say what is in it.
    let folder = "SELECT concat(data_paths[1], 'detached') FROM system.tables WHERE database = 'db' AND name = 't'";
    for node in [&first, &second] {
        let folder = cluster.value(node, folder).await;
        cluster.shell(node, &format!("cd {folder} && cp -r all_1_1_0 all_1_1_0_try1")).await;
    }
    assert_eq!(removal(&cluster).await.unreplicated_tables, ["db.t all_1_1_0_try1 (detached part)"]);
    for node in [&first, &second] {
        cluster.shell(node, &format!("rm -r {}/all_1_1_0_try1", cluster.value(node, folder).await)).await;
    }

    // The disk of the peer damages its copy while nobody looks.
    let path = "SELECT path FROM system.parts WHERE table = 'torn' AND active";
    let path = cluster.value(&second, path).await;
    let damage = format!("cd {path} && rm columns.txt checksums.txt && for f in *.bin *.cmrk*; do : > $f; done");
    cluster.shell(&second, &damage).await;
    cluster.stop(&second.name).await;
    cluster.run(&first, "ALTER TABLE db.torn DETACH PARTITION ALL SETTINGS alter_sync = 1").await;
    cluster.restart(&second.name).await;
    let torn = "SELECT toString(groupArray(name)) FROM system.detached_parts WHERE table = 'torn'";
    cluster.until(&second, torn, "['broken-on-start_all_0_0_0']").await;
    cluster.until(&second, "SELECT count() FROM system.replicas WHERE NOT is_readonly", "2").await;
    let seen = removal(&cluster).await;
    assert_eq!(
        (&seen.unreplicated_tables[..], seen.parts_only_here),
        (&["db.torn all_0_0_0 (detached part)".to_owned()][..], Some(0))
    );
    assert_eq!(refusals(&first, seen), ["unreplicated-data"]);

    // The peer never had it, like a new machine: that one gets the active parts, and is complete.
    let drop = "ALTER TABLE db.t DROP DETACHED PARTITION ALL SETTINGS allow_drop_detached = 1";
    cluster.run(&second, drop).await;
    let proof = prove_complete(&cluster, &second, from_ref(&first), &LostParts::new(), Duration::from_secs(60)).await;
    assert!(proof.is_complete(), "{proof:?}");
    let seen = removal(&cluster).await;
    assert_eq!(seen.unreplicated_tables, ["db.t all_1_1_0 (detached part)", "db.torn all_0_0_0 (detached part)"]);
    // It is all there is of these rows.
    let rows = "SELECT countIf(id >= 1000 AND id < 2000) FROM db.t";
    assert_eq!(cluster.value(&second, rows).await, "0");
    cluster.run(&first, "ALTER TABLE db.t ATTACH PART 'all_1_1_0'").await;
    cluster.until(&second, rows, "1000").await;
}

/// A replica that was away for too long is copied afresh. ClickHouse then sets aside every part that its peer does not
/// have under the same name, also those with rows that the peer has merged since.
async fn what_a_late_replica_sets_aside_counts_only_when_no_peer_has_it(images: [&'static str; 2]) {
    let mut cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &second,
            "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.t ON CLUSTER main (p UInt8, id UInt64) ENGINE = ReplicatedMergeTree PARTITION BY p ORDER BY id
            SETTINGS min_replicated_logs_to_keep = 2, max_replicated_logs_to_keep = 3, cleanup_delay_period = 1,
                cleanup_delay_period_random_add = 0, max_cleanup_delay_period = 2;
        SYSTEM STOP MERGES ON CLUSTER main db.t;
        INSERT INTO db.t SELECT number % 3 + 1, number FROM numbers(30);
        INSERT INTO db.t SELECT number % 3 + 1, number + 100 FROM numbers(30)",
        )
        .await;
    cluster.until(&first, "SELECT count() FROM db.t", "60").await;
    cluster.stop(&first.name).await;
    // The rows of partition 1 get into a larger part, those of 2 but one into new parts, and those of 3 are dropped.
    for sql in [
        "SYSTEM START MERGES db.t",
        "OPTIMIZE TABLE db.t PARTITION 1 FINAL SETTINGS alter_sync = 1, optimize_throw_if_noop = 1",
        "ALTER TABLE db.t DELETE WHERE p = 2 AND id = 1 SETTINGS mutations_sync = 1",
        "ALTER TABLE db.t DROP PARTITION 3 SETTINGS alter_sync = 1",
    ] {
        cluster.run(&second, sql).await;
    }
    for n in 0..20 {
        cluster.run(&second, &format!("INSERT INTO db.t VALUES (9, {n})")).await;
    }
    let lost = "SELECT value FROM system.zookeeper WHERE name = 'is_lost' AND path = (
        SELECT zookeeper_path || '/replicas/r1' FROM system.replicas WHERE table = 't')";
    cluster.until(&second, lost, "1").await;
    cluster.restart(&first.name).await;
    let aside = "SELECT toString(arraySort(groupArray(name))) FROM system.detached_parts WHERE table = 't'";
    let all = "['clone_1_0_0_0','clone_1_1_1_0','clone_2_0_0_0','clone_2_1_1_0','clone_3_0_0_0','clone_3_1_1_0']";
    cluster.until(&first, aside, all).await;
    cluster.until(&first, "SELECT count() FROM db.t", "59").await;
    let proof = prove_complete(&cluster, &first, from_ref(&second), &LostParts::new(), Duration::from_secs(60)).await;
    assert!(proof.is_complete(), "{proof:?}");

    let seen = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    let dropped = ["clone_3_0_0_0", "clone_3_1_1_0"].map(|part| format!("db.t {part} (detached part)"));
    assert_eq!((&seen.unreplicated_tables[..], seen.parts_only_here), (&dropped[..], Some(0)));
    assert_eq!(refusals(&first, seen), ["unreplicated-data"]);
    // One that is taken for the peer's would count its rows twice.
    let folder = "SELECT concat(data_paths[1], 'detached') FROM system.tables WHERE database = 'db' AND name = 't'";
    let folder = cluster.value(&first, folder).await;
    cluster.shell(&first, &format!("cd {folder} && mv clone_1_0_0_0 1_0_0_0 && rm -r clone_3_*")).await;
    let before = cluster.value(&first, "SELECT count() FROM db.t WHERE p = 1").await;
    let seen = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    assert_eq!(seen.unreplicated_tables, ["db.t 1_0_0_0 (detached part)"], "what somebody detached is another matter");
    cluster.run(&first, "ALTER TABLE db.t ATTACH PART '1_0_0_0'").await;
    assert_eq!((&before[..], &cluster.value(&first, "SELECT count() FROM db.t WHERE p = 1").await[..]), ("20", "30"));
    // A name that is taken gets a number. It is still the same part. And this is how one is called that the server had not
    // told Keeper about when it ended hard. The peer has the rows of one of them only.
    cluster
        .shell(
            &first,
            &format!("cd {folder} && cp -r clone_1_1_1_0 ignored_1_1_1_0 && cp -r clone_1_1_1_0 ignored_3_1_1_0"),
        )
        .await;
    let seen = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    assert_eq!(seen.unreplicated_tables, ["db.t ignored_3_1_1_0 (detached part)"]);
    cluster
        .shell(&first, &format!("cd {folder} && rm -r ignored_3_1_1_0 && mv clone_1_1_1_0 clone_1_1_1_0_try1"))
        .await;
    let seen = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    assert_eq!((&seen.unreplicated_tables[..], &refusals(&first, seen.clone())[..]), (&[][..], &[][..]));
}

/// Rows that a policy hides, and files of which ClickHouse says that they are not its own.
async fn rows_that_are_hard_to_see_are_found(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &first,
            "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.t ON CLUSTER main (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k;
        CREATE TABLE db.rocks (k UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
        INSERT INTO db.rocks SELECT number FROM numbers(1000);
        CREATE TABLE db.file (k UInt64) ENGINE = File(CSV);
        INSERT INTO db.file SELECT number FROM numbers(1000);
        CREATE TABLE db.empty (k UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
        CREATE TABLE db.named (k UInt64) ENGINE = File(CSV, '/var/lib/clickhouse/user_files/named.csv');
        INSERT INTO db.named SELECT number FROM numbers(1000);
        CREATE TABLE db.ice (k Int64) ENGINE = IcebergLocal('/var/lib/clickhouse/user_files/ice/', 'Parquet');
        INSERT INTO db.ice SETTINGS allow_insert_into_iceberg = 1 SELECT number FROM numbers(1000);
        CREATE TABLE db.no_ice (k Int64) ENGINE = IcebergLocal('/var/lib/clickhouse/user_files/no_ice/', 'Parquet');
        CREATE TABLE db.delta (k UInt64) ENGINE = DeltaLakeLocal('/var/lib/clickhouse/user_files/delta/')",
        )
        .await;
    for node in [&first, &second] {
        let users = "CREATE USER ops, blind IDENTIFIED WITH plaintext_password BY 'pw'; GRANT ALL ON *.* TO ops, blind;
            REVOKE SHOW ROW POLICIES ON *.* FROM blind";
        cluster.script(node, users).await;
    }
    let found = async |user| {
        let seen = observe_removal(&As(&cluster, user, "pw"), &first, from_ref(&second)).await.unwrap();
        assert!(seen.sees_every_table);
        seen.unreplicated_tables
    };
    // `db.delta` does not answer, because it has no files yet.
    let all = ["db.delta", "db.file", "db.ice", "db.named", "db.rocks"];
    assert_eq!(found("ops").await, all);
    let inventory = Inventory::read(&cluster, &first, Secrets::Avoid).await.unwrap();
    let alone = inventory.objects.iter().filter(|object| object.keeps_rows_to_itself()).map(|object| &object.key.name);
    assert_eq!(alone.collect::<Vec<_>>(), ["delta", "empty", "file", "ice", "named", "no_ice", "rocks"]);

    for table in ["rocks", "file", "ice", "named"] {
        cluster.run(&first, &format!("CREATE ROW POLICY p ON db.{table} USING 0 TO ops, blind")).await;
        let rows = As(&cluster, "ops", "pw").query(&first, &Query::new(format!("SELECT k FROM db.{table}"))).await;
        assert!(rows.unwrap().rows.is_empty());
    }
    assert_eq!(found("ops").await, all);
    // Who may not see policies is told of none, so nothing is known to be empty. 26.12 does not count what
    // is in an Iceberg table.
    let unsure = found("blind").await;
    assert!(all.iter().chain(&["db.empty"]).all(|table| unsure.iter().any(|name| name == table)), "{unsure:?}");
    // This one is for the whole database.
    cluster.run(&first, "CREATE ROW POLICY p ON db.* USING 0 TO ops").await;
    assert!(found("ops").await.contains(&"db.empty".to_owned()));
}

/// It answers, and what it has can be saved. Only for a node that is gone there is nothing left to ask.
async fn a_node_that_could_not_load_a_table_is_not_taken_for_a_dead_one(images: [&'static str; 2]) {
    let mut cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &first,
            "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.t ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
        CREATE TABLE db.local (id UInt64) ENGINE = MergeTree ORDER BY id;
        INSERT INTO db.local SELECT number FROM numbers(1000);
        CREATE TABLE db.bad (id UInt64) ENGINE = MergeTree ORDER BY id;
        INSERT INTO db.bad VALUES (1)",
        )
        .await;
    let version = "SELECT concat(data_paths[1], 'format_version.txt') FROM system.tables WHERE name = 'bad'";
    let version = cluster.value(&first, version).await;
    cluster.shell(&first, &format!("cp {version} /tmp/good && echo 99 > {version}")).await;
    cluster.stop(&first.name).await;
    cluster.restart(&first.name).await;
    assert_eq!(cluster.value(&first, "SELECT count() FROM db.local").await, "1000");

    let unread = Inventory::read(&cluster, &first, Secrets::Avoid).await.unwrap_err().to_string();
    assert!(unread.contains("load table db.bad"), "{unread}");
    let proof = prove_complete(&cluster, &first, from_ref(&second), &LostParts::new(), Duration::ZERO).await;
    assert!(!proof.is_complete() && proof.unknown.iter().any(|why| why.contains("load table db.bad")), "{proof:?}");
    let seen = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    let [what] = &seen.unreplicated_tables[..] else { panic!("{seen:?}") };
    assert!(what.starts_with("whatever else s01r1 has") && what.contains("load table db.bad"), "{what}");
    assert_eq!(refusals(&first, seen.clone()), ["unreplicated-data", "unknown-parts"]);
    // That it is gone for good is not enough to give this up.
    let gone = RemovalPolicy { accept_unknown_parts: true, ..RemovalPolicy::default() };
    assert_eq!(refusals_under(&gone, &first, seen), ["unreplicated-data"]);

    cluster.shell(&first, &format!("cat /tmp/good > {version}")).await;
    cluster.stop(&first.name).await;
    cluster.restart(&first.name).await;
    let seen = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
    assert_eq!(seen.unreplicated_tables, ["db.bad", "db.local"]);
}

/// A replica that has stopped reading the shared log has an empty queue, and shows a delay that begins at 0
/// however much it misses.
async fn a_peer_that_does_not_read_the_log_is_not_healthy(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&first, CREATE).await;
    cluster.until(&second, "SELECT count() FROM db.quiet", "1").await;
    // Its delay grows once it has tried in vain, and it must not be that what is refused here.
    let policy = RemovalPolicy { max_peer_delay_secs: u64::MAX, ..RemovalPolicy::default() };
    let look = async || {
        let seen = observe_removal(&cluster, &first, from_ref(&second)).await.unwrap();
        let peer = &seen.peers[0];
        (peer.max_log_entries_behind, refusals_under(&policy, &first, seen))
    };
    assert_eq!(look().await, (Some(0), vec![]));

    cluster.run(&second, "SYSTEM STOP PULLING REPLICATION LOG db.t").await;
    // Each row is a block, a part and an entry. In a partition of its own it is never merged.
    let insert = async |from: u64, count: u64| {
        let sql = format!(
            "INSERT INTO db.t SELECT number, 1 FROM numbers({from}, {count})
                SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_threads = 1"
        );
        cluster.run(&first, &sql).await;
    };
    insert(0, MAX_LOG_BEHIND).await;
    let only_here = "parts-only-here".to_owned();
    assert_eq!(look().await, (Some(MAX_LOG_BEHIND), vec![only_here.clone()]));
    insert(MAX_LOG_BEHIND, 1).await;
    let expected = vec!["last-healthy-replica".to_owned(), only_here];
    assert_eq!(look().await, (Some(MAX_LOG_BEHIND + 1), expected));
}

/// Settings that people have in the profile of a user for their own queries.
async fn the_profile_of_the_user_changes_no_answer(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [first, second]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&first, CREATE).await;
    cluster.until(&second, "SELECT count() FROM db.quiet", "1").await;
    cluster.run(&first, "ALTER TABLE db.quiet DETACH PARTITION ALL SETTINGS alter_sync = 2").await;
    let drop = "ALTER TABLE db.quiet DROP DETACHED PARTITION ALL SETTINGS allow_drop_detached = 1";
    cluster.run(&second, drop).await;
    cluster.run(&second, "SYSTEM STOP FETCHES db.t").await;
    cluster.script(&first, "INSERT INTO db.t VALUES (1, 1); CREATE TABLE db.local ENGINE = Log AS SELECT 1").await;
    cluster.until(&second, "SELECT queue_size FROM system.replicas WHERE table = 't'", "1").await;
    for node in [&first, &second] {
        let user = "CREATE USER plain IDENTIFIED WITH plaintext_password BY 'pw'; GRANT ALL ON *.* TO plain;
            CREATE USER odd IDENTIFIED WITH plaintext_password BY 'pw' SETTINGS transform_null_in = 1,
                enable_global_with_statement = 0, join_algorithm = 'direct', query_plan_enable_optimizations = 0,
                query_plan_filter_push_down = 0, rewrite_in_to_join = 1, use_index_for_in_with_subqueries = 0,
                output_format_json_map_as_array_of_tuples = 1, use_query_cache = 1, query_cache_system_table_handling = 'save',
                query_cache_nondeterministic_function_handling = 'save',
                join_use_nulls = 1, group_by_use_nulls = 1, union_default_mode = 'DISTINCT',
                aggregate_functions_null_for_empty = 1, prefer_column_name_to_alias = 1;
            GRANT ALL ON *.* TO odd";
        cluster.script(node, user).await;
    }
    let ask = async |user| {
        let sql = As(&cluster, user, "pw");
        let proof = prove_complete(&sql, &second, from_ref(&first), &LostParts::new(), Duration::ZERO).await;
        let seen = observe_removal(&sql, &first, from_ref(&second)).await.unwrap();
        let objects = Inventory::read(&sql, &first, Secrets::Send).await.unwrap().objects.len();
        let peer = &seen.peers[0];
        (
            (proof.is_complete(), format!("{proof:?}")),
            (seen.unreplicated_tables, seen.parts_only_here, seen.shard_replicated_tables, objects),
            (peer.reachable, peer.replicated_tables, peer.max_log_entries_behind),
        )
    };
    let usual = ask("plain").await;
    assert!(usual.0.1.contains("1 parts that its peers have are not here yet"), "{usual:?}");
    let alone = ["db.local", "db.quiet all_0_0_0 (detached part)"].map(String::from).to_vec();
    assert_eq!((&usual.1.0, usual.1.1, usual.1.2), (&alone, Some(1), 2));
    assert_eq!(ask("odd").await, usual);

    // What was true a moment ago does not count.
    cluster.run(&second, "SYSTEM START FETCHES db.t").await;
    cluster.until(&second, "SELECT queue_size FROM system.replicas WHERE table = 't'", "0").await;
    let now = ask("plain").await;
    assert!(now.0.0 && now.1.1 == Some(0), "{now:?}");
    assert_eq!(ask("odd").await, now);
}

on_every_version! {
    a_part_that_is_dropped_is_not_waited_for
    missing_data_is_found
    one_path_in_two_keepers_is_two_places
    a_detached_part_is_safe_only_when_a_peer_has_the_same_one
    what_a_late_replica_sets_aside_counts_only_when_no_peer_has_it
    rows_that_are_hard_to_see_are_found
    a_node_that_could_not_load_a_table_is_not_taken_for_a_dead_one
    a_peer_that_does_not_read_the_log_is_not_healthy
    the_profile_of_the_user_changes_no_answer
    what_only_a_dead_replica_has_is_found
    a_delay_because_of_lost_parts_is_told_apart
    a_node_that_is_starting_is_not_judged
    many_tables_and_many_parts_are_all_compared
    a_partial_view_proves_nothing
    other_keepers_and_patch_parts_count_too
    thousands_of_parts_take_little_memory
}
