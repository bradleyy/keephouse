//! Reads the system tables of a real server in the states that matter, and checks what only a real
//! node can show about running the client on it.
#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use common::{DockerExec, IMAGES, PASSWORD, Server, docker, login, ops, soon};
use keephouse_core::Error;
use keephouse_core::sql::{Query, Sql};
use keephouse_server::{Credentials, DirectSql, ExecSql, system};

struct Lab {
    server: Server,
    sql: DirectSql,
}

impl Lab {
    async fn run(&self, statements: &[&str]) {
        for statement in statements {
            let query = Query::new(*statement).with_timeout(Duration::from_secs(120));
            let result = self.sql.execute(&self.server.node, &query).await;
            result.unwrap_or_else(|e| panic!("{statement}: {e}"));
        }
    }

    async fn fail(&self, statement: &str) {
        assert!(self.sql.execute(&self.server.node, &Query::new(statement)).await.is_err(), "{statement}");
    }

    fn connect(&self, user: &str) -> DirectSql {
        DirectSql::plain(self.server.http_port, Credentials::new(user, None).unwrap()).unwrap()
    }

    async fn replica(&self, table: &str) -> system::Replica {
        let replicas = system::replicas(&self.sql, &self.server.node).await.unwrap();
        replicas.into_iter().find(|r| r.table == table).unwrap()
    }

    /// What `copy` still has to do, by kind.
    async fn waiting(&self, kind: &str) -> Option<system::QueueSummary> {
        let queue = system::replication_queue(&self.sql, &self.server.node).await.unwrap();
        queue.into_iter().find(|q| q.table == "copy" && q.kind == kind)
    }
}

async fn node_basics(lab: &Lab) {
    let (sql, node) = (&lab.sql, &lab.server.node);
    let server = system::server(sql, node).await.unwrap();
    assert!(lab.server.image.contains(&server.version[..4]), "{server:?}");
    assert_eq!(server.uuid.len(), 36);
    soon("the uptime", async || (1..600).contains(&system::server(sql, node).await.unwrap().uptime_secs).then_some(()))
        .await;

    let macros = system::macros(sql, node).await.unwrap();
    assert_eq!((macros["shard"].as_str(), macros["replica"].as_str()), ("01", "r1"));

    let clusters = system::clusters(sql, node).await.unwrap();
    let main: Vec<_> = clusters.iter().filter(|c| c.cluster == "main").collect();
    assert_eq!(main.len(), 1);
    assert_eq!((main[0].shard_num, main[0].replica_num, main[0].port), (1, 1, 9000));
    assert!(main[0].host_name == "localhost" && main[0].is_local && main[0].internal_replication);
    assert!(main[0].host_address.parse::<IpAddr>().unwrap().is_loopback() && !main[0].of_database, "{main:?}");
    let nowhere = clusters.iter().find(|c| c.cluster == "nowhere").unwrap();
    assert_eq!((nowhere.host_name.as_str(), nowhere.host_address.as_str()), ("nowhere.invalid", ""));
    // ClickHouse makes a cluster for such a database.
    lab.run(&["CREATE DATABASE shared ENGINE = Replicated('/db/shared', '{shard}', '{replica}')"]).await;
    let clusters = system::clusters(sql, node).await.unwrap();
    let of_database: Vec<_> = clusters.iter().filter(|c| c.of_database).map(|c| c.cluster.as_str()).collect();
    assert_eq!(of_database, ["shared"]);
    lab.run(&["DROP DATABASE shared SYNC"]).await;

    let loaded = system::Loading { waiting: 0, failed: 0, failures: vec![] };
    assert_eq!(system::loading(sql, node).await.unwrap(), loaded);

    let disks = system::disks(sql, node).await.unwrap();
    let disk = |name: &str| disks.iter().find(|d| d.name == name).unwrap();
    let (local, bucket, web, reserved) = (disk("default"), disk("bucket"), disk("web"), disk("reserved"));
    assert_eq!((local.keep_free_bytes, reserved.keep_free_bytes), (0, 1_048_576));
    assert!(local.unreserved_bytes.unwrap() > 0 && local.unreserved_bytes < local.total_bytes, "{local:?}");
    assert!(web.is_remote && web.is_read_only && !local.is_remote, "{web:?} {local:?}");
    assert!(local.free_bytes.unwrap() > 0 && local.free_bytes < local.total_bytes, "{local:?}");
    assert!(local.kind == "Local" && !local.is_broken && !local.is_read_only);
    assert_eq!((bucket.total_bytes, bucket.free_bytes, bucket.unreserved_bytes), (None, None, None), "{bucket:?}");

    let keeper = soon("the age of the Keeper session", async || {
        let connections = system::keeper_connections(sql, node).await.unwrap();
        (connections[0].session_secs > 0).then_some(connections)
    })
    .await;
    assert_eq!((keeper.len(), keeper[0].name.as_str(), keeper[0].port), (1, "default", 9181));
    assert!(!keeper[0].is_expired && keeper[0].host == "localhost" && keeper[0].session_secs < 600, "{keeper:?}");
}

async fn tables_and_parts(lab: &Lab) {
    lab.run(&[
        "CREATE DATABASE eng",
        "CREATE TABLE eng.merge_tree (a UInt8) ENGINE = MergeTree PARTITION BY a ORDER BY a",
        "SYSTEM STOP MERGES eng.merge_tree",
        "CREATE TABLE eng.empty (a UInt8) ENGINE = MergeTree ORDER BY a",
        "CREATE TABLE eng.tiny_log (a UInt8) ENGINE = TinyLog",
        "CREATE TABLE eng.file (a UInt8) ENGINE = File(CSV)",
        "CREATE TABLE eng.file_with_path (a UInt8) ENGINE = File(CSV, 'own.csv')",
        "CREATE TABLE eng.rocks (a UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY a SETTINGS optimize_for_bulk_insert = 0",
        "CREATE TABLE eng.memory (a UInt8) ENGINE = Memory",
        "CREATE TABLE eng.null (a UInt8) ENGINE = Null",
        "CREATE TABLE eng.distributed (a UInt8) ENGINE = Distributed(main, eng, merge_tree)",
        "CREATE TABLE eng.replicated (a UInt8) ENGINE = ReplicatedMergeTree('/t/eng', 'r1') ORDER BY a",
        "CREATE TABLE eng.buffer AS eng.replicated ENGINE = Buffer(eng, replicated, 1, 999, 999, 99999, 99999, 9999999, 9999999)",
        "CREATE VIEW eng.view AS SELECT 1 AS a",
        "CREATE MATERIALIZED VIEW eng.mv TO eng.empty AS SELECT a FROM eng.null",
        "INSERT INTO eng.merge_tree VALUES (1), (2)",
        "INSERT INTO eng.merge_tree VALUES (1)",
        "INSERT INTO eng.tiny_log VALUES (1)",
        "INSERT INTO eng.file VALUES (1)",
        "INSERT INTO eng.file_with_path VALUES (1)",
        "INSERT INTO eng.rocks SELECT number FROM numbers(1000)",
        "INSERT INTO eng.memory VALUES (1)",
        "INSERT INTO eng.replicated VALUES (1)",
        "INSERT INTO eng.buffer VALUES (9)",
    ])
    .await;
    let (sql, node) = (&lab.sql, &lab.server.node);
    let tables = system::tables(sql, node).await.unwrap();
    assert!(tables.iter().all(|t| t.database == "eng"), "{tables:?}");
    assert_eq!(tables.len(), 13);
    let named = |keep: fn(&system::Table) -> bool| -> Vec<&str> {
        tables.iter().filter(|t| keep(t)).map(|t| t.name.as_str()).collect()
    };
    assert_eq!(named(system::Table::is_replicated), ["replicated"]);
    let may_hold = ["buffer", "file", "file_with_path", "merge_tree", "rocks", "tiny_log"];
    assert_eq!(named(system::Table::may_hold_unreplicated_rows), may_hold);
    assert!(!tables.iter().find(|t| t.name == "file_with_path").unwrap().has_own_data, "keeps_local_files can go");
    // Its rows are still in memory, and it says nothing about them.
    let rocks = tables.iter().find(|t| t.name == "rocks").unwrap();
    assert_eq!((rocks.rows, rocks.bytes), (None, Some(0)));
    let table = tables.iter().find(|t| t.name == "merge_tree").unwrap();
    assert_eq!((table.engine.as_str(), table.rows, table.storage_policy.as_str()), ("MergeTree", Some(3), "default"));

    lab.run(&["OPTIMIZE TABLE eng.buffer"]).await;
    let passed_on = system::tables(sql, node).await.unwrap();
    let buffer = passed_on.iter().find(|t| t.name == "buffer").unwrap();
    assert!(!buffer.may_hold_unreplicated_rows() && buffer.rows == Some(2), "{buffer:?}");

    // Rows on their way to another shard are nowhere else yet.
    let insert = Query::new("INSERT INTO eng.distributed VALUES (7)")
        .setting("prefer_localhost_replica", 0)
        .setting("distributed_foreground_insert", 0);
    lab.run(&["SYSTEM STOP DISTRIBUTED SENDS eng.distributed"]).await;
    sql.execute(node, &insert).await.unwrap();
    let waiting = system::tables(sql, node).await.unwrap();
    assert!(waiting.iter().any(|t| t.name == "distributed" && t.may_hold_unreplicated_rows()), "{waiting:?}");
    lab.run(&["SYSTEM START DISTRIBUTED SENDS eng.distributed", "SYSTEM FLUSH DISTRIBUTED eng.distributed"]).await;
    let sent = system::tables(sql, node).await.unwrap();
    assert!(!sent.iter().any(|t| t.name == "distributed" && t.may_hold_unreplicated_rows()), "{sent:?}");
    lab.run(&["ALTER TABLE eng.merge_tree DROP PARTITION 7"]).await;

    let parts = system::parts(sql, node).await.unwrap();
    let parts = parts.iter().find(|p| p.table == "merge_tree").unwrap();
    assert_eq!((parts.partitions, parts.parts, parts.max_parts_in_partition, parts.rows), (2, 3, 2, 3));
    assert!(parts.bytes_on_disk > 0);
}

async fn replication(lab: &Lab) {
    let (sql, node) = (&lab.sql, &lab.server.node);
    lab.run(&[
        "CREATE TABLE eng.copy (a UInt8) ENGINE = ReplicatedMergeTree('/t/eng', 'r2') ORDER BY a",
        "SYSTEM SYNC REPLICA eng.copy",
        "SYSTEM SYNC REPLICA eng.replicated",
    ])
    .await;
    let replicas = system::replicas(sql, node).await.unwrap();
    assert_eq!(replicas.len(), 2);
    for replica in &replicas {
        assert_eq!(replica.zookeeper_path, "/t/eng");
        assert!(!replica.is_readonly && !replica.is_session_expired && replica.readonly_secs.is_none(), "{replica:?}");
        assert_eq!((replica.delay_secs, replica.queue_oldest_secs), (Some(0), None), "{replica:?}");
        assert_eq!((replica.log_entries_behind, replica.queue_size), (Some(0), 0), "{replica:?}");
        assert_eq!((replica.total_replicas, replica.active_replicas), (2, 2));
        assert_eq!(replica.replica_is_active, [("r1".into(), true), ("r2".into(), true)].into());
        assert_eq!((replica.lost_part_count, replica.parts_to_check), (0, 0), "{replica:?}");
        assert!(replica.zookeeper_exception.is_empty(), "{replica:?}");
    }
    assert_eq!(system::replication_queue(sql, node).await.unwrap(), []);

    // It knows of no work, because it has stopped reading the log.
    lab.run(&[
        "SYSTEM STOP PULLING REPLICATION LOG eng.copy",
        "INSERT INTO eng.replicated VALUES (2)",
        "INSERT INTO eng.replicated VALUES (3)",
        "INSERT INTO eng.replicated VALUES (4)",
        "SYSTEM SYNC REPLICA eng.replicated",
    ])
    .await;
    let copy = lab.replica("copy").await;
    assert_eq!((copy.log_entries_behind, copy.queue_size), (Some(3), 0), "{copy:?}");
    assert!(copy.last_queue_update_exception.contains("Log pulling is cancelled"), "{copy:?}");
    assert_eq!(lab.replica("replicated").await.log_entries_behind, Some(0));
    lab.run(&["SYSTEM START PULLING REPLICATION LOG eng.copy", "SYSTEM SYNC REPLICA eng.copy"]).await;

    // Work of every kind, none of it started.
    lab.run(&[
        "SYSTEM STOP REPLICATION QUEUES eng.copy",
        "INSERT INTO eng.replicated VALUES (5)",
        "OPTIMIZE TABLE eng.replicated FINAL",
        "INSERT INTO eng.replicated VALUES (6)",
        "OPTIMIZE TABLE eng.replicated FINAL",
        "ALTER TABLE eng.replicated DELETE WHERE a = 6 SETTINGS mutations_sync = 1",
    ])
    .await;
    soon("the work in the queue", async || lab.waiting("MUTATE_PART").await).await;
    let copy = lab.replica("copy").await;
    let entries = async |kind| lab.waiting(kind).await.map_or(0, |q| q.entries);
    let (gets, merges, mutations) =
        (entries("GET_PART").await, entries("MERGE_PARTS").await, entries("MUTATE_PART").await);
    assert!(gets == 2 && merges >= 2 && mutations == 1, "{gets} {merges} {mutations}");
    assert_eq!((copy.inserts_in_queue, copy.merges_in_queue, copy.part_mutations_in_queue), (gets, merges, mutations));
    assert_eq!((copy.queue_size, copy.log_entries_behind), (gets + merges + mutations, Some(0)), "{copy:?}");
    lab.run(&["SYSTEM START REPLICATION QUEUES eng.copy", "SYSTEM SYNC REPLICA eng.copy"]).await;

    // A part that cannot be fetched: first because fetches are stopped, then because its owner is gone.
    lab.run(&["SYSTEM STOP FETCHES eng.copy", "INSERT INTO eng.replicated VALUES (7)"]).await;
    let waiting = soon("a waiting fetch", async || {
        lab.waiting("GET_PART").await.filter(|q| !q.last_postpone_reason.is_empty() && q.oldest_secs > 0)
    })
    .await;
    assert!(waiting.entries == 1 && waiting.max_postponed > 0, "{waiting:?}");
    assert!(waiting.max_tries == 0 && waiting.last_exception.is_empty(), "{waiting:?}");
    let copy = lab.replica("copy").await;
    assert_eq!((copy.queue_size, copy.inserts_in_queue), (1, 1), "{copy:?}");
    assert!(copy.queue_oldest_secs.is_some_and(|secs| (1..600).contains(&secs)), "{copy:?}");
    lab.run(&["DETACH TABLE eng.replicated", "SYSTEM START FETCHES eng.copy"]).await;
    let failing =
        soon("a failed fetch", async || lab.waiting("GET_PART").await.filter(|q| !q.last_exception.is_empty())).await;
    assert!(failing.max_tries > 0 && failing.last_exception.contains("No active replica has part"), "{failing:?}");
    let copy = soon("the other replica's absence", async || {
        Some(lab.replica("copy").await).filter(|copy| copy.active_replicas == 1)
    })
    .await;
    assert_eq!((copy.total_replicas, copy.replica_is_active["r1"], copy.replica_is_active["r2"]), (2, false, true));
    assert!(copy.delay_secs.is_some_and(|secs| secs > 0), "{copy:?}");
    lab.run(&["ATTACH TABLE eng.replicated", "SYSTEM SYNC REPLICA eng.copy"]).await;

    lab.run(&[
        "INSERT INTO eng.replicated SELECT 10 + number FROM numbers(20)",
        "ALTER TABLE eng.replicated DELETE WHERE sleepEachRow(0.1) = 1 SETTINGS allow_nondeterministic_mutations = 1",
    ])
    .await;
    soon("a mutation at work", async || lab.waiting("MUTATE_PART").await.filter(|q| q.executing > 0)).await;
    soon("the end of the work", async || lab.waiting("MUTATE_PART").await.is_none().then_some(())).await;
}

/// ClickHouse shows the same numbers for an empty log and for one unread entry.
async fn a_table_nobody_wrote_to(lab: &Lab) {
    // The third table is in another Keeper, under the path of the first two.
    lab.server.shell("clickhouse keeper-client -p 9181 -q \"create '/second' 'x'\"").await;
    lab.run(&[
        "CREATE DATABASE new",
        "CREATE TABLE new.a (a UInt8) ENGINE = ReplicatedMergeTree('/t/it''s \\\\new', 'r1') ORDER BY a",
        "CREATE TABLE new.b (a UInt8) ENGINE = ReplicatedMergeTree('/t/it''s \\\\new', 'r2') ORDER BY a",
        "CREATE TABLE new.c (a UInt8) ENGINE = ReplicatedMergeTree('second:/t/it''s \\\\new', 'r3') ORDER BY a",
        "SYSTEM STOP PULLING REPLICATION LOG new.b",
        "CREATE USER no_keeper",
        "GRANT SELECT, SHOW TABLES ON *.* TO no_keeper",
        "REVOKE SELECT ON system.zookeeper FROM no_keeper",
    ])
    .await;
    let behind = async |sql: &DirectSql| -> Vec<_> {
        let replicas = system::replicas(sql, &lab.server.node).await.unwrap();
        replicas.iter().filter(|r| r.database == "new").map(|r| r.log_entries_behind).collect()
    };
    assert_eq!(behind(&lab.sql).await, [Some(0), Some(0), Some(0)]);
    assert_eq!(behind(&lab.connect("no_keeper")).await, [None, None, None]);
    let (b, c) = (lab.replica("b").await, lab.replica("c").await);
    assert_eq!((b.zookeeper_name.as_str(), c.zookeeper_name.as_str()), ("default", "second"));
    assert_eq!(b.zookeeper_path, c.zookeeper_path);
    lab.run(&["INSERT INTO new.a VALUES (1)", "SYSTEM SYNC REPLICA new.a"]).await;
    assert_eq!(behind(&lab.sql).await, [Some(0), Some(1), Some(0)]);
    lab.run(&["DROP USER no_keeper", "DROP DATABASE new SYNC"]).await;
}

async fn damaged_parts(lab: &Lab) {
    let keeper = "clickhouse keeper-client -p 9181 -q";
    lab.server.shell(&format!("{keeper} \"set '/t/eng/lost_part_count' '3'\"")).await;
    for table in ["replicated", "copy"] {
        let replica = lab.replica(table).await;
        assert_eq!((replica.lost_part_count, replica.parts_to_check), (3, 0), "{replica:?}");
    }
    // ClickHouse checks a part it could not read, and puts the check off while Keeper does not know the part.
    lab.run(&[
        "CREATE TABLE eng.damaged (a UInt8) ENGINE = ReplicatedMergeTree('/t/damaged', 'r1') ORDER BY a",
        "INSERT INTO eng.damaged VALUES (1)",
    ])
    .await;
    let part = "SELECT path, name FROM system.parts WHERE table = 'damaged'";
    let part = lab.sql.query(&lab.server.node, &Query::new(part)).await.unwrap().rows.remove(0);
    let (path, name) = (part[0].as_str().unwrap(), part[1].as_str().unwrap());
    lab.server.shell(&format!("{keeper} \"rmr '/t/damaged/replicas/r1/parts/{name}'\"")).await;
    lab.server
        .shell(&format!("printf damageddamageddamageddamaged | dd of={path}data.bin conv=notrunc 2> /dev/null"))
        .await;
    lab.fail("SELECT * FROM eng.damaged").await;
    let damaged = soon("a part to check", async || {
        Some(lab.replica("damaged").await).filter(|damaged| damaged.parts_to_check > 0)
    })
    .await;
    assert_eq!((damaged.parts_to_check, damaged.lost_part_count), (1, 0), "{damaged:?}");
    lab.run(&["DROP TABLE eng.damaged SYNC"]).await;
}

async fn things_that_went_wrong(lab: &Lab) {
    let (sql, node) = (&lab.sql, &lab.server.node);
    lab.run(&[
        "CREATE TABLE eng.mutated (s String, n UInt64) ENGINE = MergeTree ORDER BY s",
        "INSERT INTO eng.mutated VALUES ('oops', 0)",
        "ALTER TABLE eng.mutated UPDATE n = toUInt64(s) WHERE 1",
    ])
    .await;
    let mutation = soon("a failed mutation", async || {
        let found = system::unfinished_mutations(sql, node).await.unwrap();
        found.into_iter().find(|m| !m.latest_fail_reason.is_empty() && (1..600).contains(&m.age_secs))
    })
    .await;
    assert_eq!((mutation.table.as_str(), mutation.parts_to_do), ("mutated", 1));
    assert!(mutation.command.contains("toUInt64(s)") && !mutation.latest_failed_part.is_empty(), "{mutation:?}");
    lab.run(&["KILL MUTATION WHERE table = 'mutated' SYNC"]).await;

    lab.run(&["CREATE USER fine ON CLUSTER main IDENTIFIED BY 'hunter2'"]).await;
    lab.fail("CREATE USER ops ON CLUSTER main IDENTIFIED BY 'hunter2'").await;
    let ddl = soon("the failed statement", async || {
        let ddl = system::unfinished_ddl(sql, node).await.unwrap();
        (1..600).contains(&ddl.iter().map(|task| task.age_secs).max()?).then_some(ddl)
    })
    .await;
    assert_eq!(ddl.len(), 1, "{ddl:?}");
    let task = &ddl[0];
    assert_eq!((task.cluster.as_str(), task.host.as_str(), task.exception_code), ("main", "localhost", 493));
    assert!(task.statement.starts_with("CREATE USER ops") && !format!("{task:?}").contains("hunter2"), "{task:?}");

    lab.fail("SELECT * FROM eng.nowhere").await;
    let errors = system::errors(sql, node).await.unwrap();
    let error = errors.iter().find(|e| e.name == "UNKNOWN_TABLE").unwrap();
    assert!(error.code == 60 && error.count > 0 && error.last_secs_ago < 60 && !error.is_remote, "{error:?}");
    // ClickHouse has the words of the failed statement there, whether it was a secret or not.
    let said = Query::new("SELECT count() FROM system.errors WHERE last_error_message LIKE '%eng.nowhere%'");
    assert_eq!(sql.query(node, &said).await.unwrap().rows, [[serde_json::json!(1)]]);
    assert!(!format!("{errors:?}").contains("nowhere"), "{errors:?}");
    let remote = "SELECT * FROM remote('localhost', view(SELECT throwIf(number = 0) FROM numbers(1)))";
    let remote = Query::new(remote).setting("prefer_localhost_replica", 0);
    assert!(sql.query(node, &remote).await.is_err());
    let errors = system::errors(sql, node).await.unwrap();
    assert!(errors.iter().any(|e| e.code == 395 && e.is_remote), "{errors:?}");

    // ClickHouse counts memory in steps of 4 MB.
    let slow = "SELECT sum(sleepEachRow(0.1)), length(groupArray(repeat('hunter2', 100000))) FROM numbers(50)
        SETTINGS max_block_size = 1";
    let slow = Query::new(slow);
    let watch = async {
        soon("the slow query", async || {
            let running = system::processes(sql, node).await.unwrap();
            assert!(running.iter().all(|p| !p.statement.contains("system.processes")), "{running:?}");
            let slow = running.into_iter().find(|p| p.statement.contains("sleepEachRow"));
            slow.filter(|p| p.elapsed_secs > 0.5 && p.elapsed_secs < 60.0 && p.memory_bytes > 0)
        })
        .await
    };
    let (_, process) = tokio::join!(sql.query(node, &slow), watch);
    assert_eq!((process.user.as_str(), process.kind.as_str()), ("ops", "Select"));
    assert!(!process.is_cancelled && process.query_id.len() == 36 && !process.statement.contains("hunter2"));
}

async fn users_and_what_they_see(lab: &Lab) {
    let (sql, node) = (&lab.sql, &lab.server.node);
    lab.run(&[
        "CREATE ROLE reader",
        "GRANT SELECT ON *.* TO reader",
        "CREATE USER by_role",
        "GRANT reader TO by_role",
        "CREATE USER blind",
        "GRANT SELECT ON system.* TO blind",
        "CREATE USER partial",
        "GRANT SHOW TABLES, SHOW COLUMNS, SELECT ON *.* TO partial",
        "REVOKE SHOW TABLES, SHOW COLUMNS, SELECT ON eng.* FROM partial",
    ])
    .await;
    // The reason `sees_every_table` exists: nothing in these answers says that rows are missing.
    let blind = lab.connect("blind");
    assert_eq!(system::tables(&blind, node).await.unwrap(), []);
    assert_eq!(system::replicas(&blind, node).await.unwrap(), []);
    assert!(system::parts(&blind, node).await.unwrap().iter().all(|p| p.database == "system"));
    assert_eq!(system::tables(&lab.connect("partial"), node).await.unwrap(), []);
    assert!(!system::tables(&lab.connect("by_role"), node).await.unwrap().is_empty());

    assert!(system::sees_every_table(sql, node).await.unwrap());
    assert!(system::sees_every_table(&lab.connect("default"), node).await.unwrap());
    assert!(!system::sees_every_table(&blind, node).await.unwrap());
    assert!(!system::sees_every_table(&lab.connect("partial"), node).await.unwrap());
    assert!(system::sees_every_table(&lab.connect("by_role"), node).await.unwrap());

    // Users who lack exactly one right, everywhere or in one place.
    let all = "SHOW TABLES, SHOW COLUMNS ON *.*, SELECT ON system.*";
    for (granted, revoked, enough) in [
        (all, None, true),
        ("SHOW TABLES ON *.*, SELECT ON system.*", None, false),
        ("SHOW TABLES, SHOW COLUMNS ON *.*", None, false),
        (all, Some("SHOW COLUMNS ON eng.copy"), false),
        (all, Some("SELECT ON system.zookeeper"), false),
        // Nobody can lack only this one: whoever may see the columns of a table sees the table.
        ("SHOW COLUMNS ON *.*, SELECT ON system.*", None, true),
        (all, Some("SHOW TABLES ON *.*"), true),
    ] {
        lab.run(&["CREATE USER lacking", &format!("GRANT {granted} TO lacking")]).await;
        if let Some(revoked) = revoked {
            lab.run(&[&format!("REVOKE {revoked} FROM lacking")]).await;
        }
        let lacking = lab.connect("lacking");
        let context = format!("{granted} without {revoked:?}");
        assert_eq!(system::sees_every_table(&lacking, node).await.unwrap(), enough, "{context}");
        if enough {
            assert_eq!(system::tables(&lacking, node).await.unwrap(), system::tables(sql, node).await.unwrap());
        }
        lab.run(&["DROP USER lacking"]).await;
    }

    // Nor does a row policy say that it hides something. One for all system tables can hide itself as well.
    lab.run(&["CREATE ROLE tenant", "CREATE USER filtered", "GRANT tenant TO filtered"]).await;
    lab.run(&[&format!("GRANT {all}, SHOW ROW POLICIES ON *.* TO filtered")]).await;
    let filtered = lab.connect("filtered");
    let policies = Query::new("SELECT name FROM system.row_policies");
    for (table, keeps, to, enough) in [
        ("system.tables", "name = 'copy'", "filtered", false),
        ("system.replicas", "database != 'eng'", "tenant", false),
        ("system.disks", "name = 'x'", "filtered", false),
        ("system.server_settings", "0", "tenant", false),
        ("system.kafka_consumers", "0", "filtered", false),
        ("system.*", "database = 'acme'", "ALL EXCEPT ops", false),
        ("system.tables", "0", "by_role", true),
        ("system.tables", "0", "ALL EXCEPT filtered", true),
        ("eng.copy", "0", "filtered", true),
    ] {
        lab.run(&[&format!("CREATE ROW POLICY some ON {table} USING {keeps} TO {to}")]).await;
        let context = format!("{keeps} on {table} to {to}");
        let shown = filtered.query(node, &policies).await.unwrap().rows.len();
        assert_eq!(shown, usize::from(table != "system.*"), "{context}");
        assert_eq!(system::sees_every_table(&filtered, node).await.unwrap(), enough, "{context}");
        lab.run(&[&format!("DROP ROW POLICY some ON {table}")]).await;
    }
    // A log applies the policy while it reads. One without rows has nothing to hide.
    let shows = async |table: &str| system::no_policy_hides(&filtered, node, &["disks", table]).await.unwrap();
    lab.run(&["SYSTEM FLUSH LOGS", "CREATE TABLE system.empty_log (a UInt8) ENGINE = MergeTree ORDER BY a"]).await;
    assert!(shows("query_log").await && shows("empty_log").await);
    for (keeps, to, enough) in
        [("0", "filtered", false), ("event_date > today() - 1", "tenant", false), ("0", "by_role", true)]
    {
        lab.run(&[&format!("CREATE ROW POLICY some ON system.query_log USING {keeps} TO {to}")]).await;
        assert_eq!(shows("query_log").await, enough, "{keeps} to {to}");
        lab.run(&["DROP ROW POLICY some ON system.query_log"]).await;
    }
    lab.run(&["DROP TABLE system.empty_log SYNC", "DROP USER filtered", "DROP ROLE tenant"]).await;

    // A profile that sorts at random is no row policy, and one that caches must not make an old answer look new.
    lab.run(&[
        "CREATE USER odd SETTINGS inject_random_order_for_select_without_order_by = 1, use_query_cache = 1,
            query_cache_system_table_handling = 'save', query_cache_nondeterministic_function_handling = 'save'",
        &format!("GRANT {all}, SELECT ON eng.* TO odd"),
    ])
    .await;
    let odd = lab.connect("odd");
    assert!(system::sees_every_table(&odd, node).await.unwrap());
    let before = system::tables(&odd, node).await.unwrap();
    lab.run(&["CREATE TABLE eng.newer (a UInt8) ENGINE = Memory"]).await;
    assert_eq!(system::tables(&odd, node).await.unwrap().len(), before.len() + 1);
    lab.run(&["DROP TABLE eng.newer SYNC", "DROP USER odd"]).await;

    let digests = system::access_digests(sql, node).await.unwrap();
    let of = |kind, name: &str| digests.iter().filter(|d| d.kind == kind && d.name == name).count();
    for (kind, name) in [
        (system::AccessKind::User, "by_role"),
        (system::AccessKind::UserGrants, "by_role"),
        (system::AccessKind::Role, "reader"),
        (system::AccessKind::RoleGrants, "reader"),
    ] {
        assert_eq!(of(kind, name), 1, "{kind:?} {name}: {digests:?}");
    }
    // The same user made again, as on another node, looks the same although its id is new.
    lab.run(&["DROP USER by_role", "DROP ROLE reader", "CREATE ROLE reader", "GRANT SELECT ON *.* TO reader"]).await;
    lab.run(&["CREATE USER by_role", "GRANT reader TO by_role"]).await;
    assert_eq!(system::access_digests(sql, node).await.unwrap(), digests);
    for (change, kind) in [
        ("GRANT INSERT ON eng.* TO by_role", system::AccessKind::UserGrants),
        ("ALTER USER by_role HOST LOCAL", system::AccessKind::User),
        ("GRANT INSERT ON eng.* TO reader", system::AccessKind::RoleGrants),
    ] {
        let before = system::access_digests(sql, node).await.unwrap();
        lab.run(&[change]).await;
        let after = system::access_digests(sql, node).await.unwrap();
        let changed: Vec<_> = after.iter().filter(|d| !before.contains(d)).map(|d| d.kind).collect();
        assert_eq!(changed, [kind], "{change}");
    }
}

/// The same answers must come through the node.
async fn through_the_node(lab: &Lab) {
    let node = &lab.server.node;
    let exec = ExecSql::new(Arc::new(DockerExec::default()), ops());
    assert_eq!(system::tables(&exec, node).await.unwrap(), system::tables(&lab.sql, node).await.unwrap());
    assert_eq!(system::clusters(&exec, node).await.unwrap(), system::clusters(&lab.sql, node).await.unwrap());
    let digests = system::access_digests(&lab.sql, node).await.unwrap();
    assert_eq!(system::access_digests(&exec, node).await.unwrap(), digests);
    assert_eq!(system::replicas(&exec, node).await.unwrap().len(), 2);
    assert!(system::sees_every_table(&exec, node).await.unwrap());
}

async fn the_node_shows_no_secret(server: &Server) {
    let node = &server.node;
    let exec = Arc::new(DockerExec::default());
    let sql = ExecSql::new(exec.clone(), ops());
    let slow = "SELECT sum(sleepEachRow(0.1)), {secret:String} FROM numbers(20) SETTINGS max_block_size = 1";
    let slow = Query::new(slow).param("secret", "in-the-parameter").setting("SQL_x", "in-the-setting");
    let look = async {
        soon("the client", async || {
            let commands =
                server.shell("cat /proc/[0-9]*/cmdline /proc/[0-9]*/environ 2> /dev/null | tr '\\0' ' ' || true").await;
            commands.contains("clickhouse-client --user=ops --password --query_id=").then_some(commands)
        })
        .await
    };
    let (rows, commands) = tokio::join!(sql.query(node, &slow), look);
    rows.unwrap();
    for secret in ["pä ss", "in-the-", "sleepEachRow"] {
        assert!(!commands.contains(secret), "{secret} in {commands}");
    }
    let script = exec.scripts.lock().unwrap()[0].clone();
    assert!(!format!("{script:?}").contains("pä ss"));

    let files = "/run/keephouse-server-password-*";
    let file = script.body.split_once("$(cat ").unwrap().1.split_once(')').unwrap().0;
    assert_eq!(docker(&["exec", node.id.as_str(), "cat", file], b"").await.stdout, PASSWORD);
    assert_eq!(server.shell(&format!("stat -c '%a %U %G' {file}")).await, "600 root root");
    // A run writes its own file again when it is lost, and removes those of other runs after an hour.
    for loss in ["rm", "touch -d '61 minutes ago'"] {
        server.shell(&format!("touch {file}-other && {loss} {files}")).await;
        sql.query(node, &Query::new("SELECT 1")).await.unwrap();
        assert_eq!(server.shell(&format!("ls {files} | wc -l")).await, "1", "{loss}");
    }

    // SSM reboots a node whose script exits 194, which is how the client reports error 450.
    let failing = Query::new("SELECT throwIf(1, 'x', 450::Int16) SETTINGS allow_custom_error_code_in_throwif = 1");
    let Err(Error::Sql { code, .. }) = sql.query(node, &failing).await else { panic!("it must fail") };
    assert_eq!(code, Some(450));
    let script = exec.scripts.lock().unwrap().last().unwrap().clone();
    let output = docker(&["exec", "-i", node.id.as_str(), "bash"], script.body.as_bytes()).await;
    assert_eq!(output.status, 0);
    assert!(output.stdout.trim_end().ends_with(" 194"), "{output:?}");
}

async fn runs_with_different_users_do_not_disturb_each_other(server: &Server) {
    let node = &server.node;
    server.default_user().execute(node, &Query::new("CREATE USER guest IDENTIFIED BY 'other'")).await.unwrap();
    let guest = Credentials::new("guest", Some("other".into())).unwrap();
    let asks = async |credentials| {
        let sql = ExecSql::new(Arc::new(DockerExec::default()), credentials);
        for _ in 0..8 {
            sql.query(node, &Query::new("SELECT 1")).await.unwrap();
        }
    };
    tokio::join!(asks(login("ops")), asks(guest));
    server.default_user().execute(node, &Query::new("DROP USER guest")).await.unwrap();
}

/// Whoever may read the provider's history of commands and outputs, or the node's process list, learns nothing.
async fn a_secret_statement_stays_out_of_sight(server: &Server) {
    let node = &server.node;
    let exec = Arc::new(DockerExec::default());
    let through_node = ExecSql::new(exec.clone(), ops());
    let over_http = DirectSql::plain(server.http_port, ops()).unwrap();
    let words = ["kohlrabi", "swordfish", "xyzzy"];
    let seen =
        |text: &str| words.iter().any(|word| text.contains(word) || text.contains(&BASE64_STANDARD.encode(word)));
    let history = || {
        let scripts = std::mem::take(&mut *exec.scripts.lock().unwrap());
        format!("{scripts:?}{:?}", std::mem::take(&mut *exec.outputs.lock().unwrap()))
    };
    let read = "SELECT 'kohlrabi' || {more:String} AS a, getSetting('SQL_x') AS b, sum(sleepEachRow(0.1)) AS c
        FROM numbers(20) SETTINGS max_block_size = 1";
    let read = Query::new(read).param("more", "swordfish").setting("SQL_x", "xyzzy");
    let expected = serde_json::json!([["kohlrabiswordfish", "xyzzy", 0]]);

    assert_eq!(serde_json::json!(through_node.query(node, &read).await.unwrap().rows), expected);
    assert!(seen(&history()), "an ordinary statement can be seen, so this test would notice");
    let look = async {
        soon("the client", async || {
            let commands =
                server.shell("cat /proc/[0-9]*/cmdline /proc/[0-9]*/environ 2> /dev/null | tr '\\0' ' ' || true").await;
            commands.contains("clickhouse-client --user=ops --password --query_id=").then_some(commands)
        })
        .await
    };
    let secret = read.clone().secret();
    let (rows, commands) = tokio::join!(through_node.query(node, &secret), look);
    assert_eq!(serde_json::json!(rows.unwrap().rows), expected);
    assert!(!seen(&commands), "{commands}");
    let change = "CREATE TABLE default.secret ENGINE = Memory AS SELECT 'kohlrabi' AS a";
    through_node.execute(node, &Query::new(change).secret()).await.unwrap();
    let rows = "INSERT INTO default.secret FORMAT TSV\nswordfish\nxyzzy é'$x\n";
    through_node.execute(node, &Query::new(rows).secret()).await.unwrap();
    let count = Query::new("SELECT count() FROM default.secret");
    assert_eq!(over_http.query(node, &count).await.unwrap().rows, [[serde_json::json!(3)]]);
    over_http.query(node, &secret).await.unwrap();

    for sql in [&through_node as &dyn Sql, &over_http] {
        for (statement, code, name) in [
            ("SELECT throwIf(1, 'kohlrabi')", 395, "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"),
            ("SELECT toUInt8('swordfish')", 6, "CANNOT_PARSE_TEXT"),
            ("SELECT 'xyzzy' xyzzy 'xyzzy'", 62, "SYNTAX_ERROR"),
        ] {
            let error = sql.query(node, &Query::new(statement).secret()).await.unwrap_err();
            assert!(matches!(error, Error::Sql { code: Some(c), .. } if c == code), "{statement}: {error}");
            assert!(error.to_string().contains(name) && !seen(&format!("{error} {error:?}")), "{error:?}");
        }
    }
    let history = history();
    assert!(!seen(&history), "{history}");
    // Not even for a moment: the runner takes its file away before it starts the client.
    assert_eq!(server.shell("ls /run | grep keephouse-server | grep -v password || true").await, "");

    // Both ways kept the secret statements out of the query log as well.
    over_http.execute(node, &Query::new("SYSTEM FLUSH LOGS query_log")).await.unwrap();
    let logged = "SELECT query FROM system.query_log
        WHERE type = 'QueryStart' AND match(query, 'kohlrabi|swordfish|xyzzy') AND query NOT LIKE '%query_log%'
        ORDER BY event_time_microseconds";
    let logged = over_http.query(node, &Query::new(logged)).await.unwrap().rows;
    // The client sends the parameters of the ordinary statement ahead of it.
    let starts: Vec<_> = logged.iter().map(|row| row[0].as_str().unwrap().split(' ').next().unwrap()).collect();
    assert_eq!(starts, ["SET", "SELECT"], "{logged:?}");

    // Without a way to seal the answer, nothing runs.
    server.shell("mv /usr/bin/openssl /usr/bin/openssl.away").await;
    let refused = through_node.execute(node, &Query::new("DROP TABLE default.secret").secret()).await.unwrap_err();
    assert!(matches!(&refused, Error::Refused(why) if why[0].rule == "secret-in-transit"), "{refused:?}");
    assert_eq!(server.shell("ls /run | grep keephouse-server | grep -v password || true").await, "");
    server.shell("mv /usr/bin/openssl.away /usr/bin/openssl").await;
    over_http.execute(node, &Query::new("DROP TABLE default.secret SYNC")).await.unwrap();
}

/// As keephouse-bootstrap leaves a node: an account in a file that only root reads, and a port that stays open while
/// clients are kept away.
async fn the_nodes_own_account_is_used(server: &Server) {
    let node = &server.node;
    let through_node = |credentials| ExecSql::new(Arc::new(DockerExec::default()), credentials);
    let who = Query::new("SELECT currentUser()");
    let own = through_node(Credentials::new("default", None).unwrap());
    assert_eq!(own.query(node, &who).await.unwrap().rows, [["default"]]);
    for statement in [
        "CREATE USER node_admin IDENTIFIED BY 'of the node' HOST LOCAL",
        "GRANT CURRENT GRANTS ON *.* TO node_admin",
        "CREATE USER guest",
    ] {
        server.default_user().execute(node, &Query::new(statement)).await.unwrap();
    }
    let config = "<config><host>127.0.0.1</host><port>9001</port><user>node_admin</user><password>of the node</password></config>";
    let write = "umask 077 && mkdir -p /etc/keephouse && cat > /etc/keephouse/client.xml";
    server.shell(&format!("echo '{config}' | ({write})")).await;

    let guest = through_node(Credentials::new("guest", None).unwrap());
    assert_eq!(guest.query(node, &who).await.unwrap().rows, [["guest"]]);
    own.execute(node, &Query::new("SYSTEM STOP LISTEN TCP")).await.unwrap();
    assert_eq!(own.query(node, &who).await.unwrap().rows, [["node_admin"]]);
    assert_eq!(own.query(node, &who.clone().secret()).await.unwrap().rows, [["node_admin"]]);
    // A given password goes with the given user, over the same port.
    assert_eq!(through_node(ops()).query(node, &who).await.unwrap().rows, [["ops"]]);
    // The file's password is not this user's, so the usual port is all there is.
    let error = guest.query(node, &who).await.unwrap_err();
    assert!(matches!(&error, Error::NotSent { message, .. } if message.contains("cannot connect")), "{error:?}");
    own.execute(node, &Query::new("SYSTEM START LISTEN TCP")).await.unwrap();

    server.shell("rm -r /etc/keephouse").await;
    server.default_user().execute(node, &Query::new("DROP USER node_admin, guest")).await.unwrap();
}

/// Clients of the node's own users stay as they are, and the given password still counts.
async fn the_node_client_decides_where_to_connect(server: &Server) {
    let node = &server.node;
    let sql = ExecSql::new(Arc::new(DockerExec::default()), Credentials::new("default", None).unwrap());
    sql.query(node, &Query::new("SELECT 1")).await.unwrap();
    let configure = async |config: &str| {
        let write = "mkdir -p ~/.clickhouse-client && cat > ~/.clickhouse-client/config.xml";
        server.shell(&format!("echo '<config>{config}</config>' | ({write})")).await;
    };
    configure("<user>default</user><password>local</password>").await;
    let with_password = ExecSql::new(Arc::new(DockerExec::default()), ops());
    with_password.query(node, &Query::new("SELECT 1")).await.unwrap();
    configure("<port>9999</port>").await;
    let error = sql.query(node, &Query::new("SELECT 1")).await.unwrap_err();
    assert!(matches!(&error, Error::NotSent { message, .. } if message.contains("9999")), "{error:?}");
    server.shell("rm -r ~/.clickhouse-client").await;
}

async fn an_untrusted_certificate_is_refused(server: &Server) {
    for ca in [
        None,
        Some(
            server.shell("openssl req -x509 -newkey rsa:2048 -nodes -keyout /dev/null -subj /CN=x 2> /dev/null").await,
        ),
    ] {
        let sql = DirectSql::tls(server.https_port, ca.as_ref().map(String::as_bytes), ops()).unwrap();
        let error = sql.query(&server.node, &Query::new("SELECT 1")).await.unwrap_err();
        assert!(matches!(&error, Error::NotSent { message, .. } if message.contains("certificate")), "{error:?}");
    }
}

/// Until the session expires, ClickHouse calls such a replica writable and up to date.
async fn while_keeper_does_not_answer(lab: &Lab) {
    lab.server.signal_keeper("STOP").await;
    let replicas = system::replicas(&lab.sql, &lab.server.node).await.unwrap();
    assert_eq!(replicas.len(), 2);
    for replica in replicas {
        assert!(!replica.is_readonly && !replica.is_session_expired, "too late to see it: {replica:?}");
        assert!(replica.zookeeper_exception.contains("Coordination"), "{replica:?}");
        assert_eq!((replica.delay_secs, replica.log_entries_behind), (None, None), "{replica:?}");
        assert_eq!((replica.total_replicas, replica.active_replicas), (0, 0), "{replica:?}");
    }
    lab.server.signal_keeper("KILL").await;
    let readonly = soon("a read-only replica", async || {
        let replicas = system::replicas(&lab.sql, &lab.server.node).await.unwrap_or_default();
        replicas.into_iter().find(|r| r.readonly_secs.is_some_and(|secs| secs > 0))
    })
    .await;
    assert!(readonly.is_readonly && readonly.delay_secs.is_none(), "{readonly:?}");
    assert!(readonly.readonly_secs.is_some_and(|secs| secs < 600), "{readonly:?}");
}

async fn without_keeper(lab: &mut Lab) {
    lab.server.restart_without_keeper().await;
    lab.sql = DirectSql::plain(lab.server.http_port, ops()).unwrap();
    let (sql, node) = (&lab.sql, &lab.server.node);
    let replicas = system::replicas(sql, node).await.unwrap();
    assert_eq!(replicas.len(), 2);
    for replica in replicas {
        assert!(replica.is_readonly && replica.is_session_expired, "{replica:?}");
        // Not the seconds since 1970.
        assert_eq!(replica.readonly_secs, None, "{replica:?}");
        assert_eq!((replica.delay_secs, replica.log_entries_behind), (None, None), "{replica:?}");
        assert!(replica.total_replicas == 0 && replica.replica_is_active.is_empty(), "{replica:?}");
    }
    for error in
        [system::keeper_connections(sql, node).await.unwrap_err(), system::unfinished_ddl(sql, node).await.unwrap_err()]
    {
        assert!(matches!(error, Error::Sql { code: Some(999), .. }), "{error}");
    }
}

/// The server answers all the while, and a query on `system.replicas` would hang or fail.
async fn tables_that_do_not_load(lab: &mut Lab) {
    lab.run(&[
        "CREATE TABLE eng.broken (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS max_suspicious_broken_parts = 0",
        "INSERT INTO eng.broken VALUES (1)",
        "ATTACH TABLE eng.waiting UUID '7d3c1f5e-3a53-4a0c-9d0e-0d6a6f0f7a11' (a UInt8)
            ENGINE = ReplicatedMergeTree('second:/t/waiting', 'r1') ORDER BY a",
    ])
    .await;
    let path = Query::new("SELECT path FROM system.parts WHERE table = 'broken'");
    let path = lab.sql.query(&lab.server.node, &path).await.unwrap().rows.remove(0);
    let path = path[0].as_str().unwrap();
    let damage = format!("for file in count.txt columns.txt checksums.txt; do echo damaged > {path}$file; done");
    lab.server.shell(&damage).await;
    lab.server.restart_with_a_mute_keeper().await;
    lab.sql = DirectSql::plain(lab.server.http_port, ops()).unwrap();
    let (sql, node) = (&lab.sql, &lab.server.node);

    // One table waits for its Keeper, and will do so for as long as the test wants.
    let loading = system::loading(sql, node).await.unwrap();
    assert!(loading.waiting > 0, "{loading:?}");
    lab.server.signal_keeper("KILL").await;
    let loading = soon("the end of loading", async || {
        Some(system::loading(sql, node).await.unwrap()).filter(|loading| loading.waiting == 0)
    })
    .await;
    assert_eq!(loading.failed, loading.failures.len() as u64);
    let (first, others) = loading.failures.split_first().unwrap();
    assert_eq!((first.job.as_str(), first.given_up), ("load table eng.broken", false));
    assert!(first.reason.contains("TOO_MANY_UNEXPECTED_DATA_PARTS"), "{first:?}");
    assert!(others.iter().any(|f| f.job == "startup table eng.broken" && f.given_up), "{others:?}");
    for failure in &loading.failures {
        // The cause itself, and not that another job failed.
        assert!(failure.reason.starts_with("Code: 231.") && !failure.reason.contains("Stack trace"), "{failure:?}");
    }
    let error = system::replicas(sql, node).await.unwrap_err();
    assert!(matches!(error, Error::Sql { code: Some(722), .. }), "{error}");
    // What is wrong here is not that the user may not see it.
    assert!(system::sees_every_table(sql, node).await.unwrap());
    lab.run(&["CREATE USER filtered", "GRANT SELECT, SHOW ON *.* TO filtered"]).await;
    lab.run(&["CREATE ROW POLICY some ON system.tables USING database != 'eng' TO filtered"]).await;
    assert!(!system::sees_every_table(&lab.connect("filtered"), node).await.unwrap());
}

async fn everything(image: &'static str) {
    let server = Server::start(image).await;
    let sql = DirectSql::plain(server.http_port, ops()).unwrap();
    let mut lab = Lab { server, sql };
    node_basics(&lab).await;
    tables_and_parts(&lab).await;
    replication(&lab).await;
    a_table_nobody_wrote_to(&lab).await;
    damaged_parts(&lab).await;
    things_that_went_wrong(&lab).await;
    users_and_what_they_see(&lab).await;
    through_the_node(&lab).await;
    the_node_shows_no_secret(&lab.server).await;
    runs_with_different_users_do_not_disturb_each_other(&lab.server).await;
    a_secret_statement_stays_out_of_sight(&lab.server).await;
    the_nodes_own_account_is_used(&lab.server).await;
    the_node_client_decides_where_to_connect(&lab.server).await;
    an_untrusted_certificate_is_refused(&lab.server).await;
    while_keeper_does_not_answer(&lab).await;
    without_keeper(&mut lab).await;
    tables_that_do_not_load(&mut lab).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn oldest_version() {
    everything(IMAGES[0]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn long_support_version() {
    everything(IMAGES[1]).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn newest_version() {
    everything(IMAGES[2]).await;
}
