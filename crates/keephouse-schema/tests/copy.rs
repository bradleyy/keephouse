//! Copying a schema between real servers.
#![allow(clippy::unwrap_used, reason = "tests")]

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{As, Cluster, Dies, NEWEST, Remembers};
use keephouse_core::sql::{Query, Sql as _};
use keephouse_core::{Error, Node};
use keephouse_schema::{
    Completeness, Difference, Inventory, Key, Kind, LostParts, Report, Secrets, Stored, copy, copy_only, diff,
    lost_parts, observe_removal, prove_complete,
};

const SCHEMA: &str = include_str!("schema.sql");
/// ClickHouse 26.3 shows this secret to everybody, and does not know handlers.
const NEW_SCHEMA: &str = "
    CREATE HANDLER a_handler URL '/hello' AS SELECT 1;
    CREATE HANDLER b_handler URL '/remote' AS SELECT * FROM remote('s01r1', system.one, 'default', 'handler-secret');
    CREATE DICTIONARY db1.from_http (id UInt64, name String) PRIMARY KEY id
        SOURCE(HTTP(URL 'https://some_user:http-secret@nohost/x' FORMAT 'CSV')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE db1.from_azure (a UInt64) ENGINE = AzureBlobStorage(
        'DefaultEndpointsProtocol=https;AccountName=n;AccountKey=YXp1cmUtc2VjcmV0;EndpointSuffix=nohost', 'c', 'x', 'CSV')";
const SECRETS: [&str; 15] = [
    "collection-secret",
    "definer-secret",
    "plain'",
    "sha1-secret",
    "postgres-secret",
    "kafka-secret",
    "dictionary-secret",
    "function-secret",
    "policysecret",
    "url-secret",
    "mongo-secret",
    "view-secret",
    "handler-secret",
    "http-secret",
    "YXp1cmUtc2VjcmV0",
];

/// Who has which right, with users and roles of the same name apart.
const RIGHTS: &str = "SELECT arrayStringConcat(arraySort(groupArray(line)), '\n') FROM (
    SELECT concat('user ', user_name, ' role ', role_name, ' ', toString(tuple(access_type, database, table, column,
        is_partial_revoke, grant_option))) AS line
    FROM (SELECT * EXCEPT(user_name, role_name), ifNull(g.user_name, '-') AS user_name,
        ifNull(g.role_name, '-') AS role_name FROM system.grants AS g)
    UNION ALL
    SELECT concat('user ', ifNull(user_name, '-'), ' role ', ifNull(role_name, '-'), ' ', granted_role_name,
        toString(with_admin_option)) FROM system.role_grants)";

async fn inventories(cluster: &Cluster) -> Vec<Inventory> {
    let mut all = Vec::new();
    for node in &cluster.nodes {
        all.push(Inventory::read(cluster, node, Secrets::Send).await.unwrap());
    }
    all
}

/// Everything that differs, except that some tables do not replicate.
async fn drift(cluster: &Cluster) -> Vec<String> {
    let found = diff(&inventories(cluster).await).drift.into_iter();
    found.filter(|d| !matches!(d.difference, Difference::NotReplicated { .. })).map(|d| d.to_string()).collect()
}

async fn every_kind_of_object_reaches_an_empty_node(images: [&'static str; 2]) {
    let mut cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&source, SCHEMA).await;
    if images == NEWEST {
        cluster.script(&source, NEW_SCHEMA).await;
    }
    // Profiles that change what a definition means. A copy must not depend on them.
    let profile = "<clickhouse><profiles><default><data_type_default_nullable>1</data_type_default_nullable>\
        <flatten_nested>1</flatten_nested></default></profiles></clickhouse>";
    cluster.shell(&target, &format!("echo '{profile}' > /etc/clickhouse-server/users.d/zz.xml")).await;
    cluster.run(&target, "SYSTEM RELOAD CONFIG").await;
    cluster.until(&target, "SELECT value FROM system.settings WHERE name = 'data_type_default_nullable'", "1").await;

    let lost_before = lost_parts(&cluster, &source).await.unwrap();
    let report = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    assert!(report.is_complete(), "{report}");
    assert_eq!(drift(&cluster).await, [""; 0]);

    assert_eq!(cluster.value(&target, RIGHTS).await, cluster.value(&source, RIGHTS).await);
    assert!(cluster.value(&target, RIGHTS).await.contains("user - role admin ('SELECT'"));
    // With their secrets, not with the word that stands for one.
    let hidden = "SELECT arrayStringConcat(arraySort(groupArray(text)), '\n') FROM (
            SELECT create_table_query AS text FROM system.tables WHERE database NOT IN ('system', 'elsewhere')
            UNION ALL SELECT create_query FROM system.functions WHERE origin = 'SQLUserDefined'
            UNION ALL SELECT engine_full FROM system.databases
            UNION ALL SELECT ifNull(select_filter, '') FROM system.row_policies)
        WHERE text LIKE '%secret%' SETTINGS format_display_secrets_in_show_and_select = 1";
    let shown = cluster.value(&target, hidden).await;
    assert_eq!(shown, cluster.value(&source, hidden).await);
    assert!(!shown.contains("[HIDDEN]"), "{shown}");
    for secret in ["function-secret", "policysecret", "url-secret", "mongo-secret", "view-secret", "postgres-secret"] {
        assert!(shown.contains(secret), "no {secret} in {shown}");
    }

    let unfinished = "SELECT count() FROM system.tables WHERE name LIKE '\\_tmp\\_%'";
    assert_eq!([cluster.value(&source, unfinished).await, cluster.value(&target, unfinished).await], ["1", "0"]);

    // Every kind was there to be copied.
    let copied = Inventory::read(&cluster, &target, Secrets::Send).await.unwrap();
    for kind in [
        Kind::Resource,
        Kind::Workload,
        Kind::Function,
        Kind::NamedCollection,
        Kind::Role,
        Kind::SettingsProfile,
        Kind::User,
        Kind::RowPolicy,
        Kind::Quota,
        Kind::Grant,
        Kind::Database,
        Kind::Table,
        Kind::Dictionary,
        Kind::View,
        Kind::MaterializedView,
        Kind::InnerTable,
    ] {
        assert!(copied.objects.iter().any(|object| object.key.kind == kind), "no {kind}");
    }
    assert_eq!(copied.objects.iter().any(|object| object.key.kind == Kind::Handler), images == NEWEST);

    // The data follows, and only what does not replicate stays behind.
    let proof = prove_complete(&cluster, &target, std::slice::from_ref(&source), &lost_before, Duration::from_secs(60));
    let proof = proof.await;
    assert!(proof.is_complete(), "{proof}");
    assert!(proof.tables.len() > 10, "{proof}");
    cluster.until(&target, "SELECT count() FROM db1.src", "1000").await;
    cluster.until(&target, "SELECT count() FROM rep.t", "1").await;
    let mut alone: Vec<String> = report.rows_not_copied.iter().map(ToString::to_string).collect();
    alone.sort();
    assert_eq!(alone, ["table db1.nested_local", "table db1.z_join"]);

    // Both views were there before the queue handed out its first message.
    let readers = "SELECT toString(arraySort(dependencies_table)) FROM system.tables WHERE name = 'kafka_in_keeper'";
    assert_eq!(cluster.value(&target, readers).await, "['a_kafka_view','b_kafka_view']");
    // Creating the scheduled view did not run it a second time.
    assert_eq!(cluster.value(&target, "SELECT arrayStringConcat(groupArray(h)) FROM db1.appended").await, "s01r1");

    // Passwords work, and are in no log and no report.
    As(&cluster, "two_passwords", r"plain'\secret").query(&target, &Query::new("SELECT 1")).await.unwrap();
    // To write all of its other log tables takes a busy server more than half a minute.
    for node in [&source, &target] {
        cluster.run(node, "SYSTEM FLUSH LOGS query_log").await;
    }
    let logs = cluster.shell(&target, "cat /var/log/clickhouse-server/*.log").await;
    let queries =
        cluster.value(&target, "SELECT arrayStringConcat(groupArray(query), '\n') FROM system.query_log").await;
    // Whoever looks in the log for changes that were made by hand can leave these out.
    for (node, what) in [(&target, "query LIKE 'CREATE TABLE db1.src%'"), (&source, "has(tables, 'system.replicas')")] {
        let marks = format!("SELECT toString(groupUniqArray(log_comment)) FROM system.query_log WHERE {what}");
        assert_eq!(cluster.value(node, &marks).await, "['keephouse:schema']", "{what}");
    }
    let shown = format!("{report}{report:?}{copied:?}{}", serde_json::to_string(&copied).unwrap());
    assert!(logs.contains("two_passwords") && queries.contains("SELECT"), "the logs are not where they should be");
    for secret in SECRETS {
        for (place, text) in [("server log", &logs), ("query log", &queries), ("report", &shown)] {
            assert!(!text.contains(secret), "{secret} is in the {place}");
        }
    }

    // Nothing is left to do, except that a Memory database forgets its tables in a restart.
    cluster.stop(&target.name).await;
    cluster.restart(&target.name).await;
    let again = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    assert!(again.is_complete(), "{again}");
    assert_eq!(again.applied, ["CREATE TABLE memory_db.t (`a` UInt64) ENGINE = Memory"]);
}

/// Rows of `shadow.t` written on one node never reach the other, and ClickHouse calls both healthy.
async fn two_replica_sets_with_one_name_are_found(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    for (node, id, rows) in
        [(&source, "11111111-1111-4111-8111-111111111111", 10), (&target, "22222222-2222-4222-8222-222222222222", 20)]
    {
        cluster.run(node, "CREATE DATABASE shadow").await;
        let create = format!("CREATE TABLE shadow.t UUID '{id}' (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id");
        cluster.run(node, &create).await;
        cluster.run(node, &format!("INSERT INTO shadow.t SELECT number FROM numbers({rows})")).await;
        let healthy =
            "SELECT count() FROM system.replicas WHERE queue_size = 0 AND absolute_delay = 0 AND NOT is_readonly";
        cluster.until(node, healthy, "1").await;
    }

    let found = drift(&cluster).await;
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].starts_with("table shadow.t: the replicas do not share their rows"), "{found:?}");

    let report = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    assert!(report.applied.is_empty() && report.left.len() == 1, "{report}");
    assert!(report.left[0].reason.contains("do not share their rows"), "{report}");
    assert_eq!(cluster.value(&target, "SELECT count() FROM shadow.t").await, "20");

    let peers = std::slice::from_ref(&source);
    let proof = prove_complete(&cluster, &target, peers, &LostParts::new(), Duration::ZERO).await;
    let Completeness::Incomplete { reasons } = &proof.tables[0].state else { panic!("{proof}") };
    assert!(reasons[0].contains("does not share its rows with s01r1"), "{proof}");

    // The one peer has one of the two tables, so it cannot replace the source.
    let removal = observe_removal(&cluster, &source, &[target]).await.unwrap();
    assert_eq!((removal.shard_replicated_tables, removal.peers[0].replicated_tables), (2, 1));
    assert_eq!(removal.parts_only_here, Some(1));
}

/// Shards 01 and 02 both have a replica r1.
async fn shards_that_share_replica_names_are_kept_apart(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2"), ("02", "r1")]).await;
    let [first, second, other]: [Node; 3] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &first,
            "CREATE DATABASE db ON CLUSTER main;
        CREATE TABLE db.t ON CLUSTER main (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
        )
        .await;
    cluster.run(&first, "INSERT INTO db.t VALUES (1)").await;
    cluster.run(&other, "INSERT INTO db.t SELECT number FROM numbers(3)").await;
    cluster.run(&other, "INSERT INTO db.t SELECT number FROM numbers(5)").await;
    cluster.until(&second, "SELECT count() FROM db.t", "1").await;
    assert_eq!(drift(&cluster).await, [""; 0]);

    let peers = std::slice::from_ref(&first);
    let proof = prove_complete(&cluster, &second, peers, &LostParts::new(), Duration::from_secs(30)).await;
    assert!(proof.is_complete() && proof.tables.len() == 1, "{proof}");

    // r1 of shard 01 has nothing that r2 lacks. What r1 of shard 02 has must not be counted.
    let removal = observe_removal(&cluster, &first, std::slice::from_ref(&second)).await.unwrap();
    assert_eq!((removal.parts_only_here, removal.parts_peers_still_need), (Some(0), vec![]));
    assert_eq!((removal.shard_replicated_tables, removal.peers[0].replicated_tables), (1, 1));
    let removal = observe_removal(&cluster, &other, &[]).await.unwrap();
    assert_eq!(removal.parts_only_here, Some(2));

    let Err(Error::Refused(refusals)) = copy(&cluster, &other, &second, Secrets::Avoid).await else { panic!() };
    assert_eq!(refusals[0].rule, "other-shard");

    // Without {shard} in the path, r1 of shard 02 cannot even join; r2 would mix the shards' rows.
    for (node, replica) in [(&first, "a"), (&other, "b")] {
        let create = format!(
            "CREATE TABLE db.mixed (id UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/mixed', '{replica}') ORDER BY id"
        );
        cluster.run(node, &create).await;
    }
    let found = drift(&cluster).await;
    assert!(found.iter().any(|d| d.starts_with("table db.mixed: nodes of different shards share")), "{found:?}");
}

/// Everything that can happen to a schema while a node is off, and what makes up for it.
async fn a_node_that_missed_ddl_is_repaired(images: [&'static str; 2]) {
    let mut cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    for node in [&source, &target] {
        // The same user made on two nodes: the salts differ, and the user does not.
        cluster.script(node, "
            CREATE USER same IDENTIFIED WITH sha256_password BY 'same-secret';
            CREATE ROLE reader SETTINGS max_threads = 1;
            CREATE USER reader_user IDENTIFIED WITH sha256_password BY 'old-secret' HOST LOCAL DEFAULT ROLE reader;
            GRANT reader TO reader_user;
            GRANT SELECT ON *.* TO reader;
            CREATE QUOTA q FOR INTERVAL 1 hour MAX queries = 1 TO reader;
            CREATE NAMED COLLECTION nc AS a = 'one', b = 'two-secret';
            CREATE NAMED COLLECTION only_secret AS a = 'four-secret';
            CREATE FUNCTION f AS x -> x;
            CREATE DATABASE db;
            CREATE TABLE db.t UUID '11111111-1111-4111-8111-111111111111' (id UInt64)
                ENGINE = ReplicatedMergeTree ORDER BY id;
            CREATE TABLE db.t2 UUID '11111111-1111-4111-8111-111111111112' (id UInt64)
                ENGINE = ReplicatedMergeTree ORDER BY id;
            CREATE TABLE db.queue (id UInt64) ENGINE = Null;
            CREATE VIEW db.v AS SELECT id FROM db.t;
            CREATE MATERIALIZED VIEW db.mv TO db.t2 AS SELECT id FROM db.t;
            CREATE TABLE db.d (id UInt64) ENGINE = Distributed(main, db, t);
            CREATE DICTIONARY db.dict (id UInt64) PRIMARY KEY id
                SOURCE(CLICKHOUSE(DB 'db' TABLE 't' USER 'default' PASSWORD 'dictionary-secret')) LAYOUT(FLAT()) LIFETIME(0);
            CREATE TABLE db.local (id UInt64) ENGINE = MergeTree ORDER BY id;
            CREATE TABLE db.logs (id UInt64) ENGINE = FileLog('/var/lib/clickhouse/user_files/', 'CSV');
            CREATE TABLE db.dropped (id UInt64) ENGINE = MergeTree ORDER BY id;
            INSERT INTO db.dropped VALUES (1)").await;
    }
    assert_eq!(drift(&cluster).await, [""; 0]);
    // An insert the target has not passed on when it goes down.
    let unsent = Query::new("INSERT INTO db.d SETTINGS distributed_foreground_insert = 0 VALUES (77)");
    cluster.run(&target, "SYSTEM STOP DISTRIBUTED SENDS db.d").await;
    cluster.execute(&target, &unsent).await.unwrap();

    cluster.stop(&target.name).await;
    assert!(copy(&cluster, &source, &target, Secrets::Send).await.is_err());
    cluster
        .script(
            &source,
            "
        CREATE TABLE db.new UUID '11111111-1111-4111-8111-111111111113' (id UInt64)
            ENGINE = ReplicatedMergeTree ORDER BY id;
        INSERT INTO db.new VALUES (1);
        ALTER TABLE db.t ADD COLUMN v UInt64 SETTINGS alter_sync = 1;
        ALTER TABLE db.t2 ADD COLUMN v UInt64 SETTINGS alter_sync = 1;
        CREATE OR REPLACE VIEW db.v AS SELECT id, v FROM db.t;
        ALTER TABLE db.mv MODIFY QUERY SELECT id, v FROM db.t;
        ALTER TABLE db.d ADD COLUMN v UInt64;
        CREATE OR REPLACE TABLE db.queue (id UInt64, v UInt64) ENGINE = Null;
        CREATE OR REPLACE DICTIONARY db.dict (id UInt64, v UInt64) PRIMARY KEY id
            SOURCE(CLICKHOUSE(DB 'db' TABLE 't' USER 'default' PASSWORD 'new-secret')) LAYOUT(FLAT()) LIFETIME(0);
        ALTER TABLE db.local ADD COLUMN v UInt64;
        DROP TABLE db.logs SYNC;
        CREATE TABLE db.logs (id UInt64, v UInt64) ENGINE = FileLog('/var/lib/clickhouse/user_files/', 'CSV');
        DROP TABLE db.dropped;
        CREATE OR REPLACE FUNCTION f AS x -> (x + 1);
        ALTER NAMED COLLECTION nc SET b = 'three-secret', c = 'four' DELETE a;
        ALTER NAMED COLLECTION only_secret SET a = 'five-secret';
        ALTER ROLE reader SETTINGS NONE;
        ALTER USER reader_user IDENTIFIED WITH sha256_password BY 'new-secret' HOST ANY DEFAULT ROLE NONE;
        REVOKE SELECT ON db.local FROM reader;
        CREATE QUOTA OR REPLACE q FOR INTERVAL 2 hour MAX queries = 2 TO reader",
        )
        .await;
    cluster.restart(&target.name).await;

    let ids = "SELECT toString(groupArray(id)) FROM (SELECT id FROM system.roles WHERE storage != 'users_xml'
        UNION ALL SELECT id FROM system.users WHERE storage != 'users_xml' ORDER BY id)";
    let before = cluster.value(&target, ids).await;
    let report = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    // The two things nobody may do for the operator, and the one thing that is only reported.
    let left: Vec<String> = report.left.iter().map(|left| left.key.to_string()).collect();
    assert_eq!(left, ["table db.local", "table db.logs"], "{report}");
    assert!(report.left[1].reason.contains("a new table could read again what the old one has read"), "{report}");
    let mut found = drift(&cluster).await;
    found.retain(|d| !d.starts_with("table db.local: differs") && !d.starts_with("table db.logs: differs"));
    assert_eq!(found, ["table db.dropped: missing on s01r1, exists on s01r2"]);
    assert_eq!(cluster.value(&target, "SELECT count() FROM db.dropped").await, "1");

    // Replaced, not dropped and created: whatever refers to them still finds them.
    assert_eq!(cluster.value(&target, ids).await, before);
    As(&cluster, "reader_user", "new-secret").query(&target, &Query::new("SELECT 1")).await.unwrap();
    // The row that waited in the old Distributed table is not lost.
    cluster.until(&source, "SELECT count() FROM db.t WHERE id = 77", "1").await;
    cluster.until(&target, "SELECT count() FROM db.new", "1").await;
    let value = "SELECT toString(groupArray(collection)) FROM (SELECT * FROM system.named_collections ORDER BY name)
        SETTINGS format_display_secrets_in_show_and_select = 1";
    assert_eq!(cluster.value(&target, value).await, cluster.value(&source, value).await);
    assert!(!format!("{report:?}").contains("-secret"), "{report:?}");

    // What the operator has to do is enough.
    cluster.run(&target, "ALTER TABLE db.local ADD COLUMN v UInt64").await;
    cluster.run(&target, "DROP TABLE db.logs SYNC").await;
    let made = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    assert!(made.is_complete() && made.applied.len() == 1, "{made}");
    let again = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    assert!(again.is_complete() && again.applied.is_empty(), "{again}");
}

/// A user who may not see everything gets a refusal, not a short list.
async fn a_partial_view_and_hidden_secrets_are_refused(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    for node in [&source, &target] {
        cluster
            .script(
                node,
                "
            CREATE USER half IDENTIFIED WITH plaintext_password BY 'pw';
            GRANT ALL ON *.* TO half;
            REVOKE ALL ON db.hidden FROM half;
            CREATE USER whole IDENTIFIED WITH plaintext_password BY 'pw';
            GRANT ALL ON *.* TO whole;
            REVOKE displaySecretsInShowAndSelect ON *.* FROM whole;
            CREATE DATABASE db",
            )
            .await;
    }
    cluster.run(&source, "CREATE TABLE db.hidden (id UInt64) ENGINE = MergeTree ORDER BY id").await;
    cluster.run(&source, "INSERT INTO db.hidden VALUES (1)").await;
    cluster.run(&source, "CREATE NAMED COLLECTION nc AS a = 'collection-secret'").await;

    let refused = |result: Result<Report, Error>| match result {
        Err(Error::Refused(refusals)) => refusals.iter().map(|r| format!("{}: {r}", r.rule)).collect::<String>(),
        other => panic!("{other:?}"),
    };
    let half = As(&cluster, "half", "pw");
    let refusals = match Inventory::read(&half, &source, Secrets::Avoid).await {
        Err(Error::Refused(refusals)) => refusals,
        other => panic!("{other:?}"),
    };
    assert_eq!(refusals[0].rule, "partial-view");
    assert!(refusals[0].fix.as_ref().unwrap().contains("SHOW TABLES"), "{refusals:?}");

    let whole = As(&cluster, "whole", "pw");
    let text = refused(copy(&whole, &source, &target, Secrets::Send).await);
    assert!(text.starts_with("secret-hidden") && text.contains("named collection nc"), "{text}");
    assert!(text.contains("GRANT displaySecretsInShowAndSelect"), "{text}");
    let text = refused(copy(&whole, &source, &target, Secrets::Avoid).await);
    assert!(text.starts_with("secret-in-transit"), "{text}");
    // The connection itself may refuse to carry a password.
    let remembers = Remembers(&cluster);
    let text = refused(copy(&remembers, &source, &target, Secrets::Send).await);
    assert!(text.contains("because this connection keeps a history of its commands"), "{text}");
    assert!(text.contains("named collection nc"), "{text}");
    // Nothing was changed before the refusal.
    let exists = "SELECT count() FROM system.tables WHERE database = 'db'";
    assert_eq!(cluster.value(&target, exists).await, "0");

    // That does not stop what has no password in it.
    let table = Key { kind: Kind::Table, database: Some("db".into()), name: "hidden".into() };
    let report = copy_only(&remembers, &source, &target, Secrets::Send, &[table].into()).await.unwrap();
    assert!(report.is_complete() && report.applied.len() == 1, "{report}");
    assert_eq!(report.rows_not_copied.len(), 1, "{report}");
    assert_eq!(cluster.value(&target, exists).await, "1");
    // Whether two hidden passwords are the same stays unknown without reading them, and that is said.
    let report = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    assert!(report.is_complete() && !report.to_string().contains("of named collection nc"), "{report}");
    let report = copy(&remembers, &source, &target, Secrets::Send).await.unwrap();
    assert!(report.is_complete() && report.applied.is_empty(), "{report}");
    assert!(report.to_string().contains("Not compared: the password or other hidden value of named collection nc"));
}

/// A new machine under the name of the old one, as after a replacement.
async fn a_new_machine_with_an_old_name_says_what_is_in_the_way(images: [&'static str; 2]) {
    const POLICY: &str =
        "<storage_configuration><policies><only_here><volumes><main><disk>default</disk></main></volumes>
        </only_here></policies></storage_configuration>";
    let nodes = [("01", "r1"), ("01", "r2")];
    let mut cluster = Cluster::with_config(images, &nodes, [("s01r1", POLICY)].into()).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster.script(&source, "
        CREATE DATABASE db;
        CREATE TABLE db.t (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/t', '{replica}') ORDER BY id;
        CREATE TABLE db.elsewhere (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS storage_policy = 'only_here';
        CREATE DATABASE rep ENGINE = Replicated('/clickhouse/databases/rep', '{shard}', '{replica}');
        CREATE TABLE rep.t (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
        INSERT INTO db.t VALUES (1);
        INSERT INTO rep.t VALUES (1)").await;
    let report = copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    // The one table whose disk the target does not have is reported, and stops nothing else.
    assert_eq!(report.left.len(), 1, "{report}");
    assert!(report.left[0].reason.contains("only_here"), "{report}");
    cluster.run(&source, "DROP TABLE db.elsewhere SYNC").await;

    // Dropped without SYNC, a table is still there for a while.
    cluster.run(&target, "DROP TABLE db.t").await;
    let report = copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    assert_eq!(report.left.len(), 1, "{report}");
    assert!(report.left[0].fix.as_ref().is_some_and(|fix| fix.contains("without SYNC")), "{report}");

    cluster.replace(&target).await;
    let report = copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    let left: Vec<String> = report.left.iter().map(|left| left.key.to_string()).collect();
    assert_eq!(left, ["database rep", "table db.t"], "{report}");
    for left in &report.left {
        assert!(left.fix.as_ref().is_some_and(|fix| fix.contains("DROP")), "{report}");
    }
    // Keeper gives up on the old machine when its session ends.
    cluster.until(&source, "SELECT toUInt64(active_replicas) FROM system.replicas WHERE database = 'db'", "1").await;
    let active = "SELECT is_active FROM system.clusters WHERE cluster = 'rep' AND database_replica_name = 'r2'";
    cluster.until(&source, active, "0").await;
    cluster.run(&source, "SYSTEM DROP DATABASE REPLICA 'r2' FROM SHARD '01' FROM DATABASE rep").await;
    cluster.run(&source, "SYSTEM DROP REPLICA 'r2'").await;
    let report = copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    assert!(report.is_complete(), "{report}");
    let proof = prove_complete(&cluster, &target, &[source], &LostParts::new(), Duration::from_secs(60)).await;
    assert!(proof.is_complete() && proof.tables.len() == 2, "{proof}");
}

/// What nodes keep in Keeper arrives by itself, if both are set up that way.
async fn objects_in_keeper_are_not_copied(images: [&'static str; 2]) {
    const IN_KEEPER: &str = "<user_directories><replicated><zookeeper_path>/clickhouse/access</zookeeper_path>
        </replicated></user_directories>
        <named_collections_storage><type>keeper</type><path>/clickhouse/collections</path></named_collections_storage>
        <user_defined_zookeeper_path>/clickhouse/functions</user_defined_zookeeper_path>";
    let nodes = [("01", "r1"), ("01", "r2"), ("01", "r3")];
    let cluster = Cluster::with_config(images, &nodes, [("s01r1", IN_KEEPER), ("s01r2", IN_KEEPER)].into()).await;
    let [source, same, other]: [Node; 3] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &source,
            "
        CREATE USER in_keeper IN replicated IDENTIFIED WITH sha256_password BY 'keeper-secret';
        CREATE ROLE by_hand IN local_directory;
        CREATE NAMED COLLECTION nc AS a = 'one';
        CREATE FUNCTION f AS x -> x;
        CREATE DATABASE rep ENGINE = Replicated('/clickhouse/databases/rep', '{shard}', '{replica}');
        CREATE TABLE rep.t_rep (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
        CREATE DATABASE db;
        CREATE TABLE db.t_local (id UInt64) ENGINE = Null",
        )
        .await;
    cluster.until(&same, "SELECT count() FROM system.users WHERE name = 'in_keeper'", "1").await;

    let inventory = Inventory::read(&cluster, &source, Secrets::Avoid).await.unwrap();
    let stored = |name: &str| inventory.objects.iter().find(|object| object.key.name == name).unwrap().stored;
    assert_eq!([stored("in_keeper"), stored("nc"), stored("t_rep")], [Stored::InKeeper; 3]);
    assert_eq!(
        [stored("by_hand"), stored("t_local"), stored("f")],
        [Stored::Locally, Stored::Locally, Stored::Unknown]
    );

    let report = copy(&cluster, &source, &same, Secrets::Avoid).await.unwrap();
    // The table comes with its database, and what is in Keeper is there already.
    let created: Vec<&str> = report.applied.iter().filter(|s| s.starts_with("CREATE")).map(String::as_str).collect();
    assert_eq!(created[0], "CREATE ROLE by_hand IN `local_directory`", "{report}");
    let created: Vec<Option<&str>> = created.iter().map(|s| s.split(' ').nth(2)).collect();
    assert_eq!(created, ["by_hand", "`db`", "`rep`", "db.t_local"].map(Some), "{report}");
    assert!(report.is_complete(), "{report}");
    cluster.until(&same, "SELECT count() FROM system.tables WHERE database = 'rep'", "1").await;
    // A user moved to local files would miss every later change.
    let report = copy(&cluster, &source, &other, Secrets::Send).await.unwrap();
    assert_eq!(report.left.len(), 1, "{report}");
    assert!(report.left[0].reason.contains("s01r3 has no such storage"), "{report}");
}

/// The statement in `… run X there …` or `… run X on s01r2`.
fn advice(fix: &str) -> &str {
    let from = fix.split_once("run ").unwrap().1;
    [" there", " on s01r2"].iter().filter_map(|end| from.split_once(end)).map(|(text, _)| text).min().unwrap()
}

/// The table changes places with a new one while clients insert, and when the run is killed.
async fn a_distributed_table_is_replaced_without_losing_a_row(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &source,
            "
        CREATE DATABASE db;
        CREATE TABLE db.t UUID '11111111-1111-4111-8111-111111111101' (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
        CREATE TABLE db.d (id UInt64) ENGINE = Distributed(main, db, t)",
        )
        .await;
    let copy_all = async || copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    assert!(copy_all().await.is_complete());
    let unsent = "SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0";
    let leftovers = "SELECT (SELECT count() FROM system.tables WHERE name LIKE '%.keephouse')
        + (SELECT count() FROM system.detached_tables)";

    // The table behind it gets the column too, and that change replicates.
    let change = async |column: &str| {
        cluster.run(&source, &format!("ALTER TABLE db.t ADD COLUMN {column} UInt64 SETTINGS alter_sync = 2")).await;
        cluster.run(&source, &format!("ALTER TABLE db.d ADD COLUMN {column} UInt64")).await;
    };

    // One INSERT that goes on for longer than everything else.
    change("a").await;
    let insert = format!(
        "INSERT INTO db.d (id) SELECT number FROM numbers(40) WHERE sleepEachRow(0.2) = 0
        {unsent}, max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1"
    );
    let insert = Query::new(insert).with_timeout(Duration::from_secs(60));
    let later = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        copy_all().await
    };
    let (inserted, report) = tokio::join!(cluster.execute(&target, &insert), later);
    inserted.unwrap();
    assert!(report.is_complete(), "{report}");
    cluster.until(&source, "SELECT uniqExact(id) FROM db.t", "40").await;
    assert_eq!(cluster.value(&target, leftovers).await, "0");

    // The run ends after each of the statements in turn, and the next one goes on from there.
    let mut kills = 0;
    for after in 1.. {
        change(&format!("b{after}")).await;
        cluster.run(&target, "SYSTEM STOP DISTRIBUTED SENDS db.d").await;
        cluster.run(&target, &format!("INSERT INTO db.d (id) {unsent} VALUES ({})", 1000 + after)).await;
        let dies = Dies::after(&cluster, &target, after);
        let result = copy(&dies, &source, &target, Secrets::Avoid).await;
        if dies.statements.load(Ordering::Relaxed) < after {
            assert!(result.unwrap().is_complete());
        } else {
            kills += 1;
            let Err(Error::Halted { refusals, .. }) = result else { panic!("{result:?}") };
            assert!(refusals[0].reason.contains(&format!("{} statements had run", after - 1)), "{refusals:?}");
            assert!(refusals[0].fix.as_ref().unwrap().contains("Run the same command again"), "{refusals:?}");
            assert_eq!(dies.in_vain.load(Ordering::Relaxed), 1);
            let report = copy_all().await;
            assert!(report.is_complete(), "after {after}: {report}");
        }
        assert_eq!(cluster.value(&target, leftovers).await, "0", "after {after}");
        cluster.until(&source, &format!("SELECT count() FROM db.t WHERE id = {}", 1000 + after), "1").await;
        if kills < after {
            break;
        }
    }
    assert_eq!(kills, 6);

    // A file that is damaged has rows that are nowhere else. Flushing says that all is well.
    change("c").await;
    cluster.run(&target, "SYSTEM STOP DISTRIBUTED SENDS db.d").await;
    cluster.run(&target, &format!("INSERT INTO db.d (id) SELECT number + 5000 FROM numbers(1000) {unsent}")).await;
    let files = "find /var/lib/clickhouse/store -name '*.bin' -path '*_replica*'";
    let damage = format!("for f in $({files}); do dd if=/dev/zero of=$f bs=1 seek=200 count=40 conv=notrunc; done");
    cluster.shell(&target, &damage).await;
    for _ in 0..2 {
        let report = copy_all().await;
        assert_eq!(report.left.len(), 1, "{report}");
        assert_eq!(report.left[0].key.name, "d.keephouse", "{report}");
        assert!(report.left[0].reason.contains("damaged files with rows it never sent"), "{report}");
        assert!(report.left[0].fix.as_ref().unwrap().contains("system.distribution_queue"), "{report}");
    }
    assert_eq!(cluster.shell(&target, &format!("{files} | wc -l")).await, "1");
    cluster.shell(&target, &format!("{files} -delete")).await;
    let report = copy_all().await;
    assert!(report.is_complete(), "{report}");
    assert_eq!(cluster.value(&target, leftovers).await, "0");
}

/// What somebody may do on a node that has been away.
async fn rights_follow_the_source(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &source,
            "
        CREATE DATABASE db;
        CREATE TABLE db.t (id UInt64) ENGINE = Null;
        CREATE TABLE db.t2 (id UInt64) ENGINE = Null;
        CREATE USER analyst NOT IDENTIFIED;
        GRANT SELECT ON *.* TO analyst;
        REVOKE SELECT ON pay.* FROM analyst;
        CREATE USER gone NOT IDENTIFIED;
        GRANT SELECT, INSERT ON db.* TO gone;
        CREATE USER less NOT IDENTIFIED;
        GRANT SELECT, INSERT ON db.* TO less WITH GRANT OPTION;
        CREATE ROW POLICY p ON db.t USING 1 TO less;
        CREATE MATERIALIZED VIEW db.mv TO db.t2 AS SELECT id FROM db.t;
        CREATE ROLE admin;
        CREATE USER admin NOT IDENTIFIED",
        )
        .await;
    let copy_all = async || copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    assert!(copy_all().await.is_complete());
    let same = async || cluster.value(&target, RIGHTS).await == cluster.value(&source, RIGHTS).await;
    assert!(same().await);

    // The REVOKE is never lifted, not even when the run ends right after the GRANT.
    cluster.run(&source, "GRANT INSERT ON *.* TO analyst").await;
    let dies = Dies::after(&cluster, &target, 1);
    assert!(matches!(copy(&dies, &source, &target, Secrets::Avoid).await, Err(Error::Halted { .. })));
    let may_read = "SELECT count() FROM system.grants WHERE user_name = 'analyst' AND is_partial_revoke";
    assert_eq!(cluster.value(&target, may_read).await, "1");
    assert!(copy_all().await.is_complete() && same().await);
    // What the source allows again is lifted.
    cluster.run(&source, "GRANT SELECT ON pay.* TO analyst").await;
    let report = copy_all().await;
    assert_eq!(report.applied, ["GRANT SELECT ON pay.* TO analyst"]);
    assert!(report.is_complete() && same().await, "{report}");
    // This one cannot be sent without lifting another. The operator chooses the moment.
    cluster.script(&source, "REVOKE SELECT ON pay.* FROM analyst").await;
    assert!(copy_all().await.is_complete());
    cluster
        .script(&source, "GRANT SELECT ON *.* TO analyst WITH GRANT OPTION; REVOKE SELECT ON pay.* FROM analyst")
        .await;
    let report = copy_all().await;
    assert!(report.applied.is_empty() && report.left.len() == 1, "{report}");
    let by_hand = report.left[0].fix.as_ref().unwrap();
    let by_hand = by_hand.split_once("run there ").unwrap().1.rsplit_once("; and then").unwrap().0;
    assert_eq!(cluster.value(&target, may_read).await, "1");
    cluster.script(&target, by_hand).await;
    assert!(copy_all().await.is_complete() && same().await);

    // Whatever was taken away on the source still works here, and that is not complete.
    cluster
        .script(
            &source,
            "
        DROP USER gone;
        REVOKE INSERT ON db.* FROM less;
        REVOKE GRANT OPTION FOR SELECT ON db.* FROM less;
        DROP ROW POLICY p ON db.t;
        DROP VIEW db.mv SYNC;
        DROP TABLE db.t2 SYNC",
        )
        .await;
    let report = copy_all().await;
    assert!(report.applied.is_empty() && !report.is_complete(), "{report}");
    assert_eq!(report.left.len(), 4, "{report}");
    let extra: Vec<String> = report.extra.iter().map(|extra| extra.key.to_string()).collect();
    assert_eq!(extra, ["table db.t2"], "{report}");
    for left in report.left.iter().chain(&report.extra) {
        cluster.script(&target, advice(left.fix.as_ref().unwrap())).await;
    }
    let report = copy_all().await;
    assert!(report.is_complete() && report.applied.is_empty() && report.extra.is_empty(), "{report}");
    assert!(same().await);

    // No statement reaches a role once a user has its name.
    cluster
        .script(
            &source,
            "ALTER USER admin RENAME TO other; GRANT SELECT ON db.* TO admin; ALTER USER other RENAME TO admin",
        )
        .await;
    let before = cluster.value(&target, RIGHTS).await;
    let report = copy_all().await;
    assert!(report.applied.is_empty() && report.left.len() == 1, "{report}");
    assert!(report.to_string().contains("role admin: its rights differ, and s01r2 has a user of the same name"));
    assert_eq!(cluster.value(&target, RIGHTS).await, before);
    let found = drift(&cluster).await;
    assert_eq!(found, ["GRANT SELECT ON db.* TO admin (the role): missing on s01r2, exists on s01r1"]);
    for node in [&source, &target] {
        cluster.run(node, "ALTER ROLE admin RENAME TO admins").await;
    }
    let report = copy_all().await;
    assert!(report.is_complete() && same().await, "{report}");
}

/// A role called like the user must not get the user's rights when the user cannot be created.
async fn a_user_that_cannot_be_created_gives_its_rights_to_nobody(images: [&'static str; 2]) {
    let nodes = [("01", "r1"), ("01", "r2")];
    let strict = [("s01r2", "<allow_no_password>0</allow_no_password>")];
    let cluster = Cluster::with_config(images, &nodes, strict.into()).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    for node in &cluster.nodes {
        cluster.script(node, "CREATE ROLE admin; CREATE ROLE other").await;
    }
    cluster
        .script(
            &source,
            "CREATE USER admin IDENTIFIED WITH no_password; GRANT ALL ON *.* TO admin; GRANT other TO admin",
        )
        .await;
    let report = copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    let left: Vec<String> = report.left.iter().map(|left| left.key.to_string()).collect();
    assert!(report.applied.is_empty() && left.contains(&"user admin".to_owned()), "{report}");
    assert!(report.to_string().contains("user admin could not be created, so it was not sent"), "{report}");
    let rights = "SELECT (SELECT count() FROM system.grants WHERE role_name = 'admin')
        + (SELECT count() FROM system.role_grants WHERE role_name = 'admin')";
    assert_eq!(cluster.value(&target, rights).await, "0");
}

/// Renaming does not replicate. Creating the table anew would clash with its own UUID.
async fn tables_that_were_renamed_are_found_again(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    cluster
        .script(
            &source,
            "
        CREATE DATABASE db;
        CREATE DATABASE moved;
        CREATE TABLE moved.inside (id UInt64) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE db.t UUID '11111111-1111-4111-8111-111111111102' (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;
        CREATE TABLE db.a (id UInt64) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE db.b (id UInt64) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE db.a_table (id UInt64) ENGINE = MergeTree ORDER BY id;
        CREATE MATERIALIZED VIEW db.mv UUID '11111111-1111-4111-8111-111111111150' ENGINE = ReplicatedMergeTree
            ORDER BY id AS SELECT id FROM db.b;
        CREATE DICTIONARY db.dict (id UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'db' TABLE 'a')) LAYOUT(FLAT()) LIFETIME(0);
        INSERT INTO db.t VALUES (1)",
        )
        .await;
    let copy_all = async || copy(&cluster, &source, &target, Secrets::Avoid).await.unwrap();
    assert!(copy_all().await.is_complete());
    cluster
        .script(
            &target,
            "INSERT INTO db.a VALUES (10); INSERT INTO db.b VALUES (20); INSERT INTO moved.inside VALUES (30)",
        )
        .await;
    cluster
        .script(
            &source,
            "
        RENAME TABLE db.t TO db.t_new, db.mv TO db.mv_new;
        RENAME DICTIONARY db.dict TO db.dict_new;
        EXCHANGE TABLES db.a AND db.b;
        RENAME DATABASE moved TO moved_new;
        DROP TABLE db.a_table SYNC;
        CREATE VIEW db.a_table AS SELECT 1 AS one",
        )
        .await;
    let report = copy_all().await;
    // A table with that name may have rows, so nobody but the operator removes it.
    assert_eq!(report.left.len(), 1, "{report}");
    assert!(report.left[0].reason.contains("s01r2 has a table with this name"), "{report}");
    assert!(report.applied.iter().all(|text| text.starts_with("RENAME") || text.starts_with("EXCHANGE")), "{report}");
    cluster.run(&target, advice(report.left[0].fix.as_ref().unwrap())).await;
    let report = copy_all().await;
    assert!(report.is_complete() && report.extra.is_empty(), "{report}");
    assert_eq!(drift(&cluster).await, [""; 0]);
    // The rows went with their tables.
    let rows = "SELECT toString(tuple((SELECT any(id) FROM db.a), (SELECT any(id) FROM db.b),
        (SELECT any(id) FROM moved_new.inside)))";
    assert_eq!(cluster.value(&target, rows).await, "(20,10,30)");
    cluster.run(&source, "INSERT INTO db.t_new VALUES (2)").await;
    cluster.until(&target, "SELECT count() FROM db.t_new", "2").await;
    cluster.run(&source, "INSERT INTO db.b VALUES (3)").await;
    cluster.until(&target, "SELECT count() FROM db.mv_new WHERE id = 3", "1").await;
}

/// The definitions look the same on both nodes, and only the secrets in them are not.
async fn a_secret_that_differs_is_noticed_in_every_place(images: [&'static str; 2]) {
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    for (node, secret) in [(&source, "one-secret"), (&target, "two-secret")] {
        let mut script = format!(
            "CREATE DATABASE db;
            CREATE DATABASE elsewhere ENGINE = PostgreSQL('nohost:5432', 'db', 'u', '{secret}');
            CREATE FUNCTION f AS (x) -> decrypt('aes-128-ecb', x, '{secret}-16byt');
            CREATE TABLE db.t (id UInt64) ENGINE = Null;
            CREATE VIEW db.v AS SELECT * FROM url('https://u:{secret}@nohost/x', 'CSV', 'a UInt64');
            CREATE ROW POLICY p ON db.t USING decrypt('aes-128-ecb', 'x', '{secret}-16byt') != '' TO default;"
        );
        if images == NEWEST {
            script.push_str(&format!(
                "CREATE HANDLER h URL '/h' AS SELECT * FROM remote('s01r1', system.one, 'default', '{secret}')"
            ));
        }
        cluster.script(node, &script).await;
    }
    let differing = async || {
        let mut found = Vec::new();
        for drift in diff(&inventories(&cluster).await).drift {
            assert!(matches!(drift.difference, Difference::HiddenValue { .. }), "{drift}");
            found.push(drift.key.to_string());
        }
        found
    };
    let mut expected = vec!["function f", "row policy db.p ON t", "database elsewhere", "view db.v"];
    if images == NEWEST {
        expected.push("handler h");
    }
    assert_eq!(differing().await, expected);
    let report = copy(&cluster, &source, &target, Secrets::Send).await.unwrap();
    let by_hand: Vec<&str> =
        expected.iter().copied().filter(|name| ["database elsewhere", "handler h"].contains(name)).collect();
    assert_eq!(report.left.iter().map(|left| left.key.to_string()).collect::<Vec<_>>(), by_hand, "{report}");
    assert_eq!(differing().await, by_hand);
    assert!(!format!("{report:?}").contains("-secret"), "{report:?}");
}

/// Nobody sees which setting an object with a password needs, so all that may be opened are.
async fn a_setting_that_may_not_be_changed_stops_no_copy(images: [&'static str; 2]) {
    const TIER: &str = "<allow_feature_tier>2</allow_feature_tier>";
    let cluster = Cluster::with_config(images, &[("01", "r1"), ("01", "r2")], [("s01r2", TIER)].into()).await;
    let [source, target]: [Node; 2] = cluster.nodes.clone().try_into().unwrap();
    for node in [&source, &target] {
        let users = "CREATE DATABASE db;
            CREATE USER ops IDENTIFIED WITH plaintext_password BY 'pw' SETTINGS allow_introspection_functions = 0 READONLY,
                allow_suspicious_codecs = 0 MAX 0;
            CREATE USER strict IDENTIFIED WITH plaintext_password BY 'pw'
                SETTINGS allow_suspicious_low_cardinality_types = 0 READONLY;
            GRANT ALL ON *.* TO ops, strict";
        cluster.script(node, users).await;
    }
    let table = "SET allow_suspicious_low_cardinality_types = 1;
        CREATE TABLE db.t (id LowCardinality(UInt64)) ENGINE = MySQL('nowhere:3306', 'd', 't', 'u', 'mysql-secret')";
    cluster.script(&source, table).await;
    let key = Key { kind: Kind::Table, database: Some("db".into()), name: "t".into() };
    let copy = async |user: &str| {
        let sql = As(&cluster, user, "pw");
        copy_only(&sql, &source, &target, Secrets::Send, &[key.clone()].into()).await.unwrap()
    };
    // This user may not open the one that it takes, and hears what the server said about the table.
    let report = copy("strict").await;
    assert!(
        report.left.len() == 1 && report.left[0].reason.contains("SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY"),
        "{report}"
    );
    assert!(!format!("{report:?}").contains("mysql-secret"), "{report:?}");
    let report = copy("ops").await;
    assert!(report.is_complete() && report.applied.len() == 1, "{report}");
    assert_eq!(cluster.value(&target, "SELECT count() FROM system.tables WHERE database = 'db'").await, "1");
}

on_every_version! {
    every_kind_of_object_reaches_an_empty_node
    a_setting_that_may_not_be_changed_stops_no_copy
    two_replica_sets_with_one_name_are_found
    shards_that_share_replica_names_are_kept_apart
    a_node_that_missed_ddl_is_repaired
    a_partial_view_and_hidden_secrets_are_refused
    a_new_machine_with_an_old_name_says_what_is_in_the_way
    a_distributed_table_is_replaced_without_losing_a_row
    rights_follow_the_source
    a_user_that_cannot_be_created_gives_its_rights_to_nobody
    tables_that_were_renamed_are_found_again
    a_secret_that_differs_is_noticed_in_every_place
    objects_in_keeper_are_not_copied
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_older_server_is_read_but_not_changed() {
    let images = ["clickhouse/clickhouse-server:25.8", "clickhouse/clickhouse-keeper:25.8"];
    let cluster = Cluster::start(images, &[("01", "r1"), ("01", "r2")]).await;
    cluster.run(&cluster.nodes[0], "CREATE ROLE only_there").await;
    let found = diff(&inventories(&cluster).await);
    assert_eq!(found.drift.len(), 1, "{found}");
    assert!(found.notes.iter().any(|note| note.contains("only 26.3 and newer are tested")), "{found}");
    let refused = copy(&cluster, &cluster.nodes[0], &cluster.nodes[1], Secrets::Avoid).await;
    let Err(Error::Refused(refusals)) = refused else { panic!("{refused:?}") };
    assert_eq!(refusals[0].rule, "old-server");
}
