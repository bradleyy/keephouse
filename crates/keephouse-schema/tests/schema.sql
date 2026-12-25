-- Every kind of object. Some names sort in the wrong order on purpose, so that creating things
-- alphabetically fails.
CREATE FUNCTION add_tax AS (x) -> x * 1.2;
CREATE FUNCTION unlock AS (x) -> decrypt('aes-128-ecb', x, 'function-secret!');
CREATE NAMED COLLECTION nc_kafka AS kafka_broker_list = 'nobroker:9092', kafka_topic_list = 't',
    kafka_group_name = 'g', kafka_format = 'JSONEachRow', extra = 'collection-secret' NOT OVERRIDABLE;

CREATE ROLE a_role;
CREATE SETTINGS PROFILE a_profile SETTINGS max_threads = 2 TO a_role;
ALTER SETTINGS PROFILE a_profile SETTINGS max_threads = 2, max_memory_usage = 100000000 MIN 1 MAX 200000000;
-- The two refer to each other, so neither can be created whole before the other.
ALTER ROLE a_role SETTINGS PROFILE 'a_profile';
CREATE ROLE child_role SETTINGS max_threads = 3;
GRANT a_role TO child_role;
CREATE USER a_definer IDENTIFIED WITH sha256_password BY 'definer-secret' HOST IP '10.0.0.0/8', LOCAL
    DEFAULT ROLE a_role SETTINGS max_memory_usage = 1000000000 READONLY;
CREATE USER two_passwords IDENTIFIED WITH plaintext_password BY 'plain''\\secret', double_sha1_password BY 'sha1-secret'
    VALID UNTIL '2040-01-01' GRANTEES a_definer;
CREATE USER ssh_user IDENTIFIED WITH ssh_key
    BY KEY 'AAAAC3NzaC1lZDI1NTE5AAAAIHvJbvm8zC8QF5yZg1mRFDkZmnRQ3nLkzE7rZl1Dt5nL' TYPE 'ssh-ed25519';
CREATE USER `TO nobody` NOT IDENTIFIED;
CREATE USER `TO` NOT IDENTIFIED;
CREATE USER `line\nbreak` NOT IDENTIFIED;
GRANT SHOW, SELECT ON db1.src TO `TO`, `line\nbreak` WITH GRANT OPTION;
-- Once there is a user of the same name, a role gets no more rights.
CREATE ROLE admin;
GRANT SELECT ON *.* TO admin WITH GRANT OPTION;
GRANT a_role TO admin;
CREATE USER admin NOT IDENTIFIED;
GRANT INSERT ON *.* TO admin;
GRANT a_role TO a_definer;
GRANT SELECT(id), INSERT ON db1.src TO a_definer WITH GRANT OPTION;
-- Only this order gives this result.
GRANT SELECT ON *.* TO a_role;
REVOKE SELECT ON db1.* FROM a_role;
GRANT SELECT ON db1.a_target TO a_role;
GRANT SHOW ON *.* TO `TO nobody`;
CREATE ROW POLICY a_policy ON db1.src USING id < 1000000 TO a_role;
CREATE ROW POLICY `on ON all` ON db1.* USING 1 TO ALL;
CREATE ROW POLICY secret_policy ON db1.nothing USING decrypt('aes-128-ecb', 'x', 'policysecret-16b') != '' TO child_role;
CREATE QUOTA a_quota FOR INTERVAL 1 hour MAX queries = 1000 TO a_role;

CREATE DATABASE db1 ENGINE = Atomic COMMENT 'it''s a \\ database';
CREATE DATABASE empty_db ENGINE = Atomic;
CREATE DATABASE memory_db ENGINE = Memory;
CREATE DATABASE elsewhere ENGINE = PostgreSQL('nohost:5432', 'db', 'u', 'postgres-secret');
CREATE DATABASE rep ENGINE = Replicated('/clickhouse/databases/rep', '{shard}', '{replica}');

CREATE TABLE db1.src UUID '2a7a72e5-bfc8-4c00-bc3b-a114263cec9c'
    (id UInt64, v Float64, m Float64 MATERIALIZED add_tax(v)) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE TABLE db1.a_target UUID 'a680b93f-147c-4eb9-8397-b9a20b289319'
    (id UInt64, c UInt64) ENGINE = ReplicatedSummingMergeTree ORDER BY id;
CREATE MATERIALIZED VIEW db1.z_view UUID '02cc4ff0-e898-4b85-9089-3a7ded1c2ea0' (id UInt64, c UInt64)
    ENGINE = ReplicatedMergeTree ORDER BY id AS SELECT id, toUInt64(1) AS c FROM db1.src;
CREATE MATERIALIZED VIEW db1.a_view TO db1.a_target AS SELECT id, c FROM db1.z_view;
SET flatten_nested = 0;
CREATE TABLE db1.nested UUID 'd2a14203-a87a-4034-bd12-1356d93d3a20' (id UInt64, n Nested(a UInt8, b String))
    ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE TABLE db1.nested_local (id UInt64, n Nested(a UInt8, b String)) ENGINE = MergeTree ORDER BY id;
SET flatten_nested = 1, allow_suspicious_low_cardinality_types = 1, allow_suspicious_codecs = 1;
CREATE TABLE db1.odd_type UUID '6261a047-45a3-4343-9009-f51082a8e7b4'
    (id UInt64, x LowCardinality(UInt8), c UInt64 CODEC(Delta, Delta)) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE TABLE db1.z_join (k UInt64, w UInt64) ENGINE = Join(ANY, LEFT, k);
CREATE TABLE db1.a_uses_join UUID 'fb98bd2e-7d89-4fa2-9459-394ed6435038'
    (id UInt64, w UInt64 DEFAULT joinGet('db1.z_join', 'w', id)) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE VIEW db1.a_definer_view DEFINER = a_definer SQL SECURITY DEFINER AS SELECT count() AS n FROM db1.src;
CREATE VIEW db1.parameterized AS SELECT * FROM db1.src WHERE id = {x:UInt64};
CREATE TABLE db1.appended UUID '7634b0e2-63e4-4b01-9074-14461e0679ca' (id UInt64, h String)
    ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE MATERIALIZED VIEW db1.a_refreshed REFRESH EVERY 1 YEAR APPEND TO db1.appended
    AS SELECT toUInt64(1) AS id, hostName() AS h;
SET allow_experimental_kafka_offsets_storage_in_keeper = 1;
CREATE TABLE db1.kafka_in_keeper (id UInt64) ENGINE = Kafka('nobroker:9092', 't', 'g', 'JSONEachRow')
    SETTINGS kafka_keeper_path = '/clickhouse/kafka/{shard}/k', kafka_replica_name = 'r1';
CREATE MATERIALIZED VIEW db1.a_kafka_view TO db1.src AS SELECT id, toFloat64(1) AS v FROM db1.kafka_in_keeper;
CREATE MATERIALIZED VIEW db1.b_kafka_view TO db1.a_target AS SELECT id, toUInt64(1) AS c FROM db1.kafka_in_keeper;
CREATE TABLE db1.kafka_collection (ts DateTime, id UInt64, v Float64) ENGINE = Kafka(nc_kafka);
CREATE TABLE db1.kafka_password (id UInt64) ENGINE = Kafka SETTINGS kafka_broker_list = 'nobroker:9092',
    kafka_topic_list = 't2', kafka_group_name = 'g2', kafka_format = 'JSONEachRow',
    kafka_sasl_username = 'u', kafka_sasl_password = 'kafka-secret';
CREATE TABLE db1.explicit_path (a UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/db1/explicit_path', '{replica}') ORDER BY a;
CREATE TABLE db1.literal_names (a UInt64, version UInt64)
    ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/01/db1/literal', 'r1', version) ORDER BY a;
CREATE TABLE db1.a_distributed AS db1.src ENGINE = Distributed(main, db1, src, rand());
CREATE TABLE db1.a_buffer AS db1.explicit_path
    ENGINE = Buffer(db1, explicit_path, 1, 10, 100, 10, 100, 1000, 10000);
CREATE TABLE db1.countries UUID 'cdddbfd7-661b-48da-8a6c-02324e677d2e' (id UInt64, name String)
    ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE DICTIONARY db1.y_dictionary (id UInt64, name String) PRIMARY KEY id
    SOURCE(CLICKHOUSE(DB 'db1' TABLE 'countries' USER 'default' PASSWORD 'dictionary-secret'))
    LAYOUT(FLAT()) LIFETIME(MIN 5 MAX 10);
CREATE TABLE db1.a_uses_dictionary UUID '6ea7352c-a6a3-48d8-a75e-d887b695a098'
    (id UInt64, n String DEFAULT dictGet('db1.y_dictionary', 'name', id)) ENGINE = ReplicatedMergeTree ORDER BY id;
CREATE TABLE db1.nothing (a UInt64) ENGINE = Null;
-- ClickHouse hides only a part of these strings. The first one has a secret and needs a setting that is off.
CREATE TABLE db1.from_url (a LowCardinality(UInt64)) ENGINE = URL('https://some_user:url-secret@nohost/x', 'CSV');
CREATE TABLE db1.from_mongo (a UInt64) ENGINE = MongoDB('mongodb://some_user:mongo-secret@nohost:27017/db', 'c');
CREATE VIEW db1.over_url AS SELECT * FROM url('https://some_user:view-secret@nohost/x', 'CSV', 'a UInt64');
-- What a CREATE OR REPLACE is filling right now.
CREATE TABLE db1.`_tmp_replace_6f7a_1` (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE db1.merged AS db1.explicit_path ENGINE = Merge(db1, '^explicit');
CREATE TABLE db1.in_memory (a UInt64) ENGINE = Memory;
CREATE TABLE memory_db.t (a UInt64) ENGINE = Memory;
CREATE TABLE db1.`we``ird na\\me` UUID '8a9e2320-8d2a-407c-820c-f37aca7d583d' (`a b` UInt64)
    ENGINE = ReplicatedMergeTree ORDER BY `a b`;
CREATE TABLE rep.t (a UInt64) ENGINE = ReplicatedMergeTree ORDER BY a;
CREATE TABLE rep.local (a UInt64) ENGINE = MergeTree ORDER BY a;

CREATE RESOURCE an_io (WRITE DISK default, READ DISK default);
CREATE WORKLOAD z_all SETTINGS max_io_requests = 100 FOR an_io;
CREATE WORKLOAD a_child IN z_all;

INSERT INTO db1.src (id, v) SELECT number, number FROM numbers(1000);
INSERT INTO db1.nested_local (id) VALUES (1);
INSERT INTO db1.z_join VALUES (1, 2);
INSERT INTO db1.explicit_path VALUES (1), (2);
INSERT INTO rep.t VALUES (1);
