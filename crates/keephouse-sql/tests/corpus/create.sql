-- Tables
CREATE TABLE t (a Int8) ENGINE = Memory;
CREATE TABLE IF NOT EXISTS shop.events ON CLUSTER '{cluster}'
(
    `id` UUID DEFAULT generateUUIDv4(), -- it's; a comment
    ts DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    props Map(LowCardinality(String), String),
    kind Enum8('a;' = 1, 'b' = -2),
    INDEX by_kind kind TYPE bloom_filter(0.01) GRANULARITY 4,
    PROJECTION totals (SELECT kind, count() GROUP BY kind),
    CONSTRAINT positive CHECK toUnixTimestamp(ts) > 0
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', ts)
PARTITION BY toYYYYMM(ts) PRIMARY KEY (kind) ORDER BY (kind, ts) SAMPLE BY kind
TTL toDateTime(ts) + INTERVAL 30 DAY TO VOLUME 'cold', toDateTime(ts) + INTERVAL 1 YEAR DELETE WHERE kind = 'b'
SETTINGS index_granularity = 8192, storage_policy = 'tiered'
COMMENT 'one; two';
CREATE TABLE "my db"."odd ` name" ENGINE Log AS SELECT 1 AS engine;
CREATE OR REPLACE TABLE t AS shop.events;
REPLACE TABLE t (a Int8) ENGINE = Memory;
CREATE TABLE t AS shop.events ENGINE = Distributed('{cluster}', currentDatabase(), events, cityHash64(id));
CREATE TABLE t AS numbers(10);
CREATE TABLE t (a Int8, PRIMARY KEY a);
CREATE TABLE t (a Int8) ORDER BY a SETTINGS index_granularity = 1 AS SELECT 1 AS a;
CREATE TABLE t EMPTY AS SELECT 1 AS engine;
CREATE TABLE t CLONE AS shop.events;
CREATE TABLE t (a Int8) ENGINE = MergeTree ORDER BY a AS SELECT clone AS a FROM (SELECT 1 AS clone);
CREATE TABLE {table:Identifier} (a Int8) ENGINE = Memory;
CREATE TABLE {db:Identifier}.{table:Identifier} (a Int8) ENGINE = Memory;
CREATE TEMPORARY TABLE t (a Int8) ENGINE = Memory;
ATTACH TABLE t;
ATTACH TABLE shop.t UUID '00000000-0000-0000-0000-000000000001' (a Int8) ENGINE = Memory;
ATTACH TABLE t FROM '/data/t' (a Int8) ENGINE = File(CSV);
ATTACH TABLE t AS NOT REPLICATED;
create table T/**/on/**/cluster/**/C/**/(a Int8)engine=Memory;

-- Views
CREATE VIEW v AS SELECT 1;
CREATE OR REPLACE VIEW shop.v ON CLUSTER c AS SELECT * FROM t WHERE a = {a:Int8};
CREATE VIEW v DEFINER = 'ann@%' SQL SECURITY DEFINER AS SELECT 1;
CREATE MATERIALIZED VIEW v TO shop.t (a UInt64) AS SELECT sumState(x) AS a FROM src GROUP BY y;
CREATE MATERIALIZED VIEW IF NOT EXISTS v ENGINE = AggregatingMergeTree ORDER BY a POPULATE AS SELECT 1 AS a;
CREATE MATERIALIZED VIEW v TO engine AS SELECT 1 AS a;
CREATE MATERIALIZED VIEW v REFRESH EVERY 1 HOUR OFFSET 5 MINUTE RANDOMIZE FOR 10 MINUTE DEPENDS ON shop.engine, u APPEND TO t AS SELECT 1 AS a;
CREATE MATERIALIZED VIEW v REFRESH AFTER 1 DAY ENGINE = Memory AS SELECT 1 AS a;
ATTACH MATERIALIZED VIEW v UUID '00000000-0000-0000-0000-000000000001' TO INNER UUID '00000000-0000-0000-0000-000000000002' (a Int8) ENGINE = Memory AS SELECT 1 AS a;
CREATE TEMPORARY VIEW v AS SELECT 1;

-- Databases, dictionaries and functions
CREATE DATABASE shop;
CREATE DATABASE IF NOT EXISTS shop ON CLUSTER c ENGINE = Replicated('/clickhouse/databases/{uuid}', '{shard}', '{replica}') COMMENT 'x';
ATTACH DATABASE shop ENGINE = Atomic;
CREATE DICTIONARY d (id UInt64, name String DEFAULT '?;' EXPRESSION upper(name) HIERARCHICAL)
PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT 1; -- not a split' DB 'x')) LAYOUT(COMPLEX_KEY_HASHED(SHARDS 4)) LIFETIME(MIN 300 MAX 360);
CREATE OR REPLACE DICTIONARY shop.d ON CLUSTER c (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(1);
CREATE FUNCTION f AS (x, y) -> x || ';' || y;
CREATE OR REPLACE FUNCTION f ON CLUSTER c AS x -> x + 1;
CREATE NAMED COLLECTION n AS url = 'https://x/;', secret = 'a;b' NOT OVERRIDABLE;
CREATE NAMED COLLECTION IF NOT EXISTS n ON CLUSTER c AS a = 1;

-- Indexes: the server turns these into an ALTER TABLE
CREATE INDEX i ON shop.t (a) TYPE minmax GRANULARITY 1;
CREATE INDEX IF NOT EXISTS i ON t ON CLUSTER c (a) TYPE minmax;

CREATE WORKLOAD w IN parent SETTINGS max_requests = 100;
CREATE RESOURCE r (READ DISK s3, WRITE DISK s3);
CREATE TABLE a AS from.t ENGINE = Memory;
