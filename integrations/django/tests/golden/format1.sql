-- shop/0002_create, forwards
CREATE TABLE `shop_event`
(
    `at` DateTime,
    `sku` String,
    `n` UInt32,
    `note` Nullable(String)
)
ENGINE = MergeTree
ORDER BY (sku, at);

-- shop/0002_create, backwards
DROP TABLE `shop_event`;

-- shop/0003_add, forwards
ALTER TABLE `shop_event`
    ADD COLUMN `host` LowCardinality(String) DEFAULT 'web\'s' AFTER `at`,
    ADD COLUMN `id` UUID DEFAULT generateUUIDv4(),
    ADD COLUMN `day` Date MATERIALIZED toDate(at),
    ADD COLUMN `label` String ALIAS concat(sku, '-', toString(n));
ALTER TABLE `shop_event` MATERIALIZE COLUMN `id`;
-- rebuild
CREATE TABLE `shop_event`
(
    `at` DateTime,
    `host` LowCardinality(String) DEFAULT 'web\'s',
    `sku` String,
    `n` UInt32,
    `note` Nullable(String),
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at),
    `label` String ALIAS concat(sku, '-', toString(n)),
    INDEX `by_n` n TYPE minmax GRANULARITY 2,
    PROJECTION `by_day` (SELECT toDate(at), sum(n) GROUP BY toDate(at))
)
ENGINE = MergeTree
ORDER BY (sku, at)
SETTINGS index_granularity = 1024
COMMENT 'What people buy; it\'s all here';

-- shop/0003_add, backwards
-- rebuild
CREATE TABLE `shop_event`
(
    `at` DateTime,
    `sku` String,
    `n` UInt32,
    `note` Nullable(String),
    `host` LowCardinality(String) DEFAULT 'web\'s',
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at)
)
ENGINE = MergeTree
ORDER BY (sku, at);
ALTER TABLE `shop_event`
    DROP COLUMN `host`,
    DROP COLUMN `id`,
    DROP COLUMN `day`;

-- shop/0004_alter, forwards
ALTER TABLE `shop_event`
    DROP INDEX `by_n`,
    DROP PROJECTION `by_day`;
ALTER TABLE `shop_event` MODIFY COLUMN `host` REMOVE DEFAULT;
ALTER TABLE `shop_event`
    MODIFY COLUMN `at` CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN `sku` COMMENT 'stock keeping unit',
    MODIFY COLUMN `n` UInt64,
    MODIFY COLUMN `note` String DEFAULT 'none',
    MODIFY COLUMN `label` ALIAS concat(sku, '/', toString(n)),
    MODIFY TTL at + INTERVAL 20 YEAR;
ALTER TABLE `shop_event` MODIFY SETTING merge_with_ttl_timeout = 7200;
ALTER TABLE `shop_event` MODIFY COMMENT 'What people buy';
ALTER TABLE `shop_event`
    ADD INDEX `by_n` n TYPE minmax GRANULARITY 4,
    ADD PROJECTION `by_day` (SELECT toDate(at), sum(n) GROUP BY toDate(at));

-- shop/0004_alter, backwards
ALTER TABLE `shop_event`
    DROP INDEX `by_n`,
    DROP PROJECTION `by_day`;
ALTER TABLE `shop_event`
    MODIFY COLUMN `at` REMOVE CODEC,
    MODIFY COLUMN `sku` REMOVE COMMENT,
    MODIFY COLUMN `note` REMOVE DEFAULT;
ALTER TABLE `shop_event`
    MODIFY COLUMN `host` DEFAULT 'web\'s',
    MODIFY COLUMN `n` UInt32,
    MODIFY COLUMN `note` Nullable(String),
    MODIFY COLUMN `label` ALIAS concat(sku, '-', toString(n)),
    REMOVE TTL;
ALTER TABLE `shop_event` RESET SETTING merge_with_ttl_timeout;
ALTER TABLE `shop_event` MODIFY COMMENT 'What people buy; it\'s all here';
ALTER TABLE `shop_event`
    ADD INDEX `by_n` n TYPE minmax GRANULARITY 2,
    ADD PROJECTION `by_day` (SELECT toDate(at), sum(n) GROUP BY toDate(at));

-- shop/0005_view, forwards
CREATE TABLE `shop_daily`
(
    `day` Date,
    `n` UInt64
)
ENGINE = SummingMergeTree
ORDER BY day;
ALTER TABLE `shop_event` DROP PROJECTION `by_day`;
CREATE MATERIALIZED VIEW `shop_dailyview` TO `shop_daily` AS
SELECT toDate(at) AS day, sum(n) AS n FROM `shop_event` GROUP BY day;

-- shop/0005_view, backwards
DROP VIEW `shop_dailyview`;
ALTER TABLE `shop_event` ADD PROJECTION `by_day` (SELECT toDate(at), sum(n) GROUP BY toDate(at));
DROP TABLE `shop_daily`;

-- shop/0006_rename_column, forwards
DROP VIEW `shop_dailyview`;
ALTER TABLE `shop_event` RENAME COLUMN `n` TO `quantity`;
CREATE MATERIALIZED VIEW `shop_dailyview` TO `shop_daily` AS
SELECT toDate(at) AS day, sum(quantity) AS n FROM `shop_event` GROUP BY day;

-- shop/0006_rename_column, backwards
DROP VIEW `shop_dailyview`;
ALTER TABLE `shop_event` RENAME COLUMN `quantity` TO `n`;
CREATE MATERIALIZED VIEW `shop_dailyview` TO `shop_daily` AS
SELECT toDate(at) AS day, sum(n) AS n FROM `shop_event` GROUP BY day;

-- shop/0007_rename_table, forwards
DROP VIEW `shop_dailyview`;
RENAME TABLE `shop_event` TO `shop_sale`;
CREATE MATERIALIZED VIEW `shop_dailyview` TO `shop_daily` AS
SELECT toDate(at) AS day, sum(quantity) AS n FROM `shop_sale` GROUP BY day;

-- shop/0007_rename_table, backwards
DROP VIEW `shop_dailyview`;
RENAME TABLE `shop_sale` TO `shop_event`;
CREATE MATERIALIZED VIEW `shop_dailyview` TO `shop_daily` AS
SELECT toDate(at) AS day, sum(quantity) AS n FROM `shop_event` GROUP BY day;

-- shop/0008_sorting_key, forwards
ALTER TABLE `shop_sale` ADD COLUMN `version` UInt32;
-- rebuild
CREATE TABLE `shop_sale`
(
    `at` DateTime CODEC(Delta, ZSTD(1)),
    `host` LowCardinality(String),
    `sku` String COMMENT 'stock keeping unit',
    `quantity` UInt64,
    `note` String DEFAULT 'none',
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at),
    `label` String ALIAS concat(sku, '/', toString(quantity)),
    `version` UInt32,
    INDEX `by_n` quantity TYPE minmax GRANULARITY 4
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(at)
PRIMARY KEY (host, sku)
ORDER BY (host, sku, at, id)
TTL at + INTERVAL 20 YEAR
SETTINGS index_granularity = 1024, merge_with_ttl_timeout = 7200
COMMENT 'What people buy';

-- shop/0008_sorting_key, backwards
-- rebuild
CREATE TABLE `shop_sale`
(
    `at` DateTime CODEC(Delta, ZSTD(1)),
    `host` LowCardinality(String),
    `sku` String COMMENT 'stock keeping unit',
    `quantity` UInt64,
    `note` String DEFAULT 'none',
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at),
    `label` String ALIAS concat(sku, '/', toString(quantity)),
    `version` UInt32,
    INDEX `by_n` quantity TYPE minmax GRANULARITY 4
)
ENGINE = MergeTree
ORDER BY (sku, at)
TTL at + INTERVAL 20 YEAR
SETTINGS index_granularity = 1024, merge_with_ttl_timeout = 7200
COMMENT 'What people buy';
ALTER TABLE `shop_sale` DROP COLUMN `version`;

-- shop/0009_longer_key, forwards
ALTER TABLE `shop_sale`
    ADD COLUMN `region` String,
    MODIFY ORDER BY (host, sku, at, id, region);

-- shop/0009_longer_key, backwards
ALTER TABLE `shop_sale` MODIFY ORDER BY (host, sku, at, id);
ALTER TABLE `shop_sale` DROP COLUMN `region`;

-- shop/0010_view_query, forwards
ALTER TABLE `shop_sale`
    ADD COLUMN `price` Decimal(9, 2) DEFAULT 0,
    MODIFY COLUMN `label` MATERIALIZED concat(sku, '/', toString(quantity));
ALTER TABLE `shop_daily` ADD COLUMN `money` Decimal(38, 2);
ALTER TABLE `shop_dailyview` MODIFY QUERY
SELECT toDate(at) AS day, sum(quantity) AS n, sum(price * quantity) AS money FROM `shop_sale` GROUP BY day;
-- rebuild
CREATE TABLE `shop_sale`
(
    `at` DateTime CODEC(Delta, ZSTD(1)),
    `host` LowCardinality(String),
    `sku` String COMMENT 'stock keeping unit',
    `quantity` UInt64,
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at),
    `label` String MATERIALIZED concat(sku, '/', toString(quantity)),
    `version` UInt32,
    `region` String,
    `price` Decimal(9, 2) DEFAULT 0,
    `note` String DEFAULT 'none',
    INDEX `by_n` quantity TYPE minmax GRANULARITY 4
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(at)
PRIMARY KEY (host, sku)
ORDER BY (host, sku, at, id, region);
ALTER TABLE `shop_sale` DROP COLUMN `note`;

-- shop/0010_view_query, backwards
ALTER TABLE `shop_sale` ADD COLUMN `note` String DEFAULT 'none' AFTER `quantity`;
-- rebuild
CREATE TABLE `shop_sale`
(
    `at` DateTime CODEC(Delta, ZSTD(1)),
    `host` LowCardinality(String),
    `sku` String COMMENT 'stock keeping unit',
    `quantity` UInt64,
    `note` String DEFAULT 'none',
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at),
    `label` String MATERIALIZED concat(sku, '/', toString(quantity)),
    `version` UInt32,
    `region` String,
    `price` Decimal(9, 2) DEFAULT 0,
    INDEX `by_n` quantity TYPE minmax GRANULARITY 4
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(at)
PRIMARY KEY (host, sku)
ORDER BY (host, sku, at, id, region)
TTL at + INTERVAL 20 YEAR
SETTINGS index_granularity = 1024, merge_with_ttl_timeout = 7200
COMMENT 'What people buy';
ALTER TABLE `shop_dailyview` MODIFY QUERY
SELECT toDate(at) AS day, sum(quantity) AS n FROM `shop_sale` GROUP BY day;
ALTER TABLE `shop_daily` DROP COLUMN `money`;
ALTER TABLE `shop_sale` DROP COLUMN `label`;
ALTER TABLE `shop_sale` ADD COLUMN `label` String ALIAS concat(sku, '/', toString(quantity)) AFTER `day`;
ALTER TABLE `shop_sale` DROP COLUMN `price`;

-- shop/0011_second_view, forwards
DROP VIEW `shop_dailyview`;
CREATE TABLE `shop_bysku`
(
    `sku` String,
    `n` AggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree
ORDER BY sku;
RENAME TABLE `shop_sale` TO `sales`;
ALTER TABLE `sales` DROP INDEX `by_n`;
ALTER TABLE `sales` DROP COLUMN `label`;
ALTER TABLE `sales` ADD COLUMN `label` String ALIAS concat(sku, ':', toString(quantity)) AFTER `day`;
CREATE MATERIALIZED VIEW `shop_byskuview` TO `shop_bysku` AS
SELECT sku, sumState(quantity) AS n FROM `sales` GROUP BY sku;
DROP TABLE `shop_daily`;

-- shop/0011_second_view, backwards
CREATE TABLE `shop_daily`
(
    `day` Date,
    `n` UInt64,
    `money` Decimal(38, 2)
)
ENGINE = SummingMergeTree
ORDER BY day;
DROP VIEW `shop_byskuview`;
RENAME TABLE `sales` TO `shop_sale`;
ALTER TABLE `shop_sale` MODIFY COLUMN `label` MATERIALIZED concat(sku, '/', toString(quantity));
ALTER TABLE `shop_sale` ADD INDEX `by_n` quantity TYPE minmax GRANULARITY 4;
DROP TABLE `shop_bysku`;
CREATE MATERIALIZED VIEW `shop_dailyview` TO `shop_daily` AS
SELECT toDate(at) AS day, sum(quantity) AS n, sum(price * quantity) AS money FROM `shop_sale` GROUP BY day;

-- shop/0013_overtaken, forwards
CREATE TABLE `shop_ordercopy`
(
    `id` Int64,
    `sku` String,
    `price` Nullable(Decimal(9, 2)),
    `made` DateTime64(6, 'UTC'),
    `copied` DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(copied)
ORDER BY id;

-- shop/0013_overtaken, backwards
DROP TABLE `shop_ordercopy`;

-- shop/0014_key_type, forwards
-- rebuild
CREATE TABLE `sales`
(
    `at` DateTime CODEC(Delta, ZSTD(1)),
    `host` LowCardinality(String),
    `sku` String COMMENT 'stock keeping unit',
    `quantity` UInt64,
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at),
    `label` String ALIAS concat(sku, ':', toString(quantity)),
    `version` UInt32,
    `region` LowCardinality(String),
    `price` Decimal(9, 2) DEFAULT 0
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(at)
PRIMARY KEY (host, sku)
ORDER BY (host, sku, at, id, region);

-- shop/0014_key_type, backwards
-- rebuild
CREATE TABLE `sales`
(
    `at` DateTime CODEC(Delta, ZSTD(1)),
    `host` LowCardinality(String),
    `sku` String COMMENT 'stock keeping unit',
    `quantity` UInt64,
    `id` UUID DEFAULT generateUUIDv4(),
    `day` Date MATERIALIZED toDate(at),
    `label` String ALIAS concat(sku, ':', toString(quantity)),
    `version` UInt32,
    `region` String,
    `price` Decimal(9, 2) DEFAULT 0
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(at)
PRIMARY KEY (host, sku)
ORDER BY (host, sku, at, id, region);

-- shop/0015_by_hand, forwards
ALTER TABLE `sales` DROP COLUMN `price`;
ALTER TABLE `sales` ADD COLUMN `price` Float64;
OPTIMIZE TABLE sales;

-- shop/0015_by_hand, backwards
ALTER TABLE `sales` DROP COLUMN `price`;
ALTER TABLE `sales` ADD COLUMN `price` Decimal(9, 2) DEFAULT 0;
