-- Written by kh migrate make.

CREATE TABLE `page_view`
(
    `id` UUID,
    `path` String,
    `at` DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(at)
ORDER BY (path, at)
TTL at + INTERVAL 90 DAY;

-- down

-- This deletes every row of the table.
DROP TABLE `page_view`;
