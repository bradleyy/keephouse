-- Written by kh migrate make. The ids mean the products of the SQL database, so those come first.
-- requires: rustango:project:0001_initial

ALTER TABLE `page_view` ADD COLUMN `product_id` Nullable(Int64) AFTER `path`;

-- down

-- This deletes the values of `product_id`.
ALTER TABLE `page_view` DROP COLUMN `product_id`;
