-- Written by kh migrate make.
-- The ids come from the SQL database, so the products have to be there first.
-- requires: cot:shop:m_0001_initial

ALTER TABLE `page_view` ADD COLUMN `product_id` Nullable(Int64) AFTER `path`;

-- down

-- This deletes the values of `product_id`.
ALTER TABLE `page_view` DROP COLUMN `product_id`;
