-- 删除顺序约束：**returns 必须早于对应的 sales**，否则退货行会指向已不存在
-- 的销售行。incremental 策略按 delta/ 下的目录名字母序串行遍历，
-- catalog_returns < catalog_sales、store_returns < store_sales、
-- web_returns < web_sales（'r' < 's'）恰好满足。
--
-- 这是巧合而非机制保证：改目录名会静默破坏参照完整性，且不会报错 ——
-- 两条链路读同一份基表，会一起算错，正确性校验也看不出来。
DELETE FROM ${prefix}catalog_returns
WHERE  cr_returned_date_sk <= ${prev_cutoff}
  AND  MOD(ABS(HASH(CONCAT(CAST(cr_order_number AS VARCHAR) , '_' , CAST(cr_item_sk AS VARCHAR) , '_${round}_del'))), 10000) < ${delete_rate} * 10000;
