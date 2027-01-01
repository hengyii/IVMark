-- 取 (prev_cutoff, new_cutoff] 区间：每行只被消费一次，因此数据会耗尽。
INSERT INTO ${prefix}inventory
SELECT inv_date_sk,
       inv_item_sk,
       inv_warehouse_sk,
       inv_quantity_on_hand
FROM   ${source_prefix}inventory
WHERE  inv_date_sk >  ${prev_cutoff}
  AND  inv_date_sk <= ${new_cutoff};
