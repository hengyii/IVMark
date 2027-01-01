-- 只装 baseline_cutoff 之前的数据。装全表就没有增量可切了。
INSERT INTO ${prefix}inventory
SELECT inv_date_sk,
       inv_item_sk,
       inv_warehouse_sk,
       inv_quantity_on_hand
FROM   ${source_prefix}inventory
WHERE  inv_date_sk IS NOT NULL
  AND  inv_date_sk <= ${baseline_cutoff};
