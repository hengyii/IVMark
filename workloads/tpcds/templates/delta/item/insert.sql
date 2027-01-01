-- SCD 新版本行：区间用日期表达（切分列是 DATE）。
-- 每个版本自带独立代理键，因此追加不会撞 PRIMARY KEY。
INSERT INTO ${prefix}item
SELECT i_item_sk,
       i_item_id,
       i_rec_start_date,
       i_rec_end_date,
       i_item_desc,
       i_current_price,
       i_wholesale_cost,
       i_brand_id,
       i_brand,
       i_class_id,
       i_class,
       i_category_id,
       i_category,
       i_manufact_id,
       i_manufact,
       i_size,
       i_formulation,
       i_color,
       i_units,
       i_container,
       i_manager_id,
       i_product_name
FROM   ${source_prefix}item
WHERE  i_rec_start_date >  (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${prev_cutoff})
  AND  i_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${new_cutoff});
