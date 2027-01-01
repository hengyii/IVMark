-- SCD 维表：切分列是 DATE 而非 date_sk，须把 cutoff 换算成日期。
-- 用 MAX(d_date) 而非等值查找 —— cutoff 未必正好落在 date_dim 的某行上。
-- 读的是**源** date_dim，不依赖本地表，故不受 load/ 并行顺序影响。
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
WHERE  i_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${baseline_cutoff});
