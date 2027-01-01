-- SCD 维表：切分列是 DATE 而非 date_sk，须把 cutoff 换算成日期。
-- 用 MAX(d_date) 而非等值查找 —— cutoff 未必正好落在 date_dim 的某行上。
-- 读的是**源** date_dim，不依赖本地表，故不受 load/ 并行顺序影响。
INSERT INTO ${prefix}store
SELECT s_store_sk,
       s_store_id,
       s_rec_start_date,
       s_rec_end_date,
       s_closed_date_sk,
       s_store_name,
       s_number_employees,
       s_floor_space,
       s_hours,
       s_manager,
       s_market_id,
       s_geography_class,
       s_market_desc,
       s_market_manager,
       s_division_id,
       s_division_name,
       s_company_id,
       s_company_name,
       s_street_number,
       s_street_name,
       s_street_type,
       s_suite_number,
       s_city,
       s_county,
       s_state,
       s_zip,
       s_country,
       s_gmt_offset,
       s_tax_precentage
FROM   ${source_prefix}store
WHERE  s_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${baseline_cutoff});
