-- SCD 维表：切分列是 DATE 而非 date_sk，须把 cutoff 换算成日期。
-- 用 MAX(d_date) 而非等值查找 —— cutoff 未必正好落在 date_dim 的某行上。
-- 读的是**源** date_dim，不依赖本地表，故不受 load/ 并行顺序影响。
INSERT INTO ${prefix}call_center
SELECT cc_call_center_sk,
       cc_call_center_id,
       cc_rec_start_date,
       cc_rec_end_date,
       cc_closed_date_sk,
       cc_open_date_sk,
       cc_name,
       cc_class,
       cc_employees,
       cc_sq_ft,
       cc_hours,
       cc_manager,
       cc_mkt_id,
       cc_mkt_class,
       cc_mkt_desc,
       cc_market_manager,
       cc_division,
       cc_division_name,
       cc_company,
       cc_company_name,
       cc_street_number,
       cc_street_name,
       cc_street_type,
       cc_suite_number,
       cc_city,
       cc_county,
       cc_state,
       cc_zip,
       cc_country,
       cc_gmt_offset,
       cc_tax_percentage
FROM   ${source_prefix}call_center
WHERE  cc_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${baseline_cutoff});
