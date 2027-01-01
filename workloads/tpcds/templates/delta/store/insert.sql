-- SCD 新版本行：区间用日期表达（切分列是 DATE）。
-- 每个版本自带独立代理键，因此追加不会撞 PRIMARY KEY。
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
WHERE  s_rec_start_date >  (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${prev_cutoff})
  AND  s_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${new_cutoff});
