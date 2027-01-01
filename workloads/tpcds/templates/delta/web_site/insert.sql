-- SCD 新版本行：区间用日期表达（切分列是 DATE）。
-- 每个版本自带独立代理键，因此追加不会撞 PRIMARY KEY。
INSERT INTO ${prefix}web_site
SELECT web_site_sk,
       web_site_id,
       web_rec_start_date,
       web_rec_end_date,
       web_name,
       web_open_date_sk,
       web_close_date_sk,
       web_class,
       web_manager,
       web_mkt_id,
       web_mkt_class,
       web_mkt_desc,
       web_market_manager,
       web_company_id,
       web_company_name,
       web_street_number,
       web_street_name,
       web_street_type,
       web_suite_number,
       web_city,
       web_county,
       web_state,
       web_zip,
       web_country,
       web_gmt_offset,
       web_tax_percentage
FROM   ${source_prefix}web_site
WHERE  web_rec_start_date >  (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${prev_cutoff})
  AND  web_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${new_cutoff});
