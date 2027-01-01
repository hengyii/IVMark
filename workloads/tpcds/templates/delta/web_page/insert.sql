-- SCD 新版本行：区间用日期表达（切分列是 DATE）。
-- 每个版本自带独立代理键，因此追加不会撞 PRIMARY KEY。
INSERT INTO ${prefix}web_page
SELECT wp_web_page_sk,
       wp_web_page_id,
       wp_rec_start_date,
       wp_rec_end_date,
       wp_creation_date_sk,
       wp_access_date_sk,
       wp_autogen_flag,
       wp_customer_sk,
       wp_url,
       wp_type,
       wp_char_count,
       wp_link_count,
       wp_image_count,
       wp_max_ad_count
FROM   ${source_prefix}web_page
WHERE  wp_rec_start_date >  (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${prev_cutoff})
  AND  wp_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${new_cutoff});
