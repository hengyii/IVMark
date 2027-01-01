-- SCD 维表：切分列是 DATE 而非 date_sk，须把 cutoff 换算成日期。
-- 用 MAX(d_date) 而非等值查找 —— cutoff 未必正好落在 date_dim 的某行上。
-- 读的是**源** date_dim，不依赖本地表，故不受 load/ 并行顺序影响。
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
WHERE  wp_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${baseline_cutoff});
