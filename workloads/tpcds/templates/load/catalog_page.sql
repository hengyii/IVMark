-- 时态维表：只装 baseline_cutoff 之前生效的行，其余留给逐轮注入。
INSERT INTO ${prefix}catalog_page
SELECT cp_catalog_page_sk,
       cp_catalog_page_id,
       cp_start_date_sk,
       cp_end_date_sk,
       cp_department,
       cp_catalog_number,
       cp_catalog_page_number,
       cp_description,
       cp_type
FROM   ${source_prefix}catalog_page
WHERE  cp_start_date_sk <= ${baseline_cutoff};
