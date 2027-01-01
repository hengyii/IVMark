-- 取 (prev_cutoff, new_cutoff] 区间：每行只被消费一次，因此数据会耗尽。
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
WHERE  cp_start_date_sk >  ${prev_cutoff}
  AND  cp_start_date_sk <= ${new_cutoff};
