-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}warehouse
SELECT w_warehouse_sk,
       w_warehouse_id,
       w_warehouse_name,
       w_warehouse_sq_ft,
       w_street_number,
       w_street_name,
       w_street_type,
       w_suite_number,
       w_city,
       w_county,
       w_state,
       w_zip,
       w_country,
       w_gmt_offset
FROM   ${source_prefix}warehouse;
