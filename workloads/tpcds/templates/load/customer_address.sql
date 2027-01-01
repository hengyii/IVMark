-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}customer_address
SELECT ca_address_sk,
       ca_address_id,
       ca_street_number,
       ca_street_name,
       ca_street_type,
       ca_suite_number,
       ca_city,
       ca_county,
       ca_state,
       ca_zip,
       ca_country,
       ca_gmt_offset,
       ca_location_type
FROM   ${source_prefix}customer_address;
