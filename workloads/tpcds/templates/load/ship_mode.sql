-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}ship_mode
SELECT sm_ship_mode_sk,
       sm_ship_mode_id,
       sm_type,
       sm_code,
       sm_carrier,
       sm_contract
FROM   ${source_prefix}ship_mode;
