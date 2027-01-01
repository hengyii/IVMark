-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}household_demographics
SELECT hd_demo_sk,
       hd_income_band_sk,
       hd_buy_potential,
       hd_dep_count,
       hd_vehicle_count
FROM   ${source_prefix}household_demographics;
