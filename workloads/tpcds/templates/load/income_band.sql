-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}income_band
SELECT ib_income_band_sk,
       ib_lower_bound,
       ib_upper_bound
FROM   ${source_prefix}income_band;
