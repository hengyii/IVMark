-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}time_dim
SELECT t_time_sk,
       t_time_id,
       t_time,
       t_hour,
       t_minute,
       t_second,
       t_am_pm,
       t_shift,
       t_sub_shift,
       t_meal_time
FROM   ${source_prefix}time_dim;
