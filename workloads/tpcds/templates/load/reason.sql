-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}reason
SELECT r_reason_sk,
       r_reason_id,
       r_reason_desc
FROM   ${source_prefix}reason;
