-- 静态维表：全量装载，不切时间轴。
-- 维表不随轮次变化；切了只会让事实表 join 不到维度行。
INSERT INTO ${prefix}customer_demographics
SELECT cd_demo_sk,
       cd_gender,
       cd_marital_status,
       cd_education_status,
       cd_purchase_estimate,
       cd_credit_rating,
       cd_dep_count,
       cd_dep_employed_count,
       cd_dep_college_count
FROM   ${source_prefix}customer_demographics;
