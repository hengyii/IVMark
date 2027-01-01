-- SCD 属性漂移：随机挑一批既有行改一个属性列，制造维度侧的 UPDATE 流量。
--
-- 桶数取 10000 而非 100：1% delta + C-etl 档位下 rate 约 1e-3，
-- 100 桶会把它截断成 0，一行都匹配不到而且不报错。
--
-- 注意本文件受 ${update_rate} 门控而非 ${scd_update_rate}：框架按 op 名取
-- 速率，C-append(U=0) 档位下整个文件会被跳过，维度侧就没有 UPDATE 流量。
UPDATE ${prefix}item SET i_current_price = ROUND(i_current_price * (1.0 + (MOD(ABS(HASH(CONCAT(CAST(i_item_sk AS VARCHAR), '_${round}_price'))), 10)) / 100.0), 2)
WHERE  i_rec_start_date <= (SELECT MAX(d_date) FROM ${source_prefix}date_dim WHERE d_date_sk <= ${prev_cutoff})
  AND  MOD(ABS(HASH(CONCAT(CAST(i_item_sk AS VARCHAR) , '_${round}_scd_upd'))), 10000) < ${scd_update_rate} * 10000;
