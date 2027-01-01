-- 数量 +1，并把所有 ext_* / net_* 派生列按同比例重算。
-- 只改 quantity 不改金额会让派生列与数量自相矛盾，而正确性校验比的是
-- incr 与 full 两条链路，两边一样错 —— 校验发现不了。
UPDATE ${prefix}store_sales SET
       ss_ext_sales_price = ROUND(ss_ext_sales_price * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_ext_wholesale_cost = ROUND(ss_ext_wholesale_cost * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_ext_list_price = ROUND(ss_ext_list_price * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_ext_discount_amt = ROUND(ss_ext_discount_amt * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_ext_tax = ROUND(ss_ext_tax * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_coupon_amt = ROUND(ss_coupon_amt * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_net_paid = ROUND((ss_ext_sales_price - ss_coupon_amt) * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_net_paid_inc_tax = ROUND((ss_ext_sales_price - ss_coupon_amt + ss_ext_tax) * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_net_profit = ROUND((ss_ext_sales_price - ss_coupon_amt - ss_ext_wholesale_cost) * ((ss_quantity + 1.0) / ss_quantity), 2),
       ss_quantity = ss_quantity + 1
WHERE  ss_quantity IS NOT NULL AND ss_quantity > 0
  AND  ss_sold_date_sk <= ${prev_cutoff}
  AND  MOD(ABS(HASH(CONCAT(CAST(ss_ticket_number AS VARCHAR) , '_' , CAST(ss_item_sk AS VARCHAR) , '_${round}_upd'))), 10000) < ${update_rate} * 10000;
