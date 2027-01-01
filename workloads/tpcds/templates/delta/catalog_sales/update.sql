-- 数量 +1，并把所有 ext_* / net_* 派生列按同比例重算。
-- 只改 quantity 不改金额会让派生列与数量自相矛盾，而正确性校验比的是
-- incr 与 full 两条链路，两边一样错 —— 校验发现不了。
UPDATE ${prefix}catalog_sales SET
       cs_ext_sales_price = ROUND(cs_ext_sales_price * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_ext_wholesale_cost = ROUND(cs_ext_wholesale_cost * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_ext_list_price = ROUND(cs_ext_list_price * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_ext_discount_amt = ROUND(cs_ext_discount_amt * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_ext_tax = ROUND(cs_ext_tax * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_ext_ship_cost = ROUND(cs_ext_ship_cost * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_coupon_amt = ROUND(cs_coupon_amt * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_net_paid = ROUND((cs_ext_sales_price - cs_coupon_amt) * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_net_paid_inc_tax = ROUND((cs_ext_sales_price - cs_coupon_amt + cs_ext_tax) * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_net_paid_inc_ship = ROUND((cs_ext_sales_price - cs_coupon_amt + cs_ext_ship_cost) * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_net_paid_inc_ship_tax = ROUND((cs_ext_sales_price - cs_coupon_amt + cs_ext_ship_cost + cs_ext_tax) * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_net_profit = ROUND((cs_ext_sales_price - cs_coupon_amt - cs_ext_wholesale_cost) * ((cs_quantity + 1.0) / cs_quantity), 2),
       cs_quantity = cs_quantity + 1
WHERE  cs_quantity IS NOT NULL AND cs_quantity > 0
  AND  cs_sold_date_sk <= ${prev_cutoff}
  AND  MOD(ABS(HASH(CONCAT(CAST(cs_order_number AS VARCHAR) , '_' , CAST(cs_item_sk AS VARCHAR) , '_${round}_upd'))), 10000) < ${update_rate} * 10000;
