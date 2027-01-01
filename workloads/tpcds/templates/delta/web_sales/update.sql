-- 数量 +1，并把所有 ext_* / net_* 派生列按同比例重算。
-- 只改 quantity 不改金额会让派生列与数量自相矛盾，而正确性校验比的是
-- incr 与 full 两条链路，两边一样错 —— 校验发现不了。
UPDATE ${prefix}web_sales SET
       ws_ext_sales_price = ROUND(ws_ext_sales_price * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_ext_wholesale_cost = ROUND(ws_ext_wholesale_cost * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_ext_list_price = ROUND(ws_ext_list_price * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_ext_discount_amt = ROUND(ws_ext_discount_amt * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_ext_tax = ROUND(ws_ext_tax * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_ext_ship_cost = ROUND(ws_ext_ship_cost * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_coupon_amt = ROUND(ws_coupon_amt * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_net_paid = ROUND((ws_ext_sales_price - ws_coupon_amt) * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_net_paid_inc_tax = ROUND((ws_ext_sales_price - ws_coupon_amt + ws_ext_tax) * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_net_paid_inc_ship = ROUND((ws_ext_sales_price - ws_coupon_amt + ws_ext_ship_cost) * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_net_paid_inc_ship_tax = ROUND((ws_ext_sales_price - ws_coupon_amt + ws_ext_ship_cost + ws_ext_tax) * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_net_profit = ROUND((ws_ext_sales_price - ws_coupon_amt - ws_ext_wholesale_cost) * ((ws_quantity + 1.0) / ws_quantity), 2),
       ws_quantity = ws_quantity + 1
WHERE  ws_quantity IS NOT NULL AND ws_quantity > 0
  AND  ws_sold_date_sk <= ${prev_cutoff}
  AND  MOD(ABS(HASH(CONCAT(CAST(ws_order_number AS VARCHAR) , '_' , CAST(ws_item_sk AS VARCHAR) , '_${round}_upd'))), 10000) < ${update_rate} * 10000;
