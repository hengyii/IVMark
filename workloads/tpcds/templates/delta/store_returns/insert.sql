-- 取 (prev_cutoff, new_cutoff] 区间：每行只被消费一次，因此数据会耗尽。
INSERT INTO ${prefix}store_returns
SELECT sr_returned_date_sk,
       sr_return_time_sk,
       sr_item_sk,
       sr_customer_sk,
       sr_cdemo_sk,
       sr_hdemo_sk,
       sr_addr_sk,
       sr_store_sk,
       sr_reason_sk,
       sr_ticket_number,
       sr_return_quantity,
       sr_return_amt,
       sr_return_tax,
       sr_return_amt_inc_tax,
       sr_fee,
       sr_return_ship_cost,
       sr_refunded_cash,
       sr_reversed_charge,
       sr_store_credit,
       sr_net_loss
FROM   ${source_prefix}store_returns
WHERE  sr_returned_date_sk >  ${prev_cutoff}
  AND  sr_returned_date_sk <= ${new_cutoff};
