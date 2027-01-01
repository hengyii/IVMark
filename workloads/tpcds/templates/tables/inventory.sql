-- TPC-DS inventory —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 事实表：按 inv_date_sk 切分，每轮注入区间增量。
--
CREATE TABLE ${prefix}inventory (
    inv_date_sk            BIGINT NOT NULL,
    inv_item_sk            BIGINT NOT NULL,
    inv_warehouse_sk       BIGINT NOT NULL,
    inv_quantity_on_hand   BIGINT,
    PRIMARY KEY (inv_date_sk, inv_item_sk, inv_warehouse_sk)
);
