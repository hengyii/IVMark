-- TPC-DS item —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- SCD 维表：按 i_rec_start_date（DATE 类型）切分，每轮追加新版本并改属性列。
--
CREATE TABLE ${prefix}item (
    i_item_sk          BIGINT NOT NULL,
    i_item_id          CHAR(16) NOT NULL,
    i_rec_start_date   DATE,
    i_rec_end_date     DATE,
    i_item_desc        VARCHAR(200),
    i_current_price    DECIMAL(7,2),
    i_wholesale_cost   DECIMAL(7,2),
    i_brand_id         BIGINT,
    i_brand            CHAR(50),
    i_class_id         BIGINT,
    i_class            CHAR(50),
    i_category_id      BIGINT,
    i_category         CHAR(50),
    i_manufact_id      BIGINT,
    i_manufact         CHAR(50),
    i_size             CHAR(20),
    i_formulation      CHAR(20),
    i_color            CHAR(20),
    i_units            CHAR(10),
    i_container        CHAR(10),
    i_manager_id       BIGINT,
    i_product_name     CHAR(50),
    PRIMARY KEY (i_item_sk)
);
