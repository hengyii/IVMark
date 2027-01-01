-- TPC-DS customer —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}customer (
    c_customer_sk            BIGINT NOT NULL,
    c_customer_id            CHAR(16) NOT NULL,
    c_current_cdemo_sk       BIGINT,
    c_current_hdemo_sk       BIGINT,
    c_current_addr_sk        BIGINT,
    c_first_shipto_date_sk   BIGINT,
    c_first_sales_date_sk    BIGINT,
    c_salutation             CHAR(10),
    c_first_name             CHAR(20),
    c_last_name              CHAR(30),
    c_preferred_cust_flag    CHAR(1),
    c_birth_day              BIGINT,
    c_birth_month            BIGINT,
    c_birth_year             BIGINT,
    c_birth_country          VARCHAR(20),
    c_login                  CHAR(13),
    c_email_address          CHAR(50),
    c_last_review_date       CHAR(10),
    PRIMARY KEY (c_customer_sk)
);
