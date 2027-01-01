-- TPC-DS warehouse —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}warehouse (
    w_warehouse_sk      BIGINT NOT NULL,
    w_warehouse_id      CHAR(16) NOT NULL,
    w_warehouse_name    VARCHAR(20),
    w_warehouse_sq_ft   BIGINT,
    w_street_number     CHAR(10),
    w_street_name       VARCHAR(60),
    w_street_type       CHAR(15),
    w_suite_number      CHAR(10),
    w_city              VARCHAR(60),
    w_county            VARCHAR(30),
    w_state             CHAR(2),
    w_zip               CHAR(10),
    w_country           VARCHAR(20),
    w_gmt_offset        DECIMAL(5,2),
    PRIMARY KEY (w_warehouse_sk)
);
