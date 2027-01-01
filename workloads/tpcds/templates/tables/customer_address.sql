-- TPC-DS customer_address —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}customer_address (
    ca_address_sk      BIGINT NOT NULL,
    ca_address_id      CHAR(16) NOT NULL,
    ca_street_number   CHAR(10),
    ca_street_name     VARCHAR(60),
    ca_street_type     CHAR(15),
    ca_suite_number    CHAR(10),
    ca_city            VARCHAR(60),
    ca_county          VARCHAR(30),
    ca_state           CHAR(2),
    ca_zip             CHAR(10),
    ca_country         VARCHAR(20),
    ca_gmt_offset      DECIMAL(5,2),
    ca_location_type   CHAR(20),
    PRIMARY KEY (ca_address_sk)
);
