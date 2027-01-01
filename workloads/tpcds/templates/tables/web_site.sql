-- TPC-DS web_site —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- SCD 维表：按 web_rec_start_date（DATE 类型）切分，每轮追加新版本并改属性列。
--
CREATE TABLE ${prefix}web_site (
    web_site_sk          BIGINT NOT NULL,
    web_site_id          CHAR(16) NOT NULL,
    web_rec_start_date   DATE,
    web_rec_end_date     DATE,
    web_name             VARCHAR(50),
    web_open_date_sk     BIGINT,
    web_close_date_sk    BIGINT,
    web_class            VARCHAR(50),
    web_manager          VARCHAR(40),
    web_mkt_id           BIGINT,
    web_mkt_class        VARCHAR(50),
    web_mkt_desc         VARCHAR(100),
    web_market_manager   VARCHAR(40),
    web_company_id       BIGINT,
    web_company_name     CHAR(50),
    web_street_number    CHAR(10),
    web_street_name      VARCHAR(60),
    web_street_type      CHAR(15),
    web_suite_number     CHAR(10),
    web_city             VARCHAR(60),
    web_county           VARCHAR(30),
    web_state            CHAR(2),
    web_zip              CHAR(10),
    web_country          VARCHAR(20),
    web_gmt_offset       DECIMAL(5,2),
    web_tax_percentage   DECIMAL(5,2),
    PRIMARY KEY (web_site_sk)
);
