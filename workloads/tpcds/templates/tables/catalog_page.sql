-- TPC-DS catalog_page —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 时态维表：按 cp_start_date_sk 切分，每轮追加新生效的行。
--
CREATE TABLE ${prefix}catalog_page (
    cp_catalog_page_sk       BIGINT NOT NULL,
    cp_catalog_page_id       CHAR(16) NOT NULL,
    cp_start_date_sk         BIGINT,
    cp_end_date_sk           BIGINT,
    cp_department            VARCHAR(50),
    cp_catalog_number        BIGINT,
    cp_catalog_page_number   BIGINT,
    cp_description           VARCHAR(100),
    cp_type                  VARCHAR(100),
    PRIMARY KEY (cp_catalog_page_sk)
);
