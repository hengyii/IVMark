-- TPC-DS customer_demographics —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}customer_demographics (
    cd_demo_sk              BIGINT NOT NULL,
    cd_gender               CHAR(1),
    cd_marital_status       CHAR(1),
    cd_education_status     CHAR(20),
    cd_purchase_estimate    BIGINT,
    cd_credit_rating        CHAR(10),
    cd_dep_count            BIGINT,
    cd_dep_employed_count   BIGINT,
    cd_dep_college_count    BIGINT,
    PRIMARY KEY (cd_demo_sk)
);
