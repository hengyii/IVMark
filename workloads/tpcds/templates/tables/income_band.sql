-- TPC-DS income_band —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}income_band (
    ib_income_band_sk   BIGINT NOT NULL,
    ib_lower_bound      BIGINT,
    ib_upper_bound      BIGINT,
    PRIMARY KEY (ib_income_band_sk)
);
