-- TPC-DS household_demographics —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}household_demographics (
    hd_demo_sk          BIGINT NOT NULL,
    hd_income_band_sk   BIGINT,
    hd_buy_potential    CHAR(15),
    hd_dep_count        BIGINT,
    hd_vehicle_count    BIGINT,
    PRIMARY KEY (hd_demo_sk)
);
