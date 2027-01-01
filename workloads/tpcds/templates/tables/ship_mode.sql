-- TPC-DS ship_mode —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}ship_mode (
    sm_ship_mode_sk   BIGINT NOT NULL,
    sm_ship_mode_id   CHAR(16) NOT NULL,
    sm_type           CHAR(30),
    sm_code           CHAR(10),
    sm_carrier        CHAR(20),
    sm_contract       CHAR(20),
    PRIMARY KEY (sm_ship_mode_sk)
);
