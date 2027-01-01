-- TPC-DS reason —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}reason (
    r_reason_sk     BIGINT NOT NULL,
    r_reason_id     CHAR(16) NOT NULL,
    r_reason_desc   CHAR(100),
    PRIMARY KEY (r_reason_sk)
);
