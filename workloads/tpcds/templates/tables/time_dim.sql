-- TPC-DS time_dim —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}time_dim (
    t_time_sk     BIGINT NOT NULL,
    t_time_id     CHAR(16) NOT NULL,
    t_time        BIGINT NOT NULL,
    t_hour        BIGINT,
    t_minute      BIGINT,
    t_second      BIGINT,
    t_am_pm       CHAR(2),
    t_shift       CHAR(20),
    t_sub_shift   CHAR(20),
    t_meal_time   CHAR(20),
    PRIMARY KEY (t_time_sk)
);
