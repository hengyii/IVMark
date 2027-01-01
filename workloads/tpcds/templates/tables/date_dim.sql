-- TPC-DS date_dim —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 静态维表：全量装载，不参与时间轴切分，也不逐轮注入。
--
CREATE TABLE ${prefix}date_dim (
    d_date_sk             BIGINT NOT NULL,
    d_date_id             CHAR(16) NOT NULL,
    d_date                DATE NOT NULL,
    d_month_seq           BIGINT,
    d_week_seq            BIGINT,
    d_quarter_seq         BIGINT,
    d_year                BIGINT,
    d_dow                 BIGINT,
    d_moy                 BIGINT,
    d_dom                 BIGINT,
    d_qoy                 BIGINT,
    d_fy_year             BIGINT,
    d_fy_quarter_seq      BIGINT,
    d_fy_week_seq         BIGINT,
    d_day_name            CHAR(9),
    d_quarter_name        CHAR(6),
    d_holiday             CHAR(1),
    d_weekend             CHAR(1),
    d_following_holiday   CHAR(1),
    d_first_dom           BIGINT,
    d_last_dom            BIGINT,
    d_same_day_ly         BIGINT,
    d_same_day_lq         BIGINT,
    d_current_day         CHAR(1),
    d_current_week        CHAR(1),
    d_current_month       CHAR(1),
    d_current_quarter     CHAR(1),
    d_current_year        CHAR(1),
    PRIMARY KEY (d_date_sk)
);
