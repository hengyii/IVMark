-- TPC-DS promotion —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- 时态维表：按 p_start_date_sk 切分，每轮追加新生效的行。
--
CREATE TABLE ${prefix}promotion (
    p_promo_sk          BIGINT NOT NULL,
    p_promo_id          CHAR(16) NOT NULL,
    p_start_date_sk     BIGINT,
    p_end_date_sk       BIGINT,
    p_item_sk           BIGINT,
    p_cost              DECIMAL(15,2),
    p_response_target   BIGINT,
    p_promo_name        CHAR(50),
    p_channel_dmail     CHAR(1),
    p_channel_email     CHAR(1),
    p_channel_catalog   CHAR(1),
    p_channel_tv        CHAR(1),
    p_channel_radio     CHAR(1),
    p_channel_press     CHAR(1),
    p_channel_event     CHAR(1),
    p_channel_demo      CHAR(1),
    p_channel_details   VARCHAR(100),
    p_purpose           CHAR(15),
    p_discount_active   CHAR(1),
    PRIMARY KEY (p_promo_sk)
);
