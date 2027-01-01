-- TPC-DS web_page —— **全列**，列名/顺序/类型与源表逐列核对一致。
-- SCD 维表：按 wp_rec_start_date（DATE 类型）切分，每轮追加新版本并改属性列。
--
CREATE TABLE ${prefix}web_page (
    wp_web_page_sk        BIGINT NOT NULL,
    wp_web_page_id        CHAR(16) NOT NULL,
    wp_rec_start_date     DATE,
    wp_rec_end_date       DATE,
    wp_creation_date_sk   BIGINT,
    wp_access_date_sk     BIGINT,
    wp_autogen_flag       CHAR(1),
    wp_customer_sk        BIGINT,
    wp_url                VARCHAR(100),
    wp_type               CHAR(50),
    wp_char_count         BIGINT,
    wp_link_count         BIGINT,
    wp_image_count        BIGINT,
    wp_max_ad_count       BIGINT,
    PRIMARY KEY (wp_web_page_sk)
);
