-- ============================================================
-- 完整 DDL — market.duckdb
-- 可通过 db_init.py 或 duckdb CLI 执行
-- ============================================================

-- -------------------------------------------------------
-- 3.1 日线事实表
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_kline (
    trade_date  DATE    NOT NULL,   -- 交易日
    symbol      VARCHAR NOT NULL,   -- 标的代码（sh.600000 / sz.000001）
    period      VARCHAR NOT NULL,   -- K线周期（本仓固定 "1d"）
    adjust      VARCHAR NOT NULL,   -- 复权方式: "none" / "forward"
    open        DOUBLE,
    high        DOUBLE,
    low         DOUBLE,
    close       DOUBLE,
    volume      BIGINT,             -- 成交量（股）
    amount      DOUBLE,             -- 成交额（元）
    turnover    DOUBLE,             -- 换手率（%）
    -- 元数据
    created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    --
    PRIMARY KEY (symbol, trade_date, period, adjust)
);

-- -------------------------------------------------------
-- 3.2 标的维度表
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_instrument (
    symbol       VARCHAR PRIMARY KEY,   -- 代码
    name         VARCHAR,               -- 简称
    exchange     VARCHAR,               -- 交易所 sh/sz/bj
    type         VARCHAR,               -- stock / index
    industry     VARCHAR,               -- 申万一级行业
    list_date    DATE,                  -- 上市日期
    delist_date  DATE,                  -- 退市日期（NULL=上市中）
    is_active    BOOLEAN DEFAULT TRUE,
    updated_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- -------------------------------------------------------
-- 3.3 常用指数白名单
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_index_common (
    symbol       VARCHAR PRIMARY KEY,   -- sz.399001 等
    name         VARCHAR,               -- 深证成指
    category     VARCHAR,               -- 规模/行业/策略
    updated_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- -------------------------------------------------------
-- 3.4 同步状态表（每标的每 adjust 一条）
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS sync_state (
    symbol            VARCHAR NOT NULL,
    adjust            VARCHAR NOT NULL,   -- none / forward
    last_inc_sync     TIMESTAMP,          -- 最近一次增量同步完成时间
    last_full_sync    TIMESTAMP,          -- 最近一次全量同步完成时间
    first_kline_date  DATE,               -- 该标的首根K线日期
    last_kline_date   DATE,               -- 最后一根K线日期
    kline_count       INTEGER,            -- 本地已有K线条数
    PRIMARY KEY (symbol, adjust)
);

-- -------------------------------------------------------
-- 3.5 同步运行记录
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS sync_run (
    id           BIGINT PRIMARY KEY,      -- 自增
    run_type     VARCHAR NOT NULL,        -- incremental / full_rotation / dim_refresh
    status       VARCHAR NOT NULL,        -- started / success / failed
    started_at   TIMESTAMP NOT NULL,
    finished_at  TIMESTAMP,
    total_symbols INTEGER,
    success_count INTEGER,
    fail_count   INTEGER,
    failed_list  VARCHAR,                 -- 失败标的分号分隔列表（或 JSON）
    error_msg    VARCHAR,
    notes        VARCHAR                  -- 备注
);

CREATE SEQUENCE IF NOT EXISTS seq_sync_run_id;

-- -------------------------------------------------------
-- 3.6 聚合视图 — 周K线
-- -------------------------------------------------------
CREATE OR REPLACE VIEW v_kline_weekly AS
SELECT
    symbol,
    adjust,
    DATE_TRUNC('week', trade_date)::DATE                      AS week_start,
    MIN(trade_date)                                           AS first_trade_date,
    MAX(trade_date)                                           AS last_trade_date,
    FIRST(open  ORDER BY trade_date ASC)                      AS open,
    MAX(high)                                                 AS high,
    MIN(low)                                                  AS low,
    LAST(close ORDER BY trade_date ASC)                       AS close,
    SUM(volume)                                               AS volume,
    SUM(amount)                                               AS amount,
    COUNT(*)                                                  AS trading_days
FROM fact_kline
WHERE period = '1d'
GROUP BY symbol, adjust, DATE_TRUNC('week', trade_date);

-- -------------------------------------------------------
-- 3.7 聚合视图 — 月K线
-- -------------------------------------------------------
CREATE OR REPLACE VIEW v_kline_monthly AS
SELECT
    symbol,
    adjust,
    DATE_TRUNC('month', trade_date)::DATE                     AS month_start,
    FIRST(open  ORDER BY trade_date ASC)                      AS open,
    MAX(high)                                                 AS high,
    MIN(low)                                                  AS low,
    LAST(close ORDER BY trade_date ASC)                       AS close,
    SUM(volume)                                               AS volume,
    SUM(amount)                                               AS amount,
    COUNT(*)                                                  AS trading_days
FROM fact_kline
WHERE period = '1d'
GROUP BY symbol, adjust, DATE_TRUNC('month', trade_date);

-- -------------------------------------------------------
-- 3.8 聚合视图 — 年K线
-- -------------------------------------------------------
CREATE OR REPLACE VIEW v_kline_yearly AS
SELECT
    symbol,
    adjust,
    DATE_TRUNC('year', trade_date)::DATE                      AS year_start,
    FIRST(open  ORDER BY trade_date ASC)                      AS open,
    MAX(high)                                                 AS high,
    MIN(low)                                                  AS low,
    LAST(close ORDER BY trade_date ASC)                       AS close,
    SUM(volume)                                               AS volume,
    SUM(amount)                                               AS amount,
    COUNT(*)                                                  AS trading_days
FROM fact_kline
WHERE period = '1d'
GROUP BY symbol, adjust, DATE_TRUNC('year', trade_date);

-- -------------------------------------------------------
-- 3.9 索引
-- -------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_fact_date      ON fact_kline(trade_date);
CREATE INDEX IF NOT EXISTS idx_fact_symbol_dt ON fact_kline(symbol, trade_date);
CREATE INDEX IF NOT EXISTS idx_sync_last_full ON sync_state(last_full_sync);
