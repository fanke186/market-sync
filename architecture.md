# 本地行情仓架构设计

> 从 TickFlow 拉取 A 股全市场 K 线数据，落地 DuckDB 本地仓。

---

## 1. 目录结构

```
~/data/market-sync/
├── architecture.md          # 本文档
├── config.yaml              # 配置文件（DB路径、调度参数等）
├── scripts/
│   ├── db_init.py           # 建表初始化
│   ├── sync_daily.py        # 每日增量 + 轮转全量同步（主力脚本）
│   ├── sync_utils.py        # 公共工具：TickFlow 客户端封装、MERGE INTO 模板
│   ├── dim_maintain.py      # 维度表维护：instrument / index 白名单刷新
│   └── aggregate_derived.py # 从日线聚合周/月/年K线
├── sql/
│   └── ddl.sql              # 完整建表 SQL（副本，方便直接 DuckDB CLI 执行）
├── logs/                    # 运行日志（按日期滚动）
└── .cron/
    └── crontab              # cron 配置片段
```

---

## 2. 各脚本职责与接口

### 2.1 `scripts/db_init.py` — 建表初始化

**职责**: 首次部署或迁移时执行，创建 DuckDB 全部表/索引。

```
入口: python scripts/db_init.py [--force]
行为:
  1. CREATE TABLE IF NOT EXISTS 所有表
  2. 创建视图 v_kline_weekly / v_kline_monthly / v_kline_yearly
  3. --force 时 DROP 重建
```

### 2.2 `scripts/sync_daily.py` — 主力同步脚本

**职责**: 每日 18:00 cron 触发的唯一入口。执行两阶段同步。

```
入口: python scripts/sync_daily.py [--date YYYY-MM-DD]

阶段 A - 增量同步（全标的 30 天）:
  for instrument in all_active_instruments:
      fetch CN_Equity_A, 1d/none,    last 30 calendar days
      fetch CN_Equity_A, 1d/forward, last 30 calendar days
      MERGE INTO fact_kline

阶段 B - 轮转全历史刷新（200 只/天）:
  read sync_state 找出 least_recently_synced 的 200 只
  for each:
      fetch CN_Equity_A, 1d/none,    full history (2010-01-01 to today)
      fetch CN_Equity_A, 1d/forward, full history
      MERGE INTO fact_kline
      UPDATE sync_state.last_full_sync = now()

阶段 C - 聚合视图刷新:
  调用 aggregate_derived.py 刷新 v_kline_weekly / monthly / yearly

阶段 D - 维度维护:
  调用 dim_maintain.py 刷新 dim_instrument / dim_index_common

输出: sync_run 记录
```

### 2.3 `scripts/sync_utils.py` — 公共工具

**职责**: 封装可复用的 TickFlow 调用、DuckDB 操作。

```
核心函数:
  get_tf_client() -> TickFlowClient
      # 从环境变量/ config 读取 API key，返回已认证的 client

  fetch_kline_daily(client, symbols: list[str], adjust: str, start: str, end: str) -> DataFrame
      # 调用 client.equity.kline()，period 硬编码为 "1d"
      # 返回标准化 DataFrame，列: [trade_date, symbol, open, high, low, close, volume, amount, adjust, period]

  merge_into_fact(conn, df: DataFrame):
      # 执行 MERGE INTO fact_kline

  get_active_symbols(conn) -> list[str]:
      # 从 dim_instrument 获取当前上市标的列表

  get_rotation_batch(conn, batch_size=200) -> list[str]:
      # 从 sync_state 获取待全量刷新标的，按 last_full_sync 升序
```

### 2.4 `scripts/dim_maintain.py` — 维度表维护

**职责**: 刷新标的维度和指数白名单。

```
入口: python scripts/dim_maintain.py

行为:
  1. 调用 TickFlow 获取 CN_Equity_A 全量 instrument 元数据
  2. MERGE INTO dim_instrument（insert/update 名称、上市状态、行业等）
  3. 硬编码/配置文件读取常用指数白名单，同步到 dim_index_common
```

### 2.5 `scripts/aggregate_derived.py` — 聚合K线

**职责**: 从日线派生周/月/年 K 线视图。

```
入口: python scripts/aggregate_derived.py

行为:
  创建/替换 DuckDB VIEW:
    v_kline_weekly  — GROUP BY symbol, year_week, adjust
    v_kline_monthly — GROUP BY symbol, year_month, adjust
    v_kline_yearly  — GROUP BY symbol, year, adjust
```

---

## 3. DuckDB 完整建表 SQL

```sql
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
-- DuckDB 的 date_trunc 配合 week 可直接得到周一日期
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
```

---

## 4. 数据流图

```
                            ┌─────────────────────────┐
                            │     TickFlow Cloud       │
                            │  (CN_Equity_A + Index)   │
                            └────────────┬────────────┘
                                         │ Python SDK
                                         │ `client.equity.kline()`
                                         ▼
┌──────────────────────────────────────────────────────────────────┐
│                       sync_daily.py (cron 18:00)                  │
│                                                                   │
│  ┌──────────────────────┐    ┌───────────────────────────────┐   │
│  │   阶段 A: 增量同步     │    │    阶段 B: 轮转全量刷新        │   │
│  │                      │    │                               │   │
│  │  全标的 × 近30天      │    │  200只/天 × 全历史            │   │
│  │  │                  │    │  │                            │   │
│  │  │ 1d/none          │    │  │ 1d/none                    │   │
│  │  │ 1d/forward       │    │  │ 1d/forward                 │   │
│  │  ▼                  │    │  ▼                            │   │
│  │  MERGE INTO         │    │  MERGE INTO                   │   │
│  │  fact_kline         │    │  fact_kline                   │   │
│  └─────────┬────────────┘    └─────────────┬─────────────────┘   │
│            │                               │                      │
│            └───────────┬───────────────────┘                      │
│                        ▼                                          │
│             ┌────────────────────┐                                │
│             │  阶段 C: 聚合刷新    │    aggregate_derived.py        │
│             │  v_kline_weekly    │                                │
│             │  v_kline_monthly   │   ← 纯 DuckDB 视图，无额外拉取  │
│             │  v_kline_yearly    │                                │
│             └─────────┬──────────┘                                │
│                       ▼                                           │
│             ┌────────────────────┐                                │
│             │  阶段 D: 维度维护    │    dim_maintain.py             │
│             │  dim_instrument    │                                │
│             │  dim_index_common  │   ← 刷新标的状态、指数白名单    │
│             └─────────┬──────────┘                                │
│                       ▼                                           │
│             ┌────────────────────┐                                │
│             │  记录 sync_run     │                                │
│             │  更新 sync_state   │                                │
│             └────────────────────┘                                │
└──────────────────────────────┬───────────────────────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │        ~/.data/duckdb/          │
              │        market/market.duckdb      │
              │                                  │
              │  ┌─ fact_kline (日线事实)        │
              │  ├─ dim_instrument (标的维度)    │
              │  ├─ dim_index_common (指数)      │
              │  ├─ sync_state (同步状态)         │
              │  ├─ sync_run (运行记录)           │
              │  ├─ v_kline_weekly (周线视图)     │
              │  ├─ v_kline_monthly (月线视图)    │
              │  └─ v_kline_yearly (年线视图)     │
              └─────────────────────────────────┘
```

### 轮转全量刷新时间线

```
Day 1:  symbol 001-200 全历史刷新
Day 2:  symbol 201-400 全历史刷新
...
Day N:  symbol 4801-5000 全历史刷新, 同时全量循环回到 Day 1 重启

假设 5000 只标的 → 25 个交易日完成一轮 → 约 5 周覆盖全市场一次
```

---

## 5. 关键实现要点与注意事项

### 5.1 MERGE INTO 幂等策略

```sql
-- DuckDB 支持 MERGE，以此为 UPSERT 基准
-- 伪代码，实际由 sync_utils.py 参数化生成
INSERT OR REPLACE INTO fact_kline (...)
  SELECT ... FROM source_df
  ON CONFLICT (symbol, trade_date, period, adjust) DO UPDATE SET
    open     = EXCLUDED.open,
    high     = EXCLUDED.high,
    low      = EXCLUDED.low,
    close    = EXCLUDED.close,
    volume   = EXCLUDED.volume,
    amount   = EXCLUDED.amount,
    updated_at = CURRENT_TIMESTAMP;
```

注意 DuckDB 的 `INSERT OR REPLACE` 行为是 DELETE + INSERT，对于大表可能较重。如果 TickFlow 返回的数据不包含已变更记录之外的行，也可使用 `INSERT ... ON CONFLICT DO NOTHING` + 批量 `UPDATE`，减少写放大。实际选择取决于增量数据量级和 TickFlow 接口返回内容，建议先用 `INSERT OR REPLACE` 保证正确性，后续根据性能调优。

### 5.2 复权方式选择

| adjust | 说明 | 用途 |
|--------|------|------|
| `none` | 不复权 | 真实成交价，回测入场/出场判断 |
| `forward` | 前复权 | 纵向对比、选股因子计算 |

只拉这两种。后复权（`backward`）如需要可从 `forward` + `none` 反推，省一倍存储。

### 5.3 周/月/年聚合为什么不拉 TickFlow

TickFlow 支持 period=1w/1m 等，但有两个问题：
1. **对齐规则不一致**: 不同数据源的周/月起止定义可能不同，与本地的 `DATE_TRUNC` 逻辑冲突
2. **存储膨胀**: 拉 4 个周期 × 2 种复权 × 5000 只 = 大量冗余数据

从日线本地聚合，对齐规则可控，存储只有日线。

### 5.4 交易日历

- 需要维护一份交易日历（节假日清单），用于判断某天是否有行情数据
- 建议从 `dim_instrument` 中取 `list_date` 到当天范围，配合交易日历过滤
- 交易日历可来自 TickFlow 或 `akshare`/公开数据源

### 5.5 断点续传与容错

```
sync_daily.py 的设计原则:
  1. 每条 MERGE 独立事务 — 单只失败不影响全局
  2. 失败标的记录到 sync_run.failed_list
  3. sync_state 只在实际 MERGE 成功后更新
  4. 脚本幂等 — 同一天跑多次不会产生脏数据
  5. 指数和个股分开处理，指数优先同步
```

### 5.6 指数白名单配置

`dim_index_common` 通过 `config.yaml` 维护：

```yaml
indices:
  - symbol: sh.000001
    name: 上证指数
    category: scale
  - symbol: sz.399001
    name: 深证成指
    category: scale
  - symbol: sz.399006
    name: 创业板指
    category: scale
  - symbol: sh.000688
    name: 科创50
    category: scale
  - symbol: sh.000016
    name: 上证50
    category: scale
  - symbol: sh.000300
    name: 沪深300
    category: scale
  - symbol: sh.000905
    name: 中证500
    category: scale
  - symbol: sh.000852
    name: 中证1000
    category: scale
```

### 5.7 Cron 调度

```cron
# 每个交易日 18:00 执行
0 18 * * 1-5  cd ~/data/market-sync && python scripts/sync_daily.py >> logs/sync_$(date +\%Y\%m\%d).log 2>&1
```

建议加一个包装脚本 `run.sh`，包含：
1. 激活虚拟环境 / conda env
2. 检查网络连通性（ping TickFlow API）
3. 检查 DuckDB 文件是否可读写
4. 如果今天是法定节假日则跳过
5. 执行 `sync_daily.py`
6. post-run 统计（新增行数、失败数）写入 sync_run 记录

### 5.8 初期全量灌入

首次部署时直接跑每日增量会缺历史数据。建议单独跑一次全量回填：

```bash
python scripts/sync_daily.py --init-bootstrap
# 这会跳过增量阶段，直接以 500 只/天的节奏全量回填全历史
# 全市场 5000 只约需 10 天完成首轮
```

也可以写一个 `bootstrap_full.py` 一次性灌入（并发数拉高），但注意 TickFlow API 的 rate limit。

### 5.9 DuckDB 性能要点

| 要点 | 做法 |
|------|------|
| **写入模式** | 单连接串行写入（DuckDB 对并发写不友好） |
| **事务边界** | 每只标的 MERGE 后 commit，避免超大事务 |
| **内存** | batch_size 200 控制内存，避免加载全市场到内存 |
| **WAL** | 关闭 `PRAGMA disable_checkpoint_on_shutdown` 可提速但危险，保持默认 |
| **压缩** | DuckDB 内置列式压缩，无需额外配置 |

### 5.10 配置中心化（config.yaml）

```yaml
duckdb:
  path: ~/.data/duckdb/market/market.duckdb

tickflow:
  api_key_env: TICKFLOW_API_KEY    # 从环境变量读取
  endpoint: https://api.tickflow.com/v1
  rate_limit_rps: 10                # 每秒请求上限
  max_retries: 3

sync:
  incremental_days: 30              # 增量回溯天数
  rotation_batch_size: 200          # 每天全量刷新标的总数
  full_history_start: "2010-01-01"  # 全量回溯起始

indices:
  - symbol: sh.000001
    name: 上证指数
    category: scale
  - symbol: sz.399001
    name: 深证成指
    category: scale
  # ... 更多指数

logging:
  level: INFO
  file: logs/sync.log
  max_bytes: 10485760               # 10MB 轮转
  backup_count: 30
```
