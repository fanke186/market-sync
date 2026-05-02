# market-sync — 本地行情仓

A 股日 K 线数据同步系统，从 TickFlow API 拉取数据落地 DuckDB。

## 项目结构

```
scripts/sync_daily.py      # 主力同步入口（每日 cron 18:00）
scripts/sync_utils.py      # TickFlow 客户端、MERGE INTO 模板等公共工具
scripts/db_init.py         # 建表初始化
scripts/dim_maintain.py    # 维度表维护（instrument / index 白名单）
scripts/aggregate_derived.py # 从日线聚合周/月/年 K 线
sql/ddl.sql                # 建表 SQL 副本
config.yaml                # 配置：DB路径、TickFlow、指数列表、调度参数
architecture.md            # 完整架构文档
```

## 环境变量

- `TICKFLOW_API_KEY` — TickFlow API key（免费模式可省略，config 中 `use_free_mode: true`）

## 关键命令

```bash
python scripts/db_init.py                     # 初始化建表
python scripts/db_init.py --force             # 强制重建
python scripts/sync_daily.py                  # 每日增量同步
python scripts/sync_daily.py --init-bootstrap # 首次全量回填
python scripts/sync_daily.py --date 2024-01-15 # 指定日期
python scripts/dim_maintain.py                # 刷新维度表
python scripts/aggregate_derived.py           # 聚合周/月/年视图
```

## 数据流

TickFlow API → sync_utils.py (拉取+清洗) → DuckDB (MERGE INTO fact_kline_daily) → aggregate_derived.py (聚合视图) → dim_maintain.py (维度表)

## 红线

- 不要修改 `config.yaml` 中的 `duckdb.path` 指向，它使用 `~` 展开
- MERGE INTO 逻辑在 `sync_utils.py` 中，修改签名需同步检查所有调用方
- TickFlow 免费模式限速 60次/分钟，`rate_limit_rps: 1`
