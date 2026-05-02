# market-sync

从 [TickFlow](https://tickflow.com) 拉取 A 股全市场日 K 线数据，落地 DuckDB 本地仓。

## 快速开始

### 安装依赖

```bash
pip install duckdb pandas pyyaml tickflow
```

### 配置

编辑 `config.yaml`，按需调整 DB 路径和指数列表。TickFlow 免费模式无需 API key。

### 初始化

```bash
python scripts/db_init.py                     # 建表
python scripts/sync_daily.py --init-bootstrap  # 全量历史回填（首次）
```

### 日常同步

```bash
python scripts/sync_daily.py   # 增量 + 轮转全量 + 聚合 + 维度维护
```

建议配置 cron 每日 18:00（收盘后）执行。

## 项目结构

| 脚本 | 用途 |
|------|------|
| `scripts/db_init.py` | 建表初始化 |
| `scripts/sync_daily.py` | 每日同步主力入口 |
| `scripts/sync_utils.py` | TickFlow 客户端、公共工具 |
| `scripts/dim_maintain.py` | 维度表维护 |
| `scripts/aggregate_derived.py` | 从日线聚合周/月/年 K 线 |
| `sql/ddl.sql` | 建表 SQL 副本 |

详见 [architecture.md](architecture.md)。
