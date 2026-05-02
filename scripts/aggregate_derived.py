#!/usr/bin/env python3
"""聚合K线 — 从日线派生周/月/年 K 线视图。

Usage:
    python scripts/aggregate_derived.py                    # 刷新所有视图
    python scripts/aggregate_derived.py --period week     # 只刷新周线视图
    python scripts/aggregate_derived.py --period month    # 只刷新月线视图
    python scripts/aggregate_derived.py --period year     # 只刷新年线视图
    python scripts/aggregate_derived.py --period all      # 刷新所有视图

Note:
    视图是基于 fact_kline 的 DuckDB VIEW，无需物理存储。
    CREATE OR REPLACE VIEW 会自动反映 fact_kline 数据变化。
"""

import argparse
import logging
import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

from sync_utils import get_db_path, load_config, setup_logging


def create_weekly_view(conn: duckdb.DuckDBPyConnection) -> None:
    """创建周K线视图。"""
    conn.execute("""
        CREATE OR REPLACE VIEW v_kline_weekly AS
        SELECT
            symbol,
            adjust,
            DATE_TRUNC('week', trade_date)::DATE AS week_start,
            MIN(trade_date) AS first_trade_date,
            MAX(trade_date) AS last_trade_date,
            FIRST(open ORDER BY trade_date ASC) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            LAST(close ORDER BY trade_date ASC) AS close,
            SUM(volume) AS volume,
            SUM(amount) AS amount,
            COUNT(*) AS trading_days
        FROM fact_kline
        WHERE period = '1d'
        GROUP BY symbol, adjust, DATE_TRUNC('week', trade_date)
    """)


def create_monthly_view(conn: duckdb.DuckDBPyConnection) -> None:
    """创建月K线视图。"""
    conn.execute("""
        CREATE OR REPLACE VIEW v_kline_monthly AS
        SELECT
            symbol,
            adjust,
            DATE_TRUNC('month', trade_date)::DATE AS month_start,
            FIRST(open ORDER BY trade_date ASC) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            LAST(close ORDER BY trade_date ASC) AS close,
            SUM(volume) AS volume,
            SUM(amount) AS amount,
            COUNT(*) AS trading_days
        FROM fact_kline
        WHERE period = '1d'
        GROUP BY symbol, adjust, DATE_TRUNC('month', trade_date)
    """)


def create_yearly_view(conn: duckdb.DuckDBPyConnection) -> None:
    """创建年K线视图。"""
    conn.execute("""
        CREATE OR REPLACE VIEW v_kline_yearly AS
        SELECT
            symbol,
            adjust,
            DATE_TRUNC('year', trade_date)::DATE AS year_start,
            FIRST(open ORDER BY trade_date ASC) AS open,
            MAX(high) AS high,
            MIN(low) AS low,
            LAST(close ORDER BY trade_date ASC) AS close,
            SUM(volume) AS volume,
            SUM(amount) AS amount,
            COUNT(*) AS trading_days
        FROM fact_kline
        WHERE period = '1d'
        GROUP BY symbol, adjust, DATE_TRUNC('year', trade_date)
    """)


def refresh_aggregate_views(
    conn: duckdb.DuckDBPyConnection, 
    logger: logging.Logger,
    period: str = "all"
) -> int:
    """刷新聚合视图。

    Args:
        conn: DuckDB 连接。
        logger: 日志记录器。
        period: 刷新周期，可选 week/month/year/all。

    Returns:
        创建的视图数量。
    """
    logger.info("Creating/replacing aggregate views (period=%s)...", period)
    count = 0

    if period in ("week", "all"):
        create_weekly_view(conn)
        logger.info("  v_kline_weekly created")
        count += 1

    if period in ("month", "all"):
        create_monthly_view(conn)
        logger.info("  v_kline_monthly created")
        count += 1

    if period in ("year", "all"):
        create_yearly_view(conn)
        logger.info("  v_kline_yearly created")
        count += 1

    return count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="聚合K线 — 从日线派生周/月/年 K 线视图"
    )
    parser.add_argument(
        "--period",
        choices=["week", "month", "year", "all"],
        default="all",
        help="指定刷新的周期视图 (默认: all)",
    )
    args = parser.parse_args()

    logger = setup_logging("aggregate_derived")
    config = load_config()
    db_path = get_db_path(config)

    logger.info("Connecting to DuckDB: %s", db_path)
    logger.info("Period parameter: %s", args.period)
    conn = duckdb.connect(db_path)

    try:
        count = refresh_aggregate_views(conn, logger, args.period)
        logger.info("Aggregate views refreshed: %d views", count)
    except Exception as exc:
        logger.exception("Failed to refresh aggregate views")
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()