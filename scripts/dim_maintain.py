#!/usr/bin/env python3
"""维度表维护 — 刷新 dim_instrument / dim_index_common。

Usage:
    python scripts/dim_maintain.py
"""

import logging
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

from sync_utils import (
    get_db_path,
    get_tf_client,
    load_config,
    record_sync_run_done,
    record_sync_run_start,
    setup_logging,
)


def refresh_instruments(conn: duckdb.DuckDBPyConnection, config: dict, logger: logging.Logger) -> int:
    """从 TickFlow 拉取全量 instrument 元数据，INSERT OR REPLACE 写入 dim_instrument。

    免费模式策略：
    1. 用 universes.get('CN_Equity_A') 获取全部 symbol 列表
    2. 分批调用 instruments.batch() 获取详细信息（每批 100 只）

    Returns:
        写入的标的总数。
    """
    logger.info("Fetching instrument metadata from TickFlow...")
    client = get_tf_client(config)
    tf = client._get_client()

    # 1. 获取全部 A 股 symbol 列表
    try:
        univ = tf.universes.get("CN_Equity_A")
        all_symbols = univ["symbols"]
        logger.info("Got %d symbols from CN_Equity_A universe", len(all_symbols))
    except Exception as e:
        logger.error(f"无法获取 CN_Equity_A 标的池: {e}")
        return 0

    # 2. 分批获取详细信息（每批 100 只）
    batch_size = 100
    all_instruments = []

    for i in range(0, len(all_symbols), batch_size):
        batch = all_symbols[i : i + batch_size]
        try:
            batch_data = tf.instruments.batch(batch)
            all_instruments.extend(batch_data)
        except Exception as e:
            logger.warning(f"batch {i//batch_size} instruments.batch() failed: {e}")
            continue

    if not all_instruments:
        logger.warning("TickFlow returned empty instrument list")
        return 0

    # 3. 标准化并写入
    df = _normalize_instruments(all_instruments)
    if df.empty:
        return 0

    logger.info("Normalized %d instruments", len(df))
    conn.register("_src_instruments", df)
    conn.execute(
        """
        INSERT OR REPLACE INTO dim_instrument
            (symbol, name, exchange, type, industry, list_date, delist_date,
             is_active, updated_at)
        SELECT
            symbol, name, exchange, type, industry, list_date, delist_date,
            CASE WHEN delist_date IS NULL OR delist_date > CURRENT_DATE THEN TRUE ELSE FALSE END,
            CURRENT_TIMESTAMP
        FROM _src_instruments
        """
    )
    conn.unregister("_src_instruments")
    logger.info("dim_instrument refreshed: %d rows upserted", len(df))
    return len(df)


def _normalize_instruments(raw) -> pd.DataFrame:
    """将 TickFlow instruments.batch() 返回数据标准化。

    instruments.batch() 返回格式：
    [{'symbol': '600000.SH', 'exchange': 'SH', 'code': '600000', 'name': '浦发银行',
      'type': 'stock', 'ext': {'listing_date': '1999-11-10', ...}}]
    """
    if isinstance(raw, pd.DataFrame):
        df = raw.copy()
    elif isinstance(raw, list):
        df = pd.DataFrame(raw)
    else:
        return pd.DataFrame()

    # 基础列映射
    col_map = {
        "code": "symbol_code",
        "sec_name": "name",
        "stock_name": "name",
    }
    df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

    # 提取 ext 字段中的 listing_date
    if "ext" in df.columns:
        df["list_date"] = df["ext"].apply(
            lambda x: x.get("listing_date") if isinstance(x, dict) else None
        )
        df["total_shares"] = df["ext"].apply(
            lambda x: x.get("total_shares") if isinstance(x, dict) else None
        )
        df["float_shares"] = df["ext"].apply(
            lambda x: x.get("float_shares") if isinstance(x, dict) else None
        )

    # 确保必要列存在
    for col in ["symbol", "name", "exchange", "type", "industry", "list_date", "delist_date"]:
        if col not in df.columns:
            df[col] = None

    # 标准化日期
    for col in ["list_date", "delist_date"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce").dt.date

    # 标准化 type 字段
    if "type" in df.columns:
        df["type"] = df["type"].astype(str).str.lower().replace(
            {"equity": "stock", "stock": "stock", "index": "index"}
        )
        df.loc[df["type"].isna(), "type"] = "stock"

    # 选择最终列
    final_cols = ["symbol", "name", "exchange", "type", "industry", "list_date", "delist_date"]
    df = df[[c for c in final_cols if c in df.columns]]

    return df


def refresh_indices(conn: duckdb.DuckDBPyConnection, config: dict, logger: logging.Logger) -> int:
    """从 config.yaml 读取指数白名单，写入 dim_index_common。"""
    indices = config.get("indices", [])
    if not indices:
        logger.warning("config.yaml 中无 indices 配置")
        return 0

    rows = []
    for idx in indices:
        rows.append({
            "symbol": idx["symbol"],
            "name": idx.get("name", ""),
            "category": idx.get("category", ""),
        })
    df = pd.DataFrame(rows)
    conn.register("_src_indices", df)
    conn.execute(
        """
        INSERT OR REPLACE INTO dim_index_common (symbol, name, category, updated_at)
        SELECT symbol, name, category, CURRENT_TIMESTAMP
        FROM _src_indices
        """
    )
    conn.unregister("_src_indices")
    logger.info("dim_index_common refreshed: %d indices", len(df))
    return len(df)


def main() -> None:
    logger = setup_logging("dim_maintain")
    config = load_config()
    db_path = get_db_path(config)

    logger.info("Connecting to DuckDB: %s", db_path)
    conn = duckdb.connect(db_path)

    run_id: Optional[int] = None
    fail_count = 0
    total_count = 0

    try:
        run_id = record_sync_run_start(conn, "dim_refresh", 0, notes="dim_maintain")
        total_count = refresh_instruments(conn, config, logger)
        total_count += refresh_indices(conn, config, logger)
        record_sync_run_done(conn, run_id, "success", success_count=total_count)
        logger.info("dim_maintain completed: %d total rows upserted", total_count)
    except Exception as exc:
        logger.exception("dim_maintain failed")
        if run_id is not None:
            record_sync_run_done(conn, run_id, "failed", fail_count=1, error_msg=str(exc))
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
