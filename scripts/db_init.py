#!/usr/bin/env python3
"""建表初始化 — 首次部署或迁移时执行，创建 DuckDB 全部表/索引/视图。

Usage:
    python scripts/db_init.py            # CREATE IF NOT EXISTS
    python scripts/db_init.py --force    # DROP 后重建
"""

import argparse
import logging
import os
import sys
from pathlib import Path

import duckdb
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))


def setup_logging() -> None:
    logs_dir = PROJECT_ROOT / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(logs_dir / "db_init.log", encoding="utf-8"),
        ],
    )


def load_config() -> dict:
    config_path = PROJECT_ROOT / "config.yaml"
    with open(config_path) as f:
        config = yaml.safe_load(f)
    return config


def get_db_path(config: dict) -> str:
    raw = config["duckdb"]["path"]
    return os.path.expanduser(raw)


def run_ddl(conn: duckdb.DuckDBPyConnection, force: bool = False) -> None:
    logger = logging.getLogger(__name__)

    if force:
        logger.warning("--force: dropping existing tables/views/sequences")
        conn.execute("DROP VIEW IF EXISTS v_kline_yearly")
        conn.execute("DROP VIEW IF EXISTS v_kline_monthly")
        conn.execute("DROP VIEW IF EXISTS v_kline_weekly")
        conn.execute("DROP TABLE IF EXISTS sync_run")
        conn.execute("DROP SEQUENCE IF EXISTS seq_sync_run_id")
        conn.execute("DROP TABLE IF EXISTS sync_state")
        conn.execute("DROP TABLE IF EXISTS dim_index_common")
        conn.execute("DROP TABLE IF EXISTS dim_instrument")
        conn.execute("DROP TABLE IF EXISTS fact_kline")

    ddl_path = PROJECT_ROOT / "sql" / "ddl.sql"
    ddl_sql = ddl_path.read_text(encoding="utf-8")

    # DuckDB 支持批量执行多语句SQL，直接执行整个DDL
    try:
        conn.execute(ddl_sql)
    except Exception as exc:
        logger.error("DDL execution failed: %s", exc)
        raise

    logger.info("DDL executed successfully")


def main() -> None:
    setup_logging()
    logger = logging.getLogger(__name__)

    parser = argparse.ArgumentParser(description="Initialize DuckDB tables for market data warehouse")
    parser.add_argument("--force", action="store_true", help="DROP all tables before recreating")
    args = parser.parse_args()

    config = load_config()
    db_path = get_db_path(config)

    # Ensure parent directory exists
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)

    logger.info("Connecting to DuckDB: %s", db_path)
    conn = duckdb.connect(db_path)

    try:
        run_ddl(conn, force=args.force)
        logger.info("Database initialization complete.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
