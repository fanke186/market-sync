#!/usr/bin/env python3
"""公共工具 — TickFlow 客户端封装、DuckDB MERGE 模板、配置/日志共享。"""

import logging
import os
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------


def load_config(config_path: Optional[Path] = None) -> dict:
    """读取 config.yaml 返回字典。"""
    if config_path is None:
        config_path = PROJECT_ROOT / "config.yaml"
    with open(config_path) as f:
        return yaml.safe_load(f)


# ---------------------------------------------------------------------------
# 日志
# ---------------------------------------------------------------------------


def setup_logging(name: str = "sync", level: str = "INFO") -> logging.Logger:
    """配置日志：控制台 + 按日期轮转文件。

    Args:
        name: logger 名称。
        level: 日志等级，默认从 config 读取，此处可覆盖。

    Returns:
        配置完成的 Logger。
    """
    logs_dir = PROJECT_ROOT / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    today_str = date.today().strftime("%Y%m%d")

    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    if logger.handlers:
        return logger

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s")

    # 控制台
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    # 文件（按天命名，方便追溯）
    fh = logging.FileHandler(logs_dir / f"{name}_{today_str}.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger


# ---------------------------------------------------------------------------
# TickFlow 客户端
# ---------------------------------------------------------------------------


class TickFlowClient:
    """TickFlow SDK 轻量封装，支持免费模式和付费模式。

    免费模式：TickFlow.free()，无需 API key，支持历史日K线。
    付费模式：TickFlow()，需要 API key，支持实时行情和分钟K线。

    SDK 正确用法：
        tf = TickFlow.free()
        df = tf.klines.get("600000.SH", period="1d", count=100, as_dataframe=True)
    """

    def __init__(self, use_free_mode: bool = True, api_key: Optional[str] = None):
        self.use_free_mode = use_free_mode
        self.api_key = api_key
        self._tf = None

    def _get_client(self):
        """懒加载 TickFlow 客户端。"""
        if self._tf is None:
            try:
                from tickflow import TickFlow  # type: ignore[import-untyped]
            except ImportError:
                raise ImportError(
                    "tickflow SDK 未安装，请执行: pip install tickflow"
                )
            if self.use_free_mode:
                self._tf = TickFlow.free()
            else:
                if not self.api_key:
                    raise ValueError("付费模式需要提供 api_key")
                self._tf = TickFlow(api_key=self.api_key)
        return self._tf

    def _convert_symbol(self, symbol: str) -> str:
        """转换符号格式：sh.600000 → 600000.SH，sz.000001 → 000001.SZ。

        TickFlow SDK 使用 600000.SH 格式，而内部存储可能用 sh.600000。
        """
        if "." in symbol:
            parts = symbol.split(".")
            if len(parts) == 2:
                code, market = parts
                # 如果已经是正确格式（如 600000.SH），直接返回
                if market.upper() in ("SH", "SZ", "BJ", "HK", "US"):
                    return symbol.upper()
                # 否则转换（如 sh.600000 → 600000.SH）
                return f"{code}.{market.upper()}"
        return symbol

    def equity_kline(
        self,
        symbols: list[str],
        period: str = "1d",
        adjust: str = "none",
        start: str = "2010-01-01",
        end: Optional[str] = None,
    ) -> pd.DataFrame:
        """拉取 A 股日线 K 线。

        Args:
            symbols: 标的代码列表，支持两种格式：['sh.600000', 'sz.000001'] 或 ['600000.SH', '000001.SZ']。
            period: K线周期，固定 "1d"。
            adjust: 复权方式 "none" / "forward"。
            start: 起始日期 YYYY-MM-DD。
            end: 结束日期，None 则为今天。

        Returns:
            标准化 DataFrame，列为:
            [trade_date, symbol, open, high, low, close, volume, amount, turnover, adjust, period]
        """
        if end is None:
            end = date.today().strftime("%Y-%m-%d")

        tf = self._get_client()

        # 转换符号格式
        converted_symbols = [self._convert_symbol(s) for s in symbols]

        # 计算需要的 K 线数量（从 start 到 end 的天数）
        start_date = datetime.strptime(start, "%Y-%m-%d")
        end_date = datetime.strptime(end, "%Y-%m-%d")
        days = (end_date - start_date).days
        count = min(days + 1, 10000)  # TickFlow 单次最多 10000 根

        # 使用正确的方法：tf.klines.batch() 批量获取
        all_dfs = []

        for symbol in converted_symbols:
            try:
                df = tf.klines.get(
                    symbol,
                    period=period,
                    count=count,
                    as_dataframe=True
                )
                if df is not None and len(df) > 0:
                    df["_orig_symbol"] = symbol
                    all_dfs.append(df)
            except Exception as e:
                import logging
                logging.getLogger("sync").warning(f"获取 {symbol} K线失败: {e}")
                continue

        if not all_dfs:
            return pd.DataFrame()

        # 合并所有结果
        result = pd.concat(all_dfs, ignore_index=True)

        # 标准化列名
        result = _normalize_kline_df(result, adjust, period)

        # 过滤日期范围
        if "trade_date" in result.columns:
            start_dt = datetime.strptime(start, "%Y-%m-%d").date()
            end_dt = datetime.strptime(end, "%Y-%m-%d").date()
            result = result[
                (result["trade_date"] >= start_dt) &
                (result["trade_date"] <= end_dt)
            ]

        return result


def _normalize_kline_df(df: pd.DataFrame, adjust: str, period: str) -> pd.DataFrame:
    """将 TickFlow 原始返回的 DataFrame 标准化为统一 schema。"""
    column_map = {
        "date": "trade_date",
        "code": "symbol",
    }
    df = df.rename(columns={k: v for k, v in column_map.items() if k in df.columns})
    if "trade_date" in df.columns:
        df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date
    if "adjust" not in df.columns:
        df["adjust"] = adjust
    if "period" not in df.columns:
        df["period"] = period
    # 确保数值列为可空类型
    for col in ["open", "high", "low", "close", "amount"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in ["volume"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    for col in ["turnover"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def get_tf_client(config: Optional[dict] = None) -> TickFlowClient:
    """创建 TickFlow 客户端，支持免费模式和付费模式。

    Args:
        config: 配置字典，None 则自动加载 config.yaml。

    Returns:
        TickFlowClient 实例。

    免费模式：config['tickflow']['use_free_mode'] = true，无需 API key。
    付费模式：config['tickflow']['use_free_mode'] = false，需要环境变量 API key。
    """
    if config is None:
        config = load_config()

    use_free_mode = config["tickflow"].get("use_free_mode", True)

    if use_free_mode:
        return TickFlowClient(use_free_mode=True)

    # 付费模式需要 API key
    api_key_env = config["tickflow"]["api_key_env"]
    api_key = os.environ.get(api_key_env)
    if not api_key:
        raise RuntimeError(
            f"环境变量 {api_key_env} 未设置，无法初始化付费模式 TickFlow 客户端。"
            f" 请执行: export {api_key_env}=<your_key>"
            f" 或在 config.yaml 中设置 use_free_mode: true 使用免费模式。"
        )
    return TickFlowClient(use_free_mode=False, api_key=api_key)


# ---------------------------------------------------------------------------
# DuckDB 操作
# ---------------------------------------------------------------------------


def get_db_path(config: Optional[dict] = None) -> str:
    if config is None:
        config = load_config()
    return os.path.expanduser(config["duckdb"]["path"])


def merge_into_fact(conn: duckdb.DuckDBPyConnection, df: pd.DataFrame) -> int:
    """INSERT OR REPLACE 写入 fact_kline。

    Args:
        conn: DuckDB 连接。
        df: 待写入 DataFrame，至少包含 fact_kline 所需列。

    Returns:
        写入行数。
    """
    if df is None or df.empty:
        return 0

    required_cols = {
        "trade_date", "symbol", "period", "adjust",
        "open", "high", "low", "close", "volume", "amount",
    }
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(f"DataFrame 缺少必要列: {missing}")

    # 确保 trade_date 为 date 类型
    if "trade_date" in df.columns:
        df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date

    # 只选择 fact_kline 存在的列（忽略多余列）
    wanted = [
        "trade_date", "symbol", "period", "adjust",
        "open", "high", "low", "close", "volume", "amount",
    ]
    if "turnover" in df.columns:
        wanted.append("turnover")
    subset = df[wanted].copy()

    conn.register("_src_df", subset)

    cols = ", ".join(wanted)
    placeholders = ", ".join(f"$_{c}" if not c.isidentifier() else f"$_src_df.{c}" for c in wanted)
    # 简单方案：直接从 registered DF INSERT
    insert_sql = f"""
        INSERT OR REPLACE INTO fact_kline ({cols})
        SELECT {cols} FROM _src_df
    """
    conn.execute(insert_sql)
    conn.unregister("_src_df")
    return len(subset)


def get_active_symbols(conn: duckdb.DuckDBPyConnection) -> list[str]:
    """从 dim_instrument 获取当前上市标的列表（含指数）。"""
    try:
        result = conn.execute(
            "SELECT symbol FROM dim_instrument WHERE is_active = TRUE ORDER BY symbol"
        ).fetchall()
    except Exception:
        return []
    return [row[0] for row in result]


def get_rotation_batch(
    conn: duckdb.DuckDBPyConnection, batch_size: int = 200
) -> list[str]:
    """从 sync_state 获取待全量刷新标的，按 last_full_sync 升序（NULL 排最前）。"""
    result = conn.execute(
        """
        SELECT symbol FROM sync_state
        ORDER BY last_full_sync ASC NULLS FIRST
        LIMIT ?
        """,
        [batch_size],
    ).fetchall()
    return [row[0] for row in result]


def ensure_sync_state(
    conn: duckdb.DuckDBPyConnection, symbols: list[str], adjust: str = "none"
) -> None:
    """确保 sync_state 中存在指定标的的初始记录。"""
    for sym in symbols:
        conn.execute(
            """
            INSERT OR IGNORE INTO sync_state (symbol, adjust)
            VALUES (?, ?)
            """,
            [sym, adjust],
        )


def update_sync_state(
    conn: duckdb.DuckDBPyConnection,
    symbol: str,
    adjust: str,
    *,
    inc_sync: bool = False,
    full_sync: bool = False,
) -> None:
    """更新 sync_state 的同步时间戳和统计信息。"""
    now = datetime.now()
    updates = []
    params: list = []

    if inc_sync:
        updates.append("last_inc_sync = ?")
        params.append(now)
    if full_sync:
        updates.append("last_full_sync = ?")
        params.append(now)

    # 更新 K 线统计
    stats = conn.execute(
        """
        SELECT MIN(trade_date), MAX(trade_date), COUNT(*)
        FROM fact_kline
        WHERE symbol = ? AND adjust = ?
        """,
        [symbol, adjust],
    ).fetchone()

    if stats:
        updates.extend(["first_kline_date = ?", "last_kline_date = ?", "kline_count = ?"])
        params.extend([stats[0], stats[1], stats[2]])

    if updates:
        params.extend([symbol, adjust])
        sql = f"UPDATE sync_state SET {', '.join(updates)} WHERE symbol = ? AND adjust = ?"
        conn.execute(sql, params)


def record_sync_run_start(
    conn: duckdb.DuckDBPyConnection, run_type: str, total_symbols: int, notes: str = ""
) -> int:
    """写入一条 started 状态的 sync_run 记录，返回 run_id。"""
    run_id = conn.execute("SELECT nextval('seq_sync_run_id')").fetchone()[0]
    conn.execute(
        """
        INSERT INTO sync_run (id, run_type, status, started_at, total_symbols, notes)
        VALUES (?, ?, 'started', ?, ?, ?)
        """,
        [run_id, run_type, datetime.now(), total_symbols, notes],
    )
    return run_id


def record_sync_run_done(
    conn: duckdb.DuckDBPyConnection,
    run_id: int,
    status: str,
    success_count: int = 0,
    fail_count: int = 0,
    failed_list: Optional[list[str]] = None,
    error_msg: str = "",
) -> None:
    """标记 sync_run 完成（success / failed）。"""
    failed_str = ";".join(failed_list) if failed_list else ""
    conn.execute(
        """
        UPDATE sync_run
        SET status = ?, finished_at = ?, success_count = ?, fail_count = ?,
            failed_list = ?, error_msg = ?
        WHERE id = ?
        """,
        [status, datetime.now(), success_count, fail_count, failed_str, error_msg, run_id],
    )


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------


def rate_limit_wait(last_call: float, min_interval: float) -> float:
    """rate limit 控制：距上次调用不足 min_interval 则 sleep。"""
    elapsed = time.monotonic() - last_call
    if elapsed < min_interval:
        time.sleep(min_interval - elapsed)
    return time.monotonic()


def batch_iter(items: list, batch_size: int) -> list[list]:
    """将列表切分为 batch_size 大小的批次。"""
    return [items[i : i + batch_size] for i in range(0, len(items), batch_size)]


def today_str() -> str:
    return date.today().strftime("%Y-%m-%d")


def days_ago_str(n: int) -> str:
    return (date.today() - timedelta(days=n)).strftime("%Y-%m-%d")
