#!/usr/bin/env python3
"""每日同步脚本 — 主力同步入口，cron 18:00 触发。

执行四阶段同步：
    阶段 A：全标的增量同步（最近 30 天，1d/none + forward）
    阶段 B：轮转全量刷新（200 只/天，全历史 2010 至今）
    阶段 C：聚合视图刷新（周/月/年视图）
    阶段 D：维度维护（dim_instrument / dim_index_common）

Usage:
    python scripts/sync_daily.py                     # 正常每日同步
    python scripts/sync_daily.py --date 2024-01-15   # 指定日期
    python scripts/sync_daily.py --init-bootstrap    # 初始化全量回填模式
"""

import argparse
import logging
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

from sync_utils import (
    batch_iter,
    ensure_sync_state,
    get_active_symbols,
    get_db_path,
    get_rotation_batch,
    get_tf_client,
    load_config,
    merge_into_fact,
    rate_limit_wait,
    record_sync_run_done,
    record_sync_run_start,
    setup_logging,
    today_str,
    update_sync_state,
)


logger = logging.getLogger("sync_daily")


# ---------------------------------------------------------------------------
# 阶段 A：增量同步
# ---------------------------------------------------------------------------


def run_phase_a_incremental(
    conn: duckdb.DuckDBPyConnection,
    config: dict,
    target_date: str,
) -> tuple[int, int, list[str]]:
    """阶段 A：全标的增量同步（近 30 天）。

    Args:
        conn: DuckDB 连接。
        config: 配置字典。
        target_date: 目标日期 YYYY-MM-DD。

    Returns:
        (success_count, fail_count, failed_list)
    """
    logger.info("=" * 60)
    logger.info("阶段 A 开始：全标的增量同步（近 30 天）")
    logger.info("=" * 60)

    incremental_days = config["sync"]["incremental_days"]
    start_date = (date.fromisoformat(target_date) - timedelta(days=incremental_days)).strftime("%Y-%m-%d")
    end_date = target_date

    logger.info("增量同步时间范围: %s ~ %s", start_date, end_date)

    # 获取活跃标的列表
    symbols = get_active_symbols(conn)
    if not symbols:
        logger.warning("dim_instrument 中无活跃标的，尝试从 TickFlow 获取...")
        symbols = _fetch_all_symbols_from_tickflow(config)
        if not symbols:
            logger.error("无法获取标的列表，阶段 A 跳过")
            return 0, 0, []

    logger.info("待同步标的数: %d", len(symbols))

    # 获取 TickFlow 客户端
    client = get_tf_client(config)
    rate_limit_interval = 1.0 / config["tickflow"].get("rate_limit_rps", 10)

    success_count = 0
    fail_count = 0
    failed_list: list[str] = []
    last_call_time = time.monotonic()

    # 按 adjust 类型分别同步
    for adjust in ("none", "forward"):
        logger.info("--- 同步 adjust=%s ---", adjust)
        ensure_sync_state(conn, symbols, adjust)

        for symbol in symbols:
            try:
                last_call_time = rate_limit_wait(last_call_time, rate_limit_interval)
                df = client.equity_kline(
                    symbols=[symbol],
                    period="1d",
                    adjust=adjust,
                    start=start_date,
                    end=end_date,
                )
                if df is not None and not df.empty:
                    rows = merge_into_fact(conn, df)
                    logger.debug("%s (%s): %d rows merged", symbol, adjust, rows)
                else:
                    logger.debug("%s (%s): no data returned", symbol, adjust)

                # 更新增量同步时间戳
                update_sync_state(conn, symbol, adjust, inc_sync=True)
                success_count += 1

            except Exception as exc:
                logger.error("同步失败: %s (%s) - %s", symbol, adjust, exc)
                fail_count += 1
                failed_list.append(f"{symbol}:{adjust}")

    logger.info(
        "阶段 A 完成: 成功 %d, 失败 %d, 耗时 %.1fs",
        success_count // 2,  # 每个 symbol 同步两次（none + forward）
        fail_count,
        0,
    )
    return success_count // 2, fail_count, failed_list


def _fetch_all_symbols_from_tickflow(config: dict) -> list[str]:
    """从 TickFlow 获取全量标的列表（用于初始化或 dim_instrument 为空时）。

    免费模式：使用 universes.get('CN_Equity_A') 获取全部 A 股代码。
    """
    try:
        client = get_tf_client(config)
        tf = client._get_client()

        # 免费模式支持 universes API
        univ = tf.universes.get("CN_Equity_A")
        symbols = univ.get("symbols", [])
        logger.info("从 TickFlow 获取 %d 只 A 股标的", len(symbols))
        return symbols
    except Exception as exc:
        logger.error("从 TickFlow 获取标的列表失败: %s", exc)
    return []


# ---------------------------------------------------------------------------
# 阶段 B：轮转全量刷新
# ---------------------------------------------------------------------------


def run_phase_b_rotation(
    conn: duckdb.DuckDBPyConnection,
    config: dict,
    target_date: str,
    bootstrap_mode: bool = False,
) -> tuple[int, int, list[str]]:
    """阶段 B：轮转全量刷新（正常模式 200 只/天，bootstrap 模式全量）。

    Args:
        conn: DuckDB 连接。
        config: 配置字典。
        target_date: 目标日期。
        bootstrap_mode: 是否为初始化全量回填模式。

    Returns:
        (success_count, fail_count, failed_list)
    """
    logger.info("=" * 60)
    logger.info("阶段 B 开始：轮转全量刷新")
    logger.info("=" * 60)

    batch_size = config["sync"]["rotation_batch_size"]
    full_history_start = config["sync"]["full_history_start"]
    end_date = target_date

    # 获取待全量刷新的标的
    if bootstrap_mode:
        # 初始化模式：获取全部活跃标的（不限制数量）
        symbols = get_active_symbols(conn)
        if not symbols:
            symbols = _fetch_all_symbols_from_tickflow(config)

        # bootstrap 模式：检查已完成的标的，支持断点续传
        try:
            done_symbols = conn.execute("""
                SELECT DISTINCT symbol FROM sync_state
                WHERE last_full_sync IS NOT NULL
            """).fetchall()
            done_set = {row[0] for row in done_symbols}
            symbols = [s for s in symbols if s not in done_set]
            logger.info("[bootstrap 模式] 已完成 %d 只，待同步 %d 只", len(done_set), len(symbols))
        except Exception:
            logger.info("[bootstrap 模式] 首次全量同步，共 %d 只标的", len(symbols))
    else:
        # 正常模式：从 sync_state 获取最久未同步的标的
        symbols = get_rotation_batch(conn, batch_size)
        # 补充可能缺失的标的
        if len(symbols) < batch_size:
            all_symbols = get_active_symbols(conn)
            missing = [s for s in all_symbols if s not in symbols]
            fill_count = min(len(missing), batch_size - len(symbols))
            symbols.extend(missing[:fill_count])
        logger.info("轮转批次: %d 只标的", len(symbols))

    if not symbols:
        logger.info("无待全量刷新标的，阶段 B 跳过")
        return 0, 0, []

    # 获取 TickFlow 客户端
    client = get_tf_client(config)
    rate_limit_interval = 1.0 / config["tickflow"].get("rate_limit_rps", 10)

    success_count = 0
    fail_count = 0
    failed_list: list[str] = []
    last_call_time = time.monotonic()

    total_symbols = len(symbols)
    progress_interval = 100  # 每 100 只打印进度

    for adjust in ("none", "forward"):
        logger.info("--- 全量同步 adjust=%s ---", adjust)
        ensure_sync_state(conn, symbols, adjust)

        for idx, symbol in enumerate(symbols):
            try:
                last_call_time = rate_limit_wait(last_call_time, rate_limit_interval)
                df = client.equity_kline(
                    symbols=[symbol],
                    period="1d",
                    adjust=adjust,
                    start=full_history_start,
                    end=end_date,
                )
                if df is not None and not df.empty:
                    rows = merge_into_fact(conn, df)
                    logger.debug("%s (%s): %d rows merged (full history)", symbol, adjust, rows)
                else:
                    logger.debug("%s (%s): no data returned", symbol, adjust)

                # 更新全量同步时间戳
                update_sync_state(conn, symbol, adjust, full_sync=True)
                success_count += 1

                # 打印进度（每 100 只或 bootstrap 模式下）
                if bootstrap_mode and (idx + 1) % progress_interval == 0:
                    pct = (idx + 1) * 100 / total_symbols
                    logger.info("[bootstrap 进度] %d/%d (%.1f%%) - adjust=%s", idx + 1, total_symbols, pct, adjust)

            except Exception as exc:
                logger.error("全量同步失败: %s (%s) - %s", symbol, adjust, exc)
                fail_count += 1
                failed_list.append(f"{symbol}:{adjust}")

    logger.info(
        "阶段 B 完成: 成功 %d, 失败 %d",
        success_count // 2,
        fail_count,
    )
    return success_count // 2, fail_count, failed_list


# ---------------------------------------------------------------------------
# 阶段 C：聚合视图刷新
# ---------------------------------------------------------------------------


def run_phase_c_aggregate(conn: duckdb.DuckDBPyConnection) -> bool:
    """阶段 C：刷新聚合视图（周/月/年）。

    DuckDB 的视图是实时计算的，无需显式刷新。
    但如果使用物化视图或聚合表，在此处刷新。

    Args:
        conn: DuckDB 连接。

    Returns:
        是否成功。
    """
    logger.info("=" * 60)
    logger.info("阶段 C 开始：聚合视图刷新")
    logger.info("=" * 60)

    # DuckDB 使用 VIEW，无需手动刷新
    # 如果需要创建物化聚合表，可在此处实现
    # 目前仅验证视图存在
    try:
        conn.execute("SELECT 1 FROM v_kline_weekly LIMIT 1")
        conn.execute("SELECT 1 FROM v_kline_monthly LIMIT 1")
        conn.execute("SELECT 1 FROM v_kline_yearly LIMIT 1")
        logger.info("聚合视图检查通过（v_kline_weekly, v_kline_monthly, v_kline_yearly）")
        return True
    except Exception as exc:
        logger.warning("聚合视图检查失败，尝试重建: %s", exc)
        try:
            _create_aggregate_views(conn)
            logger.info("聚合视图重建成功")
            return True
        except Exception as exc2:
            logger.error("聚合视图重建失败: %s", exc2)
            return False


def _create_aggregate_views(conn: duckdb.DuckDBPyConnection) -> None:
    """创建聚合视图（DDL 定义）。"""
    # 周K线视图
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

    # 月K线视图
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

    # 年K线视图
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


# ---------------------------------------------------------------------------
# 阶段 D：维度维护
# ---------------------------------------------------------------------------


def run_phase_d_dim_maintain() -> tuple[int, int]:
    """阶段 D：调用 dim_maintain.py 刷新维度表。

    Returns:
        (success_count, fail_count)
    """
    logger.info("=" * 60)
    logger.info("阶段 D 开始：维度维护")
    logger.info("=" * 60)

    script_path = PROJECT_ROOT / "scripts" / "dim_maintain.py"
    if not script_path.exists():
        logger.error("dim_maintain.py 不存在: %s", script_path)
        return 0, 1

    try:
        result = subprocess.run(
            [sys.executable, str(script_path)],
            capture_output=True,
            text=True,
            timeout=300,  # 5分钟超时
        )
        if result.returncode == 0:
            logger.info("dim_maintain.py 执行成功")
            logger.debug("stdout: %s", result.stdout[-1000:] if result.stdout else "")
            return 1, 0
        else:
            logger.error("dim_maintain.py 执行失败: %s", result.stderr)
            return 0, 1
    except subprocess.TimeoutExpired:
        logger.error("dim_maintain.py 执行超时")
        return 0, 1
    except Exception as exc:
        logger.error("dim_maintain.py 执行异常: %s", exc)
        return 0, 1


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------


def run_sync(
    target_date: str,
    bootstrap_mode: bool = False,
) -> dict:
    """执行完整同步流程。

    Args:
        target_date: 目标日期 YYYY-MM-DD。
        bootstrap_mode: 是否为初始化全量回填模式。

    Returns:
        执行结果统计字典。
    """
    config = load_config()
    db_path = get_db_path(config)

    logger.info("=" * 60)
    logger.info("sync_daily 开始执行")
    logger.info("目标日期: %s", target_date)
    logger.info("Bootstrap 模式: %s", bootstrap_mode)
    logger.info("DuckDB 路径: %s", db_path)
    logger.info("=" * 60)

    conn = duckdb.connect(db_path)
    start_time = time.time()

    # 结果统计
    result = {
        "target_date": target_date,
        "bootstrap_mode": bootstrap_mode,
        "phase_a": {"success": 0, "fail": 0, "failed_list": []},
        "phase_b": {"success": 0, "fail": 0, "failed_list": []},
        "phase_c": False,
        "phase_d": {"success": 0, "fail": 0},
        "total_success": 0,
        "total_fail": 0,
        "all_failed": [],
        "duration_seconds": 0,
    }

    run_id: Optional[int] = None

    try:
        # 创建主运行记录
        run_id = record_sync_run_start(
            conn,
            run_type="init_bootstrap" if bootstrap_mode else "daily_sync",
            total_symbols=0,
            notes=f"target_date={target_date}",
        )

        # 阶段 A：增量同步（bootstrap 模式跳过）
        if not bootstrap_mode:
            a_success, a_fail, a_failed = run_phase_a_incremental(conn, config, target_date)
            result["phase_a"]["success"] = a_success
            result["phase_a"]["fail"] = a_fail
            result["phase_a"]["failed_list"] = a_failed
        else:
            logger.info("[bootstrap 模式] 跳过阶段 A")

        # 阶段 B：轮转全量刷新
        b_success, b_fail, b_failed = run_phase_b_rotation(conn, config, target_date, bootstrap_mode)
        result["phase_b"]["success"] = b_success
        result["phase_b"]["fail"] = b_fail
        result["phase_b"]["failed_list"] = b_failed

        # 阶段 C：聚合视图刷新
        result["phase_c"] = run_phase_c_aggregate(conn)

        # 阶段 D：维度维护
        d_success, d_fail = run_phase_d_dim_maintain()
        result["phase_d"]["success"] = d_success
        result["phase_d"]["fail"] = d_fail

        # 汇总统计
        result["total_success"] = (
            result["phase_a"]["success"]
            + result["phase_b"]["success"]
            + result["phase_d"]["success"]
        )
        result["total_fail"] = (
            result["phase_a"]["fail"]
            + result["phase_b"]["fail"]
            + result["phase_d"]["fail"]
        )
        result["all_failed"] = result["phase_a"]["failed_list"] + result["phase_b"]["failed_list"]

        # 更新运行记录
        status = "success" if result["total_fail"] == 0 else "partial"
        record_sync_run_done(
            conn,
            run_id,
            status,
            success_count=result["total_success"],
            fail_count=result["total_fail"],
            failed_list=result["all_failed"][:100],  # 限制长度
        )

        duration = time.time() - start_time
        result["duration_seconds"] = round(duration, 2)

        logger.info("=" * 60)
        logger.info("sync_daily 执行完成")
        logger.info("总耗时: %.2f 秒", duration)
        logger.info("成功: %d, 失败: %d", result["total_success"], result["total_fail"])
        logger.info("=" * 60)

        return result

    except Exception as exc:
        logger.exception("sync_daily 执行异常")
        if run_id is not None:
            record_sync_run_done(
                conn,
                run_id,
                "failed",
                fail_count=1,
                error_msg=str(exc),
            )
        raise

    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="每日同步脚本 — 主力同步入口",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    python scripts/sync_daily.py                     # 正常每日同步
    python scripts/sync_daily.py --date 2024-01-15   # 指定日期
    python scripts/sync_daily.py --init-bootstrap    # 初始化全量回填
        """,
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="目标日期 YYYY-MM-DD，默认今天",
    )
    parser.add_argument(
        "--init-bootstrap",
        action="store_true",
        help="初始化全量回填模式（跳过增量，仅全量刷新）",
    )
    args = parser.parse_args()

    # 确定目标日期
    target_date = args.date if args.date else today_str()

    # 配置日志
    setup_logging("sync_daily")

    try:
        result = run_sync(
            target_date=target_date,
            bootstrap_mode=args.init_bootstrap,
        )
        # 打印摘要
        print("\n" + "=" * 60)
        print("SYNC DAILY SUMMARY")
        print("=" * 60)
        print(f"Target Date:    {result['target_date']}")
        print(f"Bootstrap Mode: {result['bootstrap_mode']}")
        print(f"Phase A (增量): 成功 {result['phase_a']['success']}, 失败 {result['phase_a']['fail']}")
        print(f"Phase B (轮转): 成功 {result['phase_b']['success']}, 失败 {result['phase_b']['fail']}")
        print(f"Phase C (聚合): {'成功' if result['phase_c'] else '失败'}")
        print(f"Phase D (维度): 成功 {result['phase_d']['success']}, 失败 {result['phase_d']['fail']}")
        print(f"Total:          成功 {result['total_success']}, 失败 {result['total_fail']}")
        print(f"Duration:       {result['duration_seconds']} 秒")
        print("=" * 60)

        if result["total_fail"] > 0:
            sys.exit(1)

    except Exception:
        sys.exit(1)


if __name__ == "__main__":
    main()