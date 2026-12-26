"""P4-01 Worker 数量参考基准脚本：对比 1 个与 4 个 Worker 的吞吐与延迟（计划 9.3）。

口径与纪律说明：
- 正确性门槛（恰好一次领取成功、零失败、无非终态残留）与性能观察分开判断；
  任一正确性硬断言不满足直接抛 AssertionError，绝不通过放宽正确性换取速度。
- 性能数字仅为本机测量观察，不构成通用吞吐承诺，也不设随意的最低吞吐门槛。
- latency_ms 口径：finished_at_ms - created_at_ms（含入队窗口的排队 + 完成总延迟，毫秒）。
- handler_duration_ms 口径：Handler 函数内部自身耗时（含异步让出/等待时间，毫秒）。

直接运行示例（仓库根目录下）：
    .venv\\Scripts\\python.exe scripts\\benchmark_workers.py --tasks 400 --seeds 101,202 --io-delay-ms 20
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import platform
import random
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from statistics import fmean
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.clock import SystemClock  # noqa: E402
from app.executor import WorkerPool  # noqa: E402
from app.handlers import HandlerContext, HandlerRegistry  # noqa: E402
from app.store import TaskStore  # noqa: E402

ENQUEUE_THREADS = 16
POLL_INTERVAL_MS = 5
DEFAULT_TIMEOUT_S = 180.0
EXPLANATION_NOTE = "测量仅为本机观察，不构成通用吞吐承诺"

# handler_mode -> 注册的 Handler 名称
MODE_HANDLER_NAMES: dict[str, str] = {
    "light": "bench_fast",
    "io_wait": "bench_io",
}


def _percentile(sorted_values: list[float], q: float) -> float:
    """线性插值计算分位数，入参需已升序排序，q 取值 0~1。"""
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    pos = (len(sorted_values) - 1) * q
    lower = int(math.floor(pos))
    upper = min(lower + 1, len(sorted_values) - 1)
    frac = pos - lower
    return float(sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * frac)


def _percentile_summary(values: list[float], *, include_max: bool = True) -> dict[str, float]:
    """汇总 p50/p95/p99（及可选 max）分位值，保留 3 位小数。"""
    ordered = sorted(float(v) for v in values)
    summary = {
        "p50": round(_percentile(ordered, 0.50), 3),
        "p95": round(_percentile(ordered, 0.95), 3),
        "p99": round(_percentile(ordered, 0.99), 3),
    }
    if include_max:
        summary["max"] = round(ordered[-1], 3) if ordered else 0.0
    return summary


def _environment_info() -> dict[str, Any]:
    """采集运行环境元信息，便于在 verification.md 中完整记录。"""
    return {
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "sqlite_version": sqlite3.sqlite_version,
        "cpu_count": os.cpu_count(),
    }


def _clean_sqlite_files(db_path: Path) -> None:
    """清理旧数据库及 WAL/SHM 伴随文件，确保每轮从全新独立 DB 开始。"""
    for suffix in ("", "-wal", "-shm"):
        Path(str(db_path) + suffix).unlink(missing_ok=True)


def _write_json_file(directory: Path, stem: str, payload: dict[str, Any], *, overwrite: bool = False) -> Path:
    """写机器可读 JSON；非覆盖模式下若同秒重名则追加序号，绝不覆盖历史文件。"""
    directory.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    if overwrite:
        path = directory / f"{stem}.json"
        path.write_text(text, encoding="utf-8")
        return path
    for attempt in range(10_000):
        suffix = "" if attempt == 0 else f"_{attempt}"
        path = directory / f"{stem}{suffix}.json"
        try:
            with path.open("x", encoding="utf-8", newline="\n") as f:
                f.write(text)
            return path
        except FileExistsError:
            continue
    raise RuntimeError(f"无法为 {directory / stem} 分配不重名的历史文件名")


def _validate_positive_int(value: int, field: str, *, allow_zero: bool = False) -> None:
    """校验整数参数（拒绝 bool），allow_zero=True 时允许 0。"""
    min_value = 0 if allow_zero else 1
    if isinstance(value, bool) or not isinstance(value, int) or value < min_value:
        raise ValueError(f"{field} 必须是 >= {min_value} 的整数，收到: {value!r}")


def run_single_baseline(
    *,
    worker_count: int,
    handler_mode: str,
    tasks: int = 400,
    seed: int = 101,
    io_delay_ms: int = 20,
    work_dir: str | Path,
    timeout_s: float = 180.0,
) -> dict[str, Any]:
    """在全新 SQLite DB 上运行一组基准，执行正确性硬断言并返回 JSON 兼容指标字典。

    - light：Handler 仅 `await asyncio.sleep(0)` 让出事件循环，观察纯调度与 SQLite 短事务开销。
    - io_wait：Handler 执行 `await asyncio.sleep(io_delay_ms / 1000.0)` 模拟异步外部等待（不访问外网）。
    """
    _validate_positive_int(worker_count, "worker_count")
    _validate_positive_int(tasks, "tasks")
    _validate_positive_int(seed, "seed", allow_zero=True)
    _validate_positive_int(io_delay_ms, "io_delay_ms", allow_zero=True)
    if handler_mode not in MODE_HANDLER_NAMES:
        raise ValueError(f"handler_mode 仅支持 {sorted(MODE_HANDLER_NAMES)}，收到: {handler_mode!r}")
    if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or timeout_s <= 0:
        raise ValueError("timeout_s 必须是正数")

    overall_start = time.perf_counter()
    work_dir_path = Path(work_dir)
    work_dir_path.mkdir(parents=True, exist_ok=True)
    db_path = (work_dir_path / f"bench_{handler_mode}_w{worker_count}_seed{seed}.db").resolve()
    _clean_sqlite_files(db_path)

    store = TaskStore(db_path, clock=SystemClock(), busy_timeout_ms=5000, max_busy_retries=5)
    registry = HandlerRegistry()
    handler_name = MODE_HANDLER_NAMES[handler_mode]

    per_task_calls: dict[str, int] = {}
    handler_durations_ms: list[float] = []
    handler_calls = 0

    async def bench_handler(ctx: HandlerContext) -> dict[str, Any]:
        nonlocal handler_calls
        start_s = time.perf_counter()
        # 计数递增与字典写入之间无 await，单事件循环内天然无竞态
        per_task_calls[ctx.task_id] = per_task_calls.get(ctx.task_id, 0) + 1
        handler_calls += 1
        try:
            if handler_mode == "light":
                await asyncio.sleep(0)
            else:
                await asyncio.sleep(io_delay_ms / 1000.0)
            return {"ok": True, "task_id": ctx.task_id}
        finally:
            handler_durations_ms.append((time.perf_counter() - start_s) * 1000.0)

    registry.register(handler_name, bench_handler)

    # 用种子确定性打乱并发投递顺序；同 mode 同 seed 下不同 worker_count 使用相同顺序与任务参数
    order = list(range(tasks))
    random.Random(seed).shuffle(order)

    def create_one(i: int):
        return store.create_task(
            idempotency_key=f"bench-{handler_mode}-{worker_count}-{seed}-{i}",
            name=f"bench-{handler_mode}-{i}",
            handler=handler_name,
            payload={"seed": seed, "index": i},
            priority=0,
            max_attempts=3,
            delay_ms=0,
        )

    enqueue_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=ENQUEUE_THREADS) as executor:
        enqueue_results = list(executor.map(create_one, order))
    enqueue_duration_s = time.perf_counter() - enqueue_start

    pool = WorkerPool(store, registry, worker_count=worker_count, poll_interval_ms=POLL_INTERVAL_MS)
    run_start = time.perf_counter()
    asyncio.run(pool.run_until_idle(advance_clock=False, timeout_s=float(timeout_s)))
    run_duration_s = time.perf_counter() - run_start

    # 核验与延迟采样直接走独立只读 SQL，避免 list_tasks 的 200 条分页上限截断
    with closing(sqlite3.connect(str(db_path))) as conn:
        db_task_count = int(conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0])
        succeeded_tasks = int(
            conn.execute("SELECT COUNT(*) FROM tasks WHERE status = 'succeeded'").fetchone()[0]
        )
        bad_attempt_tasks = int(
            conn.execute("SELECT COUNT(*) FROM tasks WHERE attempts_used != 1").fetchone()[0]
        )
        non_terminal_tasks = int(
            conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE status IN ('pending', 'running', 'retrying')"
            ).fetchone()[0]
        )
        latency_samples = [
            float(row[0])
            for row in conn.execute(
                "SELECT finished_at_ms - created_at_ms FROM tasks "
                "WHERE status = 'succeeded' AND finished_at_ms IS NOT NULL"
            ).fetchall()
        ]

    max_calls_per_task = max(per_task_calls.values(), default=0)
    created_true_count = sum(1 for r in enqueue_results if r.created)

    # 正确性硬断言：不满足直接抛 AssertionError，与性能数字解耦判断
    checks = {
        "enqueue_created_all_true": created_true_count == tasks,
        "db_task_count_eq_tasks": db_task_count == tasks,
        "all_status_succeeded": succeeded_tasks == tasks,
        "attempts_used_all_1": bad_attempt_tasks == 0,
        "handler_calls_eq_tasks": handler_calls == tasks,
        "each_task_called_exactly_once": max_calls_per_task == 1 and len(per_task_calls) == tasks,
        "pool_stats_failed_zero": pool.stats.failed == 0,
        "non_terminal_residual_zero": non_terminal_tasks == 0,
    }
    failed_checks = [name for name, ok in checks.items() if not ok]
    assert not failed_checks, (
        f"正确性门槛未通过 (mode={handler_mode}, worker_count={worker_count}, seed={seed}): "
        f"{', '.join(failed_checks)}"
    )

    total_duration_s = time.perf_counter() - overall_start
    throughput = round(tasks / run_duration_s, 3) if run_duration_s > 0 else 0.0

    return {
        "worker_count": worker_count,
        "handler_mode": handler_mode,
        "io_delay_ms": io_delay_ms,
        "tasks": tasks,
        "seed": seed,
        **_environment_info(),
        "enqueue_duration_s": round(enqueue_duration_s, 6),
        "run_duration_s": round(run_duration_s, 6),
        "total_duration_s": round(total_duration_s, 6),
        "throughput_tasks_per_s": throughput,
        "succeeded_tasks": succeeded_tasks,
        "handler_calls": handler_calls,
        "max_calls_per_task": max_calls_per_task,
        "latency_ms": _percentile_summary(latency_samples, include_max=True),
        "handler_duration_ms": _percentile_summary(handler_durations_ms, include_max=False),
        "errors": {
            "failed": pool.stats.failed,
            "timeouts": pool.stats.timeouts,
            "stale_ignored": pool.stats.stale_ignored,
            "infra_errors": pool.stats.infra_errors,
        },
        "correctness_passed": True,
    }


def run_comparison(
    *,
    tasks: int = 400,
    seeds: list[int] | None = None,
    modes: list[str] | None = None,
    worker_counts: list[int] | None = None,
    io_delay_ms: int = 20,
    out_dir: str | Path | None = None,
    work_dir: str | Path | None = None,
    timeout_s: float = 180.0,
) -> dict[str, Any]:
    """按 mode -> seed -> worker_count 顺序跑配对对比，输出汇总 JSON 与历史快照。

    同一 (mode, seed) 下各 worker_count 使用相同种子和任务参数直接可比；
    汇总 JSON 写入 out_dir 下 latest_benchmark.json（覆盖指针）和不覆盖历史的
    benchmark_<YYYYMMDD_HHMMSS>.json（同秒重名自动追加序号）。
    """
    seeds_list = list(seeds) if seeds is not None else [101, 202]
    modes_list = list(modes) if modes is not None else ["light", "io_wait"]
    worker_counts_list = list(worker_counts) if worker_counts is not None else [1, 4]

    if not seeds_list:
        raise ValueError("seeds 不能为空列表")
    if not modes_list:
        raise ValueError("modes 不能为空列表")
    if not worker_counts_list:
        raise ValueError("worker_counts 不能为空列表")
    for mode in modes_list:
        if mode not in MODE_HANDLER_NAMES:
            raise ValueError(f"不支持的 handler_mode: {mode!r}")
    for wc in worker_counts_list:
        _validate_positive_int(wc, "worker_count")

    out_dir_path = Path(out_dir) if out_dir is not None else ROOT / "docs" / "benchmark_results"
    if work_dir is not None:
        db_dir = Path(work_dir)
    elif out_dir is not None:
        # 显式指定 out_dir 但未指定 work_dir 时，DB 放在 out_dir/db 下，避免测试污染仓库目录
        db_dir = out_dir_path / "db"
    else:
        db_dir = ROOT / "_tmp" / "benchmark"

    runs: list[dict[str, Any]] = []
    for mode in modes_list:
        for seed in seeds_list:
            for worker_count in worker_counts_list:
                result = run_single_baseline(
                    worker_count=worker_count,
                    handler_mode=mode,
                    tasks=tasks,
                    seed=seed,
                    io_delay_ms=io_delay_ms,
                    work_dir=db_dir,
                    timeout_s=timeout_s,
                )
                runs.append(result)

    comparisons: list[dict[str, Any]] = []
    for mode in modes_list:
        for worker_count in worker_counts_list:
            group = [
                r for r in runs if r["handler_mode"] == mode and r["worker_count"] == worker_count
            ]
            comparisons.append(
                {
                    "handler_mode": mode,
                    "worker_count": worker_count,
                    "runs": len(group),
                    "avg_run_duration_s": round(fmean(r["run_duration_s"] for r in group), 6),
                    "avg_throughput_tasks_per_s": round(
                        fmean(r["throughput_tasks_per_s"] for r in group), 3
                    ),
                    "avg_latency_p50_ms": round(fmean(r["latency_ms"]["p50"] for r in group), 3),
                    "avg_latency_p95_ms": round(fmean(r["latency_ms"]["p95"] for r in group), 3),
                }
            )

    comparisons_by_mode: dict[str, dict[str, Any]] = {}
    for mode in modes_list:
        avg_tp: dict[int, float | None] = {}
        for wc in (1, 4):
            samples = [
                r["throughput_tasks_per_s"]
                for r in runs
                if r["handler_mode"] == mode and r["worker_count"] == wc
            ]
            avg_tp[wc] = fmean(samples) if samples else None
        tp1, tp4 = avg_tp[1], avg_tp[4]
        speedup = round(tp4 / tp1, 3) if (tp1 is not None and tp4 is not None and tp1 > 0) else None
        comparisons_by_mode[mode] = {
            "speedup_4_vs_1": speedup,
            "explanation_note": EXPLANATION_NOTE,
        }

    all_correctness_passed = all(bool(r["correctness_passed"]) for r in runs)
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "environment": _environment_info(),
        "config": {
            "tasks": tasks,
            "seeds": seeds_list,
            "modes": modes_list,
            "worker_counts": worker_counts_list,
            "io_delay_ms": io_delay_ms,
        },
        "all_correctness_passed": all_correctness_passed,
        "comparisons": comparisons,
        "comparisons_by_mode": comparisons_by_mode,
        "runs": runs,
    }

    out_dir_path.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    _write_json_file(out_dir_path, f"benchmark_{ts}", summary, overwrite=False)
    _write_json_file(out_dir_path, "latest_benchmark", summary, overwrite=True)
    return summary


def _parse_seeds(text: str, parser: argparse.ArgumentParser) -> list[int]:
    """解析逗号分隔的整数种子列表。"""
    parts = [part.strip() for part in text.split(",") if part.strip()]
    if not parts:
        parser.error("--seeds 至少需要一个整数种子")
    try:
        seeds = [int(part) for part in parts]
    except ValueError:
        parser.error(f"--seeds 必须是逗号分隔的整数，收到: {text!r}")
        return []  # pragma: no cover - parser.error 已抛 SystemExit
    for seed in seeds:
        if seed < 0:
            parser.error(f"--seeds 中的种子必须为非负整数，收到: {seed}")
    return seeds


def main(argv: list[str] | None = None) -> int:
    """CLI 入口：运行 1 vs 4 Worker 对比并打印中文汇总表格。"""
    parser = argparse.ArgumentParser(
        description="L1 任务中心 1 vs 4 Worker 参考基准（P4-01 / 计划 9.3，区分正确性门槛与性能观察）"
    )
    parser.add_argument("--tasks", type=int, default=400, help="每轮逻辑任务数（默认 400）")
    parser.add_argument("--seeds", default="101,202", help="逗号分隔随机种子（默认 101,202）")
    parser.add_argument(
        "--io-delay-ms", type=int, default=20, help="io_wait 模式异步等待毫秒数（默认 20）"
    )
    parser.add_argument(
        "--out-dir",
        default=str(ROOT / "docs" / "benchmark_results"),
        help="汇总 JSON 输出目录（默认仓库 docs/benchmark_results）",
    )
    parser.add_argument(
        "--work-dir",
        default=str(ROOT / "_tmp" / "benchmark"),
        help="SQLite 数据库目录（默认仓库 _tmp/benchmark）",
    )
    args = parser.parse_args(argv)
    seeds = _parse_seeds(args.seeds, parser)

    try:
        summary = run_comparison(
            tasks=args.tasks,
            seeds=seeds,
            io_delay_ms=args.io_delay_ms,
            out_dir=args.out_dir,
            work_dir=args.work_dir,
        )
    except AssertionError as exc:
        print(f"正确性门槛未通过（CLI 非零退出）：{exc}", file=sys.stderr)
        return 1

    print("=" * 96)
    print("P4-01 Worker 基准对比结果（正确性门槛与性能观察分开判断）")
    print(
        f"正确性门槛：all_correctness_passed={summary['all_correctness_passed']} "
        "（全部任务 succeeded、attempts_used==1、Handler 每任务恰好调用一次、failed==0、非终态残留==0）"
    )
    print(
        f"性能观察环境：Python {summary['environment']['python_version']} | "
        f"SQLite {summary['environment']['sqlite_version']} | "
        f"CPU 逻辑核 {summary['environment']['cpu_count']} | {summary['environment']['platform']}"
    )
    print(f"配置：{summary['config']}")
    print("延迟口径：latency_ms = finished_at_ms - created_at_ms（含入队窗口的排队 + 完成总延迟）")
    print("-" * 96)
    print(
        f"{'模式(mode)':<10}{'Worker':>8}{'轮数':>6}{'平均执行(s)':>14}{'平均吞吐(/s)':>14}"
        f"{'p50(ms)':>11}{'p95(ms)':>11}"
    )
    for item in summary["comparisons"]:
        print(
            f"{item['handler_mode']:<10}{item['worker_count']:>8}{item['runs']:>6}"
            f"{item['avg_run_duration_s']:>14.3f}{item['avg_throughput_tasks_per_s']:>14.3f}"
            f"{item['avg_latency_p50_ms']:>11.2f}{item['avg_latency_p95_ms']:>11.2f}"
        )
    print("-" * 96)
    for mode in summary["config"]["modes"]:
        info = summary["comparisons_by_mode"][mode]
        speedup = info["speedup_4_vs_1"]
        speedup_text = f"{speedup:.3f}x" if speedup is not None else "N/A（未同时提供 1 与 4 Worker）"
        print(f"模式 {mode}：4 Worker 相对 1 Worker 吞吐加速比 speedup_4_vs_1 = {speedup_text}")
        print(f"  {info['explanation_note']}")
    print(
        "解释参考：SQLite 采用单写者模型，领取与完成确认的写事务仍需串行竞争写锁；"
        "light 模式 Handler 仅让出一次事件循环，线程调度与短事务开销占比高；"
        "io_wait 模式存在异步等待窗口，多 Worker 可重叠等待时间，因此吞吐提升取决于等待与调度/SQLite 开销之比。"
    )
    latest_path = (Path(args.out_dir) / "latest_benchmark.json").resolve()
    print(f"最新汇总 JSON 路径：{latest_path}")
    return 0 if summary["all_correctness_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
