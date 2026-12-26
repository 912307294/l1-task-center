"""P2-06 压力演示脚本：四 Worker 竞争执行 1000 个逻辑任务，验证恰好一次与零丢失。

延迟口径说明：
- latency_ms：任务 finished_at_ms - created_at_ms，即从创建到完成的排队+执行总延迟（毫秒）。
- handler_duration_ms：Handler 函数内部自身耗时（含让出事件循环与可选的效果写入，毫秒）。

直接运行示例（仓库根目录下）：
    .venv\\Scripts\\python.exe scripts\\load_demo.py --tasks 1000 --workers 4 --seeds 11,22,33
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
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.clock import SystemClock  # noqa: E402
from app.effects import EffectSink  # noqa: E402
from app.executor import WorkerPool  # noqa: E402
from app.handlers import HandlerContext, HandlerRegistry  # noqa: E402
from app.store import TaskStore  # noqa: E402

HANDLER_NAME = "load_ok"
ENQUEUE_THREADS = 16
DEFAULT_TIMEOUT_S = 180.0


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
    """汇总 p50/p95/p99（及可选 max）分位值，单位毫秒。"""
    ordered = sorted(float(v) for v in values)
    summary = {
        "p50": round(_percentile(ordered, 0.50), 3),
        "p95": round(_percentile(ordered, 0.95), 3),
        "p99": round(_percentile(ordered, 0.99), 3),
    }
    if include_max:
        summary["max"] = round(ordered[-1], 3) if ordered else 0.0
    return summary


def _write_json_file(directory: Path, stem: str, payload: dict[str, Any], *, overwrite: bool = False) -> Path:
    """写机器可读 JSON；非覆盖模式下重名自动追加序号，保留全部历史记录。"""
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
    raise RuntimeError(f"无法为 {directory / stem} 分配不重名的结果文件名")


def _clean_sqlite_files(db_path: Path) -> None:
    """清理旧数据库及其 WAL/SHM 伴随文件，保证每个种子从全新文件开始。"""
    for suffix in ("", "-wal", "-shm"):
        target = Path(str(db_path) + suffix)
        target.unlink(missing_ok=True)


def run_one_seed(
    seed: int,
    *,
    tasks: int = 1000,
    workers: int = 4,
    work_dir: str | Path | None = None,
    timeout_s: float = DEFAULT_TIMEOUT_S,
    write_effect: bool = True,
) -> dict[str, Any]:
    """在全新 SQLite 数据库上执行单种子压力测试并做恰好一次硬核验。

    返回机器可读 JSON 兼容字典；任何硬核验项不满足都会抛出 AssertionError。
    """
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise TypeError("seed 必须是整数")
    if isinstance(tasks, bool) or not isinstance(tasks, int) or tasks < 1:
        raise ValueError("tasks 必须是 >= 1 的整数")
    if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
        raise ValueError("workers 必须是 >= 1 的整数")
    if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or timeout_s <= 0:
        raise ValueError("timeout_s 必须是正数")

    overall_start = time.perf_counter()
    work_dir_path = Path(work_dir) if work_dir is not None else ROOT / "_tmp" / "load_demo"
    work_dir_path.mkdir(parents=True, exist_ok=True)
    db_path = (work_dir_path / f"load_seed_{seed}.db").resolve()
    _clean_sqlite_files(db_path)

    store = TaskStore(db_path, clock=SystemClock())
    registry = HandlerRegistry()

    per_task_calls: dict[str, int] = {}
    handler_durations_ms: list[float] = []
    handler_calls = 0

    async def load_ok(ctx: HandlerContext) -> dict[str, Any]:
        nonlocal handler_calls
        start_s = time.perf_counter()
        # 单事件循环内执行，计数器递增之间无 await，天然安全
        per_task_calls[ctx.task_id] = per_task_calls.get(ctx.task_id, 0) + 1
        handler_calls += 1
        try:
            # 让出事件循环制造协程交错；不使用非零亚毫秒 sleep，避免 Windows 时钟粒度放大耗时
            await asyncio.sleep(0)
            if write_effect:
                # 同步 SQLite 写入放到线程执行，避免阻塞事件循环拖慢其它 Worker 的领取与确认
                await asyncio.to_thread(
                    EffectSink(ctx.store).record_effect,
                    effect_key=ctx.stable_effect_key,
                    task_id=ctx.task_id,
                    result={"seed": seed, "task_key": ctx.stable_effect_key},
                )
            return {"ok": True, "task_id": ctx.task_id}
        finally:
            handler_durations_ms.append((time.perf_counter() - start_s) * 1000.0)

    registry.register(HANDLER_NAME, load_ok)

    # 用种子打乱并发投递顺序，使不同种子具有不同入队交错序列
    order = list(range(tasks))
    random.Random(seed).shuffle(order)

    def create_one(i: int):
        return store.create_task(
            idempotency_key=f"load-{seed}-{i}",
            name=f"load-task-{i}",
            handler=HANDLER_NAME,
            payload={"seed": seed, "index": i},
            priority=0,
            max_attempts=3,
            delay_ms=0,
        )

    enqueue_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=ENQUEUE_THREADS) as executor:
        enqueue_results = list(executor.map(create_one, order))
    enqueue_duration_s = time.perf_counter() - enqueue_start

    pool = WorkerPool(store, registry, worker_count=workers, poll_interval_ms=5)
    run_start = time.perf_counter()
    stats = asyncio.run(pool.run_until_idle(advance_clock=False, timeout_s=float(timeout_s)))
    run_duration_s = time.perf_counter() - run_start

    # 核验阶段直接查询独立只读用途连接，避免分页接口 200 条上限截断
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
        dead_letter_tasks = int(
            conn.execute("SELECT COUNT(*) FROM tasks WHERE status = 'dead_letter'").fetchone()[0]
        )
        cancelled_tasks = int(
            conn.execute("SELECT COUNT(*) FROM tasks WHERE status = 'cancelled'").fetchone()[0]
        )
        attempts_total = int(conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0])
        running_attempts = int(
            conn.execute("SELECT COUNT(*) FROM attempts WHERE status = 'running'").fetchone()[0]
        )
        duplicate_tasks_in_db = int(
            conn.execute(
                "SELECT COALESCE(SUM(cnt - 1), 0) FROM ("
                "SELECT COUNT(*) AS cnt FROM tasks GROUP BY idempotency_key HAVING COUNT(*) > 1)"
            ).fetchone()[0]
        )
        effects_count = int(conn.execute("SELECT COUNT(*) FROM effects").fetchone()[0])
        latency_samples = [
            float(row[0])
            for row in conn.execute(
                "SELECT finished_at_ms - created_at_ms FROM tasks "
                "WHERE status = 'succeeded' AND finished_at_ms IS NOT NULL"
            ).fetchall()
        ]
        integrity_row = conn.execute("PRAGMA integrity_check").fetchone()
        integrity_check = str(integrity_row[0]) if integrity_row is not None else ""

    max_calls_per_task = max(per_task_calls.values(), default=0)
    duplicate_handler_calls = handler_calls - len(per_task_calls)
    created_true_count = sum(1 for r in enqueue_results if r.created)

    checks = {
        "enqueue_created_true": created_true_count == tasks,
        "handler_calls_eq_tasks": handler_calls == tasks,
        "max_calls_per_task_eq_1": max_calls_per_task == 1 and len(per_task_calls) == tasks,
        "db_count_eq_tasks": db_task_count == tasks,
        "succeeded_eq_tasks": succeeded_tasks == tasks,
        "attempts_used_all_1": bad_attempt_tasks == 0 and attempts_total == tasks,
        "non_terminal_zero": non_terminal_tasks == 0 and cancelled_tasks == 0 and running_attempts == 0,
        "dead_letter_zero": dead_letter_tasks == 0,
        "effects_exact": effects_count == (tasks if write_effect else 0),
        "pool_claimed_eq_tasks": pool.stats.claimed == tasks and stats.claimed == tasks,
        "pool_succeeded_eq_tasks": pool.stats.succeeded == tasks and stats.succeeded == tasks,
        "no_executor_failure": stats.failed == 0 and stats.unknown_handlers == 0,
        "duplicate_tasks_in_db_zero": duplicate_tasks_in_db == 0,
        "integrity_check_ok": integrity_check.lower() == "ok",
    }
    failed_checks = [name for name, ok in checks.items() if not ok]
    passed = not failed_checks
    assert passed, f"seed={seed} 压力硬核验未通过: {', '.join(failed_checks)}"

    total_duration_s = time.perf_counter() - overall_start
    return {
        "seed": seed,
        "tasks": tasks,
        "worker_count": workers,
        "write_effect": bool(write_effect),
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "sqlite_version": sqlite3.sqlite_version,
        "cpu_count": os.cpu_count(),
        "db_file": str(db_path),
        "enqueue_duration_s": enqueue_duration_s,
        "run_duration_s": run_duration_s,
        "total_duration_s": total_duration_s,
        "throughput_tasks_per_s": tasks / run_duration_s,
        "handler_calls": handler_calls,
        "max_calls_per_task": max_calls_per_task,
        "duplicate_handler_calls": duplicate_handler_calls,
        "succeeded_tasks": succeeded_tasks,
        "attempts_total": attempts_total,
        "effects_count": effects_count,
        "latency_ms": _percentile_summary(latency_samples, include_max=True),
        "handler_duration_ms": _percentile_summary(handler_durations_ms, include_max=False),
        "errors": {
            "executor_failed": stats.failed,
            "timeouts": stats.timeouts,
            "stale_ignored": stats.stale_ignored,
            "infra_errors": stats.infra_errors,
            "duplicate_tasks_in_db": duplicate_tasks_in_db,
        },
        "passed": True,
    }


def run_seeds(
    seeds: list[int],
    *,
    tasks: int = 1000,
    workers: int = 4,
    out_dir: str | Path | None = None,
    timeout_s: float = DEFAULT_TIMEOUT_S,
    work_dir: str | Path | None = None,
) -> dict[str, Any]:
    """按顺序对每个种子用全新数据库执行压力测试，落盘单种子与汇总 JSON 历史记录。

    不显式传 work_dir 时：显式指定了 out_dir 则把数据库放到 out_dir/"db" 下，
    否则（CLI 默认场景）放到仓库 _tmp/load_demo 下，避免测试污染正式目录。
    """
    seeds_list = list(seeds)
    out_dir_path = Path(out_dir) if out_dir is not None else ROOT / "docs" / "load_results"
    if work_dir is not None:
        db_dir = Path(work_dir)
    elif out_dir is not None:
        db_dir = out_dir_path / "db"
    else:
        db_dir = ROOT / "_tmp" / "load_demo"
    out_dir_path.mkdir(parents=True, exist_ok=True)

    runs: list[dict[str, Any]] = []
    for seed in seeds_list:
        result = run_one_seed(
            int(seed),
            tasks=tasks,
            workers=workers,
            work_dir=db_dir,
            timeout_s=timeout_s,
        )
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        _write_json_file(out_dir_path, f"load_seed_{result['seed']}_{ts}", result, overwrite=False)
        runs.append(result)

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "all_passed": all(r["passed"] for r in runs),
        "run_count": len(runs),
        "seeds": seeds_list,
        "tasks_per_run": tasks,
        "workers": workers,
        "runs": runs,
    }
    summary_ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    _write_json_file(out_dir_path, f"summary_{summary_ts}", summary, overwrite=False)
    _write_json_file(out_dir_path, "latest_summary", summary, overwrite=True)
    return summary


def _parse_seeds(text: str, parser: argparse.ArgumentParser) -> list[int]:
    """把逗号分隔的种子参数解析为整数列表。"""
    parts = [part.strip() for part in text.split(",") if part.strip()]
    if not parts:
        parser.error("--seeds 至少需要一个整数种子")
    try:
        return [int(part) for part in parts]
    except ValueError:
        parser.error(f"--seeds 必须是逗号分隔的整数，收到: {text!r}")
        return []  # pragma: no cover - parser.error 已抛 SystemExit


def main(argv: list[str] | None = None) -> int:
    """CLI 入口：解析参数、执行多种子压力测试并打印中文摘要表格。"""
    parser = argparse.ArgumentParser(description="L1 任务中心 1000 任务四 Worker 压力演示（G1/P2-06）")
    parser.add_argument("--tasks", type=int, default=1000, help="每个种子的逻辑任务数（默认 1000）")
    parser.add_argument("--workers", type=int, default=4, help="并发 Worker 协程数（默认 4）")
    parser.add_argument("--seeds", default="11,22,33", help="逗号分隔随机种子（默认 11,22,33）")
    parser.add_argument(
        "--out-dir",
        default=str(ROOT / "docs" / "load_results"),
        help="JSON 结果输出目录（默认仓库 docs/load_results）",
    )
    parser.add_argument(
        "--work-dir",
        default=str(ROOT / "_tmp" / "load_demo"),
        help="SQLite 数据库目录（默认仓库 _tmp/load_demo）",
    )
    args = parser.parse_args(argv)
    seeds = _parse_seeds(args.seeds, parser)

    summary = run_seeds(
        seeds,
        tasks=args.tasks,
        workers=args.workers,
        out_dir=args.out_dir,
        work_dir=args.work_dir,
    )

    out_dir_path = Path(args.out_dir)
    latest_path = out_dir_path / "latest_summary.json"
    print("压力测试结果（latency 口径：finished_at_ms - created_at_ms，排队+完成总延迟）：")
    print(
        f"{'种子(seed)':<12}{'任务数':>8}{'Worker':>8}{'执行秒':>10}{'吞吐/s':>12}"
        f"{'p50(ms)':>10}{'p95(ms)':>10}{'Handler调用':>14}{'结果':>8}"
    )
    for r in summary["runs"]:
        status_text = "PASS" if r["passed"] else "FAIL"
        print(
            f"{r['seed']:<12}{r['tasks']:>8}{r['worker_count']:>8}"
            f"{r['run_duration_s']:>10.3f}{r['throughput_tasks_per_s']:>12.2f}"
            f"{r['latency_ms']['p50']:>10.2f}{r['latency_ms']['p95']:>10.2f}"
            f"{r['handler_calls']:>14}{status_text:>8}"
        )

    overall_text = "PASS（全部种子通过）" if summary["all_passed"] else "FAIL（存在未通过种子）"
    print(f"全部种子总结果：{overall_text}，共 {summary['run_count']} 个种子，all_passed={summary['all_passed']}")
    print(f"最新汇总 JSON 路径：{latest_path.resolve()}")
    return 0 if summary["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
