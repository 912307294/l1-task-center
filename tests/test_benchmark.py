"""P4-01 Worker 基准脚本快速测试（全部输出显式隔离到 tmp_path）。"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "benchmark_workers.py"
_spec = importlib.util.spec_from_file_location("benchmark_workers_p401", _SCRIPT_PATH)
assert _spec is not None and _spec.loader is not None
benchmark = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = benchmark
_spec.loader.exec_module(benchmark)


def test_single_baseline_light_one_and_four_workers(tmp_path: Path) -> None:
    """light 模式下 1 与 4 Worker 小样本运行：正确性门槛通过且指标完整可读。"""
    r1 = benchmark.run_single_baseline(
        worker_count=1, handler_mode="light", tasks=20, seed=7, work_dir=tmp_path
    )
    r4 = benchmark.run_single_baseline(
        worker_count=4, handler_mode="light", tasks=20, seed=7, work_dir=tmp_path
    )

    for r in (r1, r4):
        assert r["correctness_passed"] is True
        assert r["handler_calls"] == 20
        assert r["succeeded_tasks"] == 20
        assert r["max_calls_per_task"] == 1
        assert r["throughput_tasks_per_s"] > 0
        assert r["latency_ms"]["p95"] >= r["latency_ms"]["p50"]
        assert r["errors"]["failed"] == 0

    # 两个 worker_count 的独立 DB 均落在指定 work_dir 内
    assert len(list(tmp_path.glob("bench_light_w*_seed7.db"))) == 2
    assert r1["worker_count"] == 1
    assert r4["worker_count"] == 4
    # 确认返回结果为严格 JSON 兼容（无 NaN/Infinity）
    json.dumps([r1, r4], ensure_ascii=False, allow_nan=False)


def test_comparison_writes_latest_and_preserves_history(tmp_path: Path) -> None:
    """run_comparison 汇总字段完整、latest 可读，连续两次运行历史时间戳文件互不覆盖。"""
    out_dir = tmp_path / "out"
    work_dir = tmp_path / "db"

    s1 = benchmark.run_comparison(
        tasks=20,
        seeds=[7],
        modes=["light", "io_wait"],
        worker_counts=[1, 4],
        io_delay_ms=5,
        out_dir=out_dir,
        work_dir=work_dir,
    )

    assert s1["all_correctness_passed"] is True
    assert len(s1["comparisons"]) == 4
    assert len(s1["runs"]) == 4
    assert set(s1["comparisons_by_mode"]) == {"light", "io_wait"}
    for mode in ("light", "io_wait"):
        entry = s1["comparisons_by_mode"][mode]
        assert "speedup_4_vs_1" in entry
        assert entry["speedup_4_vs_1"] is not None
        assert entry["speedup_4_vs_1"] > 0

    latest_file = out_dir / "latest_benchmark.json"
    assert latest_file.is_file()
    latest_data = json.loads(latest_file.read_text(encoding="utf-8"))
    assert latest_data == s1

    history_before = {p.name: p.read_text(encoding="utf-8") for p in out_dir.glob("benchmark_*.json")}
    assert len(history_before) == 1

    # 紧接第二次运行（很可能落在同一秒内），历史快照仍不得互相覆盖
    s2 = benchmark.run_comparison(
        tasks=20,
        seeds=[7],
        modes=["light", "io_wait"],
        worker_counts=[1, 4],
        io_delay_ms=5,
        out_dir=out_dir,
        work_dir=work_dir,
    )
    assert s2["all_correctness_passed"] is True

    history_after = {p.name: p.read_text(encoding="utf-8") for p in out_dir.glob("benchmark_*.json")}
    assert len(history_after) == 2
    for name, old_text in history_before.items():
        assert history_after[name] == old_text
    for path in out_dir.glob("benchmark_*.json"):
        json.loads(path.read_text(encoding="utf-8"))
    assert json.loads(latest_file.read_text(encoding="utf-8")) == s2
