"""P2-06 压力脚本测试（仅在隔离目录运行，所有输出均写入 pytest 临时目录）。"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "load_demo.py"
_spec = importlib.util.spec_from_file_location("load_demo_p206", _SCRIPT_PATH)
assert _spec is not None and _spec.loader is not None
load_demo = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = load_demo
_spec.loader.exec_module(load_demo)


REQUIRED_RESULT_KEYS = {
    "seed",
    "tasks",
    "worker_count",
    "write_effect",
    "python_version",
    "platform",
    "sqlite_version",
    "cpu_count",
    "db_file",
    "enqueue_duration_s",
    "run_duration_s",
    "total_duration_s",
    "throughput_tasks_per_s",
    "handler_calls",
    "max_calls_per_task",
    "duplicate_handler_calls",
    "succeeded_tasks",
    "attempts_total",
    "effects_count",
    "latency_ms",
    "handler_duration_ms",
    "errors",
    "passed",
}


def test_g1_1000_tasks_four_workers_exactly_once(tmp_path: Path) -> None:
    """G1 核心场景：1000 任务、4 Worker 全部成功且各执行一次，延迟与吞吐指标完整。"""
    r = load_demo.run_one_seed(
        seed=2026,
        tasks=1000,
        workers=4,
        work_dir=tmp_path,
        timeout_s=120.0,
    )

    assert r["passed"] is True
    assert r["handler_calls"] == 1000
    assert r["max_calls_per_task"] == 1
    assert r["duplicate_handler_calls"] == 0
    assert r["succeeded_tasks"] == 1000
    assert r["attempts_total"] == 1000
    assert r["effects_count"] == 1000
    assert r["throughput_tasks_per_s"] > 0
    assert r["latency_ms"]["p95"] >= r["latency_ms"]["p50"]
    assert r["latency_ms"]["p99"] >= r["latency_ms"]["p95"]
    assert r["latency_ms"]["max"] >= r["latency_ms"]["p99"]
    assert REQUIRED_RESULT_KEYS <= set(r)
    assert set(r["errors"]) == {
        "executor_failed",
        "timeouts",
        "stale_ignored",
        "infra_errors",
        "duplicate_tasks_in_db",
    }
    assert r["errors"]["executor_failed"] == 0
    assert r["errors"]["timeouts"] == 0
    assert r["errors"]["duplicate_tasks_in_db"] == 0

    # 机器可读 JSON 兼容（不允许 NaN/Infinity），且数据库文件在临时目录内
    round_trip = json.loads(json.dumps(r, ensure_ascii=False, allow_nan=False))
    assert round_trip["seed"] == 2026
    assert Path(r["db_file"]).parent == tmp_path.resolve()


def test_multi_seed_run_writes_machine_readable_and_history(tmp_path: Path) -> None:
    """多种子运行落盘 JSON 可解析、每个种子独立成档，重复运行不覆盖旧记录。"""
    out_dir = tmp_path / "out"
    s1 = load_demo.run_seeds([101, 102], tasks=80, workers=4, out_dir=out_dir)

    assert s1["all_passed"] is True
    assert s1["run_count"] == 2
    assert s1["seeds"] == [101, 102]
    assert s1["tasks_per_run"] == 80
    assert s1["workers"] == 4
    assert [r["seed"] for r in s1["runs"]] == [101, 102]
    assert all(r["passed"] and r["handler_calls"] == 80 for r in s1["runs"])

    latest_file = out_dir / "latest_summary.json"
    assert latest_file.is_file()
    assert json.loads(latest_file.read_text(encoding="utf-8")) == s1

    seed_101_files = list(out_dir.glob("load_seed_101_*.json"))
    seed_102_files = list(out_dir.glob("load_seed_102_*.json"))
    assert len(seed_101_files) == 1
    assert len(seed_102_files) == 1
    for path in seed_101_files + seed_102_files:
        data = json.loads(path.read_text(encoding="utf-8"))
        assert data["passed"] is True
        assert data["tasks"] == 80

    # 数据库默认放在 out_dir/"db" 子目录，不污染仓库 _tmp 或 docs
    assert (out_dir / "db" / "load_seed_101.db").is_file()
    assert (out_dir / "db" / "load_seed_102.db").is_file()

    # 同一 out_dir 用相同种子再跑一次：同名 DB 会重建，但 JSON 历史绝不覆盖
    before_files = {p.name: p.read_text(encoding="utf-8") for p in out_dir.glob("*.json")}
    s2 = load_demo.run_seeds([101, 102], tasks=80, workers=4, out_dir=out_dir)
    assert s2["all_passed"] is True

    assert len(list(out_dir.glob("load_seed_101_*.json"))) == 2
    assert len(list(out_dir.glob("load_seed_102_*.json"))) == 2
    assert len(list(out_dir.glob("summary_*.json"))) == 2
    assert json.loads(latest_file.read_text(encoding="utf-8")) == s2

    # 旧记录内容逐字节保持不变，所有 JSON 文件均可解析
    for name, old_text in before_files.items():
        if name != "latest_summary.json":
            assert (out_dir / name).read_text(encoding="utf-8") == old_text
    for path in out_dir.glob("*.json"):
        json.loads(path.read_text(encoding="utf-8"))


def test_cli_argument_parsing_and_small_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """CLI 解析 --seeds 等参数，小规模跑通返回 0 并输出 PASS 与种子信息。"""
    cli_out = tmp_path / "cli_out"
    cli_db = tmp_path / "cli_db"
    rc = load_demo.main(
        [
            "--tasks",
            "40",
            "--workers",
            "4",
            "--seeds",
            "5,6",
            "--out-dir",
            str(cli_out),
            "--work-dir",
            str(cli_db),
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "PASS" in out
    assert "种子" in out
    assert "5" in out and "6" in out

    summary = json.loads((cli_out / "latest_summary.json").read_text(encoding="utf-8"))
    assert summary["seeds"] == [5, 6]
    assert summary["tasks_per_run"] == 40
    assert summary["workers"] == 4
    assert summary["all_passed"] is True
    assert (cli_db / "load_seed_5.db").is_file()
    assert (cli_db / "load_seed_6.db").is_file()


def test_write_effect_false_skips_effect_writes(tmp_path: Path) -> None:
    """关闭效果写入时任务仍恰好成功一次，effects 表为 0 行。"""
    r = load_demo.run_one_seed(
        seed=7,
        tasks=20,
        workers=4,
        work_dir=tmp_path,
        timeout_s=60.0,
        write_effect=False,
    )
    assert r["passed"] is True
    assert r["write_effect"] is False
    assert r["effects_count"] == 0
    assert r["handler_calls"] == 20
    assert r["succeeded_tasks"] == 20
