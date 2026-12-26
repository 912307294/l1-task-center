"""P4-02/P4-03 故障演示脚本（scripts/fault_demo.py）自动回归测试。"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _load_fault_demo_module():
    path = ROOT / "scripts" / "fault_demo.py"
    spec = importlib.util.spec_from_file_location("fault_demo_script", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def test_fault_demo_script_all_scenarios_pass(tmp_path: Path):
    mod = _load_fault_demo_module()
    result = mod.run_all_demos(tmp_path)
    assert result["all_passed"] is True
    assert result["scenario_count"] == 5
    by_name = {s["name"]: s for s in result["scenarios"]}

    s1 = by_name["临时故障自动重试后成功"]
    assert s1["attempt_statuses"] == ["failed_retryable", "failed_retryable", "succeeded"]

    s2 = by_name["死信隔离与人工重投恢复"]
    assert s2["dead_letter_before"]["status"] == "dead_letter"
    assert s2["final_status"] == "succeeded" and s2["attempt_no_sequence"] == [1, 2, 3]

    s3 = by_name["确认丢失窗口的效果幂等与旧凭条拦截"]
    assert s3["effects_rows_in_db"] == 1 and s3["effect_key_equals_task_id"] is True
    assert s3["old_attempt_id_complete_accepted"] is False

    s4 = by_name["运行中取消拦截迟到成功确认"]
    assert s4["final_status"] == "cancelled" and s4["late_complete_returned"] is False

    s5 = by_name["非幂等外部系统反例（边界诚实说明）"]
    assert s5["external_charge_count"] == 2 and s5["external_total_amount"] == 200


def test_fault_demo_repeatable_in_same_directory(tmp_path: Path):
    """同一目录连续运行两次必须都在全新库上执行，不能命中上一次遗留的幂等键。"""
    mod = _load_fault_demo_module()
    first = mod.run_all_demos(tmp_path)
    second = mod.run_all_demos(tmp_path)
    assert first["all_passed"] is True and second["all_passed"] is True
    assert second["scenario_count"] == 5


def test_fault_demo_cli_exit_zero_and_writes_json(tmp_path: Path):
    mod = _load_fault_demo_module()
    out = tmp_path / "out" / "result.json"
    code = mod.main(["--work-dir", str(tmp_path / "db"), "--out", str(out)])
    assert code == 0 and out.is_file()
    import json

    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["all_passed"] is True
