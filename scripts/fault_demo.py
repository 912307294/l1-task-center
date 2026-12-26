"""L1 故障演示脚本（P4-02 故障演示说明的可执行载体，P4-03 演示证据来源）。

用真实 TaskStore、WorkerPool、RetryPolicy 和 EffectSink 演示五个经典故障与恢复场景：
1. 临时故障自动重试后成功（flaky 前 2 次失败、第 3 次成功）
2. 死信隔离与人工重投恢复（预算耗尽进死信 -> 人工加预算 + 修复业务开关 -> 重投成功，旧账保留）
3. “效果已写但确认丢失”窗口（第二次尝试出现但效果表仍 1 行）与旧凭条拦截
4. 运行中外部取消拦截迟到成功确认（取消不可被迟到回调覆盖）
5. 非幂等外部网关反例（相同窗口下外部真实扣款 2 次，说明 L1 不承诺任意外部系统 exactly-once）

用法（在仓库根目录下）：
    .venv\\Scripts\\python.exe scripts\\fault_demo.py
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.clock import FakeClock  # noqa: E402
from app.effects import EffectSink  # noqa: E402
from app.errors import InvalidTaskStateError  # noqa: E402
from app.executor import WorkerPool  # noqa: E402
from app.handlers import HandlerContext, HandlerRegistry  # noqa: E402
from app.model import AttemptStatus, TaskStatus  # noqa: E402
from app.policy import HandlerTimeoutError, PermanentHandlerError, RetryPolicy, RetryableHandlerError  # noqa: E402
from app.store import TaskStore  # noqa: E402

START_MS = 1_700_000_000_000


def _scenario_1_retry_recovers(work_dir: Path) -> dict:
    clock = FakeClock(START_MS)
    store = TaskStore(work_dir / "s1_retry.db", clock=clock)
    reg = HandlerRegistry()

    async def flaky(ctx: HandlerContext):
        if ctx.attempt_no <= 2:
            raise RetryableHandlerError(f"模拟下游 503（第 {ctx.attempt_no} 次）")
        return {"ok": True}

    reg.register("flaky_demo", flaky)
    pool = WorkerPool(
        store, reg, worker_count=2,
        retry_policy=RetryPolicy(base_delay_ms=100, backoff_cap_ms=200),
        rng=random.Random(42), poll_interval_ms=2,
    )
    task = store.create_task(idempotency_key="fault-s1", name="临时抖动单", handler="flaky_demo", payload={}, max_attempts=3).task
    stats = asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))
    atts = store.list_attempts(task.id)
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.SUCCEEDED and final.attempts_used == 3
    assert [a.status for a in atts] == [AttemptStatus.FAILED_RETRYABLE, AttemptStatus.FAILED_RETRYABLE, AttemptStatus.SUCCEEDED]
    return {
        "name": "临时故障自动重试后成功",
        "passed": True,
        "task_id": task.id,
        "final_status": final.status.value,
        "attempts_used": final.attempts_used,
        "attempt_statuses": [a.status.value for a in atts],
        "stale_ignored": stats.stale_ignored,
    }


def _scenario_2_dead_letter_redrive(work_dir: Path) -> dict:
    clock = FakeClock(START_MS)
    store = TaskStore(work_dir / "s2_redrive.db", clock=clock)
    reg = HandlerRegistry()
    fixed = {"flag": False}

    async def repairable(ctx: HandlerContext):
        if fixed["flag"]:
            return {"repaired": True}
        raise RetryableHandlerError("故障未排除，继续失败")

    reg.register("repairable", repairable)
    pool = WorkerPool(store, reg, worker_count=2, retry_policy=RetryPolicy(base_delay_ms=50, backoff_cap_ms=50), rng=random.Random(1), poll_interval_ms=2)
    task = store.create_task(idempotency_key="fault-s2", name="反复故障单", handler="repairable", payload={}, max_attempts=2).task

    asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))
    dead = store.get_task(task.id)
    assert dead is not None and dead.status == TaskStatus.DEAD_LETTER and dead.attempts_used == 2

    # 死信状态绝不自动被领取
    clock.advance_ms(10_000)
    assert store.claim_task("nobody") is None

    # 非法重投保护：先验证非死信状态会被拒
    normal = store.create_task(idempotency_key="fault-s2-normal", name="正常单", handler="repairable", payload={}).task
    rejected_non_dead = False
    try:
        store.redrive_task(normal.id)
    except InvalidTaskStateError:
        rejected_non_dead = True
    assert rejected_non_dead

    # 人工重投加 2 次预算并修好故障开关 -> 第 3 次尝试成功
    fixed["flag"] = True
    redriven = store.redrive_task(task.id, extra_attempts=2, actor="值班工程师")
    asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))
    final = store.get_task(task.id)
    atts = store.list_attempts(task.id)
    redrive_events = [e for e in store.list_events(limit=100) if e.event_type == "task_redrive"]
    assert final is not None and final.status == TaskStatus.SUCCEEDED
    assert redriven.max_attempts == 4 and final.attempts_used == 3
    assert [a.attempt_no for a in atts] == [1, 2, 3]  # 编号连续，旧记录全保留
    assert len(redrive_events) == 1 and redrive_events[0].payload["actor"] == "值班工程师"

    # 正常排队单也顺手跑完，保持库整洁
    asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))
    return {
        "name": "死信隔离与人工重投恢复",
        "passed": True,
        "dead_letter_before": {"status": dead.status.value, "attempts_used": dead.attempts_used, "max_attempts": dead.max_attempts},
        "after_redrive": {"max_attempts": redriven.max_attempts, "actor": redrive_events[0].payload["actor"]},
        "final_status": final.status.value,
        "final_attempts_used": final.attempts_used,
        "attempt_no_sequence": [a.attempt_no for a in atts],
        "non_dead_redrive_rejected": rejected_non_dead,
    }


def _scenario_3_lost_ack_and_stale_token(work_dir: Path) -> dict:
    clock = FakeClock(START_MS)
    store = TaskStore(work_dir / "s3_lost_ack.db", clock=clock)
    sink = EffectSink(store)
    reg = HandlerRegistry()
    first_attempt_id = {"id": None}

    async def with_effect(ctx: HandlerContext):
        res = sink.record_effect(effect_key=ctx.stable_effect_key, task_id=ctx.task_id, result={"invoice": "INV-ONCE-99"})
        if ctx.attempt_no == 1:
            first_attempt_id["id"] = ctx.attempt_id
            assert res.inserted is True
            raise HandlerTimeoutError("效果已写，返回前确认丢失")
        assert res.inserted is False
        return res.effect.result

    reg.register("with_effect", with_effect)
    pool = WorkerPool(store, reg, worker_count=2, retry_policy=RetryPolicy(base_delay_ms=60, backoff_cap_ms=60), rng=random.Random(9), poll_interval_ms=2)
    task = store.create_task(idempotency_key="fault-s3", name="效果确认丢失单", handler="with_effect", payload={}, max_attempts=3).task
    asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))

    eff_list = sink.list_effects()
    assert len(eff_list) == 1 and eff_list[0].effect_key == task.id
    stale_ok = store.complete_attempt(task.id, first_attempt_id["id"])
    stale_fail = store.fail_attempt(task.id, first_attempt_id["id"], error_kind="permanent", error_message="旧凭条迟到")
    assert stale_ok is False and stale_fail is False
    assert store.get_task(task.id).status == TaskStatus.SUCCEEDED  # 终态没被旧凭条改写

    return {
        "name": "确认丢失窗口的效果幂等与旧凭条拦截",
        "passed": True,
        "attempts_count": len(store.list_attempts(task.id)),
        "attempt_statuses": [a.status.value for a in store.list_attempts(task.id)],
        "effects_rows_in_db": len(eff_list),
        "effect_key_equals_task_id": eff_list[0].effect_key == task.id,
        "old_attempt_id_complete_accepted": stale_ok,
        "old_attempt_id_fail_accepted": stale_fail,
    }


def _scenario_4_cooperative_cancel(work_dir: Path) -> dict:
    clock = FakeClock(START_MS)
    store = TaskStore(work_dir / "s4_cancel.db", clock=clock)
    task = store.create_task(idempotency_key="fault-s4", name="执行中被取消单", handler="builtin_ok", payload={}, max_attempts=3).task
    claim = store.claim_task("w-slow")
    assert claim is not None
    cancelled = store.cancel_task(task.id, actor="监控页操作员", reason="用户主动取消")
    late_ok = store.complete_attempt(task.id, claim.attempt_id)
    after = store.get_task(task.id)
    assert cancelled.status == TaskStatus.CANCELLED and late_ok is False
    assert after is not None and after.status == TaskStatus.CANCELLED
    return {
        "name": "运行中取消拦截迟到成功确认",
        "passed": True,
        "status_after_cancel": cancelled.status.value,
        "late_complete_returned": late_ok,
        "final_status": after.status.value,
        "note": "取消只保证状态不被迟到回调改写，不能强行中止不配合的外部代码",
    }


def _scenario_5_non_idempotent_counterexample(work_dir: Path) -> dict:
    clock = FakeClock(START_MS)
    store = TaskStore(work_dir / "s5_non_idem.db", clock=clock)
    reg = HandlerRegistry()
    external_ledger = []  # 外部系统自己的账本：不认幂等键，每调一次真实记一笔新流水

    async def external_charge(ctx: HandlerContext):
        external_ledger.append({"receipt": uuid4().hex[:10], "amount": 100})
        if ctx.attempt_no == 1:
            raise HandlerTimeoutError("外部已扣款，确认回执丢失")
        return {"charged": True}

    reg.register("ext_charge", external_charge)
    pool = WorkerPool(store, reg, worker_count=2, retry_policy=RetryPolicy(base_delay_ms=30, backoff_cap_ms=30), rng=random.Random(3), poll_interval_ms=2)
    task = store.create_task(idempotency_key="fault-s5", name="外部扣款单", handler="ext_charge", payload={}, max_attempts=3).task
    asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))

    assert store.get_task(task.id).status == TaskStatus.SUCCEEDED
    assert len(external_ledger) == 2  # 反例成立：外部真的扣了两次
    return {
        "name": "非幂等外部系统反例（边界诚实说明）",
        "passed": True,
        "task_final_status": store.get_task(task.id).status.value,
        "external_charge_count": len(external_ledger),
        "external_total_amount": sum(x["amount"] for x in external_ledger),
        "conclusion": "任务虽然最终成功，外部却真实发生 2 次扣款——L1 只承诺配合幂等键的效果接收器不重复，不承诺任意外部系统 exactly-once",
    }


def run_all_demos(work_dir: str | Path) -> dict:
    wd = Path(work_dir)
    wd.mkdir(parents=True, exist_ok=True)
    # 清理所有演示场景的旧数据库文件（含 WAL/SHM），保证同一默认目录重复运行也在全新库上执行，
    # 不会命中上一次演示遗留的 idempotency_key 而拿到旧的已完成任务。
    for db_name in ("s1_retry.db", "s2_redrive.db", "s3_lost_ack.db", "s4_cancel.db", "s5_non_idem.db"):
        for suffix in ("", "-wal", "-shm", "-journal"):
            target = wd / f"{db_name}{suffix}"
            if target.exists():
                target.unlink()

    scenarios = [
        _scenario_1_retry_recovers(wd),
        _scenario_2_dead_letter_redrive(wd),
        _scenario_3_lost_ack_and_stale_token(wd),
        _scenario_4_cooperative_cancel(wd),
        _scenario_5_non_idempotent_counterexample(wd),
    ]
    return {"all_passed": all(s["passed"] for s in scenarios), "scenario_count": len(scenarios), "scenarios": scenarios}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="L1 故障与恢复场景演示")
    parser.add_argument("--work-dir", default=str(ROOT / "_tmp" / "fault_demo"), help="临时数据库目录（默认仓库 _tmp/fault_demo）")
    parser.add_argument("--out", default=str(ROOT / "docs" / "fault_demo_results" / "latest_fault_demo.json"), help="结果 JSON 输出路径")
    args = parser.parse_args(argv)

    result = run_all_demos(args.work_dir)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    for idx, s in enumerate(result["scenarios"], 1):
        print(f"[场景 {idx}] {s['name']} -> PASS")
        for k, v in s.items():
            if k not in ("name", "passed"):
                print(f"    {k}: {v}")
    print(f"全部 {result['scenario_count']} 个故障演示场景通过，结果 JSON：{out_path}")
    return 0 if result["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
