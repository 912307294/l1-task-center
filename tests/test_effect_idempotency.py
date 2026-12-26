"""P2-04 受控幂等效果接收器与丢失确认窗口（G5）测试。

契约重点：
- Handler 先以稳定效果键写受控效果表，再向 Worker 返回成功；
- 在“效果已提交、任务成功确认尚未写”的窗口注入异常、真实协程取消或外部取消；
- 重试会出现第二次尝试，但效果表该逻辑任务只有一个稳定键、一行结果（首次结果不被覆盖）；
- 非幂等外部接收器在同样窗口会产生真实重复副作用（反例记录，不外推 exactly-once）。
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from uuid import uuid4

import pytest

from app.clock import FakeClock
from app.effects import EffectRecord, EffectSink
from app.errors import EffectConflictError
from app.executor import WorkerPool
from app.handlers import HandlerContext, HandlerRegistry, create_default_registry
from app.model import AttemptStatus, TaskStatus
from app.policy import HandlerTimeoutError, RetryableHandlerError, RetryPolicy
from app.store import TaskStore
from tests.conftest import START_MS, make_params, open_raw, raw_scalar
from tests.test_state_transitions import _assert_store_invariants


def test_first_write_then_replay_returns_existing_without_overwrite(
    store: TaskStore, fake_clock: FakeClock
):
    task = store.create_task(**make_params(idempotency_key="eff-basic")).task
    sink = EffectSink(store)

    r1 = sink.record_effect(
        effect_key=task.stable_effect_key,
        task_id=task.id,
        result={"invoice_no": "INV-001", "charged": 100},
    )
    assert r1.inserted is True
    assert r1.effect.effect_key == task.id
    assert r1.effect.task_id == task.id
    assert r1.effect.result == {"invoice_no": "INV-001", "charged": 100}
    first_created_ms = r1.effect.created_at_ms
    assert first_created_ms == START_MS

    # 时间前进后，第二次重试带着不同结果来重放同一个稳定键：
    # 绝不能覆盖首次已生效的结果，也不能刷新 created_at_ms
    fake_clock.advance_ms(777)
    r2 = sink.record_effect(
        effect_key=task.stable_effect_key,
        task_id=task.id,
        result={"invoice_no": "INV-999-DIFFERENT", "charged": 999},
    )
    assert r2.inserted is False
    assert r2.effect.result == {"invoice_no": "INV-001", "charged": 100}
    assert r2.effect.created_at_ms == first_created_ms
    assert sink.get_effect(task.stable_effect_key) == r1.effect
    assert sink.get_effect_for_task(task.id) == r1.effect
    assert sink.count_effects() == 1
    assert len(sink.list_effects()) == 1


def test_effect_sink_rejects_invalid_input_and_key_conflicts_without_writes(
    store: TaskStore,
):
    t1 = store.create_task(**make_params(idempotency_key="eff-t1")).task
    t2 = store.create_task(**make_params(idempotency_key="eff-t2")).task
    sink = EffectSink(store)

    # 非 JSON / NaN / 超大 payload 一律拒绝且不落任何行
    for bad_result in [{"s": {1, 2}}, float("nan"), {"x": float("inf")}, {"blob": "a" * 20_000}]:
        with pytest.raises((TypeError, ValueError)):
            sink.record_effect(effect_key="k-bad", task_id=t1.id, result=bad_result)
    assert sink.count_effects() == 0

    for bad_key, bad_tid in [("", t1.id), ("   ", t1.id), (123, t1.id), ("k", ""), ("k", None)]:
        with pytest.raises((TypeError, ValueError)):
            sink.record_effect(effect_key=bad_key, task_id=bad_tid, result={"ok": 1})  # type: ignore[arg-type]
    assert sink.count_effects() == 0

    # 正常写第一笔后，同一个 effect_key 不能写给另一个 task_id（防串单）
    sink.record_effect(effect_key="shared-key", task_id=t1.id, result={"owner": "t1"})
    with pytest.raises(EffectConflictError) as ei:
        sink.record_effect(effect_key="shared-key", task_id=t2.id, result={"owner": "t2"})
    assert ei.value.effect_key == "shared-key"
    assert ei.value.existing_task_id == t1.id
    assert ei.value.requested_task_id == t2.id
    assert sink.get_effect("shared-key").result == {"owner": "t1"}
    assert sink.count_effects() == 1

    # 不存在的 task_id 违反外键约束，数据库拒绝，不留脏数据
    with pytest.raises(sqlite3.IntegrityError):
        sink.record_effect(effect_key="orphan-key", task_id="task-does-not-exist", result={"x": 1})
    assert sink.get_effect("orphan-key") is None

    with pytest.raises(ValueError):
        sink.list_effects(limit=0)
    with pytest.raises(TypeError):
        sink.list_effects(limit=True)  # type: ignore[arg-type]


def test_effects_table_database_unique_constraints_enforced_directly(store: TaskStore):
    t1 = store.create_task(**make_params(idempotency_key="db-u1")).task
    t2 = store.create_task(**make_params(idempotency_key="db-u2")).task

    with open_raw(store.db_path) as conn:
        now = START_MS
        conn.execute(
            "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) VALUES (?, ?, ?, ?)",
            (t1.id, t1.id, json.dumps({"a": 1}), now),
        )

    # 绕过 EffectSink 直接用裸 SQL 写重复 effect_key -> 主键约束硬拒绝
    with pytest.raises(sqlite3.IntegrityError):
        with open_raw(store.db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) VALUES (?, ?, ?, ?)",
                (t1.id, t1.id, json.dumps({"a": 2}), now + 1),
            )

    # 绕过 EffectSink 用不同 effect_key 写同一个 task_id -> task_id UNIQUE 约束硬拒绝（不变量 6）
    with pytest.raises(sqlite3.IntegrityError):
        with open_raw(store.db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) VALUES (?, ?, ?, ?)",
                ("different-key-for-same-task", t1.id, json.dumps({"a": 3}), now + 2),
            )

    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM effects") == 1
    _assert_store_invariants(store)


def test_g5_lost_ack_exception_window_second_attempt_but_one_effect_row(
    store: TaskStore, fake_clock: FakeClock
):
    """G5 标准场景：效果已提交，Handler 在返回前抛超时异常（确认丢失），随后重试成功。"""
    sink = EffectSink(store)
    reg = HandlerRegistry()
    handler_calls = []
    write_inserted_flags = []

    async def transfer_money(ctx: HandlerContext):
        # 1) 先写受控效果（稳定键 = task.id）：模拟对外转账/写单据已生效
        # 第 2 次尝试故意传入不同的结果内容，验证幂等接收器绝不覆盖第一次已提交事实
        result_to_write = (
            {"tx_id": "FIRST-TX-001", "amount": 500}
            if ctx.attempt_no == 1
            else {"tx_id": "SECOND-SHOULD-NOT-OVERWRITE", "amount": 500}
        )
        res = sink.record_effect(
            effect_key=ctx.stable_effect_key,
            task_id=ctx.task_id,
            result=result_to_write,
        )
        handler_calls.append(ctx.attempt_id)
        write_inserted_flags.append(res.inserted)

        # 2) 第一次尝试在“效果已写、尚未向 Worker 返回”的窗口丢失确认（抛超时/结果未知异常）
        if ctx.attempt_no == 1:
            assert res.inserted is True
            raise HandlerTimeoutError("效果已写，但确认返回前连接断开/超时（结果未知）")

        # 第二次执行复用第一次已提交的效果结果向 Worker 报告成功
        return res.effect.result

    reg.register("transfer_money", transfer_money)
    pool = WorkerPool(
        store,
        reg,
        worker_count=2,
        retry_policy=RetryPolicy(base_delay_ms=120, backoff_cap_ms=120),
        rng=__import__("random").Random(12),
        handler_timeout_ms=2_000,
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(idempotency_key="g5-lost-ack", handler="transfer_money", max_attempts=3)
    ).task

    stats = asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))

    # CSV 完成标准 1：出现第二次尝试（确实执行了两次 Handler，留下两条尝试记录）
    assert len(handler_calls) == 2
    assert handler_calls[0] != handler_calls[1]
    assert stats.claimed == 2 and stats.succeeded == 1 and stats.timeouts == 1

    atts = store.list_attempts(task.id)
    assert len(atts) == 2
    assert [a.attempt_no for a in atts] == [1, 2]
    assert [a.status for a in atts] == [AttemptStatus.TIMED_OUT, AttemptStatus.SUCCEEDED]
    assert atts[0].error_message is not None and "结果未知" in atts[0].error_message

    # CSV 完成标准 2：最终成功且效果表只有一个稳定键、一行结果（保留首次结果）
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.SUCCEEDED and final.attempts_used == 2
    assert sink.count_effects() == 1
    eff = sink.get_effect_for_task(task.id)
    assert eff is not None
    assert eff.effect_key == task.id  # 稳定键就是逻辑任务 ID，不是随机的 attempt_id
    assert eff.result == {"tx_id": "FIRST-TX-001", "amount": 500}
    assert write_inserted_flags == [True, False]  # 第二次被去重转为读取已有结果
    _assert_store_invariants(store)


def test_g5_real_pool_timeout_cancellation_after_effect_written_still_one_effect(
    store: TaskStore, fake_clock: FakeClock
):
    """G5“注入一次取消”：用 WorkerPool 真实超时取消 Handler 协程（非手动抛错），随后重试成功。"""
    sink = EffectSink(store)
    reg = HandlerRegistry()
    cancelled_ids = []
    executed_attempts = []

    async def write_then_hang_on_first(ctx: HandlerContext):
        res = sink.record_effect(
            effect_key=ctx.stable_effect_key,
            task_id=ctx.task_id,
            result={"effect": "shipped-once", "written_on_attempt": ctx.attempt_no},
        )
        executed_attempts.append(ctx.attempt_no)
        if ctx.attempt_no == 1:
            try:
                # 效果已在上一行提交！这里模拟后续慢响应，让 Worker 超时取消协程
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancelled_ids.append(ctx.attempt_id)
                raise
        assert res.inserted is False  # 第二次进来时效果已存在，直接读已有结果
        return res.effect.result

    reg.register("write_then_hang", write_then_hang_on_first)
    pool = WorkerPool(
        store,
        reg,
        worker_count=4,
        retry_policy=RetryPolicy(base_delay_ms=50, backoff_cap_ms=50),
        rng=__import__("random").Random(5),
        handler_timeout_ms=60,  # 60ms 真实超时取消
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(idempotency_key="g5-real-cancel", handler="write_then_hang", max_attempts=3)
    ).task

    stats = asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))

    assert executed_attempts == [1, 2]  # 确实执行了第二次尝试
    assert len(cancelled_ids) == 1 and cancelled_ids[0] == store.list_attempts(task.id)[0].id
    assert stats.timeouts == 1 and stats.succeeded == 1
    assert store.get_task(task.id).status == TaskStatus.SUCCEEDED

    assert sink.count_effects() == 1
    eff = sink.get_effect_for_task(task.id)
    assert eff is not None and eff.effect_key == task.id
    assert eff.result == {"effect": "shipped-once", "written_on_attempt": 1}  # 仍是第一次写的
    atts = store.list_attempts(task.id)
    assert [a.status for a in atts] == [AttemptStatus.TIMED_OUT, AttemptStatus.SUCCEEDED]
    _assert_store_invariants(store)


def test_g5_external_cancel_in_window_rejects_late_confirmation_and_keeps_effect(
    store: TaskStore, fake_clock: FakeClock
):
    """窗口内外部取消任务：迟到成功确认被拒（不覆盖 cancelled），已提交的效果记录完整保留可解释。"""
    sink = EffectSink(store)
    reg = HandlerRegistry()
    effect_written = asyncio.Event()
    release = asyncio.Event()

    async def handler(ctx: HandlerContext):
        sink.record_effect(effect_key=ctx.stable_effect_key, task_id=ctx.task_id, result={"ok": 1})
        effect_written.set()
        await release.wait()
        return "done"

    reg.register("slow_effect", handler)
    pool = WorkerPool(store, reg, worker_count=1, handler_timeout_ms=5_000, poll_interval_ms=2)
    task = store.create_task(
        **make_params(idempotency_key="g5-cancel-window", handler="slow_effect")
    ).task

    async def scenario():
        wt = asyncio.create_task(pool.run_once("w1"))
        await asyncio.wait_for(effect_written.wait(), timeout=2.0)

        # 确认此刻效果已持久化，但任务成功确认还没写
        assert sink.count_effects() == 1
        assert store.get_task(task.id).status == TaskStatus.RUNNING

        cur = store.get_task(task.id)
        with open_raw(store.db_path) as conn:
            now = fake_clock.now_ms()
            conn.execute(
                "UPDATE tasks SET status = 'cancelled', finished_at_ms = ?, updated_at_ms = ? WHERE id = ?",
                (now, now, task.id),
            )
            conn.execute(
                "INSERT INTO events (task_id, attempt_id, event_type, payload_json, created_at_ms) "
                "VALUES (?, ?, 'task_cancelled', ?, ?)",
                (task.id, cur.current_attempt_id, '{"from_status":"running","to_status":"cancelled"}', now),
            )
        release.set()
        assert await asyncio.wait_for(wt, timeout=2.0) == "stale"

    asyncio.run(scenario())
    assert store.get_task(task.id).status == TaskStatus.CANCELLED
    assert sink.count_effects() == 1
    assert sink.get_effect_for_task(task.id).result == {"ok": 1}
    _assert_store_invariants(store)


def test_retries_and_manual_redrive_share_one_stable_effect_key_and_row(
    store: TaskStore, fake_clock: FakeClock
):
    """多轮重试 + 死信后人工重投，全部共用同一效果键，效果表始终 1 行。"""
    sink = EffectSink(store)
    reg = HandlerRegistry()
    sink_calls = 0
    business_succeed_next = {"flag": False}

    async def flaky_business(ctx: HandlerContext):
        nonlocal sink_calls
        sink_calls += 1
        sink.record_effect(
            effect_key=ctx.stable_effect_key,
            task_id=ctx.task_id,
            result={"invoice": "INV-STABLE-42"},
        )
        if business_succeed_next["flag"]:
            return {"done": True}
        raise RetryableHandlerError("下游暂时失败")

    reg.register("flaky_business", flaky_business)
    pool = WorkerPool(
        store,
        reg,
        worker_count=2,
        retry_policy=RetryPolicy(base_delay_ms=40, backoff_cap_ms=80),
        rng=__import__("random").Random(8),
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(idempotency_key="eff-redrive", handler="flaky_business", max_attempts=2)
    ).task

    # 第一轮：试满 max_attempts=2 进入死信（每次都执行了效果写入，但库里只有 1 行）
    asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))
    assert store.get_task(task.id).status == TaskStatus.DEAD_LETTER
    assert sink.count_effects() == 1
    assert sink_calls == 2

    # 人工重投前死信不能被领取（效果也原样躺着）
    fake_clock.advance_ms(10_000)
    assert store.claim_task("nobody") is None
    assert sink.count_effects() == 1

    # 修好业务开关 + 人工重投加 2 次预算 -> 再跑一次，第 3 次尝试成功
    business_succeed_next["flag"] = True
    store.redrive_task(task.id, extra_attempts=2, actor="财务复核")
    stats = asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))

    assert stats.succeeded == 1
    assert store.get_task(task.id).status == TaskStatus.SUCCEEDED
    assert sink_calls == 3  # 第 3 次尝试确实又调用了写效果
    assert sink.count_effects() == 1  # 但效果表全局仍只有 1 行！
    eff = sink.get_effect_for_task(task.id)
    assert eff is not None and eff.effect_key == task.id and eff.result == {"invoice": "INV-STABLE-42"}
    assert [a.attempt_no for a in store.list_attempts(task.id)] == [1, 2, 3]
    _assert_store_invariants(store)


class NonIdempotentExternalGateway:
    """反例道具：模拟一个不接收/不认幂等键的外部扣款服务（如第三方支付/短信网关）。

    每次 charge() 都在它自己的账本里真实记一笔新流水，完全无视调用方想用什么效果键。
    """

    def __init__(self) -> None:
        self.ledger: list[dict] = []

    def charge(self, amount_cents: int) -> str:
        receipt_no = f"EXT-{uuid4().hex[:12]}"
        self.ledger.append({"receipt_no": receipt_no, "amount_cents": amount_cents})
        return receipt_no


def test_non_idempotent_external_sink_counterexample_repeats_real_side_effect(
    store: TaskStore, fake_clock: FakeClock
):
    """CSV 完成标准“非幂等反例有记录”：

    在完全相同的“外部副作用已发生、确认返回前丢失”窗口，把 Handler 改调一个不认幂等键的外部网关，
    最终任务确实重试成功，但外部世界真实发生了两笔扣款——L1 无法替任意外部系统保证 exactly-once。
    """
    gateway = NonIdempotentExternalGateway()
    reg = HandlerRegistry()

    async def charge_via_external(ctx: HandlerContext):
        # 外部扣款真实发生（一次调用就是一笔真金白银的外部流水，无幂等去重）
        receipt = gateway.charge(10_000)
        # 第一次尝试：扣款已完成，但在返回给 Worker 前丢失确认（异常）
        if ctx.attempt_no == 1:
            raise HandlerTimeoutError("外部扣款已完成，回执在返回前丢失")
        return {"receipt_no": receipt}

    reg.register("charge_via_external", charge_via_external)
    pool = WorkerPool(
        store,
        reg,
        worker_count=2,
        retry_policy=RetryPolicy(base_delay_ms=30, backoff_cap_ms=30),
        rng=__import__("random").Random(4),
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(idempotency_key="non-idem-counterexample", handler="charge_via_external", max_attempts=3)
    ).task

    stats = asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=8.0))

    # 任务层看起来“成功了”，尝试历史也正常记录了 1 次超时 + 1 次成功
    assert stats.succeeded == 1
    assert store.get_task(task.id).status == TaskStatus.SUCCEEDED
    assert [a.status for a in store.list_attempts(task.id)] == [
        AttemptStatus.TIMED_OUT,
        AttemptStatus.SUCCEEDED,
    ]

    # 但反例核心：外部网关账本真实出现了两笔各 100 元的扣款，共扣 200 元！
    assert len(gateway.ledger) == 2, "非幂等外部网关必须真实发生重复扣款，反例才成立"
    assert gateway.ledger[0]["receipt_no"] != gateway.ledger[1]["receipt_no"]
    assert sum(item["amount_cents"] for item in gateway.ledger) == 20_000

    # 因为没有使用受控幂等效果接收器，effects 表也是空的——不受保护的副作用 L1 管不到
    assert EffectSink(store).count_effects() == 0
    _assert_store_invariants(store)


def test_effects_persist_and_dedup_across_reopened_store(store: TaskStore, fake_clock: FakeClock):
    task = store.create_task(**make_params(idempotency_key="eff-reopen")).task
    sink1 = EffectSink(store)
    first = sink1.record_effect(effect_key=task.id, task_id=task.id, result={"v": 1})

    fake_clock.advance_ms(500)
    reopened_store = TaskStore(store.db_path, clock=fake_clock)
    sink2 = EffectSink(reopened_store)
    replay = sink2.record_effect(effect_key=task.id, task_id=task.id, result={"v": 2})

    assert replay.inserted is False
    assert replay.effect == first.effect
    assert sink2.list_effects() == [first.effect]
    assert sink2.get_effect("no-such-key") is None
    assert sink2.get_effect_for_task("no-such-task") is None
