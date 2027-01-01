from __future__ import annotations

import asyncio
import random
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

from app.clock import FakeClock
from app.errors import UnknownHandlerError
from app.executor import ExecutorStats, WorkerPool
from app.handlers import HandlerContext, HandlerRegistry, create_default_registry
from app.model import AttemptStatus, FailureKind, TaskStatus
from app.policy import (
    HandlerTimeoutError,
    PermanentHandlerError,
    RetryPolicy,
    RetryableHandlerError,
)
from app.store import TaskStore
from tests.conftest import START_MS, make_params, open_raw, raw_scalar
from tests.test_state_transitions import _assert_store_invariants


def run_async(coro):
    return asyncio.run(coro)


def make_ctx(task, attempt_no: int, store, payload=..., worker_id="w-test") -> HandlerContext:
    return HandlerContext(
        task_id=task.id,
        attempt_id=f"fake-att-{task.id[:6]}-{attempt_no}",
        attempt_no=attempt_no,
        name=task.name,
        handler=task.handler,
        payload=task.payload if payload is ... else payload,
        worker_id=worker_id,
        stable_effect_key=task.stable_effect_key,
        store=store,
    )


# ---------------------------------------------------------------------------
# HandlerRegistry 与内置 Handler（P2-03 Handler 注册）
# ---------------------------------------------------------------------------


def test_registry_register_resolve_names_and_len():
    reg = HandlerRegistry()

    async def h1(ctx: HandlerContext):
        return "one"

    async def h2(ctx: HandlerContext):
        return "two"

    reg.register("alpha", h1)
    reg.register("beta", h2)

    assert reg.resolve("alpha") is h1
    assert reg.resolve("beta") is h2
    assert reg.contains("alpha") is True
    assert "alpha" in reg
    assert "missing" not in reg
    assert reg.contains("missing") is False
    assert reg.names() == ("alpha", "beta")  # 排序稳定
    assert len(reg) == 2

    with pytest.raises(UnknownHandlerError) as ei:
        reg.resolve("missing")
    assert ei.value.handler == "missing"


def test_registry_decorator_and_replace_semantics():
    reg = HandlerRegistry()

    @reg.register("deco")
    async def v1(ctx: HandlerContext):
        return 1

    assert reg.resolve("deco") is v1

    async def v2(ctx: HandlerContext):
        return 2

    with pytest.raises(ValueError):
        reg.register("deco", v2)  # 默认不允许静默覆盖同名 handler

    reg.register("deco", v2, replace=True)
    assert reg.resolve("deco") is v2 and len(reg) == 1


def test_registry_rejects_invalid_arguments():
    reg = HandlerRegistry()

    async def ok(ctx: HandlerContext):
        return None

    for bad_name in ["", "   ", "x" * 101]:
        with pytest.raises(ValueError):
            reg.register(bad_name, ok)
    for bad_type_name in [123, None]:
        with pytest.raises(TypeError):
            reg.register(bad_type_name, ok)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        reg.register("not_callable", "not-a-function")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        reg.resolve(123)  # type: ignore[arg-type]


def test_default_builtin_handlers_contract(store: TaskStore):
    reg = create_default_registry()
    assert set(reg.names()) >= {"builtin_ok", "flaky", "always_fail", "permanent_fail", "slow"}

    task = store.create_task(**make_params(handler="flaky", max_attempts=3)).task

    async def scenario():
        # builtin_ok 直接成功并返回结构化结果
        ok_h = reg.resolve("builtin_ok")
        r = await ok_h(make_ctx(task, 1, store))
        assert isinstance(r, dict) and r["ok"] is True

        # flaky 默认前 2 次可重试失败、第 3 次成功
        flaky = reg.resolve("flaky")
        for no in (1, 2):
            with pytest.raises(RetryableHandlerError):
                await flaky(make_ctx(task, no, store))
        out = await flaky(make_ctx(task, 3, store))
        assert out["ok"] is True and out["attempt_no"] == 3

        # flaky 指定 timeout 模式 -> HandlerTimeoutError（归类 TIMEOUT）
        tflaky = reg.resolve("flaky")
        ctx_t = make_ctx(task, 1, store, payload={"fail_times": 1, "fail_mode": "timeout"})
        with pytest.raises(HandlerTimeoutError):
            await tflaky(ctx_t)

        # 参数非法属于永久业务失败（计划 7.3）：fail_times=-1、fail_mode 未知、sleep_ms 非整数
        with pytest.raises(PermanentHandlerError):
            await flaky(make_ctx(task, 1, store, payload={"fail_times": -1}))
        with pytest.raises(PermanentHandlerError):
            await flaky(make_ctx(task, 1, store, payload={"fail_mode": "weird"}))
        slow_h = reg.resolve("slow")
        with pytest.raises(PermanentHandlerError):
            await slow_h(make_ctx(task, 1, store, payload={"sleep_ms": "abc"}))

        # permanent_fail / always_fail 异常类型正确
        with pytest.raises(PermanentHandlerError):
            await reg.resolve("permanent_fail")(make_ctx(task, 1, store, payload={}))
        with pytest.raises(RetryableHandlerError):
            await reg.resolve("always_fail")(make_ctx(task, 1, store, payload={}))

        # slow 正常异步等待并返回
        out_s = await slow_h(make_ctx(task, 1, store, payload={"sleep_ms": 1}))
        assert out_s["ok"] is True

    run_async(scenario())


# ---------------------------------------------------------------------------
# 硬指标 1：四个协程可并行等待
# ---------------------------------------------------------------------------


def test_four_workers_wait_in_parallel_with_distinct_identities(store: TaskStore, fake_clock: FakeClock):
    reg = HandlerRegistry()
    active = 0
    max_active = 0
    arrived: list[asyncio.Event] = [asyncio.Event() for _ in range(4)]
    release = asyncio.Event()
    seen_tokens: set[str] = set()

    async def probe(ctx: HandlerContext):
        nonlocal active, max_active
        assert ctx.attempt_id not in seen_tokens
        seen_tokens.add(ctx.attempt_id)
        active += 1
        max_active = max(max_active, active)
        idx = int(ctx.payload["idx"])
        arrived[idx].set()
        try:
            await release.wait()
        finally:
            active -= 1
        return {"done": True, "idx": idx}

    reg.register("parallel_probe", probe)

    tasks = [
        store.create_task(
            **make_params(
                idempotency_key=f"par-{i}",
                handler="parallel_probe",
                payload={"idx": i},
                priority=i,  # 不同优先级仅用于初始入队区分，4 个协程会同时各占一个
                max_attempts=2,
            )
        ).task
        for i in range(4)
    ]

    pool = WorkerPool(
        store,
        reg,
        worker_count=4,
        handler_timeout_ms=5_000,
        poll_interval_ms=2,
    )

    async def scenario():
        stop = asyncio.Event()
        pool_task = asyncio.create_task(pool.run(stop))
        try:
            # 若是假并发（例如只有 1 个协程干活），4 个 arrived 不可能全部置位，这里会直接超时失败
            await asyncio.wait_for(
                asyncio.gather(*(ev.wait() for ev in arrived)), timeout=3.0
            )
            assert max_active == 4
            assert active == 4  # 4 个 handler 此刻正同时卡在等待中

            # 此刻 4 个任务各被领取 1 次，没有任何重复领取
            for t in tasks:
                cur = store.get_task(t.id)
                assert cur is not None and cur.status == TaskStatus.RUNNING
                assert cur.attempts_used == 1

            release.set()
            # 等 4 个全部跑完且没有新任务可领
            for _ in range(200):
                if pool.stats.succeeded == 4:
                    break
                await asyncio.sleep(0.01)
            stop.set()
            await asyncio.wait_for(pool_task, timeout=5.0)
        finally:
            stop.set()
            if not pool_task.done():
                pool_task.cancel()
                await asyncio.gather(pool_task, return_exceptions=True)

    run_async(scenario())

    assert pool.stats.claimed == 4
    assert pool.stats.succeeded == 4
    worker_ids = {store.list_attempts(t.id)[0].worker_id for t in tasks}
    assert len(worker_ids) == 4  # 4 个不同 Worker 协程各自持有 1 个任务
    for t in tasks:
        assert store.get_task(t.id).status == TaskStatus.SUCCEEDED
    _assert_store_invariants(store)


# ---------------------------------------------------------------------------
# 硬指标 2：Handler 在数据库事务外运行（claim 已提交可见；慢 handler 不持写锁）
# ---------------------------------------------------------------------------


def test_handler_runs_after_commit_and_without_holding_transaction(
    store: TaskStore, fake_clock: FakeClock
):
    reg = HandlerRegistry()
    entered = asyncio.Event()
    release = asyncio.Event()
    observations = {}

    async def slow_inspector(ctx: HandlerContext):
        # 1) 在 Handler 内用一条全新独立连接读取持久化状态：claim 事务已提交才可见！
        with open_raw(store.db_path) as conn:
            row = conn.execute("SELECT status, current_attempt_id FROM tasks WHERE id = ?", (ctx.task_id,)).fetchone()
            ev_cnt = conn.execute(
                "SELECT COUNT(*) FROM events WHERE task_id = ? AND event_type = 'task_claimed'",
                (ctx.task_id,),
            ).fetchone()[0]
        observations["status_seen"] = row["status"]
        observations["current_attempt_matches"] = row["current_attempt_id"] == ctx.attempt_id
        observations["claim_event_visible"] = ev_cnt == 1

        entered.set()
        await release.wait()  # 慢 Handler：若在事务内执行，这里会一直占着数据库写锁
        return "ok"

    reg.register("slow_inspector", slow_inspector)

    slow_task = store.create_task(
        **make_params(idempotency_key="slow-tx", handler="slow_inspector", priority=9)
    ).task

    orig_to_thread = asyncio.to_thread
    offloaded_calls: list[str] = []

    async def recording_to_thread(func, /, *args, **kwargs):
        offloaded_calls.append(getattr(func, "__name__", str(func)))
        return await orig_to_thread(func, *args, **kwargs)

    pool = WorkerPool(store, reg, worker_count=2, handler_timeout_ms=5_000, poll_interval_ms=2)

    async def scenario():
        with patch("asyncio.to_thread", side_effect=recording_to_thread):
            run_once_task = asyncio.create_task(pool.run_once("worker-A"))
            await asyncio.wait_for(entered.wait(), timeout=3.0)

            # 2) 慢 Handler 尚未返回时，另一协程立即写库（create + claim + complete 全部走新事务）
            # 若 Handler 包在 BEGIN IMMEDIATE 事务里，下面的写操作会被写锁卡到超时！
            async def concurrent_writer():
                other_task = await asyncio.to_thread(
                    store.create_task,
                    **make_params(idempotency_key="other-during-slow", handler="builtin_ok", priority=1),
                )
                assert other_task.created
                c = await asyncio.to_thread(store.claim_task, "worker-B")
                assert c is not None and c.task_id == other_task.task.id
                assert await asyncio.to_thread(store.complete_attempt, c.task_id, c.attempt_id)

            await asyncio.wait_for(concurrent_writer(), timeout=3.0)

            release.set()
            outcome = await asyncio.wait_for(run_once_task, timeout=3.0)
            assert outcome == "succeeded"

    run_async(scenario())

    assert observations == {
        "status_seen": "running",
        "current_attempt_matches": True,
        "claim_event_visible": True,
    }
    assert "claim_task" in offloaded_calls
    assert "complete_attempt" in offloaded_calls
    # 慢任务不是在新事务里才出现，而是早已 running，现在 succeeded 且只尝试 1 次
    assert store.get_task(slow_task.id).status == TaskStatus.SUCCEEDED
    assert store.get_task(slow_task.id).attempts_used == 1
    _assert_store_invariants(store)


# ---------------------------------------------------------------------------
# 硬指标 3：超时与异常按策略处理
# ---------------------------------------------------------------------------


def test_handler_timeout_cancels_coroutine_records_timed_out_and_retries(
    store: TaskStore, fake_clock: FakeClock
):
    reg = HandlerRegistry()
    cancel_observed = []
    attempt_counter = {"n": 0}

    async def sometimes_slow(ctx: HandlerContext):
        attempt_counter["n"] += 1
        if attempt_counter["n"] == 1:
            try:
                await asyncio.sleep(30)  # 远大于 handler_timeout_ms，且真实 sleep 不阻塞事件循环
            except asyncio.CancelledError:
                cancel_observed.append(ctx.attempt_id)
                raise
        return "recovered"

    reg.register("sometimes_slow", sometimes_slow)
    policy = RetryPolicy(base_delay_ms=100, backoff_cap_ms=500)
    rng = random.Random(555)
    pool = WorkerPool(
        store,
        reg,
        worker_count=1,
        retry_policy=policy,
        rng=rng,
        handler_timeout_ms=40,  # 40ms 超时，测试在几十毫秒内完成
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(idempotency_key="to-retry", handler="sometimes_slow", max_attempts=2)
    ).task

    async def scenario():
        t0 = fake_clock.now_ms()
        r1 = await asyncio.wait_for(pool.run_once("w-1"), timeout=2.0)
        assert r1 == "failed"

        after1 = store.get_task(task.id)
        assert after1 is not None and after1.status == TaskStatus.RETRYING
        assert after1.attempts_used == 1
        atts1 = store.list_attempts(task.id)
        assert atts1[0].status == AttemptStatus.TIMED_OUT
        assert atts1[0].error_kind == FailureKind.TIMEOUT
        assert atts1[0].finished_at_ms is not None

        # Handler 的 CancelledError 确实被触发（超时的协程被取消，没有留在后台继续偷偷跑）
        assert cancel_observed == [atts1[0].id]

        # 退避延迟与策略+种子完全一致；退避未到期前 run_once 领不到它（返回 idle）
        expected_delay = policy.compute_backoff_ms(
            FailureKind.TIMEOUT, 1, random.Random(555)
        )
        assert after1.available_at_ms == t0 + expected_delay

        if expected_delay > 0:
            fake_clock.advance_ms(expected_delay - 1)
            assert await pool.run_once("w-early") == "idle"
            fake_clock.advance_ms(1)

        r2 = await asyncio.wait_for(pool.run_once("w-1"), timeout=2.0)
        assert r2 == "succeeded"

    run_async(scenario())
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.SUCCEEDED and final.attempts_used == 2
    assert [a.status for a in store.list_attempts(task.id)] == [
        AttemptStatus.TIMED_OUT,
        AttemptStatus.SUCCEEDED,
    ]
    assert pool.stats.timeouts == 1
    assert pool.stats.succeeded == 1
    _assert_store_invariants(store)


def test_timeout_exhaustion_enters_dead_letter_with_timed_out_attempts(
    store: TaskStore, fake_clock: FakeClock
):
    reg = create_default_registry()
    pool = WorkerPool(
        store,
        reg,
        handler_timeout_ms=20,
        retry_policy=RetryPolicy(base_delay_ms=10, backoff_cap_ms=10),
        rng=random.Random(1),
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(handler="slow", payload={"sleep_ms": 5_000}, max_attempts=2, idempotency_key="to-dl")
    ).task

    async def scenario():
        assert await pool.run_once() == "failed"
        assert store.get_task(task.id).status == TaskStatus.RETRYING
        fake_clock.advance_ms(50)
        assert await pool.run_once() == "failed"

    run_async(scenario())
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.DEAD_LETTER and final.attempts_used == 2
    assert all(a.status == AttemptStatus.TIMED_OUT for a in store.list_attempts(task.id))
    _assert_store_invariants(store)


@pytest.mark.parametrize(
    ("exc_factory", "expected_attempt_status", "expected_task_status", "expected_stats"),
    [
        (lambda: PermanentHandlerError("参数格式错误"), AttemptStatus.FAILED_PERMANENT, TaskStatus.DEAD_LETTER, "permanent"),
        (lambda: RetryableHandlerError("临时 503"), AttemptStatus.FAILED_RETRYABLE, TaskStatus.RETRYING, "retry"),
        (lambda: RuntimeError("未预期的代码异常"), AttemptStatus.FAILED_RETRYABLE, TaskStatus.RETRYING, "retry"),
        (lambda: ValueError(""), AttemptStatus.FAILED_RETRYABLE, TaskStatus.RETRYING, "retry_blank_msg"),
        (lambda: HandlerTimeoutError("handler 自报超时"), AttemptStatus.TIMED_OUT, TaskStatus.RETRYING, "timeout"),
        (lambda: TimeoutError("内置超时异常"), AttemptStatus.TIMED_OUT, TaskStatus.RETRYING, "timeout"),
    ],
)
def test_failure_classification_matrix(
    store: TaskStore,
    fake_clock: FakeClock,
    exc_factory,
    expected_attempt_status,
    expected_task_status,
    expected_stats,
):
    reg = HandlerRegistry()
    raised = exc_factory()

    async def failing(ctx: HandlerContext):
        raise raised

    reg.register("failing", failing)
    seed = 77
    policy = RetryPolicy(base_delay_ms=120, backoff_cap_ms=600)
    pool = WorkerPool(
        store,
        reg,
        retry_policy=policy,
        rng=random.Random(seed),
        handler_timeout_ms=1_000,
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(idempotency_key="cls-1", handler="failing", max_attempts=5)
    ).task

    async def scenario():
        before_ms = fake_clock.now_ms()
        r = await pool.run_once()
        assert r == "failed"
        after = store.get_task(task.id)
        assert after is not None and after.status == expected_task_status
        atts = store.list_attempts(task.id)
        assert len(atts) == 1 and atts[0].status == expected_attempt_status
        assert atts[0].error_message and atts[0].error_message.strip()  # 空异常消息也有兜底描述

        if expected_task_status == TaskStatus.RETRYING:
            fk = FailureKind.TIMEOUT if expected_stats == "timeout" else FailureKind.RETRYABLE
            expected_delay = policy.compute_backoff_ms(fk, 1, random.Random(seed))
            assert after.available_at_ms - before_ms == expected_delay
            assert after.finished_at_ms is None
        else:
            # 永久失败 max_attempts=5 也只尝试 1 次，且时钟走很远也不会再被领出
            assert after.attempts_used == 1
            fake_clock.advance_ms(10_000_000)
            assert await pool.run_once() == "idle"

    run_async(scenario())
    if expected_stats == "permanent":
        assert pool.stats.failed == 1
    _assert_store_invariants(store)


def test_retry_budget_exhaustion_through_executor_enters_dead_letter(
    store: TaskStore, fake_clock: FakeClock
):
    reg = create_default_registry()
    pool = WorkerPool(
        store,
        reg,
        retry_policy=RetryPolicy(base_delay_ms=50, backoff_cap_ms=100),
        rng=random.Random(3),
        poll_interval_ms=2,
    )
    task = store.create_task(
        **make_params(handler="always_fail", max_attempts=3, idempotency_key="exhaust-3")
    ).task

    async def scenario():
        for no in (1, 2, 3):
            assert await pool.run_once(f"w{no}") == "failed"
            if no < 3:
                assert store.get_task(task.id).status == TaskStatus.RETRYING
                fake_clock.advance_ms(1_000)

    run_async(scenario())
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.DEAD_LETTER
    assert final.attempts_used == 3 and final.max_attempts == 3
    assert len(store.list_attempts(task.id)) == 3
    assert pool.stats.failed == 3 and pool.stats.succeeded == 0
    _assert_store_invariants(store)


def test_unregistered_handler_goes_dead_letter_and_pool_keeps_working(
    store: TaskStore, fake_clock: FakeClock
):
    reg = create_default_registry()
    pool = WorkerPool(store, reg, worker_count=2, poll_interval_ms=2)

    ghost = store.create_task(
        **make_params(idempotency_key="ghost", handler="ghost_handler", priority=9, max_attempts=5)
    ).task
    good = store.create_task(
        **make_params(idempotency_key="good", handler="builtin_ok", priority=1, max_attempts=3)
    ).task

    stats = run_async(pool.run_until_idle(timeout_s=5.0))

    g_after = store.get_task(ghost.id)
    assert g_after is not None and g_after.status == TaskStatus.DEAD_LETTER
    assert g_after.attempts_used == 1  # 未知 handler 属不可恢复配置错误，不浪费剩余预算
    g_att = store.list_attempts(ghost.id)[0]
    assert g_att.status == AttemptStatus.FAILED_PERMANENT
    assert "ghost_handler" in (g_att.error_message or "")

    assert store.get_task(good.id).status == TaskStatus.SUCCEEDED
    assert stats.unknown_handlers == 1
    assert stats.succeeded == 1
    _assert_store_invariants(store)


def test_pool_parameter_validation(store: TaskStore):
    reg = HandlerRegistry()
    for kw in [
        {"worker_count": 0},
        {"worker_count": -1},
        {"worker_count": True},
        {"worker_count": 1.5},
        {"worker_count": 1000},
        {"handler_timeout_ms": 0},
        {"handler_timeout_ms": -5},
        {"handler_timeout_ms": True},
        {"poll_interval_ms": 0},
        {"poll_interval_ms": -1},
        {"poll_interval_ms": 1.5},
        {"worker_id_prefix": ""},
        {"worker_id_prefix": "   "},
    ]:
        with pytest.raises((TypeError, ValueError)):
            WorkerPool(store, reg, **kw)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 硬指标 4：无完成覆盖竞争（迟到/过期确认一律被拒且不破坏终态）
# ---------------------------------------------------------------------------


def test_stale_success_cannot_override_external_cancel(store: TaskStore, fake_clock: FakeClock):
    reg = HandlerRegistry()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow_ok(ctx: HandlerContext):
        entered.set()
        await release.wait()
        return "finished-late"

    reg.register("slow_ok", slow_ok)
    pool = WorkerPool(store, reg, worker_count=1, handler_timeout_ms=5_000, poll_interval_ms=2)
    task = store.create_task(
        **make_params(idempotency_key="cancel-race", handler="slow_ok")
    ).task

    async def scenario():
        worker_task = asyncio.create_task(pool.run_once("w-1"))
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        cur = store.get_task(task.id)
        assert cur is not None and cur.current_attempt_id is not None
        att_id = cur.current_attempt_id

        # Handler 还在跑时，外部模拟协作式取消（先标记任务为 cancelled 并写事件）
        with open_raw(store.db_path) as conn:
            now = fake_clock.now_ms()
            conn.execute(
                "UPDATE tasks SET status = 'cancelled', finished_at_ms = ?, updated_at_ms = ? WHERE id = ?",
                (now, now, task.id),
            )
            conn.execute(
                "INSERT INTO events (task_id, attempt_id, event_type, payload_json, created_at_ms) "
                "VALUES (?, ?, 'task_cancelled', ?, ?)",
                (task.id, att_id, '{"from_status":"running","to_status":"cancelled"}', now),
            )

        release.set()
        outcome = await asyncio.wait_for(worker_task, timeout=2.0)
        assert outcome == "stale"

    run_async(scenario())
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.CANCELLED
    assert final.finished_at_ms is not None
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events WHERE event_type = 'task_succeeded'") == 0
    assert pool.stats.stale_ignored == 1 and pool.stats.succeeded == 0
    _assert_store_invariants(store)


def test_stale_failure_cannot_override_external_success(store: TaskStore, fake_clock: FakeClock):
    reg = HandlerRegistry()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def failing_late(ctx: HandlerContext):
        entered.set()
        await release.wait()
        raise RetryableHandlerError("迟到的失败回调")

    reg.register("failing_late", failing_late)
    pool = WorkerPool(store, reg, worker_count=1, handler_timeout_ms=5_000, poll_interval_ms=2)
    task = store.create_task(
        **make_params(idempotency_key="fail-race", handler="failing_late")
    ).task

    async def scenario():
        worker_task = asyncio.create_task(pool.run_once("w-1"))
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        cur = store.get_task(task.id)
        assert cur is not None and cur.current_attempt_id is not None

        # 外部先一步合法确认了成功
        assert store.complete_attempt(task.id, cur.current_attempt_id) is True

        release.set()
        assert await asyncio.wait_for(worker_task, timeout=2.0) == "stale"

    run_async(scenario())
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.SUCCEEDED
    assert [a.status for a in store.list_attempts(task.id)] == [AttemptStatus.SUCCEEDED]
    assert pool.stats.stale_ignored == 1 and pool.stats.failed == 0
    _assert_store_invariants(store)


# ---------------------------------------------------------------------------
# 基础设施 BUSY：领取阶段遇到真实锁冲突不耗业务预算、Worker 协程不死、解锁自愈
# ---------------------------------------------------------------------------


def test_infrastructure_busy_on_claim_consumes_no_budget_and_recovers(tmp_path: Path):
    db_path = tmp_path / "exec_busy.db"
    clock = FakeClock(START_MS)
    # busy_timeout_ms=0 且不重试，让 claim_task 在外部写锁占用期间快速抛 sqlite3.OperationalError
    store = TaskStore(db_path, clock=clock, busy_timeout_ms=0, max_busy_retries=0)
    reg = create_default_registry()
    task = store.create_task(
        **make_params(idempotency_key="busy-worker-task", handler="builtin_ok", max_attempts=3)
    ).task

    blocker = sqlite3.connect(str(db_path), isolation_level=None, timeout=0)
    pool = WorkerPool(store, reg, worker_count=4, poll_interval_ms=5)

    blocker_closed = False

    async def scenario():
        nonlocal blocker_closed
        blocker.execute("BEGIN IMMEDIATE")  # 在启动 Worker 前真实占用数据库写锁
        pool_task = asyncio.create_task(pool.run_until_idle(timeout_s=5.0))
        try:
            # 让 4 个 Worker 在写锁占用期间反复争抢一阵
            await asyncio.sleep(0.2)
            assert pool.stats.infra_errors > 0, "锁占用期间应真实捕获到基础设施 BUSY 错误"

            cur = store.get_task(task.id)
            assert cur is not None
            assert cur.attempts_used == 0 and cur.status == TaskStatus.PENDING
            assert store.list_attempts(task.id) == []
            assert raw_scalar(db_path, "SELECT COUNT(*) FROM attempts") == 0

            # 释放写锁后，Worker 无需人工重启，自动恢复并把任务办完
            blocker.rollback()
            blocker.close()
            blocker_closed = True

            stats = await asyncio.wait_for(pool_task, timeout=5.0)
            assert stats.succeeded == 1
        finally:
            if not pool_task.done():
                pool_task.cancel()
                await asyncio.gather(pool_task, return_exceptions=True)
            if not blocker_closed:
                blocker.rollback()
                blocker.close()
                blocker_closed = True

    run_async(scenario())
    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.SUCCEEDED
    assert final.attempts_used == 1
    assert len(store.list_attempts(task.id)) == 1
    _assert_store_invariants(store)


# ---------------------------------------------------------------------------
# 4 协程端到端 G3 + 随机并发完成无覆盖 + 死信重投后再跑成功
# ---------------------------------------------------------------------------


def test_run_until_idle_advances_fake_clock_through_retries(store: TaskStore, fake_clock: FakeClock):
    reg = create_default_registry()
    pool = WorkerPool(
        store,
        reg,
        worker_count=4,
        retry_policy=RetryPolicy(base_delay_ms=200, backoff_cap_ms=800),
        rng=random.Random(20261224),
        handler_timeout_ms=200,
        poll_interval_ms=5,
    )

    flaky_t = store.create_task(
        **make_params(idempotency_key="e2e-flaky", handler="flaky", payload={"fail_times": 2}, priority=5, max_attempts=3)
    ).task
    exhaust_t = store.create_task(
        **make_params(idempotency_key="e2e-exhaust", handler="always_fail", payload={}, priority=3, max_attempts=3)
    ).task
    perm_t = store.create_task(
        **make_params(idempotency_key="e2e-perm", handler="permanent_fail", payload={}, priority=8, max_attempts=6)
    ).task
    slow_t = store.create_task(
        **make_params(idempotency_key="e2e-slow-ok", handler="slow", payload={"sleep_ms": 15}, priority=1, max_attempts=2)
    ).task

    start_ms = fake_clock.now_ms()
    stats = run_async(pool.run_until_idle(advance_clock=True, timeout_s=8.0))
    end_ms = fake_clock.now_ms()

    assert end_ms > start_ms  # 确实因退避推进过假时钟，而不是真实熬夜 sleep 几百毫秒
    assert stats.succeeded == 2  # flaky 最终成功 + slow_ok 成功
    assert pool.stats.unknown_handlers == 0

    for tid in (flaky_t.id, slow_t.id):
        t = store.get_task(tid)
        assert t is not None and t.status == TaskStatus.SUCCEEDED

    ft = store.get_task(flaky_t.id)
    assert ft is not None and ft.attempts_used == 3
    assert [a.status for a in store.list_attempts(flaky_t.id)] == [
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.SUCCEEDED,
    ]

    et = store.get_task(exhaust_t.id)
    assert et is not None and et.status == TaskStatus.DEAD_LETTER and et.attempts_used == 3

    pt = store.get_task(perm_t.id)
    assert pt is not None and pt.status == TaskStatus.DEAD_LETTER and pt.attempts_used == 1

    # 两个死信再人工重投一次加预算，第二次死信的线路“修好了”改为 custom ok handler 场景：
    # 对永久死信直接重投会用同一个 handler 再死信（保留审计历史）；这里验证重投后再跑一轮不违反任何不变量
    store.redrive_task(perm_t.id, extra_attempts=2, actor="ops-after-e2e")
    stats2 = run_async(pool.run_until_idle(advance_clock=True, timeout_s=8.0))
    assert stats2.claimed == 1 and stats2.failed == 1  # permanent handler 未换逻辑，再进一次死信
    pt2 = store.get_task(perm_t.id)
    assert pt2 is not None and pt2.status == TaskStatus.DEAD_LETTER and pt2.attempts_used == 2
    assert len(store.list_attempts(perm_t.id)) == 2
    _assert_store_invariants(store)


def test_high_contention_with_external_stale_callbacks_never_overwrites_success(
    store: TaskStore, fake_clock: FakeClock
):
    reg = HandlerRegistry()
    rng_local = random.Random(9)

    async def mixed(ctx: HandlerContext):
        await asyncio.sleep(0.002)
        mode = int(ctx.payload.get("mode", 0))
        if mode == 1 and ctx.attempt_no == 1:
            raise RetryableHandlerError("flap once")
        return "done"

    reg.register("mixed", mixed)
    pool = WorkerPool(
        store,
        reg,
        worker_count=4,
        retry_policy=RetryPolicy(base_delay_ms=5, backoff_cap_ms=20),
        rng=rng_local,
        poll_interval_ms=2,
    )
    tasks = [
        store.create_task(
            **make_params(idempotency_key=f"hc-{i}", handler="mixed", payload={"mode": i % 3}, priority=i % 5)
        ).task
        for i in range(20)
    ]
    task_ids = [t.id for t in tasks]

    async def chaos_callbacks(stop: asyncio.Event):
        # 外部用历史已终结的旧 attempt_id 乱发迟到确认（只挑非 running 旧 token，绝不伪造当前 running 凭条）
        while not stop.is_set():
            with open_raw(store.db_path) as conn:
                stale_tokens = [
                    (r["task_id"], r["id"])
                    for r in conn.execute(
                        "SELECT task_id, id FROM attempts WHERE status != 'running'"
                    ).fetchall()
                ]
            for tid, aid in stale_tokens[-3:]:
                store.complete_attempt(tid, aid)
            await asyncio.sleep(0.02)

    async def scenario():
        stop = asyncio.Event()
        chaos_task = asyncio.create_task(chaos_callbacks(stop))
        try:
            stats = await pool.run_until_idle(advance_clock=True, timeout_s=10.0)
            assert stats.succeeded == 20
        finally:
            stop.set()
            await chaos_task

    run_async(scenario())

    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM tasks WHERE status = 'succeeded'") == 20
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM attempts WHERE status = 'succeeded'") == 20
    for tid in task_ids:
        assert len([a for a in store.list_attempts(tid) if a.status == AttemptStatus.SUCCEEDED]) == 1
    _assert_store_invariants(store)
