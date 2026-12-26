"""P3-04 协作式取消与迟到回调拒绝的竞争测试。

仅放在隔离目录执行，不修改存储层实现。覆盖：
1. pending/retrying 排队与退避中的立即取消及永不可再被领取；
2. running 取消后旧 attempt 令牌的所有迟到成功/失败回调被拒绝；
3. 与真实 WorkerPool 的执行竞争，以及 12 线程取消/领取/确认/失败/重投混战；
4. 终态、不存在任务与非法 actor 的拒绝路径零副作用；
5. 协作式取消的能力边界：L1 阻止迟到状态改写，但不能强行终止不配合的外部代码。
"""

from __future__ import annotations

import asyncio
import random
import threading
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from app.clock import FakeClock
from app.errors import InvalidTaskStateError, TaskNotFoundError
from app.executor import WorkerPool
from app.handlers import HandlerContext, HandlerRegistry
from app.model import AttemptStatus, Task, TaskStatus
from app.store import TaskStore
from tests.conftest import START_MS, bulk_enqueue, make_params
from tests.test_randomized import check_all_invariants
from tests.test_state_transitions import _assert_store_invariants


@pytest.fixture
def fake_clock() -> FakeClock:
    """本隔离文件自包含假时钟 fixture，避免依赖仓库 tests 目录的 conftest 搜索路径。"""
    return FakeClock(START_MS)


@pytest.fixture
def store(tmp_path: Path, fake_clock: FakeClock) -> TaskStore:
    """本隔离文件自包含存储 fixture，数据库文件落在 --basetemp 指定的隔离目录下。"""
    return TaskStore(tmp_path / "tasks.db", clock=fake_clock)


def _create_task(store: TaskStore, key: str, **overrides) -> Task:
    """按指定幂等键创建一个默认参数的任务。"""
    return store.create_task(**make_params(idempotency_key=key, **overrides)).task


def test_pending_and_retrying_cancel_immediately(store: TaskStore, fake_clock: FakeClock):
    """pending 与 retrying 取消后立即进入 cancelled，假时钟推进极远也不会被 claim 领走。"""
    # 先构造 retrying 任务（优先级 9，最高）：取消后若错误地仍可领取，它一定最先被领到
    t_retry = _create_task(store, "cancel-retry", priority=9, max_attempts=3)
    c_retry = store.claim_task("w-init")
    assert c_retry is not None and c_retry.task_id == t_retry.id
    fake_clock.advance_ms(10)
    assert (
        store.fail_attempt(
            t_retry.id,
            c_retry.attempt_id,
            error_kind="retryable",
            error_message="temporary",
            retry_delay_ms=500,
        )
        is True
    )
    retrying_before = store.get_task(t_retry.id)
    assert retrying_before is not None and retrying_before.status == TaskStatus.RETRYING
    assert retrying_before.finished_at_ms is None
    _assert_store_invariants(store)

    # pending 任务（优先级 8）与未取消的对照任务（优先级 5，避免抢占干扰）
    t_pending = _create_task(store, "cancel-pending", priority=8)
    t_survivor = _create_task(store, "cancel-survivor", priority=5)

    fake_clock.advance_ms(37)
    cancel_retry_ms = fake_clock.now_ms()
    cancelled_retry = store.cancel_task(t_retry.id, actor="ops-retry", reason="退避窗口内取消")
    assert cancelled_retry.status == TaskStatus.CANCELLED
    assert cancelled_retry.finished_at_ms == cancel_retry_ms
    assert cancelled_retry.finished_at_ms is not None
    assert cancelled_retry.updated_at_ms == cancel_retry_ms
    assert cancelled_retry.current_attempt_id == c_retry.attempt_id

    ev_retry_cancel = [
        e for e in store.list_events(limit=1000) if e.task_id == t_retry.id and e.event_type == "task_cancelled"
    ]
    assert len(ev_retry_cancel) == 1
    assert ev_retry_cancel[0].attempt_id == c_retry.attempt_id
    assert ev_retry_cancel[0].created_at_ms == cancel_retry_ms
    assert ev_retry_cancel[0].payload == {
        "from_status": "retrying",
        "to_status": "cancelled",
        "actor": "ops-retry",
        "reason": "退避窗口内取消",
    }
    _assert_store_invariants(store)
    check_all_invariants(store.db_path)

    # 对未领取过的 pending 任务取消：事件 attempt_id 为 None，非非空 reason 不写入 payload
    cancelled_pending = store.cancel_task(t_pending.id, actor="ops-pending", reason=None)
    assert cancelled_pending.status == TaskStatus.CANCELLED
    assert cancelled_pending.finished_at_ms == fake_clock.now_ms()
    assert cancelled_pending.finished_at_ms is not None
    assert cancelled_pending.current_attempt_id is None
    ev_pend_cancel = [
        e for e in store.list_events(limit=1000) if e.task_id == t_pending.id and e.event_type == "task_cancelled"
    ]
    assert len(ev_pend_cancel) == 1
    assert ev_pend_cancel[0].attempt_id is None
    assert ev_pend_cancel[0].payload == {
        "from_status": "pending",
        "to_status": "cancelled",
        "actor": "ops-pending",
    }
    _assert_store_invariants(store)
    check_all_invariants(store.db_path)

    # 假时钟推进极远（远超退避窗口），两个已取消任务也绝不能被领取
    fake_clock.advance_ms(10**9)
    claimed_survivor = store.claim_task("w-survivor")
    assert claimed_survivor is not None and claimed_survivor.task_id == t_survivor.id
    assert store.claim_task("w-other") is None  # 同批只有未取消任务能领到
    _assert_store_invariants(store)

    # 正常办结对照任务后再次尝试领取，确认两个已取消任务永久不可再领、行数据零变化
    assert store.complete_attempt(t_survivor.id, claimed_survivor.attempt_id) is True
    assert store.claim_task("w-after-drain") is None
    assert store.get_task(t_retry.id) == cancelled_retry
    assert store.get_task(t_pending.id) == cancelled_pending
    assert [a.id for a in store.list_attempts(t_retry.id)] == [c_retry.attempt_id]
    assert store.list_attempts(t_pending.id) == []
    _assert_store_invariants(store)
    check_all_invariants(store.db_path)


def test_running_cancel_rejects_all_late_callbacks_deterministic(
    store: TaskStore, fake_clock: FakeClock
):
    """running 取消后，当前 attempt 行保持原样，旧 attempt_id 的成功与三类失败回调全部返回 False。"""
    task = _create_task(store, "cancel-running-single", max_attempts=3)
    claim = store.claim_task("w1")
    assert claim is not None and claim.task_id == task.id
    running_task = store.get_task(task.id)
    assert running_task is not None and running_task.status == TaskStatus.RUNNING
    assert claim.attempt_id == running_task.current_attempt_id
    _assert_store_invariants(store)

    attempts_before_cancel = store.list_attempts(task.id)
    assert len(attempts_before_cancel) == 1
    assert attempts_before_cancel[0].status == AttemptStatus.RUNNING

    fake_clock.advance_ms(123)
    cancel_ms = fake_clock.now_ms()
    cancelled = store.cancel_task(task.id, actor="operator-li", reason="外部依赖已下线，停止等待")

    assert cancelled.status == TaskStatus.CANCELLED
    assert cancelled.finished_at_ms == cancel_ms and cancelled.finished_at_ms is not None
    assert cancelled.updated_at_ms == cancel_ms
    assert cancelled.current_attempt_id == claim.attempt_id
    # 按契约“先标记取消”：当前 running 状态的 attempt 行保持不动
    assert store.list_attempts(task.id) == attempts_before_cancel

    cancel_events = [
        e for e in store.list_events(limit=1000) if e.task_id == task.id and e.event_type == "task_cancelled"
    ]
    assert len(cancel_events) == 1
    assert cancel_events[0].attempt_id == claim.attempt_id
    assert cancel_events[0].created_at_ms == cancel_ms
    assert cancel_events[0].payload == {
        "from_status": "running",
        "to_status": "cancelled",
        "actor": "operator-li",
        "reason": "外部依赖已下线，停止等待",
    }
    _assert_store_invariants(store)
    check_all_invariants(store.db_path)

    # 推进假时钟后再投递迟到回调：若能写入，时间戳与状态都会偏离取消时刻
    fake_clock.advance_ms(77)
    events_after_cancel = store.list_events(limit=1000)

    assert store.complete_attempt(task.id, claim.attempt_id) is False
    assert store.get_task(task.id) == cancelled
    assert store.list_attempts(task.id) == attempts_before_cancel
    assert store.list_events(limit=1000) == events_after_cancel
    _assert_store_invariants(store)

    for kind in ("retryable", "permanent", "timeout"):
        assert (
            store.fail_attempt(
                task.id,
                claim.attempt_id,
                error_kind=kind,
                error_message=f"迟到失败-{kind}",
                retry_delay_ms=50,
            )
            is False
        )
        assert store.get_task(task.id) == cancelled
        assert store.list_attempts(task.id) == attempts_before_cancel
        assert store.list_events(limit=1000) == events_after_cancel
        _assert_store_invariants(store)

    # 取消后即使假时钟再前进也绝不能被重新领取，且绝无 task_succeeded 事件
    fake_clock.advance_ms(10**7)
    assert store.claim_task("w-late") is None
    assert store.get_task(task.id) == cancelled
    assert store.list_attempts(task.id) == attempts_before_cancel
    assert all(e.event_type != "task_succeeded" for e in store.list_events(limit=1000))
    _assert_store_invariants(store)
    check_all_invariants(store.db_path)


def test_worker_pool_cancel_running_then_late_success_is_stale(
    store: TaskStore, fake_clock: FakeClock
):
    """场景 A：WorkerPool 运行中外部取消，慢 Handler 放行后正常返回成功，run_once 返回 stale。"""
    returned_results: list[dict] = []

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_handler(ctx: HandlerContext):
            entered.set()
            await release.wait()
            result = {"ok": True, "attempt_id": ctx.attempt_id}
            returned_results.append(result)
            return result

        reg = HandlerRegistry()
        reg.register("p304_slow_gate", slow_handler)
        task = _create_task(store, "pool-race-a", handler="p304_slow_gate")
        pool = WorkerPool(
            store,
            reg,
            worker_count=1,
            handler_timeout_ms=10_000,
            poll_interval_ms=5,
        )
        run_task = asyncio.create_task(pool.run_once("w1"))
        try:
            # 通过内部 asyncio.Event 确认 Handler 确实已进入执行，不靠固定 sleep 猜测
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            running_now = store.get_task(task.id)
            assert running_now is not None and running_now.status == TaskStatus.RUNNING
            assert running_now.attempts_used == 1
            _assert_store_invariants(store)

            fake_clock.advance_ms(25)
            cancelled = store.cancel_task(task.id, reason="运行中外部取消")
            assert cancelled.status == TaskStatus.CANCELLED
            _assert_store_invariants(store)

            release.set()  # 放行慢 Handler，使其真实地执行完成并返回成功
            outcome = await asyncio.wait_for(run_task, timeout=5.0)
            return outcome, pool, task.id, cancelled
        finally:
            release.set()
            if not run_task.done():
                run_task.cancel()
                await asyncio.gather(run_task, return_exceptions=True)

    outcome, pool, task_id, cancelled = asyncio.run(scenario())

    assert outcome == "stale"
    assert pool.stats.stale_ignored == 1
    assert pool.stats.succeeded == 0
    assert pool.stats.claimed == 1
    # Handler 确实返回了成功结果，但条件写确认被数据库拒绝
    assert returned_results == [{"ok": True, "attempt_id": cancelled.current_attempt_id}]

    final = store.get_task(task_id)
    assert final is not None and final.status == TaskStatus.CANCELLED
    assert final == cancelled
    assert final.finished_at_ms is not None and final.finished_at_ms == cancelled.finished_at_ms

    attempts = store.list_attempts(task_id)
    assert len(attempts) == 1
    assert attempts[0].id == cancelled.current_attempt_id
    assert attempts[0].status == AttemptStatus.RUNNING
    assert attempts[0].finished_at_ms is None

    task_events = [e for e in store.list_events(limit=1000) if e.task_id == task_id]
    assert [e.event_type for e in task_events] == ["task_created", "task_claimed", "task_cancelled"]
    assert all(e.event_type != "task_succeeded" for e in task_events)
    _assert_store_invariants(store)
    check_all_invariants(store.db_path)


@pytest.mark.parametrize("seed", [7, 8])
def test_concurrent_cancel_claim_confirm_fail_redrive_melee(tmp_path: Path, seed: int):
    """场景 B：12 线程 Barrier 起跑，取消与领取/确认/失败/重投随机混战，验证取消终态不可推翻。"""
    db_path = tmp_path / f"cancel_melee_{seed}.db"
    clock = FakeClock(START_MS)
    store = TaskStore(db_path, clock=clock)

    task_count = 24
    bulk_enqueue(
        store,
        [
            make_params(
                idempotency_key=f"melee-{seed}-{i}",
                name=f"melee-job-{i}",
                priority=i % 10,
                max_attempts=4,
            )
            for i in range(task_count)
        ],
    )
    task_ids = sorted(t.id for t in store.list_tasks(limit=200))
    assert len(task_ids) == task_count
    task_id_set = set(task_ids)

    thread_count = 12
    steps_per_thread = 45
    barrier = Barrier(thread_count)

    lock = threading.Lock()
    known_tokens: list[tuple[str, str]] = []  # 各线程曾领到的全部 token（含已变旧的 token）
    # 单调集合：一旦某任务被观测为 cancelled，它永远不会离开 cancelled，因此集合成员资格可随时安全复用
    known_cancelled: set[str] = set()
    observed_cancel_finished: dict[str, set[int]] = defaultdict(set)
    step0_cancel_results: dict[str, Task] = {}

    def note_cancelled(tid: str, finished_ms: int | None) -> None:
        with lock:
            known_cancelled.add(tid)
            if finished_ms is not None:
                observed_cancel_finished[tid].add(finished_ms)

    def run_worker(w: int) -> Counter:
        local = TaskStore(db_path, clock=clock, busy_timeout_ms=10_000, max_busy_retries=20)
        rng = random.Random((seed + 1) * 1_000_003 + w * 97)
        own_tokens: list[tuple[str, str]] = []
        stats: Counter = Counter()
        barrier.wait(timeout=15.0)

        # 起跑确定性阶段（两道 Barrier 夹住，保证所有线程离开该阶段前没有任何人执行 complete/fail）
        if w < 8:
            # w<8 取消各自专属任务：此阶段其他线程最多把该任务 claim 成 running（仍可取消），
            # 因此这 8 次取消即使与其他线程并发交错也必然成功。
            tid = task_ids[w]
            cancelled = local.cancel_task(tid, actor=f"cancel-w{w}", reason="起跑即取消")
            assert cancelled.status == TaskStatus.CANCELLED
            assert cancelled.finished_at_ms is not None
            note_cancelled(tid, cancelled.finished_at_ms)
            with lock:
                step0_cancel_results[tid] = cancelled
            stats["cancel_ok"] += 1
        else:
            # 另外 4 个线程起跑只做 claim，与上面 8 个取消形成确定的 claim/cancel 交错
            c = local.claim_task(f"w-{seed}-{w}")
            if c is None:
                stats["claim_empty"] += 1
            else:
                assert c.task_id in task_id_set
                tok = (c.task_id, c.attempt_id)
                own_tokens.append(tok)
                with lock:
                    known_tokens.append(tok)
                stats["claim_ok"] += 1

        barrier.wait(timeout=15.0)

        for step in range(steps_per_thread):
            # 假时钟随操作推进，使 finished_at_ms 在各时刻不同，从而能识别“被后续操作覆盖时间戳”的缺陷
            clock.advance_ms(rng.choice([0, 1, 2, 5, 20]))

            op = rng.choices(
                ["cancel", "claim", "complete", "fail", "redrive"],
                weights=[26, 20, 20, 20, 14],
                k=1,
            )[0]

            if op == "cancel":
                tid = (
                    f"missing-cancel-{seed}-{w}-{step}"
                    if rng.random() < 0.06
                    else rng.choice(task_ids)
                )
                try:
                    cancelled = local.cancel_task(
                        tid, actor=f"storm-{w}", reason="并发混战取消"
                    )
                except InvalidTaskStateError as exc:
                    assert exc.task_id == tid
                    assert exc.operation == "cancel"
                    stats["cancel_rejected"] += 1
                    observed_status = TaskStatus(exc.current_status)
                    if observed_status == TaskStatus.CANCELLED:
                        # cancelled 不可离开：异常后立刻回查仍为 cancelled 且无二次写入（无并发线程能合法改它）
                        cur = local.get_task(tid)
                        assert cur is not None and cur.status == TaskStatus.CANCELLED
                        note_cancelled(tid, cur.finished_at_ms)
                    elif observed_status == TaskStatus.SUCCEEDED:
                        # succeeded 同样是不可离开的终态，回查必须保持 succeeded
                        cur = local.get_task(tid)
                        assert cur is not None and cur.status == TaskStatus.SUCCEEDED
                except TaskNotFoundError as exc:
                    assert exc.task_id == tid
                    assert tid not in task_id_set  # 24 个真实任务从不删除，只有故意构造的缺失 id 才 NotFound
                    assert local.get_task(tid) is None
                    stats["cancel_not_found"] += 1
                else:
                    assert cancelled.status == TaskStatus.CANCELLED
                    note_cancelled(tid, cancelled.finished_at_ms)
                    stats["cancel_ok"] += 1

            elif op == "claim":
                c = local.claim_task(f"w-{seed}-{w}")
                if c is None:
                    stats["claim_empty"] += 1
                else:
                    assert c.task_id in task_id_set
                    assert c.task.status == TaskStatus.RUNNING
                    tok = (c.task_id, c.attempt_id)
                    own_tokens.append(tok)
                    with lock:
                        known_tokens.append(tok)
                    stats["claim_ok"] += 1

            elif op in ("complete", "fail"):
                # 只使用自己刚领到/记住的旧 token，或共享池里其他线程记住的旧 token
                token: tuple[str, str] | None = None
                if own_tokens and rng.random() < 0.55:
                    token = rng.choice(own_tokens)
                else:
                    with lock:
                        pool_tokens = list(known_tokens)
                    if pool_tokens:
                        token = rng.choice(pool_tokens)
                    elif own_tokens:
                        token = rng.choice(own_tokens)

                if token is None:
                    c = local.claim_task(f"w-fallback-{seed}-{w}")
                    if c is not None:
                        token = (c.task_id, c.attempt_id)
                        own_tokens.append(token)
                        with lock:
                            known_tokens.append(token)
                        stats["claim_ok"] += 1

                if token is not None:
                    token_tid, token_aid = token
                    # 在发起回调前读取单调 cancelled 集合：若已在此集合中，则从线性化时点起该任务必然一直是
                    # cancelled（真实时间顺序：cancel 提交 -> 入集合 -> 本线程加锁读到 -> 发起回调），无并发误判。
                    with lock:
                        already_cancelled = token_tid in known_cancelled
                    pre_cancel_snapshot = None
                    if already_cancelled:
                        pre_cancel_snapshot = local.get_task(token_tid)
                        assert pre_cancel_snapshot is not None
                        assert pre_cancel_snapshot.status == TaskStatus.CANCELLED
                        note_cancelled(token_tid, pre_cancel_snapshot.finished_at_ms)

                    if op == "complete":
                        ok = local.complete_attempt(token_tid, token_aid)
                        assert isinstance(ok, bool)
                        stats["complete_calls"] += 1
                    else:
                        kind = rng.choice(["retryable", "permanent", "timeout"])
                        ok = local.fail_attempt(
                            token_tid,
                            token_aid,
                            error_kind=kind,
                            error_message=f"storm-fail-{kind}",
                            retry_delay_ms=rng.choice([0, 5, 30]),
                        )
                        assert isinstance(ok, bool)
                        stats["fail_calls"] += 1

                    if already_cancelled and pre_cancel_snapshot is not None:
                        # 回调针对已取消任务，无论 token 新旧都必须返回 False，且 finished_at_ms 不变
                        assert ok is False, "已取消任务的历史 token 回调在并发下绝不能生效"
                        post_c = local.get_task(token_tid)
                        assert post_c is not None and post_c.status == TaskStatus.CANCELLED
                        assert post_c.finished_at_ms == pre_cancel_snapshot.finished_at_ms
                        stats["late_on_cancelled_verified"] += 1

            else:  # redrive
                with lock:
                    cancelled_candidates = sorted(known_cancelled)
                target_cancelled = bool(cancelled_candidates) and rng.random() < 0.55
                if target_cancelled:
                    tid = rng.choice(cancelled_candidates)
                else:
                    tid = (
                        f"missing-redrive-{seed}-{w}-{step}"
                        if rng.random() < 0.05
                        else rng.choice(task_ids)
                    )
                try:
                    out = local.redrive_task(
                        tid, extra_attempts=1, actor=f"redriver-{w}"
                    )
                except InvalidTaskStateError as exc:
                    assert exc.task_id == tid
                    assert exc.operation == "redrive"
                    if target_cancelled:
                        # 对单调 cancelled 集合中的任务重投：必须抛 InvalidTaskStateError 且状态原因即 cancelled
                        assert TaskStatus(exc.current_status) == TaskStatus.CANCELLED
                        cur = local.get_task(tid)
                        assert cur is not None and cur.status == TaskStatus.CANCELLED
                        note_cancelled(tid, cur.finished_at_ms)
                    else:
                        cur = local.get_task(tid)
                        if cur is not None and cur.status == TaskStatus.CANCELLED:
                            note_cancelled(tid, cur.finished_at_ms)
                    stats["redrive_rejected"] += 1
                except TaskNotFoundError as exc:
                    assert exc.task_id == tid
                    assert tid not in task_id_set
                    assert local.get_task(tid) is None
                    stats["redrive_not_found"] += 1
                else:
                    # 只有 dead_letter -> pending 才允许成功；cancelled 绝不能被重投回 pending
                    assert not target_cancelled, "cancelled 任务绝不能被 redrive_task 重投回 pending"
                    assert out.status == TaskStatus.PENDING
                    stats["redrive_ok"] += 1

        return stats

    total_stats: Counter = Counter()
    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        futures = [executor.submit(run_worker, w) for w in range(thread_count)]
        for f in futures:
            total_stats.update(f.result())  # 线程内未捕获的真实异常在此原样抛出，绝不掩盖

    # 起跑确定性动作保证 8 个专属任务全部进入 cancelled，且保存了第一次取消返回的时间戳
    assert len(step0_cancel_results) == 8
    assert total_stats["cancel_ok"] >= 8
    assert total_stats["redrive_rejected"] > 0

    # 并发写完全结束后再跑两套不变量检查器（覆盖事务回滚干净、无幽灵尝试、事件链闭合）
    check_all_invariants(db_path)
    _assert_store_invariants(store)

    all_events = store.list_events(limit=100_000)
    events_by_task: dict[str, list] = defaultdict(list)
    for ev in all_events:
        events_by_task[ev.task_id].append(ev)

    # 全库范围检查：任何出现过 task_cancelled 的任务绝不能出现 task_succeeded，且取消后没有任何后续状态事件
    for tid, t_events in events_by_task.items():
        types = [e.event_type for e in t_events]
        if "task_cancelled" in types:
            assert "task_succeeded" not in types, "曾经 cancelled 的任务绝不能变成 succeeded"
            # 注意：任务在取消之前允许经历 dead_letter -> task_redrive -> pending；禁止的是取消之后的 redrive
            first_cancel_idx = types.index("task_cancelled")
            assert types.count("task_cancelled") == 1
            assert first_cancel_idx == len(types) - 1, "cancelled 一旦置位，之后绝不能出现 redrive 或其他状态事件"

    final_tasks = {t.id: t for t in store.list_tasks(limit=200)}
    cancelled_tasks = {tid: t for tid, t in final_tasks.items() if t.status == TaskStatus.CANCELLED}
    assert len(cancelled_tasks) >= 8
    for tid in task_ids[:8]:
        assert tid in cancelled_tasks

    for tid, t in cancelled_tasks.items():
        t_events = events_by_task[tid]
        cancel_events = [e for e in t_events if e.event_type == "task_cancelled"]
        # 重复/并发取消抛异常时零副作用：每个 cancelled 任务有且仅有一条取消事件
        assert len(cancel_events) == 1
        ev_cancel = cancel_events[0]
        # task_cancelled 必须是最后一条事件，取消后无任何状态迁移事件
        assert t_events[-1].seq == ev_cancel.seq
        # finished_at_ms 仍是第一次取消写入的时间，未被后续操作改动
        assert t.finished_at_ms == ev_cancel.created_at_ms
        assert t.updated_at_ms == ev_cancel.created_at_ms
        # 所有并发线程在任何时刻观测到的 cancelled.finished_at_ms 也完全一致（集合只有一个元素）
        assert observed_cancel_finished[tid] == {ev_cancel.created_at_ms}

    # 对起跑 8 个任务额外核对：第一次成功取消返回的 finished_at_ms 与最终持久化值严格一致
    for tid, first_cancel in step0_cancel_results.items():
        assert cancelled_tasks[tid].finished_at_ms == first_cancel.finished_at_ms
        assert cancelled_tasks[tid].updated_at_ms == first_cancel.updated_at_ms

    # 推进假时钟到很远的未来，对所有最终 cancelled 任务做穷举迟到回调与 redrive 零副作用验证
    clock.advance_ms(10_000_000)
    pre_probe_tasks = {tid: store.get_task(tid) for tid in cancelled_tasks}
    pre_probe_attempts = {tid: store.list_attempts(tid) for tid in cancelled_tasks}
    pre_probe_events = store.list_events(limit=100_000)

    rejected_redrives = 0
    for tid in cancelled_tasks:
        for att in pre_probe_attempts[tid]:
            assert store.complete_attempt(tid, att.id) is False
            for kind in ("retryable", "permanent", "timeout"):
                assert (
                    store.fail_attempt(
                        tid,
                        att.id,
                        error_kind=kind,
                        error_message=f"取消后迟到回调-{kind}",
                        retry_delay_ms=50_000,
                    )
                    is False
                )

        with pytest.raises(InvalidTaskStateError) as ei_rd:
            store.redrive_task(tid, extra_attempts=2, actor="post-storm-redrive")
        assert ei_rd.value.task_id == tid
        assert TaskStatus(ei_rd.value.current_status) == TaskStatus.CANCELLED
        assert ei_rd.value.operation == "redrive"
        rejected_redrives += 1

        with pytest.raises(InvalidTaskStateError) as ei_cancel_again:
            store.cancel_task(tid, actor="post-storm-cancel", reason="重复取消")
        assert TaskStatus(ei_cancel_again.value.current_status) == TaskStatus.CANCELLED
        assert ei_cancel_again.value.operation == "cancel"

    assert rejected_redrives == len(cancelled_tasks) >= 8
    # 以上全部回调、重投与重复取消均为拒绝路径：事件流、任务行、尝试行完全零变化
    assert store.list_events(limit=100_000) == pre_probe_events
    for tid in cancelled_tasks:
        cur_t = store.get_task(tid)
        assert cur_t == pre_probe_tasks[tid]
        assert cur_t is not None and cur_t.finished_at_ms == pre_probe_tasks[tid].finished_at_ms
        assert store.list_attempts(tid) == pre_probe_attempts[tid]

    check_all_invariants(db_path)
    _assert_store_invariants(store)


def test_cancel_rejection_paths_have_zero_side_effects(
    store: TaskStore, fake_clock: FakeClock
):
    """succeeded/dead_letter/cancelled、不存在 id、非法 actor 的取消拒绝均零写入零事件。"""
    # 依次“创建->领取->推进状态”，确保 claim_task 精确作用于目标任务
    t_succ = _create_task(store, "rej-succ")
    c_succ = store.claim_task("w-succ")
    assert c_succ is not None and c_succ.task_id == t_succ.id
    assert store.complete_attempt(t_succ.id, c_succ.attempt_id) is True
    succ_after = store.get_task(t_succ.id)
    assert succ_after is not None and succ_after.status == TaskStatus.SUCCEEDED

    t_dead = _create_task(store, "rej-dead", max_attempts=1)
    c_dead = store.claim_task("w-dead")
    assert c_dead is not None and c_dead.task_id == t_dead.id
    assert (
        store.fail_attempt(
            t_dead.id, c_dead.attempt_id, error_kind="permanent", error_message="fatal"
        )
        is True
    )
    dead_after = store.get_task(t_dead.id)
    assert dead_after is not None and dead_after.status == TaskStatus.DEAD_LETTER

    t_canc = _create_task(store, "rej-canc")
    store.cancel_task(t_canc.id, actor="first-operator", reason="首次取消")
    canc_after = store.get_task(t_canc.id)
    assert canc_after is not None and canc_after.status == TaskStatus.CANCELLED

    for tid, expected_status in (
        (t_succ.id, TaskStatus.SUCCEEDED),
        (t_dead.id, TaskStatus.DEAD_LETTER),
        (t_canc.id, TaskStatus.CANCELLED),
    ):
        before_task = store.get_task(tid)
        before_attempts = store.list_attempts(tid)
        before_events = store.list_events(limit=100_000)

        fake_clock.advance_ms(999)  # 若发生误写，时间戳必然改变
        with pytest.raises(InvalidTaskStateError) as ei:
            store.cancel_task(tid, actor="op-reject", reason="终态拒绝测试")

        assert ei.value.task_id == tid
        assert TaskStatus(ei.value.current_status) == expected_status
        assert ei.value.operation == "cancel"
        assert store.get_task(tid) == before_task
        assert store.list_attempts(tid) == before_attempts
        assert store.list_events(limit=100_000) == before_events
        _assert_store_invariants(store)

    # 不存在的任务 id：抛 TaskNotFoundError，不产生任何任务、尝试或事件
    before_missing_events = store.list_events(limit=100_000)
    before_missing_attempt_count = sum(
        len(store.list_attempts(tid))
        for tid in (t_succ.id, t_dead.id, t_canc.id)
    )
    missing_id = "task-does-not-exist-p304"
    with pytest.raises(TaskNotFoundError) as ei_nf:
        store.cancel_task(missing_id, actor="op-missing", reason="不存在任务")
    assert ei_nf.value.task_id == missing_id
    assert store.get_task(missing_id) is None
    assert store.list_events(limit=100_000) == before_missing_events
    assert (
        sum(len(store.list_attempts(tid)) for tid in (t_succ.id, t_dead.id, t_canc.id))
        == before_missing_attempt_count
    )
    _assert_store_invariants(store)

    # 空白或非字符串 actor：在开启写事务前即校验失败，pending 任务完全不变
    t_pending = _create_task(store, "rej-bad-actor")
    for bad_actor, exc_type in (("  ", ValueError), ("", ValueError), (None, TypeError), (123, TypeError)):
        before_task = store.get_task(t_pending.id)
        before_attempts = store.list_attempts(t_pending.id)
        before_events = store.list_events(limit=100_000)
        with pytest.raises(exc_type):
            store.cancel_task(t_pending.id, actor=bad_actor)  # type: ignore[arg-type]
        assert store.get_task(t_pending.id) == before_task
        assert store.list_attempts(t_pending.id) == before_attempts
        assert store.list_events(limit=100_000) == before_events
        _assert_store_invariants(store)

    check_all_invariants(store.db_path)


def test_cooperative_cancel_cannot_stop_uncooperative_external_code(
    store: TaskStore, fake_clock: FakeClock
):
    """边界说明的真实行为验证：协作式取消不能中止不响应取消的外部代码或阻塞子程序。

    本测试证明的不变量边界是：
    L1 只能阻止迟到回调改写任务状态，不能保证撤回或强行终止不配合的外部系统/阻塞代码（那属于外部超时与对账范畴）。

    场景中同步外部子程序明确收到了取消信号却故意忽略并继续跑完外部副作用；即便外部副作用真的全部发生、
    Handler 也正常返回了成功，L1 里的任务依然保持 cancelled，迟到的成功确认依然被数据库条件写拒绝（False / stale）。
    """
    external_started = threading.Event()
    release_external = threading.Event()
    external_cancel_signal = threading.Event()
    external_completed = threading.Event()
    external_effects: list[str] = []
    external_results: list[dict] = []

    async def scenario():

        def run_blocking_external() -> dict:
            """不配合取消的普通同步外部子程序：看见取消信号也继续完成剩余外部写入。"""
            external_effects.append("side-effect-1:external-write-a")
            external_started.set()
            # 模拟阻塞的外部调用：只有外部执行完成放行才会返回，L1 的任务取消并不能打断这里的阻塞
            if not release_external.wait(timeout=5.0):
                raise RuntimeError("外部子程序等待放行超时")
            # 此刻 external_cancel_signal 已经被外部操作者置位，但外部代码不配合，选择忽略并继续执行
            observed_cancel = external_cancel_signal.is_set()
            external_effects.append("side-effect-2:external-write-b")
            external_effects.append("side-effect-3:external-write-c")
            result = {"status": "external-completed", "observed_cancel_signal": observed_cancel}
            external_results.append(result)
            external_completed.set()
            return result

        async def uncooperative_handler(ctx: HandlerContext):
            # 把阻塞同步子程序放到线程里跑，事件循环本身并不持有该子程序的执行控制权
            return await asyncio.to_thread(run_blocking_external)

        reg = HandlerRegistry()
        reg.register("p304_uncooperative_external", uncooperative_handler)
        task = _create_task(store, "uncooperative-external", handler="p304_uncooperative_external")
        pool = WorkerPool(
            store,
            reg,
            worker_count=1,
            handler_timeout_ms=30_000,
            poll_interval_ms=5,
        )
        run_task = asyncio.create_task(pool.run_once("w-ext"))
        try:
            started_ok = await asyncio.wait_for(
                asyncio.to_thread(external_started.wait, 5.0), timeout=6.0
            )
            assert started_ok is True

            # 操作者向外部系统发出取消信号（外部系统收到但忽略），同时在 L1 取消任务
            external_cancel_signal.set()
            fake_clock.advance_ms(40)
            cancelled = store.cancel_task(
                task.id, actor="ops-edge", reason="演示外部不配合取消时的能力边界"
            )
            assert cancelled.status == TaskStatus.CANCELLED
            assert cancelled.finished_at_ms is not None
            # 关键事实：L1 任务已经 cancelled 时，外部子程序尚未完成，仍在继续运行！
            assert external_completed.is_set() is False
            _assert_store_invariants(store)

            fake_clock.advance_ms(5_000)  # 外部子程序在 L1 取消之后还继续耗费了 5 秒外部时间
            release_external.set()
            outcome = await asyncio.wait_for(run_task, timeout=5.0)
            return outcome, pool, task.id, cancelled
        finally:
            release_external.set()
            if not run_task.done():
                run_task.cancel()
                await asyncio.gather(run_task, return_exceptions=True)

    outcome, pool, task_id, cancelled = asyncio.run(scenario())

    # 1. 真实断言外部代码未被强行中止：它看见了取消信号，却完成了全部后续外部副作用并正常返回
    assert external_cancel_signal.is_set() is True
    assert external_completed.is_set() is True
    assert external_effects == [
        "side-effect-1:external-write-a",
        "side-effect-2:external-write-b",
        "side-effect-3:external-write-c",
    ]
    assert external_results == [
        {"status": "external-completed", "observed_cancel_signal": True}
    ]
    # L1 只能阻止迟到回调改写任务状态，不能保证撤回或强行终止不配合的外部系统/阻塞代码（那属于外部超时与对账范畴）。

    # 2. 外部代码虽然成功了，L1 任务依然保持 cancelled，完成时间仍是第一次取消的时刻
    final = store.get_task(task_id)
    assert final is not None and final.status == TaskStatus.CANCELLED
    assert final == cancelled
    assert final.finished_at_ms is not None and final.finished_at_ms == cancelled.finished_at_ms

    # 3. 迟到的成功确认被条件写拒绝：WorkerPool 计入 stale_ignored，直接调 complete/fail 也返回 False
    assert outcome == "stale"
    assert pool.stats.stale_ignored == 1
    assert pool.stats.succeeded == 0

    attempts = store.list_attempts(task_id)
    assert len(attempts) == 1
    assert attempts[0].status == AttemptStatus.RUNNING  # 尝试行从未被改写为 succeeded
    assert attempts[0].finished_at_ms is None
    assert store.complete_attempt(task_id, attempts[0].id) is False
    assert (
        store.fail_attempt(
            task_id,
            attempts[0].id,
            error_kind="retryable",
            error_message="外部迟到失败",
            retry_delay_ms=1,
        )
        is False
    )
    assert store.get_task(task_id) == cancelled

    task_events = [e for e in store.list_events(limit=1000) if e.task_id == task_id]
    assert [e.event_type for e in task_events] == ["task_created", "task_claimed", "task_cancelled"]
    _assert_store_invariants(store)
    check_all_invariants(store.db_path)
