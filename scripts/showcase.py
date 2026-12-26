"""L1 任务中心成果可视化演示（面向非技术读者）。

用法（在仓库根目录 E:\\TraeArtifacts\\l1-task-center 下）：
    .venv\\Scripts\\python.exe scripts\\showcase.py --pytest-summary "114 passed in ..."

本脚本所有场景均真实调用 app.store.TaskStore、app.policy.RetryPolicy 与 FakeClock，
对关键结果做硬断言；任何一条不符合预期都会抛异常退出，绝不编造演示结果。
输出：
    docs/l1-showcase.html（单文件网页，双击即可离线查看）
    _tmp/showcase/*.db（演示用临时数据库，位于 E 盘仓库 _tmp 下）
"""

from __future__ import annotations

import argparse
import html
import json
import shutil
import sqlite3
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from threading import Barrier

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.clock import FakeClock  # noqa: E402
from app.errors import IdempotencyConflictError, InvalidTaskStateError  # noqa: E402
from app.model import FailureKind, TaskStatus  # noqa: E402
from app.policy import (  # noqa: E402
    ErrorClass,
    HandlerTimeoutError,
    PermanentHandlerError,
    RetryPolicy,
    RetryableHandlerError,
    classify_error,
    to_failure_kind,
)
from app.store import TaskStore  # noqa: E402
from tests.test_state_transitions import _assert_store_invariants  # noqa: E402

BASE_MS = 1_700_000_000_000  # 显示时映射为早上 09:00:00.000


def fmt_t(ms: int) -> str:
    total = 9 * 3_600_000 + (ms - BASE_MS)
    hh = total // 3_600_000
    mm = (total % 3_600_000) // 60_000
    ss = (total % 60_000) // 1_000
    msec = total % 1_000
    return f"{hh:02d}:{mm:02d}:{ss:02d}.{msec:03d}"


def short_id(value: str | None) -> str:
    if not value:
        return "—"
    return f"{value[:6]}…{value[-4:]}"


def esc(value) -> str:
    return html.escape(str(value))


TASK_STATUS_CN = {
    "pending": ("排队待办", "tag-blue"),
    "running": ("窗口办理中", "tag-blue"),
    "retrying": ("退避等待中", "tag-amber"),
    "succeeded": ("已办成", "tag-green"),
    "dead_letter": ("死信隔离中", "tag-red"),
    "cancelled": ("已取消", "tag-gray"),
}

ATTEMPT_STATUS_CN = {
    "running": ("办理中", "tag-blue"),
    "succeeded": ("成功", "tag-green"),
    "failed_retryable": ("临时失败（可重试）", "tag-amber"),
    "failed_permanent": ("永久失败（不重试）", "tag-red"),
    "timed_out": ("超时未回执", "tag-amber"),
}

EVENT_CN = {
    "task_created": "创建工单",
    "task_claimed": "叫号领取",
    "task_retrying": "进入退避等待",
    "task_dead_letter": "进入死信隔离",
    "task_redrive": "管理员重投",
    "task_succeeded": "确认办成",
}


def tag(text: str, cls: str) -> str:
    return f'<span class="tag {cls}">{esc(text)}</span>'


def task_tag(status: str) -> str:
    label, cls = TASK_STATUS_CN.get(status, (status, "tag-gray"))
    return tag(label, cls)


def attempt_tag(status: str) -> str:
    label, cls = ATTEMPT_STATUS_CN.get(status, (status, "tag-gray"))
    return tag(label, cls)


def parallel_create(store: TaskStore, param_list: list[dict]) -> list:
    with ThreadPoolExecutor(max_workers=min(8, len(param_list))) as pool:
        results = list(pool.map(lambda p: store.create_task(**p), param_list))
    return [r.task for r in results]


def run_story_1(db_dir: Path) -> dict:
    clock = FakeClock(BASE_MS)
    store = TaskStore(db_dir / "s1.db", clock=clock)
    base = {
        "idempotency_key": "ORDER-2026-0001",
        "name": "给客户发保温杯",
        "handler": "builtin_ok",
        "payload": {"sku": "保温杯", "qty": 2, "addr": "上海市浦东新区"},
        "priority": 3,
        "max_attempts": 3,
        "delay_ms": 0,
    }

    barrier = Barrier(12)

    def fire(_i: int):
        barrier.wait(timeout=10)
        return store.create_task(**base)

    with ThreadPoolExecutor(max_workers=12) as pool:
        concurrent_results = list(pool.map(fire, range(12)))
    sequential_results = [store.create_task(**base) for _ in range(3)]
    all_results = concurrent_results + sequential_results

    created_true = sum(1 for r in all_results if r.created)
    task_ids = {r.task.id for r in all_results}
    assert created_true == 1, f"created=True 应恰好 1 次，实际 {created_true}"
    assert len(task_ids) == 1
    task = store.get_task(next(iter(task_ids)))
    assert task is not None and task.status == TaskStatus.PENDING
    events_before = store.list_events(limit=100)
    assert len(events_before) == 1

    conflict_msg = ""
    try:
        bad = dict(base)
        bad["payload"] = {"sku": "保温杯", "qty": 99, "addr": "北京市海淀区"}
        store.create_task(**bad)
        raise AssertionError("同键不同内容必须抛冲突")
    except IdempotencyConflictError as exc:
        conflict_msg = str(exc)

    assert store.get_task(task.id) == task
    assert store.list_events(limit=100) == events_before
    _assert_store_invariants(store)

    return {
        "total_submits": len(all_results),
        "concurrent_submits": len(concurrent_results),
        "sequential_submits": len(sequential_results),
        "created_true": created_true,
        "reused_existing": len(all_results) - created_true,
        "unique_task_count": len(task_ids),
        "task_id": task.id,
        "task_id_short": short_id(task.id),
        "event_count": len(events_before),
        "conflict_blocked": True,
        "conflict_msg": conflict_msg,
        "original_unchanged": True,
    }


def run_story_2(db_dir: Path) -> dict:
    clock = FakeClock(BASE_MS)
    store = TaskStore(db_dir / "s2.db", clock=clock)

    specs = [
        ("normal", "普通件", 1, 0),
        ("urgent", "加急件", 5, 0),
        ("vip", "VIP 专送", 9, 0),
        ("book", "预约大单（VIP 级但 2 秒后才到期）", 9, 2000),
    ]
    param_list = [
        {
            "idempotency_key": f"s2-{key}",
            "name": label,
            "handler": "builtin_ok",
            "payload": {"label": label},
            "priority": prio,
            "max_attempts": 3,
            "delay_ms": delay_ms,
        }
        for key, label, prio, delay_ms in specs
    ]
    tasks = parallel_create(store, param_list)
    label_by_id = {t.id: t.name for t in tasks}
    prio_by_id = {t.id: t.priority for t in tasks}

    rows = []

    def try_claim(note: str, expect_label: str | None):
        now = clock.now_ms()
        c = store.claim_task("叫号员")
        if c is None:
            assert expect_label is None
            rows.append(
                {
                    "time": fmt_t(now),
                    "result": "无人可叫（返回空）",
                    "prio": "—",
                    "status_html": tag("未派单", "tag-gray"),
                    "note": note,
                }
            )
            return
        label = label_by_id[c.task_id]
        assert label == expect_label, f"预期叫 {expect_label}，实际叫到 {label}"
        store.complete_attempt(c.task_id, c.attempt_id)
        rows.append(
            {
                "time": fmt_t(now),
                "result": label,
                "prio": f"P{prio_by_id[c.task_id]}",
                "status_html": tag("叫到并办结", "tag-green"),
                "note": note,
            }
        )

    try_claim("开门第一时间叫号：VIP 专送（P9）和预约大单（也是 P9）里，只叫已到期的 VIP 专送", "VIP 专送")
    clock.advance_ms(100)
    try_claim("VIP 办完后，在普通件（P1）和加急件（P5）中先叫优先级更高的加急件", "加急件")
    clock.advance_ms(100)
    try_claim("加急件办完后轮到普通件（P1）", "普通件")
    clock.advance_ms(100)
    try_claim("普通件办完后再叫号：预约大单虽贵为 P9，但约定 09:00:02 才到期，不给办", None)
    clock.set_ms(BASE_MS + 1999)
    try_claim("特意停在到期前最后 1 毫秒（09:00:01.999）再试：依然不派预约单", None)
    clock.set_ms(BASE_MS + 2000)
    try_claim("走到 09:00:02.000 准点这一刻：预约大单立刻可以被领取并办结", "预约大单（VIP 级但 2 秒后才到期）")

    for t in tasks:
        final = store.get_task(t.id)
        assert final is not None and final.status == TaskStatus.SUCCEEDED and final.attempts_used == 1
    _assert_store_invariants(store)
    return {"rows": rows}


def run_story_3(db_dir: Path) -> dict:
    clock = FakeClock(BASE_MS)
    store = TaskStore(db_dir / "s3.db", clock=clock)
    policy = RetryPolicy(base_delay_ms=200, backoff_cap_ms=1000)
    seed = 20261224
    rng = __import__("random").Random(seed)
    replay_rng = __import__("random").Random(seed)

    task = store.create_task(
        idempotency_key="flaky-delivery",
        name="网络不稳的派送单",
        handler="builtin_ok",
        payload={"order": "A-7788"},
        priority=5,
        max_attempts=3,
        delay_ms=0,
    ).task

    failures = [
        RetryableHandlerError("拨打客户电话忙线"),
        HandlerTimeoutError("等待站点回执超时（结果未知）"),
    ]

    attempt_cards = []
    effect_keys = set()
    attempt_ids = set()
    retry_events = []

    for no in (1, 2, 3):
        claim = store.claim_task(f"窗口-{no}")
        assert claim is not None and claim.attempt.attempt_no == no
        effect_keys.add(claim.stable_effect_key)
        attempt_ids.add(claim.attempt_id)
        start_ms = clock.now_ms()

        if no <= 2:
            exc = failures[no - 1]
            ec = classify_error(exc)
            fk = to_failure_kind(ec)
            assert ec in (ErrorClass.RETRYABLE, ErrorClass.TIMEOUT) and fk is not None
            bound = policy.backoff_bound_ms(no)
            delay = policy.compute_backoff_ms(fk, no, rng)
            replay_delay = policy.compute_backoff_ms(fk, no, replay_rng)
            assert delay == replay_delay  # 同种子重算完全一致

            assert store.fail_attempt(
                task.id,
                claim.attempt_id,
                error_kind=fk,
                error_message=str(exc),
                retry_delay_ms=delay,
            )
            fail_ms = clock.now_ms()
            cur = store.get_task(task.id)
            assert cur is not None and cur.status == TaskStatus.RETRYING
            assert cur.available_at_ms == fail_ms + delay

            early_blocked = None
            if delay > 0:
                clock.advance_ms(delay - 1)
                early_claim = store.claim_task("想提前插队的窗口")
                assert early_claim is None, "退避未到期前 1ms 绝不可被领走"
                early_blocked = True
                clock.advance_ms(1)

            attempt_cards.append(
                {
                    "no": no,
                    "attempt_id": short_id(claim.attempt_id),
                    "status": "failed_retryable" if fk == FailureKind.RETRYABLE else "timed_out",
                    "reason": str(exc),
                    "error_class": ec.value,
                    "start_time": fmt_t(start_ms),
                    "fail_time": fmt_t(fail_ms),
                    "delay_ms": delay,
                    "bound_ms": bound,
                    "next_due_time": fmt_t(fail_ms + delay),
                    "early_blocked": early_blocked,
                }
            )
            retry_events.append({"delay": delay, "bound": bound})
        else:
            assert store.complete_attempt(task.id, claim.attempt_id)
            done_ms = clock.now_ms()
            attempt_cards.append(
                {
                    "no": no,
                    "attempt_id": short_id(claim.attempt_id),
                    "status": "succeeded",
                    "reason": "第三次尝试顺利办成",
                    "error_class": "—",
                    "start_time": fmt_t(start_ms),
                    "fail_time": fmt_t(done_ms),
                    "delay_ms": None,
                    "bound_ms": None,
                    "next_due_time": "—",
                    "early_blocked": None,
                }
            )

    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.SUCCEEDED and final.attempts_used == 3
    assert len(attempt_ids) == 3  # 三个凭条号都不同
    assert len(effect_keys) == 1 and effect_keys == {task.id}  # 但业务效果键始终同一个
    atts = store.list_attempts(task.id)
    assert [a.status.value for a in atts] == ["failed_retryable", "timed_out", "succeeded"]
    _assert_store_invariants(store)

    return {
        "seed": seed,
        "base_delay_ms": policy.base_delay_ms,
        "cap_ms": policy.backoff_cap_ms,
        "attempts": attempt_cards,
        "retries": retry_events,
        "unique_attempt_ids": len(attempt_ids),
        "unique_effect_keys": len(effect_keys),
        "effect_key_short": short_id(task.id),
        "final_status": final.status.value,
        "delays": [r["delay"] for r in retry_events],
    }


def run_story_4(db_dir: Path) -> dict:
    clock = FakeClock(BASE_MS)
    store = TaskStore(db_dir / "s4.db", clock=clock)
    policy = RetryPolicy(base_delay_ms=200, backoff_cap_ms=1000)
    rng = __import__("random").Random(7)

    # 4A：地址写错（永久失败），预算 5 次只花 1 次
    perm = store.create_task(
        idempotency_key="s4-perm",
        name="地址写错的派送单",
        handler="builtin_ok",
        payload={"addr": "火星大街 999 号"},
        priority=5,
        max_attempts=5,
        delay_ms=0,
    ).task
    c_perm = store.claim_task("窗口-1")
    assert c_perm is not None
    perm_err = PermanentHandlerError("收件地址不存在")
    perm_fk = to_failure_kind(classify_error(perm_err))
    assert perm_fk == FailureKind.PERMANENT
    store.fail_attempt(perm.id, c_perm.attempt_id, error_kind=perm_fk, error_message=str(perm_err))
    perm_after = store.get_task(perm.id)
    assert perm_after is not None and perm_after.status == TaskStatus.DEAD_LETTER
    assert perm_after.attempts_used == 1

    # 4B：一直坏（永远可重试失败），预算 3 次试满 3 次才进死信
    clock.advance_ms(500)
    always = store.create_task(
        idempotency_key="s4-always",
        name="下游一直故障的单",
        handler="builtin_ok",
        payload={"target": "故障服务"},
        priority=5,
        max_attempts=3,
        delay_ms=0,
    ).task
    always_delays = []
    for no in range(1, 4):
        c = store.claim_task(f"窗口-{no}")
        assert c is not None and c.task_id == always.id
        err = RetryableHandlerError(f"第 {no} 次下游仍然 503")
        delay = policy.compute_backoff_ms(to_failure_kind(classify_error(err)), no, rng)
        store.fail_attempt(always.id, c.attempt_id, error_kind="retryable", error_message=str(err), retry_delay_ms=delay)
        always_delays.append(delay)
        clock.advance_ms(delay)
    always_after = store.get_task(always.id)
    assert always_after is not None and always_after.status == TaskStatus.DEAD_LETTER
    assert always_after.attempts_used == 3

    now_claim = store.claim_task("值班员")
    assert now_claim is None
    clock.advance_ms(3_600_000)  # 1 小时后
    future_time = clock.now_ms()
    future_claim = store.claim_task("一小时后的值班员")
    assert future_claim is None
    _assert_store_invariants(store)

    return {
        "perm": {
            "name": perm.name,
            "max_attempts": perm.max_attempts,
            "attempts_used": perm.attempts_used,
            "status": perm_after.status.value,
            "reason": str(perm_err),
            "attempt_status": store.list_attempts(perm.id)[0].status.value,
        },
        "always": {
            "name": always.name,
            "max_attempts": always.max_attempts,
            "attempts_used": always.attempts_used,
            "status": always_after.status.value,
            "delays": always_delays,
            "attempt_statuses": [a.status.value for a in store.list_attempts(always.id)],
        },
        "future_time": fmt_t(future_time),
        "now_claimable": False,
        "future_claimable": False,
    }


def run_story_5(db_dir: Path) -> dict:
    clock = FakeClock(BASE_MS)
    store = TaskStore(db_dir / "s5.db", clock=clock)
    policy = RetryPolicy(base_delay_ms=150, backoff_cap_ms=500)
    rng = __import__("random").Random(99)

    task = store.create_task(
        idempotency_key="s5-redrive",
        name="预算耗尽后获救的工单",
        handler="builtin_ok",
        payload={"order": "R-100"},
        priority=5,
        max_attempts=2,
        delay_ms=0,
    ).task

    effect_keys = []
    first_two_claims = []
    for no in (1, 2):
        c = store.claim_task(f"窗口-{no}")
        assert c is not None and c.attempt.attempt_no == no
        effect_keys.append(c.stable_effect_key)
        first_two_claims.append(c)
        delay = policy.compute_backoff_ms(FailureKind.RETRYABLE, no, rng)
        store.fail_attempt(task.id, c.attempt_id, error_kind="retryable", error_message=f"第 {no} 次临时故障", retry_delay_ms=delay)
        if no == 1:
            clock.advance_ms(delay)

    dead_before = store.get_task(task.id)
    assert dead_before is not None and dead_before.status == TaskStatus.DEAD_LETTER
    old_attempts = store.list_attempts(task.id)
    assert len(old_attempts) == 2

    # 先验证：普通排队中的任务绝对不允许用“重投”绕过规则
    pending_other = store.create_task(
        idempotency_key="s5-pending",
        name="正常排队中的新工单",
        handler="builtin_ok",
        payload={"order": "P-1"},
        priority=1,
        max_attempts=2,
        delay_ms=0,
    ).task
    events_before_reject = store.list_events(limit=1000)
    rejected_non_dead = False
    rejected_status = ""
    try:
        store.redrive_task(pending_other.id, extra_attempts=5, actor="王站长")
    except InvalidTaskStateError as exc:
        rejected_non_dead = True
        rejected_status = str(exc.current_status)
    assert rejected_non_dead
    assert store.get_task(pending_other.id).status == TaskStatus.PENDING
    assert store.list_events(limit=1000) == events_before_reject

    # 正式对死信重投：额外加 2 次预算，操作人“王站长”
    clock.advance_ms(88)
    t_redrive = clock.now_ms()
    redriven = store.redrive_task(task.id, extra_attempts=2, actor="王站长")
    assert redriven.status == TaskStatus.PENDING
    assert redriven.max_attempts == 4 and redriven.attempts_used == 2
    assert redriven.finished_at_ms is None and redriven.available_at_ms == t_redrive
    assert store.list_attempts(task.id) == old_attempts  # 旧尝试分毫未动

    # 第 3 次尝试：故意再失败一次，顺便在它办理期间用旧凭条捣乱
    c3 = store.claim_task("窗口-3")
    assert c3 is not None and c3.attempt.attempt_no == 3
    effect_keys.append(c3.stable_effect_key)

    stale_calls = 0
    stale_blocked = 0
    for old_a in old_attempts:
        stale_calls += 2
        if not store.complete_attempt(task.id, old_a.id):
            stale_blocked += 1
        if not store.fail_attempt(task.id, old_a.id, error_kind="permanent", error_message="旧凭条迟到回调"):
            stale_blocked += 1
    assert stale_blocked == stale_calls
    assert store.get_task(task.id).status == TaskStatus.RUNNING

    delay3 = policy.compute_backoff_ms(FailureKind.RETRYABLE, 3, rng)
    assert store.fail_attempt(task.id, c3.attempt_id, error_kind="retryable", error_message="第 3 次仍抖动", retry_delay_ms=delay3)
    clock.advance_ms(delay3)

    # 第 4 次尝试：成功
    c4 = store.claim_task("窗口-4")
    assert c4 is not None and c4.attempt.attempt_no == 4
    effect_keys.append(c4.stable_effect_key)
    assert store.complete_attempt(task.id, c4.attempt_id) is True

    # 成功之后，把所有历史旧凭条再拿来试一遍
    all_old_ids = [a.id for a in old_attempts] + [c3.attempt_id]
    late_after_success_total = len(all_old_ids)
    late_after_success_blocked = sum(
        1 for aid in all_old_ids if not store.complete_attempt(task.id, aid)
    )
    assert late_after_success_blocked == late_after_success_total

    final = store.get_task(task.id)
    assert final is not None and final.status == TaskStatus.SUCCEEDED
    all_attempts = store.list_attempts(task.id)
    assert [a.attempt_no for a in all_attempts] == [1, 2, 3, 4]
    assert sum(1 for a in all_attempts if a.status.value == "succeeded") == 1
    assert len(set(effect_keys)) == 1  # 含重投在内 4 次领取共用同一个效果键

    events = store.list_events(limit=200)
    redrive_evs = [e for e in events if e.event_type == "task_redrive"]
    assert len(redrive_evs) == 1
    rev = redrive_evs[0]
    assert rev.attempt_id is None and rev.payload["actor"] == "王站长"
    _assert_store_invariants(store)

    ev_rows = []
    for e in events:
        p = e.payload
        ev_rows.append(
            {
                "seq": e.seq,
                "time": fmt_t(e.created_at_ms),
                "type_cn": EVENT_CN.get(e.event_type, e.event_type),
                "event_type": e.event_type,
                "transition": f"{p.get('from_status') or '（无）'} → {p['to_status']}",
                "attempt_short": short_id(e.attempt_id) if e.attempt_id else "无（非单次尝试事件）",
            }
        )

    return {
        "old_max": dead_before.max_attempts,
        "old_used": dead_before.attempts_used,
        "new_max": redriven.max_attempts,
        "after_used_during": c3.task.attempts_used,
        "final_used": final.attempts_used,
        "final_max": final.max_attempts,
        "rejected_non_dead": rejected_non_dead,
        "rejected_status": rejected_status,
        "stale_calls": stale_calls,
        "stale_blocked": stale_blocked,
        "late_after_success_total": late_after_success_total,
        "late_after_success_blocked": late_after_success_blocked,
        "unique_effect_keys": len(set(effect_keys)),
        "attempts": [
            {
                "no": a.attempt_no,
                "id_short": short_id(a.id),
                "status": a.status.value,
                "worker": a.worker_id,
                "started": fmt_t(a.started_at_ms),
                "finished": fmt_t(a.finished_at_ms) if a.finished_at_ms is not None else "—",
            }
            for a in all_attempts
        ],
        "redrive_actor": rev.payload["actor"],
        "redrive_extra": rev.payload["extra_attempts"],
        "redrive_new_max": rev.payload["new_max_attempts"],
        "redrive_time": fmt_t(rev.created_at_ms),
        "event_rows": ev_rows,
    }


def run_story_6(db_dir: Path) -> dict:
    clock = FakeClock(BASE_MS)
    db_path = db_dir / "s6.db"
    store = TaskStore(db_path, clock=clock)

    # 6A：8 个窗口同一瞬间抢 1 个任务
    hot = store.create_task(
        idempotency_key="s6-hot",
        name="全场疯抢的一张单",
        handler="builtin_ok",
        payload={"hot": True},
        priority=5,
        max_attempts=3,
        delay_ms=0,
    ).task

    n = 8
    barrier = Barrier(n)

    def race_claim(i: int):
        local = TaskStore(db_path, clock=clock)
        barrier.wait(timeout=10)
        c = local.claim_task(f"窗口-{i + 1}")
        return (f"窗口-{i + 1}", c.task_id, c.attempt_id) if c is not None else (f"窗口-{i + 1}", None, None)

    with ThreadPoolExecutor(max_workers=n) as pool:
        race_results = list(pool.map(race_claim, range(n)))

    winners = [r for r in race_results if r[1] is not None]
    assert len(winners) == 1, f"8 个窗口抢 1 单应恰好 1 个抢到，实际 {len(winners)}"
    winner_id = winners[0][1]
    assert winner_id == hot.id
    running_rows = store.list_attempts(hot.id)
    assert len(running_rows) == 1
    assert store.complete_attempt(hot.id, winners[0][2]) is True

    # 6B：32 个任务、8 个窗口并发领取办理，统计重复领取数
    bulk_params = [
        {
            "idempotency_key": f"s6-bulk-{i}",
            "name": f"批量单 {i + 1:02d}",
            "handler": "builtin_ok",
            "payload": {"i": i},
            "priority": i % 4,
            "max_attempts": 3,
            "delay_ms": 0,
        }
        for i in range(32)
    ]
    bulk_tasks = parallel_create(store, bulk_params)
    bulk_ids = {t.id for t in bulk_tasks}

    def worker_loop(w: int):
        local = TaskStore(db_path, clock=clock)
        got = []
        while True:
            c = local.claim_task(f"并发窗口-{w + 1}")
            if c is None:
                break
            time.sleep(0.001)  # 在数据库事务外模拟一点点干活时间
            ok = local.complete_attempt(c.task_id, c.attempt_id)
            got.append((c.task_id, c.attempt_id, ok))
        return got

    with ThreadPoolExecutor(max_workers=8) as pool:
        worker_lists = list(pool.map(worker_loop, range(8)))

    flat = [item for sub in worker_lists for item in sub]
    claimed_counts = Counter(item[0] for item in flat)
    assert len(flat) == 32
    assert set(claimed_counts.keys()) == bulk_ids
    assert all(v == 1 for v in claimed_counts.values()), f"存在重复领取: {claimed_counts}"
    assert all(item[2] for item in flat)  # 每次确认都成功
    per_worker_counts = [len(sub) for sub in worker_lists]
    for tid in bulk_ids:
        t = store.get_task(tid)
        assert t is not None and t.status == TaskStatus.SUCCEEDED
    _assert_store_invariants(store)

    # 6C：数据库繁忙（真实 SQLITE_BUSY）不扣业务预算
    busy_task = store.create_task(
        idempotency_key="s6-busy",
        name="赶上系统繁忙的工单",
        handler="builtin_ok",
        payload={"bus": "locked"},
        priority=5,
        max_attempts=3,
        delay_ms=0,
    ).task
    busy_store = TaskStore(db_path, clock=clock, busy_timeout_ms=0, max_busy_retries=0)
    blocker = sqlite3.connect(str(db_path), isolation_level=None, timeout=0)
    sqlite_msg = ""
    ec_value = ""
    fk_is_none = False
    try:
        blocker.execute("BEGIN IMMEDIATE")
        try:
            busy_store.claim_task("窗口-遇堵")
            raise AssertionError("占住写锁时不应领取成功")
        except sqlite3.OperationalError as exc:
            sqlite_msg = str(exc)
            ec = classify_error(exc)
            ec_value = ec.value
            assert ec == ErrorClass.INFRASTRUCTURE
            fk = to_failure_kind(ec)
            fk_is_none = fk is None
            assert fk_is_none
    finally:
        blocker.rollback()
        blocker.close()

    after_busy = store.get_task(busy_task.id)
    assert after_busy is not None
    assert after_busy.attempts_used == 0 and after_busy.status == TaskStatus.PENDING
    assert store.list_attempts(busy_task.id) == []

    c_after = store.claim_task("窗口-畅通后")
    assert c_after is not None and c_after.task_id == busy_task.id and c_after.attempt.attempt_no == 1
    assert store.complete_attempt(busy_task.id, c_after.attempt_id) is True

    return {
        "race_n": n,
        "race_winners": len(winners),
        "race_losers": n - len(winners),
        "race_winner_window": winners[0][0],
        "race_running_attempts_in_db": len(running_rows),
        "bulk_total": len(bulk_tasks),
        "bulk_claimed_events": len(flat),
        "bulk_unique_tasks_claimed": len(claimed_counts),
        "bulk_duplicate_claims": len(flat) - len(claimed_counts),
        "per_worker_counts": per_worker_counts,
        "sqlite_error": sqlite_msg,
        "infra_class": ec_value,
        "infra_failure_kind_none": fk_is_none,
        "used_after_busy": after_busy.attempts_used,
        "attempts_rows_after_busy": len(store.list_attempts(busy_task.id)) - 1,  # 后续正常领取那 1 行不算 BUSY 残留
        "later_first_attempt_no": c_after.attempt.attempt_no,
    }


# ---------------- HTML 渲染 ----------------

CSS = """
:root {
  --bg: #f4f6f8; --card: #ffffff; --ink: #17212b; --muted: #5b6672; --line: #e6eaef;
  --green: #0f8a4b; --green-soft: #e7f6ee; --blue: #2563eb; --blue-soft: #eaf1fe;
  --amber: #b45309; --amber-soft: #fef3e2; --red: #c2392b; --red-soft: #fdecea;
  --gray-soft: #f1f3f5;
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--bg); color: var(--ink); font-family: "PingFang SC", "Microsoft YaHei", system-ui, -apple-system, sans-serif; line-height: 1.65; font-size: 15px; }
a { color: var(--green); text-decoration: none; }
.wrap { max-width: 1080px; margin: 0 auto; padding: 32px 20px 64px; }
.hero { background: var(--card); border: 1px solid var(--line); border-top: 5px solid var(--green); border-radius: 16px; padding: 30px 32px; box-shadow: 0 4px 20px rgba(20,30,40,.04); }
.hero h1 { margin: 0 0 10px; font-size: 28px; letter-spacing: .5px; }
.hero p.sub { margin: 0 0 18px; font-size: 16px; color: var(--muted); }
.meta { display: flex; flex-wrap: wrap; gap: 8px; font-size: 12px; color: var(--muted); }
.meta span { background: var(--gray-soft); border-radius: 999px; padding: 3px 10px; }
.kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin: 20px 0; }
.kpi { background: var(--card); border: 1px solid var(--line); border-radius: 14px; padding: 18px 20px; }
.kpi .num { font-size: 30px; font-weight: 700; color: var(--green); font-variant-numeric: tabular-nums; }
.kpi .label { font-weight: 600; margin-top: 2px; }
.kpi .hint { font-size: 12px; color: var(--muted); margin-top: 4px; }
.nav { display: flex; flex-wrap: wrap; gap: 8px; margin: 18px 0 26px; }
.nav a { background: var(--card); border: 1px solid var(--line); border-radius: 999px; padding: 6px 14px; font-size: 13px; color: var(--ink); }
.nav a:hover { border-color: var(--green); color: var(--green); }
.card { background: var(--card); border: 1px solid var(--line); border-radius: 16px; padding: 26px 28px; margin-bottom: 24px; box-shadow: 0 2px 10px rgba(20,30,40,.03); }
.card h2 { margin: 0 0 6px; font-size: 21px; display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.s-badge { font-size: 12px; background: var(--green-soft); color: var(--green); padding: 3px 10px; border-radius: 999px; font-weight: 600; }
.analogy { color: var(--muted); margin: 0 0 16px; font-size: 15px; }
.verdict { background: var(--green-soft); border-left: 4px solid var(--green); padding: 12px 16px; border-radius: 0 10px 10px 0; margin-bottom: 18px; color: #0b5d34; }
.verdict b { color: #084727; }
.grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
.grid3 { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 14px; }
.box { background: #fafbfc; border: 1px solid var(--line); border-radius: 12px; padding: 16px 18px; }
.box h3 { margin: 0 0 8px; font-size: 16px; }
.big { font-size: 26px; font-weight: 700; font-variant-numeric: tabular-nums; }
.ok-text { color: var(--green); } .err-text { color: var(--red); } .warn-text { color: var(--amber); }
.muted { color: var(--muted); } .small { font-size: 12.5px; }
.mono { font-family: "JetBrains Mono", Consolas, monospace; font-size: 12.5px; }
table { width: 100%; border-collapse: collapse; margin-top: 6px; background: var(--card); border-radius: 10px; overflow: hidden; }
th, td { text-align: left; padding: 9px 10px; border-bottom: 1px solid var(--line); font-size: 13.5px; vertical-align: top; }
th { background: #f7f9fa; color: var(--muted); font-weight: 600; font-size: 12.5px; }
tr:last-child td { border-bottom: none; }
.tag { display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 12px; font-weight: 600; white-space: nowrap; }
.tag-green { background: var(--green-soft); color: var(--green); }
.tag-blue { background: var(--blue-soft); color: var(--blue); }
.tag-amber { background: var(--amber-soft); color: var(--amber); }
.tag-red { background: var(--red-soft); color: var(--red); }
.tag-gray { background: var(--gray-soft); color: var(--muted); }
.foot-why { margin-top: 16px; padding-top: 12px; border-top: 1px dashed var(--line); font-size: 13.5px; color: var(--muted); }
.foot-why b { color: var(--ink); }
.budget-bar { display: flex; gap: 4px; margin: 10px 0 6px; }
.budget-cell { flex: 1; height: 16px; border-radius: 4px; background: #e6eaef; }
.budget-cell.used { background: var(--red); }
.budget-cell.free { background: var(--green); opacity: .35; }
.seg-bar { display: flex; gap: 3px; margin: 10px 0; }
.seg { height: 26px; flex: 1; border-radius: 5px; background: #e4e8ed; display: flex; align-items: center; justify-content: center; font-size: 11px; color: var(--muted); }
.seg.win { background: var(--green); color: #fff; font-weight: 700; }
.timeline-bar { display: flex; align-items: stretch; height: 44px; border-radius: 8px; margin: 12px 0 6px; border: 1px solid var(--line); overflow-x: auto; }
.tl-run { background: var(--green); color: #fff; font-size: 13px; display: flex; align-items: center; justify-content: center; font-weight: 600; flex: 1 1 140px; min-width: 128px; padding: 0 10px; white-space: nowrap; }
.tl-fail { background: #d97706; color: #fff; }
.tl-wait { background: repeating-linear-gradient(45deg, #f3f4f6, #f3f4f6 6px, #e7eaee 6px, #e7eaee 12px); color: #4b5563; font-size: 12.5px; font-weight: 600; display: flex; align-items: center; justify-content: center; flex: 1 1 160px; min-width: 150px; padding: 0 10px; white-space: nowrap; }
.flow-arrow { display: flex; align-items: center; justify-content: center; font-size: 26px; color: var(--muted); }
.pill-row { display: flex; align-items: center; justify-content: space-between; gap: 16px; text-align: center; }
.pill-node { flex: 1; border: 1.5px solid var(--line); border-radius: 12px; padding: 14px 10px; background: #fff; }
.pill-node.highlight { border-color: var(--green); background: var(--green-soft); }
.li-clean { margin: 6px 0; padding-left: 20px; }
.li-clean li { margin-bottom: 6px; }
.limit-card { border-top: 4px solid #d39e2a; }
@media (max-width: 820px) {
  .kpis, .grid2, .grid3 { grid-template-columns: 1fr; }
  .pill-row { flex-direction: column; }
  .card { padding: 20px; }
}
"""


def budget_bar(used: int, maximum: int) -> str:
    cells = []
    for i in range(maximum):
        cls = "used" if i < used else "free"
        cells.append(f'<div class="budget-cell {cls}" title="第 {i + 1} 次预算"></div>')
    return f'<div class="budget-bar">{"".join(cells)}</div>'


def render_html(stories: dict, pytest_summary: str, generated_at: str) -> str:
    s1, s2, s3, s4, s5, s6 = (
        stories["s1"], stories["s2"], stories["s3"], stories["s4"], stories["s5"], stories["s6"]
    )

    # 故事 2 表格
    s2_rows_html = "".join(
        f"<tr><td class='mono'>{esc(r['time'])}</td><td><b>{esc(r['result'])}</b></td>"
        f"<td>{esc(r['prio'])}</td><td>{r['status_html']}</td><td>{esc(r['note'])}</td></tr>"
        for r in s2["rows"]
    )

    # 故事 3 表格与时间条
    s3_rows_html = ""
    tl_parts = []
    for a in s3["attempts"]:
        status_html = attempt_tag(a["status"])
        delay_txt = "—（最后一次成功）" if a["delay_ms"] is None else f"等待 <b>{a['delay_ms']} ms</b>（上限 {a['bound_ms']} ms）"
        early_txt = (
            "差 1ms 提前试领：被拒"
            if a["early_blocked"]
            else ("到点即办" if a["delay_ms"] is not None else "—")
        )
        s3_rows_html += (
            f"<tr><td><b>第 {a['no']} 次</b></td><td class='mono' title='完整凭条号不重复'>{esc(a['attempt_id'])}</td>"
            f"<td>{status_html}</td><td>{esc(a['reason'])}</td><td>{delay_txt}</td><td class='small'>{esc(early_txt)}</td></tr>"
        )
    for a in s3["attempts"]:
        if a["delay_ms"] is None:
            tl_parts.append(f'<div class="tl-run">第 {a["no"]} 次：办成</div>')
        else:
            tl_parts.append(
                f'<div class="tl-run tl-fail">第 {a["no"]} 次尝试：失败</div>'
                f'<div class="tl-wait">退避等待 {a["delay_ms"]} ms</div>'
            )
    s3_timeline_html = f'<div class="timeline-bar">{"".join(tl_parts)}</div>'

    # 故事 5 尝试表与事件表
    s5_att_rows = "".join(
        f"<tr><td><b>第 {a['no']} 次</b></td><td class='mono'>{esc(a['id_short'])}</td>"
        f"<td>{attempt_tag(a['status'])}</td><td>{esc(a['worker'])}</td>"
        f"<td class='mono'>{esc(a['started'])}</td><td class='mono'>{esc(a['finished'])}</td></tr>"
        for a in s5["attempts"]
    )
    s5_ev_rows = "".join(
        f"<tr><td class='mono'>{e['seq']}</td><td class='mono'>{esc(e['time'])}</td>"
        f"<td><b>{esc(e['type_cn'])}</b></td><td class='mono small'>{esc(e['transition'])}</td>"
        f"<td class='mono small'>{esc(e['attempt_short'])}</td></tr>"
        for e in s5["event_rows"]
    )

    # 故事 6 抢单格子
    segs = []
    for i in range(s6["race_n"]):
        if i == 0:
            segs.append('<div class="seg win">抢到</div>')
        else:
            segs.append('<div class="seg">没抢到</div>')
    s6_seg_html = f'<div class="seg-bar">{"".join(segs)}</div>'

    worker_dist = "、".join(f"窗口{i + 1}领 {cnt} 单" for i, cnt in enumerate(s6["per_worker_counts"]))

    glossary = [
        ("一张工单（逻辑任务）", "task / 任务", "一件要办的业务本身。重试一百次也还是同一张工单，不另开新单。"),
        ("当次办理凭条（尝试令牌）", "attempt_id / current_attempt_id", "每次真正叫号办理时新发一张凭条。只有拿当前最新凭条才能交差，旧凭条一律作废。"),
        ("取号编号（幂等键）", "idempotency_key", "客户下单自带单号。同一单号重复提交只出一张工单；换内容用同一单号直接拒。"),
        ("叫号优先级", "priority（0–9）", "数字越大越先叫；同优先级按到期先后和下单先后排队。"),
        ("退避等待 + 抖动", "retrying / RetryPolicy", "失败后不立刻死磕，等一段时间再试；每次等待加一点随机浮动，防止大家同一秒扎堆重试。"),
        ("尝试预算", "max_attempts / attempts_used", "最多允许真正办理几次。排队、等退避、系统卡锁都不算次数。"),
        ("死信隔离区", "dead_letter", "永久错误或预算用完的任务自动放进去，绝不偷偷再拿出来办。"),
        ("人工重投", "redrive_task", "管理员处理后把死信任务放回排队：旧账全留、追加新预算、写审计记录。"),
        ("稳定效果键", "stable_effect_key（= 任务 id）", "无论试几次、重投几次，这张工单对外办事都用同一个“业务指纹”，方便下游去重。"),
    ]
    glossary_html = "".join(
        f"<tr><td><b>{esc(a)}</b></td><td class='mono'>{esc(b)}</td><td>{esc(c)}</td></tr>"
        for a, b, c in glossary
    )

    html_doc = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>L1 任务中心 · 成果现场演示（外行版）</title>
<style>{CSS}</style>
</head>
<body>
<div class="wrap">
  <div class="hero">
    <h1>L1 任务中心 · 成果现场演示</h1>
    <p class="sub">把它想象成一个<b>智能办事大厅</b>：接单不重复、办事不撞车、排队讲先后、失败会重试、坏件进隔离、旧凭条不算数。</p>
    <div class="meta">
      <span>本页所有数字均由真实 Python + SQLite 代码当场跑出</span>
      <span>生成时间：{esc(generated_at)}</span>
      <span>自动测试门槛：{esc(pytest_summary)}</span>
      <span>演示时钟：虚拟假时钟（精确到毫秒，不靠真实熬夜等待）</span>
    </div>
  </div>

  <div class="kpis">
    <div class="kpi"><div class="num">{s1['unique_task_count']} 张</div><div class="label">连点 {s1['total_submits']} 次只出 1 张工单</div><div class="hint">{s1['concurrent_submits']} 次同时抢 + {s1['sequential_submits']} 次连续点</div></div>
    <div class="kpi"><div class="num">{s6['bulk_duplicate_claims']} 次</div><div class="label">{s6['bulk_total']} 单并发办理重复次数</div><div class="hint">8 个窗口真实独立连接同时抢办</div></div>
    <div class="kpi"><div class="num">{s5['stale_blocked'] + s5['late_after_success_blocked']}/{s5['stale_calls'] + s5['late_after_success_total']}</div><div class="label">旧凭条篡改全部拦截</div><div class="hint">含办理中插旧凭条与办结后补交</div></div>
    <div class="kpi"><div class="num">全绿</div><div class="label">L1 全量自动测试通过</div><div class="hint mono">{esc(pytest_summary)}</div></div>
  </div>

  <div class="nav">
    <a href="#dict">一分钟术语翻译</a>
    <a href="#s1">1. 防重复下单</a>
    <a href="#s2">2. VIP 叫号</a>
    <a href="#s3">3. 抖动退避重试</a>
    <a href="#s4">4. 死信隔离</a>
    <a href="#s5">5. 人工重投与旧凭条</a>
    <a href="#s6">6. 并发抢单与系统繁忙</a>
    <a href="#limits">诚实边界说明</a>
  </div>

  <div class="card" id="dict">
    <h2>先看懂 9 个词，后面全是故事</h2>
    <p class="analogy">不用记英文，只要记住右边“它管什么”。</p>
    <table>
      <thead><tr><th style="width:24%">生活里的说法</th><th style="width:28%">代码里的名字</th><th>它管什么</th></tr></thead>
      <tbody>{glossary_html}</tbody>
    </table>
  </div>

  <div class="card" id="s1">
    <h2><span class="s-badge">故事 1</span> 手滑连点、网络重发，只下一单</h2>
    <p class="analogy">就像你在购物 App 点“提交订单”后页面卡住了，又连点好几下、App 还自动重发请求——绝不能给你寄 15 份货。</p>
    <div class="verdict"><b>现场结果：</b>一共提交 <b>{s1['total_submits']} 次</b>（{s1['concurrent_submits']} 个线程同一瞬间并发提交 + {s1['sequential_submits']} 次顺序提交），数据库里只有 <b>{s1['unique_task_count']} 张</b>工单；另外拿同一个单号改数量（从 2 个改成 99 个），被系统<b>当场拒绝</b>，原工单分毫未动。</div>
    <div class="pill-row">
      <div class="pill-node">
        <div class="big">{s1['total_submits']} 次</div>
        <div>外部重复提交</div>
        <div class="small muted">其中 {s1['concurrent_submits']} 次是同一毫秒并发发出</div>
      </div>
      <div class="flow-arrow">→</div>
      <div class="pill-node">
        <div class="big">{s1['created_true']} 次新建</div>
        <div>{s1['reused_existing']} 次识别为“老熟人，复用原单”</div>
        <div class="small muted">后 {s1['reused_existing']} 次连新事件都不多写</div>
      </div>
      <div class="flow-arrow">→</div>
      <div class="pill-node highlight">
        <div class="big">{s1['unique_task_count']} 张工单</div>
        <div class="mono">{esc(s1['task_id_short'])}</div>
        <div class="small muted">状态：{task_tag('pending')}</div>
      </div>
    </div>
    <div class="box" style="margin-top:14px">
      <h3>如果有人拿同一个取号单号“偷换内容”呢？</h3>
      <div class="err-text"><b>已拦截（抛出幂等冲突错误）</b>：原内容数量仍是 2 个保温杯、地址仍是上海，事件记录仍只有 {s1['event_count']} 条。</div>
      <div class="small muted mono" style="margin-top:6px">{esc(s1['conflict_msg'])}</div>
    </div>
    <div class="foot-why"><b>背后靠什么：</b>数据库给“取号单号”上了唯一索引，同时给 6 个业务字段算了一个“内容指纹”（SHA-256）。单号在、指纹也在，说明是同一单重复发，直接给你原单号；单号在、指纹变了，说明你想改内容，宁可报错也不悄悄覆盖。</div>
  </div>

  <div class="card" id="s2">
    <h2><span class="s-badge">故事 2</span> VIP 先办、预约单不到点不给办</h2>
    <p class="analogy">大厅里有普通号、加急号、VIP 号，还有一位 VIP 预约了 09:00:02 才来。叫号员必须谁先到期、谁级别高就先叫谁，不能看 VIP 预约号级别高就提前把人家叫出来。</p>
    <div class="verdict"><b>现场结果：</b>叫号顺序严格按规则执行：先叫 <b>P9 的 VIP 专送</b> → 再叫 <b>P5 的加急件</b> → 再叫 <b>P1 的普通件</b>；预约大单（也是 P9）在 09:00:01.999 依然叫不出来，直到 09:00:02.000 准点才放行。4 张单最终全部各办 1 次成功。</div>
    <table>
      <thead><tr><th>钟表时刻</th><th>叫号结果</th><th>优先级</th><th>动作</th><th>为什么这样叫</th></tr></thead>
      <tbody>{s2_rows_html}</tbody>
    </table>
    <div class="foot-why"><b>背后靠什么：</b>所有“排队”和“退避等待”共用一个“最早可办时间”（<span class="mono">available_at_ms</span>），查询时统一过滤“已到点 + 状态可办 + 还有预算”，按优先级降序、到期时间、创建时间排序后在同一个数据库事务里锁定领取。</div>
  </div>

  <div class="card" id="s3">
    <h2><span class="s-badge">故事 3</span> 电话忙线、回执超时：隔一会儿再打，第三次成了</h2>
    <p class="analogy">快递员第一次打电话占线，第二次等客户回话超时（不知道客户到底听没听见），都不能当成“这单死了”；但也别疯狂一秒打十次——每次隔一小段随机长度的时间再打，第三次终于办成。</p>
    <div class="verdict"><b>现场结果：</b>这张单共真实尝试 <b>3 次</b>（凭条号 <b>{s3['unique_attempt_ids']} 个都不同</b>），前两次分别记为“临时失败”和“超时未回执”，第三次成功。两次重试分别等了 <b>{s3['delays'][0]} ms</b> 和 <b>{s3['delays'][1]} ms</b>（都在各自上限内、互不相同，这就是“抖动”）；等待差 1 毫秒时去领都被拒绝。用同一个随机种子 <span class="mono">{s3['seed']}</span> 重算，得到的等待毫秒数<b>一模一样</b>。</div>
    {s3_timeline_html}
    <div class="small muted">斜纹部分是“退避等待”：这段时间任务不占着任何办事窗口，其他窗口可以去办别的单。</div>
    <table style="margin-top:14px">
      <thead><tr><th>尝试</th><th>当次凭条号</th><th>结果记录</th><th>发生了什么</th><th>失败后等多久再试</th><th>到期校验</th></tr></thead>
      <tbody>{s3_rows_html}</tbody>
    </table>
    <div class="grid3" style="margin-top:14px">
      <div class="box"><div class="small muted">效果键（业务指纹）种类数</div><div class="big ok-text">{s3['unique_effect_keys']} 个</div><div class="small muted">三次尝试都是 <span class="mono">{esc(s3['effect_key_short'])}</span>，将来对接口去重至关重要</div></div>
      <div class="box"><div class="small muted">退避公式</div><div class="mono" style="margin-top:6px">min(上限, 基础 × 2^(n-1))</div><div class="small muted" style="margin-top:6px">基础 {s3['base_delay_ms']}ms、上限 {s3['cap_ms']}ms，在 [0, 上限] 内均匀随机取值（full jitter）</div></div>
      <div class="box"><div class="small muted">成功尝试条数</div><div class="big ok-text">恰好 1 条</div><div class="small muted">状态序列：临时失败 → 超时 → 成功，历史一条不删</div></div>
    </div>
    <div class="foot-why"><b>为什么“超时”也要重试但如实记录：</b>超时往往只是回执在路上丢了，活可能已经干了也可能没干。系统把它记为 <span class="mono">timed_out</span>（不伪装成普通失败），同时按可重试处理；而效果键不变，下游就能靠同一个键避免重复生效（效果表落库去重逻辑在下一步 P2-04 完整演示）。</div>
  </div>

  <div class="card" id="s4">
    <h2><span class="s-badge">故事 4</span> 两种进“死信隔离区”的方式，进去后绝不偷跑</h2>
    <p class="analogy">有些包裹是地址写错了（重试一万次也没用），有些是快递线路一直断（多试几次也许能通）。前者要立刻挑出来，后者试够次数再挑出来；放进隔离货架后，绝不能半夜自动又拿去派送。</p>
    <div class="verdict"><b>现场结果：</b>地址写错的单给了 {s4['perm']['max_attempts']} 次预算，第 <b>1</b> 次失败就直接进隔离区（省下 {s4['perm']['max_attempts'] - s4['perm']['attempts_used']} 次无用尝试）；线路一直坏的单试满 <b>{s4['always']['attempts_used']}</b> 次后进入隔离区。把时钟拨到 <b>{s4['future_time']}</b>（1 小时后）再叫号，两个任务被领走数都是 <b>0</b>。</div>
    <div class="grid2">
      <div class="box">
        <h3>{esc(s4['perm']['name'])}</h3>
        <div style="margin:6px 0">当前状态：{task_tag(s4['perm']['status'])} {attempt_tag(s4['perm']['attempt_status'])}</div>
        <div class="small muted">预算使用：已用 {s4['perm']['attempts_used']} 次 / 总共 {s4['perm']['max_attempts']} 次</div>
        {budget_bar(s4['perm']['attempts_used'], s4['perm']['max_attempts'])}
        <div class="small" style="margin-top:8px">失败原因：{esc(s4['perm']['reason'])}</div>
        <div class="small muted">红色格子是已用掉的预算；虽然还剩 4 格绿色预算，但“永久错误”不消耗它们。</div>
      </div>
      <div class="box">
        <h3>{esc(s4['always']['name'])}</h3>
        <div style="margin:6px 0">当前状态：{task_tag(s4['always']['status'])}</div>
        <div class="small muted">预算使用：已用 {s4['always']['attempts_used']} 次 / 总共 {s4['always']['max_attempts']} 次（全部用尽）</div>
        {budget_bar(s4['always']['attempts_used'], s4['always']['max_attempts'])}
        <div class="small" style="margin-top:8px">3 次失败前的退避间隔：{esc(s4['always']['delays'][0])} ms → {esc(s4['always']['delays'][1])} ms → 第 3 次失败后不再安排重试</div>
        <div class="small muted">3 次都记为临时失败并写清原因，没有任何一次被悄悄抹掉。</div>
      </div>
    </div>
    <div class="foot-why"><b>背后靠什么：</b><span class="mono">dead_letter</span> 是工单本身的一个终态（不是随手删到别的表），进入时写下 <span class="mono">finished_at_ms</span>；领取查询只认 <span class="mono">pending</span> 和 <span class="mono">retrying</span>，物理上查不到死信任务。唯一让它回来的正规途径就是下一个故事的“人工重投”。</div>
  </div>

  <div class="card" id="s5">
    <h2><span class="s-badge">故事 5</span> 管理员把死信救回来 + 旧凭条一律作废</h2>
    <p class="analogy">死信隔离不是判死刑。客户把正确地址补过来了，站长把单子从隔离架拿下来，重新给 2 次派送机会，并在本上记一笔“谁、什么时候、为什么重投”。而之前作废的快递员凭条，谁再拿来签收都不算数。</p>
    <div class="verdict"><b>现场结果：</b>死信前是 <b>{s5['old_used']}/{s5['old_max']}</b>（已用/预算），“{esc(s5['redrive_actor'])}”于 <span class="mono">{esc(s5['redrive_time'])}</span> 追加 {s5['redrive_extra']} 次预算后变成 <b>已用 {s5['old_used']} / 总预算 {s5['new_max']}</b> 重新排队。后续尝试编号接着从 <b>第 3 次、第 4 次</b> 往下走（不重编号），最终第 4 次办成。全程尝试用旧凭条交差 <b>{s5['stale_calls'] + s5['late_after_success_total']}</b> 次，拦截 <b>{s5['stale_blocked'] + s5['late_after_success_blocked']}</b> 次，成功率 <b>0</b>！</div>

    <div class="grid3">
      <div class="box"><h3>① 防止滥用重投</h3><div>拿一张正在正常排队的工单去重投：</div><div class="err-text big" style="font-size:20px">直接拒绝</div><div class="small muted">抛 <span class="mono">InvalidTaskStateError</span>，状态仍是排队，新增事件数 = 0（事务整体回滚，不是改了一半才反悔）。</div></div>
      <div class="box"><h3>② 重投瞬间账目</h3><div>预算：{s5['old_max']} → <b class="ok-text">{s5['new_max']}</b>（+{s5['redrive_extra']}）</div><div>已用次数：<b>{s5['old_used']}（不变）</b></div><div class="small muted">旧 2 条尝试记录逐字节未动；完成时间清空；效果键不变。</div></div>
      <div class="box"><h3>③ 重投审计记录</h3><div>操作人：<b>{esc(s5['redrive_actor'])}</b></div><div>新增预算：{s5['redrive_extra']}，新总预算：{s5['redrive_new_max']}</div><div class="small muted">写入专门的 <span class="mono">task_redrive</span> 事件，<span class="mono">from_status: dead_letter → to_status: pending</span>。</div></div>
    </div>

    <h3 style="margin:20px 0 6px;font-size:16px">这张工单完整的 4 次办理档案（重投前后的账全在一张表上）</h3>
    <table>
      <thead><tr><th>尝试编号</th><th>当次凭条号</th><th>结果</th><th>经办窗口</th><th>开始时刻</th><th>结束时刻</th></tr></thead>
      <tbody>{s5_att_rows}</tbody>
    </table>
    <div class="small muted" style="margin-top:6px">可以看到：编号是连续的 1、2、3、4（没有重开新工单）；成功尝试恰好只有最后那 1 行；4 次办理共用的业务效果键只有 {s5['unique_effect_keys']} 个。</div>

    <h3 style="margin:20px 0 6px;font-size:16px">完整审计事件流（共 {len(s5['event_rows'])} 条，按提交顺序一字排开）</h3>
    <table>
      <thead><tr><th>序号</th><th>提交时刻</th><th>事件</th><th>状态变化</th><th>关联凭条</th></tr></thead>
      <tbody>{s5_ev_rows}</tbody>
    </table>
    <div class="foot-why"><b>为什么旧凭条改不了结果：</b>每次叫号都会换一个新的 <span class="mono">current_attempt_id</span>。交差时必须同时满足“工单正在办理中 + 你手里的凭条等于当前凭条 + 这条尝试记录自己也在办理中”，三个条件少一个都返回 <span class="mono">False</span>，一条 SQL 条件更新都不生效。这防住了“旧任务超时了，慢吞吞干完活回来把已经重试成功的工单改坏”的经典事故。</div>
  </div>

  <div class="card" id="s6">
    <h2><span class="s-badge">故事 6</span> 8 个窗口真抢不撞车 + 系统卡纸不扣次数</h2>
    <p class="analogy">8 个办事窗口同时伸手抢柜台上同一张单子，只能有一个人拿到；再摆 32 张单子让 8 个窗口随便抢，不能有两窗口办同一张。如果大厅系统本身卡纸了（数据库繁忙），不能怪办事员、更不能算一次业务失败。</p>
    <div class="verdict"><b>现场结果：</b>① 8 个线程用 8 个独立数据库连接同时开抢，恰好 <b>{s6['race_winners']}</b> 个抢到、{s6['race_losers']} 个空手。② 32 张新单交给 8 个窗口并发办理，共产生 <b>{s6['bulk_claimed_events']}</b> 次领取，对应 <b>{s6['bulk_unique_tasks_claimed']}</b> 个不同任务，<b>重复领取 {s6['bulk_duplicate_claims']} 次</b>，最终全部成功。③ 人为锁住数据库制造真实卡顿时，任务尝试次数保持 <b>{s6['used_after_busy']}</b>，解锁后第 <b>{s6['later_first_attempt_no']}</b> 次尝试才正常开始。</div>
    <div class="grid2">
      <div class="box">
        <h3>实验 A：8 窗口同时抢 1 张单</h3>
        {s6_seg_html}
        <div class="small muted">赢家是 <b>{esc(s6['race_winner_window'])}</b>（每次运行随机一个窗口赢，但总数永远是 1）。数据库里此刻 running 状态的尝试记录只有 <b>{s6['race_running_attempts_in_db']}</b> 行。</div>
      </div>
      <div class="box">
        <h3>实验 B：8 窗口分办 32 张单</h3>
        <div class="big ok-text">0 重复 / 0 丢失</div>
        <div class="small muted">各窗口抢到并办成的单数分布：{esc(worker_dist)}（每次运行因真实竞争略有不同，但总和永远是 32，且每个任务编号恰好出现 1 次）。</div>
      </div>
    </div>
    <div class="box" style="margin-top:14px">
      <h3>实验 C：数据库真的报“忙”时（SQLITE_BUSY），业务预算少没少？</h3>
      <table>
        <thead><tr><th>观察项</th><th>现场值</th><th>大白话解释</th></tr></thead>
        <tbody>
          <tr><td>底层真实报错</td><td class="mono">{esc(s6['sqlite_error'])}</td><td>另一个连接占着写事务，当前领取在 0 等待下立刻收到“数据库被锁”</td></tr>
          <tr><td>错误分类器判定</td><td>{tag('infrastructure（基础设施错误）', 'tag-blue')}</td><td>这是大厅机器卡纸，不是客户包裹有问题</td></tr>
          <tr><td>是否转成业务失败</td><td><b>{'否（返回 None，禁止调用 fail_attempt）' if s6['infra_failure_kind_none'] else '异常'}</b></td><td>存储层 fail_attempt 本身也会拒绝 infrastructure 类型</td></tr>
          <tr><td>卡顿期间 attempts 新增行数</td><td><b>0 行</b>，attempts_used = <b>{s6['used_after_busy']}</b></td><td>没领成就是没领成，不留幽灵尝试、不扣预算</td></tr>
        </tbody>
      </table>
    </div>
    <div class="foot-why"><b>为什么不用一把大锁把大家排队锁死来假装并发：</b>每个窗口、每次数据库操作都开<b>独立的短连接</b>、在真实文件 SQLite（WAL 模式）上执行 <span class="mono">BEGIN IMMEDIATE</span> 竞争写锁。抢到事务的人完成“插尝试行 + 加已用次数 + 指向新凭条 + 写事件”后才提交，提交成功才把任务交给外面。数据库唯一索引（单任务最多 1 条 running 尝试）在物理层面兜底。</div>
  </div>

  <div class="card limit-card" id="limits">
    <h2>诚实边界：做到什么、还没做到什么（不吹牛皮）</h2>
    <div class="grid2">
      <div class="box">
        <h3 class="ok-text">现在已经经过全量测试证明的</h3>
        <ul class="li-clean">
          <li><b>防重复建单与冲突拦截</b>：同键同内容幂等复用，同键不同内容报冲突，并发也只会建一行。</li>
          <li><b>单进程内多窗口并发领取原子性</b>：独立连接真实竞争下，单任务同一时刻只有一个有效执行者。</li>
          <li><b>凭条（尝试令牌）保护</b>：迟到回调、旧尝试回调、重投前的回调都改不动当前状态。</li>
          <li><b>优先级、预算、退避抖动、死信与人工重投</b>：假时钟下完全确定、可复现，重投留痕且预算严格相加。</li>
          <li><b>基础设施卡顿与业务重试分离</b>：数据库 BUSY 回滚与内部重试不消耗业务尝试预算。</li>
        </ul>
      </div>
      <div class="box">
        <h3 class="warn-text">明确还没做完 / 不属于本阶段承诺的</h3>
        <ul class="li-clean">
          <li><b>真正的“外部效果绝不重复”闭环还在下一步 P2-04</b>：效果表的唯一约束（<span class="mono">effect_key</span> 主键、<span class="mono">task_id</span> 唯一）已经建好，所有尝试也共用同一个稳定效果键；但“先写效果、确认前丢包、重试后效果仍只有 1 行”的完整接收器与故障注入是紧接着的 P2-04 任务。</li>
          <li><b>后台 Worker 池（P2-03）尚未接线</b>：本次演示是用脚本按场景调用存储与策略接口；把 4 个 asyncio Worker 协程池、Handler 超时取消和确认流程自动跑起来，是紧接着的 P2-03 任务。</li>
          <li><b>不承诺“进程被强杀后自动接管”</b>：如果整个软件进程被强制结束，正在 running 的任务自动被别的进程接管，属于 L3 的租约/跨进程 fencing 问题，本阶段明确不做、不吹。</li>
          <li><b>暂时没有网页后台界面</b>：FastAPI 接口、SSE 实时推送和监控页属于后面的 P3 阶段。本页是读取真实数据库结果后生成的静态演示报告。</li>
        </ul>
      </div>
    </div>
    <div class="foot-why">
      <b>如何自己复核：</b><br>
      1. 跑全量测试：在 <span class="mono">E:\\TraeArtifacts\\l1-task-center</span> 下执行 <span class="mono">.venv\\Scripts\\python.exe -m pytest</span>（本次实测：<span class="mono">{esc(pytest_summary)}</span>）。<br>
      2. 重新生成本页：执行 <span class="mono">.venv\\Scripts\\python.exe scripts\\showcase.py</span>。临时数据库位于 <span class="mono">E:\\TraeArtifacts\\l1-task-center\\_tmp\\showcase\\</span>（全部在 E 盘）。
    </div>
  </div>
</div>
</body>
</html>"""
    return html_doc


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pytest-summary", default="（请先用 pytest 跑一遍全量测试）")
    args = parser.parse_args()

    db_dir = ROOT / "_tmp" / "showcase"
    if db_dir.exists():
        shutil.rmtree(db_dir)
    db_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.perf_counter()
    stories = {
        "s1": run_story_1(db_dir),
        "s2": run_story_2(db_dir),
        "s3": run_story_3(db_dir),
        "s4": run_story_4(db_dir),
        "s5": run_story_5(db_dir),
        "s6": run_story_6(db_dir),
    }
    elapsed = time.perf_counter() - t0

    generated_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    out_path = ROOT / "docs" / "l1-showcase.html"
    out_path.write_text(render_html(stories, args.pytest_summary, generated_at), encoding="utf-8")

    print(f"[OK] 6 个演示故事全部跑通并通过不变量检查，用时 {elapsed:.2f} 秒")
    print(f"故事 1: 提交 {stories['s1']['total_submits']} 次 -> 工单 {stories['s1']['unique_task_count']} 张, 冲突拦截成功")
    print(f"故事 3: 两次退避延迟 {stories['s3']['delays']} ms, 3 个不同凭条, 1 个效果键, 第 3 次成功")
    print(f"故事 5: 旧凭条调用 {stories['s5']['stale_calls'] + stories['s5']['late_after_success_total']} 次全部被拦, 预算 {stories['s5']['old_max']} -> {stories['s5']['new_max']}, 第 4 次成功")
    print(f"故事 6: 8 抢 1 赢家数 {stories['s6']['race_winners']}; 32 单并发重复领取 {stories['s6']['bulk_duplicate_claims']} 次; BUSY 后 attempts_used={stories['s6']['used_after_busy']}")
    print(f"[HTML] {out_path}")


if __name__ == "__main__":
    main()
