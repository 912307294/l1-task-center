"""TaskStore 分页列表、聚合统计与协作取消（P3-01/P3-04/P3-02 依赖的存储层公开方法）测试。"""

from __future__ import annotations

import pytest

from app.clock import FakeClock
from app.errors import InvalidTaskStateError, TaskNotFoundError
from app.model import TaskStatus
from app.store import TaskStore
from tests.conftest import START_MS, make_params
from tests.test_state_transitions import _assert_store_invariants


def test_list_tasks_pagination_and_status_filter(store: TaskStore, fake_clock: FakeClock):
    created = []
    for i in range(15):
        t = store.create_task(
            **make_params(idempotency_key=f"page-{i}", priority=i % 3, name=f"job-{i:02d}")
        ).task
        created.append(t)
        fake_clock.advance_ms(7)

    assert len(store.list_tasks()) == 15
    first_page = store.list_tasks(limit=6)
    assert len(first_page) == 6
    last = first_page[-1]
    cursor = f"{last.created_at_ms}:{last.id}"
    second_page = store.list_tasks(limit=6, cursor=cursor)
    third_page = store.list_tasks(limit=6, cursor=f"{second_page[-1].created_at_ms}:{second_page[-1].id}")

    all_ids = [t.id for t in first_page + second_page + third_page]
    assert len(all_ids) == 15 and len(set(all_ids)) == 15
    assert set(all_ids) == {t.id for t in created}
    assert third_page and all(t.created_at_ms >= third_page[0].created_at_ms for t in third_page)

    # 状态过滤
    store.claim_task("w")  # 领取一个变 running
    running_list = store.list_tasks(status=TaskStatus.RUNNING, limit=10)
    assert len(running_list) == 1 and running_list[0].status == TaskStatus.RUNNING
    assert len(store.list_tasks(status="pending", limit=100)) == 14
    assert store.list_tasks(status="dead_letter") == []

    for bad_status in ["bogus", 123]:
        with pytest.raises((ValueError, TypeError)):
            store.list_tasks(status=bad_status)  # type: ignore[arg-type]
    for bad_limit in [0, 201, True, 1.5]:
        with pytest.raises((ValueError, TypeError)):
            store.list_tasks(limit=bad_limit)  # type: ignore[arg-type]
    for bad_cursor in ["nocolon", "abc:id", "123:"]:
        with pytest.raises(ValueError):
            store.list_tasks(cursor=bad_cursor)


def test_get_stats_fields_and_success_rate_definition(store: TaskStore, fake_clock: FakeClock):
    # 1 个成功、1 个死信、1 个排队取消、1 个仍在排队
    t_ok = store.create_task(**make_params(idempotency_key="st-ok")).task
    c1 = store.claim_task("w")
    assert c1 is not None
    fake_clock.advance_ms(50)
    store.complete_attempt(t_ok.id, c1.attempt_id)

    t_dl = store.create_task(**make_params(idempotency_key="st-dl", max_attempts=1)).task
    c2 = store.claim_task("w")
    assert c2 is not None and c2.task_id == t_dl.id
    store.fail_attempt(t_dl.id, c2.attempt_id, error_kind="permanent", error_message="bad")

    t_cx = store.create_task(**make_params(idempotency_key="st-cx")).task
    store.cancel_task(t_cx.id)

    store.create_task(**make_params(idempotency_key="st-pending"))

    st = store.get_stats()
    assert st["tasks_total"] == 4
    assert st["tasks_by_status"]["succeeded"] == 1
    assert st["tasks_by_status"]["dead_letter"] == 1
    assert st["tasks_by_status"]["cancelled"] == 1
    assert st["tasks_by_status"]["pending"] == 1
    assert st["dead_letter_count"] == 1
    # 成功率口径：succeeded / (succeeded + dead_letter) = 1/2，cancelled 和 pending 不进分母
    assert st["settled_tasks_count"] == 2
    assert st["success_rate_settled"] == 0.5
    assert st["attempts_total"] == 2
    assert st["attempts_succeeded"] == 1
    assert st["attempts_failed"] == 1
    assert st["attempts_running"] == 0
    assert st["last_event_seq"] > 0 and st["events_total"] > 0
    assert st["task_duration_ms_summary"]["count"] == 1


def test_get_stats_empty_database_has_none_success_rate(store: TaskStore):
    st = store.get_stats()
    assert st["tasks_total"] == 0 and st["attempts_total"] == 0
    assert st["success_rate_settled"] is None and st["last_event_seq"] == 0
    assert all(v == 0 for v in st["tasks_by_status"].values())


def test_cancel_task_pending_running_and_terminal_guards(store: TaskStore, fake_clock: FakeClock):
    # 排队取消立即生效，不再被领取
    t_p = store.create_task(**make_params(idempotency_key="cx-p")).task
    cancelled = store.cancel_task(t_p.id, actor="alice", reason="不要了")
    assert cancelled.status == TaskStatus.CANCELLED
    assert cancelled.finished_at_ms == fake_clock.now_ms()
    assert store.claim_task("w") is None

    # 运行中取消：任务立即 cancelled，旧 running 尝试迟到确认被拒且不能改写 cancelled
    t_r = store.create_task(**make_params(idempotency_key="cx-r")).task
    claim = store.claim_task("w-r")
    assert claim is not None and claim.task_id == t_r.id
    fake_clock.advance_ms(10)
    cx_r = store.cancel_task(t_r.id, actor="bob", reason="用户取消")
    assert cx_r.status == TaskStatus.CANCELLED
    assert store.complete_attempt(t_r.id, claim.attempt_id) is False
    assert store.fail_attempt(t_r.id, claim.attempt_id, error_kind="permanent", error_message="late") is False
    assert store.get_task(t_r.id).status == TaskStatus.CANCELLED
    assert store.get_task(t_r.id).finished_at_ms == cx_r.finished_at_ms
    _assert_store_invariants(store)

    # 终态重复取消拒绝；不存在抛 TaskNotFoundError；参数非法抛错
    with pytest.raises(InvalidTaskStateError):
        store.cancel_task(t_r.id)
    with pytest.raises(TaskNotFoundError):
        store.cancel_task("no-such")
    with pytest.raises((TypeError, ValueError)):
        store.cancel_task(t_p.id, actor="  ")

    events = store.list_events(limit=100)
    cancel_evs = [e for e in events if e.event_type == "task_cancelled"]
    assert len(cancel_evs) == 2
    assert cancel_evs[0].payload["actor"] == "alice"
    assert cancel_evs[0].payload["reason"] == "不要了"
