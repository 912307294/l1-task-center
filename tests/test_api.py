"""P3-01 JSON API 测试：创建幂等、分页列表、详情、人工重投、统计、取消与真实 Worker 联动。

自测隔离运行时从同级 app/api.py 加载并注册到 sys.modules["app.api"]；正式拷入仓库后走正常 from app.api 导入。
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

try:
    from app.api import create_app
except ImportError:
    _api_path = Path(__file__).resolve().parents[1] / "app" / "api.py"
    _spec = importlib.util.spec_from_file_location("app.api", _api_path)
    assert _spec is not None and _spec.loader is not None
    _mod = importlib.util.module_from_spec(_spec)
    sys.modules["app.api"] = _mod
    _spec.loader.exec_module(_mod)
    create_app = _mod.create_app

from app.clock import FakeClock
from app.errors import TaskNotFoundError
from app.executor import WorkerPool
from app.handlers import HandlerRegistry, create_default_registry
from app.model import TaskStatus
from app.store import TaskStore

START_MS = 1_700_000_000_000

TASK_FIELDS = {
    "id",
    "name",
    "handler",
    "payload",
    "priority",
    "status",
    "max_attempts",
    "attempts_used",
    "idempotency_key",
    "request_hash",
    "available_at_ms",
    "current_attempt_id",
    "created_at_ms",
    "updated_at_ms",
    "finished_at_ms",
}


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(START_MS)


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> TaskStore:
    return TaskStore(tmp_path / "api.db", clock=clock)


@pytest.fixture
def registry() -> HandlerRegistry:
    return create_default_registry()


@pytest.fixture
def client(store: TaskStore, registry: HandlerRegistry) -> TestClient:
    return TestClient(create_app(store, registry))


def _create_body(**overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": "demo-task",
        "handler": "builtin_ok",
        "payload": {"x": 1},
        "priority": 2,
        "max_attempts": 3,
        "delay_ms": 0,
    }
    body.update(overrides)
    return body


def _post_create(client: TestClient, *, key: str | None = "key-default", **overrides: Any):
    headers = {} if key is None else {"Idempotency-Key": key}
    return client.post("/api/v1/tasks", json=_create_body(**overrides), headers=headers)


def _assert_error_envelope(resp, status_code: int, code: str | None = None) -> dict[str, Any]:
    assert resp.status_code == status_code, resp.text
    body = resp.json()
    assert "error" in body and isinstance(body["error"], dict), body
    assert isinstance(body["error"]["code"], str) and body["error"]["code"], body
    assert isinstance(body["error"]["message"], str) and body["error"]["message"], body
    if code is not None:
        assert body["error"]["code"] == code, body
    return body


def _drive_to_dead_letter(store: TaskStore, clock: FakeClock, task_id: str) -> None:
    """通过公开存储接口把指定任务推进到 dead_letter（不写 SQL）。

    若库中有同优先级任务在 claim_task 排序中偶然先被领到，用公开 fail_attempt 给误领任务设置极长退避
    使其不再参与后续领取竞争，直到领到目标任务本身，避免依赖随机 UUID 决胜顺序。
    """
    for _ in range(500):
        task = store.get_task(task_id)
        assert task is not None
        if task.status == TaskStatus.DEAD_LETTER:
            return
        claim = store.claim_task("seeder-worker")
        assert claim is not None
        clock.advance_ms(5)
        if claim.task_id != task_id:
            store.fail_attempt(
                claim.task_id,
                claim.attempt_id,
                error_kind="retryable",
                error_message="seeder defer non-target task",
                retry_delay_ms=10**12,
            )
            continue
        ok = store.fail_attempt(
            task_id,
            claim.attempt_id,
            error_kind="retryable",
            error_message=f"第 {claim.attempt.attempt_no} 次尝试失败",
            retry_delay_ms=10,
        )
        assert ok
        clock.advance_ms(10)


def test_create_task_errors(client: TestClient, store: TaskStore):
    # 缺 Idempotency-Key / 空白 -> 400 missing_idempotency_key
    _assert_error_envelope(_post_create(client, key=None), 400, "missing_idempotency_key")
    _assert_error_envelope(_post_create(client, key="   "), 400, "missing_idempotency_key")

    # 未知 handler -> 400 unknown_handler，message 含 handler 名
    body = _assert_error_envelope(_post_create(client, key="k-unknown", handler="ghost_handler"), 400, "unknown_handler")
    assert "ghost_handler" in body["error"]["message"]

    # 参数越界或空白 -> 统一 400
    invalid_bodies = [
        {"priority": 99},
        {"priority": -1},
        {"max_attempts": 0},
        {"max_attempts": 11},
        {"delay_ms": -5},
        {"name": ""},
        {"name": "   "},
        {"name": "a" * 101},
        {"priority": True},
        {"priority": "high"},
        {"handler": ""},
    ]
    for overrides in invalid_bodies:
        _assert_error_envelope(_post_create(client, key="k-bad", **overrides), 400)

    # Pydantic 请求结构失败（缺必填字段、非对象 JSON、坏 JSON）也统一 400
    _assert_error_envelope(client.post("/api/v1/tasks", json={"handler": "builtin_ok"}, headers={"Idempotency-Key": "k1"}), 400)
    _assert_error_envelope(client.post("/api/v1/tasks", json=[1, 2], headers={"Idempotency-Key": "k2"}), 400)
    _assert_error_envelope(
        client.post(
            "/api/v1/tasks",
            content=b"{not-valid-json",
            headers={"Idempotency-Key": "k3", "Content-Type": "application/json"},
        ),
        400,
    )
    # 全部失败请求均不产生任何任务
    assert store.list_tasks() == []


def test_create_task_idempotency_replay_and_conflict(client: TestClient, store: TaskStore):
    r1 = _post_create(client, key="idem-1")
    assert r1.status_code == 201, r1.text
    b1 = r1.json()
    assert TASK_FIELDS.issubset(b1.keys())
    assert b1["created"] is True
    assert b1["status"] == "pending"
    assert b1["payload"] == {"x": 1} and b1["priority"] == 2 and b1["max_attempts"] == 3
    assert b1["idempotency_key"] == "idem-1"

    # 默认参数省略时走默认值
    r_default = client.post(
        "/api/v1/tasks",
        json={"name": "minimal", "handler": "builtin_ok"},
        headers={"Idempotency-Key": "idem-min"},
    )
    assert r_default.status_code == 201
    bd = r_default.json()
    assert bd["priority"] == 0 and bd["max_attempts"] == 3 and bd["payload"] is None

    events_before = len(store.list_events(limit=10_000))

    # 同键同指纹重放 -> 200 同一 id，created=False，不产生新事件
    r2 = _post_create(client, key="idem-1")
    assert r2.status_code == 200, r2.text
    b2 = r2.json()
    assert b2["id"] == b1["id"] and b2["created"] is False
    assert len(store.list_events(limit=10_000)) == events_before

    # 同键改 payload -> 409，含 existing_task_id
    r3 = _post_create(client, key="idem-1", payload={"x": 999})
    body3 = _assert_error_envelope(r3, 409, "idempotency_conflict")
    assert body3["existing_task_id"] == b1["id"]
    assert body3["error"]["existing_task_id"] == b1["id"]

    # 同键改 priority -> 409
    r4 = _post_create(client, key="idem-1", priority=7)
    _assert_error_envelope(r4, 409, "idempotency_conflict")

    # 原任务完全未变、事件未增、列表仍只有 2 条（idem-1 与 idem-min）
    original = store.get_task(b1["id"])
    assert original is not None
    assert original.payload == {"x": 1} and original.priority == 2
    assert original.updated_at_ms == b1["updated_at_ms"]
    assert len(store.list_events(limit=10_000)) == events_before
    lst = client.get("/api/v1/tasks")
    assert lst.status_code == 200 and lst.json()["count"] == 2


def test_list_tasks_pagination_status_filter_and_invalid_params(
    client: TestClient, store: TaskStore, clock: FakeClock
):
    created_ids: list[str] = []
    for i in range(15):
        r = _post_create(client, key=f"page-key-{i}", name=f"job-{i:02d}", priority=i % 3)
        assert r.status_code == 201
        created_ids.append(r.json()["id"])
        # 部分任务同一时间戳，验证 (created_at_ms, id) 稳定排序不丢不重
        if i % 3 != 0:
            clock.advance_ms(10)

    expected_order = [t.id for t in store.list_tasks(limit=50)]
    assert len(expected_order) == 15

    # limit=5 游标拉完：3 个非空页拉满 15 条，第 4 页为空且 next_cursor=None
    collected: list[str] = []
    cursor = None
    non_empty_pages = 0
    while True:
        params: dict[str, Any] = {"limit": 5}
        if cursor is not None:
            params["cursor"] = cursor
        resp = client.get("/api/v1/tasks", params=params)
        assert resp.status_code == 200, resp.text
        page = resp.json()
        assert page["count"] == len(page["items"])
        if page["items"]:
            non_empty_pages += 1
            assert page["count"] == 5
            assert page["next_cursor"] == f"{page['items'][-1]['created_at_ms']}:{page['items'][-1]['id']}"
        else:
            assert page["next_cursor"] is None
        collected.extend(item["id"] for item in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert non_empty_pages == 3
    assert collected == expected_order
    assert len(set(collected)) == 15 and set(collected) == set(created_ids)

    # 非整除 limit=6：页大小 6、6、3，最后一页 next_cursor 为 None
    resp_p1 = client.get("/api/v1/tasks", params={"limit": 6}).json()
    resp_p2 = client.get("/api/v1/tasks", params={"limit": 6, "cursor": resp_p1["next_cursor"]}).json()
    resp_p3 = client.get("/api/v1/tasks", params={"limit": 6, "cursor": resp_p2["next_cursor"]}).json()
    assert [resp_p1["count"], resp_p2["count"], resp_p3["count"]] == [6, 6, 3]
    assert resp_p3["next_cursor"] is None
    assert [t["id"] for t in resp_p1["items"] + resp_p2["items"] + resp_p3["items"]] == expected_order

    # status 过滤
    store.cancel_task(created_ids[0], actor="tester")
    claim = store.claim_task("w1")
    assert claim is not None
    store.complete_attempt(claim.task_id, claim.attempt_id)

    pending_resp = client.get("/api/v1/tasks", params={"status": "pending", "limit": 100})
    assert pending_resp.status_code == 200
    pbody = pending_resp.json()
    assert pbody["count"] == 13
    assert all(item["status"] == "pending" for item in pbody["items"])

    succ_resp = client.get("/api/v1/tasks", params={"status": "succeeded"})
    assert succ_resp.status_code == 200
    assert [item["id"] for item in succ_resp.json()["items"]] == [claim.task_id]

    cancel_resp = client.get("/api/v1/tasks", params={"status": "cancelled"})
    assert cancel_resp.status_code == 200 and cancel_resp.json()["count"] == 1

    # 非法 status / limit / cursor -> 全部 400
    for params in [
        {"status": "not_a_status"},
        {"limit": 0},
        {"limit": 201},
        {"limit": -1},
        {"limit": "abc"},
        {"cursor": "nocolon"},
        {"cursor": "abc:id"},
        {"cursor": "123:"},
    ]:
        resp = client.get("/api/v1/tasks", params=params)
        _assert_error_envelope(resp, 400)


def test_get_task_detail_attempts_last_error_and_404(client: TestClient, store: TaskStore, clock: FakeClock):
    # 不存在 -> 404 task_not_found，严格 {"error": {...}} 结构
    r404 = client.get("/api/v1/tasks/does-not-exist")
    body404 = _assert_error_envelope(r404, 404, "task_not_found")
    assert set(body404.keys()) == {"error"}

    # 新建无尝试：attempts=[] 且 last_error=None
    r = _post_create(client, key="detail-1", max_attempts=3)
    tid = r.json()["id"]
    detail0 = client.get(f"/api/v1/tasks/{tid}")
    assert detail0.status_code == 200
    d0 = detail0.json()
    assert TASK_FIELDS.issubset(d0.keys())
    assert d0["attempts"] == [] and d0["last_error"] is None

    # 第 1 次尝试失败（可重试）-> last_error 非空且字段正确
    claim1 = store.claim_task("worker-a")
    assert claim1 is not None and claim1.task_id == tid
    clock.advance_ms(25)
    assert store.fail_attempt(
        tid,
        claim1.attempt_id,
        error_kind="retryable",
        error_message="第一次业务失败详情",
        retry_delay_ms=50,
    )
    d1 = client.get(f"/api/v1/tasks/{tid}").json()
    assert d1["status"] == "retrying"
    assert len(d1["attempts"]) == 1
    a1 = d1["attempts"][0]
    for key in ("id", "task_id", "attempt_no", "worker_id", "status", "started_at_ms", "finished_at_ms", "error_kind", "error_message"):
        assert key in a1
    assert a1["attempt_no"] == 1 and a1["status"] == "failed_retryable"
    assert d1["last_error"] == {"error_kind": "retryable", "error_message": "第一次业务失败详情"}

    # 第 2 次尝试成功 -> attempts 按 attempt_no 排序为 2 条
    clock.advance_ms(50)
    claim2 = store.claim_task("worker-b")
    assert claim2 is not None and claim2.task_id == tid
    assert store.complete_attempt(tid, claim2.attempt_id)
    d2 = client.get(f"/api/v1/tasks/{tid}").json()
    assert d2["status"] == "succeeded" and d2["attempts_used"] == 2
    assert [a["attempt_no"] for a in d2["attempts"]] == [1, 2]
    assert d2["last_error"] == {"error_kind": "retryable", "error_message": "第一次业务失败详情"}


def test_redrive_dead_letter_default_and_custom(client: TestClient, store: TaskStore, clock: FakeClock):
    # 构造一个经历 2 次失败进入 dead_letter 的任务（初始 max_attempts=2）
    r = _post_create(client, key="dl-1", max_attempts=2)
    tid = r.json()["id"]
    _drive_to_dead_letter(store, clock, tid)
    before = store.get_task(tid)
    assert before is not None and before.status == TaskStatus.DEAD_LETTER
    assert before.attempts_used == 2 and before.max_attempts == 2
    old_attempts = store.list_attempts(tid)

    # 默认 body（不传 body）-> 200，extra_attempts 默认 1
    rr1 = client.post(f"/api/v1/tasks/{tid}/redrive")
    assert rr1.status_code == 200, rr1.text
    b1 = rr1.json()
    assert b1["id"] == tid and b1["status"] == "pending"
    assert b1["max_attempts"] == before.max_attempts + 1
    assert b1["finished_at_ms"] is None
    # 旧 attempts 保留
    assert len(store.list_attempts(tid)) == len(old_attempts) == 2

    # 指定 extra_attempts=2 与 actor -> 200
    _drive_to_dead_letter(store, clock, tid)
    before2 = store.get_task(tid)
    assert before2 is not None and before2.status == TaskStatus.DEAD_LETTER
    rr2 = client.post(f"/api/v1/tasks/{tid}/redrive", json={"extra_attempts": 2, "actor": "ops-bob"})
    assert rr2.status_code == 200
    assert rr2.json()["max_attempts"] == before2.max_attempts + 2
    assert rr2.json()["status"] == "pending"

    # 显式空对象 {} 也用默认值
    _drive_to_dead_letter(store, clock, tid)
    before3 = store.get_task(tid)
    rr3 = client.post(f"/api/v1/tasks/{tid}/redrive", json={})
    assert rr3.status_code == 200
    assert before3 is not None and rr3.json()["max_attempts"] == before3.max_attempts + 1


def test_redrive_state_conflict_not_found_and_bad_params(client: TestClient, store: TaskStore, clock: FakeClock):
    # pending 重投 -> 409 且状态/事件不变
    t_pending = store.create_task(idempotency_key="st-p", name="p", handler="builtin_ok", payload={}).task
    ev_before = len(store.list_events(limit=10_000))
    _assert_error_envelope(client.post(f"/api/v1/tasks/{t_pending.id}/redrive"), 409, "invalid_state")
    assert store.get_task(t_pending.id).status == TaskStatus.PENDING
    assert len(store.list_events(limit=10_000)) == ev_before

    # running 重投 -> 409
    t_running = store.create_task(idempotency_key="st-r", name="r", handler="builtin_ok", payload={}, priority=9).task
    claim = store.claim_task("w-running")
    assert claim is not None and claim.task_id == t_running.id
    ev_before = len(store.list_events(limit=10_000))
    _assert_error_envelope(client.post(f"/api/v1/tasks/{t_running.id}/redrive"), 409, "invalid_state")
    assert store.get_task(t_running.id).status == TaskStatus.RUNNING
    assert len(store.list_events(limit=10_000)) == ev_before

    # succeeded 重投 -> 409
    assert store.complete_attempt(t_running.id, claim.attempt_id)
    ev_before = len(store.list_events(limit=10_000))
    _assert_error_envelope(client.post(f"/api/v1/tasks/{t_running.id}/redrive"), 409, "invalid_state")
    assert store.get_task(t_running.id).status == TaskStatus.SUCCEEDED
    assert len(store.list_events(limit=10_000)) == ev_before

    # 不存在 -> 404
    body404 = _assert_error_envelope(client.post("/api/v1/tasks/missing-task/redrive"), 404, "task_not_found")
    assert set(body404.keys()) == {"error"}

    # extra_attempts 非正整数/类型错、actor 空白 -> 400
    t_dl = store.create_task(idempotency_key="st-dl", name="dl", handler="builtin_ok", payload={}, max_attempts=1).task
    _drive_to_dead_letter(store, clock, t_dl.id)
    ev_before = len(store.list_events(limit=10_000))
    for bad_body in [
        {"extra_attempts": 0},
        {"extra_attempts": -2},
        {"extra_attempts": True},
        {"extra_attempts": "2"},
        {"actor": "   "},
        {"actor": None},
    ]:
        _assert_error_envelope(client.post(f"/api/v1/tasks/{t_dl.id}/redrive", json=bad_body), 400)
    after = store.get_task(t_dl.id)
    assert after is not None and after.status == TaskStatus.DEAD_LETTER
    assert len(store.list_events(limit=10_000)) == ev_before


def test_stats_and_healthz(client: TestClient, store: TaskStore, clock: FakeClock):
    hz = client.get("/healthz")
    assert hz.status_code == 200 and hz.json() == {"status": "ok"}

    empty_stats = client.get("/api/v1/stats")
    assert empty_stats.status_code == 200
    s0 = empty_stats.json()
    assert s0 == store.get_stats()
    assert s0["tasks_total"] == 0 and s0["dead_letter_count"] == 0
    expected_status_keys = {"pending", "running", "retrying", "succeeded", "dead_letter", "cancelled"}
    assert set(s0["tasks_by_status"].keys()) == expected_status_keys

    # 构造 1 succeeded、1 dead_letter、1 cancelled、2 pending
    t_ok = store.create_task(idempotency_key="s-ok", name="ok", handler="builtin_ok", payload={}).task
    c_ok = store.claim_task("w")
    assert c_ok is not None and c_ok.task_id == t_ok.id
    store.complete_attempt(t_ok.id, c_ok.attempt_id)

    t_dl = store.create_task(idempotency_key="s-dl", name="dl", handler="always_fail", payload={}, max_attempts=1).task
    _drive_to_dead_letter(store, clock, t_dl.id)

    t_cx = store.create_task(idempotency_key="s-cx", name="cx", handler="builtin_ok", payload={}).task
    assert client.post(f"/api/v1/tasks/{t_cx.id}/cancel").status_code == 200

    for i in range(2):
        assert _post_create(client, key=f"s-p-{i}").status_code == 201

    resp = client.get("/api/v1/stats")
    assert resp.status_code == 200
    st = resp.json()
    assert st == store.get_stats()
    assert st["tasks_total"] == 5
    assert st["tasks_by_status"]["succeeded"] == 1
    assert st["tasks_by_status"]["dead_letter"] == 1
    assert st["tasks_by_status"]["cancelled"] == 1
    assert st["tasks_by_status"]["pending"] == 2
    assert st["dead_letter_count"] == 1
    assert st["attempts_total"] == 2
    assert st["attempts_succeeded"] == 1
    assert st["attempts_failed"] == 1


def test_cancel_task_endpoint(client: TestClient, store: TaskStore):
    tid = _post_create(client, key="cancel-1").json()["id"]
    # 默认 body 取消排队任务 -> 200 cancelled
    r1 = client.post(f"/api/v1/tasks/{tid}/cancel")
    assert r1.status_code == 200
    assert r1.json()["status"] == "cancelled" and r1.json()["id"] == tid
    assert store.get_task(tid).status == TaskStatus.CANCELLED

    # 带 body 取消另一个排队任务
    tid2 = _post_create(client, key="cancel-2").json()["id"]
    r2 = client.post(f"/api/v1/tasks/{tid2}/cancel", json={"actor": "alice", "reason": "不需要执行了"})
    assert r2.status_code == 200 and r2.json()["status"] == "cancelled"

    # 重复取消 -> 409 invalid_state
    _assert_error_envelope(client.post(f"/api/v1/tasks/{tid}/cancel"), 409, "invalid_state")
    assert store.get_task(tid).status == TaskStatus.CANCELLED

    # 不存在 -> 404
    body404 = _assert_error_envelope(client.post("/api/v1/tasks/not-there/cancel"), 404, "task_not_found")
    assert set(body404.keys()) == {"error"}

    # actor 空白 -> 400
    tid3 = _post_create(client, key="cancel-3").json()["id"]
    _assert_error_envelope(client.post(f"/api/v1/tasks/{tid3}/cancel", json={"actor": "  "}), 400)
    assert store.get_task(tid3).status == TaskStatus.PENDING


def test_api_with_real_worker_pool(store: TaskStore, registry: HandlerRegistry):
    client = TestClient(create_app(store, registry))
    ids = []
    for i in range(2):
        r = _post_create(client, key=f"worker-key-{i}", name=f"wk-{i}", payload={"n": i})
        assert r.status_code == 201
        ids.append(r.json()["id"])

    pool = WorkerPool(store, registry, worker_count=2)
    stats = asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=10.0))
    assert stats.succeeded == 2

    for tid in ids:
        detail = client.get(f"/api/v1/tasks/{tid}")
        assert detail.status_code == 200
        body = detail.json()
        assert body["status"] == "succeeded"
        assert len(body["attempts"]) == 1
        assert body["attempts"][0]["status"] == "succeeded"


def test_registry_isolation_and_default_registry(store: TaskStore):
    # 自定义 registry 只注册 my_ok，未知 Handler 校验必须针对传入的 registry
    custom_reg = HandlerRegistry()

    async def my_ok(ctx):
        return {"ok": True}

    custom_reg.register("my_ok", my_ok)
    client_custom = TestClient(create_app(store, custom_reg))
    _assert_error_envelope(_post_create(client_custom, key="reg-1", handler="builtin_ok"), 400, "unknown_handler")
    assert _post_create(client_custom, key="reg-2", handler="my_ok").status_code == 201

    # registry 为 None 时使用默认注册表
    client_default = TestClient(create_app(store))
    assert _post_create(client_default, key="reg-3", handler="flaky", payload={"fail_times": 0}).status_code == 201


def test_http_exception_envelope_for_unknown_route(client: TestClient):
    resp = client.get("/api/v1/no-such-route")
    _assert_error_envelope(resp, 404)
