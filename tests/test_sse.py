"""P3-02 持久化事件流、SSE 与断线补偿测试（G6 / 计划 7.6 / 计划 8）。

隔离自测：从同级 app/sse.py 与 app/api.py 加载并注册到 sys.modules["app.sse"] / sys.modules["app.api"]；
正式拷入仓库（app/sse.py、app/api.py、tests/test_sse.py）后，同一引导代码同样指向正式文件，可直接运行。
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import random
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import app as _app_pkg


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_HERE = Path(__file__).resolve()
_APP_DIR = _HERE.parents[1] / "app"
if (_APP_DIR / "sse.py").is_file() and (_APP_DIR / "api.py").is_file():
    _sse_module = _load_module("app.sse", _APP_DIR / "sse.py")
    setattr(_app_pkg, "sse", _sse_module)
    _api_module = _load_module("app.api", _APP_DIR / "api.py")
    setattr(_app_pkg, "api", _api_module)
else:  # pragma: no cover - fallback to normal package import
    from app import sse as _sse_module
    from app import api as _api_module

create_app = _api_module.create_app
parse_event_cursor = _sse_module.parse_event_cursor
format_sse_frame = _sse_module.format_sse_frame
event_to_dict = _sse_module.event_to_dict

from app.clock import FakeClock
from app.executor import WorkerPool
from app.handlers import HandlerContext, HandlerRegistry, create_default_registry
from app.model import Event, TaskStatus
from app.policy import PermanentHandlerError, RetryPolicy, RetryableHandlerError
from app.store import TaskStore

START_MS = 1_700_000_000_000
TERMINAL_STATUSES = {"succeeded", "dead_letter", "cancelled"}
EVENT_KEYS = {"seq", "task_id", "attempt_id", "event_type", "payload", "created_at_ms"}


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(START_MS)


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> TaskStore:
    return TaskStore(tmp_path / "sse.db", clock=clock)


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
        "priority": 0,
        "max_attempts": 3,
        "delay_ms": 0,
    }
    body.update(overrides)
    return body


def _post_create(client: TestClient, *, key: str, **overrides: Any):
    return client.post(
        "/api/v1/tasks",
        json=_create_body(**overrides),
        headers={"Idempotency-Key": key},
    )


def _assert_error_envelope(resp_or_body: Any, status_code: int | None = None, code: str | None = None) -> dict[str, Any]:
    if hasattr(resp_or_body, "status_code"):
        assert status_code is None or resp_or_body.status_code == status_code, getattr(resp_or_body, "text", "")
        body = resp_or_body.json()
    else:
        body = resp_or_body
    assert isinstance(body, dict) and "error" in body and isinstance(body["error"], dict), body
    assert isinstance(body["error"].get("code"), str) and body["error"]["code"], body
    assert isinstance(body["error"].get("message"), str) and body["error"]["message"], body
    if code is not None:
        assert body["error"]["code"] == code, body
    return body


def _parse_sse_lines(lines) -> list[dict[str, Any]]:
    """把 SSE 原始行解析成事件帧列表（自动忽略 `: keep-alive` 注释心跳行）。"""
    frames: list[dict[str, Any]] = []
    cur: dict[str, Any] = {"id": None, "event": None, "data_lines": []}
    has_field = False

    def flush() -> None:
        nonlocal cur, has_field
        if has_field:
            raw_data = "\n".join(cur["data_lines"])
            assert cur["id"] is not None, f"SSE frame missing id: {cur}"
            assert cur["event"] is not None, f"SSE frame missing event: {cur}"
            frames.append(
                {
                    "id": cur["id"],
                    "event": cur["event"],
                    "raw_data": raw_data,
                    "data": json.loads(raw_data) if raw_data else None,
                }
            )
        cur = {"id": None, "event": None, "data_lines": []}
        has_field = False

    for raw_line in lines:
        line = raw_line.rstrip("\r")
        if line == "":
            flush()
            continue
        if line.startswith(":"):
            continue
        if ":" not in line:
            continue
        field, value = line.split(":", 1)
        if value.startswith(" "):
            value = value[1:]
        has_field = True
        if field == "id":
            cur["id"] = value
        elif field == "event":
            cur["event"] = value
        elif field == "data":
            cur["data_lines"].append(value)
    flush()
    return frames


def _fetch_sse(
    client: TestClient,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[dict[str, str], list[dict[str, Any]]]:
    with client.stream("GET", "/api/v1/events/stream", params=params, headers=headers) as r:
        if r.status_code != 200:
            raise AssertionError(f"expected 200, got {r.status_code}: {r.read().decode('utf-8')}")
        headers_dict = {k.lower(): v for k, v in r.headers.items()}
        frames = _parse_sse_lines(r.iter_lines())
    return headers_dict, frames


def _apply_event_to_state(state: dict[str, dict[str, Any]], ev: dict[str, Any]) -> None:
    """客户端事件 reducer：用持久化事件的 to_status / attempt_no 增量更新本地投影。"""
    tid = ev["task_id"]
    payload = ev["payload"]
    entry = state.setdefault(tid, {"status": payload.get("from_status"), "attempts_used": 0})
    if payload.get("to_status") is not None:
        entry["status"] = payload["to_status"]
    if isinstance(payload.get("attempt_no"), int):
        entry["attempts_used"] = payload["attempt_no"]


def _bounded_sse_params(store: TaskStore, cursor: int, want: int) -> dict[str, Any]:
    """按当前已提交未读事件数构造保证立即自然结束的 SSE 参数（绝不进入无限长轮询）。"""
    committed = len(store.list_events(after_seq=cursor, limit=want))
    if committed > 0:
        return {"after_seq": str(cursor), "max_events": committed}
    return {"after_seq": str(cursor), "once": True}


def test_sse_pure_helpers():
    assert parse_event_cursor(None) == 0
    assert parse_event_cursor("0") == 0
    assert parse_event_cursor("42") == 42
    assert parse_event_cursor(" 17 ") == 17
    assert parse_event_cursor(9) == 9
    for bad in ("-1", "-5", "abc", "", "1.5", "1e3", True, -3):
        with pytest.raises(ValueError):
            parse_event_cursor(bad)

    data = {"seq": 3, "text": "中文标题\n第二行", "ok": True}
    frame = format_sse_frame(3, "task_created", data)
    expected = f"id: 3\nevent: task_created\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
    assert frame == expected
    assert "中文标题" in frame  # ensure_ascii=False 原样输出非 ASCII
    assert frame.count("\n") == 4 and frame.endswith("\n\n") and not frame.endswith("\n\n\n")
    lines = frame.split("\n")
    assert lines[0] == "id: 3" and lines[1] == "event: task_created"  # data 行内无原始换行
    assert json.loads(lines[2][len("data: "):]) == data


def test_list_events_endpoint_pagination_incremental_and_errors(client: TestClient, store: TaskStore, clock: FakeClock):
    # 空库初始状态
    r0 = client.get("/api/v1/events")
    assert r0.status_code == 200
    b0 = r0.json()
    assert b0 == {"events": [], "next_after_seq": 0, "last_event_seq": 0}

    # 创建 4 个任务 -> 4 条 task_created
    task_ids: list[str] = []
    for i in range(4):
        r = _post_create(client, key=f"ev-key-{i}", name=f"ev-task-{i}")
        assert r.status_code == 201
        task_ids.append(r.json()["id"])
        clock.advance_ms(5)

    # 第 1 个任务领取并确认成功 -> task_claimed(5), task_succeeded(6)
    c1 = store.claim_task("w-ev-1")
    assert c1 is not None and c1.task_id == task_ids[0]
    assert store.complete_attempt(c1.task_id, c1.attempt_id)
    # 第 2 个任务领取并失败 -> task_claimed(7), task_retrying(8)
    c2 = store.claim_task("w-ev-2")
    assert c2 is not None and c2.task_id == task_ids[1]
    clock.advance_ms(10)
    assert store.fail_attempt(
        c2.task_id,
        c2.attempt_id,
        error_kind="retryable",
        error_message="transient failure",
        retry_delay_ms=50,
    )

    expected_all = store.list_events(after_seq=0, limit=1000)
    assert [e.seq for e in expected_all] == list(range(1, 9))
    assert store.get_stats()["last_event_seq"] == 8

    # 默认参数全量拉取
    r_all = client.get("/api/v1/events")
    assert r_all.status_code == 200
    ball = r_all.json()
    assert len(ball["events"]) == 8
    assert ball["next_after_seq"] == 8 and ball["last_event_seq"] == 8
    assert set(ball["events"][0].keys()) == EVENT_KEYS
    for item, raw_ev in zip(ball["events"], expected_all):
        assert item == event_to_dict(raw_ev)
        assert "from_status" in item["payload"] and "to_status" in item["payload"]
    assert ball["events"][0]["attempt_id"] is None
    assert ball["events"][4]["attempt_id"] is not None
    assert [e["event_type"] for e in ball["events"]] == [
        "task_created", "task_created", "task_created", "task_created",
        "task_claimed", "task_succeeded", "task_claimed", "task_retrying",
    ]

    # limit=3 分页：3 / 3 / 2 / 0，页间不重不漏，next_after_seq 与 last_event_seq 准确
    collected: list[int] = []
    cursor = 0
    page_lengths: list[int] = []
    for _ in range(10):
        rp = client.get("/api/v1/events", params={"after_seq": cursor, "limit": 3})
        assert rp.status_code == 200
        pb = rp.json()
        seqs = [e["seq"] for e in pb["events"]]
        assert pb["last_event_seq"] == 8
        assert pb["next_after_seq"] == (seqs[-1] if seqs else cursor)
        page_lengths.append(len(seqs))
        collected.extend(seqs)
        if not seqs:
            break
        cursor = pb["next_after_seq"]
    assert page_lengths == [3, 3, 2, 0]
    assert collected == list(range(1, 9))

    # after_seq 增量读取 + 新增事件后再拉
    r_inc = client.get("/api/v1/events", params={"after_seq": 5})
    assert r_inc.status_code == 200
    assert [e["seq"] for e in r_inc.json()["events"]] == [6, 7, 8]
    assert r_inc.json()["next_after_seq"] == 8

    r_new = _post_create(client, key="ev-key-extra", name="ev-extra")
    assert r_new.status_code == 201
    r_inc2 = client.get("/api/v1/events", params={"after_seq": 8, "limit": 1000})
    b_inc2 = r_inc2.json()
    assert [e["seq"] for e in b_inc2["events"]] == [9]
    assert b_inc2["events"][0]["task_id"] == r_new.json()["id"]
    assert b_inc2["next_after_seq"] == 9 and b_inc2["last_event_seq"] == 9

    # 非法参数 -> 400 且统一错误结构
    for bad_params in (
        {"after_seq": -1},
        {"limit": 0},
        {"limit": -2},
        {"limit": 1001},
        {"limit": 5000},
        {"limit": "abc"},
        {"after_seq": "abc"},
    ):
        resp = client.get("/api/v1/events", params=bad_params)
        _assert_error_envelope(resp, 400)


def test_sse_frame_format_last_event_id_resume_and_cursor_errors(client: TestClient, store: TaskStore):
    for i in range(3):
        assert _post_create(client, key=f"sse-fmt-{i}", name=f"sse-fmt-{i}").status_code == 201
    c = store.claim_task("w-sse")
    assert c is not None
    assert store.complete_attempt(c.task_id, c.attempt_id)

    # once=true 拉取全部已存在事件
    hdrs, frames = _fetch_sse(client, params={"once": "true"})
    assert hdrs["content-type"].startswith("text/event-stream")
    assert hdrs["cache-control"] == "no-cache"
    assert hdrs["x-accel-buffering"] == "no"
    assert len(frames) == 5
    ids = [int(f["id"]) for f in frames]
    assert ids == [1, 2, 3, 4, 5]
    for f in frames:
        assert f["raw_data"] == json.dumps(f["data"], ensure_ascii=False) or json.loads(f["raw_data"]) == f["data"]
        assert set(f["data"].keys()) == EVENT_KEYS
        assert f["event"] == f["data"]["event_type"]
        assert int(f["id"]) == f["data"]["seq"]
    last_id = ids[-1]

    # 断开后新产生 3 个事件（seq 6,7,8），再用 Last-Event-ID + max_events=2 续传
    for i in range(3):
        assert _post_create(client, key=f"sse-new-{i}", name=f"sse-new-{i}").status_code == 201
    _, resumed = _fetch_sse(
        client,
        params={"max_events": 2},
        headers={"Last-Event-ID": str(last_id)},
    )
    assert len(resumed) == 2
    r_ids = [int(f["id"]) for f in resumed]
    assert r_ids[0] == last_id + 1 == 6
    assert r_ids == [6, 7]  # 从断点继续、不重不漏、严格递增

    # 优先级：显式 after_seq 查询参数 > Last-Event-ID 请求头
    _, prio_frames = _fetch_sse(
        client,
        params={"after_seq": "7", "max_events": 1},
        headers={"Last-Event-ID": "1"},
    )
    assert [int(f["id"]) for f in prio_frames] == [8]

    # after_seq=0 从头推全部 seq > 0 的已有事件（覆盖 Last-Event-ID）
    _, from_zero = _fetch_sse(
        client,
        params={"after_seq": 0, "max_events": 3},
        headers={"Last-Event-ID": "5"},
    )
    assert [int(f["id"]) for f in from_zero] == [1, 2, 3]

    # 无新事件时 once=true 立即返回空帧列表（不死等）
    _, empty_frames = _fetch_sse(
        client,
        params={"once": True},
        headers={"Last-Event-ID": "8"},
    )
    assert empty_frames == []

    # 持久 SSE 长连接 + 空闲期心跳 + 新事件到达后按 max_events 自然结束
    stop_timer = threading.Timer(0.25, lambda: store.create_task(
        idempotency_key="hb-task", name="hb-task", handler="builtin_ok", payload={"hb": 1}
    ))
    stop_timer.start()
    raw_lines: list[str] = []
    try:
        with client.stream(
            "GET",
            "/api/v1/events/stream",
            params={"max_events": 1},
            headers={"Last-Event-ID": "8"},
        ) as r:
            assert r.status_code == 200
            raw_lines = list(r.iter_lines())
    finally:
        stop_timer.join(timeout=5)
    assert ": keep-alive" in raw_lines, f"expected keep-alive heartbeat before new event: {raw_lines}"
    hb_frames = _parse_sse_lines(raw_lines)
    assert len(hb_frames) == 1 and int(hb_frames[0]["id"]) == 9

    # 非法游标 / max_events -> 400 与契约错误结构（且 invalid_event_cursor 精确匹配）
    bad_cases = [
        ({"params": None, "headers": {"Last-Event-ID": "abc"}}, "invalid_event_cursor"),
        ({"params": None, "headers": {"Last-Event-ID": "-5"}}, "invalid_event_cursor"),
        ({"params": {"after_seq": "-5"}}, "invalid_event_cursor"),
        ({"params": {"after_seq": "abc"}}, "invalid_event_cursor"),
        ({"params": {"max_events": 0}}, None),
        ({"params": {"max_events": 10001}}, None),
        ({"params": {"max_events": -1}}, None),
    ]
    stats_before = store.get_stats()
    for spec, expected_code in bad_cases:
        with client.stream(
            "GET",
            "/api/v1/events/stream",
            params=spec.get("params"),
            headers=spec.get("headers"),
        ) as r:
            assert r.status_code == 400
            err_body = json.loads(r.read().decode("utf-8"))
            _assert_error_envelope(err_body, 400, expected_code)
    assert store.get_stats() == stats_before  # 错误请求与 SSE 订阅均不写库


def test_sse_disconnect_reconnect_worker_progress_and_exact_state(tmp_path: Path):
    # 使用真实时钟，让后台 WorkerPool 与前台 TestClient SSE 并发推进
    store = TaskStore(tmp_path / "g6_live.db")
    registry = create_default_registry()
    client = TestClient(create_app(store, registry))

    # 脚本：3 个直接成功、3 个 flaky 第 2 次成功、2 个 flaky 预算耗尽进 dead_letter
    specs = (
        [{"handler": "builtin_ok", "max_attempts": 3}] * 3
        + [{"handler": "flaky", "payload": {"fail_times": 1}, "max_attempts": 4}] * 3
        + [{"handler": "flaky", "payload": {"fail_times": 5}, "max_attempts": 2}] * 2
    )
    expected_statuses: dict[str, str] = {}
    for i, spec in enumerate(specs):
        r = _post_create(
            client,
            key=f"g6-key-{i}",
            name=f"g6-task-{i}",
            handler=spec["handler"],
            payload=spec.get("payload", {"n": i}),
            max_attempts=spec["max_attempts"],
        )
        assert r.status_code == 201, r.text
        expected_statuses[r.json()["id"]] = "dead_letter" if i >= 6 else "succeeded"

    # 1) 启动前先拉普通快照 + last_event_seq
    stats0 = client.get("/api/v1/stats").json()
    s_snap = stats0["last_event_seq"]
    assert s_snap == 8  # 8 个 task_created 事件
    snap_items = client.get("/api/v1/tasks", params={"limit": 100}).json()["items"]
    assert len(snap_items) == 8
    client_state: dict[str, dict[str, Any]] = {
        item["id"]: {"status": item["status"], "attempts_used": item["attempts_used"]}
        for item in snap_items
    }

    pool = WorkerPool(
        store,
        registry,
        worker_count=2,
        retry_policy=RetryPolicy(base_delay_ms=20, backoff_cap_ms=60),
        rng=random.Random(2026),
        poll_interval_ms=20,
    )
    thread_stop = threading.Event()
    thread_errors: list[BaseException] = []

    def _worker_main() -> None:
        async def _run() -> None:
            stop = asyncio.Event()

            async def _watch() -> None:
                while not thread_stop.is_set():
                    await asyncio.sleep(0.03)
                stop.set()

            watcher = asyncio.create_task(_watch())
            try:
                await pool.run(stop)
            finally:
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)

        try:
            asyncio.run(_run())
        except BaseException as exc:  # noqa: BLE001
            thread_errors.append(exc)

    worker_thread = threading.Thread(target=_worker_main, name="p302-g6-workers", daemon=True)
    worker_thread.start()
    try:
        # 2) 订阅 SSE 收 4 条业务事件后主动退出 with（模拟关闭页面/断线）
        _, first_frames = _fetch_sse(client, params={"after_seq": s_snap, "max_events": 4})
        assert len(first_frames) == 4
        first_ids = [int(f["id"]) for f in first_frames]
        assert first_ids == [s_snap + 1, s_snap + 2, s_snap + 3, s_snap + 4]
        for f in first_frames:
            _apply_event_to_state(client_state, f["data"])
        last_id = first_ids[-1]

        # 3) 完全没有 SSE 连接期间，Worker 继续把全部任务推进到终态
        deadline = time.monotonic() + 15.0
        while True:
            snap_now = client.get("/api/v1/tasks", params={"limit": 100}).json()["items"]
            non_terminal = [t for t in snap_now if t["status"] not in TERMINAL_STATUSES]
            if not non_terminal:
                break
            assert time.monotonic() < deadline, f"tasks did not converge without SSE: {non_terminal}"
            time.sleep(0.05)

        assert not thread_errors, thread_errors
        db_tasks = {t.id: t for t in store.list_tasks(limit=100)}
        assert len(db_tasks) == 8
        for tid, t in db_tasks.items():
            assert t.status.value == expected_statuses[tid]
        assert sum(1 for t in db_tasks.values() if t.status == TaskStatus.SUCCEEDED) == 6
        assert sum(1 for t in db_tasks.values() if t.status == TaskStatus.DEAD_LETTER) == 2

        # 4) 模拟浏览器重连：Last-Event-ID 续传剩余事件，与数据库快照核对
        s_final = store.get_stats()["last_event_seq"]
        assert s_final > last_id
        _, rest_frames = _fetch_sse(
            client,
            params={"once": True},
            headers={"Last-Event-ID": str(last_id)},
        )
        rest_ids = [int(f["id"]) for f in rest_frames]
        assert rest_ids == list(range(last_id + 1, s_final + 1))  # 严格递增、不重不漏
        assert rest_ids[0] == last_id + 1
        for f in rest_frames:
            _apply_event_to_state(client_state, f["data"])

        # 客户端重建状态 vs 数据库真实快照：100% 一致（含 succeeded/dead_letter 与 attempts_used）
        assert set(client_state.keys()) == set(db_tasks.keys())
        for tid, db_t in db_tasks.items():
            assert client_state[tid]["status"] == db_t.status.value, (tid, client_state[tid], db_t.status)
            assert client_state[tid]["attempts_used"] == db_t.attempts_used, (tid, client_state[tid], db_t.attempts_used)

        http_final = client.get("/api/v1/tasks", params={"limit": 100}).json()["items"]
        for item in http_final:
            assert item["status"] == client_state[item["id"]]["status"]

        # 普通 JSON 增量拉取同样能从断点不重不漏补到一致状态
        json_state: dict[str, dict[str, Any]] = {
            item["id"]: {"status": item["status"], "attempts_used": item["attempts_used"]}
            for item in snap_items
        }
        cur = s_snap
        json_seqs: list[int] = []
        while True:
            page = client.get("/api/v1/events", params={"after_seq": cur, "limit": 5}).json()
            for ev in page["events"]:
                _apply_event_to_state(json_state, ev)
                json_seqs.append(ev["seq"])
            if not page["events"]:
                break
            cur = page["next_after_seq"]
            assert cur <= s_final
        assert json_seqs == list(range(s_snap + 1, s_final + 1))
        assert json_state == client_state

        # 5) 重连、重复订阅本身绝不改变任务的最终状态与尝试次数/尝试记录
        before_replay = {
            t.id: (t.status.value, t.attempts_used, len(store.list_attempts(t.id)))
            for t in store.list_tasks(limit=100)
        }
        _fetch_sse(client, params={"after_seq": 0, "max_events": 6})  # 重复拉旧事件
        _fetch_sse(client, headers={"Last-Event-ID": str(last_id)}, params={"once": True})  # 重复断点订阅
        # 连接中途主动关闭（未收满 max_events 就 break）也绝不残留任务写入或挂死
        with client.stream("GET", "/api/v1/events/stream", params={"max_events": 100}) as r:
            assert r.status_code == 200
            for line in r.iter_lines():
                if line.startswith("id: "):
                    break
        assert client.get("/healthz").status_code == 200
        after_replay = {
            t.id: (t.status.value, t.attempts_used, len(store.list_attempts(t.id)))
            for t in store.list_tasks(limit=100)
        }
        assert after_replay == before_replay
        assert store.get_stats()["last_event_seq"] == s_final
    finally:
        thread_stop.set()
        worker_thread.join(timeout=10)
    assert not worker_thread.is_alive()


def test_subscription_presence_does_not_change_task_results(tmp_path: Path):
    """同一确定性脚本任务在 A（无 SSE + 乱序重复 JSON 轮询）与 B（频繁 SSE 连断/重复订阅）下结果完全一致。"""
    task_specs: list[dict[str, Any]] = []
    expected: dict[str, tuple[str, int]] = {}
    idx = 0

    def add_spec(name: str, payload: dict[str, Any], max_attempts: int, exp_status: str, exp_used: int) -> None:
        nonlocal idx
        task_specs.append({
            "name": name,
            "payload": payload,
            "max_attempts": max_attempts,
            "idempotency_key": f"det-key-{idx}",
        })
        expected[name] = (exp_status, exp_used)
        idx += 1

    for i in range(3):
        add_spec(f"job-ok-{i}", {"fail_times": 0}, 3, "succeeded", 1)
    for i in range(3):
        add_spec(f"job-flaky-{i}", {"fail_times": 2}, 4, "succeeded", 3)
    for i in range(2):
        add_spec(f"job-always-{i}", {"always_fail": True}, 3, "dead_letter", 3)
    for i in range(2):
        add_spec(f"job-perm-{i}", {"permanent": True}, 5, "dead_letter", 1)

    def _run_group(db_file: Path, *, subscribe_sse: bool) -> dict[str, Any]:
        store = TaskStore(db_file, clock=FakeClock(START_MS))
        registry = HandlerRegistry()

        async def scripted_handler(ctx: HandlerContext) -> dict[str, Any]:
            p = ctx.payload if isinstance(ctx.payload, dict) else {}
            await asyncio.sleep(0.01)
            if p.get("permanent"):
                raise PermanentHandlerError("scripted permanent failure")
            if p.get("always_fail"):
                raise RetryableHandlerError("scripted persistent failure")
            fail_times = int(p.get("fail_times", 0))
            if ctx.attempt_no <= fail_times:
                raise RetryableHandlerError(f"scripted transient failure at attempt {ctx.attempt_no}")
            return {"ok": True, "attempt_no": ctx.attempt_no}

        registry.register("scripted", scripted_handler)
        client = TestClient(create_app(store, registry))

        for spec in task_specs:
            r = _post_create(
                client,
                key=spec["idempotency_key"],
                name=spec["name"],
                handler="scripted",
                payload=spec["payload"],
                max_attempts=spec["max_attempts"],
            )
            assert r.status_code == 201

        pool = WorkerPool(
            store,
            registry,
            worker_count=2,
            retry_policy=RetryPolicy(base_delay_ms=5, backoff_cap_ms=10),
            rng=random.Random(424242),  # 两组同一随机源 seed
            poll_interval_ms=10,
        )
        done = threading.Event()
        errors: list[BaseException] = []
        run_stats: list[Any] = []

        def _run_pool() -> None:
            try:
                stats = asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=15.0))
                run_stats.append(stats)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                done.set()

        t = threading.Thread(target=_run_pool, name=f"p302-det-{subscribe_sse}", daemon=True)
        t.start()
        try:
            if not subscribe_sse:
                # A 组：全程不访问 /api/v1/events/stream；多次重复、乱序读取 /api/v1/events
                cursors = [0, 5, 2, 0, 9, 1, 3, 0, 7, 2, 0, 4]
                for i in range(12):
                    after = cursors[i % len(cursors)]
                    r1 = client.get("/api/v1/events", params={"after_seq": after, "limit": 4})
                    r2 = client.get("/api/v1/events", params={"after_seq": after, "limit": 4})
                    assert r1.status_code == 200 and r2.status_code == 200
                    # 已提交事件前缀在重复读取时完全一致（last_event_seq 反映各自读取瞬间最大值，可随并发写增长）
                    assert r1.json()["events"] == r2.json()["events"]
                    assert r1.json()["next_after_seq"] == r2.json()["next_after_seq"]
                    assert [e["seq"] for e in r1.json()["events"]] == sorted(e["seq"] for e in r1.json()["events"])
                    if i == 0:
                        client.get("/api/v1/tasks", params={"limit": 100})
            else:
                # B 组：多次 SSE 连接/断开、重复 Last-Event-ID、主动中途断开
                last_seen = 0
                for i in range(10):
                    if i % 3 == 0:
                        # 主动早断：max_events 很大，但只读 1 个 id 行就退出 with
                        with client.stream("GET", "/api/v1/events/stream", params={"max_events": 200}) as r:
                            assert r.status_code == 200
                            for line in r.iter_lines():
                                if line.startswith("id: "):
                                    last_seen = max(last_seen, int(line.split(":", 1)[1].strip()))
                                    break
                    else:
                        # 故意重复或回退游标，制造重复通知
                        cursor = last_seen if i % 2 == 1 else max(0, last_seen - 3)
                        params = _bounded_sse_params(store, cursor, 4)
                        params.pop("after_seq", None)
                        _, frames = _fetch_sse(
                            client,
                            params=params,
                            headers={"Last-Event-ID": str(cursor)},
                        )
                        ids = [int(f["id"]) for f in frames]
                        assert ids == sorted(ids)
                        if ids:
                            last_seen = max(last_seen, ids[-1])
                    client.get("/api/v1/stats")

            assert done.wait(timeout=15.0), "background run_until_idle timed out"
            t.join(timeout=10.0)
            assert not t.is_alive()
            assert not errors, errors
        finally:
            if t.is_alive():
                t.join(timeout=10.0)

        # 兜底确认全部到达终态
        asyncio.run(pool.run_until_idle(advance_clock=True, timeout_s=15.0))
        result_map = {task.name: (task.status.value, task.attempts_used) for task in store.list_tasks(limit=50)}
        st = store.get_stats()
        return {
            "results": result_map,
            "by_status": st["tasks_by_status"],
            "attempts_total": st["attempts_total"],
        }

    group_a = _run_group(tmp_path / "group_a.db", subscribe_sse=False)
    group_b = _run_group(tmp_path / "group_b.db", subscribe_sse=True)

    assert group_a["results"] == expected
    assert group_b["results"] == expected
    assert group_a == group_b


def test_snapshot_then_sse_catchup_no_window_loss(client: TestClient, store: TaskStore):
    # 先建 3 个任务，再拉快照
    for i in range(3):
        assert _post_create(client, key=f"win-pre-{i}", name=f"win-pre-{i}").status_code == 201

    stats0 = client.get("/api/v1/stats").json()
    s0 = stats0["last_event_seq"]
    assert s0 > 0
    snap0_items = client.get("/api/v1/tasks", params={"limit": 100}).json()["items"]
    assert len(snap0_items) == 3
    client_state: dict[str, dict[str, Any]] = {
        item["id"]: {"status": item["status"], "attempts_used": item["attempts_used"]}
        for item in snap0_items
    }

    # 衔接窗口（已记录快照、尚未订阅 SSE）：通过 API 新建任务 + 推进已有任务，产生多条窗口事件
    mid_ids: list[str] = []
    for i in range(4):
        r = _post_create(client, key=f"win-mid-{i}", name=f"win-mid-{i}")
        assert r.status_code == 201
        mid_ids.append(r.json()["id"])
    claim = store.claim_task("win-worker")
    assert claim is not None
    assert store.complete_attempt(claim.task_id, claim.attempt_id)

    expected_window = store.list_events(after_seq=s0, limit=1000)
    expected_seqs = [e.seq for e in expected_window]
    assert len(expected_seqs) >= 6
    assert expected_seqs[0] > s0
    assert set(expected_seqs).isdisjoint({s for s in range(1, s0 + 1)})

    # 用 after_seq=S0 订阅 SSE -> 窗口期间所有事件全部被补推，一条不丢、一条不重
    _, sse_frames = _fetch_sse(client, params={"after_seq": s0, "once": True})
    got_seqs = [int(f["id"]) for f in sse_frames]
    assert got_seqs == expected_seqs  # 严格连续递增，无丢无重
    assert got_seqs[0] == s0 + 1

    # 同时验证显式 max_events 等于窗口事件数时也能完整补齐并自然关闭
    _, max_frames = _fetch_sse(client, params={"after_seq": s0, "max_events": len(expected_seqs)})
    assert [int(f["id"]) for f in max_frames] == expected_seqs

    # 快照 + SSE 增量 -> 重建状态与当前数据库快照完全一致（含窗口内新建的任务）
    for f in sse_frames:
        _apply_event_to_state(client_state, f["data"])

    fresh_items = client.get("/api/v1/tasks", params={"limit": 100}).json()["items"]
    assert len(fresh_items) == 7
    fresh_by_id = {item["id"]: item for item in fresh_items}
    assert set(client_state.keys()) == set(fresh_by_id.keys())
    for tid in mid_ids:
        assert tid in client_state  # 快照之后才创建的任务通过 SSE 窗口事件成功补齐
    for tid, item in fresh_by_id.items():
        db_task = store.get_task(tid)
        assert db_task is not None
        assert client_state[tid]["status"] == item["status"] == db_task.status.value
        assert client_state[tid]["attempts_used"] == db_task.attempts_used
