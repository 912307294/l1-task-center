"""P3-03 中文最小监控页测试（隔离草稿，主控交付后拷入正式 tests/test_web.py）。"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Callable

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.handlers import HandlerRegistry, create_default_registry
from app.store import TaskStore


@pytest.fixture
def store(tmp_path: Path) -> TaskStore:
    # 使用真实系统时钟，保证后台 WorkerPool 的退避到期时间随真实时间推进。
    return TaskStore(tmp_path / "web.db")


@pytest.fixture
def registry() -> HandlerRegistry:
    return create_default_registry()


def _wait_for_task(
    client: TestClient,
    task_id: str,
    predicate: Callable[[dict[str, Any]], bool],
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_body: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        response = client.get(f"/api/v1/tasks/{task_id}")
        assert response.status_code == 200, response.text
        last_body = response.json()
        if predicate(last_body):
            return last_body
        time.sleep(0.05)
    raise AssertionError(f"任务 {task_id} 在 {timeout_s} 秒内未满足条件，最后响应：{last_body}")


def test_static_files_served_and_reference_each_other(
    store: TaskStore, registry: HandlerRegistry
):
    with TestClient(create_app(store, registry)) as client:
        index_resp = client.get("/")
        assert index_resp.status_code == 200
        assert "text/html" in index_resp.headers["content-type"]
        html = index_resp.text
        for expected in (
            "L1 任务中心",
            "L1 任务中心 · 监控台",
            "监控台",
            "数据库是事实来源，SSE 仅作变更提醒",
            'id="task-table"',
            'id="task-tbody"',
            'id="create-task-btn"',
            'id="handler-select"',
            'id="priority-select"',
            'id="max-attempts-input"',
            'id="connection-status"',
            'id="stats-cards"',
            'id="action-message"',
            'id="task-detail"',
            'href="/style.css"',
            'src="/app.js"',
            '<link rel="stylesheet" href="/style.css">',
            '<script src="/app.js" defer></script>',
            '<input id="max-attempts-input" type="number" min="1" max="10" value="3">',
        ):
            assert expected in html, f"首页缺少关键内容：{expected}"

        for value, label in (
            ("builtin_ok", "正常成功 builtin_ok"),
            ("flaky", "前两次失败后成功 flaky"),
            ("always_fail", "持续失败进死信 always_fail"),
            ("permanent_fail", "永久失败直接死信 permanent_fail"),
            ("slow", "慢任务 slow"),
        ):
            assert f'<option value="{value}"' in html
            assert label in html

        js_resp = client.get("/app.js")
        assert js_resp.status_code == 200
        js_text = js_resp.text
        assert "/api/v1/" in js_text
        assert "redrive" in js_text
        assert "EventSource" in js_text or "events/stream" in js_text

        css_resp = client.get("/style.css")
        assert css_resp.status_code == 200
        assert "text/css" in css_resp.headers["content-type"]
        assert len(css_resp.text) > 500


def test_background_workers_execute_tasks_from_api_end_to_end(
    store: TaskStore, registry: HandlerRegistry
):
    app = create_app(
        store,
        registry,
        start_workers=True,
        worker_count=2,
        handler_timeout_ms=5000,
    )
    with TestClient(app) as client:
        flaky_resp = client.post(
            "/api/v1/tasks",
            json={
                "name": "演示-flaky",
                "handler": "flaky",
                "payload": {"fail_times": 2},
                "priority": 0,
                "max_attempts": 3,
            },
            headers={"Idempotency-Key": "web-e2e-flaky-1"},
        )
        assert flaky_resp.status_code == 201, flaky_resp.text
        flaky_id = flaky_resp.json()["id"]

        flaky_detail = _wait_for_task(
            client, flaky_id, lambda body: body["status"] == "succeeded", timeout_s=10.0
        )
        assert flaky_detail["attempts_used"] == 3
        assert len(flaky_detail["attempts"]) == 3
        assert [a["attempt_no"] for a in flaky_detail["attempts"]] == [1, 2, 3]
        assert [a["status"] for a in flaky_detail["attempts"]] == [
            "failed_retryable",
            "failed_retryable",
            "succeeded",
        ]
        assert flaky_detail["last_error"] is not None
        assert flaky_detail["last_error"]["error_message"]

        fail_resp = client.post(
            "/api/v1/tasks",
            json={
                "name": "演示-always_fail",
                "handler": "always_fail",
                "payload": {},
                "priority": 0,
                "max_attempts": 2,
            },
            headers={"Idempotency-Key": "web-e2e-always-fail-1"},
        )
        assert fail_resp.status_code == 201, fail_resp.text
        fail_id = fail_resp.json()["id"]

        dead_detail = _wait_for_task(
            client, fail_id, lambda body: body["status"] == "dead_letter", timeout_s=10.0
        )
        assert dead_detail["attempts_used"] == 2
        assert len(dead_detail["attempts"]) == 2
        assert dead_detail["last_error"] is not None
        assert dead_detail["last_error"]["error_message"]

        redrive_resp = client.post(
            f"/api/v1/tasks/{fail_id}/redrive",
            json={"extra_attempts": 1},
        )
        assert redrive_resp.status_code == 200, redrive_resp.text
        redriven = redrive_resp.json()
        assert redriven["max_attempts"] == 3
        assert redriven["status"] == "pending"


def test_static_js_mentions_snapshot_reconnect_logic():
    repo_root: Path | None = None
    for candidate in Path(__file__).resolve().parents:
        if (candidate / "app" / "api.py").is_file() and (candidate / "web" / "app.js").is_file():
            repo_root = candidate
            break
    assert repo_root is not None, "未能定位仓库根目录下的 web/app.js"

    js_text = (repo_root / "web" / "app.js").read_text(encoding="utf-8")
    for required in (
        "/api/v1/tasks",
        "/api/v1/stats",
        "refreshSnapshot",
        "events/stream",
        "after_seq",
        "last_event_seq",
        "AbortController",
        "abort(",
        "getReader",
        "TextDecoder",
        "重连中",
        "实时已连接",
        "redrive",
        "Idempotency-Key",
        "textContent",
    ):
        assert required in js_text, f"app.js 缺少关键字或逻辑：{required}"

    # 防 XSS：监控页不把未转义字符串拼进 innerHTML。
    assert "innerHTML" not in js_text
