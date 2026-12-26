"""L1 任务中心最小 JSON API（P3-01）。

HTTP 契约与稳定错误码约定（写死如下，与测试一致）：
- POST /api/v1/tasks：
  - 新创建返回 201，同键同指纹重放返回 200（body 顶层带 "created": true/false 与任务全部字段）。
  - 缺 Idempotency-Key 或值为空白 -> 400 missing_idempotency_key。
  - 未知 Handler -> 400 unknown_handler（message 含 Handler 名）。
  - 同键不同指纹 -> 409 idempotency_conflict（body 含 existing_task_id）。
- 参数类客户端错误统一为 400（不使用 422）：
  - Pydantic 请求体/查询参数结构或类型校验失败（RequestValidationError）-> 400 invalid_request。
  - 存储层参数校验 ValueError / TypeError（如 priority 越界、name 空白、limit/cursor 非法）-> 400 invalid_parameter。
- 404 task_not_found：目标任务不存在。
- 409 invalid_state：状态不允许当前操作（如对非 dead_letter 重投、对终态重复取消）。
- 统一错误响应 JSON：{"error": {"code": "<snake_case>", "message": "<可读描述>"}}
  （仅 409 幂等冲突额外在 error 内与顶层附带 existing_task_id）。

API 层只做参数校验、调用 TaskStore 公开方法（通过 asyncio.to_thread 避免阻塞事件循环）与错误码映射，
绝不直接执行 SQL 写表。
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, StrictInt
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse, StreamingResponse

from app.errors import (
    IdempotencyConflictError,
    InvalidTaskStateError,
    TaskNotFoundError,
    UnknownHandlerError,
)
from app.handlers import HandlerRegistry, create_default_registry
from app.model import Attempt, FailureKind, Task, TaskStatus
from app.sse import KEEPALIVE_FRAME, event_to_dict, format_sse_frame, parse_event_cursor
from app.store import TaskStore


class CreateTaskRequest(BaseModel):
    """创建任务请求体。整数字段用 StrictInt，避免布尔值或字符串被隐式转换为整数。"""

    name: str
    handler: str
    payload: Any = None
    priority: StrictInt = 0
    max_attempts: StrictInt = 3
    delay_ms: StrictInt = 0


class RedriveRequest(BaseModel):
    """人工重投请求体（均可选）。"""

    extra_attempts: StrictInt = 1
    actor: str = "operator"


class CancelRequest(BaseModel):
    """取消任务请求体（均可选）。"""

    actor: str = "operator"
    reason: str | None = None


def _task_to_dict(task: Task) -> dict[str, Any]:
    return {
        "id": task.id,
        "name": task.name,
        "handler": task.handler,
        "payload": task.payload,
        "priority": task.priority,
        "status": task.status.value if isinstance(task.status, TaskStatus) else str(task.status),
        "max_attempts": task.max_attempts,
        "attempts_used": task.attempts_used,
        "idempotency_key": task.idempotency_key,
        "request_hash": task.request_hash,
        "available_at_ms": task.available_at_ms,
        "current_attempt_id": task.current_attempt_id,
        "created_at_ms": task.created_at_ms,
        "updated_at_ms": task.updated_at_ms,
        "finished_at_ms": task.finished_at_ms,
    }


def _attempt_to_dict(attempt: Attempt) -> dict[str, Any]:
    return {
        "id": attempt.id,
        "task_id": attempt.task_id,
        "attempt_no": attempt.attempt_no,
        "worker_id": attempt.worker_id,
        "status": attempt.status.value if hasattr(attempt.status, "value") else str(attempt.status),
        "started_at_ms": attempt.started_at_ms,
        "finished_at_ms": attempt.finished_at_ms,
        "error_kind": attempt.error_kind.value if isinstance(attempt.error_kind, FailureKind) else None,
        "error_message": attempt.error_message,
    }


def _error_body(code: str, message: str, **extra: Any) -> dict[str, Any]:
    error: dict[str, Any] = {"code": code, "message": message}
    error.update(extra)
    return {"error": error}


_DEFAULT_HTTP_CODES = {
    400: "bad_request",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    422: "invalid_request",
}


def create_app(
    store: TaskStore,
    registry: HandlerRegistry | None = None,
    *,
    start_workers: bool = False,
    worker_count: int = 4,
    handler_timeout_ms: int = 30_000,
) -> FastAPI:
    """创建绑定指定 store 与 registry 的 FastAPI 应用（闭包隔离，便于测试注入临时库）。

    start_workers=False（默认）时不自动领取任务，保持测试对任务状态的手动控制；
    start_workers=True 时在应用 lifespan 内启动后台 WorkerPool 协程池（供真实服务与监控页演示使用）。
    """
    if registry is None:
        registry = create_default_registry()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if not start_workers:
            yield
            return
        from app.executor import WorkerPool

        stop_event = asyncio.Event()
        pool = WorkerPool(
            store,
            registry,
            worker_count=worker_count,
            handler_timeout_ms=handler_timeout_ms,
            poll_interval_ms=30,
            worker_id_prefix="api-worker",
        )
        runner = asyncio.create_task(pool.run(stop_event), name="api-worker-pool")
        try:
            yield
        finally:
            stop_event.set()
            try:
                await asyncio.wait_for(runner, timeout=15.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                if not runner.done():
                    runner.cancel()
                await asyncio.gather(runner, return_exceptions=True)

    app = FastAPI(title="L1 Task Center", version="1.0.0", lifespan=lifespan)

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        detail = exc.detail
        if isinstance(detail, dict) and "code" in detail:
            error: dict[str, Any] = {
                "code": str(detail["code"]),
                "message": str(detail.get("message", "")),
            }
            for key, value in detail.items():
                if key not in ("code", "message"):
                    error[key] = value
            content: dict[str, Any] = {"error": error}
        else:
            code = _DEFAULT_HTTP_CODES.get(exc.status_code, "http_error")
            message = str(detail) if detail is not None else code
            content = _error_body(code, message)
        return JSONResponse(
            status_code=exc.status_code,
            content=content,
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(RequestValidationError)
    async def request_validation_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = exc.errors()
        if errors:
            first = errors[0]
            loc = ".".join(str(part) for part in first.get("loc", ()) if part != "body")
            msg = first.get("msg", "")
            message = f"请求参数校验失败（{loc or 'body'}：{msg}）"
        else:
            message = "请求参数校验失败"
        return JSONResponse(
            status_code=400,
            content=_error_body("invalid_request", message),
        )

    @app.exception_handler(IdempotencyConflictError)
    async def idempotency_conflict_handler(request: Request, exc: IdempotencyConflictError) -> JSONResponse:
        message = f"幂等键 {exc.idempotency_key!r} 已用于不同请求内容，原任务 id 为 {exc.existing_task_id}"
        content = _error_body("idempotency_conflict", message, existing_task_id=exc.existing_task_id)
        content["existing_task_id"] = exc.existing_task_id
        return JSONResponse(status_code=409, content=content)

    @app.exception_handler(TaskNotFoundError)
    async def task_not_found_handler(request: Request, exc: TaskNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content=_error_body("task_not_found", f"任务不存在：{exc.task_id}"),
        )

    @app.exception_handler(InvalidTaskStateError)
    async def invalid_state_handler(request: Request, exc: InvalidTaskStateError) -> JSONResponse:
        status_value = (
            exc.current_status.value if isinstance(exc.current_status, TaskStatus) else str(exc.current_status)
        )
        message = f"任务 {exc.task_id} 当前状态 {status_value} 不允许执行操作 {exc.operation}"
        return JSONResponse(status_code=409, content=_error_body("invalid_state", message))

    @app.exception_handler(UnknownHandlerError)
    async def unknown_handler_exception_handler(request: Request, exc: UnknownHandlerError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content=_error_body("unknown_handler", f"未知 Handler：{exc.handler}"),
        )

    @app.exception_handler(ValueError)
    async def value_error_handler(request: Request, exc: ValueError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content=_error_body("invalid_parameter", f"参数值不合法：{exc}"),
        )

    @app.exception_handler(TypeError)
    async def type_error_handler(request: Request, exc: TypeError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content=_error_body("invalid_parameter", f"参数类型不合法：{exc}"),
        )

    @app.post("/api/v1/tasks")
    async def create_task_endpoint(
        body: CreateTaskRequest,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> JSONResponse:
        if idempotency_key is None or not idempotency_key.strip():
            raise HTTPException(
                status_code=400,
                detail={"code": "missing_idempotency_key", "message": "缺少必填请求头 Idempotency-Key 或值为空白"},
            )
        if body.handler not in registry:
            raise HTTPException(
                status_code=400,
                detail={"code": "unknown_handler", "message": f"未知 Handler：{body.handler}"},
            )
        result = await asyncio.to_thread(
            store.create_task,
            idempotency_key=idempotency_key,
            name=body.name,
            handler=body.handler,
            payload=body.payload,
            priority=body.priority,
            max_attempts=body.max_attempts,
            delay_ms=body.delay_ms,
        )
        data = _task_to_dict(result.task)
        data["created"] = result.created
        return JSONResponse(status_code=201 if result.created else 200, content=data)

    @app.get("/api/v1/tasks")
    async def list_tasks_endpoint(
        status: str | None = Query(default=None),
        limit: int = Query(default=50),
        cursor: str | None = Query(default=None),
    ) -> dict[str, Any]:
        tasks = await asyncio.to_thread(store.list_tasks, status=status, limit=limit, cursor=cursor)
        items = [_task_to_dict(t) for t in tasks]
        next_cursor = f"{items[-1]['created_at_ms']}:{items[-1]['id']}" if len(items) == limit else None
        return {"items": items, "next_cursor": next_cursor, "count": len(items)}

    @app.get("/api/v1/tasks/{task_id}")
    async def get_task_endpoint(task_id: str) -> dict[str, Any]:
        task = await asyncio.to_thread(store.get_task, task_id)
        if task is None:
            raise TaskNotFoundError(task_id)
        attempts = await asyncio.to_thread(store.list_attempts, task_id)
        ordered_attempts = sorted(attempts, key=lambda a: a.attempt_no)
        last_error: dict[str, Any] | None = None
        for attempt in reversed(ordered_attempts):
            if attempt.error_message:
                last_error = {
                    "error_kind": attempt.error_kind.value if attempt.error_kind is not None else None,
                    "error_message": attempt.error_message,
                }
                break
        data = _task_to_dict(task)
        data["attempts"] = [_attempt_to_dict(a) for a in ordered_attempts]
        data["last_error"] = last_error
        return data

    @app.post("/api/v1/tasks/{task_id}/redrive")
    async def redrive_task_endpoint(task_id: str, body: RedriveRequest | None = None) -> dict[str, Any]:
        req = body if body is not None else RedriveRequest()
        task = await asyncio.to_thread(
            store.redrive_task,
            task_id,
            extra_attempts=req.extra_attempts,
            actor=req.actor,
        )
        return _task_to_dict(task)

    @app.post("/api/v1/tasks/{task_id}/cancel")
    async def cancel_task_endpoint(task_id: str, body: CancelRequest | None = None) -> dict[str, Any]:
        req = body if body is not None else CancelRequest()
        task = await asyncio.to_thread(
            store.cancel_task,
            task_id,
            actor=req.actor,
            reason=req.reason,
        )
        return _task_to_dict(task)

    @app.get("/api/v1/stats")
    async def stats_endpoint() -> dict[str, Any]:
        return await asyncio.to_thread(store.get_stats)

    @app.get("/healthz")
    async def healthz_endpoint() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/v1/events")
    async def list_events_endpoint(
        after_seq: int = Query(default=0),
        limit: int = Query(default=200),
    ) -> dict[str, Any]:
        """持久化事件增量读取（普通 JSON）：配合任务快照实现“先快照后增量”。

        只读查询 events 表与统计，不修改任何任务状态。
        """
        if after_seq < 0:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_parameter", "message": "after_seq 必须是 >= 0 的整数"},
            )
        if limit < 1 or limit > 1000:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_parameter", "message": "limit 必须在 1..1000 之间"},
            )
        batch = await asyncio.to_thread(store.list_events, after_seq=after_seq, limit=limit)
        stats = await asyncio.to_thread(store.get_stats)
        events = [event_to_dict(event) for event in batch]
        next_after_seq = events[-1]["seq"] if events else after_seq
        return {
            "events": events,
            "next_after_seq": next_after_seq,
            "last_event_seq": stats["last_event_seq"],
        }

    @app.get("/api/v1/events/stream")
    async def stream_events_endpoint(
        request: Request,
        after_seq: str | None = Query(default=None),
        max_events: int | None = Query(default=None),
        once: bool = Query(default=False),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    ) -> StreamingResponse:
        """SSE 订阅持久化事件流（只读）：支持 Last-Event-ID / after_seq 断点续传。

        游标优先级：显式 after_seq 查询参数 > Last-Event-ID 请求头 > 0。
        max_events 限制本次连接最多推送的业务事件条数；once=true 发完当前未读事件即关闭。
        客户端断开、重连或重复订阅均不触碰 tasks/attempts/events 写路径。
        """
        try:
            if after_seq is not None:
                start_cursor = parse_event_cursor(after_seq)
            elif last_event_id is not None:
                start_cursor = parse_event_cursor(last_event_id)
            else:
                start_cursor = 0
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_event_cursor", "message": str(exc)},
            ) from exc

        if max_events is not None and (max_events < 1 or max_events > 10_000):
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_parameter", "message": "max_events 必须在 1..10000 之间"},
            )

        async def event_generator():
            cursor = start_cursor
            sent = 0
            while True:
                if await request.is_disconnected():
                    break
                batch = await asyncio.to_thread(store.list_events, after_seq=cursor, limit=200)
                if batch:
                    for event in batch:
                        yield format_sse_frame(event.seq, event.event_type, event_to_dict(event))
                        cursor = event.seq
                        sent += 1
                        if max_events is not None and sent >= max_events:
                            break
                    if max_events is not None and sent >= max_events:
                        break
                    continue
                if once:
                    break
                await asyncio.sleep(0.05)
                yield KEEPALIVE_FRAME

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    # P3-03 监控页静态文件托管（文件位于仓库 web/ 目录，相对路径引用 /app.js 与 /style.css）
    web_dir = Path(__file__).resolve().parents[1] / "web"

    @app.get("/", include_in_schema=False)
    async def index_page():
        target = web_dir / "index.html"
        if not target.is_file():
            raise HTTPException(
                status_code=404,
                detail={"code": "page_not_found", "message": "监控页文件不存在：web/index.html"},
            )
        return FileResponse(target, media_type="text/html; charset=utf-8")

    @app.get("/app.js", include_in_schema=False)
    async def app_js():
        target = web_dir / "app.js"
        if not target.is_file():
            raise HTTPException(
                status_code=404,
                detail={"code": "asset_not_found", "message": "脚本文件不存在：web/app.js"},
            )
        return FileResponse(target, media_type="application/javascript; charset=utf-8")

    @app.get("/style.css", include_in_schema=False)
    async def style_css():
        target = web_dir / "style.css"
        if not target.is_file():
            raise HTTPException(
                status_code=404,
                detail={"code": "asset_not_found", "message": "样式文件不存在：web/style.css"},
            )
        return FileResponse(target, media_type="text/css; charset=utf-8")

    return app


_default_db_path = os.environ.get(
    "L1_DB_PATH",
    str(Path(__file__).resolve().parents[1] / "_tmp" / "runtime_api.db"),
)
_start_workers_env = os.environ.get("L1_ENABLE_WORKERS", "0").strip().lower() in ("1", "true", "yes")
app = create_app(TaskStore(_default_db_path), start_workers=_start_workers_env)


def main() -> None:
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=int(os.environ.get("L1_API_PORT", "8000")))


if __name__ == "__main__":
    main()
