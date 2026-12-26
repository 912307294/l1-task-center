"""Handler 上下文、注册表与内置演示 Handler（P2-03）。

Handler 统一为 async 函数：async def handler(ctx: HandlerContext) -> Any。
Handler 在数据库领取事务提交之后、且不持有任何数据库事务的情况下被调用（见 executor.py）。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from app.errors import UnknownHandlerError
from app.model import MAX_HANDLER_LENGTH
from app.policy import HandlerTimeoutError, PermanentHandlerError, RetryableHandlerError
from app.store import TaskStore


@dataclass(frozen=True, slots=True)
class HandlerContext:
    """传给 Handler 的本次执行上下文。

    stable_effect_key 在整个逻辑任务的所有尝试和人工重投中保持不变（等于 task_id），
    供后续 P2-04 受控效果接收器做幂等写入。
    """

    task_id: str
    attempt_id: str
    attempt_no: int
    name: str
    handler: str
    payload: Any
    worker_id: str
    stable_effect_key: str
    store: TaskStore


AsyncHandler = Callable[[HandlerContext], Awaitable[Any]]


def _validate_handler_name(name: str) -> str:
    if not isinstance(name, str):
        raise TypeError("handler name must be a string")
    if not name.strip():
        raise ValueError("handler name must not be blank")
    if len(name) > MAX_HANDLER_LENGTH:
        raise ValueError(f"handler name must be at most {MAX_HANDLER_LENGTH} characters")
    return name


class HandlerRegistry:
    """显式的 Handler 名称 -> 协程函数注册表（不依赖隐式全局装饰器状态）。"""

    def __init__(self) -> None:
        self._handlers: dict[str, AsyncHandler] = {}

    def register(
        self,
        name: str,
        handler: AsyncHandler | None = None,
        *,
        replace: bool = False,
    ):
        key = _validate_handler_name(name)
        if not isinstance(replace, bool):
            raise TypeError("replace must be a bool")

        def do_register(fn: AsyncHandler) -> AsyncHandler:
            if not callable(fn):
                raise TypeError("handler must be callable")
            if key in self._handlers and not replace:
                raise ValueError(f"handler {key!r} is already registered (pass replace=True to override)")
            self._handlers[key] = fn
            return fn

        if handler is None:
            return do_register
        return do_register(handler)

    def resolve(self, name: str) -> AsyncHandler:
        if not isinstance(name, str):
            raise TypeError("handler name must be a string")
        try:
            return self._handlers[name]
        except KeyError as exc:
            raise UnknownHandlerError(name) from exc

    def contains(self, name: str) -> bool:
        return isinstance(name, str) and name in self._handlers

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._handlers))

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and name in self._handlers

    def __len__(self) -> int:
        return len(self._handlers)


def _require_object_payload(payload: Any) -> dict[str, Any]:
    if payload is None:
        return {}
    if isinstance(payload, dict):
        return payload
    raise PermanentHandlerError("handler payload must be a JSON object (dict) or null")


def _optional_message(payload: Any, default: str) -> str:
    if isinstance(payload, dict):
        msg = payload.get("message")
        if isinstance(msg, str) and msg.strip():
            return msg
    return default


async def builtin_ok(ctx: HandlerContext) -> dict[str, Any]:
    """正常成功 Handler：直接返回成功结果。"""
    return {
        "ok": True,
        "task_id": ctx.task_id,
        "attempt_no": ctx.attempt_no,
        "result": ctx.payload,
    }


async def flaky(ctx: HandlerContext) -> dict[str, Any]:
    """前 fail_times 次尝试按 fail_mode 失败，之后成功。

    payload:
      - fail_times: 非负整数（默认 2）
      - fail_mode: "retryable"（默认，抛 RetryableHandlerError）或 "timeout"（抛 HandlerTimeoutError）
    """
    p = _require_object_payload(ctx.payload)
    fail_times = p.get("fail_times", 2)
    if isinstance(fail_times, bool) or not isinstance(fail_times, int) or fail_times < 0:
        raise PermanentHandlerError("payload.fail_times must be a non-negative integer")
    fail_mode = p.get("fail_mode", "retryable")
    if fail_mode not in ("retryable", "timeout"):
        raise PermanentHandlerError("payload.fail_mode must be 'retryable' or 'timeout'")

    if ctx.attempt_no <= fail_times:
        if fail_mode == "timeout":
            raise HandlerTimeoutError(f"simulated handler timeout on attempt {ctx.attempt_no}")
        raise RetryableHandlerError(f"simulated transient failure on attempt {ctx.attempt_no}")

    return {"ok": True, "attempt_no": ctx.attempt_no, "effect_key": ctx.stable_effect_key}


async def always_fail(ctx: HandlerContext) -> dict[str, Any]:
    """每次都抛可重试错误，直到 max_attempts 预算耗尽进入死信。"""
    raise RetryableHandlerError(_optional_message(ctx.payload, "simulated persistent transient failure"))


async def permanent_fail(ctx: HandlerContext) -> dict[str, Any]:
    """直接抛永久业务失败，不做任何重试，直接进入死信。"""
    raise PermanentHandlerError(_optional_message(ctx.payload, "simulated permanent business failure"))


async def slow(ctx: HandlerContext) -> dict[str, Any]:
    """按 payload.sleep_ms 异步等待后成功，用于演示慢任务与超时取消。"""
    p = _require_object_payload(ctx.payload)
    sleep_ms = p.get("sleep_ms", 200)
    if isinstance(sleep_ms, bool) or not isinstance(sleep_ms, int) or sleep_ms < 0:
        raise PermanentHandlerError("payload.sleep_ms must be a non-negative integer")
    await asyncio.sleep(sleep_ms / 1000.0)
    return {"ok": True, "slept_ms": sleep_ms, "attempt_no": ctx.attempt_no}


def create_default_registry() -> HandlerRegistry:
    """创建注册了全部内置演示 Handler 的独立注册表实例。"""
    reg = HandlerRegistry()
    reg.register("builtin_ok", builtin_ok)
    reg.register("flaky", flaky)
    reg.register("always_fail", always_fail)
    reg.register("permanent_fail", permanent_fail)
    reg.register("slow", slow)
    return reg
