from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from app.model import FailureKind


class ErrorClass(StrEnum):
    RETRYABLE = "retryable"
    PERMANENT = "permanent"
    TIMEOUT = "timeout"
    INFRASTRUCTURE = "infrastructure"


class PolicyError(Exception):
    """Base class for typed handler failures understood by retry policy."""


class RetryableHandlerError(PolicyError):
    """Transient business/handler failure that may succeed on retry."""


class PermanentHandlerError(PolicyError):
    """Non-recoverable business failure that must not be retried."""


class HandlerTimeoutError(PolicyError):
    """Handler exceeded its deadline or outcome is unknown."""


class InfrastructureError(PolicyError):
    """Scheduler/storage infrastructure failure; never consumes task budget."""


class RandomSource(Protocol):
    def uniform(self, low: float, high: float) -> float: ...


def classify_error(exc: BaseException) -> ErrorClass:
    """把执行期异常分为四类（计划 7.3）：

    - PermanentHandlerError -> PERMANENT（不再重试）
    - HandlerTimeoutError / 内置 TimeoutError（3.12 中 asyncio.TimeoutError 即内置类）-> TIMEOUT
    - RetryableHandlerError -> RETRYABLE
    - InfrastructureError / sqlite3.OperationalError -> INFRASTRUCTURE（不耗业务预算）
    - 其他普通 Exception（如 Handler 未预期的 RuntimeError）默认 -> RETRYABLE，
      由 max_attempts 预算兜底，避免未知 Bug 无限重试。
    非 Exception 的 BaseException（KeyboardInterrupt/SystemExit/CancelledError）抛 TypeError，
    防止把进程退出或主动取消信号吞掉当成业务重试。
    """
    if not isinstance(exc, BaseException):
        raise TypeError("exc must be an exception instance")
    if isinstance(exc, PermanentHandlerError):
        return ErrorClass.PERMANENT
    if isinstance(exc, (HandlerTimeoutError, TimeoutError)):
        return ErrorClass.TIMEOUT
    if isinstance(exc, RetryableHandlerError):
        return ErrorClass.RETRYABLE
    if isinstance(exc, (InfrastructureError, sqlite3.OperationalError)):
        return ErrorClass.INFRASTRUCTURE
    if isinstance(exc, Exception):
        return ErrorClass.RETRYABLE
    raise TypeError(f"refusing to classify non-Exception BaseException {type(exc).__name__}")


def to_failure_kind(error_class: ErrorClass | str) -> FailureKind | None:
    """把 ErrorClass 映射为存储层 FailureKind；INFRASTRUCTURE 返回 None（禁止传给 fail_attempt）。"""
    ec = error_class if isinstance(error_class, ErrorClass) else ErrorClass(error_class)
    if ec == ErrorClass.RETRYABLE:
        return FailureKind.RETRYABLE
    if ec == ErrorClass.PERMANENT:
        return FailureKind.PERMANENT
    if ec == ErrorClass.TIMEOUT:
        return FailureKind.TIMEOUT
    if ec == ErrorClass.INFRASTRUCTURE:
        return None
    raise ValueError(f"unsupported error class: {ec!r}")


def _require_int(value: object, field: str, *, min_value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an integer")
    if value < min_value:
        raise ValueError(f"{field} must be >= {min_value}")
    return value


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """带 full jitter 的有界指数退避（纯函数模块，不连库、不 sleep）。"""

    base_delay_ms: int = 100
    backoff_cap_ms: int = 5000

    def __post_init__(self) -> None:
        _require_int(self.base_delay_ms, "base_delay_ms", min_value=1)
        _require_int(self.backoff_cap_ms, "backoff_cap_ms", min_value=0)

    def backoff_bound_ms(self, failed_attempt_no: int) -> int:
        """第 n 次业务失败后的退避上限 min(backoff_cap, base_delay * 2^(n-1))。"""
        n = _require_int(failed_attempt_no, "failed_attempt_no", min_value=1)
        return min(self.backoff_cap_ms, self.base_delay_ms * (1 << (n - 1)))

    def compute_backoff_ms(
        self, kind: FailureKind | str, failed_attempt_no: int, rng: RandomSource
    ) -> int:
        """用注入随机源在 [0, bound] 上取 full jitter；PERMANENT 直接抛 ValueError 不取随机数。"""
        kind_v = kind if isinstance(kind, FailureKind) else FailureKind(kind)
        if kind_v == FailureKind.PERMANENT:
            raise ValueError("permanent failures are never retried")
        bound = self.backoff_bound_ms(failed_attempt_no)
        return int(rng.uniform(0.0, float(bound)))
