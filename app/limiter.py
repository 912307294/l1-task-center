"""令牌桶限流器。

限流对象只在单进程内共享，不宣称跨进程全局限流；补充以注入时钟惰性求值，不启动后台线程。
"""

from __future__ import annotations

import math
import threading
from numbers import Real

from app.clock import Clock, SystemClock

_EPSILON = 1e-12


def _finite_float(value: float, name: str) -> float:
    """校验输入为有限实数（拒绝 bool 与非数值类型），并统一转为 float。"""
    if isinstance(value, bool) or not isinstance(value, Real):
        raise TypeError(f"{name} 必须是实数，且不能是 bool")
    try:
        result = float(value)
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"{name} 必须是有限实数") from exc
    if not math.isfinite(result):
        raise ValueError(f"{name} 必须是有限实数")
    return result


class TokenBucketLimiter:
    """基于注入时钟惰性补充的单进程令牌桶。"""

    def __init__(
        self,
        capacity: float = 60,
        refill_rate_per_second: float = 1.0,
        clock: Clock | None = None,
        *,
        initial_tokens: float | None = None,
    ) -> None:
        cap = _finite_float(capacity, "capacity")
        if cap <= 0:
            raise ValueError("capacity 必须是有限正数")

        rate = _finite_float(refill_rate_per_second, "refill_rate_per_second")
        if rate < 0:
            raise ValueError("refill_rate_per_second 必须是有限非负数")

        if initial_tokens is None:
            initial = cap
        else:
            initial = _finite_float(initial_tokens, "initial_tokens")
            if not 0 <= initial <= cap:
                raise ValueError("initial_tokens 必须在 [0, capacity] 范围内")

        self._capacity = cap
        self._refill_rate_per_second = rate
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._tokens = initial
        self._last_ms = self._clock.now_ms()
        # 只保护内存算术的小锁，绝不用于后台定时器或跨进程协调。
        self._lock = threading.Lock()

    @property
    def capacity(self) -> float:
        return self._capacity

    @property
    def refill_rate_per_second(self) -> float:
        return self._refill_rate_per_second

    @property
    def tokens(self) -> float:
        return self.available_tokens()

    def _refill_locked(self, now_ms: float) -> None:
        """在持有锁时按当前时钟推进补充 token，并更新上次求值时间点。"""
        elapsed_ms = max(0, now_ms - self._last_ms)
        refilled = min(
            self._capacity,
            self._tokens + (elapsed_ms / 1000.0) * self._refill_rate_per_second,
        )
        self._tokens = refilled
        self._last_ms = now_ms

    def allow(self, tokens: float = 1.0) -> bool:
        """请求消耗指定数量的 token，足够则扣减并返回 True，否则返回 False。"""
        amount = _finite_float(tokens, "tokens")
        if amount <= 0:
            raise ValueError("tokens 必须是有限正数")

        with self._lock:
            now_ms = self._clock.now_ms()
            self._refill_locked(now_ms)
            # epsilon 只抵消二进制浮点尾差，不放宽真实的时间补充阈值。
            if self._tokens + _EPSILON >= amount:
                self._tokens -= amount
                if abs(self._tokens) < _EPSILON:
                    self._tokens = 0.0
                return True
            return False

    acquire = allow

    def available_tokens(self) -> float:
        """刷新惰性补充状态并返回当前可用 token 数（不扣减）。"""
        with self._lock:
            self._refill_locked(self._clock.now_ms())
            return self._tokens

    def retry_after_ms(self, tokens: float = 1.0) -> int:
        """返回距凑够指定 token 还需等待的毫秒数；当前足够返回 0，永不补充则抛错。"""
        amount = _finite_float(tokens, "tokens")
        if amount <= 0:
            raise ValueError("tokens 必须是有限正数")

        with self._lock:
            self._refill_locked(self._clock.now_ms())
            if self._tokens + _EPSILON >= amount:
                return 0
            if self._refill_rate_per_second == 0:
                raise ValueError("bucket never refills")
            deficit = amount - self._tokens
            return math.ceil(
                (deficit / self._refill_rate_per_second) * 1000.0
            )
