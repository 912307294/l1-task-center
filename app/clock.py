from __future__ import annotations

import threading
import time
from typing import Protocol


class Clock(Protocol):
    """Millisecond-resolution clock returning UTC epoch milliseconds."""

    def now_ms(self) -> int:
        ...


class SystemClock:
    def now_ms(self) -> int:
        return time.time_ns() // 1_000_000


class FakeClock:
    """Deterministic millisecond clock for tests.

    Its internal lock only protects clock arithmetic during concurrent tests;
    it never wraps SQLite transactions or claim operations.
    """

    def __init__(self, start_ms: int = 1_700_000_000_000) -> None:
        self._now_ms = self._check_ms(start_ms)
        self._lock = threading.Lock()

    @staticmethod
    def _check_ms(value_ms: int) -> int:
        if isinstance(value_ms, bool) or not isinstance(value_ms, int):
            raise TypeError("clock value must be an integer number of milliseconds")
        return value_ms

    def now_ms(self) -> int:
        with self._lock:
            return self._now_ms

    def advance_ms(self, delta_ms: int) -> int:
        delta_ms = self._check_ms(delta_ms)
        if delta_ms < 0:
            raise ValueError("FakeClock cannot advance by a negative amount")
        with self._lock:
            self._now_ms += delta_ms
            return self._now_ms

    def set_ms(self, value_ms: int) -> None:
        value_ms = self._check_ms(value_ms)
        with self._lock:
            self._now_ms = value_ms
