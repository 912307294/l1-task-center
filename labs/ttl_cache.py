"""自包含的 TTL + LRU 缓存（注入时钟驱动惰性过期，无后台清理线程）。

不变量（先写不变量，再写实现）：
1. 容量上界：任意时刻存活项数满足 ``len(cache) <= max_size``。
2. 过期不可见：当 ``now_ms >= expires_at_ms``（含恰好等于过期时刻）时该项已过期，
   对 ``get`` / ``peek`` / ``in`` / ``len`` / ``keys`` 一律不可见。
3. 访问提升：成功 ``get`` 会把该键提升为最新最近使用（``keys()`` 末尾）；
   ``peek`` / ``in`` / ``len`` / ``keys`` 均不改变 LRU 顺序。
4. 覆盖写语义：``set`` 已存在键会覆盖其值和 TTL 并移到最新端，不增加存活项数，
   也不会因此驱逐其他存活键。
5. LRU 驱逐：写入后若超出容量，永远先淘汰最久未使用的项（``keys()`` 最前端、
   ``OrderedDict`` 最左端）；驱逐前先清理已过期项，不让过期项挤占存活项容量。
6. 时钟与并发：时间只来自注入的 ``Clock``（默认 ``SystemClock()``），不直接读取系统时间，
   不启动后台线程；内部共享状态由 ``threading.RLock`` 保护，单进程内线程安全。

补充约定：
- 键限定为 ``str``，非 ``str`` 键抛出 ``TypeError``。
- ``max_size``、``default_ttl_ms`` 以及单次覆盖的 ``ttl_ms`` 必须是非 ``bool`` 的整数且 ``>= 1``；
  非整数或 ``bool`` 抛 ``TypeError``，小于 1 的整数抛 ``ValueError``。
- ``ttl_ms=None`` 表示使用 ``default_ttl_ms``。
- ``delete`` 先做惰性过期清理再判断：清理后仍存在则删除并返回 ``True``，否则返回 ``False``。
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from typing import Any

from app.clock import Clock, SystemClock

# 内部哨兵：用于 __contains__ 区分“键不存在”和“键对应的值恰好是 None 等任意对象”
_MISSING = object()


def _require_positive_int(name: str, value: Any) -> int:
    """校验非 bool 正整数参数，统一异常类型。"""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} 必须是非 bool 的整数，收到 {type(value).__name__}: {value!r}")
    if value < 1:
        raise ValueError(f"{name} 必须 >= 1，收到 {value}")
    return value


def _validate_key(key: Any) -> None:
    """限定键类型为 str。"""
    if not isinstance(key, str):
        raise TypeError(f"key 必须是 str，收到 {type(key).__name__}: {key!r}")


class TtlCache:
    """基于 ``OrderedDict`` 与注入时钟的线程安全 TTL + LRU 缓存。"""

    def __init__(
        self,
        max_size: int = 100,
        default_ttl_ms: int = 1000,
        clock: Clock | None = None,
    ) -> None:
        self._max_size = _require_positive_int("max_size", max_size)
        self._default_ttl_ms = _require_positive_int("default_ttl_ms", default_ttl_ms)
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._lock = threading.RLock()
        # 左端 = 最久未使用（LRU），右端 = 最近使用（MRU）；映射 key -> (value, expires_at_ms)
        self._entries: OrderedDict[str, tuple[Any, int]] = OrderedDict()

    def _purge_expired_locked(self, now_ms: int) -> None:
        """惰性清理所有已过期项；调用方必须持有 ``self._lock``。"""
        expired_keys = [
            key
            for key, (_, expires_at_ms) in self._entries.items()
            if now_ms >= expires_at_ms
        ]
        for key in expired_keys:
            del self._entries[key]

    def set(self, key: str, value: Any, ttl_ms: int | None = None) -> None:
        """写入或覆盖键值并刷新过期时间，放到 LRU 最新端，必要时按 LRU 驱逐。"""
        _validate_key(key)
        # 先完成全部参数校验再改内部状态，保证非法参数不会留下半更新状态
        ttl = self._default_ttl_ms if ttl_ms is None else _require_positive_int("ttl_ms", ttl_ms)
        with self._lock:
            now_ms = self._clock.now_ms()
            self._purge_expired_locked(now_ms)
            # 先移除再插入末尾：覆盖写既刷新位置又保证不增加长度
            self._entries.pop(key, None)
            self._entries[key] = (value, now_ms + ttl)
            while len(self._entries) > self._max_size:
                self._entries.popitem(last=False)

    def get(self, key: str, default: Any = None) -> Any:
        """读取未过期键并移到 LRU 最新端；未命中或已过期返回 ``default``。"""
        _validate_key(key)
        with self._lock:
            now_ms = self._clock.now_ms()
            self._purge_expired_locked(now_ms)
            if key not in self._entries:
                return default
            value, _ = self._entries[key]
            self._entries.move_to_end(key, last=True)
            return value

    def peek(self, key: str, default: Any = None) -> Any:
        """读取未过期值但不改变 LRU 顺序；未命中或已过期返回 ``default``。"""
        _validate_key(key)
        with self._lock:
            now_ms = self._clock.now_ms()
            self._purge_expired_locked(now_ms)
            item = self._entries.get(key)
            return default if item is None else item[0]

    def delete(self, key: str) -> bool:
        """先清理过期项再删除：清理后存在则删除并返回 ``True``，否则返回 ``False``。"""
        _validate_key(key)
        with self._lock:
            self._purge_expired_locked(self._clock.now_ms())
            if key not in self._entries:
                return False
            del self._entries[key]
            return True

    def clear(self) -> None:
        """清空全部缓存项（不重置时钟或配置）。"""
        with self._lock:
            self._entries.clear()

    def __len__(self) -> int:
        """返回当前未过期项数（统计前先清理过期项）。"""
        with self._lock:
            self._purge_expired_locked(self._clock.now_ms())
            return len(self._entries)

    def __contains__(self, key: str) -> bool:
        """判断未过期键是否存在；复用 ``peek`` 语义，不刷新 LRU。"""
        return self.peek(key, _MISSING) is not _MISSING

    def keys(self) -> list[str]:
        """返回当前未过期键列表，按 LRU 从旧到新排序（先清理过期项）。"""
        with self._lock:
            self._purge_expired_locked(self._clock.now_ms())
            return list(self._entries.keys())
