"""P3-06 TtlCache 确定性单元测试 + 多种子差分属性式随机测试。

只依赖 pytest、标准库、app.clock 与隔离目录下的 labs.ttl_cache。
"""

from __future__ import annotations

import random
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from app.clock import FakeClock
from labs.ttl_cache import TtlCache

# 属性测试固定种子与键池
SEEDS = [1, 7, 42, 2026, 999]
STEPS_PER_SEED = 500
KEY_POOL = [f"k{i}" for i in range(13)]  # "k0".."k12"
# 探针专用哨兵：随机生成的值不会包含它，用于严格区分“返回 default”与“返回缓存值”
PROBE_MISSING = object()


# ---------------------------------------------------------------------------
# 一、确定性单元测试
# ---------------------------------------------------------------------------


def test_default_clock_basic_crud() -> None:
    """clock 省略时使用 SystemClock，基本 CRUD 正常工作。"""
    cache = TtlCache(max_size=4, default_ttl_ms=60_000)
    assert len(cache) == 0
    assert cache.keys() == []
    cache.set("a", 10)
    cache.set("b", 20)
    assert cache.get("a") == 10
    assert cache.peek("b") == 20
    assert "a" in cache and "b" in cache
    assert len(cache) == 2
    assert cache.delete("a") is True
    assert cache.delete("a") is False
    cache.clear()
    assert len(cache) == 0 and cache.keys() == []


@pytest.mark.parametrize("bad", [0, -1, -999])
def test_max_size_non_positive_raises_value_error(bad: int) -> None:
    with pytest.raises(ValueError):
        TtlCache(max_size=bad)


@pytest.mark.parametrize("bad", [True, False, 1.0, 1.5, "10", None, [1]])
def test_max_size_wrong_type_raises_type_error(bad: Any) -> None:
    with pytest.raises(TypeError):
        TtlCache(max_size=bad)


@pytest.mark.parametrize("bad", [0, -5])
def test_default_ttl_non_positive_raises_value_error(bad: int) -> None:
    with pytest.raises(ValueError):
        TtlCache(default_ttl_ms=bad)


@pytest.mark.parametrize("bad", [True, False, 1.5, 2.0, "100", None])
def test_default_ttl_wrong_type_raises_type_error(bad: Any) -> None:
    with pytest.raises(TypeError):
        TtlCache(default_ttl_ms=bad)


def test_minimal_valid_positive_params_accepted() -> None:
    cache = TtlCache(max_size=1, default_ttl_ms=1, clock=FakeClock(0))
    cache.set("only", 1)
    assert cache.get("only") == 1


@pytest.mark.parametrize("bad_ttl", [0, -1, -50])
def test_set_ttl_non_positive_raises_value_error(bad_ttl: int) -> None:
    cache = TtlCache(clock=FakeClock(0))
    with pytest.raises(ValueError):
        cache.set("k", "v", ttl_ms=bad_ttl)


@pytest.mark.parametrize("bad_ttl", [True, False, 1.5, "50"])
def test_set_ttl_wrong_type_raises_type_error(bad_ttl: Any) -> None:
    cache = TtlCache(clock=FakeClock(0))
    with pytest.raises(TypeError):
        cache.set("k", "v", ttl_ms=bad_ttl)


def test_invalid_set_does_not_corrupt_existing_entry() -> None:
    """非法 set 覆盖在参数校验阶段即失败，原有值、顺序与过期时间保持不变。"""
    clock = FakeClock(100)
    cache = TtlCache(max_size=3, default_ttl_ms=100, clock=clock)
    cache.set("a", "old", ttl_ms=50)
    cache.set("b", "b", ttl_ms=100)
    with pytest.raises(ValueError):
        cache.set("a", "bad", ttl_ms=0)
    with pytest.raises(TypeError):
        cache.set("a", "bad", ttl_ms=True)
    with pytest.raises(TypeError):
        cache.set(123, "bad")  # type: ignore[arg-type]
    assert cache.peek("a") == "old"
    assert cache.keys() == ["a", "b"]
    clock.advance_ms(49)
    assert cache.peek("a") == "old"
    clock.advance_ms(1)  # t=150 到达原过期时刻
    assert cache.peek("a") is None
    assert cache.keys() == ["b"]


@pytest.mark.parametrize("bad_key", [1, 0, True, False, None, ("k",), b"k", 3.14, ["k"]])
def test_non_str_keys_raise_type_error(bad_key: Any) -> None:
    cache = TtlCache(clock=FakeClock(0))
    cache.set("ok", 1)
    with pytest.raises(TypeError):
        cache.set(bad_key, 1)
    with pytest.raises(TypeError):
        cache.get(bad_key)
    with pytest.raises(TypeError):
        cache.peek(bad_key)
    with pytest.raises(TypeError):
        cache.delete(bad_key)
    with pytest.raises(TypeError):
        _ = bad_key in cache
    assert cache.keys() == ["ok"]
    assert len(cache) == 1


def test_exact_expiration_boundary_now_equals_expires_at() -> None:
    """now_ms == expires_at_ms - 1 仍存活；now_ms == expires_at_ms 立即不可见。"""
    clock = FakeClock(1_000)
    cache = TtlCache(max_size=5, default_ttl_ms=50, clock=clock)
    cache.set("a", "A")  # expires_at = 1050

    clock.advance_ms(49)  # now = 1049
    assert cache.peek("a", "miss") == "A"
    assert ("a" in cache) is True
    assert len(cache) == 1
    assert cache.keys() == ["a"]
    assert cache.get("a", "miss") == "A"

    clock.advance_ms(1)  # now = 1050，恰好等于过期时刻
    fallback = object()
    assert cache.get("a", fallback) is fallback
    assert cache.peek("a", fallback) is fallback
    assert ("a" in cache) is False
    assert len(cache) == 0
    assert cache.keys() == []
    assert cache.delete("a") is False


def test_different_keys_expire_at_their_own_deadlines() -> None:
    clock = FakeClock(500)
    cache = TtlCache(max_size=5, default_ttl_ms=100, clock=clock)
    cache.set("short", 1, ttl_ms=20)
    cache.set("long", 2, ttl_ms=35)

    clock.advance_ms(19)
    assert cache.keys() == ["short", "long"]
    clock.advance_ms(1)  # t=520：short 恰好到期，long 未到期
    assert cache.keys() == ["long"]
    assert "short" not in cache and "long" in cache
    assert len(cache) == 1
    clock.advance_ms(15)  # t=535：long 恰好到期
    assert cache.keys() == [] and len(cache) == 0


def test_set_ttl_none_uses_default_ttl() -> None:
    clock = FakeClock(0)
    cache = TtlCache(default_ttl_ms=30, clock=clock)
    cache.set("k", "v", ttl_ms=None)
    clock.advance_ms(29)
    assert cache.peek("k") == "v"
    clock.advance_ms(1)
    assert cache.peek("k") is None


def test_overwrite_extends_ttl_moves_to_mru_and_does_not_grow() -> None:
    clock = FakeClock(0)
    cache = TtlCache(max_size=3, default_ttl_ms=1000, clock=clock)
    cache.set("a", "v1", ttl_ms=50)
    cache.set("b", "b1", ttl_ms=1000)

    clock.advance_ms(40)  # t=40
    cache.set("a", "v2", ttl_ms=100)  # 新过期时刻 t=140，移到最新端
    assert len(cache) == 2
    assert cache.keys() == ["b", "a"]
    assert cache.peek("a") == "v2"

    clock.advance_ms(10)  # t=50：旧 TTL 已到点，但新 TTL 未到期
    assert cache.peek("a") == "v2"
    assert "a" in cache and len(cache) == 2

    clock.advance_ms(89)  # t=139
    assert cache.peek("a") == "v2"
    clock.advance_ms(1)  # t=140：新 TTL 恰好到期
    assert "a" not in cache
    assert cache.keys() == ["b"]
    assert len(cache) == 1


def test_overwrite_shortens_ttl() -> None:
    clock = FakeClock(0)
    cache = TtlCache(default_ttl_ms=1000, clock=clock)
    cache.set("a", "old", ttl_ms=200)
    clock.advance_ms(10)
    cache.set("a", "new", ttl_ms=20)  # 过期时刻提前到 t=30
    clock.advance_ms(19)
    assert cache.peek("a") == "new"
    clock.advance_ms(1)  # t=30
    assert cache.peek("a") is None
    assert len(cache) == 0


def test_overwrite_on_full_cache_does_not_evict_other_live_keys() -> None:
    cache = TtlCache(max_size=2, default_ttl_ms=1000, clock=FakeClock(0))
    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("a", 99)
    assert len(cache) == 2
    assert cache.keys() == ["b", "a"]
    assert cache.peek("a") == 99
    assert cache.peek("b") == 2


def test_lru_promotion_peek_and_contains_do_not_reorder() -> None:
    cache = TtlCache(max_size=3, default_ttl_ms=10_000, clock=FakeClock(0))
    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("c", 3)
    assert cache.keys() == ["a", "b", "c"]

    assert cache.peek("a") == 1
    assert ("a" in cache) is True
    assert ("missing" in cache) is False
    assert cache.keys() == ["a", "b", "c"], "peek 和 in 不得改变 LRU 顺序"

    assert cache.get("a") == 1
    assert cache.keys() == ["b", "c", "a"], "成功 get 应提升到 keys() 末尾"

    assert cache.get("missing", "fallback") == "fallback"
    assert cache.peek("missing", "peek-fallback") == "peek-fallback"
    assert cache.keys() == ["b", "c", "a"], "未命中 get/peek 不得改变 LRU 顺序"

    returned = cache.keys()
    returned.append("mutated")
    assert cache.keys() == ["b", "c", "a"], "keys() 应返回独立副本"


def test_eviction_always_removes_lru_front() -> None:
    cache = TtlCache(max_size=3, default_ttl_ms=10_000, clock=FakeClock(0))
    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("c", 3)
    cache.get("a")  # 顺序变为 b, c, a
    cache.peek("b")  # peek 不提升 b，b 仍是 next victim

    cache.set("d", 4)
    assert "b" not in cache
    assert cache.keys() == ["c", "a", "d"]
    assert cache.get("b", "evicted") == "evicted"

    cache.set("e", 5)
    assert "c" not in cache
    assert cache.keys() == ["a", "d", "e"]
    assert len(cache) == 3


def test_expired_items_purged_before_capacity_eviction() -> None:
    """过期项先被清理，不应挤占名额导致额外存活键被驱逐。"""
    clock = FakeClock(0)
    cache = TtlCache(max_size=3, default_ttl_ms=1000, clock=clock)
    cache.set("old1", 1, ttl_ms=10)
    cache.set("old2", 2, ttl_ms=10)
    cache.set("keep", 3, ttl_ms=1000)

    clock.advance_ms(20)  # old1/old2 已过期，但尚未被任何查询触碰
    cache.set("n1", 4, ttl_ms=1000)
    cache.set("n2", 5, ttl_ms=1000)
    assert cache.keys() == ["keep", "n1", "n2"]
    assert len(cache) == 3

    # __len__ 也主动不计过期项（不借助其他读操作）
    clock2 = FakeClock(0)
    cache2 = TtlCache(max_size=5, default_ttl_ms=10, clock=clock2)
    cache2.set("x", 1)
    cache2.set("y", 2, ttl_ms=50)
    clock2.advance_ms(10)
    assert len(cache2) == 1
    assert cache2.keys() == ["y"]


def test_delete_return_values_and_expired_delete_semantics() -> None:
    clock = FakeClock(0)
    cache = TtlCache(max_size=5, default_ttl_ms=100, clock=clock)
    cache.set("a", 1)
    cache.set("b", 2)

    assert cache.delete("a") is True
    assert cache.delete("a") is False
    assert cache.delete("never-existed") is False
    assert cache.keys() == ["b"]
    assert cache.get("a", "gone") == "gone"

    # 已过期的键在 delete 清理后视为不存在
    cache.set("temp", 3, ttl_ms=10)
    clock.advance_ms(10)
    assert cache.delete("temp") is False
    assert "temp" not in cache
    assert cache.keys() == ["b"]


def test_clear_allows_reuse() -> None:
    cache = TtlCache(max_size=2, default_ttl_ms=100, clock=FakeClock(0))
    cache.set("a", 1)
    cache.set("b", 2)
    cache.clear()
    assert len(cache) == 0
    assert cache.keys() == []
    assert cache.get("a") is None
    assert cache.delete("a") is False
    cache.set("c", 3)
    assert cache.keys() == ["c"] and cache.get("c") == 3


def test_stored_none_value_is_distinct_from_missing() -> None:
    cache = TtlCache(max_size=2, default_ttl_ms=100, clock=FakeClock(0))
    cache.set("none", None)
    assert ("none" in cache) is True
    assert cache.get("none", "default") is None
    assert cache.peek("none", "default") is None
    assert cache.keys() == ["none"] and len(cache) == 1
    assert cache.get("absent") is None


def test_max_size_one_extreme() -> None:
    clock = FakeClock(0)
    cache = TtlCache(max_size=1, default_ttl_ms=100, clock=clock)
    cache.set("a", 1)
    assert cache.keys() == ["a"]

    cache.set("b", 2)  # 立即挤掉 a
    assert "a" not in cache and cache.get("a", "gone") == "gone"
    assert cache.keys() == ["b"] and len(cache) == 1

    cache.get("b")  # 唯一元素 get 后仍正常
    assert cache.keys() == ["b"]

    cache.set("a", 3, ttl_ms=50)  # b 被挤掉，a 使用单次 TTL
    assert "b" not in cache and cache.keys() == ["a"]
    cache.set("a", 4, ttl_ms=20)  # 同键覆盖不增长也不驱逐自己
    assert cache.keys() == ["a"] and len(cache) == 1 and cache.peek("a") == 4

    clock.advance_ms(20)  # 恰好到期
    assert len(cache) == 0 and cache.keys() == []
    cache.set("c", 5)
    assert cache.get("c") == 5 and len(cache) == 1


def test_thread_safety_smoke() -> None:
    """多线程混合读写同一实例不抛异常，结束后满足容量与长度一致性不变量。"""
    max_size = 16
    clock = FakeClock(10_000)
    cache = TtlCache(max_size=max_size, default_ttl_ms=200, clock=clock)

    def worker(worker_id: int) -> None:
        rng = random.Random(9_000 + worker_id)
        keys = [f"key-{i}" for i in range(32)]
        for _ in range(200):
            k = rng.choice(keys)
            op = rng.randrange(6)
            if op == 0:
                cache.set(k, (worker_id, k), ttl_ms=rng.randint(20, 200))
            elif op == 1:
                cache.get(k)
            elif op == 2:
                cache.peek(k)
            elif op == 3:
                cache.delete(k)
            elif op == 4:
                _ = k in cache
                assert len(cache) <= max_size
            else:
                clock.advance_ms(rng.randint(0, 5))

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(worker, i) for i in range(8)]
        for future in futures:
            future.result()

    assert len(cache) <= max_size
    assert len(cache) == len(cache.keys())
    assert len(set(cache.keys())) == len(cache.keys())


# ---------------------------------------------------------------------------
# 二、独立参考模型 + 属性式差分随机测试
# ---------------------------------------------------------------------------


class _RefModel:
    """极简暴力参考模型：dict 存 (value, expires_at)，显式 list 维护 LRU 顺序。

    不使用 OrderedDict，不做增量技巧：每次操作都暴力扫描清理过期项，
    时钟计数也由模型自己独立累加，以便与缓存实现交叉验证。
    """

    def __init__(self, max_size: int, default_ttl_ms: int, start_ms: int) -> None:
        self.max_size = max_size
        self.default_ttl_ms = default_ttl_ms
        self.now_ms = start_ms
        self.records: dict[str, tuple[Any, int]] = {}
        self.lru: list[str] = []  # 索引 0 = 最旧，末尾 = 最新

    def advance(self, delta_ms: int) -> None:
        self.now_ms += delta_ms

    def _purge(self) -> None:
        expired = [
            k for k, (_, expires_at) in self.records.items() if self.now_ms >= expires_at
        ]
        for k in expired:
            del self.records[k]
            self.lru.remove(k)

    def set(self, key: str, value: Any, ttl_ms: int | None = None) -> None:
        self._purge()
        ttl = self.default_ttl_ms if ttl_ms is None else ttl_ms
        self.records[key] = (value, self.now_ms + ttl)
        if key in self.lru:
            self.lru.remove(key)
        self.lru.append(key)
        while len(self.lru) > self.max_size:
            victim = self.lru.pop(0)
            del self.records[victim]

    def get(self, key: str, default: Any = None) -> Any:
        self._purge()
        if key not in self.records:
            return default
        value = self.records[key][0]
        self.lru.remove(key)
        self.lru.append(key)
        return value

    def peek(self, key: str, default: Any = None) -> Any:
        self._purge()
        if key not in self.records:
            return default
        return self.records[key][0]

    def delete(self, key: str) -> bool:
        self._purge()
        if key not in self.records:
            return False
        del self.records[key]
        self.lru.remove(key)
        return True

    def contains(self, key: str) -> bool:
        self._purge()
        return key in self.records

    def __len__(self) -> int:
        self._purge()
        return len(self.records)

    def keys(self) -> list[str]:
        self._purge()
        return list(self.lru)


def _random_value(rng: random.Random, step: int) -> Any:
    """生成多样且包含 None / False / 0 的值，考验哨兵与相等性判断。"""
    choice = rng.randrange(6)
    if choice == 0:
        return None
    if choice == 1:
        return False
    if choice == 2:
        return 0
    if choice == 3:
        return rng.randint(-100_000, 100_000)
    if choice == 4:
        return f"val-{step}-{rng.randint(0, 999)}"
    return (step, rng.randint(0, 5))


@pytest.mark.parametrize("seed", SEEDS)
def test_randomized_differential_against_reference_model(seed: int) -> None:
    rng = random.Random(seed)
    max_size = rng.choice([1, 2, 3, 4, 8, 13])
    default_ttl_ms = rng.choice([50, 80, 150, 250])
    start_ms = rng.randint(0, 10_000)

    clock = FakeClock(start_ms)
    cache = TtlCache(max_size=max_size, default_ttl_ms=default_ttl_ms, clock=clock)
    model = _RefModel(max_size=max_size, default_ttl_ms=default_ttl_ms, start_ms=start_ms)

    last_op = "init"
    for step in range(STEPS_PER_SEED):
        try:
            pick = rng.randrange(100)
            if pick < 30:
                # set：键来自小池子，TTL 主要为 50~300ms，少量 None 走默认 TTL
                k = rng.choice(KEY_POOL)
                value = _random_value(rng, step)
                ttl_ms: int | None = rng.randint(50, 300) if rng.random() < 0.85 else None
                last_op = f"set({k!r}, {value!r}, ttl_ms={ttl_ms!r})"
                cache.set(k, value, ttl_ms=ttl_ms)
                model.set(k, value, ttl_ms=ttl_ms)

            elif pick < 50:
                # get：每次用全新 object() 作为 default，未命中时等价于严格身份比对
                k = rng.choice(KEY_POOL)
                default = object()
                last_op = f"get({k!r})"
                expected_get = model.get(k, default)
                actual_get = cache.get(k, default)
                assert actual_get == expected_get

            elif pick < 65:
                # peek：不刷新 LRU（若错误刷新，下一步 keys 对照立刻暴露）
                k = rng.choice(KEY_POOL)
                default = object()
                last_op = f"peek({k!r})"
                expected_peek = model.peek(k, default)
                actual_peek = cache.peek(k, default)
                assert actual_peek == expected_peek

            elif pick < 75:
                k = rng.choice(KEY_POOL)
                last_op = f"delete({k!r})"
                assert cache.delete(k) == model.delete(k)

            elif pick < 82:
                k = rng.choice(KEY_POOL)
                last_op = f"{k!r} in cache"
                assert (k in cache) == model.contains(k)

            elif pick < 88:
                last_op = "len(cache)"
                assert len(cache) == len(model)

            elif pick < 93:
                last_op = "cache.keys()"
                assert cache.keys() == model.keys()

            else:
                # 时钟随机前进 0~100ms（含 0ms，检验同刻连续操作）
                delta = rng.randint(0, 100)
                last_op = f"advance_ms({delta})"
                clock.advance_ms(delta)
                model.advance(delta)
                assert clock.now_ms() == model.now_ms

            # ---- 每一步都断言不变量（只用不改变 LRU 的观测手段，避免观测扰动状态）----
            model._purge()
            cache_keys = cache.keys()
            cache_len = len(cache)

            # 不变量 1：容量上界
            assert cache_len <= max_size
            # 不变量 4 推论：无重复键且长度与 keys() 自洽
            assert cache_len == len(cache_keys)
            assert len(set(cache_keys)) == len(cache_keys)
            assert cache_len == len(model.records)
            # 不变量 5 相关顺序约定：keys() 为 LRU 从旧到新，且与参考模型完全一致
            assert cache_keys == model.lru

            # 不变量 2：任何已过期键对 in / peek / keys 均不可见（逐键全池扫描）
            for k in KEY_POOL:
                expected_present = k in model.records
                assert (k in cache) is expected_present
                probed = cache.peek(k, PROBE_MISSING)
                if expected_present:
                    assert probed is not PROBE_MISSING and probed == model.records[k][0]
                else:
                    assert probed is PROBE_MISSING

            # 不变量 3 副作用校验：上述 peek / in 探测后 LRU 顺序必须保持不变
            assert cache.keys() == model.lru

        except Exception as exc:
            raise AssertionError(
                f"属性测试失败 seed={seed} step={step} now_ms={clock.now_ms()} "
                f"last_op={last_op} -> {type(exc).__name__}: {exc}"
            ) from exc
