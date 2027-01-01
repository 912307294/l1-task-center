"""TokenBucketLimiter 的确定性测试（全部使用 FakeClock，不使用真实 sleep）。"""

from __future__ import annotations

import importlib.util
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

try:
    from app.limiter import TokenBucketLimiter
except ImportError:
    _limiter_path = Path(__file__).resolve().parents[1] / "app" / "limiter.py"
    _spec = importlib.util.spec_from_file_location("app.limiter", _limiter_path)
    assert _spec is not None and _spec.loader is not None
    _module = importlib.util.module_from_spec(_spec)
    sys.modules["app.limiter"] = _module
    _spec.loader.exec_module(_module)
    TokenBucketLimiter = _module.TokenBucketLimiter

from app.clock import FakeClock


def test_burst_capacity_60_allows_60_then_refills_one_per_second() -> None:
    clock = FakeClock(start_ms=1_000)
    bucket = TokenBucketLimiter(
        capacity=60, refill_rate_per_second=1.0, clock=clock
    )

    results = [bucket.allow() for _ in range(70)]
    assert results[:60] == [True] * 60
    assert results[60:] == [False] * 10
    assert sum(results) == 60

    # 抽干后立即再发 5 个仍全部拒绝，剩余 token 为 0。
    assert [bucket.allow() for _ in range(5)] == [False] * 5
    assert bucket.available_tokens() == pytest.approx(0.0, abs=1e-12)
    assert bucket.tokens == pytest.approx(0.0, abs=1e-12)

    # 推进 1 秒恰好只多放行 1 个。
    clock.advance_ms(1000)
    assert bucket.allow() is True
    assert bucket.allow() is False


def test_initial_tokens_zero_rejects_immediate_requests() -> None:
    clock = FakeClock(start_ms=0)
    bucket = TokenBucketLimiter(
        capacity=60,
        refill_rate_per_second=1.0,
        clock=clock,
        initial_tokens=0,
    )
    assert [bucket.allow() for _ in range(10)] == [False] * 10
    assert bucket.available_tokens() == pytest.approx(0.0, abs=1e-12)


def test_fractional_time_accumulation_is_not_lost() -> None:
    clock = FakeClock(start_ms=0)
    bucket = TokenBucketLimiter(
        capacity=10,
        refill_rate_per_second=1.0,
        clock=clock,
        initial_tokens=0,
    )

    # 400ms + 400ms = 800ms 仍不足 1 个，累计到 1000ms 时恰好放行 1 个。
    clock.advance_ms(400)
    assert bucket.allow() is False
    assert bucket.available_tokens() == pytest.approx(0.4)

    clock.advance_ms(400)
    assert bucket.allow() is False
    assert bucket.available_tokens() == pytest.approx(0.8)

    clock.advance_ms(200)
    assert bucket.allow() is True
    assert bucket.available_tokens() == pytest.approx(0.0, abs=1e-12)

    # 0.25 秒三次累计 750ms 仍拒绝，再推进 250ms 凑满 1 秒放行。
    empty_bucket = TokenBucketLimiter(
        capacity=10,
        refill_rate_per_second=1.0,
        clock=clock,
        initial_tokens=0,
    )
    for _ in range(3):
        clock.advance_ms(250)
        assert empty_bucket.allow() is False
    assert empty_bucket.available_tokens() == pytest.approx(0.75)
    clock.advance_ms(250)
    assert empty_bucket.allow() is True

    # 非整除毫秒片段 333ms * 3 = 999ms 仍拒绝，再 1ms 才放行。
    odd_bucket = TokenBucketLimiter(
        capacity=10,
        refill_rate_per_second=1.0,
        clock=clock,
        initial_tokens=0,
    )
    for _ in range(3):
        clock.advance_ms(333)
        assert odd_bucket.allow() is False
    clock.advance_ms(1)
    assert odd_bucket.allow() is True


def test_capacity_cap_limits_long_idle_accumulation() -> None:
    clock = FakeClock(start_ms=0)
    full_bucket = TokenBucketLimiter(
        capacity=60, refill_rate_per_second=1.0, clock=clock
    )
    clock.advance_ms(10_000)
    assert full_bucket.available_tokens() <= 60
    assert full_bucket.available_tokens() == pytest.approx(60.0)
    assert sum(full_bucket.allow() for _ in range(70)) == 60

    # 初始空桶在长时间空闲后同样只封顶到容量 60。
    clock2 = FakeClock(start_ms=0)
    empty_bucket = TokenBucketLimiter(
        capacity=60,
        refill_rate_per_second=1.0,
        clock=clock2,
        initial_tokens=0,
    )
    clock2.advance_ms(10**9)
    assert empty_bucket.available_tokens() <= 60
    assert sum(empty_bucket.allow() for _ in range(70)) == 60


def test_sustained_refill_after_burst_and_partial_tokens() -> None:
    clock = FakeClock(start_ms=0)
    bucket = TokenBucketLimiter(
        capacity=60, refill_rate_per_second=1.0, clock=clock
    )

    # 突发 60 抽干后，每 1.1 秒来一次请求均能稳定放行。
    assert sum(bucket.allow() for _ in range(60)) == 60
    assert bucket.allow() is False
    for _ in range(20):
        clock.advance_ms(1100)
        assert bucket.allow() is True
        # 每次只净剩约 0.1 个 token，不会因突发额度长期超发。
        assert 0 <= bucket.available_tokens() < 3.0

    # 按 1 秒周期持续补充：每个周期放行 1 个后下一个立即被拒。
    steady_clock = FakeClock(start_ms=0)
    steady = TokenBucketLimiter(
        capacity=60, refill_rate_per_second=1.0, clock=steady_clock
    )
    assert sum(steady.allow() for _ in range(60)) == 60
    for _ in range(10):
        steady_clock.advance_ms(1000)
        assert steady.allow() is True
        assert steady.allow() is False

    # 半额 token 扣减与别名 acquire。
    partial = TokenBucketLimiter(
        capacity=2,
        refill_rate_per_second=1.0,
        clock=clock,
        initial_tokens=1.0,
    )
    assert partial.allow(tokens=0.5) is True
    assert partial.acquire(0.5) is True
    assert partial.allow(tokens=0.5) is False
    clock.advance_ms(500)
    assert partial.available_tokens() == pytest.approx(0.5)
    assert partial.allow(tokens=0.5) is True


def test_retry_after_ms_calculation_and_zero_rate() -> None:
    clock = FakeClock(start_ms=0)
    bucket = TokenBucketLimiter(
        capacity=60, refill_rate_per_second=1.0, clock=clock
    )
    # 初始满载时无需等待。
    assert bucket.retry_after_ms(1) == 0
    assert bucket.retry_after_ms(60) == 0

    assert sum(bucket.allow() for _ in range(60)) == 60
    assert bucket.retry_after_ms(1) == 1000
    clock.advance_ms(400)
    assert bucket.retry_after_ms(1) == 600
    clock.advance_ms(600)
    assert bucket.retry_after_ms(1) == 0
    assert bucket.allow() is True

    # 支持非整数缺口与速率换算：缺 1 个 token、速率 2/s -> 500ms。
    partial_clock = FakeClock(start_ms=0)
    partial = TokenBucketLimiter(
        capacity=10,
        refill_rate_per_second=2.0,
        clock=partial_clock,
        initial_tokens=0.5,
    )
    assert partial.retry_after_ms(1.5) == 500

    # rate=0 时 token 足够仍返回 0；不足时抛 ValueError("bucket never refills")。
    zero_rate = TokenBucketLimiter(
        capacity=1,
        refill_rate_per_second=0,
        clock=clock,
        initial_tokens=1,
    )
    assert zero_rate.retry_after_ms(1) == 0
    assert zero_rate.allow() is True
    clock.advance_ms(100_000)
    with pytest.raises(ValueError, match="bucket never refills"):
        zero_rate.retry_after_ms(1)


def test_clock_rollback_does_not_grant_extra_tokens() -> None:
    clock = FakeClock(start_ms=10_000)
    bucket = TokenBucketLimiter(
        capacity=10, refill_rate_per_second=1.0, clock=clock, initial_tokens=1
    )
    assert bucket.allow() is True
    clock.set_ms(5_000)
    assert bucket.allow() is False
    assert bucket.available_tokens() == pytest.approx(0.0, abs=1e-12)


@pytest.mark.parametrize(
    "capacity",
    [0, -1, -0.5, True, False, float("nan"), float("inf"), float("-inf"), "60", None],
)
def test_invalid_capacity_rejected(capacity: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        TokenBucketLimiter(capacity=capacity, clock=FakeClock(0))


@pytest.mark.parametrize(
    "rate",
    [-1, -0.01, True, False, float("nan"), float("inf"), "1", None],
)
def test_invalid_refill_rate_rejected(rate: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        TokenBucketLimiter(refill_rate_per_second=rate, clock=FakeClock(0))


@pytest.mark.parametrize(
    "initial_tokens",
    [-1, -0.01, 60.01, 61, True, False, float("nan"), float("inf"), "1"],
)
def test_invalid_initial_tokens_rejected(initial_tokens: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        TokenBucketLimiter(clock=FakeClock(0), initial_tokens=initial_tokens)


@pytest.mark.parametrize(
    "amount",
    [0, -1, -0.5, True, False, float("nan"), float("inf"), "1", None],
)
def test_invalid_allow_amount_rejected(amount: object) -> None:
    bucket = TokenBucketLimiter(clock=FakeClock(0))
    with pytest.raises((TypeError, ValueError)):
        bucket.allow(tokens=amount)
    with pytest.raises((TypeError, ValueError)):
        bucket.retry_after_ms(tokens=amount)


def test_zero_rate_can_be_constructed_and_never_refills() -> None:
    clock = FakeClock(start_ms=0)
    bucket = TokenBucketLimiter(
        capacity=5, refill_rate_per_second=0, clock=clock
    )
    assert sum(bucket.allow() for _ in range(10)) == 5
    clock.advance_ms(1_000_000)
    assert bucket.allow() is False
    assert bucket.available_tokens() == pytest.approx(0.0, abs=1e-12)


def test_multithreaded_contention_allows_exactly_capacity() -> None:
    clock = FakeClock(start_ms=50_000)
    capacity = 60
    bucket = TokenBucketLimiter(
        capacity=capacity, refill_rate_per_second=1.0, clock=clock
    )
    thread_count = 8
    calls_per_thread = 200
    barrier = threading.Barrier(thread_count)

    def worker() -> int:
        barrier.wait(timeout=10)
        return sum(1 for _ in range(calls_per_thread) if bucket.allow())

    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        successes = list(executor.map(lambda _: worker(), range(thread_count)))

    assert sum(successes) == capacity
    assert bucket.available_tokens() == pytest.approx(0.0, abs=1e-12)
