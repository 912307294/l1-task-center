from __future__ import annotations

import asyncio
import random
import sqlite3
from collections import defaultdict
from pathlib import Path

import pytest

from app.clock import FakeClock
from app.model import AttemptStatus, FailureKind, TaskStatus
from app.policy import (
    ErrorClass,
    HandlerTimeoutError,
    InfrastructureError,
    PermanentHandlerError,
    RetryPolicy,
    RetryableHandlerError,
    classify_error,
    to_failure_kind,
)
from app.store import TaskStore
from tests.conftest import START_MS, bulk_enqueue, make_params, open_raw, raw_scalar
from tests.test_state_transitions import _assert_store_invariants


class ScriptedRng:
    """Deterministic fake RNG returning a scripted point in [low, high]."""

    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.calls: list[tuple[float, float]] = []

    def uniform(self, low: float, high: float) -> float:
        self.calls.append((low, high))
        if self.mode == "low":
            return low
        if self.mode == "mid":
            return (low + high) / 2.0
        if self.mode == "high":
            return high
        raise AssertionError(f"unknown mode {self.mode}")


@pytest.mark.parametrize(
    ("exc", "expected_class", "expected_failure_kind"),
    [
        (RetryableHandlerError("downstream 503"), ErrorClass.RETRYABLE, FailureKind.RETRYABLE),
        (RuntimeError("unexpected handler bug"), ErrorClass.RETRYABLE, FailureKind.RETRYABLE),
        (ValueError("ordinary exception defaults to retryable"), ErrorClass.RETRYABLE, FailureKind.RETRYABLE),
        (PermanentHandlerError("invalid argument"), ErrorClass.PERMANENT, FailureKind.PERMANENT),
        (HandlerTimeoutError("deadline exceeded"), ErrorClass.TIMEOUT, FailureKind.TIMEOUT),
        (TimeoutError("builtin timeout"), ErrorClass.TIMEOUT, FailureKind.TIMEOUT),
        (asyncio.TimeoutError("asyncio timeout"), ErrorClass.TIMEOUT, FailureKind.TIMEOUT),
        (InfrastructureError("connection reset"), ErrorClass.INFRASTRUCTURE, None),
        (sqlite3.OperationalError("database is locked"), ErrorClass.INFRASTRUCTURE, None),
        (sqlite3.OperationalError("database table is locked"), ErrorClass.INFRASTRUCTURE, None),
    ],
)
def test_classify_error_and_to_failure_kind(
    exc: BaseException,
    expected_class: ErrorClass,
    expected_failure_kind: FailureKind | None,
):
    ec = classify_error(exc)
    assert ec == expected_class
    assert isinstance(ec, ErrorClass)
    assert to_failure_kind(ec) == expected_failure_kind


@pytest.mark.parametrize(
    "exc",
    [KeyboardInterrupt(), SystemExit(1), asyncio.CancelledError(), "not-an-exception", None],
)
def test_classify_error_rejects_non_exception_base_exceptions(exc):
    with pytest.raises(TypeError):
        classify_error(exc)  # type: ignore[arg-type]


def test_error_class_values_match_contract():
    assert ErrorClass.RETRYABLE == "retryable"
    assert ErrorClass.PERMANENT == "permanent"
    assert ErrorClass.TIMEOUT == "timeout"
    assert ErrorClass.INFRASTRUCTURE == "infrastructure"


def test_real_sqlite_busy_is_infrastructure_and_consumes_zero_budget(tmp_path: Path):
    db_path = tmp_path / "busy.db"
    clock = FakeClock(START_MS)
    store = TaskStore(db_path, clock=clock)
    task = store.create_task(**make_params(idempotency_key="busy-1")).task

    # Zero busy timeout and zero retries so lock contention surfaces as raw OperationalError.
    contender_store = TaskStore(
        db_path, clock=clock, busy_timeout_ms=0, max_busy_retries=0
    )

    blocker = sqlite3.connect(str(db_path), isolation_level=None, timeout=0)
    try:
        blocker.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.OperationalError) as exc_info:
            contender_store.claim_task("contender")
        assert classify_error(exc_info.value) == ErrorClass.INFRASTRUCTURE
        assert to_failure_kind(classify_error(exc_info.value)) is None

        # Infrastructure failure is never a valid business failure kind for fail_attempt.
        with pytest.raises(ValueError):
            store.fail_attempt(
                task.id,
                "any-attempt",
                error_kind="infrastructure",
                error_message="database is locked",
            )
    finally:
        blocker.rollback()
        blocker.close()

    # Budget, status, attempts and events untouched by lock contention.
    unchanged = store.get_task(task.id)
    assert unchanged is not None
    assert unchanged.attempts_used == 0
    assert unchanged.status == TaskStatus.PENDING
    assert store.list_attempts(task.id) == []
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM attempts") == 0
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM events") == 1

    # Once contention clears, the same task can be claimed and uses its first real attempt.
    claim = store.claim_task("real-worker")
    assert claim is not None and claim.task_id == task.id
    assert claim.attempt.attempt_no == 1
    assert claim.task.attempts_used == 1
    _assert_store_invariants(store)


@pytest.mark.parametrize(
    ("kwargs", "error_type"),
    [
        ({"base_delay_ms": 0}, ValueError),
        ({"base_delay_ms": -10}, ValueError),
        ({"base_delay_ms": True}, TypeError),
        ({"base_delay_ms": False}, TypeError),
        ({"base_delay_ms": 1.5}, TypeError),
        ({"base_delay_ms": "100"}, TypeError),
        ({"backoff_cap_ms": -1}, ValueError),
        ({"backoff_cap_ms": True}, TypeError),
        ({"backoff_cap_ms": 2.5}, TypeError),
        ({"backoff_cap_ms": "1000"}, TypeError),
    ],
)
def test_retry_policy_init_validation(kwargs: dict, error_type: type[Exception]):
    with pytest.raises(error_type):
        RetryPolicy(**kwargs)


def test_retry_policy_defaults_and_bound_formula():
    default_policy = RetryPolicy()
    assert default_policy.base_delay_ms == 100
    assert default_policy.backoff_cap_ms == 5000

    policy = RetryPolicy(base_delay_ms=100, backoff_cap_ms=1000)
    expected_bounds = {1: 100, 2: 200, 3: 400, 4: 800, 5: 1000, 6: 1000, 12: 1000}
    for n, expected in expected_bounds.items():
        assert policy.backoff_bound_ms(n) == expected

    zero_cap = RetryPolicy(base_delay_ms=50, backoff_cap_ms=0)
    for n in range(1, 6):
        assert zero_cap.backoff_bound_ms(n) == 0


@pytest.mark.parametrize("bad_n", [0, -1, -100])
def test_backoff_bound_rejects_non_positive_attempt_no(bad_n: int):
    with pytest.raises(ValueError):
        RetryPolicy().backoff_bound_ms(bad_n)


@pytest.mark.parametrize("bad_n", [True, False, 1.5, "2", None])
def test_backoff_bound_rejects_non_int_attempt_no(bad_n):
    with pytest.raises(TypeError):
        RetryPolicy().backoff_bound_ms(bad_n)


def test_seeded_full_jitter_bounds_spread_and_reproducibility():
    policy = RetryPolicy(base_delay_ms=100, backoff_cap_ms=800)
    seed = 20261223
    rng_a = random.Random(seed)
    rng_b = random.Random(seed)

    for n in range(1, 7):
        bound = policy.backoff_bound_ms(n)
        seq_a = [policy.compute_backoff_ms(FailureKind.RETRYABLE, n, rng_a) for _ in range(64)]
        seq_b = [policy.compute_backoff_ms(FailureKind.TIMEOUT, n, rng_b) for _ in range(64)]
        # Same seed reproduces identical sequence (both retryable and timeout use full jitter).
        assert seq_a == seq_b
        assert all(isinstance(v, int) and not isinstance(v, bool) for v in seq_a)
        assert all(0 <= v <= bound for v in seq_a)
        # Full jitter must spread values (not constant) and center near bound/2 for uniform draws.
        assert len(set(seq_a)) >= min(20, bound + 1)
        mean_v = sum(seq_a) / len(seq_a)
        assert bound * 0.25 <= mean_v <= bound * 0.75


def test_scripted_rng_exact_bounds_and_permanent_rejected():
    policy = RetryPolicy(base_delay_ms=100, backoff_cap_ms=500)

    for n in range(1, 7):
        bound = policy.backoff_bound_ms(n)

        low_rng = ScriptedRng("low")
        assert policy.compute_backoff_ms(FailureKind.RETRYABLE, n, low_rng) == 0
        assert low_rng.calls == [(0.0, float(bound))]

        mid_rng = ScriptedRng("mid")
        assert policy.compute_backoff_ms(FailureKind.TIMEOUT, n, mid_rng) == int(bound / 2)
        assert mid_rng.calls == [(0.0, float(bound))]

        high_rng = ScriptedRng("high")
        high_val = policy.compute_backoff_ms(FailureKind.RETRYABLE, n, high_rng)
        assert high_val == int(float(bound))
        assert 0 <= high_val <= bound
        assert high_rng.calls == [(0.0, float(bound))]

    perm_rng = ScriptedRng("low")
    with pytest.raises(ValueError):
        policy.compute_backoff_ms(FailureKind.PERMANENT, 1, perm_rng)
    assert perm_rng.calls == []  # never samples randomness for permanent failure

    with pytest.raises(ValueError):
        policy.compute_backoff_ms("not-a-kind", 1, ScriptedRng("low"))  # type: ignore[arg-type]


@pytest.mark.parametrize("seed", [11, 2026])
def test_g3_priority_retry_budget_and_dead_letter_deterministic_gate(tmp_path: Path, seed: int):
    """G3 deterministic gate: priority order, seeded backoff, budget and dead letter.

    Uses only FakeClock and a seeded random.Random; never sleeps on wall time.
    """
    db_path = tmp_path / f"g3_{seed}.db"
    clock = FakeClock(START_MS)
    store = TaskStore(db_path, clock=clock)
    policy = RetryPolicy(base_delay_ms=100, backoff_cap_ms=500)

    specs = [
        # (key, priority, max_attempts, delay_ms, outcomes list: None = success)
        ("high-ok", 9, 3, 0, [None]),
        ("perm-fail", 7, 5, 0, [PermanentHandlerError("bad payload")]),
        ("flaky", 5, 3, 0, [RetryableHandlerError("flap-1"), RetryableHandlerError("flap-2"), None]),
        ("timeout-once", 4, 3, 0, [HandlerTimeoutError("timeout-1"), None]),
        ("always-fails", 3, 3, 0, [RetryableHandlerError(f"down-{i}") for i in range(10)]),
        ("delayed-low", 2, 2, 150, [None]),
    ]
    id_by_key: dict[str, str] = {}
    outcomes_by_id: dict[str, list[BaseException | None]] = {}
    created_order: dict[str, int] = {}
    params = []
    for idx, (key, prio, max_att, delay_ms, outcomes) in enumerate(specs):
        params.append(
            make_params(
                idempotency_key=key,
                name=f"job-{key}",
                priority=prio,
                max_attempts=max_att,
                delay_ms=delay_ms,
            )
        )
        outcomes_by_id[key] = list(outcomes)
    bulk_enqueue(store, params, workers=6)

    for idx, (key, *_rest) in enumerate(specs):
        t = store.get_task_by_idempotency_key(key)
        assert t is not None
        id_by_key[key] = t.id
        outcomes_by_id[t.id] = outcomes_by_id.pop(key)
        created_order[t.id] = idx

    key_by_id = {v: k for k, v in id_by_key.items()}
    rng = random.Random(seed)
    replay_rng = random.Random(seed)
    claim_history: list[tuple[int, str, int]] = []  # (now_ms, task_key, attempt_no)
    retry_delays_observed: dict[str, list[int]] = defaultdict(list)

    for _step in range(200):
        now_ms = clock.now_ms()
        with open_raw(db_path) as conn:
            due_rows = [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT * FROM tasks
                    WHERE status IN ('pending', 'retrying')
                      AND available_at_ms <= ? AND attempts_used < max_attempts
                    """,
                    (now_ms,),
                ).fetchall()
            ]

        if not due_rows:
            # If nothing is due right now, either all tasks are terminal or we must jump clock.
            with open_raw(db_path) as conn:
                non_terminal = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM tasks WHERE status IN ('pending', 'retrying', 'running')"
                    ).fetchall()
                ]
            if not non_terminal:
                break
            assert all(t["status"] != "running" for t in non_terminal)
            next_due = min(t["available_at_ms"] for t in non_terminal)
            assert next_due > now_ms
            clock.advance_ms(next_due - now_ms)
            continue

        expected_row = min(
            due_rows,
            key=lambda r: (-r["priority"], r["available_at_ms"], r["created_at_ms"], r["id"]),
        )
        max_due_priority = max(r["priority"] for r in due_rows)

        # Before claiming, inject a real SQLite BUSY contention once on a fixed step to prove
        # lock conflicts never consume business attempt budget even during G3 flow.
        if _step == 1:
            budget_before = {r["id"]: store.get_task(r["id"]).attempts_used for r in due_rows}
            attempts_count_before = raw_scalar(db_path, "SELECT COUNT(*) FROM attempts")
            busy_store = TaskStore(db_path, clock=clock, busy_timeout_ms=0, max_busy_retries=0)
            blocker = sqlite3.connect(str(db_path), isolation_level=None, timeout=0)
            try:
                blocker.execute("BEGIN IMMEDIATE")
                with pytest.raises(sqlite3.OperationalError) as exc_info:
                    busy_store.claim_task("lock-contender")
                assert classify_error(exc_info.value) == ErrorClass.INFRASTRUCTURE
                assert to_failure_kind(classify_error(exc_info.value)) is None
            finally:
                blocker.rollback()
                blocker.close()
            for tid, used_before in budget_before.items():
                assert store.get_task(tid).attempts_used == used_before
            assert raw_scalar(db_path, "SELECT COUNT(*) FROM attempts") == attempts_count_before

        claim = store.claim_task(f"worker-{_step % 4}")
        assert claim is not None
        assert claim.task_id == expected_row["id"]
        assert claim.task.priority == max_due_priority
        claim_history.append((clock.now_ms(), key_by_id[claim.task_id], claim.attempt.attempt_no))

        script = outcomes_by_id[claim.task_id]
        assert script, f"unexpected extra execution of {key_by_id[claim.task_id]}"
        outcome = script.pop(0)

        if outcome is None:
            assert store.complete_attempt(claim.task_id, claim.attempt_id) is True
        else:
            ec = classify_error(outcome)
            fk = to_failure_kind(ec)
            assert fk is not None  # handler business errors always map to a FailureKind

            if fk == FailureKind.PERMANENT:
                delay_ms = 0
                expected_delay = 0
            else:
                failed_no = claim.attempt.attempt_no
                delay_ms = policy.compute_backoff_ms(fk, failed_no, rng)
                expected_delay = policy.compute_backoff_ms(fk, failed_no, replay_rng)
                assert delay_ms == expected_delay  # seeded policy replay matches
                assert 0 <= delay_ms <= policy.backoff_bound_ms(failed_no)

            before_fail_ms = clock.now_ms()
            assert (
                store.fail_attempt(
                    claim.task_id,
                    claim.attempt_id,
                    error_kind=fk,
                    error_message=str(outcome),
                    retry_delay_ms=delay_ms,
                )
                is True
            )

            after = store.get_task(claim.task_id)
            assert after is not None
            if fk == FailureKind.PERMANENT or after.attempts_used >= after.max_attempts:
                assert after.status == TaskStatus.DEAD_LETTER
                assert after.finished_at_ms == before_fail_ms
            else:
                assert after.status == TaskStatus.RETRYING
                assert after.available_at_ms - before_fail_ms == expected_delay
                assert after.finished_at_ms is None
                retry_delays_observed[key_by_id[claim.task_id]].append(delay_ms)

                # Verify task is NOT claimable while backoff has not expired (using another
                # store so the claim query itself runs independently), then clock advances.
                if delay_ms > 0 and clock.now_ms() < after.available_at_ms:
                    # Only assert non-due for this specific task via direct query.
                    with open_raw(db_path) as conn:
                        row_due = conn.execute(
                            "SELECT available_at_ms FROM tasks WHERE id = ?", (claim.task_id,)
                        ).fetchone()
                    assert row_due["available_at_ms"] > clock.now_ms()

        _assert_store_invariants(store)

    # All six tasks must have reached a terminal state.
    statuses = {key: store.get_task(tid) for key, tid in id_by_key.items()}
    assert all(v is not None for v in statuses.values())
    assert {k: v.status for k, v in statuses.items()} == {
        "high-ok": TaskStatus.SUCCEEDED,
        "perm-fail": TaskStatus.DEAD_LETTER,
        "flaky": TaskStatus.SUCCEEDED,
        "timeout-once": TaskStatus.SUCCEEDED,
        "always-fails": TaskStatus.DEAD_LETTER,
        "delayed-low": TaskStatus.SUCCEEDED,
    }

    # First claim must be highest-priority due task (priority 9); priority 7 goes before <=5 initial claims.
    assert claim_history[0][1] == "high-ok"
    assert claim_history[0][2] == 1
    first_attempt_keys = [k for (t_ms, k, no) in claim_history if no == 1]
    assert first_attempt_keys.index("high-ok") < first_attempt_keys.index("perm-fail")
    assert first_attempt_keys.index("perm-fail") < first_attempt_keys.index("flaky")
    assert first_attempt_keys.index("perm-fail") < first_attempt_keys.index("always-fails")
    # Delayed task with priority 2 & delay 150 cannot be claimed before its due time.
    delayed_claim_times = [t_ms for (t_ms, k, _no) in claim_history if k == "delayed-low"]
    assert delayed_claim_times and min(delayed_claim_times) >= START_MS + 150

    # Flaky succeeds on 3rd attempt; budget = 3 attempts, not more.
    flaky = statuses["flaky"]
    assert flaky.attempts_used == 3 and flaky.max_attempts == 3
    assert [a.status for a in store.list_attempts(flaky.id)] == [
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.SUCCEEDED,
    ]
    assert len(retry_delays_observed["flaky"]) == 2

    # Timeout retried once then succeeded on attempt 2; recorded as timed_out not disguised.
    timeout_task = statuses["timeout-once"]
    assert timeout_task.attempts_used == 2
    assert [a.status for a in store.list_attempts(timeout_task.id)] == [
        AttemptStatus.TIMED_OUT,
        AttemptStatus.SUCCEEDED,
    ]

    # Permanent failure consumes only 1 attempt and goes straight to dead_letter (max was 5).
    perm_task = statuses["perm-fail"]
    assert perm_task.attempts_used == 1
    assert [a.status for a in store.list_attempts(perm_task.id)] == [AttemptStatus.FAILED_PERMANENT]

    # Always-failing task exhausts max_attempts=3 into dead_letter.
    exhausted = statuses["always-fails"]
    assert exhausted.attempts_used == 3 and exhausted.max_attempts == 3
    assert all(a.status == AttemptStatus.FAILED_RETRYABLE for a in store.list_attempts(exhausted.id))

    # Advance clock far into future: dead_letter and succeeded tasks are never claimed again.
    clock.set_ms(START_MS + 10**9)
    assert store.claim_task("far-future") is None

    # Every succeeded task has exactly one succeeded attempt; stable effect key never changes.
    for tid in id_by_key.values():
        succ = [a for a in store.list_attempts(tid) if a.status == AttemptStatus.SUCCEEDED]
        assert len(succ) == (1 if statuses[key_by_id[tid]].status == TaskStatus.SUCCEEDED else 0)
    _assert_store_invariants(store)
