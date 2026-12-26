from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from app.clock import FakeClock
from app.errors import IdempotencyConflictError
from app.store import TaskStore
from tests.conftest import START_MS, make_params, open_raw, raw_scalar


def test_idempotency_key_required_in_signature(store: TaskStore):
    with pytest.raises(TypeError):
        store.create_task(name="a", handler="builtin_ok", payload={})  # type: ignore[call-arg]


def test_sequential_replay_returns_same_task_without_side_effects(store: TaskStore, fake_clock: FakeClock):
    p = make_params(idempotency_key="order-42", payload={"b": 2, "a": 1})
    first = store.create_task(**p)
    assert first.created is True
    assert first.task.status.value == "pending"
    assert first.task.attempts_used == 0
    assert first.task.created_at_ms == START_MS
    assert first.task.stable_effect_key == first.task.id

    fake_clock.advance_ms(5_000)
    second = store.create_task(**p)
    assert second.created is False
    assert second.task.id == first.task.id
    assert second.task.created_at_ms == START_MS
    assert second.task.updated_at_ms == START_MS
    assert second.task.available_at_ms == first.task.available_at_ms

    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM tasks") == 1
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"name": "other-job"},
        {"name": "demo-job "},  # whitespace difference is not silently merged
        {"handler": "builtin_flaky"},
        {"payload": {"x": 2}},
        {"priority": 7},
        {"max_attempts": 2},
        {"max_attempts": 5},
        {"delay_ms": 100},
    ],
)
def test_same_key_different_semantic_field_conflicts(store: TaskStore, changes):
    base = make_params()
    original = store.create_task(**base).task

    with pytest.raises(IdempotencyConflictError) as exc_info:
        store.create_task(**{**base, **changes})
    assert exc_info.value.idempotency_key == "key-1"
    assert exc_info.value.existing_task_id == original.id

    after = store.get_task(original.id)
    assert after == original  # no field, updated_at_ms, or state overwritten
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM tasks") == 1
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == 1


def test_canonical_json_key_order_matches_but_list_order_and_numbers_stay_distinct(store: TaskStore):
    a = store.create_task(
        **make_params(
            idempotency_key="canon",
            payload={"a": 1, "b": {"x": 2, "y": 3}, "list": [1, 2], "城市": "上海"},
        )
    )
    b = store.create_task(
        **make_params(
            idempotency_key="canon",
            payload={"城市": "上海", "list": [1, 2], "b": {"y": 3, "x": 2}, "a": 1},
        )
    )
    assert b.created is False and b.task.id == a.task.id

    with pytest.raises(IdempotencyConflictError):
        store.create_task(**make_params(idempotency_key="canon", payload={"a": 1, "b": {"x": 2, "y": 3}, "list": [2, 1], "城市": "上海"}))

    num_a = store.create_task(**make_params(idempotency_key="num", payload={"v": 1}))
    with pytest.raises(IdempotencyConflictError):
        store.create_task(**make_params(idempotency_key="num", payload={"v": 1.0}))
    assert num_a.created is True


def test_invalid_inputs_rejected_and_nothing_persisted(store: TaskStore):
    bad_cases = [
        {"idempotency_key": ""},
        {"idempotency_key": "   "},
        {"idempotency_key": None},
        {"idempotency_key": "k" * 256},
        {"name": ""},
        {"name": "   "},
        {"name": "n" * 101},
        {"handler": ""},
        {"handler": "h" * 101},
        {"priority": -1},
        {"priority": 10},
        {"priority": True},
        {"priority": 1.5},
        {"max_attempts": 0},
        {"max_attempts": 11},
        {"max_attempts": False},
        {"delay_ms": -1},
        {"delay_ms": 0.5},
        {"delay_ms": True},
        {"payload": {"nan": float("nan")}},
        {"payload": {"inf": float("inf")}},
        {"payload": {1: "non-string-key"}},
        {"payload": {"s": {1, 2}}},
        {"payload": {"blob": "x" * (16 * 1024)}},
    ]
    for overrides in bad_cases:
        with pytest.raises((ValueError, TypeError)):
            store.create_task(**make_params(**overrides))

    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM tasks") == 0
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == 0


@pytest.mark.parametrize("seed", [0, 1, 7, 42])
def test_concurrent_identical_creates_one_row_across_store_instances(
    tmp_path: Path, fake_clock: FakeClock, seed: int
):
    db_path = tmp_path / f"concurrent_{seed}.db"
    # Warm-up initialization so threads race on the same pre-existing schema, not on DDL.
    TaskStore(db_path, clock=fake_clock)

    n_threads = 32
    barrier = Barrier(n_threads)
    params = make_params(
        idempotency_key=f"race-{seed}",
        payload={"seed": seed, "nested": {"k": [1, 2, 3]}},
        priority=seed % 10,
    )

    def worker(i: int):
        # Independent TaskStore instances per thread: zero shared Python lock state.
        local_store = TaskStore(db_path, clock=fake_clock)
        barrier.wait(timeout=10)
        return local_store.create_task(**params)

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        results = list(pool.map(worker, range(n_threads)))

    assert sum(1 for r in results if r.created) == 1
    task_ids = {r.task.id for r in results}
    assert len(task_ids) == 1

    assert raw_scalar(db_path, "SELECT COUNT(*) FROM tasks") == 1
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM events WHERE event_type = 'task_created'") == 1
    assert raw_scalar(db_path, "SELECT COUNT(DISTINCT request_hash) FROM tasks") == 1


@pytest.mark.parametrize("seed", [0, 1, 2, 3])
def test_concurrent_conflicting_bodies_exactly_one_fingerprint_wins(
    tmp_path: Path, fake_clock: FakeClock, seed: int
):
    db_path = tmp_path / f"conflict_{seed}.db"
    TaskStore(db_path, clock=fake_clock)

    n_per_group = 16
    n_total = n_per_group * 2
    barrier = Barrier(n_total)
    body_a = make_params(
        idempotency_key="conflict-key",
        payload={"variant": "A", "v": seed},
        priority=1,
        max_attempts=3,
    )
    body_b = make_params(
        idempotency_key="conflict-key",
        payload={"variant": "B", "v": seed},
        priority=8,
        max_attempts=5,
    )
    inputs = [("A", body_a)] * n_per_group + [("B", body_b)] * n_per_group

    # Deterministic shuffle of input arrival labels without shared random state inside threads.
    import random

    random.Random(seed).shuffle(inputs)

    def worker(item):
        group, body = item
        local_store = TaskStore(db_path, clock=fake_clock)
        barrier.wait(timeout=10)
        try:
            return group, body, local_store.create_task(**body), None
        except IdempotencyConflictError as exc:
            return group, body, None, exc

    with ThreadPoolExecutor(max_workers=n_total) as pool:
        outcomes = list(pool.map(worker, inputs))

    successes = [o for o in outcomes if o[2] is not None]
    conflicts = [o for o in outcomes if o[3] is not None]

    assert len(successes) + len(conflicts) == n_total
    assert sum(1 for _, _, res, _ in successes if res.created) == 1

    winning_group = successes[0][0]
    expected_winning_count = n_per_group
    assert len(successes) == expected_winning_count
    assert {o[0] for o in successes} == {winning_group}
    assert {o[2].task.id for o in successes} == {successes[0][2].task.id}
    assert len(conflicts) == n_per_group

    winner_task = TaskStore(db_path, clock=fake_clock).get_task(successes[0][2].task.id)
    assert winner_task is not None
    expected_body = body_a if winning_group == "A" else body_b
    assert winner_task.priority == expected_body["priority"]
    assert winner_task.max_attempts == expected_body["max_attempts"]
    assert winner_task.payload == expected_body["payload"]

    for _, _, _, exc in conflicts:
        assert exc.existing_task_id == winner_task.id

    assert raw_scalar(db_path, "SELECT COUNT(*) FROM tasks") == 1
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM events") == 1
    with open_raw(db_path) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
