from __future__ import annotations

import asyncio
import random
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from app.clock import FakeClock
from app.model import AttemptStatus, TaskStatus
from app.store import CLAIM_SELECT_SQL, TaskStore
from tests.conftest import START_MS, bulk_enqueue, make_params, open_raw, raw_scalar


def test_claim_transitions_and_committed_visibility_before_return(store: TaskStore, fake_clock: FakeClock):
    task = store.create_task(**make_params()).task
    fake_clock.advance_ms(10)

    claim = store.claim_task("worker-1")
    assert claim is not None
    assert claim.task_id == task.id
    assert claim.task.status == TaskStatus.RUNNING
    assert claim.task.attempts_used == 1
    assert claim.task.current_attempt_id == claim.attempt_id
    assert claim.attempt.status == AttemptStatus.RUNNING
    assert claim.attempt.attempt_no == 1
    assert claim.attempt.worker_id == "worker-1"
    assert claim.attempt.started_at_ms == START_MS + 10
    assert claim.stable_effect_key == task.id

    # A separate SQLite connection immediately sees the committed claim.
    with open_raw(store.db_path) as conn:
        row = conn.execute("SELECT status, attempts_used, current_attempt_id FROM tasks WHERE id = ?", (task.id,)).fetchone()
        assert row["status"] == "running" and row["attempts_used"] == 1
        assert row["current_attempt_id"] == claim.attempt_id
        n_attempts = conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]
        assert n_attempts == 1

    assert store.claim_task("worker-2") is None
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events WHERE event_type = 'task_claimed'") == 1


def test_priority_due_time_and_fifo_order(store: TaskStore, fake_clock: FakeClock):
    a = store.create_task(**make_params(idempotency_key="a", priority=1, delay_ms=0)).task
    b = store.create_task(**make_params(idempotency_key="b", priority=9, delay_ms=500)).task
    fake_clock.advance_ms(5)
    c = store.create_task(**make_params(idempotency_key="c", priority=5, delay_ms=0)).task
    fake_clock.advance_ms(5)
    d = store.create_task(**make_params(idempotency_key="d", priority=5, delay_ms=0)).task

    claimed = []
    for _ in range(3):
        claim = store.claim_task("w")
        assert claim is not None
        claimed.append(claim.task.id)

    # b has highest priority (9) but is not due yet; c (5) before d (5) by FIFO created_at_ms; then a (1).
    assert claimed == [c.id, d.id, a.id]
    assert store.claim_task("w") is None
    assert store.get_task(b.id).attempts_used == 0

    fake_clock.advance_ms(489)  # total 499 ms since b's creation -> still not due
    assert store.claim_task("w") is None
    fake_clock.advance_ms(1)  # exactly 500 ms -> due
    claim_b = store.claim_task("w")
    assert claim_b is not None and claim_b.task.id == b.id
    assert store.claim_task("w") is None


def test_terminal_and_non_due_statuses_never_claimed(store: TaskStore, fake_clock: FakeClock):
    ok_task = store.create_task(**make_params(idempotency_key="ok", priority=9)).task
    fake_clock.advance_ms(1)
    dead_task = store.create_task(**make_params(idempotency_key="dead", priority=9, max_attempts=1)).task
    fake_clock.advance_ms(1)
    cancel_task = store.create_task(**make_params(idempotency_key="cancel", priority=9)).task

    ok_claim = store.claim_task("w")
    assert ok_claim and ok_claim.task.id == ok_task.id
    assert store.complete_attempt(ok_task.id, ok_claim.attempt_id) is True

    dead_claim = store.claim_task("w")
    assert dead_claim and dead_claim.task.id == dead_task.id
    assert store.fail_attempt(
        dead_task.id, dead_claim.attempt_id, error_kind="retryable", error_message="boom", retry_delay_ms=0
    ) is True
    assert store.get_task(dead_task.id).status == TaskStatus.DEAD_LETTER

    with open_raw(store.db_path) as conn:
        conn.execute(
            "UPDATE tasks SET status = 'cancelled', finished_at_ms = ?, updated_at_ms = ? WHERE id = ?",
            (fake_clock.now_ms(), fake_clock.now_ms(), cancel_task.id),
        )

    fake_clock.advance_ms(10_000)
    assert store.claim_task("w") is None


@pytest.mark.parametrize("seed", [0, 1, 7, 42])
def test_multi_connection_thread_claim_race_no_duplicates(tmp_path: Path, seed: int):
    db_path = tmp_path / f"claim_race_{seed}.db"
    clock = FakeClock(START_MS)
    setup_store = TaskStore(db_path, clock=clock)

    rng = random.Random(seed)
    n_due = 500
    n_future = 100
    seed_params = [
        make_params(
            idempotency_key=f"due-{i}",
            payload={"i": i, "kind": "due"},
            priority=rng.randint(0, 9),
        )
        for i in range(n_due)
    ] + [
        make_params(
            idempotency_key=f"future-{i}",
            payload={"i": n_due + i, "kind": "future"},
            priority=9,  # future high priority must still lose to due low priority
            delay_ms=60_000,
        )
        for i in range(n_future)
    ]
    bulk_enqueue(setup_store, seed_params)

    n_workers = 16
    barrier = Barrier(n_workers)

    def run_worker(worker_idx: int):
        # Each worker thread uses its own TaskStore instance and opens fresh short connections.
        local_store = TaskStore(db_path, clock=clock)
        barrier.wait(timeout=15)
        mine = []
        while True:
            claim = local_store.claim_task(f"w-{worker_idx}")
            if claim is None:
                break
            mine.append(claim)
        return mine

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        per_worker = list(pool.map(run_worker, range(n_workers)))

    all_claims = [c for group in per_worker for c in group]
    assert len(all_claims) == n_due
    assert len({c.task_id for c in all_claims}) == n_due
    assert len({c.attempt_id for c in all_claims}) == n_due
    assert {c.task.payload["kind"] for c in all_claims} == {"due"}

    # Per-worker sequential commit order must be non-increasing in priority (higher priority first).
    for group in per_worker:
        priorities = [c.task.priority for c in group]
        assert priorities == sorted(priorities, reverse=True)

    with open_raw(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM tasks WHERE status = 'running'").fetchone()[0] == n_due
        assert conn.execute("SELECT COUNT(*) FROM tasks WHERE status = 'pending'").fetchone()[0] == n_future
        assert conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0] == n_due
        assert conn.execute("SELECT COUNT(*) FROM attempts WHERE status = 'running'").fetchone()[0] == n_due
        assert conn.execute(
            "SELECT COUNT(*) FROM tasks t JOIN attempts a ON a.task_id = t.id "
            "WHERE t.current_attempt_id != a.id OR t.attempts_used != 1"
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM tasks t WHERE t.attempts_used != "
            "(SELECT COUNT(*) FROM attempts a WHERE a.task_id = t.id)"
        ).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM events WHERE event_type = 'task_claimed'").fetchone()[0] == n_due
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_single_task_sixty_four_way_race_one_winner(store: TaskStore):
    task = store.create_task(**make_params()).task
    n = 64
    barrier = Barrier(n)

    def race(i: int):
        barrier.wait(timeout=10)
        return store.claim_task(f"w-{i}")

    with ThreadPoolExecutor(max_workers=n) as pool:
        outcomes = list(pool.map(race, range(n)))

    winners = [c for c in outcomes if c is not None]
    assert len(winners) == 1
    assert winners[0].task_id == task.id
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM attempts") == 1
    assert raw_scalar(store.db_path, "SELECT attempts_used FROM tasks WHERE id = ?", (task.id,)) == 1


def test_asyncio_four_workers_claim_and_complete_via_to_thread(tmp_path: Path):
    async def scenario():
        db_path = tmp_path / "async_1000.db"
        clock = FakeClock(START_MS)
        store = TaskStore(db_path, clock=clock)
        seed_params = [
            make_params(idempotency_key=f"t-{i}", payload={"i": i}, priority=i % 10, max_attempts=1)
            for i in range(1_000)
        ]
        bulk_enqueue(store, seed_params)

        handled: list[str] = []

        async def worker_loop(worker_id: str):
            while True:
                claim = await asyncio.to_thread(store.claim_task, worker_id)
                if claim is None:
                    return
                # Handler work is outside any DB transaction and yields the event loop.
                await asyncio.sleep(0)
                handled.append(claim.task.id)
                ok = await asyncio.to_thread(store.complete_attempt, claim.task_id, claim.attempt_id)
                assert ok is True

        await asyncio.gather(*(worker_loop(f"async-w{i}") for i in range(4)))
        return handled

    handled = asyncio.run(scenario())
    assert len(handled) == 1_000
    assert len(set(handled)) == 1_000

    db_path = tmp_path / "async_1000.db"
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM tasks WHERE status = 'succeeded'") == 1_000
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM tasks WHERE status IN ('pending', 'running', 'retrying')") == 0
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM attempts WHERE status = 'succeeded'") == 1_000
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM attempts") == 1_000
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM events WHERE event_type = 'task_succeeded'") == 1_000


def test_external_begin_immediate_lock_is_respected_and_waits(tmp_path: Path, fake_clock: FakeClock):
    db_path = tmp_path / "external_lock.db"
    store = TaskStore(db_path, clock=fake_clock, busy_timeout_ms=3000)
    for i in range(20):
        store.create_task(**make_params(idempotency_key=f"k-{i}"))

    holder = sqlite3.connect(str(db_path), isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")

    def claim_all(worker_id: str):
        local = TaskStore(db_path, clock=fake_clock, busy_timeout_ms=3000)
        out = []
        while True:
            c = local.claim_task(worker_id)
            if c is None:
                break
            out.append(c)
        return out

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(claim_all, f"w-{i}") for i in range(4)]
        time.sleep(0.2)
        # All workers must still be blocked on the real SQLite writer lock (not bypassing it).
        assert not any(f.done() for f in futures)
        holder.commit()
        groups = [f.result(timeout=10) for f in futures]
    holder.close()
    all_claims = [c for g in groups for c in g]
    assert len(all_claims) == 20
    assert len({c.task_id for c in all_claims}) == 20


def test_busy_exhaustion_does_not_consume_budget_or_leave_ghost_attempt(tmp_path: Path, fake_clock: FakeClock):
    db_path = tmp_path / "busy.db"
    store = TaskStore(db_path, clock=fake_clock, busy_timeout_ms=30, max_busy_retries=2)
    task = store.create_task(**make_params(max_attempts=3)).task

    holder = sqlite3.connect(str(db_path), isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(sqlite3.OperationalError) as exc_info:
            store.claim_task("w1")
        assert (exc_info.value.sqlite_errorcode & 0xFF) == sqlite3.SQLITE_BUSY
    finally:
        holder.rollback()
        holder.close()

    # After BUSY failure (even while holder was active): zero attempts, zero budget used.
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM attempts") == 0
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM events WHERE event_type = 'task_claimed'") == 0
    current = store.get_task(task.id)
    assert current is not None
    assert current.status == TaskStatus.PENDING
    assert current.attempts_used == 0
    assert current.current_attempt_id is None

    # Once lock is free, the task can still be claimed with its full budget intact.
    claim = store.claim_task("w1")
    assert claim is not None
    assert claim.attempt.attempt_no == 1
    assert store.get_task(task.id).attempts_used == 1


def test_claim_transaction_rolls_back_without_ghost_attempt_on_internal_error(
    store: TaskStore, monkeypatch
):
    task = store.create_task(**make_params()).task

    def boom(*args, **kwargs):
        raise RuntimeError("injected failure after attempt insert")

    monkeypatch.setattr(store, "_insert_event", boom)
    with pytest.raises(RuntimeError, match="injected failure"):
        store.claim_task("w1")

    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM attempts") == 0
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == 1  # only task_created
    untouched = store.get_task(task.id)
    assert untouched is not None
    assert untouched.status == TaskStatus.PENDING
    assert untouched.attempts_used == 0
    assert untouched.current_attempt_id is None

    monkeypatch.undo()
    claim = store.claim_task("w1")
    assert claim is not None
    assert claim.attempt.attempt_no == 1


def test_claim_candidate_query_uses_claimable_index(store: TaskStore):
    with store._connect() as conn:
        plan = conn.execute(f"EXPLAIN QUERY PLAN {CLAIM_SELECT_SQL}", (START_MS,)).fetchall()
    details = " ".join(row[-1] for row in plan)
    assert "ix_tasks_claimable" in details, details
