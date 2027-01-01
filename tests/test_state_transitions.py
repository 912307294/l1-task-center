from __future__ import annotations

import random
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

import pytest

from pathlib import Path

from app.clock import FakeClock
from app.errors import InvalidTaskStateError, TaskNotFoundError
from app.model import AttemptStatus, FailureKind, TaskStatus
from app.store import TaskStore
from tests.conftest import START_MS, make_params, open_raw, raw_scalar


def _assert_store_invariants(store: TaskStore) -> None:
    """Verify plan section 6.3 invariants directly against persisted tables and event chain."""
    with open_raw(store.db_path) as conn:
        tasks = {r["id"]: dict(r) for r in conn.execute("SELECT * FROM tasks").fetchall()}
        attempts = conn.execute("SELECT * FROM attempts ORDER BY task_id, attempt_no").fetchall()
        events = conn.execute("SELECT * FROM events ORDER BY seq").fetchall()

        by_task_attempts = defaultdict(list)
        for a in attempts:
            by_task_attempts[a["task_id"]].append(a)

        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []

        for task_id, t in tasks.items():
            t_attempts = by_task_attempts[task_id]
            # Invariant 2 & 5: attempts_used equals history count; numbering is 1..N contiguous.
            assert t["attempts_used"] == len(t_attempts)
            assert [a["attempt_no"] for a in t_attempts] == list(range(1, len(t_attempts) + 1))

            running = [a for a in t_attempts if a["status"] == "running"]
            succeeded = [a for a in t_attempts if a["status"] == "succeeded"]

            if t["status"] == TaskStatus.RUNNING.value:
                assert len(running) == 1
            elif t["status"] == TaskStatus.CANCELLED.value:
                # Cooperative cancel marks task first; in-flight attempt may still be running,
                # but its late confirmations are rejected by the token guard.
                assert len(running) <= 1
            else:
                assert len(running) == 0

            assert len(succeeded) <= 1
            if t["status"] == TaskStatus.SUCCEEDED.value:
                assert len(succeeded) == 1
            else:
                assert len(succeeded) == 0

            # Attempt token / current pointer consistency.
            if t["attempts_used"] == 0:
                assert t["current_attempt_id"] is None
            else:
                current = t_attempts[-1]
                assert t["current_attempt_id"] == current["id"]

            if t["status"] in ("succeeded", "dead_letter", "cancelled"):
                assert t["finished_at_ms"] is not None
            else:
                assert t["finished_at_ms"] is None

        # Every committed state transition has exactly one ordered, chain-consistent event.
        by_task_events = defaultdict(list)
        prev_seq = 0
        for e in events:
            assert e["seq"] > prev_seq
            prev_seq = e["seq"]
            by_task_events[e["task_id"]].append(e)

        for task_id, t in tasks.items():
            t_events = by_task_events[task_id]
            t_attempts = by_task_attempts[task_id]
            assert len(t_events) >= 1
            first = t_events[0]
            assert first["event_type"] == "task_created"
            assert first["attempt_id"] is None

            import json

            first_payload = json.loads(first["payload_json"])
            assert first_payload["from_status"] is None
            assert first_payload["to_status"] == "pending"
            expected_status = "pending"
            attempt_ids = {a["id"] for a in t_attempts}
            for e in t_events[1:]:
                payload = json.loads(e["payload_json"])
                assert payload["from_status"] == expected_status
                assert payload["to_status"] != expected_status
                if e["event_type"] == "task_redrive":
                    assert e["attempt_id"] is None
                elif e["event_type"] == "task_cancelled":
                    # 排队取消时无关联尝试（attempt_id 为 NULL）；运行中取消时记录当前尝试 id
                    assert e["attempt_id"] is None or e["attempt_id"] in attempt_ids
                else:
                    assert e["attempt_id"] is not None
                    assert e["attempt_id"] in attempt_ids
                expected_status = payload["to_status"]
            assert expected_status == t["status"]

        # Never more succeeded attempts than tasks (DB partial unique index also enforces this).
        total_succeeded_attempts = sum(
            1 for a in attempts if a["status"] == "succeeded"
        )
        assert total_succeeded_attempts == raw_count(conn, "SELECT COUNT(*) FROM attempts WHERE status = 'succeeded'")


def raw_count(conn, sql: str) -> int:
    return conn.execute(sql).fetchone()[0]


def test_complete_attempt_success_then_replay_rejected(store: TaskStore, fake_clock: FakeClock):
    task = store.create_task(**make_params()).task
    claim = store.claim_task("w1")
    assert claim is not None

    fake_clock.advance_ms(42)
    assert store.complete_attempt(task.id, claim.attempt_id) is True

    done = store.get_task(task.id)
    assert done.status == TaskStatus.SUCCEEDED
    assert done.finished_at_ms == START_MS + 42
    assert done.attempts_used == 1

    att = store.list_attempts(task.id)[0]
    assert att.status == AttemptStatus.SUCCEEDED
    assert att.finished_at_ms == START_MS + 42
    assert att.error_kind is None

    events_before = raw_scalar(store.db_path, "SELECT COUNT(*) FROM events")
    assert store.complete_attempt(task.id, claim.attempt_id) is False
    assert store.fail_attempt(task.id, claim.attempt_id, error_kind="permanent", error_message="late") is False
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == events_before
    assert store.get_task(task.id) == done
    _assert_store_invariants(store)


def test_retryable_failure_backoff_then_third_attempt_success(store: TaskStore, fake_clock: FakeClock):
    task = store.create_task(**make_params(max_attempts=3)).task
    seen_attempt_ids = []
    seen_effect_keys = []

    for attempt_number in (1, 2):
        claim = store.claim_task(f"w-{attempt_number}")
        assert claim is not None
        assert claim.attempt.attempt_no == attempt_number
        assert claim.task.attempts_used == attempt_number
        seen_attempt_ids.append(claim.attempt_id)
        seen_effect_keys.append(claim.stable_effect_key)

        ok = store.fail_attempt(
            task.id,
            claim.attempt_id,
            error_kind=FailureKind.RETRYABLE,
            error_message=f"transient-{attempt_number}",
            retry_delay_ms=200,
        )
        assert ok is True
        retrying = store.get_task(task.id)
        assert retrying.status == TaskStatus.RETRYING
        assert retrying.available_at_ms == fake_clock.now_ms() + 200
        assert retrying.finished_at_ms is None
        assert retrying.attempts_used == attempt_number  # waiting consumes no extra budget

        # Not claimable before backoff expires; budget not consumed by waiting.
        fake_clock.advance_ms(199)
        assert store.claim_task("early") is None
        fake_clock.advance_ms(1)

    third = store.claim_task("w-3")
    assert third is not None
    assert third.attempt.attempt_no == 3
    assert len(set(seen_attempt_ids + [third.attempt_id])) == 3  # distinct attempt tokens
    assert len(set(seen_effect_keys + [third.stable_effect_key])) == 1  # stable effect key

    assert store.complete_attempt(task.id, third.attempt_id) is True
    final = store.get_task(task.id)
    assert final.status == TaskStatus.SUCCEEDED
    assert final.attempts_used == 3
    assert [a.status for a in store.list_attempts(task.id)] == [
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.SUCCEEDED,
    ]
    assert [e.event_type for e in store.list_events(limit=100)] == [
        "task_created",
        "task_claimed",
        "task_retrying",
        "task_claimed",
        "task_retrying",
        "task_claimed",
        "task_succeeded",
    ]
    _assert_store_invariants(store)


def test_timeout_is_recorded_as_timed_out_and_retried(store: TaskStore):
    task = store.create_task(**make_params(max_attempts=2)).task
    claim = store.claim_task("w1")
    assert claim is not None
    assert store.fail_attempt(
        task.id, claim.attempt_id, error_kind="timeout", error_message="ack lost", retry_delay_ms=50
    ) is True

    att = store.list_attempts(task.id)[0]
    assert att.status == AttemptStatus.TIMED_OUT
    assert att.error_kind == FailureKind.TIMEOUT
    assert att.finished_at_ms is not None
    assert store.get_task(task.id).status == TaskStatus.RETRYING
    _assert_store_invariants(store)


def test_exhaustion_and_permanent_failure_enter_dead_letter_and_stop_claiming(
    store: TaskStore, fake_clock: FakeClock
):
    exhausted = store.create_task(**make_params(idempotency_key="exhaust", max_attempts=2)).task
    for expected_no in (1, 2):
        c = store.claim_task("w")
        assert c is not None and c.attempt.attempt_no == expected_no
        assert store.fail_attempt(
            exhausted.id, c.attempt_id, error_kind="retryable", error_message="still failing", retry_delay_ms=100
        ) is True
        fake_clock.advance_ms(100)

    dead = store.get_task(exhausted.id)
    assert dead.status == TaskStatus.DEAD_LETTER
    assert dead.attempts_used == 2
    assert dead.finished_at_ms is not None

    permanent = store.create_task(**make_params(idempotency_key="perm", max_attempts=5)).task
    c2 = store.claim_task("w")
    assert c2 is not None and c2.task.id == permanent.id
    assert store.fail_attempt(
        permanent.id, c2.attempt_id, error_kind="permanent", error_message="bad input", retry_delay_ms=999999
    ) is True
    p = store.get_task(permanent.id)
    assert p.status == TaskStatus.DEAD_LETTER
    assert p.attempts_used == 1  # remaining budget not consumed
    assert store.list_attempts(permanent.id)[0].status == AttemptStatus.FAILED_PERMANENT

    fake_clock.advance_ms(10_000_000)
    assert store.claim_task("w") is None  # neither dead_letter task can be claimed again

    # Late callbacks cannot overwrite dead_letter.
    for att in store.list_attempts(exhausted.id):
        assert store.complete_attempt(exhausted.id, att.id) is False
        assert store.fail_attempt(exhausted.id, att.id, error_kind="retryable", error_message="late") is False
    assert store.get_task(exhausted.id) == dead
    _assert_store_invariants(store)


def test_stale_old_attempt_and_wrong_task_id_rejected(store: TaskStore, fake_clock: FakeClock):
    t1 = store.create_task(**make_params(idempotency_key="t1")).task
    t2 = store.create_task(**make_params(idempotency_key="t2")).task
    c1 = store.claim_task("w1")
    c2 = store.claim_task("w2")
    assert c1 and c2
    assert {c1.task_id, c2.task_id} == {t1.id, t2.id}

    c1_old = c1 if c1.task_id == t1.id else c2
    t2_cur = c2 if c1.task_id == t1.id else c1

    # Attempt id belongs to t1, but passed with t2's task id -> must be rejected, neither touched.
    assert store.complete_attempt(t2_cur.task_id, c1_old.attempt_id) is False
    assert store.fail_attempt(t2_cur.task_id, c1_old.attempt_id, error_kind="permanent", error_message="x") is False
    assert store.get_task(t2_cur.task_id).status == TaskStatus.RUNNING

    # Fail c1_old retryable -> t1 enters retrying.
    assert store.fail_attempt(t1.id, c1_old.attempt_id, error_kind="retryable", error_message="fail1", retry_delay_ms=100) is True
    snapshot_retrying = store.get_task(t1.id)
    events_at_retry = raw_scalar(store.db_path, "SELECT COUNT(*) FROM events")

    # Late confirmation / failure for attempt 1 while task is retrying -> rejected.
    assert store.complete_attempt(t1.id, c1_old.attempt_id) is False
    assert store.fail_attempt(t1.id, c1_old.attempt_id, error_kind="permanent", error_message="late") is False
    assert store.get_task(t1.id) == snapshot_retrying
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == events_at_retry

    # Claim attempt 2 -> current_attempt_id changes; old attempt 1 stays stale.
    fake_clock.advance_ms(100)
    c1_new = store.claim_task("w-new")
    assert c1_new is not None and c1_new.attempt.attempt_no == 2
    assert store.complete_attempt(t1.id, c1_old.attempt_id) is False
    assert store.fail_attempt(t1.id, c1_old.attempt_id, error_kind="permanent", error_message="stale") is False
    assert store.get_task(t1.id).status == TaskStatus.RUNNING

    # Nonexistent ids rejected cleanly.
    assert store.complete_attempt("no-such-task", "no-such-attempt") is False
    assert store.fail_attempt(t1.id, "no-such-attempt", error_kind="retryable", error_message="x") is False

    _assert_store_invariants(store)


def test_cancelled_task_ignores_running_attempt_late_callbacks(store: TaskStore, fake_clock: FakeClock):
    task = store.create_task(**make_params()).task
    claim = store.claim_task("w1")
    assert claim is not None

    # Simulate cancellation write (operator cancel API polish is P3-04) before late handler return.
    with open_raw(store.db_path) as conn:
        conn.execute(
            "UPDATE tasks SET status = 'cancelled', finished_at_ms = ?, updated_at_ms = ? WHERE id = ?",
            (fake_clock.now_ms(), fake_clock.now_ms(), task.id),
        )
        conn.execute("INSERT INTO events (task_id, attempt_id, event_type, payload_json, created_at_ms) "
                     "VALUES (?, ?, 'task_cancelled', ?, ?)",
                     (task.id, claim.attempt_id, '{"from_status":"running","to_status":"cancelled"}', fake_clock.now_ms()))

    cancelled = store.get_task(task.id)
    assert store.complete_attempt(task.id, claim.attempt_id) is False
    assert store.fail_attempt(task.id, claim.attempt_id, error_kind="retryable", error_message="late") is False
    assert store.get_task(task.id) == cancelled
    assert store.claim_task("w2") is None
    _assert_store_invariants(store)


def test_concurrent_double_confirm_exactly_one_wins(store: TaskStore):
    task = store.create_task(**make_params()).task
    claim = store.claim_task("w1")
    assert claim is not None

    n = 24
    from threading import Barrier

    barrier = Barrier(n)

    def race(i: int) -> bool:
        barrier.wait(timeout=10)
        if i % 2 == 0:
            return store.complete_attempt(task.id, claim.attempt_id)
        return store.fail_attempt(task.id, claim.attempt_id, error_kind="retryable", error_message="race", retry_delay_ms=10)

    with ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(race, range(n)))

    assert sum(results) == 1
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM attempts") == 1
    # task_created + task_claimed + exactly one terminal/retry event
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == 3
    _assert_store_invariants(store)


@pytest.mark.parametrize("seed", [0, 1, 2, 3, 4])
def test_seeded_concurrent_state_operations_preserve_invariants(tmp_path: Path, seed: int):
    db_path = tmp_path / f"state_race_{seed}.db"
    clock = FakeClock(START_MS)
    store = TaskStore(db_path, clock=clock)
    rng = random.Random(seed)

    for i in range(25):
        store.create_task(
            **make_params(
                idempotency_key=f"s-{i}",
                priority=rng.randint(0, 9),
                max_attempts=rng.randint(1, 4),
            )
        )

    # Pool of remembered (task_id, attempt_id) tokens, including old/stale ones on purpose.
    known_tokens: list[tuple[str, str]] = []

    for _round in range(40):
        # Advance clock a little between rounds so retries with backoff become due.
        clock.advance_ms(rng.choice([0, 10, 50, 200]))
        # Pre-generate the entire operation batch in the main thread so the random sequence
        # is deterministic regardless of worker thread scheduling.
        batch = []
        for _ in range(40):
            op = rng.choice(["claim", "complete", "fail_retry", "fail_perm", "fail_timeout"])
            worker_id = f"w-{rng.randrange(10_000_000)}"
            retry_delay_ms = rng.choice([0, 10, 100])
            if op != "claim" and known_tokens and rng.random() < 0.85:
                tid, aid = rng.choice(known_tokens)
                kind = {
                    "complete": "complete",
                    "fail_retry": "retryable",
                    "fail_perm": "permanent",
                    "fail_timeout": "timeout",
                }[op]
                batch.append((kind, tid, aid, worker_id, retry_delay_ms))
            else:
                batch.append(("claim", None, None, worker_id, retry_delay_ms))

        def execute(item):
            kind, tid, aid, worker_id, retry_delay_ms = item
            local = TaskStore(db_path, clock=clock)
            if kind == "claim":
                c = local.claim_task(worker_id)
                if c is None:
                    return ("none", None, None)
                return ("claimed", (c.task_id, c.attempt_id), True)
            if kind == "complete":
                ok = local.complete_attempt(tid, aid)
                return ("done", None, ok)
            ok = local.fail_attempt(
                tid,
                aid,
                error_kind=kind,
                error_message=f"{kind} failure",
                retry_delay_ms=retry_delay_ms,
            )
            return ("failed", None, ok)

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(execute, batch))

        for kind, token, _ in results:
            if kind == "claimed" and token is not None:
                known_tokens.append(token)

        _assert_store_invariants(store)

    # Drain to a terminal resolution for every task with plenty of future clock.
    clock.set_ms(START_MS + 10**12)
    drain_store = TaskStore(db_path, clock=clock)
    while True:
        c = drain_store.claim_task("drain")
        if c is None:
            break
        assert drain_store.complete_attempt(c.task_id, c.attempt_id) is True

    _assert_store_invariants(store)
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM tasks WHERE status IN ('pending', 'running', 'retrying')") == 0
    statuses = {
        row[0]
        for row in [tuple(r) for r in _all_statuses(db_path)]
    }
    assert statuses <= {TaskStatus.SUCCEEDED.value, TaskStatus.DEAD_LETTER.value}


def _all_statuses(db_path):
    with open_raw(db_path) as conn:
        return conn.execute("SELECT status FROM tasks").fetchall()


def _drive_task_to_dead_letter(store: TaskStore, fake_clock: FakeClock, **overrides):
    params = make_params(max_attempts=2, **overrides)
    task = store.create_task(**params).task
    for expected_no in (1, 2):
        c = store.claim_task(f"worker-{expected_no}")
        assert c is not None and c.task_id == task.id and c.attempt.attempt_no == expected_no
        assert store.fail_attempt(
            task.id,
            c.attempt_id,
            error_kind="retryable",
            error_message=f"fail-{expected_no}",
            retry_delay_ms=50,
        ) is True
        if expected_no == 1:
            assert store.get_task(task.id).status == TaskStatus.RETRYING
            fake_clock.advance_ms(50)
    dead = store.get_task(task.id)
    assert dead is not None and dead.status == TaskStatus.DEAD_LETTER
    assert dead.attempts_used == 2 and dead.max_attempts == 2
    return dead


def test_redrive_dead_letter_preserves_history_adds_budget_and_succeeds(
    store: TaskStore, fake_clock: FakeClock, tmp_path: Path
):
    dead = _drive_task_to_dead_letter(store, fake_clock, idempotency_key="redrive-1")
    old_attempts = store.list_attempts(dead.id)
    assert len(old_attempts) == 2
    old_effect_key = dead.stable_effect_key

    # Dead letter is never claimable even far in the future before redrive.
    fake_clock.advance_ms(10_000)
    assert store.claim_task("nobody") is None

    fake_clock.advance_ms(123)
    t_redrive = fake_clock.now_ms()
    redriven = store.redrive_task(dead.id, extra_attempts=2, actor="alice")

    assert redriven.id == dead.id
    assert redriven.status == TaskStatus.PENDING
    assert redriven.max_attempts == 4  # 2 old budget + 2 extra budget
    assert redriven.attempts_used == 2  # attempts_used is NOT reset
    assert redriven.available_at_ms == t_redrive
    assert redriven.finished_at_ms is None
    assert redriven.updated_at_ms == t_redrive
    assert redriven.current_attempt_id == dead.current_attempt_id
    assert redriven.stable_effect_key == old_effect_key  # stable effect key unchanged

    # All old attempts rows and numbering are preserved verbatim immediately after redrive.
    assert store.list_attempts(dead.id) == old_attempts

    redrive_events = [e for e in store.list_events(limit=100) if e.event_type == "task_redrive"]
    assert len(redrive_events) == 1
    ev = redrive_events[0]
    assert ev.attempt_id is None
    assert ev.task_id == dead.id
    assert ev.created_at_ms == t_redrive
    assert ev.payload["from_status"] == "dead_letter"
    assert ev.payload["to_status"] == "pending"
    assert ev.payload["actor"] == "alice"
    assert ev.payload["extra_attempts"] == 2
    assert ev.payload["new_max_attempts"] == 4
    _assert_store_invariants(store)

    # Reopen from disk to confirm redrive is persisted, not just in-memory.
    reopened = TaskStore(store.db_path, clock=fake_clock)
    assert reopened.get_task(dead.id) == redriven

    # Next claim is attempt_no = 3 (continues sequence, does not reuse 1 or 2).
    c3 = store.claim_task("worker-3")
    assert c3 is not None and c3.task_id == dead.id
    assert c3.attempt.attempt_no == 3 and c3.task.attempts_used == 3
    assert c3.stable_effect_key == old_effect_key
    assert c3.attempt_id not in {a.id for a in old_attempts}

    # Late callbacks from pre-redrive attempts 1 and 2 are rejected while attempt 3 runs.
    for old_a in old_attempts:
        assert store.complete_attempt(dead.id, old_a.id) is False
        assert store.fail_attempt(dead.id, old_a.id, error_kind="permanent", error_message="late") is False
    assert [a for a in store.list_attempts(dead.id) if a.attempt_no <= 2] == old_attempts

    # Attempt 3 fails retryable: still has budget (3 < 4) -> retrying, not dead_letter.
    assert store.fail_attempt(
        dead.id, c3.attempt_id, error_kind="retryable", error_message="flap-again", retry_delay_ms=20
    ) is True
    assert store.get_task(dead.id).status == TaskStatus.RETRYING

    # Late callbacks from old attempts also rejected while task is retrying.
    for old_a in old_attempts:
        assert store.complete_attempt(dead.id, old_a.id) is False

    fake_clock.advance_ms(20)
    c4 = store.claim_task("worker-4")
    assert c4 is not None and c4.attempt.attempt_no == 4
    assert store.fail_attempt(
        dead.id, c4.attempt_id, error_kind="timeout", error_message="timeout-4", retry_delay_ms=20
    ) is True

    # Budget 4 exhausted again -> dead_letter, all 4 attempts preserved.
    dead2 = store.get_task(dead.id)
    assert dead2 is not None and dead2.status == TaskStatus.DEAD_LETTER
    assert dead2.attempts_used == 4 and dead2.max_attempts == 4

    # Second redrive uses default extra_attempts=1 and default actor="operator".
    t_redrive2 = fake_clock.now_ms() + 7
    fake_clock.set_ms(t_redrive2)
    redriven2 = store.redrive_task(dead.id)
    assert redriven2.max_attempts == 5 and redriven2.attempts_used == 4
    assert redriven2.status == TaskStatus.PENDING and redriven2.finished_at_ms is None

    c5 = store.claim_task("worker-5")
    assert c5 is not None and c5.attempt.attempt_no == 5 and c5.task.attempts_used == 5
    assert c5.stable_effect_key == old_effect_key
    assert store.complete_attempt(dead.id, c5.attempt_id) is True

    final = store.get_task(dead.id)
    assert final is not None
    assert final.status == TaskStatus.SUCCEEDED
    assert final.attempts_used == 5 and final.max_attempts == 5
    assert final.finished_at_ms == t_redrive2

    all_attempts = store.list_attempts(dead.id)
    assert [a.attempt_no for a in all_attempts] == [1, 2, 3, 4, 5]
    assert [a.status for a in all_attempts] == [
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.FAILED_RETRYABLE,
        AttemptStatus.TIMED_OUT,
        AttemptStatus.SUCCEEDED,
    ]
    assert sum(1 for a in all_attempts if a.status == AttemptStatus.SUCCEEDED) == 1

    # Old attempts 1-4 still cannot overwrite the final succeeded state.
    for a in all_attempts[:-1]:
        assert store.complete_attempt(dead.id, a.id) is False
        assert store.fail_attempt(dead.id, a.id, error_kind="retryable", error_message="late") is False

    events = store.list_events(limit=200)
    redrives = [e for e in events if e.event_type == "task_redrive"]
    assert len(redrives) == 2
    assert redrives[0].payload["actor"] == "alice"
    assert redrives[1].payload["actor"] == "operator"
    assert redrives[1].payload["extra_attempts"] == 1
    assert redrives[1].payload["new_max_attempts"] == 5
    assert [e.event_type for e in events] == [
        "task_created",
        "task_claimed",
        "task_retrying",
        "task_claimed",
        "task_dead_letter",
        "task_redrive",
        "task_claimed",
        "task_retrying",
        "task_claimed",
        "task_dead_letter",
        "task_redrive",
        "task_claimed",
        "task_succeeded",
    ]
    _assert_store_invariants(store)


def test_redrive_rejected_for_missing_and_non_dead_letter_states_without_writes(
    store: TaskStore, fake_clock: FakeClock
):
    events_before_all = store.list_events(limit=1000)
    with pytest.raises(TaskNotFoundError) as ei_missing:
        store.redrive_task("nonexistent-task-id", extra_attempts=1)
    assert ei_missing.value.task_id == "nonexistent-task-id"
    assert store.list_events(limit=1000) == events_before_all

    # pending
    t_pending = store.create_task(**make_params(idempotency_key="st-pending")).task

    # Use strictly descending priorities (8, 7, 6, 5) vs t_pending's priority 0 so each claim
    # deterministically targets the intended task regardless of UUID tie-breaking.
    # running
    t_running = store.create_task(**make_params(idempotency_key="st-running", priority=8)).task
    running_claim = store.claim_task("w-running")
    assert running_claim is not None and running_claim.task_id == t_running.id

    # retrying
    t_retry_high = store.create_task(**make_params(idempotency_key="st-retry-high", priority=7)).task
    c_retry = store.claim_task("w-retry")
    assert c_retry is not None and c_retry.task_id == t_retry_high.id
    assert store.fail_attempt(
        t_retry_high.id, c_retry.attempt_id, error_kind="retryable", error_message="retry", retry_delay_ms=500
    ) is True

    # succeeded
    t_succ = store.create_task(**make_params(idempotency_key="st-succ", priority=6)).task
    c_succ = store.claim_task("w-succ")
    assert c_succ is not None and c_succ.task_id == t_succ.id
    assert store.complete_attempt(t_succ.id, c_succ.attempt_id) is True

    # cancelled: claim a real attempt first, then simulate P3-04 running -> cancelled write
    # (mirrors test_cancelled_task_ignores_running_attempt_late_callbacks).
    t_cancel = store.create_task(**make_params(idempotency_key="st-cancel", priority=5)).task
    c_cancel = store.claim_task("w-cancel")
    assert c_cancel is not None and c_cancel.task_id == t_cancel.id
    with open_raw(store.db_path) as conn:
        conn.execute(
            "UPDATE tasks SET status = 'cancelled', finished_at_ms = ?, updated_at_ms = ? WHERE id = ?",
            (fake_clock.now_ms(), fake_clock.now_ms(), t_cancel.id),
        )
        conn.execute(
            "INSERT INTO events (task_id, attempt_id, event_type, payload_json, created_at_ms) "
            "VALUES (?, ?, 'task_cancelled', ?, ?)",
            (
                t_cancel.id,
                c_cancel.attempt_id,
                '{"from_status":"running","to_status":"cancelled"}',
                fake_clock.now_ms(),
            ),
        )

    cases = [
        (t_pending.id, TaskStatus.PENDING),
        (t_running.id, TaskStatus.RUNNING),
        (t_retry_high.id, TaskStatus.RETRYING),
        (t_succ.id, TaskStatus.SUCCEEDED),
        (t_cancel.id, TaskStatus.CANCELLED),
    ]
    snapshots = {
        tid: (store.get_task(tid), store.list_attempts(tid))
        for tid, _ in cases
    }
    all_events_before = store.list_events(limit=1000)

    for tid, status in cases:
        with pytest.raises(InvalidTaskStateError) as ei:
            store.redrive_task(tid, extra_attempts=3, actor="operator-1")
        assert ei.value.task_id == tid
        assert ei.value.current_status == status
        assert ei.value.operation == "redrive"

    # Every task and attempt row and the global event stream are completely unchanged.
    for tid, (snap_task, snap_attempts) in snapshots.items():
        assert store.get_task(tid) == snap_task
        assert store.list_attempts(tid) == snap_attempts
    assert store.list_events(limit=1000) == all_events_before

    # Running attempt's legitimate completion still succeeds (no stale locks/tx left open).
    assert store.complete_attempt(t_running.id, running_claim.attempt_id) is True
    _assert_store_invariants(store)


@pytest.mark.parametrize("bad_extra", [0, -1, True, False, 1.5, "2", None])
def test_redrive_invalid_extra_attempts_rejected_without_writes(
    store: TaskStore, fake_clock: FakeClock, bad_extra
):
    task = store.create_task(**make_params(max_attempts=1)).task
    c = store.claim_task("w")
    assert c is not None
    assert store.fail_attempt(task.id, c.attempt_id, error_kind="permanent", error_message="bad") is True

    before_task = store.get_task(task.id)
    before_attempts = store.list_attempts(task.id)
    before_events = store.list_events(limit=100)

    with pytest.raises((TypeError, ValueError)):
        store.redrive_task(task.id, extra_attempts=bad_extra)

    assert store.get_task(task.id) == before_task
    assert store.list_attempts(task.id) == before_attempts
    assert store.list_events(limit=100) == before_events


@pytest.mark.parametrize("bad_actor", ["", "   ", None, 123, True])
def test_redrive_invalid_actor_rejected_without_writes(
    store: TaskStore, fake_clock: FakeClock, bad_actor
):
    task = store.create_task(**make_params(max_attempts=1)).task
    c = store.claim_task("w")
    assert c is not None
    assert store.fail_attempt(task.id, c.attempt_id, error_kind="permanent", error_message="bad") is True

    before_task = store.get_task(task.id)
    before_events = store.list_events(limit=100)

    with pytest.raises((TypeError, ValueError)):
        store.redrive_task(task.id, extra_attempts=1, actor=bad_actor)

    assert store.get_task(task.id) == before_task
    assert store.list_events(limit=100) == before_events


def test_concurrent_redrive_dead_letter_exactly_one_wins(
    store: TaskStore, fake_clock: FakeClock, tmp_path: Path
):
    from threading import Barrier

    dead = _drive_task_to_dead_letter(store, fake_clock, idempotency_key="redrive-race")
    old_attempts = store.list_attempts(dead.id)
    events_before = raw_scalar(store.db_path, "SELECT COUNT(*) FROM events")

    n = 8
    barrier = Barrier(n)
    db_path = tmp_path / "tasks.db"

    def race(i: int) -> str:
        local_store = TaskStore(db_path, clock=fake_clock)
        barrier.wait(timeout=10)
        try:
            local_store.redrive_task(dead.id, extra_attempts=1, actor=f"op-{i}")
            return "ok"
        except InvalidTaskStateError:
            return "rejected"

    with ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(race, range(n)))

    assert results.count("ok") == 1
    assert results.count("rejected") == n - 1

    after = store.get_task(dead.id)
    assert after is not None
    assert after.status == TaskStatus.PENDING
    assert after.max_attempts == dead.max_attempts + 1  # only ONE budget increment applied
    assert after.attempts_used == dead.attempts_used
    assert store.list_attempts(dead.id) == old_attempts
    assert raw_scalar(store.db_path, "SELECT COUNT(*) FROM events") == events_before + 1
    _assert_store_invariants(store)
