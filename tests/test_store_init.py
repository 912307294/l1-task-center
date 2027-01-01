from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pytest

from app.clock import FakeClock, SystemClock
from app.store import TaskStore
from tests.conftest import START_MS, make_params, open_raw, raw_scalar


def _valid_task_row(**overrides) -> dict:
    now = START_MS
    row = {
        "id": uuid4().hex,
        "name": "job",
        "handler": "builtin_ok",
        "payload_json": "{}",
        "priority": 0,
        "status": "pending",
        "max_attempts": 3,
        "attempts_used": 0,
        "idempotency_key": uuid4().hex,
        "request_hash": "a" * 64,
        "available_at_ms": now,
        "current_attempt_id": None,
        "created_at_ms": now,
        "updated_at_ms": now,
        "finished_at_ms": None,
    }
    row.update(overrides)
    return row


def _raw_insert_task(conn: sqlite3.Connection, **overrides) -> dict:
    row = _valid_task_row(**overrides)
    cols = ", ".join(row)
    placeholders = ", ".join(f":{k}" for k in row)
    conn.execute(f"INSERT INTO tasks ({cols}) VALUES ({placeholders})", row)
    return row


def test_database_lives_on_e_drive_and_uses_wal(tmp_path: Path, fake_clock: FakeClock):
    store = TaskStore(tmp_path / "wal.db", clock=fake_clock)
    assert store.db_path.resolve().drive.upper() == "E:"

    # WAL mode persists in the database header, so even a plain fresh connection sees it.
    plain = sqlite3.connect(str(store.db_path))
    try:
        assert plain.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    finally:
        plain.close()

    # Store's own short-lived connections must set busy_timeout, synchronous, foreign_keys.
    with store._connect() as conn:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert conn.execute("PRAGMA synchronous").fetchone()[0] == 1  # NORMAL by default
        assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"

    # Explicit FULL (fsync per commit) remains available as an opt-in setting.
    full_store = TaskStore(tmp_path / "full.db", clock=fake_clock, synchronous="FULL")
    with full_store._connect() as conn:
        assert conn.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL


def test_schema_tables_indexes_view_and_integrity(store: TaskStore):
    with open_raw(store.db_path) as conn:
        objects = {
            row["name"]: (row["type"], row["sql"])
            for row in conn.execute("SELECT name, type, sql FROM sqlite_master").fetchall()
        }

        for table in ("tasks", "attempts", "effects", "events", "schema_migrations"):
            assert table in objects and objects[table][0] == "table"

        assert objects["dead_letter_tasks"][0] == "view"
        assert "dead_letter" in objects["ux_tasks_dead_letter"][1]
        assert "WHERE status = 'dead_letter'" in objects["ux_tasks_dead_letter"][1]
        assert "ix_tasks_claimable" in objects
        assert "ux_tasks_idempotency_key" in objects
        assert "ux_attempts_single_running_per_task" in objects
        assert "ux_attempts_single_success_per_task" in objects

        # Explicit millisecond column types per plan section 6.1.
        task_cols = {r["name"]: r["type"] for r in conn.execute("PRAGMA table_info(tasks)")}
        for col in ("available_at_ms", "created_at_ms", "updated_at_ms", "finished_at_ms"):
            assert task_cols[col] == "INTEGER"

        attempt_cols = {r["name"]: r["type"] for r in conn.execute("PRAGMA table_info(attempts)")}
        for col in ("started_at_ms", "finished_at_ms"):
            assert attempt_cols[col] == "INTEGER"

        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_reopen_persists_state_and_migrations_idempotent(tmp_path: Path, fake_clock: FakeClock):
    db_path = tmp_path / "reopen.db"
    store1 = TaskStore(db_path, clock=fake_clock)
    first = store1.create_task(**make_params(idempotency_key="k1")).task
    store1.create_task(**make_params(idempotency_key="k2", delay_ms=500))
    fake_clock.advance_ms(25)
    claim = store1.claim_task("worker-A")
    assert claim is not None and claim.task.id == first.id

    store2 = TaskStore(db_path, clock=fake_clock)
    store2.initialize()
    store2.initialize()

    loaded = store2.get_task(first.id)
    assert loaded is not None
    assert loaded.status.value == "running"
    assert loaded.attempts_used == 1
    assert loaded.current_attempt_id == claim.attempt_id
    assert loaded.available_at_ms == START_MS

    attempts = store2.list_attempts(first.id)
    assert len(attempts) == 1
    assert attempts[0].id == claim.attempt_id
    assert attempts[0].started_at_ms == START_MS + 25

    events = store2.list_events(limit=100)
    assert [e.seq for e in events] == [1, 2, 3]
    assert [e.event_type for e in events] == ["task_created", "task_created", "task_claimed"]
    assert raw_scalar(db_path, "SELECT COUNT(*) FROM schema_migrations WHERE version = '001_init'") == 1


@pytest.mark.parametrize(
    "overrides",
    [
        {"priority": -1},
        {"priority": 10},
        {"max_attempts": 0},
        {"status": "not_a_state"},
        {"finished_at_ms": START_MS},  # pending cannot have finished_at_ms
        {"status": "succeeded"},  # succeeded requires finished_at_ms
        {"attempts_used": 1, "current_attempt_id": None},  # used>0 requires pointer
        {"status": "running", "attempts_used": 4, "current_attempt_id": "x"},  # used > max
    ],
)
def test_raw_insert_check_constraints_reject_invalid_tasks(store: TaskStore, overrides):
    with open_raw(store.db_path) as conn, pytest.raises(sqlite3.IntegrityError):
        _raw_insert_task(conn, **overrides)


def test_raw_unique_foreign_key_and_attempt_invariants(store: TaskStore, fake_clock: FakeClock):
    task = store.create_task(**make_params()).task

    with open_raw(store.db_path) as conn:
        # Duplicate idempotency_key blocked by DB index even on raw SQL.
        with pytest.raises(sqlite3.IntegrityError):
            _raw_insert_task(conn, idempotency_key="key-1")

        # Foreign key on attempts.task_id enforced.
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO attempts (id, task_id, attempt_no, worker_id, status, started_at_ms) "
                "VALUES ('ghost-attempt', 'missing-task', 1, 'w', 'running', 1)"
            )

    claim = store.claim_task("worker-1")
    assert claim is not None

    # Second running attempt for same task blocked by partial unique index.
    with open_raw(store.db_path) as conn, pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO attempts (id, task_id, attempt_no, worker_id, status, started_at_ms) "
            "VALUES (?, ?, 2, 'w2', 'running', ?)",
            (uuid4().hex, task.id, fake_clock.now_ms()),
        )

    # Wrong state shape on attempts (running with finished_at_ms) rejected by CHECK.
    with open_raw(store.db_path) as conn, pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO attempts (id, task_id, attempt_no, worker_id, status, started_at_ms, finished_at_ms) "
            "VALUES (?, ?, 2, 'w2', 'running', ?, ?)",
            (uuid4().hex, task.id, 1, 2),
        )

    assert store.complete_attempt(task.id, claim.attempt_id) is True

    # At most one succeeded attempt per logical task at DB level.
    with open_raw(store.db_path) as conn, pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO attempts (id, task_id, attempt_no, worker_id, status, started_at_ms, finished_at_ms) "
            "VALUES (?, ?, 2, 'w2', 'succeeded', ?, ?)",
            (uuid4().hex, task.id, 10, 20),
        )

    # Effects table enforces one row per effect_key and per task_id.
    with open_raw(store.db_path) as conn:
        conn.execute(
            "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) VALUES (?, ?, '{}', ?)",
            (task.stable_effect_key, task.id, fake_clock.now_ms()),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) VALUES (?, ?, '{}', ?)",
                (uuid4().hex, task.id, fake_clock.now_ms()),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) VALUES (?, ?, '{}', ?)",
                (task.stable_effect_key, task.id, fake_clock.now_ms()),
            )

    with open_raw(store.db_path) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_fake_clock_controls_millisecond_time_exactly(tmp_path: Path):
    clock = FakeClock(10_000)
    assert clock.now_ms() == 10_000
    assert clock.advance_ms(1) == 10_001
    assert clock.advance_ms(0) == 10_001
    with pytest.raises(ValueError):
        clock.advance_ms(-1)
    with pytest.raises(TypeError):
        clock.advance_ms(1.5)
    with pytest.raises(TypeError):
        clock.advance_ms(True)

    clock.set_ms(10_000)
    store = TaskStore(tmp_path / "clock.db", clock=clock)
    task = store.create_task(**make_params(delay_ms=250)).task
    assert isinstance(task.created_at_ms, int) and isinstance(task.available_at_ms, int)
    assert task.created_at_ms == 10_000
    assert task.available_at_ms == 10_250

    clock.advance_ms(249)
    assert store.claim_task("w") is None
    clock.advance_ms(1)
    claim = store.claim_task("w")
    assert claim is not None
    assert claim.attempt.started_at_ms == 10_250
    assert claim.task.updated_at_ms == 10_250

    clock.advance_ms(37)
    assert store.complete_attempt(task.id, claim.attempt_id) is True
    done = store.get_task(task.id)
    assert done is not None
    assert done.finished_at_ms == 10_287
    assert done.created_at_ms == 10_000
    assert store.list_attempts(task.id)[0].finished_at_ms == 10_287

    sys_now = SystemClock().now_ms()
    assert isinstance(sys_now, int) and sys_now > 1_600_000_000_000


def test_core_package_importable_without_web_framework():
    repo_root = Path(__file__).resolve().parents[1]
    code = (
        "import sys\n"
        "sys.modules['fastapi'] = None\n"
        "sys.modules['uvicorn'] = None\n"
        "sys.modules['starlette'] = None\n"
        "import app.store, app.model, app.clock, app.errors\n"
        "print('CORE_IMPORT_OK')\n"
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = str(repo_root)
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    assert "CORE_IMPORT_OK" in proc.stdout
