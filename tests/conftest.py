from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import pytest

from app.clock import FakeClock
from app.store import TaskStore

START_MS = 1_700_000_000_000


@pytest.fixture
def fake_clock() -> FakeClock:
    return FakeClock(START_MS)


@pytest.fixture
def store(tmp_path: Path, fake_clock: FakeClock) -> TaskStore:
    return TaskStore(tmp_path / "tasks.db", clock=fake_clock)


@contextmanager
def open_raw(db_path: str | Path, *, timeout: float = 5.0) -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(str(db_path), timeout=timeout, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        yield conn
    finally:
        conn.close()


def raw_scalar(db_path: str | Path, sql: str, params: tuple = ()):
    with open_raw(db_path) as conn:
        return conn.execute(sql, params).fetchone()[0]


def make_params(**overrides):
    params = {
        "idempotency_key": "key-1",
        "name": "demo-job",
        "handler": "builtin_ok",
        "payload": {"x": 1},
        "priority": 0,
        "max_attempts": 3,
        "delay_ms": 0,
    }
    params.update(overrides)
    return params


def bulk_enqueue(store: TaskStore, param_list: list[dict], workers: int = 16) -> None:
    """Fixture seeding via real create_task calls from a thread pool.

    Avoids paying ~29 ms of sequential last-connection WAL close/checkpoint per row on
    Windows during pure test-data setup (create_task itself is tested separately).
    """
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(lambda p: store.create_task(**p), param_list))
    assert all(r.created for r in results)
