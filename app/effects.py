"""受控幂等效果接收器（P2-04）。

语义（对齐计划 6.1、7.5 与不变量 6）：
1. 受控效果表 effects 上 `effect_key PRIMARY KEY` 与 `task_id UNIQUE` 物理保证：
   - 同一稳定效果键全局最多一行；
   - 一个逻辑任务最多一条受控效果。
2. 首次写入生效后，任何重试/人工重投对同一 `effect_key` 的重复写入都不会 UPDATE 覆盖，
   而是返回数据库中已提交的那一行（inserted=False）。即使第二次传入的 result 不同，
   也以“首次已生效的结果”为准，避免账面结果与真实世界已发生的外部效果不一致。
3. 效果写入在独立的短连接 `BEGIN IMMEDIATE` 事务中完成并立即提交，事务外不做慢操作；
   遇到 SQLite BUSY 由内部整事务回滚重试，绝不产生半行。
"""

from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Iterator, TypeVar

from app.errors import EffectConflictError
from app.model import MAX_PAYLOAD_BYTES, canonical_json
from app.store import TaskStore

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class EffectRecord:
    effect_key: str
    task_id: str
    result: Any
    created_at_ms: int


@dataclass(frozen=True, slots=True)
class EffectWriteResult:
    effect: EffectRecord
    inserted: bool  # True = 本次新建效果；False = 命中已有效果直接复用


def _require_str(value: Any, field: str, *, max_len: int) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a string")
    if not value.strip():
        raise ValueError(f"{field} must not be blank")
    if len(value) > max_len:
        raise ValueError(f"{field} must be at most {max_len} characters")
    return value


def _require_int(value: Any, field: str, *, min_value: int, max_value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an integer")
    if value < min_value or value > max_value:
        raise ValueError(f"{field} must be between {min_value} and {max_value}")
    return value


def _is_sqlite_busy(exc: sqlite3.OperationalError) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    return code is not None and (code & 0xFF) == sqlite3.SQLITE_BUSY


def _row_to_effect(row: sqlite3.Row) -> EffectRecord:
    return EffectRecord(
        effect_key=row["effect_key"],
        task_id=row["task_id"],
        result=json.loads(row["result_json"]),
        created_at_ms=row["created_at_ms"],
    )


class EffectSink:
    """受控幂等效果接收器（轻量对象，构造不开连接、不写库）。"""

    def __init__(self, store: TaskStore) -> None:
        self.store = store
        self.db_path = store.db_path
        self.clock = store.clock
        self.busy_timeout_ms = store.busy_timeout_ms
        self.max_busy_retries = store.max_busy_retries
        self.synchronous = store.synchronous

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=self.busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        try:
            conn.row_factory = sqlite3.Row
            conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute(f"PRAGMA synchronous = {self.synchronous}")
            yield conn
        finally:
            conn.close()

    def _run_write(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        attempt = 0
        while True:
            try:
                with self._connect() as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        result = fn(conn)
                        conn.commit()
                        return result
                    except BaseException:
                        if conn.in_transaction:
                            conn.rollback()
                        raise
            except sqlite3.OperationalError as exc:
                if not _is_sqlite_busy(exc) or attempt >= self.max_busy_retries:
                    raise
                attempt += 1
                time.sleep(min(0.002 * (2 ** (attempt - 1)), 0.05))

    def record_effect(self, *, effect_key: str, task_id: str, result: Any) -> EffectWriteResult:
        key = _require_str(effect_key, "effect_key", max_len=200)
        tid = _require_str(task_id, "task_id", max_len=128)
        result_json = canonical_json(result)  # 校验 JSON 合法性并拒绝 NaN/Infinity/set 等
        if len(result_json.encode("utf-8")) > MAX_PAYLOAD_BYTES:
            raise ValueError(f"effect result JSON must not exceed {MAX_PAYLOAD_BYTES} bytes")

        def write(conn: sqlite3.Connection) -> EffectWriteResult:
            now_ms = self.clock.now_ms()
            if isinstance(now_ms, bool) or not isinstance(now_ms, int):
                raise TypeError("clock.now_ms() must return an integer")

            existing = conn.execute(
                "SELECT * FROM effects WHERE effect_key = ?", (key,)
            ).fetchone()
            if existing is not None:
                if existing["task_id"] != tid:
                    raise EffectConflictError(key, existing["task_id"], tid)
                return EffectWriteResult(effect=_row_to_effect(existing), inserted=False)

            conn.execute(
                "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) "
                "VALUES (?, ?, ?, ?)",
                (key, tid, result_json, now_ms),
            )
            row = conn.execute("SELECT * FROM effects WHERE effect_key = ?", (key,)).fetchone()
            return EffectWriteResult(effect=_row_to_effect(row), inserted=True)

        try:
            return self._run_write(write)
        except sqlite3.IntegrityError:
            # 兜底：仅在确认是同一 task_id 的同一 effect_key 主键冲突时按幂等回放处理；
            # 外键失败（task_id 不存在）或 task_id UNIQUE 冲突一律原样抛出，绝不误吞。
            with self._connect() as conn:
                existing = conn.execute(
                    "SELECT * FROM effects WHERE effect_key = ?", (key,)
                ).fetchone()
            if existing is not None and existing["task_id"] == tid:
                return EffectWriteResult(effect=_row_to_effect(existing), inserted=False)
            raise

    def get_effect(self, effect_key: str) -> EffectRecord | None:
        key = _require_str(effect_key, "effect_key", max_len=200)
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM effects WHERE effect_key = ?", (key,)).fetchone()
        return _row_to_effect(row) if row is not None else None

    def get_effect_for_task(self, task_id: str) -> EffectRecord | None:
        tid = _require_str(task_id, "task_id", max_len=128)
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM effects WHERE task_id = ?", (tid,)).fetchone()
        return _row_to_effect(row) if row is not None else None

    def list_effects(self, *, limit: int = 1000) -> list[EffectRecord]:
        page_size = _require_int(limit, "limit", min_value=1, max_value=100_000)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM effects ORDER BY created_at_ms ASC, effect_key ASC LIMIT ?",
                (page_size,),
            ).fetchall()
        return [_row_to_effect(r) for r in rows]

    def count_effects(self) -> int:
        with self._connect() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM effects").fetchone()[0])
