from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator, TypeVar
from uuid import uuid4

from app.clock import Clock, SystemClock
from app.errors import IdempotencyConflictError, InvalidTaskStateError, TaskNotFoundError
from app.model import (
    ATTEMPT_STATUS_FOR_FAILURE,
    DEFAULT_MAX_ATTEMPTS,
    DEFAULT_PRIORITY,
    MAX_CREATE_MAX_ATTEMPTS,
    MAX_HANDLER_LENGTH,
    MAX_IDEMPOTENCY_KEY_LENGTH,
    MAX_NAME_LENGTH,
    MAX_PAYLOAD_BYTES,
    MAX_PRIORITY,
    MAX_WORKER_ID_LENGTH,
    MIN_MAX_ATTEMPTS,
    MIN_PRIORITY,
    Attempt,
    AttemptStatus,
    Claim,
    EnqueueResult,
    Event,
    FailureKind,
    Task,
    TaskStatus,
    canonical_json,
    compute_request_hash,
)

T = TypeVar("T")

_DEFAULT_MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"

_SCHEMA_MIGRATIONS_DDL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    applied_at_ms INTEGER NOT NULL
)
"""

CLAIM_SELECT_SQL = """
SELECT * FROM tasks
WHERE status IN ('pending', 'retrying')
  AND available_at_ms <= ?
  AND attempts_used < max_attempts
ORDER BY priority DESC, available_at_ms ASC, created_at_ms ASC, id ASC
LIMIT 1
"""

_ATTEMPT_CHECK_JOIN_SQL = """
SELECT t.status AS task_status,
       t.current_attempt_id AS current_attempt_id,
       t.attempts_used AS attempts_used,
       t.max_attempts AS max_attempts,
       t.available_at_ms AS task_available_at_ms,
       a.status AS attempt_status,
       a.attempt_no AS attempt_no
FROM tasks t
JOIN attempts a ON a.id = ? AND a.task_id = t.id
WHERE t.id = ?
"""


def _require_str(value: Any, field: str, *, max_len: int) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a string")
    if not value.strip():
        raise ValueError(f"{field} must not be blank")
    if len(value) > max_len:
        raise ValueError(f"{field} must be at most {max_len} characters")
    return value


def _require_int(
    value: Any,
    field: str,
    *,
    min_value: int,
    max_value: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an integer")
    if value < min_value:
        raise ValueError(f"{field} must be >= {min_value}")
    if max_value is not None and value > max_value:
        raise ValueError(f"{field} must be <= {max_value}")
    return value


def _is_sqlite_busy(exc: sqlite3.OperationalError) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    return code is not None and (code & 0xFF) == sqlite3.SQLITE_BUSY


def _iter_sql_statements(script: str) -> Iterator[str]:
    buffer = ""
    for line in script.splitlines(keepends=True):
        buffer += line
        if sqlite3.complete_statement(buffer):
            statement = buffer.strip()
            if statement:
                yield statement
            buffer = ""
    if buffer.strip():
        raise ValueError("migration script ends with an incomplete SQL statement")


def _row_to_task(row: sqlite3.Row) -> Task:
    return Task(
        id=row["id"],
        name=row["name"],
        handler=row["handler"],
        payload=json.loads(row["payload_json"]),
        priority=row["priority"],
        status=TaskStatus(row["status"]),
        max_attempts=row["max_attempts"],
        attempts_used=row["attempts_used"],
        idempotency_key=row["idempotency_key"],
        request_hash=row["request_hash"],
        available_at_ms=row["available_at_ms"],
        current_attempt_id=row["current_attempt_id"],
        created_at_ms=row["created_at_ms"],
        updated_at_ms=row["updated_at_ms"],
        finished_at_ms=row["finished_at_ms"],
    )


def _row_to_attempt(row: sqlite3.Row) -> Attempt:
    return Attempt(
        id=row["id"],
        task_id=row["task_id"],
        attempt_no=row["attempt_no"],
        worker_id=row["worker_id"],
        status=AttemptStatus(row["status"]),
        started_at_ms=row["started_at_ms"],
        finished_at_ms=row["finished_at_ms"],
        error_kind=FailureKind(row["error_kind"]) if row["error_kind"] is not None else None,
        error_message=row["error_message"],
    )


def _row_to_event(row: sqlite3.Row) -> Event:
    return Event(
        seq=row["seq"],
        task_id=row["task_id"],
        attempt_id=row["attempt_id"],
        event_type=row["event_type"],
        payload=json.loads(row["payload_json"]),
        created_at_ms=row["created_at_ms"],
    )


class TaskStore:
    """SQLite-backed task store with short-lived connections and no in-process claim lock."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        clock: Clock | None = None,
        busy_timeout_ms: int = 5000,
        max_busy_retries: int = 5,
        synchronous: str = "NORMAL",
        migrations_dir: str | Path | None = None,
    ) -> None:
        if str(db_path) == ":memory:":
            raise ValueError("use a file-backed SQLite database; ':memory:' hides file locking")
        self.db_path = Path(db_path)
        self.clock: Clock = clock if clock is not None else SystemClock()
        self.busy_timeout_ms = _require_int(busy_timeout_ms, "busy_timeout_ms", min_value=0)
        self.max_busy_retries = _require_int(max_busy_retries, "max_busy_retries", min_value=0)
        sync_value = synchronous.upper() if isinstance(synchronous, str) else synchronous
        if sync_value not in ("NORMAL", "FULL"):
            raise ValueError("synchronous must be 'NORMAL' or 'FULL'")
        self.synchronous: str = sync_value
        self.migrations_dir = (
            Path(migrations_dir) if migrations_dir is not None else _DEFAULT_MIGRATIONS_DIR
        )
        self.initialize()

    def initialize(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        migration_files = sorted(self.migrations_dir.glob("*.sql"))
        if not migration_files:
            raise FileNotFoundError(f"no SQL migrations found in {self.migrations_dir}")

        # Switch journal mode once in autocommit (persisted in DB header). Retry briefly on BUSY
        # in case several TaskStore constructors race to open a brand-new database file.
        for busy_attempt in range(self.max_busy_retries + 6):
            try:
                with self._connect() as conn:
                    mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
                    if str(mode).lower() != "wal":
                        raise RuntimeError(f"expected WAL journal mode, got {mode!r}")
                break
            except sqlite3.OperationalError as exc:
                if not _is_sqlite_busy(exc) or busy_attempt == self.max_busy_retries + 5:
                    raise
                time.sleep(0.005)

        def apply_pending(conn: sqlite3.Connection) -> None:
            conn.execute(_SCHEMA_MIGRATIONS_DDL)
            applied = {
                r["version"] for r in conn.execute("SELECT version FROM schema_migrations").fetchall()
            }
            for path in migration_files:
                version = path.stem
                if version in applied:
                    continue
                script = path.read_text(encoding="utf-8")
                for statement in _iter_sql_statements(script):
                    conn.execute(statement)
                conn.execute(
                    "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (?, ?)",
                    (version, self._now_ms()),
                )

        self._run_write(apply_pending)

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
        """Run fn(conn) inside BEGIN IMMEDIATE on a fresh connection.

        On SQLITE_BUSY beyond busy_timeout, the transaction is rolled back and the whole
        transaction body re-executes on a brand-new connection. Because INSERT attempt,
        budget increment, and event append are all inside that single transaction, a BUSY
        failure can never consume business attempt budget or leave a ghost attempt.
        """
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

    def _now_ms(self) -> int:
        value = self.clock.now_ms()
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError("clock.now_ms() must return an integer number of milliseconds")
        return value

    def _insert_event(
        self,
        conn: sqlite3.Connection,
        *,
        task_id: str,
        attempt_id: str | None,
        event_type: str,
        from_status: str | None,
        to_status: str,
        extra: dict[str, Any],
        created_at_ms: int,
    ) -> None:
        payload = {"from_status": from_status, "to_status": to_status, **extra}
        conn.execute(
            "INSERT INTO events (task_id, attempt_id, event_type, payload_json, created_at_ms) "
            "VALUES (?, ?, ?, ?, ?)",
            (task_id, attempt_id, event_type, canonical_json(payload), created_at_ms),
        )

    def create_task(
        self,
        *,
        idempotency_key: str,
        name: str,
        handler: str,
        payload: Any,
        priority: int = DEFAULT_PRIORITY,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        delay_ms: int = 0,
    ) -> EnqueueResult:
        key = _require_str(idempotency_key, "idempotency_key", max_len=MAX_IDEMPOTENCY_KEY_LENGTH)
        name_v = _require_str(name, "name", max_len=MAX_NAME_LENGTH)
        handler_v = _require_str(handler, "handler", max_len=MAX_HANDLER_LENGTH)
        priority_v = _require_int(priority, "priority", min_value=MIN_PRIORITY, max_value=MAX_PRIORITY)
        max_attempts_v = _require_int(
            max_attempts, "max_attempts", min_value=MIN_MAX_ATTEMPTS, max_value=MAX_CREATE_MAX_ATTEMPTS
        )
        delay_ms_v = _require_int(delay_ms, "delay_ms", min_value=0)
        payload_json = canonical_json(payload)
        if len(payload_json.encode("utf-8")) > MAX_PAYLOAD_BYTES:
            raise ValueError(f"payload JSON must not exceed {MAX_PAYLOAD_BYTES} bytes")
        request_hash = compute_request_hash(
            name=name_v,
            handler=handler_v,
            payload=payload,
            priority=priority_v,
            max_attempts=max_attempts_v,
            delay_ms=delay_ms_v,
        )

        def create(conn: sqlite3.Connection) -> EnqueueResult:
            now = self._now_ms()
            existing = conn.execute(
                "SELECT * FROM tasks WHERE idempotency_key = ?", (key,)
            ).fetchone()
            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise IdempotencyConflictError(key, existing["id"])
                return EnqueueResult(task=_row_to_task(existing), created=False)

            task_id = uuid4().hex
            available_at_ms = now + delay_ms_v
            conn.execute(
                """
                INSERT INTO tasks (
                    id, name, handler, payload_json, priority, status, max_attempts,
                    attempts_used, idempotency_key, request_hash, available_at_ms,
                    current_attempt_id, created_at_ms, updated_at_ms, finished_at_ms
                ) VALUES (?, ?, ?, ?, ?, 'pending', ?, 0, ?, ?, ?, NULL, ?, ?, NULL)
                """,
                (
                    task_id,
                    name_v,
                    handler_v,
                    payload_json,
                    priority_v,
                    max_attempts_v,
                    key,
                    request_hash,
                    available_at_ms,
                    now,
                    now,
                ),
            )
            self._insert_event(
                conn,
                task_id=task_id,
                attempt_id=None,
                event_type="task_created",
                from_status=None,
                to_status=TaskStatus.PENDING.value,
                extra={"priority": priority_v, "available_at_ms": available_at_ms},
                created_at_ms=now,
            )
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            return EnqueueResult(task=_row_to_task(row), created=True)

        try:
            return self._run_write(create)
        except sqlite3.IntegrityError as exc:
            # Defense in depth: if unique index on idempotency_key fires despite BEGIN IMMEDIATE,
            # adjudicate by the stored row and request_hash without masking other constraints.
            if "idempotency_key" not in str(exc):
                raise
            with self._connect() as conn:
                existing = conn.execute(
                    "SELECT * FROM tasks WHERE idempotency_key = ?", (key,)
                ).fetchone()
            if existing is None:
                raise
            if existing["request_hash"] != request_hash:
                raise IdempotencyConflictError(key, existing["id"]) from exc
            return EnqueueResult(task=_row_to_task(existing), created=False)

    def claim_task(self, worker_id: str) -> Claim | None:
        worker = _require_str(worker_id, "worker_id", max_len=MAX_WORKER_ID_LENGTH)

        def claim(conn: sqlite3.Connection) -> Claim | None:
            now = self._now_ms()
            row = conn.execute(CLAIM_SELECT_SQL, (now,)).fetchone()
            if row is None:
                return None

            task_id = row["id"]
            from_status = row["status"]
            old_used = row["attempts_used"]
            next_attempt_no = old_used + 1
            attempt_id = uuid4().hex

            conn.execute(
                """
                INSERT INTO attempts (id, task_id, attempt_no, worker_id, status, started_at_ms)
                VALUES (?, ?, ?, ?, 'running', ?)
                """,
                (attempt_id, task_id, next_attempt_no, worker, now),
            )
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'running', attempts_used = attempts_used + 1,
                    current_attempt_id = ?, updated_at_ms = ?
                WHERE id = ? AND status IN ('pending', 'retrying') AND attempts_used = ?
                """,
                (attempt_id, now, task_id, old_used),
            )
            if cur.rowcount != 1:
                raise RuntimeError("conditional claim invariant violated: expected 1 row updated")

            self._insert_event(
                conn,
                task_id=task_id,
                attempt_id=attempt_id,
                event_type="task_claimed",
                from_status=from_status,
                to_status=TaskStatus.RUNNING.value,
                extra={"attempt_no": next_attempt_no, "worker_id": worker},
                created_at_ms=now,
            )
            task_row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            attempt_row = conn.execute("SELECT * FROM attempts WHERE id = ?", (attempt_id,)).fetchone()
            return Claim(task=_row_to_task(task_row), attempt=_row_to_attempt(attempt_row))

        return self._run_write(claim)

    def _check_attempt_token(
        self, conn: sqlite3.Connection, task_id: str, attempt_id: str
    ) -> sqlite3.Row | None:
        row = conn.execute(_ATTEMPT_CHECK_JOIN_SQL, (attempt_id, task_id)).fetchone()
        if row is None:
            return None
        if (
            row["task_status"] != TaskStatus.RUNNING.value
            or row["current_attempt_id"] != attempt_id
            or row["attempt_status"] != AttemptStatus.RUNNING.value
        ):
            return None
        return row

    def complete_attempt(self, task_id: str, attempt_id: str) -> bool:
        if not isinstance(task_id, str) or not isinstance(attempt_id, str):
            raise TypeError("task_id and attempt_id must be strings")

        def complete(conn: sqlite3.Connection) -> bool:
            row = self._check_attempt_token(conn, task_id, attempt_id)
            if row is None:
                return False
            now = self._now_ms()
            cur_a = conn.execute(
                "UPDATE attempts SET status = 'succeeded', finished_at_ms = ? "
                "WHERE id = ? AND task_id = ? AND status = 'running'",
                (now, attempt_id, task_id),
            )
            cur_t = conn.execute(
                "UPDATE tasks SET status = 'succeeded', finished_at_ms = ?, updated_at_ms = ? "
                "WHERE id = ? AND status = 'running' AND current_attempt_id = ?",
                (now, now, task_id, attempt_id),
            )
            if cur_a.rowcount != 1 or cur_t.rowcount != 1:
                raise RuntimeError("conditional completion invariant violated")

            self._insert_event(
                conn,
                task_id=task_id,
                attempt_id=attempt_id,
                event_type="task_succeeded",
                from_status=TaskStatus.RUNNING.value,
                to_status=TaskStatus.SUCCEEDED.value,
                extra={"attempt_no": row["attempt_no"]},
                created_at_ms=now,
            )
            return True

        return self._run_write(complete)

    def fail_attempt(
        self,
        task_id: str,
        attempt_id: str,
        *,
        error_kind: str | FailureKind,
        error_message: str,
        retry_delay_ms: int = 0,
    ) -> bool:
        if not isinstance(task_id, str) or not isinstance(attempt_id, str):
            raise TypeError("task_id and attempt_id must be strings")
        if isinstance(error_kind, FailureKind):
            kind = error_kind
        elif isinstance(error_kind, str):
            try:
                kind = FailureKind(error_kind)
            except ValueError as exc:
                raise ValueError(f"unknown error_kind: {error_kind!r}") from exc
        else:
            raise TypeError("error_kind must be a FailureKind or string")
        message = _require_str(error_message, "error_message", max_len=100_000)
        delay_ms_v = _require_int(retry_delay_ms, "retry_delay_ms", min_value=0)

        def fail(conn: sqlite3.Connection) -> bool:
            row = self._check_attempt_token(conn, task_id, attempt_id)
            if row is None:
                return False

            now = self._now_ms()
            next_attempt_status = ATTEMPT_STATUS_FOR_FAILURE[kind]

            if kind == FailureKind.PERMANENT:
                next_task_status = TaskStatus.DEAD_LETTER
            elif row["attempts_used"] < row["max_attempts"]:
                next_task_status = TaskStatus.RETRYING
            else:
                next_task_status = TaskStatus.DEAD_LETTER

            if next_task_status == TaskStatus.RETRYING:
                next_available_ms = now + delay_ms_v
                finished_ms = None
                event_type = "task_retrying"
                extra: dict[str, Any] = {
                    "attempt_no": row["attempt_no"],
                    "error_kind": kind.value,
                    "error_message": message,
                    "retry_delay_ms": delay_ms_v,
                    "available_at_ms": next_available_ms,
                }
            else:
                next_available_ms = row["task_available_at_ms"]
                finished_ms = now
                event_type = "task_dead_letter"
                extra = {
                    "attempt_no": row["attempt_no"],
                    "error_kind": kind.value,
                    "error_message": message,
                }

            cur_a = conn.execute(
                """
                UPDATE attempts
                SET status = ?, finished_at_ms = ?, error_kind = ?, error_message = ?
                WHERE id = ? AND task_id = ? AND status = 'running'
                """,
                (next_attempt_status.value, now, kind.value, message, attempt_id, task_id),
            )
            cur_t = conn.execute(
                """
                UPDATE tasks
                SET status = ?, available_at_ms = ?, finished_at_ms = ?, updated_at_ms = ?
                WHERE id = ? AND status = 'running' AND current_attempt_id = ?
                """,
                (next_task_status.value, next_available_ms, finished_ms, now, task_id, attempt_id),
            )
            if cur_a.rowcount != 1 or cur_t.rowcount != 1:
                raise RuntimeError("conditional failure invariant violated")

            self._insert_event(
                conn,
                task_id=task_id,
                attempt_id=attempt_id,
                event_type=event_type,
                from_status=TaskStatus.RUNNING.value,
                to_status=next_task_status.value,
                extra=extra,
                created_at_ms=now,
            )
            return True

        return self._run_write(fail)

    def redrive_task(
        self,
        task_id: str,
        *,
        extra_attempts: int = 1,
        actor: str = "operator",
    ) -> Task:
        """人工重投死信任务：只允许 dead_letter -> pending，保留旧尝试并增加新预算。"""
        if not isinstance(task_id, str):
            raise TypeError("task_id must be a string")
        extra_v = _require_int(extra_attempts, "extra_attempts", min_value=1)
        actor_v = _require_str(actor, "actor", max_len=MAX_WORKER_ID_LENGTH)

        def redrive(conn: sqlite3.Connection) -> Task:
            now = self._now_ms()
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                raise TaskNotFoundError(task_id)
            from_status = row["status"]
            if from_status != TaskStatus.DEAD_LETTER.value:
                raise InvalidTaskStateError(task_id, TaskStatus(from_status), "redrive")

            new_max_attempts = row["max_attempts"] + extra_v
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'pending', max_attempts = ?, available_at_ms = ?,
                    finished_at_ms = NULL, updated_at_ms = ?
                WHERE id = ? AND status = 'dead_letter'
                """,
                (new_max_attempts, now, now, task_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("conditional redrive invariant violated: expected 1 row updated")

            self._insert_event(
                conn,
                task_id=task_id,
                attempt_id=None,
                event_type="task_redrive",
                from_status=TaskStatus.DEAD_LETTER.value,
                to_status=TaskStatus.PENDING.value,
                extra={
                    "actor": actor_v,
                    "extra_attempts": extra_v,
                    "new_max_attempts": new_max_attempts,
                },
                created_at_ms=now,
            )
            updated = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            return _row_to_task(updated)

        return self._run_write(redrive)

    def get_task(self, task_id: str) -> Task | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        return _row_to_task(row) if row is not None else None

    def get_task_by_idempotency_key(self, idempotency_key: str) -> Task | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM tasks WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
        return _row_to_task(row) if row is not None else None

    def list_attempts(self, task_id: str) -> list[Attempt]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM attempts WHERE task_id = ? ORDER BY attempt_no ASC", (task_id,)
            ).fetchall()
        return [_row_to_attempt(r) for r in rows]

    def list_events(self, after_seq: int = 0, limit: int = 1000) -> list[Event]:
        after = _require_int(after_seq, "after_seq", min_value=0)
        page_size = _require_int(limit, "limit", min_value=1, max_value=100_000)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM events WHERE seq > ? ORDER BY seq ASC LIMIT ?",
                (after, page_size),
            ).fetchall()
        return [_row_to_event(r) for r in rows]

    def list_tasks(
        self,
        *,
        status: str | TaskStatus | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> list[Task]:
        """有限分页列表：按 (created_at_ms ASC, id ASC) 稳定排序，cursor 格式为 `<created_at_ms>:<id>`。"""
        page_size = _require_int(limit, "limit", min_value=1, max_value=200)
        status_val: str | None = None
        if status is not None:
            if isinstance(status, TaskStatus):
                status_val = status.value
            elif isinstance(status, str):
                try:
                    status_val = TaskStatus(status).value
                except ValueError as exc:
                    raise ValueError(f"unknown task status filter: {status!r}") from exc
            else:
                raise TypeError("status must be a string or TaskStatus")

        cursor_created: int | None = None
        cursor_id: str | None = None
        if cursor is not None:
            if not isinstance(cursor, str) or ":" not in cursor:
                raise ValueError("cursor must be in format '<created_at_ms>:<id>'")
            left, right = cursor.split(":", 1)
            try:
                cursor_created = int(left)
            except ValueError as exc:
                raise ValueError("cursor created_at_ms must be an integer") from exc
            if not right:
                raise ValueError("cursor id must not be empty")
            cursor_id = right

        clauses: list[str] = []
        params: list[Any] = []
        if status_val is not None:
            clauses.append("status = ?")
            params.append(status_val)
        if cursor_created is not None and cursor_id is not None:
            clauses.append("(created_at_ms > ? OR (created_at_ms = ? AND id > ?))")
            params.extend([cursor_created, cursor_created, cursor_id])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(page_size)
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM tasks {where_sql} ORDER BY created_at_ms ASC, id ASC LIMIT ?",
                tuple(params),
            ).fetchall()
        return [_row_to_task(r) for r in rows]

    def get_stats(self) -> dict[str, Any]:
        """监控聚合统计：明确成功率口径、尝试计数、事件序号与成功任务延迟摘要（毫秒）。"""
        with self._connect() as conn:
            by_status = {
                r["status"]: int(r["cnt"])
                for r in conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status"
                ).fetchall()
            }
            t_row = conn.execute(
                """
                SELECT
                  COUNT(*) AS tasks_total,
                  COALESCE(SUM(CASE WHEN status = 'succeeded' THEN 1 ELSE 0 END), 0) AS succeeded,
                  COALESCE(SUM(CASE WHEN status = 'dead_letter' THEN 1 ELSE 0 END), 0) AS dead_letter
                FROM tasks
                """
            ).fetchone()
            a_row = conn.execute(
                """
                SELECT
                  COUNT(*) AS attempts_total,
                  COALESCE(SUM(CASE WHEN status = 'succeeded' THEN 1 ELSE 0 END), 0) AS attempts_succeeded,
                  COALESCE(SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0) AS attempts_running,
                  COALESCE(SUM(CASE WHEN status IN ('failed_retryable', 'failed_permanent', 'timed_out') THEN 1 ELSE 0 END), 0) AS attempts_failed,
                  AVG(CASE WHEN status = 'succeeded' THEN CAST(finished_at_ms - started_at_ms AS REAL) END) AS attempt_duration_avg_ms
                FROM attempts
                """
            ).fetchone()
            e_row = conn.execute(
                "SELECT COUNT(*) AS events_total, COALESCE(MAX(seq), 0) AS last_event_seq FROM events"
            ).fetchone()
            dur_row = conn.execute(
                "SELECT AVG(CAST(finished_at_ms - created_at_ms AS REAL)) AS avg_ms, "
                "MIN(CAST(finished_at_ms - created_at_ms AS INTEGER)) AS min_ms, "
                "MAX(CAST(finished_at_ms - created_at_ms AS INTEGER)) AS max_ms "
                "FROM tasks WHERE status = 'succeeded'"
            ).fetchone()

        statuses = {s.value: int(by_status.get(s.value, 0)) for s in TaskStatus}
        tasks_total = int(t_row["tasks_total"])
        succ = int(t_row["succeeded"])
        dl = int(t_row["dead_letter"])
        settled = succ + dl  # 已出成败结果的任务数（排除仍排队/执行中/重试中和主动取消的）

        return {
            "tasks_total": tasks_total,
            "tasks_by_status": statuses,
            "dead_letter_count": statuses["dead_letter"],
            "attempts_total": int(a_row["attempts_total"]),
            "attempts_succeeded": int(a_row["attempts_succeeded"]),
            "attempts_failed": int(a_row["attempts_failed"]),
            "attempts_running": int(a_row["attempts_running"]),
            "success_rate_settled": (succ / settled) if settled > 0 else None,
            "success_rate_definition": "succeeded / (succeeded + dead_letter); None when denominator is 0",
            "settled_tasks_count": settled,
            "attempt_duration_ms_avg": a_row["attempt_duration_avg_ms"],
            "task_duration_ms_summary": {
                "count": succ,
                "avg": dur_row["avg_ms"],
                "min": int(dur_row["min_ms"]) if dur_row["min_ms"] is not None else None,
                "max": int(dur_row["max_ms"]) if dur_row["max_ms"] is not None else None,
            },
            "events_total": int(e_row["events_total"]),
            "last_event_seq": int(e_row["last_event_seq"]),
        }

    def cancel_task(
        self,
        task_id: str,
        *,
        actor: str = "operator",
        reason: str | None = None,
    ) -> Task:
        """协作式取消（P3-04）：pending/retrying 立即取消；running 先标记任务取消并拒绝旧尝试迟到确认。

        终态（succeeded/dead_letter/cancelled）抛 InvalidTaskStateError；不存在抛 TaskNotFoundError。
        """
        if not isinstance(task_id, str):
            raise TypeError("task_id must be a string")
        actor_v = _require_str(actor, "actor", max_len=MAX_WORKER_ID_LENGTH)
        if reason is not None and not isinstance(reason, str):
            raise TypeError("reason must be a string or None")

        def cancel(conn: sqlite3.Connection) -> Task:
            now = self._now_ms()
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                raise TaskNotFoundError(task_id)
            from_status = row["status"]
            if from_status not in ("pending", "retrying", "running"):
                raise InvalidTaskStateError(task_id, TaskStatus(from_status), "cancel")

            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'cancelled', finished_at_ms = ?, updated_at_ms = ?
                WHERE id = ? AND status IN ('pending', 'retrying', 'running')
                """,
                (now, now, task_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("conditional cancel invariant violated: expected 1 row updated")

            extra: dict[str, Any] = {"actor": actor_v}
            if reason is not None and reason.strip():
                extra["reason"] = reason
            self._insert_event(
                conn,
                task_id=task_id,
                attempt_id=row["current_attempt_id"],
                event_type="task_cancelled",
                from_status=from_status,
                to_status=TaskStatus.CANCELLED.value,
                extra=extra,
                created_at_ms=now,
            )
            updated = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
            return _row_to_task(updated)

        return self._run_write(cancel)
