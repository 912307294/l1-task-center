from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

MIN_PRIORITY = 0
MAX_PRIORITY = 9
DEFAULT_PRIORITY = 0

MIN_MAX_ATTEMPTS = 1
MAX_CREATE_MAX_ATTEMPTS = 10
DEFAULT_MAX_ATTEMPTS = 3

MAX_NAME_LENGTH = 100
MAX_HANDLER_LENGTH = 100
MAX_IDEMPOTENCY_KEY_LENGTH = 255
MAX_WORKER_ID_LENGTH = 128
MAX_PAYLOAD_BYTES = 16 * 1024


class TaskStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    RETRYING = "retrying"
    SUCCEEDED = "succeeded"
    DEAD_LETTER = "dead_letter"
    CANCELLED = "cancelled"


CLAIMABLE_STATUSES: tuple[str, str] = (TaskStatus.PENDING.value, TaskStatus.RETRYING.value)
TERMINAL_TASK_STATUSES: frozenset[TaskStatus] = frozenset(
    {TaskStatus.SUCCEEDED, TaskStatus.DEAD_LETTER, TaskStatus.CANCELLED}
)


class AttemptStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED_RETRYABLE = "failed_retryable"
    FAILED_PERMANENT = "failed_permanent"
    TIMED_OUT = "timed_out"


class FailureKind(StrEnum):
    RETRYABLE = "retryable"
    PERMANENT = "permanent"
    TIMEOUT = "timeout"


ATTEMPT_STATUS_FOR_FAILURE: dict[FailureKind, AttemptStatus] = {
    FailureKind.RETRYABLE: AttemptStatus.FAILED_RETRYABLE,
    FailureKind.PERMANENT: AttemptStatus.FAILED_PERMANENT,
    FailureKind.TIMEOUT: AttemptStatus.TIMED_OUT,
}

# Per plan section 7.3: timeouts / unknown outcomes are retried like transient failures.
RETRYABLE_FAILURE_KINDS: frozenset[FailureKind] = frozenset(
    {FailureKind.RETRYABLE, FailureKind.TIMEOUT}
)


@dataclass(frozen=True, slots=True)
class Task:
    id: str
    name: str
    handler: str
    payload: Any
    priority: int
    status: TaskStatus
    max_attempts: int
    attempts_used: int
    idempotency_key: str
    request_hash: str
    available_at_ms: int
    current_attempt_id: str | None
    created_at_ms: int
    updated_at_ms: int
    finished_at_ms: int | None

    @property
    def stable_effect_key(self) -> str:
        """Stable effect key shared by every attempt and redrive of this task."""
        return self.id


@dataclass(frozen=True, slots=True)
class Attempt:
    id: str
    task_id: str
    attempt_no: int
    worker_id: str
    status: AttemptStatus
    started_at_ms: int
    finished_at_ms: int | None
    error_kind: FailureKind | None
    error_message: str | None


@dataclass(frozen=True, slots=True)
class Claim:
    task: Task
    attempt: Attempt

    @property
    def task_id(self) -> str:
        return self.task.id

    @property
    def attempt_id(self) -> str:
        return self.attempt.id

    @property
    def stable_effect_key(self) -> str:
        return self.task.stable_effect_key


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    task: Task
    created: bool


@dataclass(frozen=True, slots=True)
class Event:
    seq: int
    task_id: str
    attempt_id: str | None
    event_type: str
    payload: Any
    created_at_ms: int


def _validate_json_value(value: Any) -> None:
    if value is None or isinstance(value, (bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("payload numbers must be finite (no NaN or Infinity)")
        return
    if isinstance(value, str):
        return
    if isinstance(value, list):
        for item in value:
            _validate_json_value(item)
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("payload object keys must be strings")
            _validate_json_value(item)
        return
    raise TypeError(f"unsupported payload type for JSON: {type(value).__name__}")


def canonical_json(value: Any) -> str:
    _validate_json_value(value)
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def compute_request_hash(
    *,
    name: str,
    handler: str,
    payload: Any,
    priority: int,
    max_attempts: int,
    delay_ms: int,
) -> str:
    """SHA-256 fingerprint of the semantic fields of a create request.

    Only key order and insignificant JSON whitespace are normalized. String values
    (including name and handler) and number representations (1 vs 1.0) are preserved
    so two genuinely different inputs are never merged into one request.
    """
    document = {
        "name": name,
        "handler": handler,
        "payload": payload,
        "priority": priority,
        "max_attempts": max_attempts,
        "delay_ms": delay_ms,
    }
    encoded = canonical_json(document).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
