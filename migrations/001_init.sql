CREATE TABLE tasks (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 100),
    handler TEXT NOT NULL CHECK (length(handler) BETWEEN 1 AND 100),
    payload_json TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0 CHECK (priority BETWEEN 0 AND 9),
    status TEXT NOT NULL CHECK (
        status IN ('pending', 'running', 'retrying', 'succeeded', 'dead_letter', 'cancelled')
    ),
    max_attempts INTEGER NOT NULL CHECK (max_attempts >= 1),
    attempts_used INTEGER NOT NULL DEFAULT 0
        CHECK (attempts_used >= 0 AND attempts_used <= max_attempts),
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 255),
    request_hash TEXT NOT NULL CHECK (length(request_hash) = 64),
    available_at_ms INTEGER NOT NULL,
    current_attempt_id TEXT REFERENCES attempts(id),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    finished_at_ms INTEGER,
    CHECK (
        (status IN ('pending', 'running', 'retrying') AND finished_at_ms IS NULL)
        OR (status IN ('succeeded', 'dead_letter', 'cancelled') AND finished_at_ms IS NOT NULL)
    ),
    CHECK (
        (attempts_used = 0 AND current_attempt_id IS NULL)
        OR (attempts_used > 0 AND current_attempt_id IS NOT NULL)
    )
);

CREATE UNIQUE INDEX ux_tasks_idempotency_key ON tasks(idempotency_key);

CREATE INDEX ix_tasks_claimable
    ON tasks(status, available_at_ms, priority DESC, created_at_ms, id);

CREATE INDEX ux_tasks_dead_letter
    ON tasks(updated_at_ms, id)
    WHERE status = 'dead_letter';

CREATE VIEW dead_letter_tasks AS
    SELECT * FROM tasks WHERE status = 'dead_letter';

CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    attempt_no INTEGER NOT NULL CHECK (attempt_no >= 1),
    worker_id TEXT NOT NULL CHECK (length(worker_id) BETWEEN 1 AND 128),
    status TEXT NOT NULL CHECK (
        status IN ('running', 'succeeded', 'failed_retryable', 'failed_permanent', 'timed_out')
    ),
    started_at_ms INTEGER NOT NULL,
    finished_at_ms INTEGER,
    error_kind TEXT CHECK (error_kind IN ('retryable', 'permanent', 'timeout')),
    error_message TEXT,
    UNIQUE (task_id, attempt_no),
    CHECK (
        (status = 'running' AND finished_at_ms IS NULL AND error_kind IS NULL AND error_message IS NULL)
        OR (status = 'succeeded' AND finished_at_ms IS NOT NULL AND error_kind IS NULL)
        OR (status = 'failed_retryable' AND finished_at_ms IS NOT NULL AND error_kind = 'retryable')
        OR (status = 'failed_permanent' AND finished_at_ms IS NOT NULL AND error_kind = 'permanent')
        OR (status = 'timed_out' AND finished_at_ms IS NOT NULL AND error_kind = 'timeout')
    )
);

CREATE UNIQUE INDEX ux_attempts_single_running_per_task
    ON attempts(task_id)
    WHERE status = 'running';

CREATE UNIQUE INDEX ux_attempts_single_success_per_task
    ON attempts(task_id)
    WHERE status = 'succeeded';

CREATE TABLE effects (
    effect_key TEXT PRIMARY KEY,
    task_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
    result_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    attempt_id TEXT REFERENCES attempts(id),
    event_type TEXT NOT NULL CHECK (length(event_type) > 0),
    payload_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX ix_events_task_id_seq ON events(task_id, seq);
