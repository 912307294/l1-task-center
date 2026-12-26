class TaskCenterError(Exception):
    """Base exception for L1 Task Center domain errors."""


class IdempotencyConflictError(TaskCenterError):
    """Same idempotency key was reused with a different request fingerprint."""

    def __init__(self, idempotency_key: str, existing_task_id: str) -> None:
        self.idempotency_key = idempotency_key
        self.existing_task_id = existing_task_id
        super().__init__(
            f"idempotency key {idempotency_key!r} already belongs to task "
            f"{existing_task_id} with a different request body"
        )


class TaskNotFoundError(TaskCenterError):
    """Target task id does not exist."""

    def __init__(self, task_id: str) -> None:
        self.task_id = task_id
        super().__init__(f"task {task_id!r} does not exist")


class InvalidTaskStateError(TaskCenterError):
    """Operation is not allowed from the task's current persisted status."""

    def __init__(
        self,
        task_id: str,
        current_status: str,
        operation: str,
    ) -> None:
        self.task_id = task_id
        self.current_status = current_status
        self.operation = operation
        super().__init__(
            f"operation {operation!r} is not allowed for task {task_id!r} "
            f"in status {current_status!r}"
        )


class UnknownHandlerError(TaskCenterError):
    """Handler name is not registered in the handler registry."""

    def __init__(self, handler: str) -> None:
        self.handler = handler
        super().__init__(f"unknown handler: {handler!r}")


class EffectConflictError(TaskCenterError):
    """An effect key is already owned by a different task id."""

    def __init__(self, effect_key: str, existing_task_id: str, requested_task_id: str) -> None:
        self.effect_key = effect_key
        self.existing_task_id = existing_task_id
        self.requested_task_id = requested_task_id
        super().__init__(
            f"effect key {effect_key!r} already belongs to task {existing_task_id!r}, "
            f"cannot be written for task {requested_task_id!r}"
        )
