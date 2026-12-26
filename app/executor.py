"""asyncio Worker 池、超时与确认流程（P2-03）。

核心纪律（对齐计划 7.2/7.3/7.4 与契约）：
1. 所有同步 SQLite 存储操作（claim_task / complete_attempt / fail_attempt）一律通过
   `await asyncio.to_thread(...)` 在短连接线程里执行，不直接阻塞事件循环。
2. Handler 只在领取事务提交成功之后才执行；Handler 运行期间不开启、不持有任何数据库事务。
3. 每个任务每次尝试有独立超时上限（asyncio.wait_for 自动取消超时协程），超时按 TIMEOUT 记录为
   timed_out 失败尝试（不伪装成功，结果未知按可重试处理）。
4. 失败先经 app.policy.classify_error 分类，再按 RetryPolicy 计算 full jitter 退避，调用 fail_attempt。
5. 完成/失败确认返回 False（状态已变、旧凭条迟到、外部已取消等）绝不强行覆盖，只计 stale_ignored。
6. 领取阶段遇到基础设施 BUSY / OperationalError：不调用 fail_attempt、不消耗任何业务预算，
   记录 infra_errors 后由 Worker 稍后重新领取。
"""

from __future__ import annotations

import asyncio
import inspect
import random
import sqlite3
from dataclasses import dataclass

from app.handlers import AsyncHandler, HandlerContext, HandlerRegistry
from app.model import MAX_WORKER_ID_LENGTH, AttemptStatus, Claim, FailureKind, TaskStatus
from app.policy import (
    ErrorClass,
    InfrastructureError,
    PermanentHandlerError,
    RandomSource,
    RetryPolicy,
    classify_error,
    to_failure_kind,
)
from app.store import TaskStore


@dataclass(slots=True)
class ExecutorStats:
    """执行器统计（每次 run_until_idle 开始时重置为本轮统计）。"""

    claimed: int = 0  # 成功领取并准备交给 Handler 的次数
    succeeded: int = 0  # complete_attempt 条件写成功生效的次数
    failed: int = 0  # fail_attempt 条件写成功生效的次数（含 retrying 与 dead_letter）
    timeouts: int = 0  # Handler 超时或自报超时（ErrorClass.TIMEOUT）的次数
    stale_ignored: int = 0  # 确认/失败回调被条件写拒绝（返回 False）而忽略的次数
    infra_errors: int = 0  # 领取/确认 BUSY 或 Handler 内基础设施异常的次数
    unknown_handlers: int = 0  # 领到未注册 Handler 名称的任务次数


def _require_int(value: object, field: str, *, min_value: int, max_value: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an integer")
    if value < min_value:
        raise ValueError(f"{field} must be >= {min_value}")
    if max_value is not None and value > max_value:
        raise ValueError(f"{field} must be <= {max_value}")
    return value


class WorkerPool:
    """单进程内 N 个 asyncio Worker 协程组成的执行池（默认 4 个）。"""

    def __init__(
        self,
        store: TaskStore,
        registry: HandlerRegistry,
        *,
        worker_count: int = 4,
        retry_policy: RetryPolicy | None = None,
        rng: RandomSource | None = None,
        handler_timeout_ms: int = 30_000,
        poll_interval_ms: int = 50,
        worker_id_prefix: str = "worker",
    ) -> None:
        self.worker_count = _require_int(worker_count, "worker_count", min_value=1, max_value=64)
        self.handler_timeout_ms = _require_int(handler_timeout_ms, "handler_timeout_ms", min_value=1)
        self.poll_interval_ms = _require_int(poll_interval_ms, "poll_interval_ms", min_value=1)
        if not isinstance(worker_id_prefix, str):
            raise TypeError("worker_id_prefix must be a string")
        if not worker_id_prefix.strip() or len(worker_id_prefix) > 100:
            raise ValueError("worker_id_prefix must be non-blank and at most 100 characters")

        self.store = store
        self.registry = registry
        self.retry_policy = retry_policy if retry_policy is not None else RetryPolicy()
        self.rng: RandomSource = rng if rng is not None else random.Random()
        self.worker_id_prefix = worker_id_prefix
        self.stats = ExecutorStats()

    async def _invoke_handler(self, handler: AsyncHandler, ctx: HandlerContext):
        result = handler(ctx)
        if not inspect.isawaitable(result):
            raise PermanentHandlerError(
                f"handler {ctx.handler!r} must be an async function returning an awaitable"
            )
        return await result

    async def _execute_claim(self, claim: Claim, worker_id: str) -> str:
        ctx = HandlerContext(
            task_id=claim.task_id,
            attempt_id=claim.attempt_id,
            attempt_no=claim.attempt.attempt_no,
            name=claim.task.name,
            handler=claim.task.handler,
            payload=claim.task.payload,
            worker_id=worker_id,
            stable_effect_key=claim.stable_effect_key,
            store=self.store,
        )

        fk: FailureKind | None = None
        message = ""

        try:
            handler = self.registry.resolve(claim.task.handler)
        except Exception as resolve_exc:
            # 未注册的 Handler 属于不可恢复配置错误：直接永久失败进死信，不浪费剩余预算、不卡死 Worker
            self.stats.unknown_handlers += 1
            fk = FailureKind.PERMANENT
            message = f"unknown handler {claim.task.handler!r}: {resolve_exc}"[:2000]
        else:
            try:
                await asyncio.wait_for(
                    self._invoke_handler(handler, ctx),
                    timeout=self.handler_timeout_ms / 1000.0,
                )
            except asyncio.CancelledError:
                # 执行池自身被取消（如停机/超时保护）时不吞取消信号
                raise
            except Exception as exc:
                ec = classify_error(exc)
                if ec == ErrorClass.TIMEOUT:
                    self.stats.timeouts += 1
                raw_msg = str(exc).strip() or type(exc).__name__
                message = f"{type(exc).__name__}: {raw_msg}"[:2000]
                mapped = to_failure_kind(ec)
                if mapped is None:
                    # Handler 已领取执行但内部抛基础设施异常：结果未知，按 TIMEOUT 释放为可重试，
                    # 避免任务永远卡在 running（同时绝不把 "infrastructure" 传给 fail_attempt）。
                    self.stats.infra_errors += 1
                    mapped = FailureKind.TIMEOUT
                    message = f"infrastructure error during handler (recorded as timeout): {message}"[:2000]
                fk = mapped
            else:
                ok = await self._complete_with_retry(claim.task_id, claim.attempt_id)
                if ok is None:
                    return "infra"
                if ok:
                    self.stats.succeeded += 1
                    return "succeeded"
                self.stats.stale_ignored += 1
                return "stale"

        # 失败处理路径：按策略计算退避（PERMANENT 不退避直接死信）
        assert fk is not None
        retry_delay_ms = (
            0 if fk == FailureKind.PERMANENT
            else self.retry_policy.compute_backoff_ms(fk, claim.attempt.attempt_no, self.rng)
        )
        ok = await self._fail_with_retry(
            claim.task_id,
            claim.attempt_id,
            error_kind=fk,
            error_message=message or type(fk).__name__,
            retry_delay_ms=retry_delay_ms,
        )
        if ok is None:
            return "infra"
        if ok:
            self.stats.failed += 1
            return "failed"
        self.stats.stale_ignored += 1
        return "stale"

    async def _write_confirm_with_retry(
        self,
        write_fn,
        *args,
        **kwargs,
    ) -> bool | None:
        """已领取任务的条件确认写库遇 BUSY 安全重试（计划 7.3：内部安全重试 DB 操作）。

        返回 True/False 表示明确裁决结果；仅当连续重试上限都未能落库时返回 None。
        若此前发生过写库异常，而后续某次调用返回 False（无法区分上次是否其实已提交成功），
        回查一次持久化状态做幂等核对：若本次结果已生效则返回 True，避免误报 stale 或重复写。
        """
        max_attempts = 10
        saw_infra_error = False
        task_id, attempt_id = args[0], args[1]
        is_complete = getattr(write_fn, "__name__", "") == "complete_attempt"

        for idx in range(max_attempts):
            try:
                ok = await asyncio.to_thread(write_fn, *args, **kwargs)
            except (sqlite3.OperationalError, InfrastructureError):
                saw_infra_error = True
                self.stats.infra_errors += 1
                if idx + 1 < max_attempts:
                    await asyncio.sleep(min(0.002 * (2 ** min(idx, 5)), 0.05))
                continue

            if ok or not saw_infra_error:
                return bool(ok)

            # 已出现过写异常且本次条件写返回 False：核对是否上一次尝试其实已提交成功
            task = await asyncio.to_thread(self.store.get_task, task_id)
            attempts = await asyncio.to_thread(self.store.list_attempts, task_id)
            target_attempt = next((a for a in attempts if a.id == attempt_id), None)
            if is_complete:
                if (
                    task is not None
                    and task.status == TaskStatus.SUCCEEDED
                    and target_attempt is not None
                    and target_attempt.status == AttemptStatus.SUCCEEDED
                ):
                    return True
            else:
                if (
                    task is not None
                    and target_attempt is not None
                    and target_attempt.status != AttemptStatus.RUNNING
                    and task.current_attempt_id == attempt_id
                ):
                    return True
            return False

        return None

    async def _complete_with_retry(self, task_id: str, attempt_id: str) -> bool | None:
        return await self._write_confirm_with_retry(
            self.store.complete_attempt, task_id, attempt_id
        )

    async def _fail_with_retry(
        self,
        task_id: str,
        attempt_id: str,
        *,
        error_kind: FailureKind,
        error_message: str,
        retry_delay_ms: int,
    ) -> bool | None:
        return await self._write_confirm_with_retry(
            self.store.fail_attempt,
            task_id,
            attempt_id,
            error_kind=error_kind,
            error_message=error_message,
            retry_delay_ms=retry_delay_ms,
        )

    async def run_once(self, worker_id: str = "worker-1") -> str:
        """领取并执行单个任务（单步测试与自定义调度可直接使用）。

        返回：'idle'（无到期可领任务）、'succeeded'、'failed'、'stale'（回调被条件写拒绝）、
        'infra'（领取或确认阶段遇基础设施 BUSY 未生效）。
        """
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("worker_id must be a non-blank string")
        if len(worker_id) > MAX_WORKER_ID_LENGTH:
            raise ValueError(f"worker_id must be at most {MAX_WORKER_ID_LENGTH} characters")

        try:
            claim = await asyncio.to_thread(self.store.claim_task, worker_id)
        except (sqlite3.OperationalError, InfrastructureError):
            self.stats.infra_errors += 1
            return "infra"

        if claim is None:
            return "idle"
        self.stats.claimed += 1
        return await self._execute_claim(claim, worker_id)

    async def _worker_loop(self, stop_event: asyncio.Event, index: int) -> None:
        worker_id = f"{self.worker_id_prefix}-{index + 1}"
        poll_s = self.poll_interval_ms / 1000.0
        infra_streak = 0
        while not stop_event.is_set():
            outcome = await self.run_once(worker_id)
            if outcome == "idle":
                # 无任务可领：正常短轮询让出事件循环，不烧 CPU
                infra_streak = 0
                await asyncio.sleep(poll_s)
            elif outcome == "infra":
                # 基础设施 BUSY：冲突退避避让（翻倍封顶），错开写锁争抢，给正在写确认的同事让路
                infra_streak += 1
                backoff_s = min(max(poll_s, 0.005) * (2 ** min(infra_streak - 1, 4)), 0.1)
                await asyncio.sleep(backoff_s)
            else:
                infra_streak = 0

    async def run(self, stop_event: asyncio.Event) -> None:
        """持续运行 worker_count 个协程直到 stop_event 被置位。

        收到停机信号后，正在执行的 Handler 会完成并落库确认，下一轮循环退出，不遗留半截 running。
        外部取消本方法时由 TaskGroup 负责取消并回收全部子协程。
        """
        async with asyncio.TaskGroup() as tg:
            for i in range(self.worker_count):
                tg.create_task(self._worker_loop(stop_event, i), name=f"{self.worker_id_prefix}-{i + 1}")

    def _task_summary_sync(self) -> tuple[int, int, int, int | None]:
        now_ms = self.store.clock.now_ms()
        conn = sqlite3.connect(str(self.store.db_path), timeout=2.0)
        try:
            row = conn.execute(
                """
                SELECT
                  COALESCE(SUM(CASE WHEN status IN ('pending', 'retrying', 'running') THEN 1 ELSE 0 END), 0),
                  COALESCE(SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0),
                  COALESCE(SUM(
                      CASE WHEN status IN ('pending', 'retrying') AND attempts_used < max_attempts
                                AND available_at_ms <= ? THEN 1 ELSE 0 END
                  ), 0),
                  MIN(CASE WHEN status IN ('pending', 'retrying') AND attempts_used < max_attempts
                                AND available_at_ms > ? THEN available_at_ms END)
                FROM tasks
                """,
                (now_ms, now_ms),
            ).fetchone()
        finally:
            conn.close()
        return int(row[0]), int(row[1]), int(row[2]), (int(row[3]) if row[3] is not None else None)

    async def run_until_idle(
        self,
        *,
        advance_clock: bool = False,
        timeout_s: float = 10.0,
    ) -> ExecutorStats:
        """运行 4（或指定数）个协程直到所有任务都到达终态（succeeded/dead_letter/cancelled）。

        - advance_clock=True：当没有任何正在执行的 running 任务、且所有未完成任务都还在等待未来的
          退避/延迟到期时间时，自动把具备 set_ms 的假时钟推进到最近的到期点，省去退避空等。
          业务退避本身仍由 RetryPolicy 和数据库 available_at_ms 决定。
        - timeout_s：真实时钟收敛保护上限，超时抛 TimeoutError 并取消回收所有 Worker 协程。
        """
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or timeout_s <= 0:
            raise ValueError("timeout_s must be a positive number")

        self.stats = ExecutorStats()
        stop_event = asyncio.Event()
        runner_task = asyncio.create_task(self.run(stop_event), name="worker-pool-runner")

        interval_s = max(self.poll_interval_ms / 1000.0, 0.002)

        async def monitor() -> ExecutorStats:
            while True:
                if runner_task.done():
                    # Worker 池若提前异常退出，立即暴露真实异常，绝不空转到超时掩盖现场
                    await runner_task
                    raise RuntimeError("worker pool exited unexpectedly while monitoring tasks")
                active_total, running_cnt, due_now_cnt, min_future_due = await asyncio.to_thread(
                    self._task_summary_sync
                )
                if active_total == 0:
                    stop_event.set()
                    await runner_task
                    return self.stats

                if (
                    advance_clock
                    and running_cnt == 0
                    and due_now_cnt == 0
                    and min_future_due is not None
                ):
                    now_ms = self.store.clock.now_ms()
                    target_ms = max(now_ms, min_future_due)
                    set_ms = getattr(self.store.clock, "set_ms", None)
                    if callable(set_ms) and target_ms > now_ms:
                        set_ms(target_ms)

                await asyncio.sleep(interval_s)

        try:
            return await asyncio.wait_for(monitor(), timeout=timeout_s)
        except asyncio.TimeoutError:
            raise TimeoutError(f"run_until_idle did not converge within {timeout_s}s") from None
        finally:
            if not runner_task.done():
                runner_task.cancel()
            await asyncio.gather(runner_task, return_exceptions=True)
