# L1 领域契约：术语、状态机、请求指纹与不变量（P0-02）

对齐《L1 任务中心：完整项目整理》v1.0 第 4、6、7、8、9 节与 `L1-work-breakdown.zh-CN.csv` 的 P0-02、P1 各项及 P2-01、P2-02、P2-03、P2-04、P2-05。

## 1. 范围与术语

| 术语 | 定义 | 不负责的事 |
| --- | --- | --- |
| 逻辑任务（task） | 一次创建请求对应的一行业务工作，由 `id` 标识；拥有名称、Handler 类型、payload、优先级、最大尝试预算、当前状态和当前尝试指针 | 不等于某一次执行；重试不会新建逻辑任务 |
| 执行尝试（attempt） | 一次真正领取并交给 Worker 的执行记录，`attempt_no` 从 1 开始递增、永不复用 | 排队、退避等待、数据库 `SQLITE_BUSY` 回滚都不算一次尝试 |
| 尝试令牌（attempt token） | `tasks.current_attempt_id` 指向的当前 `running` 尝试 `id` | 只是单进程内条件写令牌，**不是** L3 跨进程 fencing token |
| 幂等键（`idempotency_key`） | 客户端在创建请求中必填的去重键，在单个数据库内全局唯一 | 不做多租户作用域（L1 单用户单库） |
| 请求指纹（`request_hash`） | 对影响语义的创建字段规范化后的 canonical JSON 计算 SHA-256（64 位小写十六进制） | 不包含服务端生成的时间戳、任务 id |
| 效果键（`effect_key` / `stable_effect_key`） | 逻辑任务所有尝试和人工重投共用的稳定副作用键；本契约固定为 `tasks.id` | 不使用随机的 `attempt_id` 当效果幂等键 |
| 尝试预算（`max_attempts` / `attempts_used`） | `max_attempts` 为允许的总尝试次数（`max_attempts=3` 即首次 + 最多 2 次重试）；`attempts_used` 只在领取事务提交时 +1 | 锁冲突重试、排队和退避等待不消耗预算 |

## 2. 四个核心实体（`migrations/001_init.sql`）

时间字段全部为**整数毫秒 UTC 纪元时间**（`INTEGER`，`*_ms`），由注入的 `Clock.now_ms()` 提供，跨重开数据库可直接比较。

1. **`tasks`**：`id, name, handler, payload_json, priority, status, max_attempts, attempts_used, idempotency_key, request_hash, available_at_ms, current_attempt_id, created_at_ms, updated_at_ms, finished_at_ms`。
   - `name` 与 `handler` 分开：`name` 是本次任务的名字，`handler` 是服务端注册的 Handler 类型名。存储层校验二者为非空白字符串且长度 1–100；**是否属于已注册 Handler 注册表由应用/API 层在创建时拒绝未知名称**（P3-01），存储层不硬编码 Handler 列表。
   - `available_at_ms` 是统一的“最早可领取时间”：初次延迟和重试退避都写在这一列上，调度器只查这一个时间条件。
2. **`attempts`**：`id, task_id, attempt_no, worker_id, status, started_at_ms, finished_at_ms, error_kind, error_message`。不可覆盖历史：`UNIQUE(task_id, attempt_no)`，进入终态后不再被普通写修改。
3. **`effects`**：`effect_key (PK), task_id (UNIQUE), result_json, created_at_ms`。`effect_key` 主键与 `task_id` 唯一约束在表结构层保证“一个逻辑任务最多一条受控效果”。写入/去重逻辑由 P2-04 的 `app/effects.py`（`EffectSink`）实现（见 3.4 节与 ADR 0003）。
4. **`events`**：`seq (自增主键), task_id, attempt_id, event_type, payload_json, created_at_ms`。只追加、与触发它的状态写同事务提交；`seq` 供后续 SSE 的 `Last-Event-ID` 增量拉取。`payload_json` 记录 `from_status`、`to_status` 和原因字段，事件本身不是权威状态副本，快照永远以 `tasks` 表为准。

**死信不建第二张同步表**：`dead_letter` 是 `tasks.status` 的一个终态；用部分索引 `ux_tasks_dead_letter`（`WHERE status = 'dead_letter'`）和视图 `dead_letter_tasks` 表示死信队列，进入原因保留在对应 `attempts` 的 `error_kind`/`error_message` 和 `events` 中。

## 3. 状态机与失败分类

### 3.1 任务状态（`TaskStatus`）

状态集合：`pending`、`running`、`retrying`、`succeeded`、`dead_letter`、`cancelled`。
终态：`succeeded`、`dead_letter`、`cancelled`（这些状态下 `finished_at_ms` 非空；`pending/running/retrying` 下 `finished_at_ms` 必须为 NULL）。

| 转换 | 触发者 | 字段与副作用 | 拒绝条件（返回 False / 抛错且不产生任何写入） |
| --- | --- | --- | --- |
| 无 -> `pending` | `create_task`（新键） | `attempts_used=0`、`current_attempt_id=NULL`、`available_at_ms=now+delay_ms`；写 `task_created` 事件 | 参数越界抛 `ValueError`/`TypeError`；键冲突见第 5 节 |
| 无（已有任务） | `create_task`（同键同指纹） | 原任务完全不变，`created=False`，**不写事件** | — |
| `pending` / `retrying` -> `running` | `claim_task` | 新增 1 行 `running` 尝试，`attempts_used+1`，`current_attempt_id` 指向新尝试，`updated_at_ms=now`；写 `task_claimed` 事件 | 无可领取任务返回 `None`；事务回滚时无任何残留 |
| `running` -> `succeeded` | `complete_attempt(task_id, attempt_id)` | 该尝试置 `succeeded` 并写 `finished_at_ms`；任务写 `finished_at_ms`；写 `task_succeeded` 事件 | `status != 'running'`、`current_attempt_id != attempt_id`、尝试不属于该任务或已非 `running`、id 不存在 -> 返回 `False` |
| `running` -> `retrying` | `fail_attempt`（可重试/超时且 `attempts_used < max_attempts`） | 当前尝试置 `failed_retryable` 或 `timed_out` 并记录 `finished_at_ms/error_kind/error_message`；任务 `available_at_ms = now + retry_delay_ms`、`finished_at_ms` 保持 NULL；写 `task_retrying` 事件 | 同上；拒绝时不改尝试行、不写事件 |
| `running` -> `dead_letter` | `fail_attempt`（`permanent` 任意时刻，或 `retryable`/`timeout` 预算耗尽） | 当前尝试按分类落终态；任务进 `dead_letter` 并写 `finished_at_ms`（不再消耗剩余预算）；写 `task_dead_letter` 事件 | 同上 |
| `dead_letter` -> `pending` | `redrive_task(task_id, extra_attempts=1, actor="operator")`（P2-02） | **保留全部旧尝试与 `attempt_no` 序列与 `attempts_used`**，`max_attempts = max_attempts + extra_attempts`（严格增加），`available_at_ms = now`、`finished_at_ms = NULL`、`updated_at_ms = now`，`current_attempt_id` 与 `stable_effect_key`（`task.id`）不变；同事务写 `task_redrive` 事件（`attempt_id=NULL`，`from_status="dead_letter"`、`to_status="pending"`，`extra` 含 `actor`、`extra_attempts`、`new_max_attempts`） | 任务不存在抛 `TaskNotFoundError(task_id)`；任何非 `dead_letter` 状态（含 `pending/running/retrying/succeeded/cancelled`）抛 `InvalidTaskStateError(task_id, current_status, "redrive")`，**整体回滚零写入零事件**；`extra_attempts` 非整数（含 bool）或非 `>=1` 抛 `TypeError`/`ValueError`，`actor` 空白或非字符串抛 `TypeError`/`ValueError` |
| `pending` / `retrying` -> `cancelled`（以及 P3-04 协作式取消的 `running` -> `cancelled`） | 取消（P3-04 可选增强） | 排队任务立即置 `cancelled` 并写 `finished_at_ms`、写事件。运行中任务按 6.2 节“先标记取消”，此时旧 `running` 尝试可短暂仍存在，但令牌检查保证其迟到完成/失败一律被拒、不能改写 `cancelled` | 任何普通回调都不得覆盖 `cancelled` |

### 3.2 尝试状态（`AttemptStatus`）与失败分类

尝试状态严格取计划 6.2 的五个值：`running`、`succeeded`、`failed_retryable`、`failed_permanent`、`timed_out`。
只允许 `running -> succeeded | failed_retryable | failed_permanent | timed_out`，终态尝试不再变化。

| `error_kind`（入参） | 尝试终态 `status` | 逻辑任务去向（在确认者通过令牌校验的前提下） |
| --- | --- | --- |
| `retryable`（`FailureKind.RETRYABLE`） | `failed_retryable` | `attempts_used < max_attempts` -> `retrying`（`available_at_ms += retry_delay_ms`）；否则 `dead_letter` |
| `timeout`（`FailureKind.TIMEOUT`，含“效果已写但确认丢失/结果未知”） | `timed_out`（保留为一次失败尝试，不伪装成功） | 按可重试处理，同上 |
| `permanent`（`FailureKind.PERMANENT`） | `failed_permanent` | 无条件直接 `dead_letter`，不再消耗后续预算 |
| 调度器基础设施错误（SQLite `BUSY`、连接失败等） | **不产生尝试行** | **不调用 `fail_attempt`、不改任务状态、不耗 `attempts_used`**；存储层内部新连接整体重试事务 |

`retry_delay_ms` 由调用方（P2-01 `app/policy.py` 的 `RetryPolicy` 计算 `min(backoff_cap_ms, base_delay_ms * 2^(n-1))` 后按注入随机源 `rng.uniform(0.0, float(bound))` 取 full jitter）传入；存储层只校验其为非负整数并落库 `available_at_ms = now_ms + retry_delay_ms`，不把退避公式写死在 SQL 里。

#### 错误分类与退避策略（P2-01 `app/policy.py`，纯模块不连库）

- 四类错误 `ErrorClass`：`retryable`、`permanent`、`timeout`、`infrastructure`。
- `classify_error(exc) -> ErrorClass` 判定顺序：
  1. `PermanentHandlerError` -> `PERMANENT`；
  2. `HandlerTimeoutError` 或内置 `TimeoutError`（Python 3.12 中 `asyncio.TimeoutError` 即内置 `TimeoutError`）-> `TIMEOUT`；
  3. `RetryableHandlerError` -> `RETRYABLE`；
  4. `InfrastructureError` 或 `sqlite3.OperationalError`（含 `SQLITE_BUSY`）-> `INFRASTRUCTURE`；
  5. 其余普通 `Exception`（例如 Handler 未预期的 `RuntimeError`）默认归为 `RETRYABLE`，并由 `max_attempts` 预算兜底防止无限重试；
  6. 非 `Exception` 的 `BaseException`（`KeyboardInterrupt`、`SystemExit`、`asyncio.CancelledError`）及非异常对象抛 `TypeError`，绝不把进程退出/主动取消信号吞成业务重试。
- `to_failure_kind(ec)`：`RETRYABLE -> FailureKind.RETRYABLE`、`PERMANENT -> FailureKind.PERMANENT`、`TIMEOUT -> FailureKind.TIMEOUT`、**`INFRASTRUCTURE -> None`**（Worker 拿到 `None` 时禁止调用 `fail_attempt`，存储层 `fail_attempt` 本身也拒绝 `"infrastructure"`，保证 BUSY 不耗业务预算、不产生 `attempts` 行）。
- `RetryPolicy(base_delay_ms=100, backoff_cap_ms=5000)`（frozen dataclass）：
  - 构造校验：`base_delay_ms` 为非 bool 整数且 `>= 1`，`backoff_cap_ms` 为非 bool 整数且 `>= 0`；
  - `backoff_bound_ms(failed_attempt_no)`：`failed_attempt_no` 为非 bool 整数且 `>= 1`，返回 `min(backoff_cap_ms, base_delay_ms * 2**(failed_attempt_no - 1))`；
  - `compute_backoff_ms(kind, failed_attempt_no, rng)`：`PERMANENT` 抛 `ValueError` 且不调用 `rng`；`RETRYABLE`/`TIMEOUT` 调用 `rng.uniform(0.0, float(bound))` 并返回 `int(...)`，保证结果落在 `[0, bound]`。测试注入 `random.Random(seed)` 或脚本化假随机源复现，不依赖真实 `sleep`。

### 3.3 执行器与 Handler 契约（P2-03 `app/handlers.py`、`app/executor.py`）

**Handler 注册表（`HandlerRegistry`）**
- `register(name, handler=None, *, replace=False)`：支持直接注册与 `@reg.register("name")` 装饰器两种用法。名字必须是非空白 `str` 且长度 `<= 100`；`handler` 必须可调用且应为 `async def`；同名重复注册在未传 `replace=True` 时抛 `ValueError`。
- `resolve(name)`：不存在抛 `UnknownHandlerError`（携带 `.handler` 属性）；`names()` 按字典序返回全部名字；支持 `in` 与 `len()`。
- **未知 Handler 职责分层**：存储层 `create_task` 不硬编码 Handler 列表；API 层（P3-01）负责在创建时查注册表拒绝未知 Handler；若存储层已有未注册 Handler 的任务被 Worker 领到，执行器视为**不可恢复配置错误**，以 `FailureKind.PERMANENT` 调 `fail_attempt`（记 `unknown_handlers += 1`），1 次进 `dead_letter` 并写明原因，不浪费预算、不卡死 Worker。

**`HandlerContext`（冻结数据类）**：`task_id`、`attempt_id`、`attempt_no`、`name`、`handler`、`payload`、`worker_id`、`stable_effect_key`（恒等于 `task_id`，所有重试与重投不变）、`store`。内置 Handler（`create_default_registry()`）：
- `builtin_ok`：立即成功返回 `{"ok": True, ...}`。
- `flaky`：`fail_times`（默认 2，非负整数）次内按 `fail_mode`（`"retryable"` 默认抛 `RetryableHandlerError`；`"timeout"` 抛 `HandlerTimeoutError`）失败，之后成功。
- `always_fail`：每次抛 `RetryableHandlerError`，直到预算耗尽进死信。
- `permanent_fail`：每次抛 `PermanentHandlerError`，1 次进死信。
- `slow`：`await asyncio.sleep(payload.sleep_ms / 1000)`（默认 200ms）后成功，用于超时取消演示。
- 内置 Handler 的 `payload` 非对象（非 dict/null）或参数非法（如负的 `fail_times`/`sleep_ms`、未知 `fail_mode`）按**计划 7.3“参数非法属于永久业务失败”**抛 `PermanentHandlerError`。

**`WorkerPool`（默认 4 个 asyncio Worker 协程）**
- 构造参数：`worker_count`（默认 4，范围 1–64）、`handler_timeout_ms`（默认 30,000，整数 `>=1`）、`poll_interval_ms`（默认 50，整数 `>=1`）、`worker_id_prefix`（非空白字符串，默认 `"worker"`）、`retry_policy`（默认 `RetryPolicy()`）、`rng`（随机源，默认 `random.Random()`，测试传 `random.Random(seed)`）。参数非法抛 `TypeError`/`ValueError`。
- **事务外执行与事件循环纪律**：`claim_task`、`complete_attempt`、`fail_attempt` 全部经 `await asyncio.to_thread(...)` 在线程池短连接上执行。`claim_task` 提交事务后才返回 `Claim` 并调用 Handler；Handler 运行期间**不开启、不持有任何 SQLite 事务或写锁**（另一连接可随时读写）。
- **超时**：用 `asyncio.wait_for` 按 `handler_timeout_ms` 等待 Handler 协程。超时自动向 Handler 发送 `CancelledError` 取消协程并抛 `TimeoutError` -> 归类 `ErrorClass.TIMEOUT` -> 落 `fail_attempt(error_kind='timeout')` 记为 `timed_out`（保留为一次结果未知的失败尝试，按可重试处理；预算耗尽进死信）。执行池自身收到的 `asyncio.CancelledError` 一律向上抛不吞掉。
- **异常分类与退避**：经 `classify_error` + `to_failure_kind` 处理；`PERMANENT` 传 `retry_delay_ms=0` 直接死信；`RETRYABLE`/`TIMEOUT` 用 `retry_policy.compute_backoff_ms(fk, attempt_no, rng)` 算退避传给 `fail_attempt`。异常消息为空时用异常类名兜底，保证 `error_message` 非空白。
  - 若 **Handler 已领取运行但内部抛出 `InfrastructureError` / `sqlite3.OperationalError`**：本次 Handler 确已执行但结果未知，执行器记 `infra_errors += 1` 并按 `FailureKind.TIMEOUT` 释放任务进入退避（避免任务永久卡死在 `running`，同时绝不把 `"infrastructure"` 字符串传给 `fail_attempt`）。
  - 若 **领取阶段（`claim_task`）抛 `sqlite3.OperationalError` / `InfrastructureError`**（调度器内部 DB 操作 BUSY）：**绝不调用 `fail_attempt` 惩罚业务任务**（根本没领取，`attempts_used` 不变，零 attempt 行）；记 `infra_errors += 1`，Worker 按冲突退避（`poll_interval_ms` 起翻倍封顶 100ms）避让写锁后重新领取，无需人工重启即可在锁释放后自愈，也不挤占正在确认的同事。
  - 若 **已领取任务的确认阶段（`complete_attempt` / `fail_attempt`）抛 BUSY**：任务与 attempt 已处于 `running`，**绝不能一扔了之让它变成无人接管的孤儿 `running`**。执行器在内部用异步指数退避（2ms 起翻倍，单次封顶 50ms，最多 10 次）安全重试条件写；若曾发生写异常而后某次返回 `False`（无法直接区分上次是否已提交成功），回查一次持久化状态做幂等核对：本次目标结果已生效则视为成功（True），否则才按 `stale` 处理。只有连续 10 次都被 BUSY 挡住才返回 `"infra"` 并计 `infra_errors`。
  - `run_until_idle` 的监控循环同时监视 Worker 主任务健康：若 Worker 池在任务未收敛前异常退出，立即抛出原始异常，绝不空转等待到超时掩盖现场。
- **无完成覆盖竞争**：`complete_attempt` / `fail_attempt` 返回 `False`（任务已非 `running`、已被外部取消/完成、`current_attempt_id` 已换代）时，执行器**绝不覆盖状态或抛异常打死 Worker**，只记 `stale_ignored += 1` 并继续下一任务。
- **运行入口与统计**：
  - `await run_once(worker_id="worker-1") -> str`：单步执行一次（领一个最高优先级到期任务），返回 `"idle"`（无任务）、`"succeeded"`、`"failed"`（进 retrying 或 dead_letter）、`"stale"`（确认被拒）、`"infra"`（基础设施冲突未生效）。
  - `await run(stop_event: asyncio.Event) -> None`：启动 `worker_count` 个协程持续运行直到 `stop_event` 置位；停机信号发出后手头正在执行的 Handler 会完成确认再退出，不遗留半截 running。
  - `await run_until_idle(*, advance_clock=False, timeout_s=10.0) -> ExecutorStats`：开始时重置 `self.stats`；并发跑满 `worker_count` 个协程直到数据库中不再存在 `pending`/`running`/`retrying` 任务后自动停机并等待全部 Worker 干净退出；`advance_clock=True` 时在“无 running 且当前无到期任务”的空窗期自动把具备 `set_ms` 的假时钟推进到最近 `available_at_ms`（退避值本身仍来自策略，不靠真实 sleep）；超过 `timeout_s` 未收敛抛 `TimeoutError` 并取消回收全部 Worker 协程。
  - `ExecutorStats`：`claimed`、`succeeded`、`failed`、`timeouts`、`stale_ignored`、`infra_errors`、`unknown_handlers`（仅由事件循环线程内的协程递增）。

### 3.4 受控幂等效果接收器契约（P2-04 `app/effects.py`）

- **接口**：`EffectSink(store: TaskStore)`（轻量构造不开连接、不写库），通过独立短连接 `BEGIN IMMEDIATE` 写事务并立即提交，不跨慢操作持有事务。
  - `record_effect(*, effect_key: str, task_id: str, result: Any) -> EffectWriteResult(effect: EffectRecord, inserted: bool)`
  - `get_effect(effect_key) -> EffectRecord | None`、`get_effect_for_task(task_id) -> EffectRecord | None`、`list_effects(*, limit=1000) -> list[EffectRecord]`、`count_effects() -> int`。
  - `EffectRecord` 字段：`effect_key`、`task_id`、`result`（反序列化 JSON 对象）、`created_at_ms`（首次落库时的 `clock.now_ms()`）。
- **写入与去重规则**：
  1. `effect_key` 不存在：插入新行（`created_at_ms = now`），返回 `inserted=True`；若 `task_id` 在 `tasks` 表不存在，数据库外键约束拒绝并抛 `sqlite3.IntegrityError`，不留任何行。
  2. `effect_key` 已存在且 `task_id` 相同：**绝不 UPDATE 覆盖、不刷新 `created_at_ms`**，直接返回 `inserted=False` 以及首次已持久化的 `result`（即使本次传入不同 `result` 也不覆盖）。
  3. `effect_key` 已存在但属于**不同 `task_id`**：抛 `EffectConflictError`（`effect_key`、`existing_task_id`、`requested_task_id`），整体回滚零写入。
  4. 同 `task_id` 用**另一个不同 `effect_key`** 再插一行：被 `task_id UNIQUE` 物理约束拒绝（`sqlite3.IntegrityError`），防止绕过稳定键契约。
- **入参校验**：`effect_key`（非空白 str，长度 `<=200`）、`task_id`（非空白 str，长度 `<=128`）非法抛 `TypeError`/`ValueError`；`result` 复用 `canonical_json` 校验必须为有限合法 JSON（拒绝 `NaN`/`Infinity`/非字符串键/`set` 等）且 UTF-8 不超过 **16 KiB**，非法时在任何写事务前抛错、零落库。
- **使用模式与保证边界（ADR 0003）**：使用受控效果的 Handler 先调 `sink.record_effect(effect_key=ctx.stable_effect_key, task_id=ctx.task_id, result=...)`，再向 Worker 返回。效果键恒为 `task.id`。**这是带协作的幂等效果，不是数据库替任意外部系统保证 exactly-once**：对不认幂等键的外部服务，同一“效果已发生但确认丢失”窗口会产生真实重复调用（已有 `test_non_idempotent_external_sink_counterexample_repeats_real_side_effect` 反例测试与记录）。

## 4. 入参边界与请求指纹

`create_task` 参数契约（P1-02/P1-05，后续与 API 字段一一对应）：

- `idempotency_key`：**必填**，`str`，非纯空白，长度 1–255（API 对应必填请求头 `Idempotency-Key`；存储层不接受缺键自动生成，契约固定为“拒绝缺键”）。
- `name`：`str`，非纯空白，长度 1–100（不做 `strip` 改写存储值，避免规范化误合并不同输入）。
- `handler`：`str`，非纯空白，长度 1–100。
- `payload`：任意 JSON 值（对象键必须为字符串，数字必须有限即非 NaN/Infinity，不接受非 JSON 类型）；canonical JSON 的 UTF-8 编码不超过 **16 KiB（16,384 字节）**。
- `priority`：`int`（拒绝 `bool`），范围 **0–9**，默认 `0`；数值越大越先被领取。
- `max_attempts`：`int`（拒绝 `bool`），创建时范围 **1–10**，默认 **3**。数据库列约束为 `max_attempts >= 1`，为 P2-02 人工重投“增加预算”留出空间，避免把创建上限误变成重投后的硬顶。
- `delay_ms`：`int`（拒绝 `bool`），`>= 0`，默认 `0`；`available_at_ms = now_ms + delay_ms`。

**指纹字段**：仅以下 6 个语义字段进入 SHA-256 输入：
`{"delay_ms", "handler", "max_attempts", "name", "payload", "priority"}`。
规范化规则：字典键排序（含嵌套 `payload` 字典）、去除无关空白、`ensure_ascii=False`、`allow_nan=False`。
保守性规则：`name`/`handler`/字符串值不做空白裁剪，数字保留编码形式（`1` 与 `1.0` 不强行合并），因此**绝不会把语义不同的输入误判为同一请求**。`delay_ms` 参与指纹（改变首次可执行时间就是改变请求语义），而服务端计算出的绝对 `available_at_ms` 不参与指纹——因此同一请求隔了 10 分钟重试仍然命中幂等，而不是误报 409。

## 5. 幂等创建裁决

- `idempotency_key` 上有唯一索引 `ux_tasks_idempotency_key`，并发去重最终由数据库唯一约束裁决。
- 在 `BEGIN IMMEDIATE` 事务内处理：
  - 键不存在 -> 插入任务（`status='pending'`）并追加 1 条 `task_created` 事件，提交返回 `EnqueueResult(task, created=True)`（API 映射 **201**）。
  - 键已存在且 `request_hash` 相同 -> 直接返回原任务 `EnqueueResult(task, created=False)`，不插入、不改 `updated_at_ms`、不写任何事件（API 映射 **200**）。
  - 键已存在但 `request_hash` 不同 -> 回滚/零写入并抛 `IdempotencyConflictError`（携带 `idempotency_key` 和 `existing_task_id`），原任务与事件流均不变（API 映射 **409**）。
  - 若绕过 `BEGIN IMMEDIATE` 仍触发唯一约束 `IntegrityError`，在回滚后重新读取并按上述规则裁决（不把 `IntegrityError` 裸抛给调用方当成业务成功）。

## 6. 原子领取与确认的条件写

### 原子领取（`claim_task(worker_id)`）

1. 在全新短连接上开启 `BEGIN IMMEDIATE`；读取 `now_ms = clock.now_ms()`。
2. 候选查询（命中 `ix_tasks_claimable` 索引）：
   ```sql
   SELECT * FROM tasks
   WHERE status IN ('pending', 'retrying')
     AND available_at_ms <= ?
     AND attempts_used < max_attempts
   ORDER BY priority DESC, available_at_ms ASC, created_at_ms ASC, id ASC
   LIMIT 1
   ```
   同优先级先到期先执行，同到期时间按 `created_at_ms` FIFO，再按 `id` 稳定决胜。
3. 在**同一事务**内：插入 `attempts`（新 UUID、`attempt_no = attempts_used + 1`、`status='running'`、`started_at_ms=now_ms`） -> 条件更新 `tasks`（`WHERE id=? AND status IN ('pending','retrying') AND attempts_used=?`，要求影响行数为 1） -> 追加 `task_claimed` 事件 -> `COMMIT`。
4. **提交成功后才返回 `Claim`**，之后调用方（Worker/Handler）才能看到任务；慢 Handler 在事务外执行。任何一步异常都会回滚整个事务，不留幽灵尝试、不递增 `attempts_used`、不留事件。
5. 进程内不使用 `threading.Lock` 或 `asyncio.Lock` 包裹领取。`asyncio` 协程通过 `await asyncio.to_thread(store.claim_task, worker_id)` 调用；不同协程/线程落在各自独立的短连接上真实竞争 SQLite 写锁。

### 存储查询与协作取消补充接口（P3-01/P3-04 依赖）

- `list_tasks(*, status=None, limit=50, cursor=None)`：**有限**分页查询（`limit` 非 bool 整数且 `1<=limit<=200`），按 `(created_at_ms ASC, id ASC)` 稳定升序排列；可选 `status` 过滤（非法状态抛 `ValueError`）；`cursor` 为上一页末行生成的 `"<created_at_ms>:<id>"` 格式字符串（格式错误抛 `ValueError`），查询条件为严格排在游标之后，保证游标翻页不重不漏、绝不无界全表扫描。
- `get_stats() -> dict`：返回 `tasks_total`、`tasks_by_status`（六个状态键齐全）、`dead_letter_count`、`attempts_total`、`attempts_succeeded`、`attempts_failed`、`attempts_running`、成功率口径 `success_rate_settled`（=`succeeded / (succeeded + dead_letter)`，分母为 0 时为 `None`）及 `success_rate_definition`/`settled_tasks_count`、延迟摘要（`attempt_duration_ms_avg`、`task_duration_ms_summary`）以及 `events_total`、`last_event_seq`（供 SSE 快照补偿起点使用）。
- `cancel_task(task_id, *, actor="operator", reason=None) -> Task`（P3-04 协作式取消存储操作）：
  - `pending`/`retrying`：立即置 `cancelled`、写 `finished_at_ms=now`、`updated_at_ms=now`，追加 `task_cancelled` 事件（`attempt_id` 取当前 `current_attempt_id`，未领取为 NULL，审计字段含 `actor` 和非空 `reason`）。
  - `running`：**先把任务标记为 `cancelled`**（写 `finished_at_ms`），当前 `running` 尝试行原样保留但此后其 `complete_attempt`/`fail_attempt` 因 `task.status != 'running'` 令牌检查**一律返回 False**，无法改写 `cancelled`。
  - 已是终态（`succeeded`/`dead_letter`/`cancelled`）抛 `InvalidTaskStateError`（409 语义），任务不存在抛 `TaskNotFoundError`（404 语义），`actor` 空白或非字符串抛 `ValueError`/`TypeError`。
  - **边界声明**：协作式取消只能阻止迟到回调改写任务状态，**不能强行终止不响应取消的外部进程、阻塞代码或不配合的外部系统**（外部副作用可能仍发生，需业务对账）。该边界已有真实测试验证。

### 确认的条件写（`complete_attempt` / `fail_attempt`）

只有同时满足以下条件才生效，否则返回 `False` 且**零写入、零事件**：
- 任务存在且 `tasks.status = 'running'`；
- `tasks.current_attempt_id = :attempt_id`；
- 指定 `attempts` 行存在且 `attempts.task_id = :task_id`、`attempts.status = 'running'`。

更新语句本身也带 `WHERE ... AND status='running' AND current_attempt_id=?`（或 `attempts` 的 `status='running'`）并检查 `rowcount == 1`，防止以后重构绕过前置检查。

## 6.1 外部 JSON API 契约（P3-01 `app/api.py`，计划第 8 节）

工厂 `create_app(store: TaskStore, registry: HandlerRegistry | None = None) -> FastAPI`（默认 `registry` 为 `create_default_registry()`，支持闭包注入临时库测试；模块级 `app` 使用环境变量 `L1_DB_PATH` 或 `_tmp/runtime_api.db` 供 `uvicorn`/`python -m app.api` 启动，`L1_API_PORT` 默认 8000）。路由全部经 `asyncio.to_thread` 调 `store` 公开方法，**API 层绝不直接 SQL 写表**。

| 方法与路径 | 成功状态码与返回 | 错误映射（统一 JSON `{"error": {"code", "message"}}`） |
| --- | --- | --- |
| `POST /api/v1/tasks` | 新创建 **201**；同键同指纹重放 **200**（同 `id`，`created=false`，零新事件）。body 为任务全字段 + `created` | 缺/空白 `Idempotency-Key` 请求头 **400** `missing_idempotency_key`；未知 `handler` **400** `unknown_handler`；同键异指纹 **409** `idempotency_conflict`（带 `existing_task_id`） |
| `GET /api/v1/tasks` | **200** `{"items": [...], "next_cursor": str\|null, "count": n}`（游标为上一页末行 `"<created_at_ms>:<id>"`） | `status` 非法 / `limit` 越界（1–200）/ `cursor` 格式错 **400** `invalid_parameter` |
| `GET /api/v1/tasks/{id}` | **200** 任务全字段 + `attempts`（全部尝试按 `attempt_no`）+ `last_error`（最后一条非空错误 `{error_kind, error_message}` 或 `null`） | 不存在 **404** `task_not_found` |
| `POST /api/v1/tasks/{id}/redrive` | **200** 更新后的任务（`extra_attempts` 默认 1，`actor` 默认 `operator`，可选 JSON body） | 不存在 **404**；非 `dead_letter` `InvalidTaskStateError` **409** `invalid_state`（原状态与事件不变）；`extra_attempts<1` 等 **400** |
| `POST /api/v1/tasks/{id}/cancel` | **200** 取消后的任务（`status=cancelled`） | 不存在 **404**；已终态重复取消 **409** `invalid_state` |
| `GET /api/v1/stats` | **200** `store.get_stats()` 全部字段 | — |
| `GET /api/v1/events`（P3-02） | **200** `{"events": [...], "next_after_seq": 本批末 seq（空批等于 after_seq）, "last_event_seq": 库内最大 seq}`；参数 `after_seq` 默认 0（`>=0`）、`limit` 默认 200（`1..1000`） | `after_seq` 负 / `limit` 越界 **400** `invalid_parameter`；非整数 **400** `invalid_request` |
| `GET /api/v1/events/stream`（P3-02，SSE） | **200** `StreamingResponse`（`text/event-stream`，`Cache-Control: no-cache`）。游标优先级：`after_seq` 查询参数 > `Last-Event-ID` 请求头 > `0`（均为 `>=0` 整数）。帧格式 `id: <seq>\nevent: <type>\ndata: <单行JSON>\n\n`，空闲发 `: keep-alive\n\n`。支持测试/同步有界参数 `max_events`（1–10000 收满自然结束）与 `once=true`（发完当前未读即关闭） | 游标非整数或负数、或 `max_events` 越界在流开始前返回 **400**（`invalid_event_cursor` / `invalid_parameter`） |
| `GET /healthz` | **200** `{"status": "ok"}`（仅表示进程可响应） | — |

参数类客户端错误（含 Pydantic `RequestValidationError`、存储层 `ValueError`/`TypeError`）统一映射为 **400**（`invalid_request` / `invalid_parameter`），**不使用 422**。

## 7. 必须始终成立的不变量（对应计划 6.3 的 7 条）

1. **创建幂等唯一**：同一 `idempotency_key` 最多一行 `tasks`（唯一索引保证）；同指纹复用原 `id`，不同指纹抛冲突且不覆盖原行。
2. **单一当前执行者**：每个任务任意时刻最多只有一个 `status='running'` 的尝试（部分唯一索引 `ux_attempts_single_running_per_task` 物理保证）；提交前外部连接看不到这次领取，提交后立刻能看到。
3. **当前尝试令牌校验**：只有 `tasks.current_attempt_id` 等于该尝试 `id` 且 `tasks.status='running'`、尝试自身也 `running` 时，确认/失败回调才能生效；所有完成/重试/死信写入都满足此条件。
4. **终态不被普通回调改写**：`succeeded`、`dead_letter`、`cancelled` 不会被 `complete_attempt`/`fail_attempt` 改写（前置状态检查 + 条件 UPDATE + 测试覆盖），人工操作是显式例外且写审计事件。
5. **成功确认最多一次**：正常无故障运行中一个任务恰好被领取一次并产生一次成功尝试；故障下可有多个历史尝试（`attempt_no` 连续 1..N），但 `attempts` 部分唯一索引 `ux_attempts_single_success_per_task` 保证最多一个 `succeeded` 尝试。`attempts_used` 等于该任务 `attempts` 行数。
6. **受控效果唯一**：`effects` 表上 `effect_key PRIMARY KEY` 与 `task_id UNIQUE` 保证一个逻辑任务最多一条效果记录；任何尝试和人工重投都使用 `stable_effect_key == task.id`（`EffectSink` 幂等写入不覆盖首次结果，P2-04 已通过异常/真实取消/外部取消窗口故障注入与非幂等反例测试验证）。
7. **无凭空消失的任务（单进程存活边界内）**：每个创建成功的任务都有 `tasks` 行和 `task_created` 事件；每次状态改变都有对应 `attempts` 行或 `events` 记录解释。故障注入/锁冲突结束后，每个任务都处于可解释状态（`pending`/`retrying`/`running` 或 `succeeded`/`dead_letter`/`cancelled`）。**注意边界**：整个 OS 进程被 `kill` 后不保证自动把 `running` 拉回队列，那是 L3 的租约接管问题。

## 7.1 随机操作测试与不变量检查器契约（P2-05 `tests/test_randomized.py`）

- **不变量检查器 `check_all_invariants(db_path) -> dict`**：在一个 `BEGIN` 只读事务的**单一一致性快照**里同时读取 `tasks`、`attempts`、`events`、`effects` 及 `PRAGMA foreign_key_check`（并发写者进行中也可调用，不会因快照撕裂产生误报），检查第 7 节全部 7 条不变量：
  - 幂等键唯一、外键零违规；`attempts_used == COUNT(attempts)` 且 `attempt_no` 为连续 `1..N`；
  - 单任务最多一个 running 尝试、最多一个 succeeded 尝试，`running` 任务恰有 1 个 running 尝试且等于 `current_attempt_id`，`current_attempt_id` 指向最后一条尝试；
  - 终态 `finished_at_ms` 规则、非 `succeeded` 任务无 `succeeded` 尝试；
  - 事件 `seq` 严格递增，每个任务首事件为 `task_created`，之后 `from_status` 链式衔接且状态真实变化，`succeeded`/`cancelled` 永不被后续事件转出，`dead_letter` 只能经 `task_redrive` 转出，事件链终点严格等于 `tasks.status`；
  - `effects` 无重复 `effect_key`、无重复 `task_id`，且每行 `effect_key == task_id`（稳定效果键契约）且 `result_json` 可解析。
  - 检查器经过 **7 类人为注入脏数据的负测试**验证必然抛 `AssertionError`（不是永远 pass 的摆设）。
- **单步精确 Oracle 随机阶段**：由 `random.Random(seed)` 驱动穿插 `enqueue`（新建 / 同键同指纹复用 / 同键异指纹冲突）、`claim`、`complete`、`fail_retryable`、`fail_timeout`、`fail_permanent`、`redrive`（含非死信拒绝与不存在拒绝）、`effect_write`、`cancel`、`clock_tick`。每个操作执行前读取当前令牌状态精确预测返回值（True/False 或应抛异常），拒绝类操作断言**零任务/尝试/事件写入**，成功后断言精确字段；每步结束调用 `check_all_invariants`。为保证跨库可复现，每次新建任务前假时钟前进 1~5ms 使 `created_at_ms` 全局唯一，避免 `claim` 排序第 4 级随机 UUID 决胜导致分叉。
- **并发风暴阶段（`storm_threads > 0`）**：预生成各线程确定性操作计划，多线程独立连接并发调用公开 API（领取/确认/三类失败/重投/效果写入），另有迟到确认线程拿历史 token 并发重放旧回调；主控线程在风暴期间以快照检查器持续检查不变量；结束后主控推进假时钟并 drain（先完成遗留 `running` 任务的当前合法凭条，再领取完所有到期 `pending`/`retrying` 直至无任务），最后验证 `remaining_non_terminal == 0`、`PRAGMA integrity_check == 'ok'` 与全部不变量。
- **可打印且可重放的失败种子**：任何一步失败时包装抛出 `AssertionError`，消息包含 `seed=<种子>`、`step_index`、触发操作的参数和**可直接复制执行的一键重放命令**（`python tests/test_randomized.py --seed <种子> --steps <步数>`）。同一 `seed` 在不同数据库跑出的 `trace`（不含随机 UUID 的归一化轨迹）与按 `idempotency_key` 排序的最终任务状态**完全一致**（有专门测试断言）。命令行重放入口在文件底部带 `__main__` 守卫并引导 `sys.path`，支持 `python tests/test_randomized.py --seed 777` 直接运行。

## 8. 时钟、持久化与连接纪律

- `Clock.now_ms() -> int`（UTC 毫秒）。`SystemClock` 用 `time.time_ns() // 1_000_000`；测试用 `FakeClock`（精确整数毫秒，`advance_ms` 只前进、`set_ms` 显式设定）。`FakeClock` 内部的小锁只保护测试时间算术，从不包裹数据库事务。
- 每个连接执行 `PRAGMA busy_timeout = <ms>`、`PRAGMA synchronous = <NORMAL|FULL>`、`PRAGMA foreign_keys = ON`；初始化时开启 `PRAGMA journal_mode = WAL`（持久化在数据库文件头，重开保持 WAL）。
  - `synchronous` 默认 `NORMAL`：WAL 模式下进程退出/重启不丢已提交事务，符合 L1 单进程存活边界；`synchronous="FULL"` 作为显式可选项保留给需要抗整机断电 fsync 的场景。本机 E 盘实测（500 次短写提交）：`FULL` 平均 6.318 ms/次，`NORMAL` 平均 0.024 ms/次。
- 测试必须使用**磁盘临时文件数据库**（位于仓库 `_tmp/pytest` 下），不用 `:memory:` 替代文件锁测试。核心包不导入 `fastapi`/`uvicorn`。
