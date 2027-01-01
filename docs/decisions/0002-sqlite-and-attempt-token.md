# ADR 0002：独立短连接 SQLite（`BEGIN IMMEDIATE`）与尝试令牌（`current_attempt_id`）

状态：已接受（P1-03/P1-04/P2-03 落地，P3/P4 验证）  
日期：2026-12-24

## 背景与问题

调研对象 TaskForge 用一个共享 SQLite 连接加 `asyncio.Lock` 串行化后端操作。这样写代码简单，但把“并发领取安全”变成了“一把进程内大锁保证串行”的假并发证据：它无法说明当多个独立数据库连接真正竞争时，两个 Worker 不会同时领到同一个任务。

此外，任务重试、超时和人工重投之后，旧的执行尝试（慢任务、旧 Worker 回调）仍可能迟到返回“我成功了”或“我失败了”。如果只看“任务当前是不是 running”就写入，旧尝试就会把新一轮的执行结果覆盖掉。

## 决策一：独立短连接 + `BEGIN IMMEDIATE` 原子领取，不用进程内大锁包裹领取

1. **连接纪律**：每次存储操作在全新的 SQLite 连接上执行，配置 `PRAGMA busy_timeout = 5000`、`PRAGMA synchronous = NORMAL`（可配 FULL）、`PRAGMA foreign_keys = ON` 与 `journal_mode = WAL`，事务结束或异常立即回滚并关闭连接。不使用 `:memory:` 替代文件锁测试。
2. **领取事务边界**：开启 `BEGIN IMMEDIATE`（尽早拿到 SQLite 保留写锁，避免“先读后写”升级快照死锁）-> 在事务内执行候选查询（`status IN ('pending','retrying') AND available_at_ms <= now AND attempts_used < max_attempts`，按 `priority DESC, available_at_ms ASC, created_at_ms ASC, id ASC` 取一条）-> **同一事务内**插入 `running` 的 `attempts` 行、条件更新 `tasks`（`WHERE id=? AND status IN ('pending','retrying') AND attempts_used=?` 要求 `rowcount == 1`）并追加 `task_claimed` 事件 -> `COMMIT` 成功后才把 `Claim` 返回给调用方。
3. **没有假锁**：领取路径不包裹 `threading.Lock` 或 `asyncio.Lock`；asyncio Worker 通过 `await asyncio.to_thread(store.claim_task, worker_id)` 把同步 SQLite 调用放到线程池独立连接上真实竞争文件写锁。
4. **基础设施 BUSY 与业务预算分离**：`_run_write` 在 `SQLITE_BUSY` 超出 `busy_timeout` 时回滚整个事务并**换全新连接重跑整个事务体**（最多 `max_busy_retries` 次）。因为“插入尝试、递增 `attempts_used`、写事件”都在这一个事务里，回滚就什么都不剩——锁冲突永远不会产生幽灵 `running` 尝试或扣掉业务尝试预算。

## 决策二：用尝试令牌（`current_attempt_id`）保护完成/失败确认

1. **什么是尝试令牌**：`attempts.id` 是每次领取新生成的随机 UUID；`tasks.current_attempt_id` 指向该任务当前最新领取的那次尝试。它保证只有“当前这一轮”执行者能写结果，但它只是**单进程内条件写令牌**，不是跨进程 fencing token（L3 范畴）。
2. **确认必须同时满足三个条件**（`complete_attempt` 与 `fail_attempt` 一致）：
   - `tasks.status == 'running'`；
   - `tasks.current_attempt_id == :attempt_id`；
   - 对应 `attempts` 行存在、`task_id` 匹配且自身 `status == 'running'`。
   更新语句本身同样携带 `WHERE ... AND status='running' AND current_attempt_id=?`（或 `attempts.status='running'`）并检查 `rowcount == 1`，前置检查与底层 SQL 双保险。任一不满足即返回 `False`，**零写入、零事件**。
3. **与 Worker 超时/取消/重投的协同**：
   - 重试或重投后再领取，`current_attempt_id` 切到新尝试 ID，旧 `attempt_id` 立即失效；
   - 协作式取消（`cancel_task`）先把任务标为 `cancelled`，旧 `running` 尝试的迟到确认因为 `tasks.status != 'running'` 被拒；
   - Worker 执行器收到 `complete_attempt`/`fail_attempt` 返回 `False` 时不重试覆盖、不抛异常杀死 Worker，只记 `stale_ignored`。
4. **数据库部分唯一索引兜底**：
   - `ux_attempts_single_running_per_task`：`UNIQUE(task_id) WHERE status='running'` 物理保证单任务最多一个运行中执行者；
   - `ux_attempts_single_success_per_task`：`UNIQUE(task_id) WHERE status='succeeded'` 物理保证一个逻辑任务最多一条成功尝试（成功次数不因重试或重投而增加）。

## 备选方案与取舍

- **单连接 + `asyncio.Lock`（TaskForge 方式）**：未采用。只能证明“锁住了所以不撞”，无法证明多连接事务正确性，且单连接同步 `sqlite3` 会阻塞事件循环。
- **数据库租约 + 心跳自动回收超时 `running`（多进程接管）**：L1 明确不做（L3 范围）。在 L1 单进程存活边界内，若进程整体被 `kill -9`，残留的 `running` 不会自动回队列，这一限制在 README 与验证记录中如实声明。
- **时钟单调性假设**：退避与排序基于注入 `Clock.now_ms()`，同 `created_at_ms` 用 `id` 稳定决胜保证结果确定性。

## 验证证据

- `tests/test_claim_concurrency.py`：多线程独立连接竞争领取，无重复所有者、无重复领取、BUSY 不耗预算。
- `tests/test_executor.py`：慢 Handler 执行期间另一连接可立即写库（证明 Handler 在事务外）；外部取消/外部抢先成功后迟到成功或失败回调返回 `False` 且状态不变（`stale_ignored`）。
- `tests/test_cancel.py`：取消与 12 线程混战下 `cancelled` 不被改写、旧凭条全部失效。
- `tests/test_randomized.py` 与 `tests/test_state_transitions.py`：每步/快照不变量检查器验证 `current_attempt_id` 与尝试行、事件链的一致性。
