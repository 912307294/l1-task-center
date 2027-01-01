# ADR 0003：至少一次尝试执行 + 协作式一次效果（不做任意外部系统的 Exactly-Once 承诺）

状态：已接受（P2-04 落地，`app/effects.py`）  
日期：2026-12-24

## 背景

任务失败重试、超时和人工重投意味着同一个逻辑任务可能被多次真正执行（at-least-once）。尤其在“Handler 已经把副作用写出去了，但成功确认还没写进 `tasks` 表”的窗口里，调度器无法区分“活没干成”和“活干了但回执丢了”，只能选择重试。

如果外部动作本身（扣款、发短信、开单据）不去重，重试就会真的重复扣款或重复发消息。L1 的目标是在可控范围内消除这类重复，同时诚实标出保证边界，不把演示结论外推到任意外部系统。

## 决策

1. **稳定效果键**：逻辑任务的 `stable_effect_key` 恒等于 `tasks.id`，贯穿该任务的所有尝试（`attempt_no` 变化、`attempt_id` 更换）以及死信后的人工重投（`redrive_task`），绝不使用单次尝试的随机 `attempt_id` 当业务去重键。
2. **受控效果表与物理唯一约束**：`effects` 表（`migrations/001_init.sql`）以 `effect_key PRIMARY KEY` 和 `task_id UNIQUE` 双重约束保证“一个逻辑任务最多一条效果记录”，即使绕过应用代码直接写 SQL 也由数据库拒绝第二行。
3. **先写受控效果，再向 Worker 返回**：使用受控接收器的 Handler 先调 `EffectSink.record_effect(effect_key=ctx.stable_effect_key, ...)` 立即以独立短事务提交效果，然后 Handler 才返回，最后由 Worker 调 `complete_attempt` 做任务确认。
4. **首次生效不覆盖**：`EffectSink.record_effect` 遇到已存在的 `effect_key`（且归属同一 `task_id`）时**不执行 UPDATE**，返回 `inserted=False` 以及库里首次已提交的 `result` 和 `created_at_ms`（即便第二次重试算出的 result 内容不同，也以首次已生效的事实为准）。若同一 `effect_key` 被尝试写给不同 `task_id`，抛 `EffectConflictError`。
5. **任务侧确认仍受尝试令牌保护**：第二次尝试执行成功后，`complete_attempt` 仍必须匹配当前 `current_attempt_id` 且任务为 `running`；窗口内若外部取消了任务，迟到确认被条件写拒绝，已写入的效果行保留用于对账/解释，不改写 `cancelled` 状态。

## 故障注入验证（G5，见 `tests/test_effect_idempotency.py`）

在“效果已提交、成功确认未写”窗口分别注入了三类故障，均验证 **尝试历史 >= 2 次（出现第二次尝试）而 `effects` 表仅 1 行**：

1. **确认丢失异常**：首次 `record_effect` 成功后抛 `HandlerTimeoutError` -> 尝试 1 记 `timed_out` 进 `retrying`，退避到期后尝试 2 重新调 `record_effect` 拿到 `inserted=False` 并正常成功。
2. **Worker 真实协程超时取消**：首次 `record_effect` 成功后协程卡在慢操作，被 `WorkerPool` 的 `asyncio.wait_for` 真实发送 `CancelledError` 取消 -> 同样触发第二次尝试成功，效果仍 1 行。
3. **窗口内外部取消**：效果写完后外部取消任务 -> Worker 的迟到成功确认返回 `False` 被忽略，任务保持 `cancelled` 不被覆盖，已提交的效果保留可解释。
4. **多轮失败进死信 + 人工重投**：重试与 `redrive_task` 后的再次执行全部复用同一 `stable_effect_key`，效果表行数始终为 1。

## 非幂等反例（必须保留的真实记录）

**反例测试**：`tests/test_effect_idempotency.py::test_non_idempotent_external_sink_counterexample_repeats_real_side_effect`。

在该测试中，我们用一个模拟外部扣款网关 `NonIdempotentExternalGateway` 替换 `EffectSink`：它的 `charge(amount_cents)` **不接收、也不认任何幂等键**，每次调用都在自己的外部账本里追加一笔新的流水号和金额。给它施加**与 G5 完全相同**的“外部扣款已发生、返回前抛超时异常丢失确认”窗口故障注入，实测结果：

- 逻辑任务最终 `succeeded`（尝试记录为 `timed_out` -> `succeeded` 共 2 条）；
- **外部网关账本里真实出现了 2 笔不同的扣款流水，合计扣款 2 倍（2 × 10,000 = 20,000 分）**；
- 由于没使用受控接收器，`effects` 表中没有任何记录可以帮我们去重或解释外部多扣的那一笔。

因此，契约固定保留以下声明：

> **这是带协作的幂等效果，不是数据库替任意外部系统保证 exactly-once。若演示改为调用一个不认幂等键的外部服务，同一窗口可能真的重复调用。**

对于真实外部服务，只有在对方支持以稳定幂等键去重（幂等 API）、或先查询外部结果再决定动作的前提下，本任务的 `stable_effect_key` 才能继续作为跨系统去重键使用。

## 单进程存活边界

L1 保证单个 OS 进程存活期间的事务与状态机一致性。若整个进程被 `kill -9` 强制终止，已完成提交的 `effects` 行不会丢失（WAL 持久化），但当时处于 `running` 的任务不会自动被另一个进程接管（那属于 L3 的租约、心跳与跨进程 fencing 范畴）。
