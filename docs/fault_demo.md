# L1 故障演示说明（P4-02 交付物 / P4-03 演示依据）

本文说明 L1 支持复现的核心故障场景、一键运行命令、预期结果以及**本机实测输出**。  
一键入口：`scripts/fault_demo.py`（全部调用真实的 `TaskStore`、`WorkerPool`、`RetryPolicy` 和 `EffectSink`，在独立临时 SQLite 文件上运行，场景结果不满足预期会直接抛 `AssertionError` 非零退出）。

## 1. 一键运行方式

在仓库根目录 `E:\TraeArtifacts\l1-task-center` 下：

```powershell
.venv\Scripts\python.exe scripts\fault_demo.py
```

可选参数：
- `--work-dir`：临时数据库目录（默认 `<仓库>\_tmp\fault_demo`）。
- `--out`：机器可读结果 JSON 路径（默认 `<仓库>\docs\fault_demo_results\latest_fault_demo.json`）。

退出码：5 个场景全部符合预期返回 `0`；任何一个断言失败抛错并非零退出，绝不把失败场景写成成功。
**可重复运行保证**：每次运行会自动清理 `--work-dir` 下各演示场景的旧 SQLite 文件（含 WAL/SHM），因此无论连续执行多少次都在全新数据库上重放，不会命中上一次遗留的幂等键。

## 2. 五个演示场景与真实实测结果

### 场景 1：临时故障自动重试后成功（G3）
- **怎么演**：Handler 在前 2 次尝试（`attempt_no` 1、2）抛 `RetryableHandlerError("模拟下游 503")`，第 3 次成功；任务 `max_attempts=3`，`RetryPolicy` 用固定种子 `42` 算退避。
- **期望**：尝试 1、2 进入退避重试，第 3 次 `succeeded`，逻辑任务最终成功，历史保留 3 条。
- **本机实测**：`final_status: succeeded`，`attempts_used: 3`，`attempt_statuses: ['failed_retryable', 'failed_retryable', 'succeeded']`。

### 场景 2：死信隔离与人工重投恢复（G3/P2-02）
- **怎么演**：
  1. 一个业务开关未修好的任务 `max_attempts=2` 连续失败，试满预算后进入 `dead_letter`；
  2. 死信状态下推进假时钟 10 秒验证 `claim_task` 领不到它；另对一个正常排队任务调 `redrive_task` 验证非死信重投抛 `InvalidTaskStateError` 被拒；
  3. 操作人“值班工程师”执行 `redrive_task(task.id, extra_attempts=2)` 追加预算，同时把业务“修复开关”打开；
  4. 再次运行 Worker 池直到收敛。
- **期望**：重投后预算从 2 变 4，`attempts_used` 保留原值；下一次领取 `attempt_no` 是 **3**（不重新编号）；最终成功且 1、2、3 次历史全保留；审计事件有 `task_redrive` 记录操作人。
- **本机实测**：死信前 `attempts_used: 2 / max_attempts: 2` -> 重投后 `max_attempts: 4`、`actor: 值班工程师`、最终 `succeeded`（`attempts_used: 3`）、`attempt_no_sequence: [1, 2, 3]`、非死信重投被拒 `True`。

### 场景 3：“效果已写但确认丢失”窗口 + 旧凭条拦截（G5/G4）
- **怎么演**：Handler 先调 `EffectSink.record_effect` 提交发票效果，第一次尝试在返回前故意抛 `HandlerTimeoutError("效果已写，返回前确认丢失")`；Worker 把第 1 次记 `timed_out` 并重试，第 2 次调 `record_effect` 得到 `inserted=False`（直接读已存在效果）并成功。最后再拿**第 1 次的旧 `attempt_id`** 分别调 `complete_attempt` 和 `fail_attempt` 尝试篡改终态。
- **期望**：出现第 2 次尝试，但 `effects` 表全局只有 **1 行**且 `effect_key == task.id`；旧 `attempt_id` 的两次补交回调都返回 `False`。
- **本机实测**：尝试序列 `['timed_out', 'succeeded']`（共 2 次），`effects_rows_in_db: 1`、`effect_key_equals_task_id: True`，旧凭条完成/失败回调接受结果均为 `False`。

### 场景 4：运行中取消拦截迟到成功确认（P3-04/G4）
- **怎么演**：任务领取进入 `running` 后执行 `store.cancel_task(task.id, actor="监控页操作员")` 标记取消，模拟慢 Handler 迟到返回成功去调 `complete_attempt`。
- **期望**：取消立即返回 `cancelled`，旧 `attempt_id` 的迟到 `complete_attempt` 返回 `False`，任务终态保持 `cancelled` 不被覆盖。
- **本机实测**：`status_after_cancel: cancelled`、`late_complete_returned: False`、`final_status: cancelled`。
- **边界提醒**：协作式取消**不能强行中止不响应取消的外部进程、阻塞代码或不配合的外部系统**（外部副作用可能仍发生，需业务对账；该反例也有专门测试覆盖）。

### 场景 5：非幂等外部网关反例（诚实边界演示）
- **怎么演**：不用 `EffectSink`，改调一个**完全不认幂等键**的模拟外部扣款网关（每次 `charge` 都往外部账本写一笔新流水号），在同样的“第 1 次外部扣款已发生但确认丢失”窗口触发重试。
- **期望与实测**：任务最终 `succeeded`，尝试状态为 `timed_out -> succeeded`，但**外部账本出现了 2 笔扣款（`external_charge_count: 2`、`external_total_amount: 200`）**。
- **必须记住的结论**：L1 保证的是“**带协作的幂等效果**”——只有下游或接收器以稳定效果键去重时才不重复；L1 **不替任意外部系统保证 exactly-once**。详见 [ADR 0003](decisions/0003-at-least-once-and-effects.md)。

## 3. 可视化交互故障演示（在监控页 + SSE 上现场看）

1. 按 `docs/runbook.md` 第 3 节启动 `L1_ENABLE_WORKERS=1` 的服务并打开 <http://127.0.0.1:8000/>。
2. 创建 `flaky` 任务：看页面 SSE 实时推送把状态从排队推进到“已办成”且尝试次数变为 `3/3`。
3. 创建 `always_fail` 任务：看它进入“死信隔离”，点“人工重投”观察预算增加、尝试序号继续累加。
4. 另开一个终端，在任务执行过程中**重启 Uvicorn 服务**（Ctrl+C 后重新启动同一 `L1_DB_PATH`）：观察监控页右上角自动变成橙色“重连中…”，服务恢复后**不刷新页面**自动变回绿色“实时已连接”，任务列表与尝试历史分毫不差（本机实测截图与记录见 [manual_ui_check.md](manual_ui_check.md)）。
