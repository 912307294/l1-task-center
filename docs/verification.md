# L1 验证与性能基线记录（`docs/verification.md`）

本文件汇总本机真实运行的验证证据与性能基线。**正确性门槛（G1–G6、零重复、零丢失）是硬通过条件；吞吐与延迟数字仅为本机参考观察，不设最低吞吐硬指标，不构成通用吞吐承诺。**

## 1. 测试与运行环境

| 项目 | 值 |
| --- | --- |
| Python | 3.12.10（`C:\Users\swift\AppData\Local\Programs\Python\Python312\python.exe` 建 `.venv`） |
| SQLite | 3.49.1（WAL 模式，`synchronous=NORMAL`，`busy_timeout=5000ms`，独立短连接 `BEGIN IMMEDIATE`） |
| 操作系统 | Windows-11-10.0.26300-SP0（原生 Windows，非 WSL） |
| CPU 逻辑核数 | 16 |
| 存储位置 | E 盘（`E:\TraeArtifacts\l1-task-center`），临时 DB/缓存/临时目录均位于仓库 `_tmp` |
| Web 依赖（API/监控页用） | FastAPI 0.168.5、Starlette 1.11.2、Uvicorn 0.58.0、httpx 0.29.0（仅 P3 接口与测试使用；核心包不依赖 Web 库） |

## 2. P2-06：1000 任务压力脚本（对应门槛 G1）

- 入口：`scripts/load_demo.py`（默认 `4` 个 asyncio Worker、`1000` 逻辑任务、`seeds="11,22,33"` 多种子全新数据库重复）。
- 运行方式：`.venv\Scripts\python.exe scripts\load_demo.py`（默认即 4 Worker × 1000 任务 × 3 个种子）。
- 结果落盘：机器可读 JSON 写入 `docs/load_results/`（`latest_summary.json` 最新指针 + `summary_<时间戳>.json` 历史汇总不覆盖 + `load_seed_<种子>_<时间戳>.json` 单种子记录）。
- 单次压力硬核验（14 项全部通过才返回 `passed=True`，否则抛 `AssertionError` 非零退出）：
  - 16 线程并发创建 `1000` 个互异已到期任务，全部 `created=True` 且 `idempotency_key` 无重复；
  - Handler 总调用次数恰好 `1000`，每个任务被调用次数最大值恰好 `1`（`max_calls_per_task == 1`）；
  - 数据库 `tasks` 恰好 `1000` 行且全部 `succeeded`、`attempts_used` 全部为 `1`、`attempts` 总数恰好 `1000`；
  - `pending`/`running`/`retrying`/`cancelled`/`dead_letter` 与 `running` 尝试残留全部为 `0`；
  - 受控效果表 `effects` 恰好 `1000` 行（每个稳定效果键 `task.id` 恰好一行）；
  - 执行器 `failed`/`timeouts`/`unknown_handlers` 为 `0`，`PRAGMA integrity_check = 'ok'`。
- 最近一次完整运行结果：见第 5 节（P4-03 最终回归统一实测记录）以及 `docs/load_results/latest_summary.json`。

## 3. P4-01：单 Worker vs 四 Worker 本机基线测量

- 测量入口：`scripts/benchmark_workers.py`（默认 `--tasks 400 --seeds 101,202 --io-delay-ms 20`）。
- 原始机器可读 JSON：`docs/benchmark_results/latest_benchmark.json`（最新指针）与同目录带时间戳历史文件。
- 本次正式测量配置：每种模式、每个种子使用**全新 SQLite 数据库**，同 `(mode, seed)` 下 1 Worker 与 4 Worker 的投递顺序与任务参数完全相同（同一 `random.Random(seed)` 打乱顺序）。
  - `light` 模式：Handler 仅 `await asyncio.sleep(0)` 让出事件循环后立即返回（测量纯调度与 SQLite 短事务开销）。
  - `io_wait` 模式：Handler 内 `await asyncio.sleep(0.02)`（20ms 异步让出，模拟外部 I/O 等待，不访问外网）。

### 3.1 正确性门槛（先于性能判断，全部通过）

| 检查项 | 结果 |
| --- | --- |
| 全部 8 轮（2 模式 × 2 Worker 数 × 2 种子）任务数 | 每轮 400 个逻辑任务，合计 3200 次逻辑执行 |
| 任务最终状态 | 8 轮全部为 `succeeded`（成功率 100%） |
| 领取与执行恰好一次 | 每轮 `handler_calls == 400`，每任务被 Handler 调用 `1` 次，`attempts_used == 1`，`attempts` 行数 `== 400` |
| 执行器错误 | 所有轮次 `failed = 0`、`timeouts = 0`、`stale_ignored = 0`、`infra_errors = 0`，非终态残留 `0` |
| 门槛结论 | **全部通过（`all_correctness_passed = true`）** |

### 3.2 性能观察基线表（均值，2 个种子 101/202）

| Handler 模式 | Worker 协程数 | 轮数 | 平均执行耗时 (s) | 平均吞吐 (任务/s) | 总延迟 p50 (ms) | 总延迟 p95 (ms) | 4v1 吞吐加速比 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `light`（仅 `sleep(0)`） | 1 | 2 | 21.973 | 18.208 | 12,467.3 | 21,225.3 | — |
| `light`（仅 `sleep(0)`） | 4 | 2 | 7.053 | 56.727 | 5,054.5 | 6,933.0 | **3.116×** |
| `io_wait`（`sleep(20ms)`） | 1 | 2 | 29.517 | 13.552 | 16,099.5 | 28,235.2 | — |
| `io_wait`（`sleep(20ms)`） | 4 | 2 | 7.984 | 50.098 | 5,671.3 | 7,945.2 | **3.697×** |

单轮明细补充（全部摘自 `latest_benchmark.json`）：

| 模式 | Worker 数 | Seed | 并发入队 400 任务耗时 (s) | 纯执行耗时 (s) | 本轮吞吐 (/s) | Handler 内部耗时 p50 / p95 (ms) | 错误计数（failed/timeout/stale/infra） |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| light | 1 | 101 | 3.029 | 21.669 | 18.459 | 0.013 / 0.020 | 0 / 0 / 0 / 0 |
| light | 4 | 101 | 2.991 | 7.171 | 55.780 | 0.017 / 0.077 | 0 / 0 / 0 / 0 |
| light | 1 | 202 | 3.050 | 22.276 | 17.957 | 0.013 / 0.018 | 0 / 0 / 0 / 0 |
| light | 4 | 202 | 2.976 | 6.935 | 57.675 | 0.017 / 0.078 | 0 / 0 / 0 / 0 |
| io_wait | 1 | 101 | 3.016 | 29.607 | 13.510 | 20.594 / 25.179 | 0 / 0 / 0 / 0 |
| io_wait | 4 | 101 | 3.144 | 7.962 | 50.236 | 14.201 / 21.783 | 0 / 0 / 0 / 0 |
| io_wait | 1 | 202 | 2.960 | 29.427 | 13.593 | 21.020 / 25.218 | 0 / 0 / 0 / 0 |
| io_wait | 4 | 202 | 2.993 | 8.006 | 49.960 | 13.812 / 23.713 | 0 / 0 / 0 / 0 |

> **延迟口径说明**：表中 `latency_ms` 是 `tasks.finished_at_ms - tasks.created_at_ms`，即从任务写入数据库到确认完成的**排队 + 执行总延迟**。由于任务是用 16 线程并发在约 3 秒内陆续写入的，最早写入的任务会等全部入队完成后才开始被大量领取，所以 p50/p95 包含了约 3 秒的入队窗口（特别是 1 Worker 串行处理时，越早创建的任务排得越久，p95 达到 21~28 秒）。

### 3.3 结果解释（为什么 4 协程 Worker 在本机有明显加速）

1. **SQLite 只串行化“写事务持锁段”，不串行化全部连接开销**：`claim_task`/`complete_attempt` 都在独立短连接上执行 `BEGIN IMMEDIATE`，同一时刻确实只有一个写者能持有写锁；但 Worker 的领取与确认通过 `asyncio.to_thread` 放到线程池执行，多个 Worker 的**连接建立、PRAGMA 设置、事务准备与关闭文件句柄**等系统开销可以并行重叠。本机 E 盘单次短连接的固定开销远大于纯写页时间，4 个协程把这部分开销并行摊开后吞吐提升明显。
2. **Handler 的异步等待释放执行位置**：`io_wait` 模式下 Handler 有 20ms 的 `asyncio.sleep` 让出时间，单协程 Worker 在这段时间只能干等（执行链完全串行，400 个任务光 Handler 等待就至少 `400 × ~20ms ≈ 8s`，实测纯执行约 29.5s）；4 个协程 Worker 可以让 4 个任务的 Handler 等待互相重叠，并在等待窗口去领取其他到期任务，因此 `io_wait` 加速比（3.70×）高于纯轻任务的 3.12×。
3. **为什么这不构成“通用吞吐承诺”**：以上数字只代表本机 E 盘、16 逻辑核、上述 Handler 模型与当前 `poll_interval_ms`/`synchronous` 配置下的观察值。如果 Handler 变成真正占用 CPU 的同步重计算、或外部网络延迟很长、或磁盘写延迟变化，瓶颈会转移到 CPU 或外部系统；L1 刻意**不设最低吞吐硬指标**，正确性永远优先于速度数字。

## 4. 核心正确性门槛速查（G1–G6）

各门槛对应的自动化测试与脚本位置，最近一次全量回归结果见第 5 节及 `pytest` 输出。

| 门槛 | 验证内容 | 主要验证载体 |
| --- | --- | --- |
| G1 原子领取与 1000 任务 | 4 Worker 真实独立连接竞争、1000 任务各执行一次、零丢失零重复、多 seed 全新库 | `scripts/load_demo.py` + `tests/test_load_demo.py` + `tests/test_claim_concurrency.py` |
| G2 创建幂等 | 顺序/并发重放同键同指纹只有 1 行返回同 id；同键改 payload/priority 等任一语义字段返回冲突 | `tests/test_enqueue_idempotency.py` + `tests/test_api.py` |
| G3 优先级与预算 | 假时钟混合优先级、前两次失败第三次成功、永远失败耗尽进死信；退避符合种子策略；锁冲突/等待不耗预算 | `tests/test_retry_policy.py`（`test_g3_*`） |
| G4 状态竞争 | 旧尝试/迟到确认在重试、完成、重投、取消后被拒；终态不被普通回调改写；每步不变量 | `tests/test_state_transitions.py`、`tests/test_randomized.py`、`tests/test_cancel.py`、`tests/test_executor.py` |
| G5 效果唯一 | 效果已写但确认丢失/协程被取消后第二次尝试成功，效果表仅一个稳定键一行；非幂等外部反例有记录 | `tests/test_effect_idempotency.py` + ADR 0003 |
| G6 接口与实时恢复 | 反复断开/重连 SSE 或关闭页面后最终状态与数据库一致；无页面连接结果不变；创建幂等与人工重投 HTTP 语义 | `tests/test_sse.py`、`tests/test_api.py`、`tests/test_web.py` + `docs/manual_ui_check.md` |

## 5. P4-03 最终回归与重复运行记录（最终实测证据）

### 5.1 最终全量 `pytest` 回归（最近一次完整运行）

- 执行命令：`.venv\Scripts\python.exe -m pytest -q --no-header --tb=short`（在 E 盘仓库根目录，`TEMP`/`TMP` 位于 `_tmp/temp`，无任何并发压测同时抢资源）。
- **最终结果**：**`304 passed, 1 warning in 298.80s (0:04:58)`** —— **304 项全部通过（0 failed、0 error、0 skipped）**。
- 唯一 warning 为第三方 Starlette 1.11 提示 `httpx` with `starlette.testclient` 将弃用的依赖弃用提醒，不影响测试断言或功能行为。
- 此前各小任务均单独通过全量门禁自检（最终连续门禁轨迹：`212 -> 219 -> 230 -> 234 -> 240 -> 296 -> 299 -> 301 -> 303 -> 304 passed`）。

### 5.2 多种子 1000 任务压力脚本正式运行（P2-06 / G1）

- 执行命令：`.venv\Scripts\python.exe scripts\load_demo.py`（默认 4 Worker × 1000 逻辑任务，`seeds = 11, 22, 33`，每个种子全新独立数据库）。
- 运行批次时间（UTC）：`2026-12-26T08:00:05Z`（本地 `2026-12-26 16:00:05`），`all_passed = true`。
- 机器可读结果文件：
  - 最新指针：`docs/load_results/latest_summary.json`；
  - 不覆盖历史汇总：`docs/load_results/summary_20261226_160005.json`（以及同批历史文件）；
  - 单种子明细：`docs/load_results/load_seed_11_*.json`、`load_seed_22_*.json`、`load_seed_33_*.json`。

| 随机种子 | 逻辑任务数 | Worker 协程数 | 16 线程并发入队耗时 (s) | 4 Worker 执行耗时 (s) | 执行吞吐 (任务/s) | Handler 调用总次数 / 单任务最大调用次数 | 成功任务 / 效果表行数 | 总延迟 p50 / p95 (ms) | 错误计数（failed/timeout/stale/infra/重复任务） | 结果 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |
| 11 | 1000 | 4 | 7.023 | 24.262 | 41.22 | 1000 / 1 | 1000 / 1000 | 15,869.5 / 23,499.3 | 0 / 0 / 0 / 0 / 0 | **PASS** |
| 22 | 1000 | 4 | 7.017 | 24.943 | 40.09 | 1000 / 1 | 1000 / 1000 | 16,216.0 / 24,387.9 | 0 / 0 / 0 / 0 / 0 | **PASS** |
| 33 | 1000 | 4 | 7.115 | 24.176 | 41.36 | 1000 / 1 | 1000 / 1000 | 15,631.0 / 23,584.1 | 0 / 0 / 0 / 0 / 0 | **PASS** |

> 延迟口径：`finished_at_ms - created_at_ms`，包含约 7 秒的并发入队窗口（早期创建的任务排队等入队结束和 Worker 领取）；14 项硬核验（全 succeeded、`attempts_used` 全 1、无 running/非终态残留、效果 1000 行、`integrity_check='ok'`）全部通过。此外 `pytest` 内的 `tests/test_load_demo.py::test_g1_1000_tasks_four_workers_exactly_once` 也在每次全量门禁中独立跑了一次 1000 任务真实压测并通过。

### 5.3 故障演示正式运行（P4-02 / P4-03）

- 执行命令：`.venv\Scripts\python.exe scripts\fault_demo.py`（结果 JSON：`docs/fault_demo_results/latest_fault_demo.json`）。
- 可重复性修复与验证：P4-03 检查中发现同一默认目录第二次运行旧脚本会命中上一轮遗留的 `idempotency_key` 导致拿到旧任务，已修复为**每次运行前自动清理各场景临时数据库文件（含 WAL/SHM）**，并补充了“同一目录连续运行两次全部 PASS”的自动测试 `test_fault_demo_repeatable_in_same_directory`。修复后默认目录连跑两次 CLI 均全过，且全量回归包含该测试。
- 5 个场景实测结果：
  1. 临时故障重试恢复：`succeeded`，尝试状态 `failed_retryable -> failed_retryable -> succeeded`（3 次尝试）。
  2. 死信与人工重投恢复：死信前 `2/2`，`值班工程师` 重投后预算 `4`、最终 `succeeded`（`attempts_used=3`），编号 `[1, 2, 3]` 连续，非死信重投被拒。
  3. 丢失确认窗口效果幂等与旧凭条：`timed_out -> succeeded`（2 次尝试），`effects` 表仅 `1` 行且 `effect_key == task.id`，旧凭条迟到完成/失败均返回 `False`。
  4. 运行中取消拦截：取消后 `cancelled`，迟到 `complete_attempt` 返回 `False`，终态保持 `cancelled`。
  5. 非幂等外部反例：任务虽 `succeeded`，外部账本却真实产生 **2 笔**扣款（总额 200），如实记录 L1 只承诺协作式效果幂等。

### 5.4 G1–G6 门槛最近一次通过证据对照表

| 门槛 | 最近通过证据（本次全量 304 passed 内 + 正式脚本实测） | 状态 |
| --- | --- | --- |
| **G1 原子领取与 1000 任务** | `tests/test_load_demo.py::test_g1_1000_tasks_four_workers_exactly_once`（本次全量通过）+ 正式 `load_demo.py` 种子 `11/22/33` 三轮全新库各 1000 任务全 PASS（上表）+ `tests/test_claim_concurrency.py` 多连接竞争 | **PASS** |
| **G2 创建幂等** | `tests/test_enqueue_idempotency.py`（顺序/并发同键重放与同键改 payload/priority 等冲突）+ `tests/test_api.py`（HTTP 201/200/409） | **PASS** |
| **G3 优先级与预算** | `tests/test_retry_policy.py` 的 `test_g3_priority_retry_budget_and_dead_letter_deterministic_gate`（多种子）及 `tests/test_executor.py`（退避重试与耗尽死信） | **PASS** |
| **G4 状态竞争** | `tests/test_state_transitions.py`（含重投迟到凭条）、`tests/test_randomized.py`（多 seed 单步 oracle + 并发风暴每步/快照检查）、`tests/test_cancel.py`（取消混战） | **PASS** |
| **G5 效果唯一与非幂等反例** | `tests/test_effect_idempotency.py`（异常确认丢失、真实协程取消、外部取消、重投多轮效果恒 1 行 + 非幂等外部网关真实重复扣款反例） | **PASS** |
| **G6 接口与实时恢复** | `tests/test_sse.py`（先快照后增量、断线 `Last-Event-ID` 续传、无连接期间结果不变）+ `tests/test_api.py` + `tests/test_web.py` + **真实浏览器手工检查** [manual_ui_check.md](manual_ui_check.md)（30 秒真实进程断线不刷新自动重连、F5 恢复） | **PASS** |

## 6. 范围复盘与遗留限制清单（P4-03 诚实声明）

### 6.1 工作分解表完成情况

CSV 全部 **22 个任务项**（P0-01~P4-03，含“必须”11 项、“应当”7 项、可选 2 项，其中可选 `P3-04` 协作取消与 `P3-06` TTL 缓存也已一并完成）**均已实现并通过门禁自检**；G1–G6 全部具备自动化测试或重复运行脚本证据，最近一次全量 `pytest` **304 项全绿**。

### 6.2 明确遗留的限制与非目标（未解决且不属于 L1 范围，均非阻塞缺陷）

1. **进程被强杀后的 `running` 恢复不在 L1 边界内**：如果整个 OS 进程被 `kill -9` 强杀（非 API/服务优雅重启），数据库里已提交的 `running` 尝试会留在 `running` 状态，L1 没有租约（lease）、心跳回收或跨进程 fencing 机制自动把它拉回队列。这是计划明确划给 **L3** 的问题，本仓库**不宣称已实现**进程崩溃接管。
2. **任意外部系统不保证 `exactly-once`**：只有配合稳定效果键（`task.id`）去重的受控效果接收器（`EffectSink`）能保证效果表只有 1 行。对不认幂等键的外部服务（外部扣款、外部短信等），在“效果已发生但确认丢失”窗口重试会真实重复调用（已有反例测试与场景 5 记录）。真实接入外部系统时须使用对方幂等键 API 或业务对账。
3. **协作式取消不能强行终止不配合的外部代码**：取消能保证 `tasks.status` 变为 `cancelled` 并拒绝旧尝试迟到回调改写任务状态，但如果外部子程序阻塞且忽略取消信号，它在外部系统里仍可能把活干完；L1 管不到外部副作用本身。
4. **单进程内共享的限流器与缓存**：`TokenBucketLimiter` 与 `TtlCache` 只保证单 OS 进程内的限流/缓存一致性，不宣称跨进程全局限流或分布式缓存。
5. **SQLite 与单机容量边界**：当前为单机单库文件（本机 E 盘实测 4 Worker 1000 任务纯执行吞吐约 40~41 任务/s，1v4 轻任务约 18/s 与 57/s），未做多租户隔离、跨机分片或 PostgreSQL/Redis 横向扩展；SSE 读取持久化 `events` 表（当前不做事件过期裁剪，长期海量运行需归档策略，属于后续扩展）。
6. **Windows 特有细节**：原生 Windows 不支持 POSIX `kill -9`/`SIGSTOP` 实验；亚毫秒非零 `asyncio.sleep` 受 Windows 定时器粒度影响，因此脚本使用 `sleep(0)` 让出与可控的 `io_delay_ms` 参数，基线数字均为本机实测观察而非通用吞吐承诺。
7. **第三方依赖非阻塞提示**：Starlette 1.11 对 `starlette.testclient` 使用 `httpx` 发出 1 条弃用警告（未来 Starlette 将切换 `httpx2`），当前所有 API/SSE/页面测试全部真实通过，不影响 L1 正确性。
