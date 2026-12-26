# l1-task-center（L1 任务中心）

单进程、本地运行、以 SQLite 为唯一事实来源的异步任务中心。用来验证和演示四件事：**原子领取不撞车、创建与效果幂等、可解释的重试与死信恢复、接口与实时断线恢复**。

> 权威依据：《L1 任务中心：完整项目整理》v1.0 与 `L1-work-breakdown.zh-CN.csv`。本仓库按该工作分解表的 22 个任务项（含可选增强项）推进，**所有已完成项均经过“完成一步 -> 跑 L1 全量 pytest -> 全绿才推进下一步”的门槛自检**。

## 1. 范围与边界（先说清楚不做什么）

- **做**：单 OS 进程内（默认 4 个）asyncio 协程 Worker；SQLite WAL + 独立短连接 `BEGIN IMMEDIATE` 真实竞争领取；幂等创建键 + 请求指纹 SHA-256；尝试令牌（`current_attempt_id`）条件写保护完成/失败确认；错误四类分类、有界指数退避 + full jitter；死信隔离与人工重投审计；受控幂等效果表与“丢失确认窗口”故障注入；固定种子随机状态竞争；最小 JSON API、SSE 断线补偿、中文监控页；令牌桶与 TTL 缓存小练习。
- **不做（属于 L3 或非目标，绝不写成已完成）**：
  - 多 OS 进程 Worker、`kill -9` 后其他进程自动接管 `running` 任务；
  - 租约（lease）、心跳回收、跨进程 fencing token（`attempt_id` 只是单进程内尝试令牌）；
  - 任意外部系统的严格 `exactly-once`（只承诺**配合稳定效果键去重的受控接收器**不重复；对不认幂等键的外部扣款/短信网关，丢失确认窗口会真实重复调用，有专门反例记录）；
  - 协作取消**强行终止**不配合的外部代码（取消只保证状态不被迟到回调改写）；
  - 鉴权、多租户、DAG、Raft 共识、Redis/PostgreSQL/Kafka、前端 React 构建链。

## 2. 一分钟最短路径（新环境照抄即可）

> 环境要求：Windows + **Python 3.12**。推荐使用官方 Python 启动器 `py -3.12` 定位解释器；**避免用裸 `python`**（部分 Windows 机器上它是 Microsoft Store 别名）。

先用 `git clone` 或下载 ZIP 解压本项目，然后在 **PowerShell 中进入项目根目录**，执行：

```powershell
Set-Location <你的项目目录>
$root = (Get-Location).Path

# 1) 临时文件与 pip 缓存固定在 E 盘
$env:TEMP = "$root\_tmp\temp"; $env:TMP = "$root\_tmp\temp"; $env:PIP_CACHE_DIR = "$root\_tmp\pip-cache"
New-Item -ItemType Directory -Force -Path $env:TEMP, $env:TMP, $env:PIP_CACHE_DIR | Out-Null

# 2) 创建虚拟环境并安装测试与 Web 依赖（用 py -3.12 调用 Python 3.12）
if (-not (Test-Path "$root\.venv\Scripts\python.exe")) { py -3.12 -m venv "$root\.venv" }
$py = "$root\.venv\Scripts\python.exe"
& $py -m pip install --cache-dir "$root\_tmp\pip-cache" "pytest>=8.0" "fastapi>=0.110" "uvicorn>=0.29" "httpx>=0.27"

# 3) 运行全量测试（含并发竞争、故障注入、随机种子、SSE/页面、1000 任务压测）
$env:PYTHONIOENCODING = 'utf-8'
& $py -m pytest -q --no-header --tb=short

# 4) 启动带 4 个后台 Worker 的服务并打开中文监控页 http://127.0.0.1:8000/
$env:PYTHONPATH = $root
$env:L1_ENABLE_WORKERS = "1"
$env:L1_DB_PATH = "$root\_tmp\server_tasks.db"
& $py -m app.api
```

详细运行、排障与命令手册见 **[docs/runbook.md](docs/runbook.md)**。

## 3. 阶段验收门禁规则（严格执行）

1. 每完成一个小任务后，必须运行 L1 **全量** `pytest`（不能只跑新增测试）。
2. **全量测试全部通过后才允许进入下一步**。
3. 未通过前原地重做/修复当前步骤并重跑全量，严禁红灯推进。

## 4. 一键验证与演示入口

所有命令默认在 `E:\TraeArtifacts\l1-task-center` 下使用 `.venv\Scripts\python.exe` 执行：

| 入口 | 说明 | 输出位置 |
| --- | --- | --- |
| `pytest` | 全量自动测试（存储、并发、状态机、退避、执行器、效果故障注入、随机种子、API、SSE、页面、压测、TTL/令牌桶） | 终端输出（约 5 分钟，勿设过小超时） |
| `scripts/load_demo.py` | **P2-06 / G1 压测**：默认 4 Worker × 1000 任务 × 3 种子（`11,22,33`）全新库重复，硬核验各执行一次、零丢失零重复 | `docs/load_results/` JSON（含 `latest_summary.json` 与历史快照）+ 终端表格 |
| `scripts/benchmark_workers.py` | **P4-01 基线**：单 Worker vs 4 Worker 在轻任务与异步 I/O 等待两种模式下的吞吐与延迟对比 | `docs/benchmark_results/` + [docs/verification.md](docs/verification.md) |
| `scripts/fault_demo.py` | **故障演示**：重试成功、死信人工重投、丢失确认效果唯一、取消拦截、非幂等外部反例 | [docs/fault_demo.md](docs/fault_demo.md) + `docs/fault_demo_results/` JSON |
| `tests/test_randomized.py --seed 4242` | 单独重放任意随机种子序列（失败时自动打印种子和重放命令） | 终端输出 |
| `scripts/showcase.py` | 生成面向非技术读者的中文图文成果网页报告 | [docs/l1-showcase.html](docs/l1-showcase.html) |

### 当前验证状态

- **最终全量回归：`304 passed`（298.80 秒，全部通过，0 失败 0 跳过）**；CSV 全部 **22 个任务项**（含可选项）完成，G1–G6 均有最近一次通过证据。
- 最近一次全量回归数字、G1–G6 证据矩阵、多种子压测（种子 11/22/33 各 1000 任务全 PASS）与基线表格统一记录在 **[docs/verification.md](docs/verification.md)**。
- 中文监控页真实浏览器手工检查（含 30 秒真实断线自动重连、死信人工重投与刷新恢复及 5 张截图）见 **[docs/manual_ui_check.md](docs/manual_ui_check.md)**。

### 任务生命周期一览（GitHub 原生 Mermaid 图）

```mermaid
stateDiagram-v2
    [*] --> pending: 幂等创建 (201)
    pending --> running: 叫号领取 (原子事务+新凭条)
    running --> succeeded: complete_attempt (凭条匹配)
    running --> retrying: fail_attempt (可重试/超时, 退避)
    retrying --> running: 退避到点叫号
    running --> dead_letter: 永久失败或预算耗尽
    dead_letter --> pending: redrive_task (人工重投, 追加预算)
    pending --> cancelled: cancel_task (立即取消)
    running --> cancelled: cancel_task (旧凭条迟到回调被拒)
    succeeded --> [*]
    cancelled --> [*]
```

## 5. 架构与关键保证（3 分钟读懂）

- **原子领取（`app/store.py`）**：每次操作新建短连接、`BEGIN IMMEDIATE`；选行、插入 `running` 尝试、递增 `attempts_used`、指向新 `current_attempt_id`、写 `task_claimed` 事件全部在**同一事务**提交后才返回。不依赖进程内锁，Worker 通过 `asyncio.to_thread` 在独立连接上真实抢 SQLite 写锁。
- **尝试令牌防覆盖**：只有 `tasks.status='running'` 且 `current_attempt_id == attempt_id` 且对应 attempt 也是 `running` 时，`complete_attempt`/`fail_attempt` 才生效，否则返回 `False` 零写入。重试、重投、取消后旧凭条立即作废。部分唯一索引保证单任务最多 1 个 running 尝试、最多 1 个 succeeded 尝试。
- **错误分类与退避（`app/policy.py`）**：`retryable`/`timeout`（含超时与结果未知，记录为 `timed_out`）按 `min(cap, base*2^(n-1))` 上限取 full jitter 重试；`permanent` 直接死信；`infrastructure`（SQLite BUSY 等）不耗业务预算。Worker 确认写库遇 BUSY 做安全重试与幂等核对。
- **受控效果幂等（`app/effects.py`）**：`effects` 表 `effect_key` 主键 + `task_id` 唯一约束；所有尝试与重投共用 `stable_effect_key == task.id`；首次写入结果不被后续重放覆盖（详见 ADR 0003）。
- **接口与实时恢复（`app/api.py`、`app/sse.py`）**：REST 只做校验、调 `store` 公开方法与错误码映射（`201/200/400/404/409`），绝不直接 SQL 写表；SSE 从持久化 `events` 表读取，支持 `Last-Event-ID`/`after_seq` 断点续传；监控页遵循“先拉数据库快照、SSE 只作变更提醒、断线重连重拉快照”的原则，连接不是事实来源。

## 6. 目录结构

```text
app/            model / store / clock / errors / policy / executor / handlers / effects / api / sse / limiter（纯标准库核心 + FastAPI 接口层）
migrations/     001_init.sql（建表、唯一约束、部分唯一索引、死信视图）
labs/           ttl_cache.py 与自写说明（可选练习）
web/            index.html / app.js / style.css（原生中文监控页）
scripts/        load_demo.py / benchmark_workers.py / fault_demo.py / showcase.py
tests/          全部 pytest 测试与不变量检查器（含可打印重放种子）
docs/           contract.md（契约）、verification.md（验证与基线）、runbook.md（运行手册）、
                fault_demo.md / manual_ui_check.md、decisions/0001~0003 ADR、实测 JSON 与截图
```

## 7. 三份关键决策记录（ADR）与核心文档

- [ADR 0001：单进程边界与短连接 SQLite 事务](docs/decisions/0001-single-process-boundary.md)
- [ADR 0002：独立短连接 SQLite（BEGIN IMMEDIATE）与尝试令牌](docs/decisions/0002-sqlite-and-attempt-token.md)
- [ADR 0003：至少一次尝试执行 + 协作式一次效果（非任意外部 Exactly-Once）](docs/decisions/0003-at-least-once-and-effects.md)
- [领域契约 contract.md](docs/contract.md) · [运行手册 runbook.md](docs/runbook.md) · [验证与基线 verification.md](docs/verification.md) · [故障演示说明 fault_demo.md](docs/fault_demo.md)
