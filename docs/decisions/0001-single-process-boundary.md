# 0001. 单进程边界与短连接 SQLite 事务

- 状态：已采纳（P0-01）
- 日期：2026-12-23
- 对应任务：P0-01、P0-02

## 背景

L1 的目标是练熟三件事：多个执行者安全领取同一批任务、重复创建和重复执行不产生重复结果、失败后按规则重试并进入明确的死信状态。参考项目 TaskForge 用单条 SQLite 连接加 `asyncio.Lock` 串行化数据库访问，不能证明真实竞争下的并发正确性；把 Worker 当作独立 OS 进程来做 `kill -9` 接管，又会把问题域推向租约与跨进程 fencing。

## 决策

1. **部署与并发模型固定为单个 OS 进程**：一个 asyncio 事件循环、最多一个 FastAPI/Uvicorn 服务、默认四个 asyncio Worker 协程。Worker 是协程，不是子进程。
2. **SQLite 是唯一事实来源**：核心状态、尝试历史、受控效果、事件全部持久化在 E 盘本地 SQLite 文件（WAL 模式、`synchronous=NORMAL` 默认并支持显式 `FULL`、`foreign_keys=ON`）。`NORMAL` 在 WAL 下保证进程退出/重启不丢已提交事务，契合 L1 的单进程存活边界；整机断电级 fsync 不纳入 L1 默认成本（本机实测 `FULL` 每次提交约 6.3 ms，`NORMAL` 约 0.024 ms）。内存缓存、SSE 推送和页面显示都不是事实来源。
3. **数据库访问不共享长连接、不用进程内锁伪装并发**：每次创建、领取或状态转换都在短生命周期工作线程（asyncio 侧通过 `asyncio.to_thread`）中打开独立的 `sqlite3` 连接，执行 `BEGIN IMMEDIATE` 短写事务，提交或回滚后立即关闭连接。Handler 的慢操作和 `asyncio.sleep` 一律在数据库事务之外。
4. **锁冲突与业务失败分离**：`busy_timeout` 用于等待正常竞争；超出等待仍返回的 `SQLITE_BUSY` 属于基础设施暂时受挫，存储层在全新连接上整体重试短事务，已回滚事务不留下尝试行、不递增 `attempts_used`，也不产生事件。它绝不进入 Handler 失败分类、不消耗业务尝试预算。
5. **同一任务互斥靠数据库不变量与条件写**：部分唯一索引保证每任务最多一个 `running` 尝试和最多一个 `succeeded` 尝试；所有完成/失败确认都校验 `tasks.status='running' AND tasks.current_attempt_id=:attempt_id` 且尝试自身仍为 `running`。

## 明确非目标（留给 L3 或其他等级）

- 多进程 Worker、`kill -9` / `SIGSTOP` 实验、进程崩溃后的接管与恢复；
- 租约（lease）、心跳回收、跨进程 fencing token、僵尸写入防护（L3）。本项目的 `attempt_id` 条件写只防单进程内的迟到/旧尝试回调，不宣称跨进程 fencing；
- Raft 选举或共识；
- 任意外部系统的严格 exactly-once（只承诺受控幂等效果表 `effect_key` 唯一）；
- 鉴权、多租户（幂等键只在单库范围唯一）、DAG 工作流、Redis / PostgreSQL / Kafka；
- Windows 上原生不支持的 POSIX 信号实验。

## 后果

- 优点：并发正确性可以在单机上用多连接竞争、故障注入和确定性时钟直接验证；核心包零第三方依赖、可脱离 FastAPI 独立导入和测试；无跨进程恢复包袱。
- 代价与已知限制：单进程被强杀时，处于 `running` 的任务不会自动恢复（明确留给 L3）；SQLite 单写者限制写吞吐上限，因此必须保持写事务短小，并把性能数字作为基线观察而非硬指标。
- **Windows 短连接的真实成本（本机实测，E 盘 WAL）**：复用同一连接的短写事务约 2.07 ms；每次 `open + tx + close` 在有其他连接常驻保持 WAL 文件存活时约 10.65 ms；若每次关闭都是最后一个连接，触发关闭时 checkpoint 与 `-shm`/锁清理，约 29.29 ms。并发多连接真实竞争时该开销叠加，说明“每次领取新开短连接”在 Windows 上吞吐不高。契约仍坚持短连接（避免跨线程共享连接与隐藏进程内锁），不偷偷改成单长连接 + 全局锁；后续测量报告（P4-01）应把这一 OS/文件系统因素与调度逻辑开销分开解释。
- 环境约束：Python 固定 3.12（显式使用 `C:\Users\swift\AppData\Local\Programs\Python\Python312\python.exe`，绕过 Windows Store 的 `python` 别名）；仓库、`.venv`、pip/pytest 缓存与临时数据库全部放在 `E:\TraeArtifacts\l1-task-center` 下。
