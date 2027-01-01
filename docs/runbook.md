# L1 任务中心运行手册（Runbook）

适用对象：需要在新环境把 L1 跑起来、做验证、看监控页、复现故障与压测的人（PowerShell 5 / Windows 原生示例）。  
核心原则：**所有项目文件、虚拟环境、缓存、临时库一律放在 E 盘仓库内**（`E:\TraeArtifacts\l1-task-center` 及其 `_tmp` 子目录），不往 C 盘塞依赖和缓存。

---

## 1. 环境准备（新机器从零开始）

### 1.1 前提
- Python **3.12**（本机显式路径：`C:\Users\swift\AppData\Local\Programs\Python\Python312\python.exe`）。
- **不要直接用裸 `python`**（在部分 Windows 机器上它是 Microsoft Store 别名，运行会弹商店或报错）。统一用显式解释器路径创建虚拟环境。

### 1.2 一键建环境与安装依赖（PowerShell）
用 `git clone` 或下载 ZIP 解压本仓库后，在 **PowerShell 中进入克隆下来的项目根目录**，执行：

```powershell
Set-Location <你的项目目录>
$root = (Get-Location).Path

# 所有临时文件与缓存固定在 E 盘
$env:TEMP = "$root\_tmp\temp"
$env:TMP = "$root\_tmp\temp"
$env:PIP_CACHE_DIR = "$root\_tmp\pip-cache"
New-Item -ItemType Directory -Force -Path $env:TEMP, $env:TMP, $env:PIP_CACHE_DIR | Out-Null

# 创建虚拟环境（用官方 py -3.12 启动器；若已存在则跳过）
if (-not (Test-Path "$root\.venv\Scripts\python.exe")) {
    py -3.12 -m venv "$root\.venv"
}
$py = "$root\.venv\Scripts\python.exe"

# 安装测试与 Web 依赖（核心包本身只依赖标准库，但全量 pytest 包含 API/SSE 测试，故需要安装 web 依赖）
& $py -m pip install --cache-dir "$root\_tmp\pip-cache" "pytest>=8.0" "fastapi>=0.110" "uvicorn>=0.29" "httpx>=0.27"
```

> 可选等价方式：`& $py -m pip install --cache-dir "$root\_tmp\pip-cache" -e "$root[dev,web]"`（`pyproject.toml` 已声明 `dev` 与 `web` extras 与 `app`、`labs` 包）。

---

## 2. 跑测试自检（门禁命令）

```powershell
$root = 'E:\TraeArtifacts\l1-task-center'
$py = "$root\.venv\Scripts\python.exe"
$env:TEMP = "$root\_tmp\temp"; $env:TMP = "$root\_tmp\temp"; $env:PYTHONIOENCODING = 'utf-8'
Set-Location $root

# 全量测试（--basetemp 已在 pyproject.toml 固定到 _tmp/pytest）
# 本机全量 300+ 项约 280–300 秒，PowerShell 执行时请勿设置小于 5 分钟的超时
& $py -m pytest -q --no-header --tb=short
```

常用快速定位：
- 只跑存储与幂等：`& $py -m pytest tests/test_store_init.py tests/test_enqueue_idempotency.py`
- 只跑执行器与重试效果：`& $py -m pytest tests/test_executor.py tests/test_effect_idempotency.py`
- 只跑 API/SSE/页面：`& $py -m pytest tests/test_api.py tests/test_sse.py tests/test_web.py`
- 跑随机不变量测试（默认多种子）：`& $py -m pytest tests/test_randomized.py`

---

## 3. 启动服务与打开中文监控页

### 3.1 带后台 4 个 Worker 的完整模式（推荐用于看实时任务执行）

默认 `app.api:app` 读取环境变量决定是否启动后台 Worker（**不设时默认为 0，即 API 只收单不自动执行**）。要让页面上创建的任务立刻被 4 个协程 Worker 领走执行，请设置 `L1_ENABLE_WORKERS=1`：

```powershell
$root = 'E:\TraeArtifacts\l1-task-center'
Set-Location $root
$env:PYTHONPATH = $root
$env:PYTHONIOENCODING = 'utf-8'
$env:L1_DB_PATH = "$root\_tmp\server_tasks.db"   # 指定 E 盘数据库文件（可选，默认 _tmp/runtime_api.db）
$env:L1_API_PORT = "8000"                        # 可选，默认 8000
$env:L1_ENABLE_WORKERS = "1"                     # 关键：启动后台 4 个协程 Worker 自动执行

& "$root\.venv\Scripts\python.exe" -m app.api
# 也可以用 uvicorn：& "$root\.venv\Scripts\python.exe" -m uvicorn app.api:app --host 127.0.0.1 --port 8000
```

### 3.2 打开浏览器
- 监控台页面：<http://127.0.0.1:8000/> （标题“L1 任务中心 · 监控台”）
- OpenAPI 交互文档：<http://127.0.0.1:8000/docs>
- 健康检查：<http://127.0.0.1:8000/healthz>

### 3.3 页面上怎么玩
1. **看状态与重试**：下拉选“前两次失败后成功 flaky”，点“创建演示任务”——几秒内能看到状态从排队/执行变成重试中，最后变成“已办成”（尝试次数 `3/3`，错误摘要保留前两次失败原因）。
2. **看死信与人工重投**：下拉选“持续失败进死信 always_fail”创建任务，等它试满 3 次进入“死信隔离”；点该行“人工重投”按钮，预算加 1，状态回到排队再执行；点“详情”能看到历史尝试 `#1..#N` 编号连续、一条没删。
3. **看取消**：对排队或执行中的任务点“取消”，任务立即进入“已取消”，旧尝试即使随后跑完返回也改不了它。
4. **试断线与刷新**：刷新浏览器（F5）后所有状态照样完整恢复；如果重启 Uvicorn 服务，页面顶部会自动变“重连中…”，服务恢复后几秒内自动变回“实时已连接”（实测记录见 `docs/manual_ui_check.md`）。

### 3.4 纯 API 模式（不自动执行 Worker，用于手动控制调度）
不设 `L1_ENABLE_WORKERS`（或设为 `0`）启动，服务只处理 HTTP 请求。你可以先用 `POST /api/v1/tasks` 建单，再通过 Python 脚本调用 `TaskStore` / `WorkerPool` 精确控制何时领取执行。

---

## 4. 压测、基线测量、故障演示与种子重放

| 目的 | 命令（在仓库根目录执行） | 结果产物位置 |
| --- | --- | --- |
| **1000 任务压力演示（默认 4 Worker × 1000 任务 × 3 种子 11,22,33）** | `.venv\Scripts\python.exe scripts\load_demo.py` | `docs/load_results/latest_summary.json` + 带时间戳历史 JSON（不覆盖）+ 控制台摘要 |
| 自定义压力参数（如 2 种子） | `.venv\Scripts\python.exe scripts\load_demo.py --tasks 1000 --workers 4 --seeds 101,202` | 同上（指定 `--out-dir` 可换输出目录） |
| **1 vs 4 Worker 基线测量** | `.venv\Scripts\python.exe scripts\benchmark_workers.py` | `docs/benchmark_results/latest_benchmark.json` 与 `docs/verification.md` 基线表 |
| **故障演示（5 个场景一键跑）** | `.venv\Scripts\python.exe scripts\fault_demo.py` | `docs/fault_demo_results/latest_fault_demo.json`（说明见 `docs/fault_demo.md`） |
| **重放某个随机失败种子** | `.venv\Scripts\python.exe tests\test_randomized.py --seed 4242 --steps 60` | 控制台输出 `OK seed=...` 或带种子的失败断言与一键重放提示 |
| 外行版图文成果演示 | `.venv\Scripts\python.exe scripts\showcase.py` | `docs/l1-showcase.html`（双击浏览器查看） |

---

## 5. 环境变量速查

| 变量 | 默认值 | 作用 |
| --- | --- | --- |
| `L1_DB_PATH` | `<仓库>\_tmp\runtime_api.db` | API 服务使用的 SQLite 文件路径 |
| `L1_API_PORT` | `8000` | `python -m app.api` 监听端口（绑定 `127.0.0.1`） |
| `L1_ENABLE_WORKERS` | `0`（关闭） | 设为 `1`/`true` 时在 API 应用内启动 4 个后台协程 Worker |

## 6. 常见问题排障（FAQ）

- **`python` 命令弹商店或无反应**：本机裸 `python` 是 Store 别名，请一律用 `E:\TraeArtifacts\l1-task-center\.venv\Scripts\python.exe`。
- **全量 pytest 跑了 4–5 分钟，怎么还没完？** 正常。全量含真实多连接文件锁竞争、随机并发风暴、故障注入和一次 1000 任务压测，本机约 290 秒左右。请给足超时时间（建议 ≥ 360 秒），不要看到 2 分钟没出结果就中断。
- **pytest 临时目录冲突或报锁文件被占用**：全量测试统一用 `--basetemp=_tmp/pytest`（pytest 每次运行会清理该目录），因此**不要同时并行启动两个全量 pytest 进程**。开发时跑单文件测试可另指定独立 `--basetemp=_tmp/my_run`。
- **pip 下载超时或写 C 盘**：设 `$env:PIP_CACHE_DIR="$root\_tmp\pip-cache"`、`$env:TEMP` 与 `$env:TMP` 指向 `$root\_tmp\temp` 后重试。
- **本机没有 Git CLI**：L1 按文件目录交付，不依赖 git 初始化也能完整运行和验证全部测试与脚本。
