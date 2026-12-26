# L1 任务中心一键启动脚本（默认端口 8000，自动开启 4 个后台 Worker，数据与日志自动放在仓库 _tmp 下）
# 用法：powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start_server.ps1
param(
    [int]$Port = 8000,
    [string]$DbPath = ""
)

$root = Split-Path -Parent $PSScriptRoot
if (-not $DbPath) {
    $DbPath = Join-Path $root "_tmp\server_tasks.db"
}
Set-Location $root
$env:PYTHONPATH = $root
$env:PYTHONIOENCODING = 'utf-8'
$env:TEMP = Join-Path $root "_tmp\temp"
$env:TMP = $env:TEMP
New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null
$env:L1_DB_PATH = $DbPath
$env:L1_API_PORT = "$Port"
$env:L1_ENABLE_WORKERS = "1"

$venvPy = Join-Path $root ".venv\Scripts\python.exe"
if (Test-Path $venvPy) {
    & $venvPy -m app.api
} else {
    py -3.12 -m app.api
}
