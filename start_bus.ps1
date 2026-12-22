# 启动 Agent 总线服务（后台隐藏窗口运行，重复执行安全）
$ErrorActionPreference = "Stop"

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$daemon = Join-Path $scriptDir "bus_daemon.py"

if ($env:AGENT_BUS_HOME) { $homeDir = $env:AGENT_BUS_HOME } else { $homeDir = Join-Path $env:USERPROFILE ".agent_bus" }
if ($env:AGENT_BUS_PORT) { $port = [int]$env:AGENT_BUS_PORT } else { $port = 8765 }

if (-not (Test-Path $daemon)) {
    Write-Host "找不到 $daemon"
    exit 1
}

function Test-Bus {
    try {
        $resp = Invoke-RestMethod -Uri "http://127.0.0.1:$port/api/health" -TimeoutSec 2
        return ($resp.ok -eq $true)
    } catch {
        return $false
    }
}

if (Test-Bus) {
    Write-Host "总线已在运行： http://127.0.0.1:$port"
    exit 0
}

$python = (Get-Command python -ErrorAction SilentlyContinue).Source
if (-not $python) {
    Write-Host "未找到 python，请先安装 Python 3.9+ 并加入 PATH。"
    exit 1
}

Start-Process -FilePath $python -ArgumentList "`"$daemon`"" -WindowStyle Hidden

for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Milliseconds 300
    if (Test-Bus) {
        Write-Host "总线已启动： http://127.0.0.1:$port"
        Write-Host "数据目录： $homeDir"
        exit 0
    }
}

Write-Host "启动超时。请在前台运行排查： python `"$daemon`""
exit 1
