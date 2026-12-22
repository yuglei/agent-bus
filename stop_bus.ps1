# 停止 Agent 总线服务
$ErrorActionPreference = "Stop"

if ($env:AGENT_BUS_HOME) { $homeDir = $env:AGENT_BUS_HOME } else { $homeDir = Join-Path $env:USERPROFILE ".agent_bus" }

# 端口优先从服务写入的 port 文件读取
$port = 8765
$portFile = Join-Path $homeDir "port"
if (Test-Path $portFile) {
    $value = (Get-Content $portFile -Raw).Trim()
    if ($value) { $port = [int]$value }
}
if ($env:AGENT_BUS_PORT) { $port = [int]$env:AGENT_BUS_PORT }

$tokenFile = Join-Path $homeDir "token"
if (-not (Test-Path $tokenFile)) {
    Write-Host "未找到 token，服务可能从未启动过。"
    exit 0
}
$token = (Get-Content $tokenFile -Raw).Trim()

try {
    Invoke-RestMethod -Uri "http://127.0.0.1:$port/api/shutdown" -Method Post `
        -Headers @{ "X-Agent-Bus-Token" = $token } -ContentType "application/json" `
        -Body "{}" -TimeoutSec 5 | Out-Null
    Write-Host "已发送停止指令： http://127.0.0.1:$port"
} catch {
    Write-Host "服务未运行或已停止。"
}
