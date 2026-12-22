param(
    [string]$Title = "Agent Bus",
    [string]$Message = ""
)
# 显示一个 Windows 系统通知（气泡通知 / 通知中心）
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName System.Drawing

$icon = New-Object System.Windows.Forms.NotifyIcon
$icon.Icon = [System.Drawing.SystemIcons]::Information
$icon.BalloonTipTitle = $Title
$icon.BalloonTipText = $Message
$icon.BalloonTipIcon = [System.Windows.Forms.ToolTipIcon]::Info
$icon.Visible = $true
$icon.ShowBalloonTip(6000)
Start-Sleep -Seconds 6
$icon.Visible = $false
$icon.Dispose()
