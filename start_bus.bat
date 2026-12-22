@echo off
setlocal
rem Double-click friendly launcher. Runs start_bus.ps1 via PowerShell,
rem so it works even when .ps1 has no file association.
set "PS=%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe"
set "SCRIPT=%~dp0start_bus.ps1"

if not exist "%PS%" (
  echo [ERROR] PowerShell not found: %PS%
  pause
  exit /b 1
)

"%PS%" -NoProfile -ExecutionPolicy Bypass -File "%SCRIPT%"
if errorlevel 1 pause
endlocal
