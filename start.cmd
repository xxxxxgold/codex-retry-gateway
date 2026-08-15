@echo off
setlocal EnableExtensions

set "TARGET_SCRIPT=%~dp0scripts\one-click-gateway.ps1"
if not exist "%TARGET_SCRIPT%" (
  echo Gateway start script not found: "%TARGET_SCRIPT%"
  exit /b 2
)

set "POWERSHELL_EXE="
where pwsh.exe >nul 2>nul
if not errorlevel 1 set "POWERSHELL_EXE=pwsh.exe"

if not defined POWERSHELL_EXE (
  where powershell.exe >nul 2>nul
  if not errorlevel 1 set "POWERSHELL_EXE=powershell.exe"
)

if not defined POWERSHELL_EXE (
  echo PowerShell executable not found. Install PowerShell 5.1+ or PowerShell 7+.
  exit /b 2
)

"%POWERSHELL_EXE%" -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%TARGET_SCRIPT%" -Action Start %*
set "EXIT_CODE=%ERRORLEVEL%"

endlocal & exit /b %EXIT_CODE%
