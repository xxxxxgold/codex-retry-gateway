@echo off
setlocal

set "SCRIPT_DIR=%~dp0"
set "LAUNCH_SCRIPT=%SCRIPT_DIR%start.ps1"

if not exist "%LAUNCH_SCRIPT%" (
  echo launch script not found: "%LAUNCH_SCRIPT%"
  exit /b 1
)

where pwsh.exe >nul 2>nul
if not errorlevel 1 (
  set "POWERSHELL_EXE=pwsh.exe"
) else (
  where powershell.exe >nul 2>nul
  if not errorlevel 1 (
    set "POWERSHELL_EXE=powershell.exe"
  ) else (
    echo PowerShell executable not found. Install PowerShell 5.1+ or PowerShell 7+.
    exit /b 1
  )
)

"%POWERSHELL_EXE%" -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%LAUNCH_SCRIPT%" %*
set "EXIT_CODE=%ERRORLEVEL%"

exit /b %EXIT_CODE%
