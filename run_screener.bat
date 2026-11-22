@echo off
setlocal
cd /d "%~dp0"

if not exist ".venv\Scripts\python.exe" (
    echo Run setup_windows.bat once before starting the screener.
    pause
    exit /b 1
)

".venv\Scripts\python.exe" -m screener
if errorlevel 1 pause
