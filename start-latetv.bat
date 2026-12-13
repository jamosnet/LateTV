@echo off
rem LateTV launcher (uses project venv). ASCII only - no Chinese here on purpose.
cd /d %~dp0
set "PYTHON=%~dp0venv\Scripts\python.exe"
if not exist "%PYTHON%" (
    echo [ERROR] venv not found: %~dp0venv
    echo Create it first:
    echo     python -m venv venv
    echo     venv\Scripts\pip install -r requirements.txt
    pause
    exit /b 1
)
"%PYTHON%" latetv.py
pause
