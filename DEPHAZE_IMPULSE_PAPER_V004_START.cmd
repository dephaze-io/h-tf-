@echo off
setlocal
cd /d "%~dp0"
set "PY=%~dp0..\.venv\Scripts\python.exe"
if not exist "%PY%" set "PY=O:\Dephaze Tozsde\.venv\Scripts\python.exe"
if not exist "%PY%" (
  echo Python virtual environment not found.
  pause
  exit /b 1
)
"%PY%" -u "%~dp0dephaze_impulse_paper_v004.py"
pause
