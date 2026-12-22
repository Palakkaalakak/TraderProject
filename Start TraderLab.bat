@echo off
setlocal
title TraderLab
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
  where py >NUL 2>NUL
  if errorlevel 1 (
    python -m venv .venv || goto error
  ) else (
    py -3 -m venv .venv || goto error
  )
)
".venv\Scripts\python.exe" launch.py || goto error
exit /b 0
:error
echo TraderLab could not start. Install Python 3.11 or newer, or check the error above.
pause
exit /b 1
