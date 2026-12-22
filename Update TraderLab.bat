@echo off
setlocal
title Update TraderLab
cd /d "%~dp0"
git pull --ff-only origin main || goto error
if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" launch.py --dependencies-only || goto error
)
git log -1 --oneline
echo Updated. Close the running TraderLab window, then run Start TraderLab.bat again.
pause
exit /b 0
:error
echo Update stopped. Check Git access or local changes. No changes were force-overwritten.
pause
exit /b 1
