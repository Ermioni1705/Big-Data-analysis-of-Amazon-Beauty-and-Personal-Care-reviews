@echo off
cd /d "%~dp0"
where py >nul 2>nul
if errorlevel 1 (
  python web_ui.py
) else (
  py -3 web_ui.py
)
pause
