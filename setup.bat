@echo off
cd /d "%~dp0"
docker compose version
if errorlevel 1 goto error
docker compose build app
if errorlevel 1 goto error
docker compose run --rm app doctor
if errorlevel 1 goto error
echo Setup completed. Run start.bat
pause
exit /b 0
:error
echo Setup failed. Check Docker Desktop and console output.
pause
exit /b 1
