@echo off
cd /d "%~dp0"
:menu
echo.
echo 1 - Synthetic demo
echo 2 - Download Amazon pilot
echo 3 - Prepare pilot
echo 4 - Analyze pilot
echo 5 - Start Elasticsearch and Kibana
echo 6 - Publish pilot and import dashboard
echo 7 - Create pilot HTML report
echo 8 - Benchmark pilot
echo 0 - Exit
set /p action=Select:
if "%action%"=="0" exit /b
if "%action%"=="1" goto demo
if "%action%"=="2" docker compose run --rm app --mode pilot download
if "%action%"=="3" docker compose run --rm app --mode pilot prepare
if "%action%"=="4" docker compose run --rm app --mode pilot analyze
if "%action%"=="5" docker compose up -d elasticsearch kibana
if "%action%"=="6" goto publish
if "%action%"=="7" docker compose run --rm app --mode pilot report
if "%action%"=="8" docker compose run --rm app --mode pilot benchmark
goto menu
:demo
docker compose run --rm app demo
if errorlevel 1 goto failed
docker compose run --rm app --mode demo prepare
if errorlevel 1 goto failed
docker compose run --rm app --mode demo analyze
if errorlevel 1 goto failed
docker compose run --rm app --mode demo report
if errorlevel 1 goto failed
start "" "results\demo\report.html"
goto menu
:publish
docker compose run --rm app --mode pilot publish
if errorlevel 1 goto failed
docker compose run --rm app --mode pilot dashboard --import-now
if errorlevel 1 goto failed
start "" "http://localhost:5601/app/dashboards"
goto menu
:failed
echo Operation failed. Read the error above.
pause
goto menu
