@echo off
cd /d "%~dp0"
call _python.bat || exit /b 1
if not exist logs mkdir logs
docker logs spark > logs\spark.log 2>&1
"%PY%" baseline_centralized.py
"%PY%" make_report_figures.py
start "" report\figures
start "" report\resultats.md
pause
