@echo off
cd /d "%~dp0"
echo Arret des composants Python du projet...
powershell -NoProfile -Command "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'producer.py|fl_client.py|aggregator.py|detector.py|streamlit run dashboard.py|docker logs -f spark' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"
docker compose down
echo Tout est arrete. Vous pouvez fermer les fenetres restantes.
pause
