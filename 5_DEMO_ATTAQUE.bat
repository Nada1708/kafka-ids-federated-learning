@echo off
cd /d "%~dp0"
call _python.bat || exit /b 1
if not exist logs mkdir logs
docker compose up -d
echo Attente du job Spark (peut prendre 1-2 min la 1ere fois)...
:wait_spark
timeout /t 5 /nobreak >nul
docker logs spark 2>&1 | findstr /C:"Spark streaming job started" >nul
if errorlevel 1 goto wait_spark
echo Spark pret.
start "Spark" cmd /k "title Spark - stats par fenetre 10s && docker logs -f spark"
call :run "Aggregateur FL (defense)" "aggregator.py --exclude-flagged" aggregator
timeout /t 3 /nobreak >nul
call :run "Client FL 1" "fl_client.py --id 1" client1
call :run "Client FL 2" "fl_client.py --id 2" client2
call :run "Client FL 3 - MALVEILLANT" "fl_client.py --id 3 --malicious boost" client3
call :run "Detecteur" "detector.py" detector
start "Dashboard" cmd /k "title Dashboard && "%PY%" -m streamlit run dashboard.py"
timeout /t 10 /nobreak >nul
call :run "Producteur" "producer.py --rate 300 --loop" producer
echo.
echo Demo securite : le client 3 empoisonne ses poids, l'agregateur le detecte et l'exclut.
echo Tout est lance. Dashboard : http://localhost:8501
echo Les sorties de chaque terminal sont enregistrees dans le dossier logs\
echo Pour une capture d'ecran : double-clic sur CAPTURE_ECRAN.bat (5 s pour placer la fenetre)
echo L'entrainement federe dure ~5 min (15 rounds). Ensuite lance 3_RESULTATS_RAPPORT.bat
pause
exit /b 0

:run
rem %1 = window title, %2 = script + args, %3 = log name
start %1 powershell -NoExit -Command "$host.UI.RawUI.WindowTitle='%~1'; $env:PYTHONUNBUFFERED='1'; & '%PY%' %~2 2>&1 | Tee-Object -FilePath 'logs\%3.log'"
exit /b 0
