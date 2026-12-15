@echo off
cd /d "%~dp0"
call _python.bat || exit /b 1
echo === 1/4 Verification de Docker ===
docker info >nul 2>nul
if errorlevel 1 (
  echo [ERREUR] Docker ne repond pas. Lance Docker Desktop, attends qu'il soit pret, puis relance ce fichier.
  pause
  exit /b 1
)
echo === 2/4 Installation des librairies Python ===
"%PY%" -m pip install -r requirements.txt
echo === 3/4 Telechargement du dataset CIC-IDS2017 (Friday DDoS, 77 Mo) ===
if not exist data\Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv (
  curl.exe -L -o data\Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv https://huggingface.co/datasets/c01dsnap/CIC-IDS2017/resolve/main/Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv
)
"%PY%" prepare_data.py --input data\Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv
if errorlevel 1 ( echo [ERREUR] ETL echoue & pause & exit /b 1 )
echo === 4/4 Demarrage de Kafka + Spark (Docker) ===
docker compose up -d
echo.
echo Installation terminee. Lance maintenant 2_LANCER_DEMO.bat
pause
