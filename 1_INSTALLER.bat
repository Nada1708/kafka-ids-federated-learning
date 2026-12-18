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
echo === 3/4 Dataset CIC-IDS2017 (toutes les familles d'attaques) ===
if not exist data\cic mkdir data\cic
rem a) archive officielle deja telechargee dans Telechargements ?
if exist "%USERPROFILE%\Downloads\MachineLearningCSV.zip" if not exist data\cic\done.txt (
  echo Extraction de MachineLearningCSV.zip ...
  tar -xf "%USERPROFILE%\Downloads\MachineLearningCSV.zip" -C data\cic
  echo ok> data\cic\done.txt
)
rem b) sinon, telechargement des 6 journees utiles (miroir Hugging Face)
if not exist data\cic\done.txt (
  for %%F in (Tuesday-WorkingHours.pcap_ISCX.csv Wednesday-workingHours.pcap_ISCX.csv Thursday-WorkingHours-Morning-WebAttacks.pcap_ISCX.csv Friday-WorkingHours-Morning.pcap_ISCX.csv Friday-WorkingHours-Afternoon-PortScan.pcap_ISCX.csv Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv) do (
    if not exist "data\cic\%%F" (
      echo Telechargement de %%F ...
      curl.exe -L --fail -o "data\cic\%%F" "https://huggingface.co/datasets/c01dsnap/CIC-IDS2017/resolve/main/%%F"
    )
  )
)
"%PY%" prepare_data.py --input "data\cic\*.csv" "data\cic\MachineLearningCVE\*.csv"
if errorlevel 1 ( echo [ERREUR] ETL echoue & pause & exit /b 1 )
echo === 4/4 Demarrage de Kafka + Spark (Docker) ===
docker compose up -d
echo.
echo Installation terminee. Lance maintenant 2_LANCER_DEMO.bat (ou 5_DEMO_ATTAQUE.bat)
pause
