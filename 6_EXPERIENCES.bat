@echo off
cd /d "%~dp0"
call _python.bat || exit /b 1
echo Banc d'essai hors ligne (pas besoin de Kafka) : heterogeneite (FedAvg, FedProx, FedRS)
echo puis securite (label flipping, attaque x10 ; FedAvg, mediane, Krum, FLTrust, exclusion).
"%PY%" fl_experiments.py
start "" report\figures
pause
