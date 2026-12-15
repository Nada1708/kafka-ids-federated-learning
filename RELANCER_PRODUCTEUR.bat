@echo off
cd /d "%~dp0"
call _python.bat || exit /b 1
start "Producteur" powershell -NoExit -Command "$host.UI.RawUI.WindowTitle='Producteur'; $env:PYTHONUNBUFFERED='1'; & '%PY%' producer.py --rate 300 --loop 2>&1 | Tee-Object -Append -FilePath 'logs\producer.log'"
