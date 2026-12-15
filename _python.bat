@echo off
rem Finds a Python interpreter: Anaconda first, then PATH
set "PY="
if exist "%USERPROFILE%\anaconda3\python.exe" set "PY=%USERPROFILE%\anaconda3\python.exe"
if not defined PY (
  where python >nul 2>nul && set "PY=python"
)
if not defined PY (
  echo [ERREUR] Python introuvable. Installe Python 3.10+ ou Anaconda.
  pause
  exit /b 1
)
exit /b 0
