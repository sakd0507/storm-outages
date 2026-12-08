@echo off
setlocal
cd /d "%~dp0"
if not exist ".venv-dashboard\Scripts\python.exe" (
  py -3.12 -m venv .venv-dashboard
  if errorlevel 1 (
    echo Install Python 3.12 from python.org with the Windows launcher, then try again.
    pause
    exit /b 1
  )
)
".venv-dashboard\Scripts\python.exe" -m pip install -r dashboard/requirements.txt
if errorlevel 1 (
  echo Installation failed. Check the message above.
  pause
  exit /b 1
)
echo Ready. Run start_dashboard.cmd and open http://127.0.0.1:8501
echo Prediction data is supplied separately. See dashboard\README.md for setup.
pause
