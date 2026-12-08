@echo off
setlocal
cd /d "%~dp0"
if not exist ".venv-dashboard\Scripts\python.exe" (
  echo Please run install_dashboard.cmd first.
  pause
  exit /b 1
)
echo Starting the historical outage dashboard at http://127.0.0.1:8501
".venv-dashboard\Scripts\python.exe" -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true --browser.gatherUsageStats false
pause
