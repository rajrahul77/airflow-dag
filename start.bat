@echo off
rem Start Airflow (Windows). Double-click this file, or run: start.bat
rem First run builds the image, which takes a few minutes.
cd /d "%~dp0"
where py >nul 2>nul && (py dagctl.py setup & goto :end)
where python >nul 2>nul && (python dagctl.py setup & goto :end)
rem No Python: plain Docker Compose does the same, without waiting for the UI.
if not exist .env copy .env.example .env >nul
if not exist logs mkdir logs
docker compose up -d --build
if errorlevel 1 goto :end
echo.
echo Airflow is starting. In 1-3 minutes open http://localhost:8080  (login airflow / airflow)
:end
pause
