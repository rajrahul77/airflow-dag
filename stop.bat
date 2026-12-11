@echo off
rem Stop Airflow (Windows). Run history is kept; start.bat brings it back.
cd /d "%~dp0"
docker compose down
pause
