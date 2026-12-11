#!/bin/sh
# Start Airflow (macOS / Linux). First run builds the image, which takes a few minutes.
#   sh start.sh
cd "$(dirname "$0")" || exit 1
if command -v python3 >/dev/null 2>&1; then
  exec python3 dagctl.py setup
elif command -v python >/dev/null 2>&1; then
  exec python dagctl.py setup
fi
# No Python: plain Docker Compose does the same, without waiting for the UI.
[ -f .env ] || cp .env.example .env
mkdir -p logs plugins config
docker compose up -d --build || exit 1
echo ""
echo "Airflow is starting. In 1-3 minutes open http://localhost:8080  (login airflow / airflow)"
