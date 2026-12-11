#!/bin/sh
# Stop Airflow (macOS / Linux). Run history is kept; `sh start.sh` brings it back.
cd "$(dirname "$0")" || exit 1
docker compose down
