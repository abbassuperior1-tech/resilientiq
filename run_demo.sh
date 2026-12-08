#!/usr/bin/env bash
# One-command local launch: broker + gateway + dashboard (http://localhost:8000). Ctrl+C stops everything.
set -e; cd "$(dirname "$0")"
command -v mosquitto >/dev/null || { echo "install first: sudo apt install -y mosquitto && sudo service mosquitto stop"; exit 1; }
if (echo >/dev/tcp/127.0.0.1/1883) 2>/dev/null; then echo "port 1883 busy: run  sudo service mosquitto stop"; exit 1; fi
[ -d .venv ] || python3 -m venv .venv
. .venv/bin/activate; pip install -q -r requirements.txt
mkdir -p /tmp/mosq; mosquitto -c mosquitto.conf >/tmp/riq-mosquitto.log 2>&1 & MQ=$!
trap 'kill $MQ 2>/dev/null' EXIT
echo "Dashboard: http://localhost:8000"
python3 -m uvicorn gateway:app --port 8000
