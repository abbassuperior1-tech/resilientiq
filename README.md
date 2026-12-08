# ResilientIQ: IoT messaging with disconnection recovery (EE-347)

Sensors (SQLite outbox) -> Mosquitto -> gateway (manual ACK after SQLite commit, dedup, priority queue, adaptive rate) -> SQLite -> REST API + dashboard.

## Run locally (Ubuntu / WSL2)
```
sudo apt install -y python3-venv mosquitto mosquitto-clients openssl && sudo service mosquitto stop
./run_demo.sh                       # broker + gateway, dashboard on http://localhost:8000
python3 experiment.py A             # QoS 0/1/2 + 3 s gateway outage (also C: alerts under load, D: adaptive reporting)
python3 bench.py                    # prints gw/s (gateway processing rate) and e2e/s (workload start -> last stored)
```
Tests (needs `mosquitto`, `mosquitto_sub`, `openssl` on PATH for the real-broker tests): `pip install -r requirements-dev.txt && python3 -m pytest -q`  (63 tests).

## Docker
```
cp .env.example .env                # fill every value: openssl rand -hex 24
docker compose --env-file .env up --build
# TLS: ./gen_certs.sh && docker compose --env-file .env -f docker-compose.yml -f docker-compose.tls.yml up --build
```
Dashboard: http://localhost:8000 (enter RIQ_API_TOKEN when prompted). Gateway readiness: `/api/ready`; liveness: `/api/health`.
Production mode (`RIQ_ENV=production`) refuses to start without RIQ_API_TOKEN (16+ chars) and MQTT credentials.
Sensors log in as their device id with a per-device password derived from MQTT_SENSOR_SECRET; the ACL lets each device publish only `riq/<its id>/telemetry|alert`. Provisioned ids: `MQTT_SENSOR_IDS` (default s1..s16, matching RIQ_MAX_SENSORS=16).

## Configuration
RIQ_SYNC=FULL|NORMAL (default FULL), RIQ_RETENTION_DAYS, RIQ_MAX_BODY, RIQ_RATE_POSTS, RIQ_RETRY_BASE, RIQ_DB, RIQ_OUTBOX, RIQ_DEADLETTER.
Backup / restore / check: `python3 gateway.py backup|restore|check <file>`.

## Metrics
delivery % = unique stored / generated (sender count). gateway_throughput = unique stored / (first stored -> last stored). e2e_throughput = unique stored / (workload start -> last stored). QoS 0 shows `handed_off` (socket write), never "acked". Latency = SQLite commit time - sensor timestamp (single host clock).

## Limits
recovery_completed is a gateway-side heuristic (it cannot see the broker queue): done when queue and in-flight are empty and the newest processed message is no longer late (< 2 s) or nothing was processed for 2 s; with no backlog at all it completes after 10 s with backlog=0. recovery_s = reconnect -> last processed message. Lateness uses the sensor clock (single-host assumption). Mosquitto persistence autosaves every 5 s: a broker crash (not a graceful stop) can lose QoS 1/2 messages queued in the last <5 s; QoS 0 is never queued.
Docker/Compose images were not built or run in the development sandbox (no Docker). Bandwidth limits are simulated (gateway delay). Rate limiting is per process, in memory.
