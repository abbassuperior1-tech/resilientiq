#!/bin/sh
# Provision broker users from env, protect the TLS key, then run mosquitto. RIQ_MQ_ROOT lets the script be exercised outside a container.
set -eu; umask 077
R="${RIQ_MQ_ROOT:-/mosquitto}"; PW="$R/data/pw"; mkdir -p "$R/data"; : > "$PW"
add() { mosquitto_passwd -b "$PW" "$1" "$2" >/dev/null; }
add riq-gateway "$GW_PASS"; add riq-health "$HEALTH_PASS"
for id in $SENSOR_IDS; do add "$id" "$(printf %s "$SN_SECRET:$id" | sha256sum | cut -c1-32)"; done   # per-device password, same derivation as sensors.py
chmod 600 "$PW"; chown mosquitto:mosquitto "$PW" 2>/dev/null || true
if [ -f "$R/certs-src/server.key" ]; then
  mkdir -p "$R/data/tls"; install -m 600 "$R/certs-src/server.key" "$R/data/tls/server.key"; cp "$R/certs-src/server.crt" "$R/certs-src/ca.crt" "$R/data/tls/"
  [ "$(stat -c %a "$R/data/tls/server.key")" = "600" ] || { echo "server.key must be mode 600" >&2; exit 1; }
  chown -R mosquitto:mosquitto "$R/data/tls" 2>/dev/null || true
fi
exec mosquitto -c "$R/config/mosquitto.conf"
