#!/bin/bash
# Installer for zen2mq (Zendure devices -> MQTT + InfluxDB).
#
# Installs into $PREFIX (default /usr/local/lib/zen2mq) with its own venv and a
# systemd unit that runs from there, never from the checkout (wiki:ScheduledJobs).
# Hosts are the service aliases "mqtt" and "influx" (see the unit's Environment=).
# Library versions pinned to what ran on job4 until 2026-09-24.
# Usage: ./install.sh   (uses sudo)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PREFIX="${ZEN2MQ_PREFIX:-/usr/local/lib/zen2mq}"
SERVICE_USER="${SUDO_USER:-$USER}"

sudo install -d -m 0755 "$PREFIX"
[ -x "$PREFIX/.venv/bin/python" ] || sudo python3 -m venv "$PREFIX/.venv"
sudo "$PREFIX/.venv/bin/pip" install --quiet --upgrade pip
sudo "$PREFIX/.venv/bin/pip" install --quiet "zeroconf==0.136.0" "paho-mqtt==2.1.0" "influxdb-client==1.41.0" "requests==2.32.4"
sudo install -m 0755 "$SCRIPT_DIR/zen2mq.py" "$PREFIX/zen2mq.py"

TMP_UNIT="$(mktemp)"
sed -e "s|@PREFIX@|$PREFIX|g" -e "s|@USER@|$SERVICE_USER|g" "$SCRIPT_DIR/zen2mq.service.in" > "$TMP_UNIT"
sudo install -m 0644 "$TMP_UNIT" /etc/systemd/system/zen2mq.service
rm -f "$TMP_UNIT"
sudo systemctl daemon-reload
sudo systemctl enable zen2mq.service
