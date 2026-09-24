#!/bin/bash
# Installer for zen2mq (Zendure devices -> MQTT + InfluxDB).
#
# Installs into $PREFIX (default /usr/local/lib/zen2mq) with its own venv (uv-managed Python) and a
# systemd unit that runs from there, never from the checkout (wiki:ScheduledJobs).
# Hosts are the service aliases "mqtt" and "influx" (see the unit's Environment=).
# Library versions pinned to what ran on job4 until 2026-09-24.
# Usage: ./install.sh   (uses sudo)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PREFIX="${ZEN2MQ_PREFIX:-/usr/local/lib/zen2mq}"
SERVICE_USER="${SUDO_USER:-$USER}"

sudo install -d -m 0755 "$PREFIX"
# Python comes from uv, not from the distribution: Tumbleweed bumps python3 and
# later drops the old version, which would break the venv. The interpreter is
# shared in /usr/local/lib/python; change PYTHON_VERSION deliberately.
PYTHON_VERSION="${PYTHON_VERSION:-3.13}"
UVPY=/usr/local/lib/python
sudo env UV_PYTHON_INSTALL_DIR="$UVPY" uv python install --quiet --no-bin "$PYTHON_VERSION"
if ! grep -qs "^home = $UVPY/cpython-$PYTHON_VERSION-" "$PREFIX/.venv/pyvenv.cfg"; then
    echo "Creating venv $PREFIX/.venv (Python $PYTHON_VERSION) ..."
    sudo env UV_PYTHON_INSTALL_DIR="$UVPY" uv venv --quiet --clear --managed-python --python "$PYTHON_VERSION" "$PREFIX/.venv"
fi
sudo uv pip install --quiet --python "$PREFIX/.venv/bin/python" "zeroconf==0.136.0" "paho-mqtt==2.1.0" "influxdb-client==1.41.0" "requests==2.32.4"
# SELinux: executables under /usr/local/lib are lib_t, so systemd would keep
# the service in init_t; label the interpreter and venv bin dirs bin_t
# (semanage wants the /usr/lib form, /usr/local is an equivalence of /usr).
if command -v semanage >/dev/null; then
    for spec in '/usr/lib/python/[^/]+/bin(/.*)?' "/usr/lib/$(basename "$PREFIX")/\\.venv/bin(/.*)?"; do
        sudo semanage fcontext -a -t bin_t "$spec" 2>/dev/null || sudo semanage fcontext -m -t bin_t "$spec"
    done
    sudo restorecon -R "$UVPY" "$PREFIX"
fi
sudo install -m 0755 "$SCRIPT_DIR/zen2mq.py" "$PREFIX/zen2mq.py"

TMP_UNIT="$(mktemp)"
sed -e "s|@PREFIX@|$PREFIX|g" -e "s|@USER@|$SERVICE_USER|g" "$SCRIPT_DIR/zen2mq.service.in" > "$TMP_UNIT"
sudo install -m 0644 "$TMP_UNIT" /etc/systemd/system/zen2mq.service
rm -f "$TMP_UNIT"
sudo systemctl daemon-reload
sudo systemctl enable zen2mq.service
