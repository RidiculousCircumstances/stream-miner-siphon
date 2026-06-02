#!/usr/bin/env sh
set -eu

BIN_PATH="${BIN_PATH:-/usr/local/bin/stream-miner-export-consumer}"
ENV_PATH="${ENV_PATH:-/etc/stream-miner/export-consumer.env}"
UNIT_PATH="${UNIT_PATH:-/etc/systemd/system/stream-miner-export-consumer.service}"
WORK_DIR="${WORK_DIR:-/var/lib/stream-miner/export-consumer}"

if [ "$(id -u)" != "0" ]; then
  echo "install-linux.sh must be run as root" >&2
  exit 1
fi

if [ ! -x "$BIN_PATH" ]; then
  echo "binary is not executable: $BIN_PATH" >&2
  exit 1
fi

mkdir -p "$(dirname "$ENV_PATH")" "$WORK_DIR/spool" "$WORK_DIR/output"
if ! id stream-miner-export >/dev/null 2>&1; then
  useradd --system --home "$WORK_DIR" --shell /usr/sbin/nologin stream-miner-export
fi
chown -R stream-miner-export:stream-miner-export "$WORK_DIR"

if [ ! -f "$ENV_PATH" ]; then
  cat > "$ENV_PATH" <<'EOF'
EXPORT_CONSUMER_CONTROL_PLANE_URL=
EXPORT_CONSUMER_ENROLLMENT_TOKEN=
EXPORT_CONSUMER_STATE_PATH=/var/lib/stream-miner/export-consumer/node-state.json
EXPORT_CONSUMER_SINK=file
EXPORT_CONSUMER_SPOOL_DIR=/var/lib/stream-miner/export-consumer/spool
EXPORT_CONSUMER_FILE_DIR=/var/lib/stream-miner/export-consumer/output
EOF
  chmod 600 "$ENV_PATH"
fi

cat > "$UNIT_PATH" <<EOF
[Unit]
Description=Stream Miner Export Consumer Node
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=stream-miner-export
Group=stream-miner-export
EnvironmentFile=$ENV_PATH
ExecStartPre=$BIN_PATH readiness-check
ExecStart=$BIN_PATH run
Restart=always
RestartSec=5
TimeoutStopSec=330
KillSignal=SIGTERM
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
echo "Edit $ENV_PATH, run enrollment once, then start the service:"
echo "  sudo -u stream-miner-export sh -c '. $ENV_PATH; exec $BIN_PATH enroll'"
echo "  systemctl enable --now stream-miner-export-consumer"
