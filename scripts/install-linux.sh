#!/usr/bin/env sh
set -eu

BIN_PATH="${BIN_PATH:-/usr/local/bin/stream-miner-export-consumer}"
ENV_PATH="${ENV_PATH:-/etc/stream-miner/export-consumer.env}"
UNIT_PATH="${UNIT_PATH:-/etc/systemd/system/stream-miner-export-consumer.service}"
WORK_DIR="${WORK_DIR:-/var/lib/stream-miner/export-consumer}"
SERVICE_USER="${SERVICE_USER:-stream-miner-export}"
SERVICE_GROUP="${SERVICE_GROUP:-stream-miner-export}"

if [ "$(id -u)" != "0" ]; then
  echo "install-linux.sh must be run as root" >&2
  exit 1
fi

if [ ! -x "$BIN_PATH" ]; then
  echo "binary is not executable: $BIN_PATH" >&2
  exit 1
fi

if ! getent group "$SERVICE_GROUP" >/dev/null 2>&1; then
  groupadd --system "$SERVICE_GROUP"
fi

if ! id "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --home "$WORK_DIR" --shell /usr/sbin/nologin --gid "$SERVICE_GROUP" "$SERVICE_USER"
elif ! id -nG "$SERVICE_USER" | tr ' ' '\n' | grep -qx "$SERVICE_GROUP"; then
  usermod -a -G "$SERVICE_GROUP" "$SERVICE_USER"
fi

mkdir -p "$(dirname "$ENV_PATH")" "$WORK_DIR" "$WORK_DIR/spool" "$WORK_DIR/output"
chown root:"$SERVICE_GROUP" "$(dirname "$ENV_PATH")"
chmod 750 "$(dirname "$ENV_PATH")"
chown "$SERVICE_USER:$SERVICE_GROUP" "$WORK_DIR" "$WORK_DIR/spool" "$WORK_DIR/output"
chmod 700 "$WORK_DIR" "$WORK_DIR/spool" "$WORK_DIR/output"

if [ ! -f "$ENV_PATH" ]; then
  cat > "$ENV_PATH" <<'EOF'
EXPORT_CONSUMER_CONTROL_PLANE_URL=
EXPORT_CONSUMER_ENROLLMENT_TOKEN=
EXPORT_CONSUMER_STATE_PATH=/var/lib/stream-miner/export-consumer/node-state.json
EXPORT_CONSUMER_SINK=file
EXPORT_CONSUMER_SPOOL_DIR=/var/lib/stream-miner/export-consumer/spool
EXPORT_CONSUMER_FILE_DIR=/var/lib/stream-miner/export-consumer/output
EOF
fi
chown root:"$SERVICE_GROUP" "$ENV_PATH"
chmod 640 "$ENV_PATH"

if [ -d "$WORK_DIR/spool" ]; then
  find "$WORK_DIR/spool" -maxdepth 1 -type f \( -name 'pending-ack.sqlite3' -o -name 'pending-ack.sqlite3-*' \) \
    -exec chown "$SERVICE_USER:$SERVICE_GROUP" {} \; \
    -exec chmod 600 {} \;
fi
if [ -f "$WORK_DIR/node-state.json" ]; then
  chown "$SERVICE_USER:$SERVICE_GROUP" "$WORK_DIR/node-state.json"
  chmod 600 "$WORK_DIR/node-state.json"
fi

cat > "$UNIT_PATH" <<EOF
[Unit]
Description=Stream Miner Export Consumer Node
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=$SERVICE_USER
Group=$SERVICE_GROUP
EnvironmentFile=$ENV_PATH
ExecStartPre=$BIN_PATH readiness-check
ExecStart=$BIN_PATH run
Restart=always
RestartSec=5
TimeoutStopSec=330
KillSignal=SIGTERM
UMask=0077
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
echo "Edit $ENV_PATH, run enrollment once, then start the service:"
echo "  sudo -u $SERVICE_USER sh -c 'set -a; . $ENV_PATH; set +a; exec $BIN_PATH enroll'"
echo "  sudo -u $SERVICE_USER sh -c 'set -a; . $ENV_PATH; set +a; exec $BIN_PATH readiness-check'"
echo "  remove EXPORT_CONSUMER_ENROLLMENT_TOKEN from $ENV_PATH after successful enrollment"
echo "  systemctl enable --now stream-miner-export-consumer"
