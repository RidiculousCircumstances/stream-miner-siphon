#!/usr/bin/env sh
set -eu

BIN_PATH="${BIN_PATH:-/usr/local/bin/stream-miner-export-consumer}"
ENV_PATH="${ENV_PATH:-/etc/stream-miner/export-consumer.env}"
UNIT_PATH="${UNIT_PATH:-/etc/systemd/system/stream-miner-export-consumer.service}"
WORK_DIR="${WORK_DIR:-/var/lib/stream-miner/export-consumer}"
SERVICE_USER="${SERVICE_USER:-stream-miner-export}"
SERVICE_GROUP="${SERVICE_GROUP:-stream-miner-export}"
ARTIFACT_URL="${ARTIFACT_URL:-}"
ARTIFACT_SHA256="${ARTIFACT_SHA256:-}"
OVERWRITE_ENV="${OVERWRITE_ENV:-0}"
ENROLL_AFTER_INSTALL="${ENROLL_AFTER_INSTALL:-0}"

if [ "$(id -u)" != "0" ]; then
  echo "install-linux.sh must be run as root" >&2
  exit 1
fi

download_binary() {
  if [ -z "$ARTIFACT_URL" ]; then
    return
  fi
  if [ -z "$ARTIFACT_SHA256" ]; then
    echo "ARTIFACT_SHA256 is required when ARTIFACT_URL is set" >&2
    exit 1
  fi
  tmp_binary="$(mktemp)"
  trap 'rm -f "$tmp_binary"' EXIT
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$ARTIFACT_URL" -o "$tmp_binary"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO "$tmp_binary" "$ARTIFACT_URL"
  else
    echo "curl or wget is required to download the binary" >&2
    exit 1
  fi
  printf '%s  %s\n' "$ARTIFACT_SHA256" "$tmp_binary" | sha256sum -c -
  mkdir -p "$(dirname "$BIN_PATH")"
  install -m 755 "$tmp_binary" "$BIN_PATH"
  rm -f "$tmp_binary"
  trap - EXIT
}

write_env_file() {
  : > "$ENV_PATH"
  printf '%s=%s\n' "EXPORT_CONSUMER_CONTROL_PLANE_URL" "${EXPORT_CONSUMER_CONTROL_PLANE_URL:-}" >> "$ENV_PATH"
  printf '%s=%s\n' "EXPORT_CONSUMER_ENROLLMENT_TOKEN" "${EXPORT_CONSUMER_ENROLLMENT_TOKEN:-}" >> "$ENV_PATH"
  printf '%s=%s\n' "EXPORT_CONSUMER_STATE_PATH" "${EXPORT_CONSUMER_STATE_PATH:-$WORK_DIR/node-state.json}" >> "$ENV_PATH"
  printf '%s=%s\n' "EXPORT_CONSUMER_SINK" "${EXPORT_CONSUMER_SINK:-file}" >> "$ENV_PATH"
  printf '%s=%s\n' "EXPORT_CONSUMER_SPOOL_DIR" "${EXPORT_CONSUMER_SPOOL_DIR:-$WORK_DIR/spool}" >> "$ENV_PATH"
  printf '%s=%s\n' "EXPORT_CONSUMER_FILE_DIR" "${EXPORT_CONSUMER_FILE_DIR:-$WORK_DIR/output}" >> "$ENV_PATH"
  if [ -n "${EXPORT_CONSUMER_HTTP_SINK_URL:-}" ]; then
    printf '%s=%s\n' "EXPORT_CONSUMER_HTTP_SINK_URL" "$EXPORT_CONSUMER_HTTP_SINK_URL" >> "$ENV_PATH"
  fi
}

run_as_service_user() {
  if command -v runuser >/dev/null 2>&1; then
    runuser -u "$SERVICE_USER" -- sh -c "$1"
  else
    su -s /bin/sh "$SERVICE_USER" -c "$1"
  fi
}

remove_enrollment_token() {
  tmp_env="$(mktemp)"
  grep -v '^EXPORT_CONSUMER_ENROLLMENT_TOKEN=' "$ENV_PATH" > "$tmp_env" || true
  install -m 640 -o root -g "$SERVICE_GROUP" "$tmp_env" "$ENV_PATH"
  rm -f "$tmp_env"
}

download_binary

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

if [ ! -f "$ENV_PATH" ] || [ "$OVERWRITE_ENV" = "1" ]; then
  write_env_file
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
if [ "$ENROLL_AFTER_INSTALL" = "1" ]; then
  run_as_service_user "set -a; . \"$ENV_PATH\"; set +a; exec \"$BIN_PATH\" enroll"
  run_as_service_user "set -a; . \"$ENV_PATH\"; set +a; exec \"$BIN_PATH\" readiness-check"
  remove_enrollment_token
  systemctl enable --now stream-miner-export-consumer
else
  echo "Edit $ENV_PATH, run enrollment once, then start the service:"
  echo "  sudo -u $SERVICE_USER sh -c 'set -a; . $ENV_PATH; set +a; exec $BIN_PATH enroll'"
  echo "  sudo -u $SERVICE_USER sh -c 'set -a; . $ENV_PATH; set +a; exec $BIN_PATH readiness-check'"
  echo "  remove EXPORT_CONSUMER_ENROLLMENT_TOKEN from $ENV_PATH after successful enrollment"
  echo "  systemctl enable --now stream-miner-export-consumer"
fi
