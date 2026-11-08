#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="$PROJECT_DIR/.venv/bin/python"
SERVICE_NAME="${HUNTER_SERVICE_NAME:-hunter}"
UNIT_PATH="/etc/systemd/system/${SERVICE_NAME}.service"

if [[ ! -x "$PYTHON" ]]; then
  echo "Missing executable virtualenv Python: $PYTHON" >&2
  echo "Create the venv and install requirements.txt before installing the service." >&2
  exit 1
fi
if [[ ! -f "$PROJECT_DIR/.env" ]]; then
  echo "Missing $PROJECT_DIR/.env; configure Hunter credentials first." >&2
  exit 1
fi
if [[ ! -f "$PROJECT_DIR/scripts/run_hunter.py" ]]; then
  echo "Could not find scripts/run_hunter.py under $PROJECT_DIR" >&2
  exit 1
fi

sudo tee "$UNIT_PATH" >/dev/null <<UNIT
[Unit]
Description=Hunter automated collector and callout services
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
User=$(id -un)
WorkingDirectory=$PROJECT_DIR
ExecStart=$PYTHON $PROJECT_DIR/scripts/run_hunter.py
Restart=on-failure
RestartSec=10
TimeoutStopSec=30
KillSignal=SIGINT
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
UNIT

sudo systemctl daemon-reload
sudo systemctl enable --now "$SERVICE_NAME"
sudo systemctl --no-pager --full status "$SERVICE_NAME"
