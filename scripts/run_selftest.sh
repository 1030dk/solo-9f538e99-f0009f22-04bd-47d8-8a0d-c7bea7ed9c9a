#!/usr/bin/env bash
# Start the API locally on an ephemeral DATA_DIR and run scripts/selftest.py.
#
# Usage:
#   PYTHON=/tmp/rfvenv/bin/python ./scripts/run_selftest.sh [PORT]
#
# The server is stopped automatically when the script exits.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${1:-${PORT:-8000}}"
PYTHON_BIN="${PYTHON:-python3}"
DATA_DIR="${DATA_DIR:-$ROOT/data-selftest}"
LOG_FILE="$DATA_DIR-uvicorn.log"

mkdir -p "$DATA_DIR"

echo "[run_selftest] python=$PYTHON_BIN port=$PORT data_dir=$DATA_DIR"
echo "[run_selftest] starting uvicorn (log: $LOG_FILE)"

DATA_DIR="$DATA_DIR" \
  "$PYTHON_BIN" -m uvicorn app.main:app \
    --app-dir "$ROOT" \
    --host 127.0.0.1 \
    --port "$PORT" \
    >"$LOG_FILE" 2>&1 &
SERVER_PID=$!

cleanup() {
  if kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

# Wait for /healthz (up to ~40s).
for _ in $(seq 1 80); do
  if curl -fsS "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "[run_selftest] uvicorn exited early; last log lines:" >&2
    tail -n 80 "$LOG_FILE" >&2 || true
    exit 1
  fi
  sleep 0.5
done

BASE_URL="http://127.0.0.1:${PORT}" \
  SELFTEST_REPORT="${SELFTEST_REPORT:-$DATA_DIR/selftest-report.json}" \
  "$PYTHON_BIN" "$ROOT/scripts/selftest.py"

echo "[run_selftest] selftest finished; uvicorn log: $LOG_FILE"
