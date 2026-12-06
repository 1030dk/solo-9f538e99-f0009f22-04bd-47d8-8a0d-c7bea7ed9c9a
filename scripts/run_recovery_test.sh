#!/usr/bin/env bash
# Run the crash-recovery end-to-end test (scripts/recovery_test.py).
#
# The test manages its own uvicorn processes and data roots; no external
# server is required. Works on the host with the locked dependencies
# installed (PYTHON=python3 by default) and inside the Docker image:
#
#   docker compose exec -T render-farm python /app/scripts/recovery_test.py
#
# Usage:
#   PYTHON=/tmp/rfvenv/bin/python ./scripts/run_recovery_test.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_BIN="${PYTHON:-python3}"

export RECOVERY_REPORT="${RECOVERY_REPORT:-$ROOT/docs/recovery-report.json}"
export RECOVERY_DATA_ROOT="${RECOVERY_DATA_ROOT:-/tmp/rf-recovery}"

echo "[run_recovery] python=$PYTHON_BIN report=$RECOVERY_REPORT data_root=$RECOVERY_DATA_ROOT"
exec "$PYTHON_BIN" "$ROOT/scripts/recovery_test.py"
