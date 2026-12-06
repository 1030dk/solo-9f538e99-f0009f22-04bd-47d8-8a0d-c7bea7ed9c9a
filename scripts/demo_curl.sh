#!/usr/bin/env bash
# Manual curl walkthrough of the render-farm API (also useful from a host
# against `docker compose up` on http://127.0.0.1:8000).
#
# Usage:
#   BASE_URL=http://127.0.0.1:8000 PYTHON=python3 ./scripts/demo_curl.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
PY="${PYTHON:-python3}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "== 1) health =="
curl -fsS "$BASE_URL/healthz" | "$PY" -m json.tool | head -12

echo
echo "== 2) submit a 3-frame job with small delays =="
RESP="$(curl -fsS -X POST "$BASE_URL/api/v1/jobs" \
  -H 'Content-Type: application/json' \
  -d '{"name":"curl-demo","frame_count":3,
       "injection":{"render_delay":0.1,"verify_delay":0.1}}')"
JID="$(printf '%s' "$RESP" | "$PY" -c 'import sys,json;print(json.load(sys.stdin)["id"])')"
echo "job id: $JID"

# wait_json <path> <python predicate over the JSON document d>
wait_json() {
  local path="$1"; local expr="$2"; local body
  for _ in $(seq 1 80); do
    body="$(curl -fsS "$BASE_URL$path" || true)"
    if printf '%s' "$body" | PRED_EXPR="$expr" "$PY" -c \
      'import sys,json,os; d=json.load(sys.stdin); sys.exit(0 if eval(os.environ["PRED_EXPR"]) else 1)' \
      2>/dev/null; then
      printf '%s' "$body"
      return 0
    fi
    sleep 0.5
  done
  echo "timeout waiting for: $expr" >&2
  return 1
}

echo
echo "== 3) wait for the first published film =="
wait_json "/api/v1/jobs/$JID" 'd["published_round"] == 1' > "$TMP_DIR/job1.json"
"$PY" - "$TMP_DIR/job1.json" <<'PYEOF'
import json, sys
d = json.load(open(sys.argv[1]))
print("published_round:", d["published_round"], "| status:", d["status"])
for f in d["frames"]:
    print(f"  frame {f['number']:>3}: active_round={f['active_round']} status={f['status']}")
PYEOF

echo
echo "== 4) download current film (round 1) and hash it =="
curl -fsS -D "$TMP_DIR/h1" -o "$TMP_DIR/film-r1.zip" "$BASE_URL/api/v1/jobs/$JID/film/download"
grep -i '^x-film-round' "$TMP_DIR/h1"
sha256sum "$TMP_DIR/film-r1.zip"

echo
echo "== 5) accept a single-frame rework of frame 2 with injected VERIFY failure =="
curl -fsS -X POST "$BASE_URL/api/v1/jobs/$JID/frames/2/rework" \
  -H 'Content-Type: application/json' \
  -d '{"note":"demo injected verify failure",
       "injection":{"verify_delay":0.1,"verify_fail":true}}' >/dev/null
wait_json "/api/v1/jobs/$JID" \
  'any(f["number"]==2 and f["active_attempt"]["status"]=="verify_failed" for f in d["frames"])' \
  > "$TMP_DIR/job2.json"
"$PY" - "$TMP_DIR/job2.json" <<'PYEOF'
import json, sys
d = json.load(open(sys.argv[1]))
print("published_round:", d["published_round"], "| job status:", d["status"])
f2 = next(f for f in d["frames"] if f["number"] == 2)
print("  frame 2 active round:", f2["active_round"], "status:", f2["status"])
print("  failure:", (f2["active_attempt"].get("error") or "")[:120])
PYEOF

echo
echo "== 6) current download must still be the original round-1 film, byte-identical =="
curl -fsS -D "$TMP_DIR/h2" -o "$TMP_DIR/film-after-fail.zip" \
  "$BASE_URL/api/v1/jobs/$JID/film/download"
grep -i '^x-film-round' "$TMP_DIR/h2"
sha256sum "$TMP_DIR/film-after-fail.zip"

echo
echo "== 7) rework frame 2 again with success -> film round 2 replaces it =="
curl -fsS -X POST "$BASE_URL/api/v1/jobs/$JID/frames/2/rework" \
  -H 'Content-Type: application/json' \
  -d '{"note":"demo recovery","injection":{"verify_delay":0.1}}' >/dev/null
wait_json "/api/v1/jobs/$JID" 'd["published_round"] == 2' > "$TMP_DIR/job3.json"
curl -fsS -D "$TMP_DIR/h3" -o "$TMP_DIR/film-r2.zip" "$BASE_URL/api/v1/jobs/$JID/film/download"
grep -i '^x-film-round' "$TMP_DIR/h3"
sha256sum "$TMP_DIR/film-r2.zip"
"$PY" - "$TMP_DIR/job3.json" <<'PYEOF'
import json, sys
d = json.load(open(sys.argv[1]))
print("published_round:", d["published_round"], "| films:", [f["round"] for f in d["films"]])
for f in d["frames"]:
    print(f"  frame {f['number']:>3}: active_round={f['active_round']} status={f['status']}")
PYEOF

echo
echo "== 8) shared verify slot / queue state =="
curl -fsS "$BASE_URL/api/v1/system" | "$PY" -m json.tool

echo
echo "Demo walkthrough completed for job $JID"
