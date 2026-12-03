#!/usr/bin/env bash
# Smoke test harness for soa-workbench.
# Starts the server against a throw-away DB, exercises key API paths,
# then stops the server and removes the DB.
#
# Usage (from repo root):
#   source .venv/bin/activate
#   bash .claude/skills/run-soa-workbench/smoke.sh [PORT]
#
# PORT defaults to 9877.
# Exit code 0 = all checks passed, non-zero = failure.

set -euo pipefail

PORT=${1:-9877}
DB=/tmp/soa-smoke-$$.db
BASE="http://localhost:${PORT}"
PASS=0; FAIL=0

# ── helpers ────────────────────────────────────────────────────────────────

check() {
    local label="$1" expected="$2" actual="$3"
    if echo "$actual" | grep -q "$expected"; then
        echo "  ✓ $label"
        ((PASS++)) || true
    else
        echo "  ✗ $label  (expected: $expected)"
        echo "    got: ${actual:0:200}"
        ((FAIL++)) || true
    fi
}

json_post() {
    curl -sf -X POST "$1" -H "Content-Type: application/json" -d "$2"
}

# ── server startup ──────────────────────────────────────────────────────────

echo "==> Starting server on port $PORT (DB: $DB)"
SOA_BUILDER_DB="$DB" uvicorn soa_builder.web.app:app \
    --port "$PORT" --log-level warning &
SERVER_PID=$!

# Wait for the server to be ready (up to 10 s)
for i in $(seq 1 20); do
    if curl -sf "$BASE/" > /dev/null 2>&1; then break; fi
    sleep 0.5
done

if ! curl -sf "$BASE/" > /dev/null 2>&1; then
    echo "ERROR: server did not start within 10 s"
    kill "$SERVER_PID" 2>/dev/null || true
    rm -f "$DB" "$DB-wal" "$DB-shm"
    exit 1
fi
echo "==> Server ready"

# ── cleanup trap ────────────────────────────────────────────────────────────

cleanup() {
    echo "==> Stopping server"
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    rm -f "$DB" "$DB-wal" "$DB-shm"
}
trap cleanup EXIT

# ── checks ──────────────────────────────────────────────────────────────────

echo
echo "── Home page ──────────────────────────────────────────────────────────"
check "GET / returns HTML" "SoA Workbench" "$(curl -sf "$BASE/")"

echo
echo "── SoA CRUD ───────────────────────────────────────────────────────────"
SOA=$(json_post "$BASE/soa" '{"name":"Smoke Study","description":"auto"}')
SOA_ID=$(echo "$SOA" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
check "POST /soa returns id" '"id"' "$SOA"
# GET /soa/{id} returns study_label/study_description, NOT name (name is internal only)
check "GET  /soa/{id} exists" '"epochs"' "$(curl -sf "$BASE/soa/$SOA_ID")"

echo
echo "── Visits ─────────────────────────────────────────────────────────────"
VISIT=$(json_post "$BASE/soa/$SOA_ID/visits" '{"name":"Screening"}')
VISIT_ID=$(echo "$VISIT" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
check "POST visits" '"id"' "$VISIT"
check "GET  visits list" "Screening" "$(curl -sf "$BASE/soa/$SOA_ID/visits")"

echo
echo "── Activities ─────────────────────────────────────────────────────────"
ACT=$(json_post "$BASE/soa/$SOA_ID/activities" '{"name":"Informed Consent"}')
ACT_ID=$(echo "$ACT" | python3 -c "import sys,json; print(json.load(sys.stdin)['activity_id'])")
check "POST activities" '"activity_id"' "$ACT"
check "GET  activities list" "Informed Consent" \
    "$(curl -sf "$BASE/soa/$SOA_ID/activities")"

echo
echo "── Matrix cell ─────────────────────────────────────────────────────────"
CELL=$(json_post "$BASE/soa/$SOA_ID/cells" \
    "{\"visit_id\":$VISIT_ID,\"activity_id\":$ACT_ID,\"status\":\"X\"}")
check "POST cells" '"cell_id"' "$CELL"

echo
echo "── Matrix read ──────────────────────────────────────────────────────────"
check "GET matrix activities" "Informed Consent" \
    "$(curl -sf "$BASE/soa/$SOA_ID/matrix")"

echo
echo "── HTML export ──────────────────────────────────────────────────────────"
check "GET export/html" "SoA Matrix" "$(curl -sf "$BASE/soa/$SOA_ID/export/html")"

echo
echo "── USDM JSON export ─────────────────────────────────────────────────────"
USDM=$(curl -sf "$BASE/soa/$SOA_ID/usdm_json/full")
check "GET usdm_json/full study name" "Smoke Study" "$USDM"
check "GET usdm_json/full has versions" '"versions"' "$USDM"

echo
echo "── Bundle export ────────────────────────────────────────────────────────"
check "GET export/bundle" '"format_version"' \
    "$(curl -sf "$BASE/soa/$SOA_ID/export/bundle")"

echo
echo "── UI pages ─────────────────────────────────────────────────────────────"
check "GET /ui/soa/{id}/edit" "Editing SoA" \
    "$(curl -sf "$BASE/ui/soa/$SOA_ID/edit")"

# ── summary ─────────────────────────────────────────────────────────────────

echo
echo "════════════════════════════════════════════════════════════════════════"
echo "  PASSED: $PASS   FAILED: $FAIL"
echo "════════════════════════════════════════════════════════════════════════"

[ "$FAIL" -eq 0 ]
