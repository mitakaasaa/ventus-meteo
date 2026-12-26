#!/usr/bin/env bash
# Measures REST under load on the load database: start weatherd, wait until catching up ends
# (`catching_up: false` in `/healthz`), 20 s more, `loadtest api` (8 clients), SIGTERM.
#
#   N=30000 DB=ventus_load_30k KEYS=<keys.txt> deploy/loadtest/scenarios/api.sh \
#     <weatherd> <loadtest> <output directory> [seconds of load]
#
# KEYS: keys of the load test users (`loadtest setup`; not committed). The output directory gets
# `api.md`, `api.csv` (every request), `loadtest.log`, `weatherd.log` (with `processor stats` that
# have `queries`, `query_us`, `query_max_us`).
set -u
BIN=${1:?weatherd binary}
LT=${2:?loadtest binary}
OUT=${3:?output directory}
DUR=${4:-120}
KEYS=${KEYS:?keys of stand users}
mkdir -p "$OUT"
export N=${N:-30000}
source "$(dirname "$0")/env.sh"
export DATABASE_URL=postgres://weatherd:weatherd@localhost:5432/${DB:-ventus_load_30k}
export NO_COLOR=1
"$BIN" > "$OUT/weatherd.log" 2>&1 &
PID=$!
until curl -sf localhost:8090/healthz 2>/dev/null | grep -q '"catching_up":false'; do
  kill -0 $PID 2>/dev/null || { echo "weatherd exited"; tail -5 "$OUT/weatherd.log"; exit 1; }
  sleep 1
done
echo "live at $(date -u +%T)"
sleep 20
"$LT" api --base-url http://127.0.0.1:8090 --duration "${DUR}s" --concurrency 8 --stations "$N" \
  --keys "$KEYS" --out "$OUT" > "$OUT/loadtest.log" 2>&1
sleep 5
kill -TERM $PID
wait $PID 2>/dev/null
echo "done"
