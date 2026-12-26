#!/usr/bin/env bash
# Repeats the measurement on the database of a previous run (run.sh) to compare before and after a fix:
# S3 (a start after downtime: since the end of the previous run), S2 (steady work, better from HH:00),
# S5 (a broker restart). Without perf and heaptrack. N, TAG: as in the previous run (database
# ventus_load_$TAG); START_AT: when to start (UTC, for example 2026-12-19T21:11:40Z: exactly an hour
# after the previous one stopped), S2_MIN: length of S2 in minutes. The results are in
# loadtest-results/<date>/$TAG-after (or R); after the run, analyze.py on that directory.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
BIN=${BIN:-$ROOT/target-fp/release}
N=${N:?N}
TAG=${TAG:?TAG}
S2_MIN=${S2_MIN:-60}
START_AT=${START_AT:-}
R=${R:-$ROOT/loadtest-results/$(date -u +%F)/$TAG-after}
DB=postgres://weatherd:weatherd@localhost:5432/ventus_load_$TAG
mkdir -p "$R"

log() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$R/timeline.txt"; }
observe() {
  "$BIN/loadtest" observe --pid "$PID" --duration "$2" --stations "$N" \
    --database-url "$DB" --out "$R/$1" > "$R/$1.observe.log" 2>&1
}

if [ -n "$START_AT" ]; then
  until [ "$(date -u +%s)" -ge "$(date -u -d "$START_AT" +%s)" ]; do sleep 5; done
fi
log "=== $TAG rerun: $N stations"
(
  echo "at,name,cpu,mem"
  while true; do
    at=$(date -u +%FT%TZ)
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' \
      ventus-postgres-1 ventus-load-mosquitto-load-1 | sed "s|^|$at,|"
    free -m | awk -v at="$at" '/^Mem:/ {print at ",mem_available_mb,," $7} /^Swap:/ {print at ",swap_used_mb,," $3}'
    sleep 15
  done
) > "$R/system.csv" 2>/dev/null &
SYSTEM=$!
trap 'kill $SYSTEM 2>/dev/null' EXIT

"$BIN/loadtest" setup --database-url "$DB" --keys "$R/keys.txt" > "$R/setup.log" 2>&1 \
  || { log "setup failed"; exit 1; }
log "setup: $(tail -1 "$R/setup.log")"
( export N; . "$HERE/env.sh"; export DATABASE_URL=$DB; exec "$BIN/weatherd" ) > "$R/weatherd.log" 2>&1 &
PID=$!
log "weatherd started: pid $PID"

log "S3 start"; observe s3 15m; log "S3 end"
log "S2 start"; observe s2 "${S2_MIN}m"; log "S2 end"
log "S5 start"
observe s5 10m &
OBS=$!
sleep 120
log "broker restart"; docker restart ventus-load-mosquitto-load-1 > /dev/null; log "broker restarted"
wait $OBS
log "S5 end"

log "weatherd stop: pid $PID"; kill -TERM "$PID"; wait "$PID"; log "weatherd stopped"
log "=== $TAG rerun done"
