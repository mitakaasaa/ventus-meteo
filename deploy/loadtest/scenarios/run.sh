#!/usr/bin/env bash
# The runs of stage 5 for one network size: S1, S2, S4, S5 (under perf with windows), S3 (downtime),
# S6 (system rules only), then a short run under heaptrack.
# N: stations, TAG: name (10k, 30k), DOWN: downtime of S3 in seconds, S2_MIN: length of S2 in minutes,
# SKIP_S6=1: without S6 and heaptrack (S6 is better run separately, s6.sh: it does not include HH:00).
# The results are in loadtest-results/<date>/<TAG>; after the run: flame.sh and analyze.py on that directory.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
# Build with frame pointers (perf can unwind the stack only this way), in a target directory of its own:
#   RUSTFLAGS="-C force-frame-pointers=yes" CARGO_TARGET_DIR=target-fp cargo build --release -p weatherd -p ventus-loadtest
BIN=${BIN:-$ROOT/target-fp/release}
N=${N:?N}
TAG=${TAG:?TAG}
DOWN=${DOWN:-3600}
S2_MIN=${S2_MIN:-60}
# SMOKE=1: everything takes a minute, to check the scenario itself.
SMOKE=${SMOKE:-0}
d() { if [ "$SMOKE" = 1 ]; then echo "$2"; else echo "$1"; fi; }
R=${R:-$ROOT/loadtest-results/$(date -u +%F)/$TAG}
DB=postgres://weatherd:weatherd@localhost:5432/ventus_load_$TAG
mkdir -p "$R"
# fifo for controlling perf
J=$(mktemp -d)

log() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$R/timeline.txt"; }

# A perf recording window: enable, wait, disable (perf is started with -D -1).
perf_window() {
  log "perf $1 enable"
  timeout 10 bash -c "echo enable > $J/ctl; head -c 4 $J/ack" > /dev/null || log "perf enable failed"
  sleep "$2"
  timeout 10 bash -c "echo disable > $J/ctl; head -c 4 $J/ack" > /dev/null || log "perf disable failed"
  log "perf $1 disable"
}

# The weatherd process among the descendants of $1 (perf and heaptrack start it themselves).
descendant() {
  local p q
  for p in $(pgrep -x weatherd); do
    q=$p
    while [ "$q" -gt 1 ]; do
      q=$(awk '/^PPid:/ {print $2}' "/proc/$q/status" 2>/dev/null || echo 1)
      [ "$q" = "$1" ] && { echo "$p"; return; }
    done
  done
}

# Starts weatherd; $1 is the name of the log, the rest is a wrapper (perf/heaptrack) or nothing.
start_weatherd() {
  local name=$1; shift
  (
    export N
    . "$HERE/env.sh"
    export DATABASE_URL=$DB
    exec "$@" "$BIN/weatherd"
  ) > "$R/$name.log" 2>&1 &
  WRAP=$!
  PID=""
  for _ in $(seq 1 100); do
    if [ $# -eq 0 ]; then PID=$WRAP; else PID=$(descendant "$WRAP"); fi
    [ -n "$PID" ] && break
    sleep 0.1
  done
  log "weatherd started ($name): pid $PID wrapper $WRAP"
}

stop_weatherd() {
  log "weatherd stop: pid $PID"
  kill -TERM "$PID"
  wait "$WRAP"
  log "weatherd stopped"
}

observe() { # name, duration
  "$BIN/loadtest" observe --pid "$PID" --duration "$2" --stations "$N" \
    --database-url "$DB" --out "$R/$1" > "$R/$1.observe.log" 2>&1
}

log "=== $TAG: $N stations"

# Postgres, the broker and the memory of the machine, every 15 s for the whole run.
(
  echo "at,name,cpu,mem"
  while true; do
    at=$(date -u +%FT%TZ)
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' ventus-postgres-1 ventus-load-mosquitto-load-1 \
      | sed "s|^|$at,|"
    free -m | awk -v at="$at" '/^Mem:/ {print at ",mem_available_mb,," $7} /^Swap:/ {print at ",swap_used_mb,," $3}'
    sleep 15
  done
) > "$R/system.csv" 2>/dev/null &
SYSTEM=$!
trap 'kill $SYSTEM 2>/dev/null; rm -rf "$J"' EXIT
"$BIN/loadtest" setup --database-url "$DB" --keys "$R/keys.txt" > "$R/setup.log" 2>&1 || { log "setup failed"; exit 1; }
log "setup: $(tail -1 "$R/setup.log")"

mkfifo "$J/ctl" "$J/ack"
start_weatherd weatherd perf record -k realtime -e cpu-clock:u -F 99 --call-graph fp --user-callchains \
  -D -1 --control "fifo:$J/ctl,$J/ack" -o "$R/perf.data" --
[ -n "$PID" ] || { log "no weatherd pid"; exit 1; }

# S1: the first start on an empty database, 26 h of history in the background.
log "S1 start"
observe s1 "$(d 15m 70s)" &
OBS=$!
sleep 5; perf_window s1 "$(d 60 20)"
wait $OBS
log "S1 end"

# S2: steady work.
log "S2 start"
observe s2 "${S2_MIN}m" &
OBS=$!
sleep $(( S2_MIN * 60 / 3 )); perf_window s2 "$(d 120 20)"
wait $OBS
log "S2 end"

# S4: REST under load.
log "S4 start"
observe s4 "$(d 11m 100s)" &
OBS=$!
sleep 30
"$BIN/loadtest" api --duration "$(d 10m 60s)" --concurrency 8 --stations "$N" --keys "$R/keys.txt" --out "$R/s4" > "$R/s4.api.log" 2>&1 &
API=$!
sleep "$(d 240 10)"; perf_window s4 "$(d 60 20)"
wait $API; wait $OBS
log "S4 end"

# S5: a restart of the load test broker.
log "S5 start"
observe s5 "$(d 10m 70s)" &
OBS=$!
sleep "$(d 120 20)"; log "broker restart"; docker restart ventus-load-mosquitto-load-1 > /dev/null; log "broker restarted"
wait $OBS
log "S5 end"

# S3: downtime and a start.
stop_weatherd
log "S3 down for $DOWN s"
sleep "$DOWN"
start_weatherd weatherd-s3
log "S3 start"
observe s3 "$(d 15m 70s)"
log "S3 end"

if [ "${SKIP_S6:-0}" = 1 ]; then
  stop_weatherd
  log "=== $TAG done"
  exit 0
fi

# S6: system rules only.
log "S6 setup --rules 0"
"$BIN/loadtest" setup --database-url "$DB" --rules 0 --keys "$R/keys-s6.txt" > "$R/setup-s6.log" 2>&1
log "setup: $(tail -1 "$R/setup-s6.log")"
sleep "$(d 90 10)"
log "S6 start"
observe s6 "$(d 20m 70s)"
log "S6 end"
"$BIN/loadtest" setup --database-url "$DB" --rules 50 --keys "$R/keys.txt" > "$R/setup-back.log" 2>&1
log "rules back: $(tail -1 "$R/setup-back.log")"
sleep "$(d 90 10)"

# Memory: a short downtime and a run under heaptrack.
stop_weatherd
start_weatherd weatherd-heaptrack heaptrack --record-only -o "$R/heaptrack-data"
log "heaptrack start"
observe heaptrack "$(d 15m 70s)"
stop_weatherd
log "=== $TAG done"
