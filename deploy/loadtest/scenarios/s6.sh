#!/usr/bin/env bash
# A clean S6: the same weatherd with 53 and then 3 rules, 20 min of observing and a perf window for each.
# The database is the one left after run.sh (ventus_load_$TAG).
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
# Build with frame pointers (perf can unwind the stack only this way), in a target directory of its own:
#   RUSTFLAGS="-C force-frame-pointers=yes" CARGO_TARGET_DIR=target-fp cargo build --release -p weatherd -p ventus-loadtest
BIN=${BIN:-$ROOT/target-fp/release}
N=${N:?N}
TAG=${TAG:?TAG}
R=${R:-$ROOT/loadtest-results/$(date -u +%F)/$TAG/s6-clean}
DB=postgres://weatherd:weatherd@localhost:5432/ventus_load_$TAG
OBS=${OBS:-20m}
mkdir -p "$R"
log() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$R/timeline.txt"; }
perf_window() {
  log "perf $1 enable"
  timeout 10 bash -c "echo enable > $J/ctl; head -c 4 $J/ack" > /dev/null || log "perf enable failed"
  sleep "$2"
  timeout 10 bash -c "echo disable > $J/ctl; head -c 4 $J/ack" > /dev/null || log "perf disable failed"
  log "perf $1 disable"
}
observe() {
  "$BIN/loadtest" observe --pid "$PID" --duration "$OBS" --stations "$N" \
    --database-url "$DB" --out "$R/$1" > "$R/$1.observe.log" 2>&1
}
rules() {
  "$BIN/loadtest" setup --database-url "$DB" --rules "$1" --keys "$R/keys-$1.txt" > "$R/setup-$1.log" 2>&1
  log "rules $1: $(tail -1 "$R/setup-$1.log")"
}

log "=== s6-clean $TAG"
J=$(mktemp -d); mkfifo "$J/ctl" "$J/ack"
trap 'rm -rf "$J"' EXIT
(
  export N
  . "$HERE/env.sh"
  export DATABASE_URL=$DB
  exec perf record -k realtime -e cpu-clock:u -F 99 --call-graph fp --user-callchains \
    -D -1 --control "fifo:$J/ctl,$J/ack" -o "$R/perf.data" -- "$BIN/weatherd"
) > "$R/weatherd.log" 2>&1 &
WRAP=$!
PID=""
for _ in $(seq 1 100); do PID=$(pgrep -P "$WRAP" -x weatherd || true); [ -n "$PID" ] && break; sleep 0.1; done
[ -n "$PID" ] || { log "no weatherd pid"; exit 1; }
log "weatherd started: pid $PID"

# Wait for minute $1 of the hour: the phases must not include HH:00 (the batch of hourly stations),
# otherwise the comparison of 3 and 53 rules would be mixed with the hourly peak.
at_minute() {
  while [ "$(date -u +%-M)" != "$1" ]; do sleep 10; done
}

# First 53 rules (enabled long ago, the state has settled), then 3: disabling closes the states at
# once, while enabling would accumulate `started` for another hour.
at_minute 5
log "rules50 start"
observe rules50 &
O=$!
sleep 300; perf_window rules50 120
wait $O
log "rules50 end"
rules 0
at_minute 30
log "rules0 start"
observe rules0 &
O=$!
sleep 300; perf_window rules0 120
wait $O
log "rules0 end"
rules 50

log "weatherd stop"
kill -TERM "$PID"; wait "$WRAP"
log "=== s6-clean done"
