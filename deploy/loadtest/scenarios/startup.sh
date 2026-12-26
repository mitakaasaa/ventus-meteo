#!/usr/bin/env bash
# Measures a start of weatherd on the load database: from starting the process to `rules loaded`, then SIGTERM.
# Prints the time, peak memory and CPU of weatherd, the CPU of the Postgres container (cgroup) and its
# peak memory (the summary is also in $OUT/<label>.summary); the log is in $OUT/<label>.log.
#
#   N=30000 DB=ventus_load_30k deploy/loadtest/scenarios/startup.sh <weatherd> <label> [connections]
#
# STOP_AFTER=<seconds>: SIGTERM not right after `rules loaded` but later (a shutdown in the middle of
# catching up). The summary then has the shutdown time too: from the signal to `stopped`, by the log
# timestamps.
#
# After `rules loaded` weatherd has time to begin catching up, and the shutdown falls on that: the
# processor drops the pieces not started, the writer writes what it can within its deadline, the next
# start finds the rest as a gap (the final grep shows how much). What was written moves the data of
# the database ahead. To compare, measure in a row on one database, from the second run on (the first
# one reads from disk).
set -u
BIN=${1:?weatherd binary}
TAG=${2:?tag}
CONN=${3:-8}
OUT=${OUT:-startup-results}
mkdir -p "$OUT"
export N=${N:-30000}
# env.sh sets a RUST_LOG of its own: the one given at the call takes precedence.
FILTER=${RUST_LOG:-info,sqlx::postgres::notice=warn,weatherd::restore=debug}
source "$(dirname "$0")/env.sh"
export DATABASE_URL=postgres://weatherd:weatherd@localhost:5432/${DB:-ventus_load_30k}
export WEATHERD_DB_RESTORE_CONNECTIONS=$CONN
export NO_COLOR=1
export RUST_LOG=$FILTER
LOG=$OUT/$TAG.log

CG=/sys/fs/cgroup/system.slice/docker-$(docker inspect -f '{{.Id}}' ventus-postgres-1).scope/cpu.stat
pg_cpu_us() { awk '/usage_usec/ {print $2}' "$CG"; }
( while true; do
    docker stats --no-stream --format '{{.MemUsage}}' ventus-postgres-1 2>/dev/null | cut -d/ -f1
    sleep 0.5
  done ) > "$OUT/$TAG.pgmem" &
MEM=$!

PG0=$(pg_cpu_us)
T0=$(date +%s.%N)
"$BIN" > "$LOG" 2>&1 &
PID=$!
while ! grep -q "rules loaded" "$LOG"; do
  if ! kill -0 $PID 2>/dev/null; then
    echo "$TAG: weatherd exited before rules loaded"; tail -5 "$LOG"; kill $MEM; exit 1
  fi
  sleep 0.05
done
T1=$(date +%s.%N)
PG1=$(pg_cpu_us)
HWM=$(awk '/VmHWM/ {print $2}' /proc/$PID/status)
read -r UT ST < <(awk '{print $14, $15}' /proc/$PID/stat)
sleep "${STOP_AFTER:-0}"
kill -TERM $PID; wait $PID 2>/dev/null
kill $MEM 2>/dev/null; wait $MEM 2>/dev/null
PG_MEM=$(sort -h "$OUT/$TAG.pgmem" | tail -1)
python3 - "$TAG" "$T0" "$T1" "$UT" "$ST" "$(getconf CLK_TCK)" "$HWM" "$PG0" "$PG1" "$PG_MEM" <<'EOF' | tee "$OUT/$TAG.summary"
import sys
tag, t0, t1, ut, st, tck, hwm, pg0, pg1, pg_mem = sys.argv[1:]
print(f"{tag}: to rules loaded {float(t1) - float(t0):.1f} s, "
      f"weatherd rss peak {int(hwm) // 1024} MB, cpu {(int(ut) + int(st)) / int(tck):.1f} s, "
      f"postgres cpu {(int(pg1) - int(pg0)) / 1e6:.1f} s, memory peak {pg_mem}")
EOF
python3 - "$TAG" "$LOG" <<'EOF' | tee -a "$OUT/$TAG.summary"
import re, sys
from datetime import datetime
tag, log = sys.argv[1:]
def at(line):
    return datetime.fromisoformat(line[:26])
signal = stopped = None
late = False
for line in open(log, encoding="utf-8", errors="replace"):
    if "shutdown signal received" in line:
        signal = at(line)
    elif "tasks did not stop in time" in line:
        late = True
    elif re.search(r" INFO weatherd: stopped$", line.rstrip()):
        stopped = at(line)
if signal and stopped:
    print(f"{tag}: stop {(stopped - signal).total_seconds():.1f} s" + (", timed out" if late else ""))
EOF
grep -E "collected periods loaded|hot state restored|rule windows restored|state restored from|rules loaded|unprocessed batches dropped|batch in progress not sent on|past observations not written|flushed on shutdown|flush on shutdown|not persisted|did not stop in time" "$LOG" \
  | sed -E 's/^[0-9T:.-]+Z +(INFO|WARN|ERROR) +[^:]+: //' | cut -c1-300
