#!/usr/bin/env bash
# Two builds of weatherd go through the same downtime: rule events must match line by line (synthetic
# weather depends only on the station and the minute). Along the way, the memory of the process 45 s
# after catching up has ended and the time of the processor.
#
#   N=30000 DB=ventus_load_30k DOWN_MIN=60 deploy/loadtest/scenarios/compare.sh \
#     <weatherd before> <weatherd after> <output directory>
#
# Deletes the last DOWN_MIN minutes of data (twice), so it works only with databases `ventus_load*`.
set -uo pipefail
BEFORE=${1:?weatherd binary before}
AFTER=${2:?weatherd binary after}
OUT=${3:?output directory}
DOWN_MIN=${DOWN_MIN:-60}
DB=${DB:-ventus_load_30k}
case "$DB" in ventus_load*) ;; *) echo "not a stand database: $DB"; exit 1 ;; esac
case "$DOWN_MIN" in ''|*[!0-9]*) echo "DOWN_MIN is not a number"; exit 1 ;; esac
mkdir -p "$OUT"
export N=${N:-30000} NO_COLOR=1
source "$(dirname "$0")/env.sh"
export DATABASE_URL=postgres://weatherd:weatherd@localhost:5432/$DB
sql() { docker exec -i ventus-postgres-1 psql -U weatherd -d "$DB" -v ON_ERROR_STOP=1 -qAt "$@"; }

CUT=$(sql -c "SELECT max(observed_at) - interval '$DOWN_MIN min' FROM observation") || exit 1
[ -n "$CUT" ] || { echo "no data in $DB"; exit 1; }
run() {
  # The load test broker has no persistence: both builds begin with an empty one.
  docker restart ventus-load-mosquitto-load-1 > /dev/null
  sql -c "DELETE FROM observation WHERE observed_at > '$CUT'" \
    -c "DELETE FROM event WHERE observed_at > '$CUT'" || exit 1
  "$2" > "$OUT/$1.log" 2>&1 &
  local pid=$!
  until grep -q "going live" "$OUT/$1.log"; do
    kill -0 $pid 2> /dev/null || { echo "$1: weatherd stopped"; tail -3 "$OUT/$1.log"; exit 1; }
    sleep 0.5
  done
  sleep 45
  echo "== $1"
  grep -E "VmHWM|VmRSS|VmSwap" /proc/$pid/status | tr -s '\t ' ' '
  kill -TERM $pid
  wait $pid || echo "$1: exit code $?"
  grep "processor stats" "$OUT/$1.log" | grep -oE "(observations|events|batch_us)=[0-9]+" | tr '\n' ' '
  echo
  sql -c "SET client_min_messages = warning" -c "DROP TABLE IF EXISTS compare_$1" \
    -c "CREATE TABLE compare_$1 AS SELECT station_id, rule, transition, observed_at, reason, value,
        threshold FROM event WHERE observed_at > '$CUT'" || exit 1
}
{
  echo "cut $CUT"
  run before "$BEFORE"
  run after "$AFTER"
  # The runs end at different times: we compare the common period without the last 10 minutes (late records).
  result=$(sql -F ' ' -c "WITH upto AS (SELECT least((SELECT max(observed_at) FROM compare_before),
        (SELECT max(observed_at) FROM compare_after)) - interval '10 min' AS t),
    b AS (SELECT e.* FROM compare_before e, upto WHERE observed_at <= t),
    a AS (SELECT e.* FROM compare_after e, upto WHERE observed_at <= t)
    SELECT 'events before', (SELECT count(*) FROM b), 'after', (SELECT count(*) FROM a),
      'of window rules', (SELECT count(*) FROM b JOIN rule r ON r.id = b.rule
        WHERE r.definition->>'kind' = 'window'),
      'only before', (SELECT count(*) FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM a) x),
      'only after', (SELECT count(*) FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM b) x)")
  echo "$result"
  sql -c "DROP TABLE compare_before, compare_after"
  case "$result" in
    "events before 0 "*) echo "no events to compare"; exit 1 ;;
    *" only before 0 only after 0") ;;
    *) echo "events differ"; exit 1 ;;
  esac
} | tee "$OUT/compare.txt"
