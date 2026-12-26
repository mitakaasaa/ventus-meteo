#!/usr/bin/env bash
# A start after downtime on the load database. Downtime is imitated by deleting the last DOWN_MIN
# minutes of observations and events, as if weatherd had been down all that time. Then weatherd is
# started, `loadtest observe` runs for OBS (events over MQTT and in the database, delay of
# `weather/...`), and SIGTERM.
# RECONNECT=1: two more reconnections after observing: a network break (the broker has kept its
# retained messages) and a restart of the load test broker (it has lost everything). What weatherd
# sent again is in its log: `state sent again after connect`.
#
#   N=30000 DB=ventus_load_30k DOWN_MIN=60 OBS=6m deploy/loadtest/scenarios/catchup.sh \
#     <weatherd> <loadtest> <output directory>
#
# Deletes data, so it works only with databases `ventus_load*`. The data in the database must be fresh
# (the previous run has only just ended): the real downtime adds to the imitated one.
set -u
BIN=${1:?weatherd binary}
LT=${2:?loadtest binary}
OUT=${3:?output directory}
DOWN_MIN=${DOWN_MIN:-60}
OBS=${OBS:-6m}
RECONNECT=${RECONNECT:-}
MQTT_USER=${WEATHERD_MQTT_USERNAME:-weatherd}
MQTT_PASS=${WEATHERD_MQTT_PASSWORD:-weatherd}
DB=${DB:-ventus_load_30k}
case "$DB" in ventus_load*) ;; *) echo "not a stand database: $DB"; exit 1 ;; esac
case "$DOWN_MIN" in ''|*[!0-9]*) echo "DOWN_MIN is not a number"; exit 1 ;; esac
mkdir -p "$OUT"
export N=${N:-30000}
source "$(dirname "$0")/env.sh"
export DATABASE_URL=postgres://weatherd:weatherd@localhost:5432/$DB
export NO_COLOR=1

docker exec -i ventus-postgres-1 psql -U weatherd -d "$DB" -v ON_ERROR_STOP=1 -q \
  > "$OUT/downtime.txt" <<SQL || { cat "$OUT/downtime.txt"; exit 1; }
SELECT max(observed_at) AS last, max(observed_at) - interval '$DOWN_MIN min' AS cut
FROM observation \gset
\echo last :last cut :cut
WITH gone AS (DELETE FROM observation WHERE observed_at > :'cut' RETURNING 1)
SELECT count(*) AS observations_deleted FROM gone;
WITH gone AS (DELETE FROM event WHERE observed_at > :'cut' RETURNING 1)
SELECT count(*) AS events_deleted FROM gone;
SQL
cat "$OUT/downtime.txt"

"$BIN" > "$OUT/weatherd.log" 2>&1 &
PID=$!
"$LT" observe --pid "$PID" --duration "$OBS" --stations "$N" \
  --database-url "$DATABASE_URL" --out "$OUT/observe" > "$OUT/observe.log" 2>&1
if [ -n "$RECONNECT" ]; then
  # A connection with the same client id: the broker breaks the previous one (`PublisherConfig::connection_id`).
  ID=$(printf 'ventus mqtt client id\0%s\0%s\0' "$MQTT_USER" "$MQTT_PASS" |
    sha256sum | cut -c1-32)
  docker exec ventus-load-mosquitto-load-1 mosquitto_sub -c -i "$WEATHERD_MQTT_CLIENT_ID-$ID" \
    -u "$MQTT_USER" -P "$MQTT_PASS" -t none/reconnect -E
  sleep 15
  docker restart ventus-load-mosquitto-load-1 > /dev/null
  sleep 30
fi
kill -TERM $PID
wait $PID 2>/dev/null
grep -E "catching up|caught up|state sent again|flushed on shutdown|unsent messages" "$OUT/weatherd.log" | tail -8
