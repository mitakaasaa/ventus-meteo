# Environment of weatherd in load tests; N is the number of stations.
export DATABASE_URL=postgres://weatherd:weatherd@localhost:5432/ventus_load
export WEATHERD_PROVIDER=synthetic
export WEATHERD_SYNTHETIC_STATIONS=${N:?N stations}
export WEATHERD_MQTT_PORT=1884
export WEATHERD_MQTT_CLIENT_ID=weatherd-load
export WEATHERD_HTTP_ADDR=127.0.0.1:8090
# The load comes from one address.
export WEATHERD_HTTP_ANONYMOUS_PER_MINUTE=0
export WEATHERD_HTTP_USER_PER_MINUTE=0
export WEATHERD_BACKFILL_HOURS=${BACKFILL:-26}
export RUST_LOG=info,sqlx::postgres::notice=warn
