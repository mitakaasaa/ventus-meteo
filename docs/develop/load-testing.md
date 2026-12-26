# Test under load

Load tests answer how much memory and processor time the service needs for a given number of stations, and how long
data waits. The stations are invented (`WEATHERD_PROVIDER=synthetic`), so no real source is asked.

The stand has its own database, `ventus_load`, and its own broker on port 1884. The programs refuse to run on a database
with real stations.

## Run

1. Start the broker and build:

   ```bash
   docker compose -f deploy/docker-compose.yml up -d postgres
   docker compose -f deploy/loadtest/docker-compose.yml up -d
   cargo build --release -p weatherd -p ventus-loadtest
   ```

2. Create the database, the users and 50 rules for all stations:

   ```bash
   target/release/loadtest setup
   ```

3. Start the service with 1,000 stations:

   ```bash
   DATABASE_URL=postgres://weatherd:weatherd@localhost:5432/ventus_load \
     WEATHERD_PROVIDER=synthetic WEATHERD_SYNTHETIC_STATIONS=1000 \
     WEATHERD_MQTT_PORT=1884 WEATHERD_MQTT_CLIENT_ID=weatherd-load \
     WEATHERD_HTTP_ANONYMOUS_PER_MINUTE=0 WEATHERD_HTTP_USER_PER_MINUTE=0 \
     WEATHERD_HTTP_ADDR=127.0.0.1:8090 target/release/weatherd
   ```

4. In another terminal, watch it. New data comes once a minute, so take at least 5 minutes:

   ```bash
   target/release/loadtest observe --pid $(pgrep -x weatherd) --duration 10m --stations 1000 \
     --out loadtest-results/my-run
   ```

   The table in `loadtest-results/my-run/summary.md` has memory, processor time, delays and lost events.

5. To load the REST API at the same time:

   ```bash
   target/release/loadtest api --duration 5m --stations 1000 --out loadtest-results/my-run-api
   ```

`--stations` has to be the same as in step 3. All options: `target/release/loadtest help`.

## Read the results

- Run it on a quiet computer, and compare only runs from the same one.
- The first minutes are not typical: history is being filled. Look at a run after `catching_up` has become `false`.
- Hourly stations report at the full hour, so that is the moment of the highest load. Include it.
- The log of the service has `processor stats`, `storage writer stats` and `mqtt publisher stats` once a minute.
  Divide by `period_ms`, not by 60 seconds.

Longer scenarios, such as a start after an hour of downtime or a comparison of two builds, are in
`deploy/loadtest/scenarios/`; each file explains itself at the top. The results of earlier runs are in
`loadtest-results/`.

## Clean up

Stop the service. **This deletes the data of the stand:**

```bash
docker compose -f deploy/docker-compose.yml exec postgres \
  psql -U weatherd -d postgres -c 'DROP DATABASE ventus_load'
docker compose -f deploy/loadtest/docker-compose.yml down -v
```
