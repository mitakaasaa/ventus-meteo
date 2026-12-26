# Get your first measurement

You will run ventus-meteo on your own computer and read the current weather at an airport.

## Before you start

- Docker with Docker Compose
- Rust, installed with [rustup](https://rustup.rs)
- `git` and `curl`

## Steps

1. Get the code:

   ```bash
   git clone https://github.com/mitakaasaa/ventus-meteo.git
   cd ventus-meteo
   ```

2. Start the database and the message broker:

   ```bash
   docker compose -f deploy/docker-compose.yml up -d
   ```

   Docker reports that two containers have started: `ventus-postgres-1` and `ventus-mosquitto-1`.

3. Start the service:

   ```bash
   WEATHERD_BACKFILL_HOURS=24 cargo run --release -p weatherd
   ```

   The first build takes a few minutes. After that the service writes a log to the terminal; lines
   with `poll done` mean that data has arrived.

   `WEATHERD_BACKFILL_HOURS=24` limits how much past data is downloaded. Without it the service
   fetches the last 7 days, which takes longer and needs several times more disk space.

4. Leave it running and check it from another terminal:

   ```bash
   curl -s localhost:8080/healthz
   ```

   The answer starts with `{"status":"ok"`. If it says `no_data`, wait a few seconds and repeat.

5. Read the weather at Prince George airport in Canada:

   ```bash
   curl -s localhost:8080/v1/current/msc-1096453
   ```

## Result

You get one JSON object with the latest measurement:

```json
{"station": "msc-1096453", "name": "PRINCE GEORGE AIRPORT AUTO",
 "lat": 53.888996, "lon": -122.67208, "elevation": 680.44, "source": "msc-swob",
 "observed_at": "2026-12-25T20:32:00Z", "fetched_at": "2026-12-25T20:33:48.165259694Z",
 "temperature": -0.6, "dew_point": -4.2, "relative_humidity": 77.0,
 "wind_speed": 6.3055553, "wind_direction": 175.0,
 "pressure_station": 923.6, "pressure_msl": null,
 "visibility": null, "precipitation_1h": 0.0}
```

To stop the service, press `Ctrl+C`. To stop the database and the broker, run
`docker compose -f deploy/docker-compose.yml stop`; the data is kept.

This setup is for trying the service out: its passwords are simple, and nothing is encrypted. It
accepts connections only from your own computer. Do not open it to the internet as it is: see
[Install on a server](../operate/install.md).

## If something goes wrong

- **`port is already allocated`** in step 2: another program uses port 5432 or 1883. Stop it and
  repeat the step.
- **`station msc-1096453 not found`**: no data from Canada yet. Wait a minute, or take any id from
  `curl -s 'localhost:8080/v1/current?limit=5'`.
- Anything else: [Troubleshooting](troubleshooting.md).

## Next

- [Read current values](read-current-values.md)
- [Subscribe to live data](subscribe-to-live-data.md)
