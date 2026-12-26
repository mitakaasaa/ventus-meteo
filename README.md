# ventus-meteo

Current weather measurements of stations in Canada and Europe, from 26 open sources, in one format.

ventus-meteo collects the data, converts it to the same units and serves it over **REST** and **MQTT**. It
also tells you when frost, fog or strong wind starts and ends at a station, or a condition of your own.

- **Measurements, not forecasts.** Every value says which station and source it comes from and when it was
  measured.
- **Fresh.** Stations report every minute to every hour, depending on the country.
- **History.** Measurements are kept for 30 days, hourly and daily values forever. After downtime the service
  collects what it missed, up to 7 days back, where the source has an archive.
- **Honest about quality.** Silent stations and broken sensors are marked.
- **Small.** One program in Rust, with Postgres (TimescaleDB) and Mosquitto next to it.

## Try it

You need Docker, Rust ([rustup](https://rustup.rs)), `curl` and, for MQTT, `mosquitto_sub`.

```bash
docker compose -f deploy/docker-compose.yml up -d
WEATHERD_BACKFILL_HOURS=24 cargo run --release -p weatherd
```

After the build, in another terminal:

```bash
curl -s localhost:8080/v1/current/msc-1096453
```

```json
{"station": "msc-1096453", "name": "PRINCE GEORGE AIRPORT AUTO", "source": "msc-swob",
 "observed_at": "2026-12-25T20:32:00Z", "temperature": -0.6, "wind_speed": 6.3055553, ...}
```

Or follow frost at all stations as it starts and ends:

```bash
mosquitto_sub -h localhost -v -t 'events/+/frost'
```

Step by step: [Get your first measurement](docs/guide/quick-start.md).

## Documentation

- [Use the data](docs/README.md#guides): REST, MQTT, your own rules
- [Run your own server](docs/README.md#run-your-own-server)
- [Work on the code](docs/README.md#work-on-the-code): setup, architecture, how to add a source
- [Data sources](docs/reference/sources.md): countries, how often data comes, licences

## Status

The service works, but there has been no release yet: REST and MQTT may still change without notice. What is
missing is in the [roadmap](docs/roadmap.md).

## Licence

The code and the documentation are under the [MIT](LICENSE-MIT) or the [Apache 2.0](LICENSE-APACHE) licence,
as you prefer. Unless you say otherwise, what you contribute is under both, without further conditions. See
[Contributing](CONTRIBUTING.md).

This does not cover:

- **The measurements.** They belong to the weather services, and most of them require that you name them:
  [Credit the data sources](docs/guide/credit-the-sources.md).
- **Files from others in this repository**: the [BUFR tables](crates/collector/src/bufr/tables/LICENSE.md),
  the lists of stations (`stations.csv` in `crates/collector/src/`), answers of the sources saved for tests
  (`crates/collector/tests/fixtures/`), and the [skill](.claude/skills/rust-best-practices/LICENSE) in
  `.claude/`.
