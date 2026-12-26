# Settings

The service reads its settings from environment variables. Each has a default. On a server they are kept
in `/opt/ventus/.env`, see [Install on a server](../operate/install.md); restart the service after a
change. A value that cannot be understood stops the start with an error that names the variable. An empty
value is not the same as no value: delete the line instead.

## Common

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgres://weatherd:weatherd@localhost:5432/weatherd` | Address of the database, with the password |
| `WEATHERD_HTTP_ADDR` | `127.0.0.1:8080` | Where the REST API listens. It has no encryption of its own, so keep it local and put a proxy in front |
| `WEATHERD_MQTT_HOST`, `WEATHERD_MQTT_PORT` | `localhost`, `1883` | The MQTT broker. The connection is not encrypted, so the broker should be on the same machine or in a private network |
| `WEATHERD_MQTT_USERNAME`, `WEATHERD_MQTT_PASSWORD` | `weatherd`, `weatherd` | Login at the broker |
| `WEATHERD_MQTT_CLIENT_ID` | `weatherd` | Name of the service: its state is published in `status/<name>` |
| `WEATHERD_PROVIDER` | all, except those [switched off by default](sources.md#switched-off-by-default) | Which [sources](sources.md) to use, separated by commas: `msc-swob,metar`. The list replaces the default, it does not add to it |
| `WEATHERD_BACKFILL_HOURS` | `168` | [How far back](#how-far-back-missed-data-is-collected) to collect what was missed, in hours. At most 168, `0` turns it off |
| `RUST_LOG` | `info` | How much to log. `warn` leaves only problems, `info,ventus_collector=debug` shows more about collecting |

## Request limits

How they work for the caller is in [Read current values](../guide/read-current-values.md#request-limits).

| Variable | Default | Meaning |
|---|---|---|
| `WEATHERD_HTTP_ANONYMOUS_PER_MINUTE` | `60` | Requests a minute without a key, for one address. Requests with a wrong key have a separate limit of the same size. `0` turns both off |
| `WEATHERD_HTTP_USER_PER_MINUTE` | `600` | Requests a minute with a key, for one user. `0` turns it off |
| `WEATHERD_HTTP_TRUSTED_PROXIES` | none | IP addresses of your own proxies, separated by commas: `127.0.0.1`. Behind a proxy, all requests come from its address. The service takes the real one from `X-Forwarded-For`, but only if the request comes from an address in this list. **Without it, all clients behind the proxy share one limit** |

List only proxies that write `X-Forwarded-For` themselves, as Caddy does. Otherwise a client could write
any address there and get around the limit.

## Database

| Variable | Default | Meaning |
|---|---|---|
| `WEATHERD_MIGRATE` | `true` | Update the structure of the database at the start. With `false` you have to do it yourself, with `sqlx migrate run` |
| `WEATHERD_DB_MAX_CONNECTIONS` | `5` | Connections to the database while the service works |
| `WEATHERD_DB_RESTORE_CONNECTIONS` | `8` | Connections used to read the last day at the start. More than there are processor cores does not help |
| `WEATHERD_DB_FLUSH_SECS` | `5` | How often measurements are written, in seconds |

## Requests to the sources

| Variable | Default | Meaning |
|---|---|---|
| `WEATHERD_USER_AGENT` | `ventus-meteo/<version>` | How the service introduces itself |
| `WEATHERD_HTTP_TIMEOUT_SECS` | `30` | How long to wait for an answer. `e-soh` and `meteohub` always get at least 60 |

You rarely need the next three groups. The defaults follow the delays and limits of the sources: asking
more often mostly brings the same data and may get you blocked, and a shorter window loses late reports.

**Pause between requests**, in seconds:

| Variable | Default | Source |
|---|---|---|
| `WEATHERD_POLL_INTERVAL_SECS` | `60` | `msc-swob`, `shmu`, `wis2` |
| `WEATHERD_SWOB_LATE_INTERVAL_SECS` | `300` | `msc-swob`, reports that come late |
| `WEATHERD_ESOH_INTERVAL_SECS` | `180` | `e-soh`. One answer is 5–8 MB, about 3 GB a day |
| `WEATHERD_DWD_SYNOP_INTERVAL_SECS` | `120` | `dwd-synop` |
| `WEATHERD_METAR_INTERVAL_SECS` | `120` | `metar` |
| `WEATHERD_<NETWORK>_INTERVAL_SECS` | 60, 120, 180 or 300 | [national networks](#national-networks) |

**Window**: how old a measurement may be when it is collected, in seconds:

| Variable | Default |
|---|---|
| `WEATHERD_SWOB_WINDOW_SECS` | `720` |
| `WEATHERD_SHMU_WINDOW_SECS` | `1800` |
| `WEATHERD_ESOH_WINDOW_SECS` | `2400` |
| `WEATHERD_DWD_SYNOP_WINDOW_SECS` | `5400` |
| `WEATHERD_METAR_WINDOW_SECS` | `1800` |
| `WEATHERD_WIS2_WINDOW_SECS` | `7200` |

**Address**, for example of a mirror: `WEATHERD_SWOB_BASE_URL`, `WEATHERD_SHMU_BASE_URL`,
`WEATHERD_ESOH_BASE_URL`, `WEATHERD_DWD_SYNOP_BASE_URL`, `WEATHERD_METAR_BASE_URL`.

### National networks

Each network has three variables: `WEATHERD_<NETWORK>_BASE_URL`, `WEATHERD_<NETWORK>_WINDOW_SECS` and
`WEATHERD_<NETWORK>_INTERVAL_SECS`. `<NETWORK>` is the name of the source in capital letters, with `_`
instead of `-`: `WEATHERD_CY_DOM_INTERVAL_SECS`.

| Source | Pause | Window |
|---|---|---|
| `fmi` | 60 | 2400 |
| `buienradar` | 60 | 3600 |
| `geosphere` | 60 | 3600 |
| `hungaromet` | 60 | 3600 |
| `ilmateenistus` | 60 | 3600 |
| `imo` | 60 | 3600 |
| `meteoswiss` | 60 | 3600 |
| `dmi` | 60 | 4200 |
| `arso` | 120 | 3600 |
| `cy-dom` | 120 | 3600 |
| `imgw` | 120 | 3600 |
| `rmi` | 120 | 3600 |
| `dhmz` | 120 | 7200 |
| `meteoromania` | 120 | 7200 |
| `smhi` | 120 | 7200 |
| `chmi` | 120 | 10800 |
| `lvgmc` | 120 | 10800 |
| `lhmt` | 120 | 82800 |
| `meteohub` | 180 | 7200 |
| `ipma` | 300 | 82800 |

Do not make the pause of `ilmateenistus` longer than 120: the file has no time of measurement, and the
service works it out from the moment when the values change.

### WIS 2.0

| Variable | Default | Meaning |
|---|---|---|
| `WEATHERD_WIS2_CENTRES` | `at-geosphere,rs-rhmz` | Whose reports to take, by `centre-id`, separated by commas. Only European stations are kept |
| `WEATHERD_WIS2_HOST`, `WEATHERD_WIS2_PORT` | `globalbroker.meteo.fr`, `8883` | The broker of WIS 2.0, always with TLS |
| `WEATHERD_WIS2_USERNAME`, `WEATHERD_WIS2_PASSWORD` | `everyone`, `everyone` | The public login, the same for everybody |

## How far back missed data is collected

After a stop the service collects what was measured in the meantime. It cannot go further back than the
archive of the source:

| Archive | Sources |
|---|---|
| 7 days or more | `msc-swob`, `shmu`, `dmi`, `fmi`, `imo`, `lhmt`, `meteohub`, `rmi`, `geosphere` |
| 3 days | `metar` |
| 2 days | `lvgmc`, `chmi` |
| 1 day | `e-soh`, `dwd-synop`, `hungaromet`, `ipma` |
| none: data of a stop is lost | `meteoswiss`, `imgw`, `arso`, `cy-dom`, `buienradar`, `ilmateenistus`, `smhi`, `meteoromania`, `dhmz`, `wis2` |

Events of rules are created for the last 25 hours of a stop. Older data goes only into history.

## Load tests

`WEATHERD_PROVIDER=synthetic` replaces the sources with invented stations. It needs its own database, its
own broker and its own `WEATHERD_MQTT_CLIENT_ID`; the service refuses to mix invented and real stations in
one database.

| Variable | Default | Meaning |
|---|---|---|
| `WEATHERD_SYNTHETIC_STATIONS` | `1000` | Number of stations |
| `WEATHERD_SYNTHETIC_MIX` | `10,40,50` | Percentages of stations that report every minute, every 10 minutes and every hour |
| `WEATHERD_SYNTHETIC_SEED` | `1` | Another number gives other weather |
