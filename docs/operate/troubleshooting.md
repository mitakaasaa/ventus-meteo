# Watch the service and fix problems

Commands run on the server, as root, in `/opt/ventus`.

## Watch the service

| What | How | Problem when |
|---|---|---|
| Is it collecting? | `curl -s localhost:8080/healthz` | the code is not 200 |
| Single sources | `sources` in the same answer, or `/v1/sources` | the `status` of a source is not `ok` for more than an hour |
| Is it connected to the broker? | MQTT topic `status/weatherd` | `offline` |
| Is the database being written? | `journalctl -u weatherd \| grep 'storage write failed'` | new lines keep coming |
| Free disk space | `df -h` | less than a tenth is left |

**The code of `/healthz` is 200 as long as at least one source works**, and the database and the broker do
not affect it. So check `sources`, the topic and the log too.

Look at the log with:

```bash
journalctl -u weatherd -f                      # follow
journalctl -u weatherd --since today | grep -E ' (WARN|ERROR) '
```

A single `WARN` is normal: sources fail for a moment every day, and the service repeats the request by
itself. `ERROR` means that something was lost or needs you.

Once a minute the log has a summary, for example `storage writer stats`. In it `dropped_rows` and
`dropped_events` have to be 0.

## The service does not start

- **`cannot connect to database (DATABASE_URL)`** and:
  - `pool timed out while waiting for an open connection`: the database is not running or the port is
    wrong. Check `docker compose ps`. After a reboot this can happen once or twice: the service tries
    again every 10 seconds.
  - `password authentication failed`: the password in `DATABASE_URL` is not the one that the database was
    created with. See [Change a password](back-up-and-upgrade.md#change-a-password).
- **`Address already in use`**: another program, or a second copy of the service, uses the port from
  `WEATHERD_HTTP_ADDR`.
- **`migration ... was previously applied but is missing`**: the program is older than the database.
  Install the newer version, or restore the backup that was made before the upgrade.
- **`invalid value of WEATHERD_...`** or **`unknown source`**: a mistake in `.env`. Compare it with
  [Settings](../reference/settings.md).

## Clients get 429 too early

- **`requests come through a proxy that is not trusted`** in the log: the service sees only the address of the
  proxy, so all clients share one limit. Set `WEATHERD_HTTP_TRUSTED_PROXIES`, see
  [Request limits](../reference/settings.md#request-limits).
- Many people behind one address, for example in an office: give them keys. With a key the user is counted, not
  the address.

## A source brings nothing

- **`poll failed`** with a growing `retry_in_s`: the source does not answer. The service keeps trying and
  then collects what was missed, if the source has an archive. If only one source is affected, wait. If all
  are, check the internet connection of the server.
- **`no observations in the whole poll window`**: the source answers, but has nothing new. The problem is on
  its side.
- **`cannot catch up, going live: rule events for this period will be missing`**: the archive did not answer
  for 10 minutes. History will be filled later, but there will be no events for that time.
- **`station has no coordinates in stations.csv, its data is ignored`** for station `11919` of `shmu`: this is
  normal.

To see since when a source has been silent, look at `outage_since` in `/v1/sources`.

## The database is down

Current values and MQTT keep working. History, events, rules and API keys do not: the API answers
`database is unavailable`.

Measurements wait in memory, up to 200,000 rows. When the database is back, the log says `storage recovered`,
and nothing is lost.

- **`storage buffer full, oldest observations dropped`**: the database was down for too long. Start the
  database, then restart the service: it finds minutes without any data and collects them again.
- **`storage event buffer full, oldest events dropped`**: these events were sent over MQTT but will never be in
  `/v1/events`.

## The broker is down

- **`mqtt connection failed`** or **`mqtt connection lost`**: the service connects again by itself and sends what
  is new. Check `docker compose ps` and `docker compose logs mosquitto`.
- **``Connection refused, return code: `NotAuthorized` ``**: the password in `.env` has changed since the broker
  was started. Run `docker compose up -d mosquitto` and restart the service.
- **The connection breaks about once a second**: a second copy of the service is running with the same name and
  password.

## The disk is full

How much the data takes:

```bash
docker compose exec -T postgres psql -U weatherd -c "SELECT pg_size_pretty(pg_database_size('weatherd'))"
```

What to expect with the default sources, measured on a server on 29 December 2026 with 16,600 stations:

- **Measurements**: about 425 MB a day. After 7 days they are compressed, a full day from 299 MB to 21 MB, and
  after 30 days deleted, so they stay at about 4 GB.
- **Hourly and daily values**: about 29 MB a day after compression. They are **kept forever**, so this is the part
  that grows: about 10 GB a year. This is an estimate: the rows were counted on the server, the compression was
  measured earlier on another computer. What is not compressed yet takes up to 4 GB more.
- **Hourly health of the stations**: about 60 MB a day before compression. It is compressed after 7 days and
  deleted after 90, so expect 1–2 GB.
- Events are kept for 90 days, and take little space.

To store less, use fewer sources: see `WEATHERD_PROVIDER` in [Settings](../reference/settings.md#common).

The logs of the containers are not limited by default. See
[the documentation of Docker](https://docs.docker.com/engine/logging/configure/).

## Ask for help

Give the text of the error, the output of `/healthz` and the last lines of the log. Remove passwords and keys
first: the log does not contain them, `.env` does.
