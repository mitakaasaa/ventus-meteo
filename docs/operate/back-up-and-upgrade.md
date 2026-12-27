# Back up and upgrade

## What to keep

| What | Where | Without it |
|---|---|---|
| Database | volume `ventus_pgdata` | history, events, rules, users and keys are lost |
| MQTT passwords | `/mosquitto/data/passwd` in the volume `ventus_mosquitto-data` | users need new passwords |
| Settings | `/opt/ventus/.env` | you have to create new passwords |

Current values need no backup: they are collected again.

All commands run on the server, as root, in `/opt/ventus`.

## Make a backup

The service can keep running:

```bash
umask 077
docker compose exec -T postgres pg_dump -U weatherd -Fc weatherd > weatherd.dump
docker compose cp mosquitto:/mosquitto/data/passwd mosquitto-passwd
cp .env env.backup
```

`pg_dump` warns about `circular foreign-key constraints` in `continuous_agg`. This is normal.

Copy the three files to another machine. They contain passwords, so keep them private.

## Restore a backup

The database image must be the same version as when the backup was made.

1. Stop the service:

   ```bash
   systemctl stop weatherd
   ```

2. Replace the database. **This deletes everything that is in it now:**

   ```bash
   docker compose exec -T postgres psql -U weatherd -d postgres \
     -c 'DROP DATABASE weatherd' -c 'CREATE DATABASE weatherd'
   ```

3. Load the backup:

   ```bash
   docker compose exec -T postgres psql -U weatherd \
     -c 'CREATE EXTENSION IF NOT EXISTS timescaledb' -c 'SELECT timescaledb_pre_restore()'
   docker compose exec -T postgres pg_restore -U weatherd -d weatherd --no-owner < weatherd.dump
   docker compose exec -T postgres psql -U weatherd \
     -c 'SELECT timescaledb_post_restore()' -c 'ANALYZE'
   ```

   `pg_restore` prints nothing if all went well.

4. Start the service:

   ```bash
   systemctl start weatherd
   ```

   It collects what is missing since the backup, up to 7 days back, from the sources that keep an
   archive.

On a new server also restore the MQTT passwords:

```bash
docker compose cp mosquitto-passwd mosquitto:/mosquitto/data/passwd
docker compose restart mosquitto
```

## Upgrade the service

If you [deploy from GitHub](deploy-from-github.md), the button does these steps. The copy of the
database stays on the server.

1. [Make a backup](#make-a-backup). **There is no way back without it:** a new version changes the
   database, and the old version refuses to start on it.

2. Build the new version in the folder with the code:

   ```bash
   git pull
   cargo build --release -p weatherd
   ```

3. Install and restart, as root:

   ```bash
   install -m 755 target/release/weatherd /opt/ventus/weatherd
   systemctl restart weatherd
   journalctl -u weatherd -f
   ```

   `database migrations applied` and then `rules loaded` mean that the service works. If the new version
   rebuilds hourly and daily data, this can take several minutes.

What was measured while the service was down is collected afterwards, and events come with their real
time. Sources without an archive are the exception:
[Settings](../reference/settings.md#how-far-back-missed-data-is-collected) lists them.

Compare `/opt/ventus/docker-compose.yml`, `mosquitto.conf` and `mosquitto.acl` with the new example
files too. After a change run `docker compose up -d --force-recreate mosquitto`: the broker does not
notice an edited file by itself.

## Upgrade the database

Stay on Postgres 17 (`pg17` in the image name). Another major version is not covered here. A newer
TimescaleDB is installed like this:

1. [Make a backup](#make-a-backup) and stop the service: `systemctl stop weatherd`.

2. Change the version in the `image` line of `docker-compose.yml` and recreate the container:

   ```bash
   docker compose up -d --wait postgres
   ```

3. Update the extension. `-X` is required, as this must be the first command of the connection:

   ```bash
   docker compose exec -T postgres psql -X -U weatherd -c 'ALTER EXTENSION timescaledb UPDATE'
   ```

4. Start the service: `systemctl start weatherd`.

## Change a password

- **Of the service at the broker:** change `WEATHERD_MQTT_PASSWORD` in `.env`, then
  `docker compose up -d mosquitto` and `systemctl restart weatherd`.
- **Of the database:** run
  `docker compose exec postgres psql -U weatherd -c '\password'`, then write the new password to
  `DATABASE_URL` and `POSTGRES_PASSWORD` in `.env` and run `systemctl restart weatherd`. Changing only
  `.env` is not enough: the database reads that value once, when it is created.
