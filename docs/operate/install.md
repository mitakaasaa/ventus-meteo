# Install on a server

You will run ventus-meteo on a server of your own, so that it starts with the server and other people
can reach it over HTTPS and encrypted MQTT.

To try the service on your computer, use [Get your first measurement](../guide/quick-start.md)
instead: it takes one command per part.

A script can do these steps for you and prepare the server for deployments from GitHub: see
[Deploy from GitHub](deploy-from-github.md).

## Before you start

- A Linux server with systemd. The steps are written for Debian and Ubuntu.
- 2 processor cores, 4 GB of memory and 40 GB of disk for the first year with the default sources.
  [How much space the data takes](troubleshooting.md#the-disk-is-full) explains the number.
- A domain name that points to the server. The examples use `weather.example.org`.
- [Docker with Docker Compose](https://docs.docker.com/engine/install/), and
  [Caddy](https://caddyserver.com/docs/install) installed from its package. Caddy accepts HTTPS
  requests and obtains the certificate.
- [Rust](https://rustup.rs), `git` and `build-essential`, to build the program.
- Ports 80 and 443 (HTTPS) and 8883 (MQTT) open to the outside. Docker opens 8883 by itself, past
  `ufw`.

Read [the terms of the sources](../reference/sources.md) too: whoever runs the service answers for how
the data is used.

## Steps

1. Build the program and put it into `/opt/ventus` together with the example files:

   ```bash
   git clone https://github.com/mitakaasaa/ventus-meteo.git
   cd ventus-meteo
   cargo build --release -p weatherd
   sudo mkdir -p /opt/ventus
   sudo cp docs/examples/server/* deploy/mosquitto.acl target/release/weatherd /opt/ventus/
   ```

   Build on the server itself or on the same version of the system: a program built on a newer one may
   not start.

2. Become root for the remaining steps:

   ```bash
   sudo -s
   cd /opt/ventus
   ```

3. Create the settings file with two random passwords:

   ```bash
   umask 077
   DB_PASSWORD=$(openssl rand -hex 24)
   cat > .env <<EOF
   POSTGRES_PASSWORD=$DB_PASSWORD
   DATABASE_URL=postgres://weatherd:$DB_PASSWORD@localhost:5432/weatherd
   WEATHERD_MQTT_PASSWORD=$(openssl rand -hex 24)
   WEATHERD_HTTP_TRUSTED_PROXIES=127.0.0.1
   EOF
   umask 022
   ```

   Docker, the service and your shell all read this file. Write values without quotes, spaces and `$`. All
   possible settings are in [Settings](../reference/settings.md). The last line lets the service see the
   addresses of the clients behind Caddy; it needs them for the
   [request limits](../reference/settings.md#request-limits).

4. Set up HTTPS. Replace the domain name in `Caddyfile` with yours, then:

   ```bash
   cp Caddyfile /etc/caddy/Caddyfile
   systemctl reload caddy
   ```

   This replaces the whole configuration of Caddy. If Caddy already serves other sites, add the block to
   the existing file instead.

   Within a minute `https://weather.example.org` answers with an empty page and code 502: the
   certificate works, the service does not run yet.

5. Give the certificate to the MQTT broker, now and every day:

   ```bash
   ./update-certs.sh weather.example.org
   echo '17 4 * * * root /opt/ventus/update-certs.sh weather.example.org' > /etc/cron.d/ventus-certs
   ```

   The script prints `new certificate installed`.

6. Start the database and the broker:

   ```bash
   docker compose up -d --wait
   ```

   Both containers are reported as `Healthy`.

7. Start the service:

   ```bash
   cp weatherd.service /etc/systemd/system/
   systemctl daemon-reload
   systemctl enable --now weatherd
   ```

8. Check it from any other computer:

   ```bash
   curl -s https://weather.example.org/healthz
   mosquitto_sub -h weather.example.org -p 8883 --tls-use-os-certs -t status/weatherd -C 1
   ```

   The first answer starts with `{"status":"ok"`, the second is `online`.

## Result

The service collects data and starts again by itself after a failure or a reboot. On the first start it
also downloads the last 7 days in the background. Current values do not wait for that.

Everybody who knows the address can read the weather. The rules of a user are visible only to that user.
Everybody may send 60 requests a minute, and a user with a key 600. To change that, see
[Request limits](../reference/settings.md#request-limits).

## If something goes wrong

- The service does not start: `journalctl -u weatherd -n 50`, then
  [Troubleshooting](troubleshooting.md).
- The broker restarts again and again and its log says `Permission denied`: it cannot read the
  certificate. Run step 5 again.

## Next

- [Give people access](manage-users.md)
- [Back up and upgrade](back-up-and-upgrade.md)
- [Watch the service](troubleshooting.md#watch-the-service)
