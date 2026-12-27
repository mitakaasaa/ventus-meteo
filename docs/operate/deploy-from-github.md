# Deploy from GitHub

You will prepare a server with one script and then install every new version with a button on GitHub. The
program is built on GitHub, so the server needs no Rust and little memory.

To do every step by hand instead, use [Install on a server](install.md). The result is the same.

## Before you start

- A server with Debian 13 or Ubuntu 24.04 on x86-64, with 2 processor cores, 4 GB of memory and 100 GB of
  disk for the first year. This is more disk than for an installation by hand, because
  [three copies of the database](#what-a-deployment-does) are kept.
- A domain name that points to the server. The examples use `weather.example.org`.
- These ports open in the firewall of the provider: 22 (SSH), 80 and 443 (HTTPS), 8883 (MQTT). Port 22 has
  to be open to everybody, because GitHub has no fixed addresses. The script leaves only login with a key.
- The rights of an administrator in the repository on GitHub, or in your fork of it.

Read [the terms of the sources](../reference/sources.md) too: whoever runs the service answers for how
the data is used.

## Prepare the server

1. On your computer, create a key for GitHub:

   ```bash
   ssh-keygen -t ed25519 -N '' -C github-deploy -f ventus-deploy
   cat ventus-deploy.pub
   ```

2. On the server, run the script with your domain and the line that `cat` has printed:

   ```bash
   sudo apt-get install -y git
   git clone https://github.com/mitakaasaa/ventus-meteo.git
   sudo ventus-meteo/deploy/server/setup.sh weather.example.org 'ssh-ed25519 AAAA... github-deploy'
   ```

   It installs Docker and Caddy, obtains the certificate, creates random passwords in `/opt/ventus/.env`, and
   starts the database and the broker. It also limits the size of logs, adds 2 GB of swap, turns on security
   updates and turns off SSH passwords. At the end it prints two values for GitHub and `Ready`.

   If it stops with an error, correct the cause and run it again. Passwords and files that exist are kept. Only
   `/etc/caddy/Caddyfile` is replaced if it is not for your domain, with a copy of the old one next to it.

## Prepare GitHub

1. In the repository open **Settings → Environments → New environment** and call it `production`.

2. Under **Deployment branches and tags** choose **Selected branches and tags** and add `master`. Then no other
   branch can use the key.

3. Under **Environment variables** add `DEPLOY_HOST` and `DEPLOY_KNOWN_HOSTS` with the values that the script has
   printed.

4. Under **Environment secrets** add `DEPLOY_SSH_KEY` with the whole content of the file `ventus-deploy`.

5. Delete both files, `ventus-deploy` and `ventus-deploy.pub`, from your computer. If you need them again, create
   a new key and run the script again.

## Deploy

1. Wait until CI has passed for the last commit of `master`.

2. Open **Actions → Deploy → Run workflow** and start it on `master`.

3. Check the result:

   ```bash
   curl -s https://weather.example.org/healthz
   ```

   The answer starts with `{"status":"ok"`.

## Files next to the program

If the log of the run says `has changed in this version`, a file next to the program is new. It is not replaced by
itself, because you may have edited it. The new one is in `/opt/ventus/release/`. Compare it with the one in use, copy
the change and run the command, all as root in `/opt/ventus`:

| File | In use | Then run |
|---|---|---|
| `docker-compose.yml` | `/opt/ventus/` | `docker compose up -d --wait` |
| `mosquitto.conf`, `mosquitto.acl` | `/opt/ventus/` | `docker compose up -d --force-recreate mosquitto` |
| `weatherd.service` | `/etc/systemd/system/` | `systemctl daemon-reload && systemctl restart weatherd` |
| `Caddyfile` | `/etc/caddy/`, with your domain | `systemctl reload caddy` |
| `deploy.sh`, `update-certs.sh` | `/opt/ventus/` | nothing |

A new version of the database image may need more steps, see
[Upgrade the database](back-up-and-upgrade.md#upgrade-the-database).

## What a deployment does

1. Checks that the new program starts on this server. The old one still works.
2. Copies the database to `/opt/ventus/backups/` and keeps the last three copies after a success. If there is not enough disk
   space, it stops here and changes nothing.
3. Replaces the program, restarts the service and waits up to 15 minutes until `/healthz` answers with 200.
4. If the new version does not work, puts the old one back. If the new version has already changed the
   database, it cannot do that and says so: see the next section.

What was measured during the restart is collected afterwards, except from
[sources without an archive](../reference/settings.md#how-far-back-missed-data-is-collected).

**The copies are on the same disk as the database.** They help after a bad version, not after the loss of the
server. For that, [make a backup](back-up-and-upgrade.md#make-a-backup) and keep it elsewhere.

## Go back to an older version

You need this if the new version has changed the database and does not work, and a corrected version is not coming
soon. What was collected after the copy is lost, except for what the sources still have.

The file `.unfinished` names the copy that was made before the change. It and the old program are kept until a
version works, also if you try several.

1. On the server, become root and take that copy:

   ```bash
   sudo -s
   cd /opt/ventus
   systemctl stop weatherd
   cp "$(cut -d' ' -f1 .unfinished)" weatherd.dump
   ```

2. Do steps 2 and 3 of [Restore a backup](back-up-and-upgrade.md#restore-a-backup).

3. Put the old program back and start it:

   ```bash
   cp -p weatherd.previous weatherd
   systemctl start weatherd
   rm weatherd.dump .unfinished
   ```

## If something goes wrong

- `CI has not passed`: wait for the CI run of the same commit, or correct what it has found.
- `Permission denied (publickey)`: `DEPLOY_SSH_KEY` is not the key that the script was given. Run the script again
  with the right public key.
- `Host key verification failed`: the server is new or `DEPLOY_KNOWN_HOSTS` is wrong. The script prints the right
  value.
- `Connection timed out`: port 22 is not open to everybody.
- The service does not start: `journalctl -u weatherd -n 100` on the server, then
  [Troubleshooting](troubleshooting.md). The log of a deployment is in `journalctl -t ventus-deploy`.

## Next

- [Give people access](manage-users.md)
- [Watch the service](troubleshooting.md#watch-the-service)
