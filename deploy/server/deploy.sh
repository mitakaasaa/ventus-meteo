#!/bin/bash
# Installs a new version of weatherd: copies the database, replaces the program, checks that it works,
# and puts the old program back if it does not.
#
# Usage, as root: deploy.sh < ventus.tar.gz
# The archive is made by .github/workflows/deploy.yml. See docs/operate/deploy-from-github.md.
#
# Whoever has the key of GitHub can send any archive and run any program as weatherd, which has full
# rights in the database. Neither may lead to root: do not trust the archive, the program or what the
# database answers. The output is public, so it must not show anything from .env or from the log.
set -euo pipefail

dir=/opt/ventus
backups_to_keep=3
# A migration that rebuilds hourly and daily data takes several minutes.
start_timeout=900

# A lost SSH connection must not stop the script half way, with the new program installed and not
# checked. Messages go to the journal too: `journalctl -t ventus-deploy`.
trap '' HUP PIPE
say() {
    logger -t ventus-deploy -- "$*" || true
    echo "$*" 2>/dev/null || true
}
fail() {
    say "error: $*"
    exit 1
}

# Compose quotes parts of .env in its messages, so they go only to the journal.
compose() {
    docker compose "$@" 2> >(logger -t ventus-deploy)
}
# Bash would run a command hidden in an answer that is used as a number, so only digits pass.
sql_number() {
    local answer
    answer=$(compose exec -T postgres psql -U weatherd -d weatherd -XAtc "$1" </dev/null) || return 1
    [[ $answer =~ ^[0-9]{1,18}$ ]] || return 1
    echo "$answer"
}
# Applied migrations; 0 for a database that weatherd has never opened.
migrations() {
    local exists
    exists=$(sql_number "SELECT count(to_regclass('_sqlx_migrations'))") || return 1
    if [ "$exists" = 0 ]; then
        echo 0
    else
        sql_number 'SELECT count(*) FROM _sqlx_migrations WHERE success'
    fi
}

# Without the reset systemd refuses a start after several quick ones, and the version would look broken.
start() {
    systemctl reset-failed weatherd || true
    systemctl restart weatherd
}

# Waits until the service answers with fresh data. Gives up early if it keeps crashing.
healthy() {
    local address restarts deadline=$((SECONDS + start_timeout))
    address=$(sed -n 's/^WEATHERD_HTTP_ADDR=//p' .env | tail -n 1)
    restarts=$(systemctl show -P NRestarts weatherd)
    while [ $SECONDS -lt $deadline ]; do
        if curl -fsS -m 5 -o /dev/null "http://${address:-127.0.0.1:8080}/healthz" 2>/dev/null; then
            return 0
        fi
        if systemctl is-failed --quiet weatherd \
            || [ $(($(systemctl show -P NRestarts weatherd) - restarts)) -ge 3 ]; then
            say 'the service keeps crashing'
            return 1
        fi
        sleep 3
    done
    say "no fresh data after $((start_timeout / 60)) minutes"
    return 1
}

[ "$(id -u)" = 0 ] || fail 'run it as root'
cd "$dir"
exec 9>.deploy.lock
flock -n 9 || fail 'another deployment is running'

# 1. Unpack and check, while the old version works. Nobody but root can look into the archive before
# it is checked, and rights that are written in it (setuid) are not taken over.
rm -rf .new.*
new=$(mktemp -d "$dir/.new.XXXXXX")
trap 'rm -rf "$new"' EXIT
mkdir -m 700 "$new/archive"
(umask 077 && tar -xzf - -C "$new/archive" --no-same-owner --no-same-permissions) || fail 'the archive is damaged'
# Root copies these files, so a link in the archive could point at any file of the server.
[ -z "$(find "$new/archive" ! -type f ! -type d)" ] || fail 'the archive may contain only files'
if [ ! -f "$new/archive/weatherd" ] || [ ! -f "$new/archive/COMMIT" ] || [ ! -d "$new/archive/config" ]; then
    fail 'the archive is not complete'
fi
commit=$(head -c 100 "$new/archive/COMMIT" | tr -cd '0-9a-f')
chmod 711 "$new"
install -m 755 "$new/archive/weatherd" "$new/weatherd"
# In a sandbox, which also ends everything that the program has started.
systemd-run --quiet --wait --collect -p DynamicUser=yes -p NoNewPrivileges=yes -p ProtectSystem=strict \
    -p ProtectHome=yes -p PrivateNetwork=yes -p StandardOutput=null -p RuntimeMaxSec=30 \
    "$new/weatherd" help || fail 'the program does not start on this system'
say "deploying $commit"

# 2. Copy the database.
before=$(migrations) || fail 'the database does not answer'
size=$(sql_number "SELECT pg_catalog.pg_database_size('weatherd')") || fail 'the database does not answer'
free=$(df -B1 --output=avail "$dir" | tail -n 1)
# The copy is smaller than the database. 1 GiB more stays for the database itself.
if [ "$free" -lt $((size + 1024 * 1024 * 1024)) ]; then
    fail "not enough disk space for a copy of the database: $((free / 1024 / 1024)) MB are free"
fi
mkdir -p -m 700 backups
rm -f backups/*.partial
backup=backups/weatherd-$(date -u +%Y%m%dT%H%M%SZ).dump
if ! (umask 077 && compose exec -T postgres pg_dump -U weatherd -Fc weatherd </dev/null >"$backup.partial"); then
    rm -f "$backup.partial"
    fail 'cannot copy the database, the reason is in the log on the server: journalctl -t ventus-deploy'
fi
mv "$backup.partial" "$backup"
say "database copied to $dir/$backup ($(du -h "$backup" | cut -f1))"

# 3. Replace the program. `mv` within one file system leaves no moment without a program.
# `.unfinished` exists from here until a version works. It holds the copy of the database that fits
# weatherd.previous, and the number of migrations in it. If it is there already, an earlier deployment
# has failed or the server was restarted during it: then the program in use is not a good one to keep.
if [ ! -f .unfinished ]; then
    rm -f weatherd.previous
    if [ -f weatherd ]; then
        cp -p weatherd weatherd.previous
    fi
    echo "$backup $before" >.unfinished.new
    # Everything in this folder has to be on the disk before the mark is: the server may lose power.
    sync -f .
    mv .unfinished.new .unfinished
fi
read -r good_backup good_migrations <.unfinished
mv "$new/weatherd" weatherd
if start && healthy; then
    echo "$commit" >COMMIT
    rm -f .unfinished
    find backups -name 'weatherd-*.dump' | sort -r | tail -n +$((backups_to_keep + 1)) | xargs -r rm -f
else
    say 'the reason is in the log on the server: journalctl -u weatherd -n 100'
    # A migration that is still running must not end after it was decided that there was none.
    systemctl stop weatherd || true
    # The old program refuses to start on a database with newer migrations.
    now=$(migrations) || now=unknown
    if [ "$now" != "$good_migrations" ]; then
        # Perhaps it only needs more time.
        start || true
        fail "the new version does not work and the database has been changed, so the old one was not put back.
Deploy a corrected version, or go back: load $dir/$good_backup, see 'Go back to an older version' in docs/operate/deploy-from-github.md"
    fi
    [ -f weatherd.previous ] || fail 'the first version does not work, there is nothing to go back to'
    cp -p weatherd.previous "$new/weatherd"
    mv "$new/weatherd" weatherd
    start || true
    healthy || fail 'the new version does not work, and the old one does not work any more either'
    rm -f .unfinished
    fail 'the new version does not work, the old one is back'
fi

# 4. Files next to the program are not replaced: they may have been edited here, and root runs some of
# them. Only tell which ones are new in this version.
for file in "$new"/archive/config/*; do
    name=$(basename "$file")
    if ! cmp -s "$file" "release/$name"; then
        say "warning: $name has changed in this version, see 'Files next to the program' in docs/operate/deploy-from-github.md"
    fi
done
rm -rf release
mv "$new/archive/config" release

used=$(df --output=pcent "$dir" | tail -n 1 | tr -cd '0-9')
if [ "$used" -gt 80 ]; then
    say "warning: the disk is $used % full"
fi
say "deployed $commit"
