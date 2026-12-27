#!/bin/bash
# Prepares a new server for ventus-meteo: Docker, Caddy, the database, the MQTT broker, and a user that
# GitHub deploys with. Can be run again: it keeps the passwords and the files that already exist.
#
# Usage, as root, from a copy of the repository:
#   deploy/server/setup.sh <domain> ['<public SSH key of GitHub>']
# See docs/operate/deploy-from-github.md.
set -euo pipefail

domain=${1:-}
deploy_key=${2:-}
dir=/opt/ventus
deploy_user=ventus-deploy
repo=$(cd "$(dirname "$0")/../.." && pwd)

step() { echo; echo "== $*"; }
fail() {
    echo "error: $*" >&2
    exit 1
}

[ "$(id -u)" = 0 ] || fail 'run it as root, with sudo'
[[ $domain =~ ^[a-z0-9-]+(\.[a-z0-9-]+)+$ ]] || fail "usage: $0 <domain> ['<public SSH key>']"
if [ -n "$deploy_key" ]; then
    [[ $deploy_key =~ ^ssh-ed25519\ [A-Za-z0-9+/=]+(\ [^[:cntrl:]]*)?$ ]] \
        || fail 'the key must be the content of a .pub file of type ed25519, in quotes'
    # The login of an existing user would be replaced: somebody could lose access to the server.
    if id "$deploy_user" >/dev/null 2>&1 \
        && ! grep -qF "$dir/deploy.sh" "/home/$deploy_user/.ssh/authorized_keys" 2>/dev/null; then
        fail "the user $deploy_user exists and was not created by this script"
    fi
fi
# shellcheck source=/dev/null
. /etc/os-release
case $ID in
debian | ubuntu) ;;
*) fail "this script knows only Debian and Ubuntu, not $ID" ;;
esac

step 'Limits for logs'
mkdir -p /etc/docker /etc/systemd/journald.conf.d
if [ -f /etc/docker/daemon.json ]; then
    echo '/etc/docker/daemon.json exists, not changed: check that it limits the size of logs'
else
    # Without this a container that repeats an error fills the disk.
    cat >/etc/docker/daemon.json <<'JSON'
{
  "log-driver": "json-file",
  "log-opts": { "max-size": "50m", "max-file": "3" }
}
JSON
fi
printf '[Journal]\nSystemMaxUse=1G\n' >/etc/systemd/journald.conf.d/ventus.conf
systemctl restart systemd-journald

step 'Packages'
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -qy ca-certificates cron curl gnupg openssl sudo unattended-upgrades
arch=$(dpkg --print-architecture)
curl -fsSL "https://download.docker.com/linux/$ID/gpg" -o /etc/apt/keyrings/docker.asc
echo "deb [arch=$arch signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/$ID $VERSION_CODENAME stable" \
    >/etc/apt/sources.list.d/docker.list
curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/gpg.key | gpg --dearmor --yes -o /etc/apt/keyrings/caddy.gpg
echo 'deb [signed-by=/etc/apt/keyrings/caddy.gpg] https://dl.cloudsmith.io/public/caddy/stable/deb/debian any-version main' \
    >/etc/apt/sources.list.d/caddy.list
chmod a+r /etc/apt/keyrings/docker.asc /etc/apt/keyrings/caddy.gpg
apt-get update -q
apt-get install -qy docker-ce docker-ce-cli containerd.io docker-compose-plugin caddy
systemctl enable --now docker cron
# Security updates of the system. Docker and Caddy are not among them: an update of Docker restarts the
# database, so it is done by hand.
printf 'APT::Periodic::Update-Package-Lists "1";\nAPT::Periodic::Unattended-Upgrade "1";\n' \
    >/etc/apt/apt.conf.d/20auto-upgrades

step 'Swap'
if [ -n "$(swapon --show --noheadings)" ]; then
    echo 'exists already'
else
    fallocate -l 2G /swapfile
    chmod 600 /swapfile
    mkswap /swapfile >/dev/null
    swapon /swapfile
    grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >>/etc/fstab
    echo '2 GB in /swapfile'
fi

step 'SSH only with a key'
admin_home=$(getent passwd "${SUDO_USER:-root}" | cut -d: -f6)
if [ -s "$admin_home/.ssh/authorized_keys" ]; then
    printf 'PasswordAuthentication no\nKbdInteractiveAuthentication no\n' \
        >/etc/ssh/sshd_config.d/00-ventus.conf
    mkdir -p /run/sshd
    sshd -t
    # On Ubuntu it starts with the first connection and may not run yet.
    systemctl try-reload-or-restart ssh
    echo 'passwords are off'
else
    echo "not changed: ${SUDO_USER:-root} has no key yet, and without passwords you could not log in"
fi

step "Files in $dir"
mkdir -p "$dir/release"
# The files as they were published. deploy.sh compares the next version with them.
cp "$repo"/docs/examples/server/* "$repo/deploy/mosquitto.acl" "$repo/deploy/server/deploy.sh" "$dir/release/"
# Copies a published file, but never over one that was edited here.
publish() {
    local file=$dir/release/$1 target=$2/$1
    if [ ! -e "$target" ]; then
        cp "$file" "$target"
    elif ! cmp -s "$file" "$target"; then
        echo "$target is different from the published one, not changed"
    fi
}
for file in docker-compose.yml mosquitto.conf mosquitto.acl update-certs.sh deploy.sh; do
    publish "$file" "$dir"
done
publish weatherd.service /etc/systemd/system
chmod 755 "$dir/update-certs.sh" "$dir/deploy.sh"
if [ ! -e "$dir/.env" ]; then
    db_password=$(openssl rand -hex 24)
    (
        umask 077
        cat >"$dir/.env" <<ENV
POSTGRES_PASSWORD=$db_password
DATABASE_URL=postgres://weatherd:$db_password@localhost:5432/weatherd
WEATHERD_MQTT_PASSWORD=$(openssl rand -hex 24)
WEATHERD_HTTP_TRUSTED_PROXIES=127.0.0.1
ENV
    )
    echo 'new passwords are in .env'
fi

step "HTTPS for $domain"
if ! grep -qxF "$domain {" /etc/caddy/Caddyfile 2>/dev/null; then
    if [ -f /etc/caddy/Caddyfile ]; then
        old=/etc/caddy/Caddyfile.$(date +%Y%m%dT%H%M%S)
        cp /etc/caddy/Caddyfile "$old"
        echo "/etc/caddy/Caddyfile is replaced, the old one is $old"
    fi
    sed "s/weather\.example\.org/$domain/" "$repo/docs/examples/server/Caddyfile" >/etc/caddy/Caddyfile
fi
systemctl enable --now caddy
systemctl reload caddy
echo 'waiting for the certificate'
for attempt in $(seq 60); do
    # Any answer is good, 502 too: weatherd does not run yet. Only the certificate matters.
    if curl -s -m 5 -o /dev/null --resolve "$domain:443:127.0.0.1" "https://$domain/"; then
        break
    fi
    [ "$attempt" -lt 60 ] || fail "no certificate after 3 minutes. Check that $domain points to this server \
and that ports 80 and 443 are open, look at 'journalctl -u caddy -n 50', then run this script again"
    sleep 3
done
"$dir/update-certs.sh" "$domain"
echo "17 4 * * * root $dir/update-certs.sh $domain" >/etc/cron.d/ventus-certs

step 'Database and MQTT broker'
(cd "$dir" && docker compose up -d --wait)

step 'Service'
systemctl daemon-reload
if [ -x "$dir/weatherd" ]; then
    systemctl enable --now weatherd
else
    systemctl enable weatherd
    echo 'starts with the first deployment'
fi

if [ -n "$deploy_key" ]; then
    step 'User for GitHub'
    id "$deploy_user" >/dev/null 2>&1 || useradd --create-home --shell /bin/sh "$deploy_user"
    # The key can do one thing: send an archive to deploy.sh. The file belongs to root, so the user
    # cannot lift this.
    install -d -o root -g root -m 755 "/home/$deploy_user/.ssh"
    echo "restrict,command=\"sudo $dir/deploy.sh\" $deploy_key" >"/home/$deploy_user/.ssh/authorized_keys"
    chmod 644 "/home/$deploy_user/.ssh/authorized_keys"
    echo "$deploy_user ALL=(root) NOPASSWD: $dir/deploy.sh \"\"" >/etc/sudoers.d/ventus-deploy
    chmod 440 /etc/sudoers.d/ventus-deploy
    visudo -cqf /etc/sudoers.d/ventus-deploy || {
        rm /etc/sudoers.d/ventus-deploy
        fail 'wrong sudoers file, removed'
    }
    echo 'Variables for the environment "production" on GitHub:'
    echo "  DEPLOY_HOST         $domain"
    echo "  DEPLOY_KNOWN_HOSTS  $domain $(cut -d' ' -f1,2 /etc/ssh/ssh_host_ed25519_key.pub)"
fi

step 'Ready'
