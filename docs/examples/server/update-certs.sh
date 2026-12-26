#!/bin/sh
# Gives the certificate that Caddy keeps up to date to the MQTT broker.
# Usage: update-certs.sh <domain>. Run it once a day: it does nothing if nothing has changed.
set -eu

domain=$1
caddy=${CADDY_DATA:-/var/lib/caddy/.local/share/caddy}
cd "$(dirname "$0")"

cert=$(ls -t "$caddy"/certificates/*/"$domain/$domain.crt" | head -n 1)
[ -n "$cert" ] || exit 1
if cmp -s "$cert" certs/fullchain.pem; then
    exit 0
fi

mkdir -p certs
# 1883 is the user of the broker inside its container.
install -o 1883 -g 1883 -m 600 "${cert%.crt}.key" certs/privkey.pem
install -o 1883 -g 1883 -m 644 "$cert" certs/fullchain.pem
echo "new certificate installed: $cert"

# The broker reads the files again without dropping connections.
if [ -n "$(docker compose ps -q --status running mosquitto)" ]; then
    docker compose kill -s HUP mosquitto
fi
