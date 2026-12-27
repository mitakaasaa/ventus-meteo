# Give people access

Reading the weather needs no account. A user needs one to create rules of their own and to receive the
events of those rules. Access has two parts, and you set up both:

- an **API key** for REST: creating rules and reading their events;
- an **MQTT password** for `users/<name>/...`.

## Before you start

The commands below run on the server, as root, with the settings loaded:

```bash
sudo -s
cd /opt/ventus
set -a; . ./.env; set +a
weatherd() { runuser -u nobody -- /opt/ventus/weatherd "$@"; }
```

The last line lets you run the program by its name and without the rights of root, which it does not need.

## Add a user

1. Create the user:

   ```bash
   weatherd user add alice
   ```

   A name has 1 to 16 characters: lowercase letters, digits and `_`. **A user cannot be renamed or
   deleted**, only left without access. `weatherd`, `system` and names that start with `test_` are
   taken.

2. Issue a key, here for 30 days:

   ```bash
   weatherd key add alice 30
   ```

   The key is printed once and cannot be shown again. Without a number it is valid for 90 days, the
   longest period is 366.

3. Set an MQTT password. The command asks for it twice:

   ```bash
   docker compose exec -u mosquitto mosquitto mosquitto_passwd /mosquitto/data/passwd alice
   docker compose kill -s HUP mosquitto
   ```

   The user name must be the same as in step 1. The second command makes the broker read the file again.
   Docker reports `Killed`, but the broker keeps running and nobody is disconnected.

4. Send the user the key, the password and a link to [Create your own rule](../guide/create-a-rule.md).

## Replace a key that is about to expire

1. See when keys expire:

   ```bash
   weatherd key list
   ```

2. Issue a new one with `weatherd key add alice` and send it to the user. Both keys work until the old
   one expires.

Do this in time: **30 minutes after the last key of a user expires, the rules of the user stop being
checked**. Rules that are active at that moment end with the reason `rule_disabled`. With a new key they
are checked again within a minute. This also matters to users who only listen to MQTT.

## Take access away

1. Find the number of the key in `weatherd key list` and revoke it:

   ```bash
   weatherd key revoke 1
   ```

   It stops working at once.

2. Remove the MQTT password:

   ```bash
   docker compose exec -u mosquitto mosquitto mosquitto_passwd -D /mosquitto/data/passwd alice
   docker compose kill -s HUP mosquitto
   ```

Do both: revoking the key does not close MQTT.

## If something goes wrong

- **`user alice already exists`**: go on with step 2.
- **`no user alice, add it first`**: do step 1 first.
- **`no active key 1`**: the key has already been revoked or has expired.
- **`cannot connect to database (DATABASE_URL)`**: the settings are not loaded, see
  [Before you start](#before-you-start).
