# Create your own rule

You will set your own condition, for example "wind above 20 m/s at two airports", and receive its
events. Only you can see your rules and their events.

## Before you start

Ask the administrator of the service for:

- an **API key**, which looks like `ventus_` and 64 characters. It is shown once and is valid for a
  limited time, 90 days by default;
- a **password for MQTT**, if you want to receive events over MQTT. The user name is the same.

If you run the service yourself, create both. From the folder of the project:

```bash
cargo run --release -p weatherd -- user add alice
cargo run --release -p weatherd -- key add alice
docker exec -it -u mosquitto ventus-mosquitto-1 mosquitto_passwd /mosquitto/data/passwd alice
docker compose -f deploy/docker-compose.yml kill -s HUP mosquitto
```

A user name has 1–16 characters: lower-case letters, digits and `_`.

Save the key in a variable for the next steps:

```bash
KEY=ventus_...
```

## Steps

1. Create the rule:

   ```bash
   curl -s localhost:8080/v1/rules \
     -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' -d '{
       "slug": "gale",
       "name": "Gale at the airports",
       "definition": {"kind": "threshold", "metric": "wind_speed", "direction": "above",
                      "threshold": 20, "hysteresis": 2, "debounce_secs": 120,
                      "stations": ["dmi-06180", "msc-1096453"]}}'
   ```

   The answer contains the `id` of the rule: your name and the `slug`, here `alice-gale`.

2. Look at `unknown_stations` in the answer. If it is not empty, check these ids for typing errors.

3. Subscribe with your own user name and password:

   ```bash
   mosquitto_sub -h localhost -u alice -P 'your password' -v -t 'users/alice/#'
   ```

## Result

The rule is checked from the next measurement. When it starts, you receive an event in
`users/alice/events/{station}/alice-gale` and the state in `users/alice/alerts/{station}/alice-gale`.
The messages are the same as in [React to weather events](react-to-events.md).

`GET /v1/events` also returns the events of your rules if you send your key.

## What you can set

| Field | Meaning |
|---|---|
| `metric` | any metric from [Read current values](read-current-values.md) except `wind_direction` |
| `direction` | `above` or `below` the threshold |
| `threshold` | the limit, in the unit of the metric. Exactly the threshold does not count |
| `hysteresis` | how far the value must come back for the rule to end. 20 with a hysteresis of 2 ends at 18 |
| `debounce_secs` | how long the condition must hold before the rule starts or ends |
| `cooldown_secs` | how long after the end the rule cannot start again |
| `stations` | which stations to check. Without it, all of them |

`hysteresis`, `debounce_secs` and `cooldown_secs` are 0 if you leave them out. Set at least a
`hysteresis`: without it a value near the threshold produces many events.

## Watch a period instead of a single value

To be told about more than 20 mm of rain in 6 hours, use `"kind": "window"`:

```json
{"kind": "window", "metric": "precipitation_1h", "aggregate": "sum", "window_secs": 21600,
 "direction": "above", "threshold": 20, "hysteresis": 5}
```

`window_secs` is a whole number of hours, from 3600 (1 hour) to 86400 (24 hours).

| `aggregate` | What is compared with the threshold |
|---|---|
| `min`, `max`, `avg` | the smallest, largest or mean value of the period |
| `sum` | how much fell in the period; only for `precipitation_1h` |
| `rise`, `drop` | how much the last value is above the minimum or below the maximum of the period |

If the station was silent for more than a tenth of the period, the rule changes only when the missing
data could not alter the result. 25 mm in half of the period is already more than 20. That the rain
has ended cannot be seen from half of the period, so the rule stays active and is marked `stale`.

## Change, pause or delete a rule

- **Change** it. Send only what changes, but always the whole `definition`: a field you leave out of
  it returns to its default, and without `stations` the rule applies to all stations.

  ```bash
  curl -s -X PATCH localhost:8080/v1/rules/alice-gale \
    -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' -d '{"name": "Gale"}'
  ```

- **Pause** it: send `{"enabled": false}`, and later `{"enabled": true}`.
- **Delete** it. This cannot be undone, and the same `slug` cannot be used again:

  ```bash
  curl -s -X DELETE localhost:8080/v1/rules/alice-gale -H "Authorization: Bearer $KEY"
  ```

`kind`, `metric`, `aggregate` and `direction` of a rule that has already been checked cannot be
changed. Create another rule instead.

If the rule was active somewhere, you get an `ended` event: with the reason `rule_changed` if the new
condition does not hold there, or `rule_disabled` if you paused or deleted the rule.

## Keep your key valid

**Your rules are checked only while you have a valid key**, and for 30 minutes after the last one
expires. Then active rules end with the reason `rule_disabled`. The rules themselves are kept and
continue when you get a new key.

Ask for a new key before the old one expires. Several keys can be valid at the same time.

If a key has leaked, revoke it. This cannot be undone:

```bash
curl -s -X POST localhost:8080/v1/logout -H "Authorization: Bearer $KEY"
```

This does not change your MQTT password. Ask the administrator to change it too.

## If something goes wrong

See [Troubleshooting](troubleshooting.md#rules).
