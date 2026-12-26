# Troubleshooting

Find the text of the error or the symptom. All errors of the REST API look like
`{"error": "..."}`.

## Requests

- **`station ... not found`** (404): the id is wrong, or the service has no data from this station
  yet. Look for the id in `/v1/stations`. Ids are written in full, with the prefix: `dmi-06180`, not
  `06180`.
- **`period too long for resolution ...`** (400): ask for a shorter period, or for `1h` or `1d`
  instead of `raw`. The limits are in [Read history](read-history.md).
- **`Failed to deserialize query string: from: ...`** (400): write the time as
  `2026-12-25T00:00:00Z`. If you use an offset, `+` has to be written as `%2B` in an address.
- **`` `limit` must be in 1..=1000 ``** (400): read the list page by page, as in
  [Read current values](read-current-values.md#read-all-stations).
- **`database is unavailable`** (503): current values still work, while history, events and rules do
  not. Try again later. If you run the service yourself, check that the database is running:
  `docker compose -f deploy/docker-compose.yml ps`.
- **`the resource is being changed, try again`** (503): repeat the request in a second.

## Values

- **A value is `null`**: this report does not contain it. See
  [Understand the answer](read-current-values.md#understand-the-answer).
- **A value is old**: compare `observed_at` with the current time. If it is old, look at the
  `status` in `/v1/stations/{station}`: see [Check a station](check-a-station.md).
- **REST and MQTT show different values**: `/v1/current` is the last report as a whole, while
  `weather/{station}` has the last known value of every metric, some of them from earlier reports.
- **A value is clearly wrong**: look at `faults` in `/v1/stations/{station}`. Suspicious values are
  marked but not removed.
- **`/healthz` says `"catching_up": true`**: the service was stopped for a while and is collecting
  what it missed. Current values are already right; events and history will follow.

## MQTT

- **Nothing comes from `users/...`, and there is no error**: you are not logged in. The broker accepts
  the subscription without a login and silently sends nothing. Connect with your user name and
  password.
- **`Connection Refused: not authorised`**: the password is wrong, or the administrator has not
  created your MQTT user. It is separate from the API key.
- **Nothing comes from `weather/...`**: check `status/weatherd`. If it is `offline`, the service is not
  running.
- **You cannot publish**: only the service publishes. The broker drops messages of others, usually
  without an error.
- **The connection breaks again and again**: another client uses the same client id. Give every client
  its own.
- **The same event comes twice**: this is normal. Skip it by `id`, see
  [React to weather events](react-to-events.md#follow-the-events).

## Requests

- **`too many requests, try again in ... s`** (429): you have used up your
  [request limit](read-current-values.md#request-limits). Wait as long as it says. If it happens often, use a
  key, or [subscribe to live data](subscribe-to-live-data.md) instead of asking again and again.
- **429 although you send a valid key and few requests**: either many requests with a wrong key came from your
  address, so look for a program with an old key. Or the service cannot reach its database: then it does not
  know whose key it is and applies the lower limit for your address.
- **401 for current values, which need no key**: you sent a key, and it is wrong. Correct it or leave it out.

## Rules

- **`API key is required`** (401): send the header `Authorization: Bearer ventus_...`.
- **`API key is invalid, expired or revoked`** (401): ask the administrator for a new key.
- **`rule ... exists or existed: choose another slug, ids are never reused`** (409): you have or had a
  rule with this `slug`. Take another one.
- **`you already have 20 rules, delete one first`** (409): this is the limit for one user.
- **`unknown metric "..."`** (400): use a name from
  [Read current values](read-current-values.md#understand-the-answer).
- **``Expected request with `Content-Type: application/json` ``** (415): add this header.
- **404 for a rule that exists**: it belongs to somebody else, or the key is not yours.
- **The rule never starts**. Check, one after another:
  1. `enabled` is `true` and `unknown_stations` is empty in `GET /v1/rules`;
  2. your key is still valid: without one, rules are not checked;
  3. the station really sends the metric: see `metrics` in `/v1/stations/{station}`;
  4. the condition is already true but has not lasted for `debounce_secs`, or the rule ended less than
     `cooldown_secs` ago.
- **The rule started but never ends**: look at `stale` in `alerts`. If it is `true`, the station does
  not send enough data to tell.
- **The rule ended although the weather has not changed**: look at `reason` of the event.
  `rule_changed` means that the condition was edited. `rule_disabled` means that the rule was paused or
  deleted, or that your last key expired more than 30 minutes ago.

## The service does not start

- **`cannot connect to database (DATABASE_URL)`**: start the database with
  `docker compose -f deploy/docker-compose.yml up -d` and wait a few seconds.
- **`cannot bind http on 127.0.0.1:8080`** and `Address already in use`: another program uses this
  port. Stop it, or choose another port: `WEATHERD_HTTP_ADDR=127.0.0.1:8090`.
- **`unknown source "..."`**: `WEATHERD_PROVIDER` contains a name that is not in
  [Data sources](../reference/sources.md).

More about running the service: [Watch the service and fix problems](../operate/troubleshooting.md).
