# MQTT topics and messages

For step-by-step instructions see [Subscribe to live data](../guide/subscribe-to-live-data.md) and
[React to weather events](../guide/react-to-events.md).

## Topics

| Topic | Content | Retained | QoS |
|---|---|---|---|
| `weather/{station}` | last known value of every metric of the station | yes | 0 |
| `alerts/{station}/{rule}` | whether the rule is active now | yes | 1 |
| `events/{station}/{rule}` | the rule has started or ended | no | 1 |
| `users/{user}/alerts/{station}/{rule}` | the same as `alerts/...` for the rules of a user | yes | 1 |
| `users/{user}/events/{station}/{rule}` | the same as `events/...` for the rules of a user | no | 1 |
| `status/weatherd` | `online` or `offline`, plain text | yes | 1 |

"Retained" means that the broker keeps the last message and sends it to you as soon as you subscribe.

`status/weatherd/sync` is for the service itself. Ignore it.

If the administrator has changed `WEATHERD_MQTT_CLIENT_ID`, that name replaces `weatherd` in
`status/weatherd`.

## Access

- Without a login you can read everything except `users/...`.
- With a login you can also read `users/{your name}/...`. A subscription to somebody else's branch is
  accepted, but nothing comes.
- Only the service can publish.

## `weather/{station}`

```json
{"station": "msc-1096453",
 "metrics": {
   "temperature": {"value": -0.6, "unit": "°C", "observed_at": "2026-12-25T20:32:00Z",
                   "fetched_at": "2026-12-25T20:33:48.165259694Z", "source": "msc-swob"}},
 "schemaversion": "1"}
```

| Field | Meaning |
|---|---|
| `station` | station id, the same as in the topic |
| `metrics` | known metrics by name; an unknown metric is absent, `null` never occurs |
| `value`, `unit` | the value and its unit |
| `observed_at` | when it was measured, UTC |
| `fetched_at` | when the service received it, UTC |
| `source` | where it comes from, see [Data sources](sources.md) |

Metrics and units: `temperature` and `dew_point` in °C, `relative_humidity` in %, `wind_speed` in m/s,
`wind_direction` in °, `pressure_station` and `pressure_msl` in hPa, `visibility` in m,
`precipitation_1h` in mm.

## `alerts/{station}/{rule}`

```json
{"station": "dmi-04220", "rule": "frost", "active": true, "since": "2026-12-25T19:40:00Z",
 "metric": "temperature", "aggregate": null, "window_secs": null, "value": -13.2,
 "threshold": 0.0, "stale": false, "stale_since": null,
 "event_id": "01a2aee8-dfcc-753b-aae9-546b31d71aa9", "schemaversion": "1"}
```

| Field | Meaning |
|---|---|
| `active` | the rule has started and has not ended |
| `since` | time of the measurement that caused the last change |
| `metric`, `value`, `threshold` | what caused it: not the current value |
| `aggregate`, `window_secs` | for a rule over a period: what was computed and over how many seconds; otherwise `null` |
| `stale` | `true`: nothing has confirmed `active` for longer than usual |
| `stale_since` | time of the last measurement that could be checked; `null` while the data is fresh |
| `event_id` | `id` of the event of the last change |

- An empty message means that the rule is no longer checked at this station.
- The same `event_id` can come again with another `stale`: do not use it to skip repeats.
- How soon `stale` appears depends on the station: after about 20 minutes for a Canadian station that
  reports every minute, after 3–4 hours for one that reports hourly.
- While the service catches up after it was stopped, `alerts/...` shows the state from before the stop
  with `"stale": true`.
- If the service itself stops, `stale` is no longer updated. Watch `status/weatherd` too.

## `events/{station}/{rule}`

The format is [CloudEvents 1.0](https://cloudevents.io/) in JSON.

```json
{"specversion": "1.0", "id": "01a2aee9-e459-700b-b8af-7806e40a02bc",
 "source": "/ventus/weatherd", "type": "frost.started", "subject": "msc-6115529",
 "time": "2026-12-25T20:33:00Z", "datacontenttype": "application/json", "schemaversion": "1",
 "data": {"rule": "frost", "reason": "threshold", "metric": "temperature",
          "aggregate": null, "window_secs": null, "value": -3.0, "previous_value": null,
          "threshold": 0.0, "fetched_at": "2026-12-25T20:34:53.329683930Z",
          "source": "msc-swob"}}
```

| Field | Meaning |
|---|---|
| `id` | id of the event, the same as in `GET /v1/events`. A later event has a greater `id` |
| `type` | `{rule}.started` or `{rule}.ended` |
| `subject` | station id |
| `time` | time of the measurement that caused the event |
| `data.reason` | `threshold`: the weather; `rule_changed`: the condition was edited; `rule_disabled`: the rule is no longer checked |
| `data.value` | the value that caused the event. If `aggregate` is not `null`, it is computed over the period, for example "fell by 3 hPa" and not "3 hPa" |
| `data.previous_value` | the value checked before it, `null` if unknown |
| `data.threshold` | the limit that was crossed. For `ended` it is shifted by the hysteresis |
| `data.source` | source of the measurement. The `source` outside `data` is the service itself |

For `rule_disabled` there is no measurement: `value`, `previous_value`, `threshold`, `fetched_at` and
`source` are `null`, and `time` is when the rule was closed.

The same event can come more than once, and after a break in the connection events can come out of
order. See [Follow the events](../guide/react-to-events.md#follow-the-events).

## Changes of the format

New fields can be added at any time: ignore what you do not know.

Until the first release, incompatible changes may be made without notice. After it, an incompatible
change will get a new `schemaversion` and new topics that start with `v2/`.
