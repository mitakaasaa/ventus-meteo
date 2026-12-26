# React to weather events

You will be told when frost, fog or strong wind starts and ends at a station.

The service comes with three rules:

| Rule | Starts when | Ends when |
|---|---|---|
| `frost` | temperature is below 0 °C | it is back at 0.5 °C or above |
| `fog` | visibility is below 1000 m | it is back at 1200 m or above |
| `strong_wind` | wind is above 15 m/s | it is back at 13 m/s or below |

The end is a little away from the start on purpose: a value that hovers around 0 °C does not send you
an event every minute. For the same reason frost has to last 5 minutes and strong wind 2 minutes
before an event is sent, and after a rule ends it does not start again for 30 minutes. A station that
reports rarely, for example once an hour, needs only one measurement.

You can also [create your own rule](create-a-rule.md).

## Choose what to listen to

| You need | Subscribe to | What comes |
|---|---|---|
| "is there frost now?" | `alerts/{station}/{rule}` | the current state, at once after you subscribe and on every change |
| "tell me when it starts" | `events/{station}/{rule}` | one message for each start and end |

`+` stands for any station: `alerts/+/frost`. If you can, use `alerts`: after a break in the
connection it always tells you the right state, while an event that you missed is not sent again.

## Follow the state

1. Subscribe:

   ```bash
   mosquitto_sub -h localhost -v -t 'alerts/+/frost'
   ```

   You get a message for every station where the rule has ever worked:

   ```json
   {"station": "dmi-04220", "rule": "frost", "active": true, "since": "2026-12-25T19:40:00Z",
    "metric": "temperature", "aggregate": null, "window_secs": null, "value": -13.2,
    "threshold": 0.0, "stale": false, "stale_since": null,
    "event_id": "01a2aee8-dfcc-753b-aae9-546b31d71aa9", "schemaversion": "1"}
   ```

2. Read `active`: `true` means that there is frost.

3. Read `stale` too. `true` means that the station has sent nothing usable for longer than usual, so
   nobody knows whether `active` is still right.

4. An **empty message** means that the rule is no longer checked at this station. Forget its state, and
   check for an empty message before you parse JSON.

`value` is the one that caused the change, not the current one.

## Follow the events

1. Subscribe to `events/+/frost`. An event looks like this:

   ```json
   {"specversion": "1.0", "id": "01a2aee9-e459-700b-b8af-7806e40a02bc",
    "source": "/ventus/weatherd", "type": "frost.started", "subject": "msc-6115529",
    "time": "2026-12-25T20:33:00Z", "datacontenttype": "application/json", "schemaversion": "1",
    "data": {"rule": "frost", "reason": "threshold", "metric": "temperature",
             "aggregate": null, "window_secs": null, "value": -3.0, "previous_value": null,
             "threshold": 0.0, "fetched_at": "2026-12-25T20:34:53.329683930Z",
             "source": "msc-swob"}}
   ```

2. For every station and rule remember the last `id` you handled, and skip an event whose `id` is not
   greater. The same event may come twice, and an old one may come after a new one.

3. Look at `time` before you act. After the service has been stopped for a while, it sends events up
   to 25 hours old.

4. Look at `data.reason`. Only `threshold` is about the weather. `rule_changed` and `rule_disabled`
   mean that somebody changed or switched off the rule.

## Get the events you missed

Events are also kept in `GET /v1/events`, for 90 days.

1. Save the `next_after` of the last page you read.
2. Ask for what came after it:

   ```bash
   curl -s 'localhost:8080/v1/events?after=01a2aee8-dfcc-753b-aae9-546b31d71aa9'
   ```

3. While `has_more` is `true`, repeat with the new `next_after`.
4. If `expired` is `true`, some of the events after your position may have been deleted. Take the
   current state from `alerts`.

If a delay of a minute does not matter to you, reading this address once a minute is enough, and you
do not need MQTT at all.

To get both speed and completeness, combine the two. [rule_events.py](../examples/rule_events.py) is a
complete example: it listens to MQTT, reads `/v1/events` once a minute, and continues from the same
place after a restart.

After the service itself has been down, MQTT carries only the last change of every rule at every
station, up to one every 30 seconds. All changes are in `/v1/events`.

## Next

- [Create your own rule](create-a-rule.md)
- [MQTT topics and messages](../reference/mqtt.md)
