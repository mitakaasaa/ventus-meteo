# Subscribe to live data

You will receive measurements as soon as the service gets them, over MQTT. You need any MQTT client;
the examples use `mosquitto_sub`.

## Steps

1. Subscribe to one station:

   ```bash
   mosquitto_sub -h localhost -v -t 'weather/msc-1096453'
   ```

   If you do not have `mosquitto_sub` and run the service yourself, use the one inside the broker's
   container: `docker exec ventus-mosquitto-1 mosquitto_sub -v -t 'weather/msc-1096453'`.

   The last known state comes at once. After that you get a message whenever something changes.

2. To receive all stations, subscribe to `weather/#`. Expect thousands of messages right after you
   connect: one for every station.

3. To know whether the service itself is running, subscribe to `status/weatherd`. The message is
   `online` or `offline`.

## Result

```json
{"station": "msc-1096453",
 "metrics": {
   "temperature": {"value": -0.6, "unit": "°C", "observed_at": "2026-12-25T20:32:00Z",
                   "fetched_at": "2026-12-25T20:33:48.165259694Z", "source": "msc-swob"},
   "pressure_msl": {"value": 1005.3, "unit": "hPa", "observed_at": "2026-12-25T20:00:00Z",
                    "fetched_at": "2026-12-25T20:33:56.198510640Z", "source": "msc-swob"}},
 "schemaversion": "1"}
```

- A message contains all known metrics of the station and replaces the previous message completely.
- Every metric has its own time. Here the temperature is from 20:32 and the pressure from 20:00.
- A metric that is not known is absent.

## Write a reliable client

- **Subscribe every time you connect**, in the "connected" callback. The current state then comes
  again by itself, so nothing has to be saved.
- **Skip a value if you already have a newer one**: compare `observed_at` metric by metric.
- **Ignore fields you do not know.** New ones may be added.
- **Do not wait for every intermediate value.** After a break you get the current state only; what you
  missed is in [history](read-history.md).

## Next

- [React to weather events](react-to-events.md)
- [MQTT topics and messages](../reference/mqtt.md)
