# Read history

You will get past measurements of a station, either as they came or summed up by hour or day.

## Steps

1. Choose the level of detail:

   | `resolution` | What you get | Default period | Longest period | How long it is kept |
   |---|---|---|---|---|
   | `raw` (default) | every measurement | 24 hours | 7 days | 30 days |
   | `1h` | one point per hour | 7 days | 90 days | no limit |
   | `1d` | one point per day (UTC) | 90 days | 3660 days | no limit |

2. Ask for the period. `from` is included, `to` is not:

   ```bash
   curl -s 'localhost:8080/v1/history/dmi-06180?resolution=1h&from=2026-12-25T00:00:00Z&to=2026-12-26T00:00:00Z'
   ```

   Without `to` the period ends now. Without `from` you get the default period.

3. Check `truncated` in the answer. If it is `true`, there were more than 11,000 points and you got
   only the beginning: ask for a shorter period.

## Result

An hourly point looks like this (shortened):

```json
{"start": "2026-12-25T16:00:00Z", "samples": 6,
 "temperature_avg": 5.8500004, "temperature_min": 5.8, "temperature_max": 5.9,
 "wind_direction": 170.33333, "precipitation": 0.3, "precipitation_hours": null}
```

- `samples` is how many measurements the point is made of.
- `wind_direction` is a mean of directions: 350° and 10° give 0°, not 180°.
- `precipitation` is how much fell during the hour or the day.
- `precipitation_hours`, for days only, is for how many hours of the day precipitation is known. If
  it is less than 24, the real sum may be larger.
- An hour may have `precipitation` and `"samples": 0`. A station that reports once an hour tells at
  14:00 how much fell from 13:00 to 14:00, while the measurement itself belongs to the next hour.
- Hours and days without any data are absent.

History can lag. A new measurement appears in it within seconds. Data that the service collected
later, after a break, appears in hourly and daily points within about an hour.

## If something goes wrong

- **`period too long for resolution ...`**: ask for a shorter period or a coarser `resolution`.
- **An empty `data`**: the service was not collecting this station then, or raw data is older than 30
  days. Try `resolution=1h`.

## Next

- [Check a station](check-a-station.md) to see how much data it usually sends
