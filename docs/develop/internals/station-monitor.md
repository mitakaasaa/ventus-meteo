# How the station monitor decides

`crates/monitor/` receives the same batches as the writer and finds out which stations are silent, late or
broken. It only observes, see [decision 0011](../../decisions/0011-the-monitor-only-observes.md). What users
see is in [Check a station](../../guide/check-a-station.md).

The logic is in `state.rs` and has no input or output. The interval of a station and the margins of the
sources are shared with the rule engine (`Cadence`, `Source::max_delay`), so `alerts/...` and `/v1/stations`
cannot contradict each other.

## Delay

From `observed_at` to `fetched_at`, only for new measurements in live batches. The first poll after a start or
a break does not count, since it brings what was waiting for us. The database has counters in 12 ranges
instead of percentiles: counters can be added up for any period.

## Outages

| Cause | When |
|---|---|
| `station` | the station is silent longer than its limit, although the source works. The time is measured against the last batch of the source, not the clock |
| `source` | not even one in twenty of the stations that answered in the last day has fresh data. One row for the source; its stations are not judged meanwhile |
| `weatherd` | no batch from any source for more than 5 minutes: we were down, asleep or offline |

`late` says how it ended: `true` if the data continued from the same place, `false` if a part is missing.

Limits: an airport that is closed for the night counts as silent. A station that the source has removed or
renamed stays silent forever. A station that is always later than the margin of its source (`dmi-06012`)
starts a new outage with every batch. A part of a source that disappears is many outages of stations.

## Broken sensors

The values are not removed, and rules work on them. The limits are strict on purpose: **a false mark is worse
than a missing one**. They come from a study of 3 days in Europe and 6 in Canada.

| Kind | Rule | Why these limits |
|---|---|---|
| `stuck` | the same value for 24 h, seen in 12 different hours. Humidity 36 h, METAR and Portugal 72 h | healthy sensors stood still for at most 14 h. METAR has whole degrees, and 0 °C lasted 43 h in a thaw |
| `spikes` | 3 times in 24 h the value jumps away from both neighbours and back: temperature 10 °C, dew point 15, humidity 50 %, wind 20 m/s, pressure 8 hPa | neighbours are at most an hour away |
| `implausible` | wind of 45 m/s or more, 3 times in a row | healthy stations had at most 39. A real hurricane is marked too |
| `silent` | a metric that came regularly has stopped while the others go on | |

Not judged: humidity from 95 % (fog), wind of 0 (calm looks like a frozen sensor: 142 stations had it for a
day), wind direction below 2 m/s, visibility and precipitation as stuck, and missing visibility at `dwd-synop`
and `metar`, where a person often observes it.

A restart restores only 25 hours of values. For limits longer than that the rest has to pass again. Faults
that have been found are read from the table and stay.

**What it cannot find**: a sensor that is wrong by a constant amount, such as `dhmz-zavizan`. That needs a
comparison with neighbours.

## Writing

Changes of outages and faults once a minute, a row per station once an hour. While the database is down, up to
200,000 hourly rows wait. A stop writes the unfinished hour, and the next start adds the rest to it.
