# Check a station

You will find out whether a station works, how fresh its data is, and whether its values can be
trusted.

## Steps

1. Ask about the station:

   ```bash
   curl -s localhost:8080/v1/stations/dmi-06180
   ```

2. Look at `status`:

   | `status` | Meaning |
   |---|---|
   | `ok` | data comes as usual |
   | `partial` | the station works, but one of its metrics has stopped coming |
   | `suspect` | the values of one of its sensors cannot be trusted, see `faults` |
   | `silent` | the station has stopped sending data |
   | `source_down` | the whole source has stopped, not just this station |
   | `unknown` | there is no data yet, or it is not clear yet why it stopped |

3. Look at how the data comes:

   | Field | Meaning |
   |---|---|
   | `interval_secs` | usual time between measurements |
   | `steady` | `true`: measurements come regularly |
   | `delay_secs` | how long after the last measurement the service received it |
   | `delay_24h` | the same for the last day: half of the measurements came within `p50_secs`, 95 % within `p95_secs` |
   | `completeness_24h`, `completeness_7d` | what part of the expected measurements has come, from 0 to 1 |

   A `null` means that not enough is known yet: this is normal in the first hours after the service
   starts for the first time. Completeness is also `null` for a station that reports irregularly.

## See what happened before

| Question | Address |
|---|---|
| When was the station silent? | `/v1/stations/{station}/outages` |
| When was a sensor broken? | `/v1/stations/{station}/faults` |
| How did it work hour by hour? | `/v1/stations/{station}/health` |

`cause` of an outage tells who was silent: the `station`, its `source`, or this service (`weatherd`).
An airport that closes for the night is shown as an outage too.

## What the service notices about a sensor

| `kind` | Meaning |
|---|---|
| `silent` | the metric stopped coming, while the others still come |
| `stuck` | the value has not changed for a day or longer |
| `spikes` | the value has jumped away and back several times in a day |
| `implausible` | wind of 45 m/s or more, several times in a row |

Suspicious values are **not removed**: you still get them, and rules still work on them. A sensor that
is always a few degrees wrong is not noticed.

## Find stations with problems

- All suspicious stations: `GET /v1/stations?status=suspect`
- All silent stations of a source: `GET /v1/stations?source=dmi&status=silent`
- All sources at once: `GET /v1/sources`

The list is read page by page, as in [Read current values](read-current-values.md#read-all-stations).

## Next

- [Data sources](../reference/sources.md)
