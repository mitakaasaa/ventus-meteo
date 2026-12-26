# Read current values

You will find a station and read its latest measurement, or read all stations at once.

The examples use `localhost:8080`. Replace it with the address of your service.

## Find a station

1. List the stations of one source, for example the Danish one:

   ```bash
   curl -s 'localhost:8080/v1/stations?source=dmi&limit=1000'
   ```

   Every entry has the id (`station`), the name and the coordinates. The names of the sources are
   in [Data sources](../reference/sources.md).

2. Pick the id you need, for example `dmi-06180`, Copenhagen airport.

The same place may have several stations: an airport can appear in its national network
(`dmi-06180`), in SYNOP reports (`synop-…`) and in METAR reports (`metar-…`). They differ in how often
data comes and in what is measured.

## Read one or several stations

- One station: `GET /v1/current/dmi-06180`
- Several stations, up to 1000: `GET /v1/current?stations=dmi-06180,msc-1096453`

Ids that were not found are listed in `missing`; the rest of the answer is still valid.

## Read all stations

1. Ask for the first page:

   ```bash
   curl -s 'localhost:8080/v1/current?limit=1000'
   ```

2. If the answer has `"has_more": true`, ask again and pass `next_after` as `after`:

   ```bash
   curl -s 'localhost:8080/v1/current?limit=1000&after=dmi-06180'
   ```

3. Repeat until `has_more` is `false`.

If you need all stations all the time, [subscribe to live data](subscribe-to-live-data.md) instead of
asking again and again.

## Request limits

| | Requests a minute | Counted for |
|---|---|---|
| without a key | 60 | your IP address (IPv6: the `/64` network) |
| with a key | 600 | the user, all keys together |

These are the defaults; the administrator can change them. You may send all of them at once: after that,
the allowance refills evenly, one request a second without a key. A request for history counts as 5.

Above the limit the answer is `429`. Wait as many seconds as the header `Retry-After` says.

To use the higher limit, send your key with every request, also where it is not required:
`-H "Authorization: Bearer $KEY"`. The administrator gives out the keys.

## Understand the answer

| Field | Meaning | Unit |
|---|---|---|
| `temperature`, `dew_point` | air temperature, dew point | °C |
| `relative_humidity` | relative humidity | % |
| `wind_speed` | mean wind speed at 10 m | m/s |
| `wind_direction` | where the wind blows from | degrees |
| `pressure_station` | pressure at the height of the station | hPa |
| `pressure_msl` | pressure reduced to sea level | hPa |
| `visibility` | visibility | m |
| `precipitation_1h` | precipitation over the last hour | mm |
| `observed_at` | when it was measured | UTC |
| `fetched_at` | when the service received it | UTC |

- `null` means that this report does not have the value. It does not mean zero. For example,
  one-minute reports from Canada have no `pressure_msl`: it comes once an hour. If you want the last
  known value of every metric, take it from [live data](subscribe-to-live-data.md).
- Look at `observed_at` before you use the values. If a station falls silent, you keep getting its
  last measurement, however old it is.
- Wind is a mean over 2 or 10 minutes, depending on the source.

## Next

- [Read history](read-history.md)
- [Credit the data sources](credit-the-sources.md) if you show the data to anyone
