# E-SOH (EUMETNET)

`https://api.meteogate.eu/eu-eumetnet-surface-observations/`, OGC API EDR. No key, no published limit. Code:
`crates/collector/src/esoh/`.

About 4,200 stations of European weather services in one request (`area`). Most report every 10 minutes
(Norway, Denmark, Finland), those from the international exchange once an hour. Typical delay: Finland and
Denmark 5 min, Norway 8–12; the last reports of a full hour come after 50 minutes.

## Requests

- CoverageJSON without compression: a poll of 40 minutes is 5–8 MB, so it runs only every 180 s, about 3 GB a
  day. The parameters `method` and `duration` leave out maximums and daily sums.
- A window of 40 minutes loses less than 1 % of the reports for the full hour, all of them Norwegian. A window
  of an hour would cost half as much traffic again.
- **The archive is one day.** After a longer stop a gap remains.
- No data for a period is answered with 404 and `Requested data not found`. This is an empty answer, not an
  error.
- Names of stations are only in the list `/locations` (4 MB). Without it no data is collected: the stations
  would be written without names over the good ones. It is asked for again before each poll.

## Values

- One quantity comes in several forms, `name:height:method:period`. `choose` in `esoh/parse.rs` decides which
  one to take, and it never leaves a tie: the order in the answer is random, and the value would change from
  poll to poll.
- Wind over 2 minutes if there is one, otherwise over 10. Hourly means are not used.
- Missing values are −32767 and −32766. Precipitation of −0.1 means "traces", which is 0. Humidity up to 102 %
  is 100 %.
- French stations have placeholders for temperature, humidity and pressure in `point:PT10M`: −273 °C, 0 %, 0
  hPa.
- About 500 stations, mostly Norwegian, have no hourly precipitation. It is the sum of six 10-minute values.
- Ids of the form `0-0-0-…` have the names of other stations. The id is shown instead of the name.
- There is no altitude and no quality flag.

## Partial failures

On 22 December 2026 all stations of the international exchange disappeared for most of the day: 1,450 stations
instead of 3,500. The others kept coming, so `/healthz` did not show it. On 24 December one station of 4,200
was still sending. This is why the monitor calls a source down when not even one in twenty of its stations has
fresh data, instead of looking at the freshest one.
