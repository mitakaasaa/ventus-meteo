# National networks

Twenty sources share one implementation, `Network` in `crates/collector/src/networks/mod.rs`: the list of
stations, precipitation for an hour, dropping of repeats, polling and the archive. Each has a module with its
request and its parser.

Common to all, unless stated otherwise: no key, wind over 10 minutes, dew point computed if the source has
none, humidity of 0 % is a placeholder and dropped.

**Sources without an archive** give only the latest values. While the service is down their data is lost (a
break between polls of more than two steps, at most an hour, is logged). Precipitation for an hour appears an
hour after the start, when six 10-minute values have been collected.

## Overview

The delay is counted from the end of the 10-minute period, or from the hour, until the value appears.

| Source | Country | Stations | Step | Delay p50 / p99, min | Archive |
|---|---|---|---|---|---|
| [`dmi`](#dmi-denmark) | Denmark, Faroe Islands, Greenland | 166 | 10 min | 1.4 / 21 | yes |
| [`fmi`](#fmi-finland) | Finland | 189 | 10 min | 1.8 / 4 | yes |
| [`imo`](#imo-iceland) | Iceland | 284 | 10 min | 3 / 10 | yes |
| [`meteoswiss`](#meteoswiss-switzerland) | Switzerland | 159, and 142 rain gauges | 10 min | 11 | no |
| [`imgw`](#imgw-poland) | Poland | about 310, and rain gauges | 10 min | 16–19 | no |
| [`arso`](#arso-slovenia) | Slovenia | 103 | 10 min | 11 / 18 | no |
| [`ilmateenistus`](#ilmateenistus-estonia) | Estonia | about 94 | 10 min, 1 h | 2.5 | no |
| [`meteohub`](#meteohub-italy) | Italy | about 4,500 | 1–60 min | 31 / 67 | 10 days |
| [`rmi`](#rmi-belgium) | Belgium | 14 | 10 min | 4–8 | years |
| [`geosphere`](#geosphere-austria) | Austria | about 285 | 10 min | 2–3, latest 14 | 3 months |
| [`smhi`](#smhi-sweden) | Sweden | 185 | 1 h | 22 | no |
| [`meteoromania`](#meteoromania-romania) | Romania | 162 | 1 h | 1–3 | no |
| [`dhmz`](#dhmz-croatia) | Croatia | 63 | 1 h | 8–37 | no |
| [`lvgmc`](#lvgmc-latvia) | Latvia | 34 | 1 h | 17 | 2 days |
| [`lhmt`](#lhmt-lithuania) | Lithuania | 52 | 1 h | 8–11 | years |
| [`hungaromet`](#hungaromet-hungary) (off) | Hungary | 287 | 10 min | 8 | 1 day |
| [`buienradar`](#buienradar-netherlands) (off) | Netherlands | 39 | 10 min | 6–12 | no |
| [`cy-dom`](#cy-dom-cyprus) (off) | Cyprus | 54 | 10 min | 6 | no |
| [`chmi`](#chmi-czechia) (off) | Czechia | 474 | 10 min, published every hour | 11–70 | 2 days |
| [`ipma`](#ipma-portugal) (off) | Portugal | about 200 | 1 h | 36 | 1 day |

"Off" means off by default because of the terms, see
[decision 0012](../../decisions/0012-unclear-terms-are-off.md).

## Comparison with SYNOP

Each network was compared with SYNOP reports of the same stations, mostly over a day. The median difference of
temperature, dew point, wind and pressure was 0 in Denmark (88 stations), Finland (180), Hungary (48), Iceland
(166), Sweden (170), Lithuania (7), Romania (21), Czechia (35), Austria (19) and Croatia (31, except one
station). Exceptions and precipitation are listed below.

Poland, Slovenia and Cyprus could not be compared for precipitation: their SYNOP reports have no hourly sums.

## `dmi` (Denmark)

- `precip_past1h` exists only at the full hour. At other times the sum of 10-minute values is used. −0.1 means
  "traces", 0.
- The link `next` is always there, so the answer is requested as one page of 200,000 records. A full page is
  an error.
- `stationId` looks like a WMO number but is not one. The real one is `wmoStationId`.
- Precipitation over a day against SYNOP: 8.3 mm and 8.8.

## `fmi` (Finland)

- `ri_10min` is intensity in mm/h, so it is divided by 6. `r_1h` exists only at the full hour.
- The answer is a matrix without names. If the number of values does not match the number of rows, the whole
  answer is rejected: the values would be shifted.
- Up to 168 hours in one request. There is no pressure at the station.
- Precipitation against SYNOP: 122.9 mm and 122.9.

## `imo` (Iceland)

- Only by a list of stations, 100 at a time; 200 are refused. A new station is therefore found only when the
  list is read again, once a day.
- Limits: 1,000 requests in 5 minutes and 50,000 a day.
- About 20 stations send their 10-minute data in one batch per hour.
- Precipitation against its own hourly sums: 671.7 mm and 671.2.

## `meteoswiss` (Switzerland)

- Wind is in km/h, the list of stations in ISO 8859-1. High stations have no pressure at sea level.
- Rain gauges are in a separate file. If it fails, the full stations are still used.
- There is an archive, but with a file per station, so it is not used.

## `imgw` (Poland)

- Every value has its own time. Temperature comes every 20 minutes, at :10, :30 and :50, so it is `null` in
  every other answer of `/v1/current`.
- No pressure and no visibility.

## `arso` (Slovenia)

One XML file with the latest values. Precipitation is used only if its interval `rrHh` is 10 minutes. Only one
station could be compared.

## `ilmateenistus` (Estonia)

**The file has no time of measurement**: `timestamp` is the time of the request. The service works the time
out for each station (`ilmateenistus.rs`): it is the 10-minute period in which the values have changed.

- About 40 stations with wind change every 10 minutes, 1–3 minutes after the period. The others change every
  hour. At the beginning of the hour the file is updated in parts for almost 9 minutes, with new values next
  to old ones.
- If the values have not changed, the new time is set only when the update is over, and for at most six
  periods in a row. After that the station counts as stuck.
- So it has to be polled at least every 2 minutes, and after a start there may be no data for up to 9 minutes
  (`pending` in `poll done`).
- Checked against the archive `keskkonnaandmed.envir.ee` with copies of the file from a web archive: 71 of 71
  station times were right. That archive is updated once a day, so it cannot be used for collecting.
- The id is made from the name, because not every station has a WMO number, and some of the numbers are local
  ones.

## `meteohub` (Italy)

Italy has no national network with open data. MeteoHub joins the networks of regions, civil protection and the
amateur network MeteoNetwork (`mnw`, about 950 stations). `license:CCBY_COMPLIANT` in the request leaves only
data that is compatible with CC BY.

- An answer is about 1.3 MB and takes their server 10–20 s, so the poll runs every 180 s with a timeout of at
  least 60 s. The window is 2 hours; less than 0.2 % comes later. Civil protection publishes in batches every
  half an hour.
- The archive is the same request, 10 days back without a key, then 401. A piece is 2 hours (about 50,000
  rows). It cannot be longer: two or three pieces have to fit into the buffer of the writer.
- Stations have no code. The id is the network and the coordinates: `meteohub-dpcn-lazio-4213556-1250833`.
  Names repeat, and the coordinates did not change in a week. A station that is moved becomes a new one.
- Precipitation is over 1, 5, 10, 15, 30 or 60 minutes and is summed to an hour. Of 60 one-minute values up to
  six may be missing, but not the last one. Of longer periods none may be missing.
- Precipitation is placed at the times of the other metrics of the station. Otherwise a row with only
  precipitation would hide the temperature in `/v1/current`, which happened at a quarter of the stations.
- There are no quality flags. Placeholders (0 K, 0 %, 1638.2 hPa) are dropped, but a broken sensor with a
  possible value is not: two stations in Tuscany reported a wind of 50 m/s for hours.
- Against SYNOP (18 pairs within 4 km): temperature median +0.1 °C, 5–95 % from −2.9 to +1.7; the places are
  different. Amateur stations −0.3 °C.

## `rmi` (Belgium)

- WFS. A request without a condition on time ends with 502 after 20 s, with one it takes 0.3 s.
- Temperature, humidity and wind are means over the 10 minutes that end at the given time. There is no
  pressure at sea level.
- Wind only at 10 m: the station `rmi-6447` has a sensor only at 30 m, which is not used.
- Belgian SYNOP reports are made 10 minutes before the hour: they match the period that ends at HH:50, not
  HH:00.

## `geosphere` (Austria)

- Only by a list of stations, all in one request. The limit is 5 requests a second and 240 an hour.
- One unknown station number makes the API reject the whole request (400). Then the list is read again and
  replaces the old one (`Feed::is_strict`).
- **"Reduced" pressure (`PRED`) is at sea level only below 900 m.** Higher up it is reduced to 850 or 700 hPa,
  and some of these values look possible. Below 920 hPa it is not used.
- Wind is `FF`, which is closer to SYNOP than `FFAM`. As in Belgium, SYNOP matches HH:50.
- Precipitation against SYNOP over a day and a half: 85.2 mm and 86.7; SYNOP rounds to whole millimetres from
  1 mm.
- On 22 December 2026 the API answered 500 all evening, and on 24 December Austria was silent in WIS 2.0. That
  is why both are connected.

## `smhi` (Sweden)

One request per metric, 8 in total. If one fails, the others are used. Quality `Y` (roughly checked) is on all
visibility values and on some fresh ones, and it is accepted.

## `meteoromania` (Romania)

Values are text, coordinates are in the projection of the map (EPSG:3857), time is local and different for
each station. Pressure is at the station, there is no precipitation. The id is made from the name: a renamed
station becomes a new one.

## `dhmz` (Croatia)

- One local time for the file. 8 minutes after the hour it has 10–40 stations, the others are added over the
  next half an hour.
- Pressure with an asterisk is at the station, without one at sea level. There is no precipitation. The id is
  made from the name.
- **The station Zavižan (`dhmz-zavizan`) is 7–8 °C warmer than in SYNOP**, and its pressure is 10 hPa lower.
  One of the sensors seems to be broken. The service cannot notice this by itself.

## `lvgmc` (Latvia)

- The table interface of data.gov.lv is used, not the CSV file, which would be 1.6 MB per poll. `SCALE` in the
  description of the metrics is precision, not a factor.
- Once an hour the table is loaded again, and for about 40 s it has only a part of the rows. A poll picks up
  the rest later; a request for the past made in that moment does not.
- Latvia has no SYNOP. The times were checked with its own hourly means and with METAR.

## `lhmt` (Lithuania)

- A request per station. **The limit is 180 a minute and 20,000 a day, and the address is blocked for
  exceeding it.**
- So requests are 400 ms apart, and a poll asks only stations whose last hour is still missing. After the 20th
  minute, and for silent stations, only every 10 minutes (`Turns` in `lhmt.rs`). This is usually 6,000–7,000
  requests a day, at most 17,500.
- Three failures in a row, or 429, end the round. When the past is collected, up to two stations that fail
  twice are skipped with a warning.
- The licence is CC BY-SA 4.0: derived data has to be passed on under the same terms.

## `hungaromet` (Hungary)

A file every 10 minutes with the last period and corrections of the last day. −999 is a missing value. The
terms allow use without changes, and ask for a remark at sums and means. Precipitation against SYNOP: 283.8 mm
and 283.2.

## `buienradar` (Netherlands)

Stations of KNMI. Time is local. The hour that happens twice in autumn is decided by the current time
(`networks/time.rs`). There is a ready sum of precipitation for an hour. The open data of KNMI itself would be
a better source, but it needs a key.

## `cy-dom` (Cyprus)

One XML file, local time. Wind is taken at 10 m in knots, not at 2 m.

## `chmi` (Czechia)

- One file per station and day, 474 stations. It has a step of 10 minutes, but the files are written **once an
  hour**, at :01–:03. About 30 stations are 40 minutes later still.
- After each issue all files are downloaded (6 requests at a time, about 15 s, 0.5 GB a day), and nothing
  between issues.
- A file is one station, so failed files do not stop the network unless they are more than one in twenty.
- Quality 0 (good) and 5 (not checked, almost all fresh values) are accepted.
- At about 45 stations the value of 23:50 UTC does not make it into the last issue of the day, and the file is
  not written again. It is lost at the source.
- The list has 755 stations, some without automatic equipment. They never have data.
- Precipitation against SYNOP: 14.5 mm and 14.3.

## `ipma` (Portugal)

- **Temperature, humidity and pressure are means over the hour** that ends at the given time. There are no
  values for the moment, so rules work on means there.
- The wind direction has 8 points.
- The answer always has a whole day, and all of it is used: hours of a station that comes back after a break
  would not count as a gap.
