# METAR of Europe

NOAA Aviation Weather Center, `https://aviationweather.gov/data/api/`. No key. **The limit is 100 requests a
minute, and those who exceed it are blocked.** Code: `crates/collector/src/metar/`.

About 840 airports, every 30 minutes, some every hour, more often in bad weather. Typical delay 2–6 minutes.

## Requests

- A poll is one file for the whole world, `metars.cache.csv.gz` (0.3 MB). It has only the **latest** report of
  a station. The file itself is compressed, not the HTTP answer.
- So after a break of more than 5 minutes between polls the reports that were replaced in the file are taken
  from the archive (`Metar::missed`). If the archive does not answer, live reports do not wait for it, and the
  next poll tries again, up to 3 hours back.
- Two reports of a station between two polls (120 s): the first one is lost.
- The archive answers with at most 400 reports. An hour of the network is asked for in groups of 130 airports,
  with a pause of 0.8 s, about 10 requests. A full answer is split in halves.
  - It is asked for all 1,265 airports of the list, not only for those in the file. Otherwise airports that
    are closed for the night would be missing.
  - `date` has to be in ISO 8601. A request by `bbox` with a date is answered with 504, one by `ids` works.
  - One answer in twenty is 502 or 504, so a request is tried up to three times.
  - It keeps a month, but the service does not go further back than 3 days: the provider asks to be careful.
    An hour takes about a minute, a day up to half an hour.

## Values

- They are read from the text of the report. The columns of the file have visibility in miles and rounded
  knots.
- Temperature and dew point are whole degrees. Humidity is not computed from them: the error would be up to 10
  %.
- Visibility of 10 km means "10 or more". There is no precipitation.
- **Pressure**: a METAR has only QNH. This is not the pressure at sea level, because it is reduced with a
  standard atmosphere and not with the real temperature. The pressure at the airport is computed from it, and
  that is exact. QNH is rounded down, so the values are 0.65 hPa below SYNOP of the same airports.
- Temperature against SYNOP at 15 airports: median 0.

Europe is chosen by the beginning of the ICAO code and a rectangle: EGYP is on the Falkland Islands and LFVP
on Saint-Pierre.
