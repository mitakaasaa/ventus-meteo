# SHMU (Slovakia)

Slovak Hydrometeorological Institute, `https://opendata.shmu.sk/meteorology/climate/now/data/`. No key, no
published limit, files are kept for about 31 days. Code: `crates/collector/src/shmu/`.

About 96 stations, all every minute. A file for the whole network appears every 5 minutes (0.3 MB). A row is 6
minutes late for half of the rows, 9 for 90 %, up to 15.

## Time

- **The column `minuta` is UTC**, although the documentation says local time. This was checked against
  stations of DWD and against sunrise in the radiation data. If more than half of the stations have rows later
  than the publication of the file, the whole file is rejected with an error: should the meaning ever change,
  no data is written with a shift of an hour.
- The names of folders and files are in local time. Therefore files are found by the publication time in the
  listing.
- After a failure of the source rows were up to 70 minutes late. For any period the files published up to 90
  minutes after its end are read; they are cached.

## Failures

A file that fails three times in a row is skipped with a warning, if there is no more than one other like it.
Every request for an hour and a half around it needs the file, so waiting would stop the network. The cost:
about 5 minutes of rows, and the gap is not noticed.

## Stations

The data has no coordinates. They are in `crates/collector/src/shmu/stations.csv` (98 stations): from the map
of SHMU, for `11916` and `11930` from the register OSCAR, for `11963` from a list of 2001. **Station `11919`
has no coordinates anywhere**, so its data is not accepted, and there is a warning at every start.

## Values

Computed from one-minute values: precipitation for an hour (at least 54 of 60 minutes), wind over 2 minutes
(speed as a mean, direction as a vector), dew point. There is no pressure at sea level, no quality flags; 50
stations have pressure and 34 visibility.

Checks: 16,267 rows were computed again from the files by a separate script, without a difference. Temperature
against five stations of DWD: median 0.1 °C, at most 0.4.
