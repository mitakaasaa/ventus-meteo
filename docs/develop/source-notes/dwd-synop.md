# SYNOP of Europe from DWD

`https://opendata.dwd.de/weather/weather_reports/synoptic/`: reports that weather services exchange through
the network of the WMO, published by the German weather service. No key. Code:
`crates/collector/src/dwd_synop/` and `crates/collector/src/bufr/`.

About 3,200 European stations a day. About 1,000 German ones report every 10 minutes, most others every hour,
some countries (Ukraine, Romania, Italy, Russia) every 3–6 hours. It is used for countries that have no open
interface of their own, or a worse one.

## Files

- A file about every 5 minutes with everything mixed: `international/` is the whole world, `germany/` the
  German stations. They are kept for a day.
- 97 % of European reports come within half an hour, a few after an hour and a half. That is why the window is
  90 minutes.
- Observations are built again from all files of the window at each poll (the files are cached). So the parts
  and corrections of one report are merged.
- Some reports are published before their time: the one for 18:00 at 17:50. They wait in the cache. Their
  `fetched_at` is earlier than `observed_at`.

## Two formats

- **BUFR** is read by our own decoder. The crate `tinybufr` cannot read compressed messages and some
  operators, and ecCodes is written in C.
  - The tables of the WMO are built in. The width of an element depends on the version of the tables: Russia,
    Belarus and Kazakhstan use version 13 (`b_old.csv`). Update them with
    `crates/collector/src/bufr/tables/generate.py`.
  - Of the local elements only those of DWD are known.
  - Checked against ecCodes: 3,676 messages, 4.5 million values, no difference.
- **Text (FM 12)** is the only format of Bulgaria and Moldova, and adds stations in Turkey, Greece, North
  Macedonia, Albania and Montenegro. If a report comes in both, BUFR is used. 1,522 reports in both formats
  agreed.

## Values

- Visibility with the code `90` ("less than 50 m") in text is not used: Azerbaijan and Georgia send it instead
  of 99, and the same reports in BUFR say 50 km.
- Temperature, dew point and humidity only from sensors at 1–3 m. Wind over 10 minutes. Precipitation for an
  hour, or the sum of six 10-minute values (Germany). Sums for 3, 6 and 12 hours are not used.
- There are no quality flags.

## Stations

`stations.csv` has 3,725 stations with a WMO number from the register OSCAR, because text reports have no
coordinates. For 6 of 2,042 the register is more than 5 km away from the place in the report. Stations that
are not in the register keep the place from the report.

Stations without a WMO number have a WIGOS id: `synop-0-276-3-…` is the own network of DWD, 813 stations with
a code instead of a name. Almost all of them measure precipitation, about 285 temperature.

Europe is chosen by the blocks of WMO numbers, and by a rectangle for stations without a number.
