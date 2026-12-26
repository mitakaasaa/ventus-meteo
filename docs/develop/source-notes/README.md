# Notes on the sources

What was learned about each source while it was connected: how it behaves, what it gets wrong, and why the
adapter does what it does. Read the page of a source before you change its adapter. For a list with licences
see [Data sources](../../reference/sources.md), to add a new one see [Add a data source](../add-a-source.md).

| Page | Sources |
|---|---|
| [MSC SWOB](msc-swob.md) | `msc-swob`, Canada |
| [SHMU](shmu.md) | `shmu`, Slovakia |
| [E-SOH](e-soh.md) | `e-soh`, Europe |
| [SYNOP](dwd-synop.md) | `dwd-synop`, Europe |
| [METAR](metar.md) | `metar`, airports of Europe |
| [National networks](national-networks.md) | the 20 sources that share the code in `networks/` |
| [WIS 2.0](wis2.md) | `wis2`, Austria and Serbia |

All measurements were made in December 2026, unless a page says otherwise. Sources change without notice, so
check a number again before you rely on it.

## How sources were chosen

In this order: freshness (step and delay), quality, request limits, coverage. Two more rules:

- **The whole network in one request or file.** Then the cost does not depend on the number of stations.
- **Measurements, not forecasts.** Forecast services are not connected.

Every European country is covered by at least one source. Where a country has no open data of its own, its
stations come from the international exchange (`dwd-synop`, `metar`, `e-soh`).

## Rules for all sources

- **A poll without a single row in its window is an error** (`ProviderError::NoData`), except for `msc-swob`.
  The source has stopped, and the gap will be collected later. If this counted as success, the gap would be
  forgotten. There is a limit to this: while the source is down, its archive answers with nothing, and that
  period counts as collected. What the source publishes afterwards, later than the poll window, is found only
  at the next start of the service.
- **Stations without coordinates are not accepted.** The list of stations is written to the database before
  collecting starts. If the source does not give it within 20 seconds, the start does not wait.
- **One place can be several stations.** Most stations of `e-soh` are also in `dwd-synop`, and an airport is
  in both `dwd-synop` and `metar`. They are not merged, see
  [decision 0008](../../decisions/0008-stations-are-not-merged.md).
- **Values that cannot be right are dropped**, the rest of the report stays. Dropped values are counted in the
  log line `poll done`.
- **Measurements more than 5 minutes in the future are not accepted** (an hour for `wis2`). They are not
  remembered either, so a later poll can still accept them when their time has come.

## Values that sources have and the service does not collect

Wind gusts, sunshine and radiation, snow depth, soil temperature and humidity, temperature at the ground,
clouds. A new metric is a new column in `observation`, and the hourly and daily aggregates have to be created
again. Gusts would be the most useful.

## Where to look next

- Other centres of WIS 2.0: add a `centre-id` to `WEATHERD_WIS2_CENTRES`.
- The MQTT stream of E-SOH instead of polling, and AMQP of Environment Canada (`dd.weather.gc.ca`).
- Météo-France DPObs: every 6 minutes, needs a key.
- METAR of the rest of the world: it is already in the file that the service downloads.
