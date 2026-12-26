# Add a data source

This page adds a national network that returns all its stations in one answer, step by step, with an invented
source `demo`. Most new sources are like that. For the others see [Other kinds of sources](#other-kinds-of-sources).

## Choose the source

Answer these questions first, with links, in the pull request:

- **Licence.** May the data be stored, changed and passed on? If the terms are unclear or forbid commercial use,
  the source has to be [switched off by default](#5-connect-it-to-the-program).
- **One request for all stations?** A request per station costs hundreds of requests per round.
- **Delay.** Ask every minute for a few hours, and note how long after the measurement a value appears. You need this
  number in step 1.
- **Request limits** and whether there is an **archive** to collect missed data from.
- **Meaning of the values**: units, time zone, how a missing value looks, whether wind is an average over 10 minutes,
  and whether precipitation is over 10 minutes or an hour, and which end of the period the time marks.
- **Coordinates** of all stations. Stations without them are not accepted.

## 1. Name it in `core`

Add a variant to `Source` in `crates/core/src/observation.rs`, with its name in `#[serde(rename = "demo")]`, and
**add it to `Source::ALL`** (and to the length of that array).

> Neither the compiler nor the tests notice a source that is missing in `ALL`. You find out at the start:
> `unknown source "demo"`.

Then run `cargo check -p ventus-core`. The compiler lists the places that need an answer:

| Place | What to give |
|---|---|
| `as_str` | the name, the same as in `serde` |
| `station_prefix` | how station ids begin. No hyphen, and not the beginning of another prefix. **It can never be changed**: ids are in addresses and MQTT topics |
| `max_delay` | margin for a late station. The comment there has the formula |
| `stale_after` | after how long without data the whole source counts as down |
| `Source::attribution` in `attribution.rs` | whose data it is, the licence, and the text to show, word for word as the terms ask |

## 2. Write the adapter

Create `crates/collector/src/networks/demo.rs`:

```rust
//! Demo network: the latest values of all stations in one JSON file, `https://example.org/`.

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source};

use super::readings::Station;
use super::{Http, Readings};
use crate::ProviderError;

const FILE: &str = "latest.json";

#[derive(Deserialize)]
struct Response<'a> {
    #[serde(borrow)]
    stations: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Record {
    code: String,
    name: String,
    lat: f64,
    lon: f64,
    elevation: Option<f64>,
    time: DateTime<Utc>,
    temperature: Option<f64>,
    wind_speed: Option<f64>,
    rain_10min: Option<f64>,
}

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    parse(&http.get(http.url(FILE)?).await?)
}

pub fn parse(json: &[u8]) -> Result<Readings, ProviderError> {
    let response: Response = serde_json::from_slice(json)?;
    let mut readings = Readings::new(Source::Demo);
    for record in response.stations {
        // One by one: an invalid record must not spoil the others.
        let Ok(record) = serde_json::from_str::<Record>(record.get()) else {
            readings.malformed += 1;
            continue;
        };
        let station = Station {
            code: &record.code,
            name: &record.name,
            lat: record.lat,
            lon: record.lon,
            elevation: record.elevation,
            wmo: None,
        };
        let Some(station) = readings.station(&station) else {
            continue;
        };
        if let Some(value) = record.temperature {
            readings.set(&station, record.time, Metric::Temperature, value, "°C");
        }
        if let Some(value) = record.wind_speed {
            readings.set(&station, record.time, Metric::WindSpeed, value, "km/h");
        }
        if let Some(mm) = record.rain_10min {
            readings.rain(&station, record.time, mm);
        }
    }
    Ok(readings)
}
```

`Readings` does the common work, so leave it to them:

- `station` checks the code and the coordinates and builds the id;
- `set` converts the unit you name (the list is in `crates/core/src/units.rs`) and drops impossible values;
- `rain` takes precipitation over 10 minutes. The sum for an hour appears when all six parts are there. If the source has
  a sum for the last hour, use `set` with `Metric::Precipitation1h`;
- the dew point is calculated if the source has none;
- measurements from the future and repeated ones are dropped later.

What the adapter has to do itself: turn local time into UTC (`networks/time.rs`), recognise the marks for missing values,
and take only values that the source has not marked as wrong. **Do not guess**: a value with an unknown unit or meaning
is worse than none.

## 3. Register it

In `crates/collector/src/networks/mod.rs` add by hand:

- `mod demo;`
- `pub use super::demo::parse as demo;` in the module `parse`, for tests;
- a line in `profile`: the address, the window in minutes and the pause between requests in seconds. The window has to be
  longer than the delay, and for an hourly source at least 120;
- a variant of `Feed`, and its line in `Feed::new`.

`cargo check -p ventus-collector` then asks for the rest:

| Method of `Feed` | What to give |
|---|---|
| `stations` | `Ok(None)` if coordinates come with the data, otherwise a request for the list. Then use `Readings::listed` instead of `station` |
| `read` | the call of your `read` |
| `fetch_span` | how much of the archive to ask for at once, `None` without an archive |
| `archive_depth` | how far back the archive goes, zero without one |
| `step` | how often stations report |

A source with an archive gets the period in `read` and has to return everything in it, from the first minute to the last.

## 4. Test it

Save a real answer in `crates/collector/tests/fixtures/networks/`, cut down to a few stations: an ordinary one, one with
missing values, one with a wrong record. If the terms of the source are unclear, keep the form of the answer but invent the
stations and the values. Add a test to `crates/collector/tests/networks.rs`:

```rust
#[test]
fn demo() {
    let json = br#"{"stations":[
        {"code":"1001","name":"Airport","lat":50.0,"lon":14.0,"elevation":380,"time":"2026-12-22T20:00:00Z","temperature":4.5,"wind_speed":18.0,"rain_10min":0.2},
        {"code":"1002"}]}"#;
    let readings = parse::demo(json).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (1, 0));
    let observations = day(readings);
    let airport = at(&observations, "demo-1001", "20:00");
    assert_eq!(airport.temperature, Some(4.5));
    assert_eq!(airport.wind_speed, Some(5.0), "km/h");
    assert_eq!(airport.precipitation_1h, None, "ten minutes are not an hour");
}
```

With a saved file use `include_bytes!("fixtures/networks/demo.json")`.

## 5. Connect it to the program

In `crates/weatherd/src/config.rs` add `Source::Demo` to the list of networks in `from_env`; the compiler points at it. The
settings `WEATHERD_DEMO_BASE_URL`, `WEATHERD_DEMO_WINDOW_SECS` and `WEATHERD_DEMO_INTERVAL_SECS` appear by themselves.

If the terms are not clear, also add it to `OFF_BY_DEFAULT` there.

## 6. Compare with the real world

Run only this source:

```bash
WEATHERD_PROVIDER=demo cargo run -p weatherd
```

- In the log, `poll done` has `rows` close to the number of stations, and `malformed` and `dropped_values` close to 0.
- `/v1/stations?source=demo` shows the stations, on the right places of the map.
- **Compare a day of values with another source**: most stations are also in `dwd-synop` or `metar`. The typical
  difference of temperature and pressure has to be 0. If it is not, try shifting the time by 10 minutes or an hour: a wrong
  time zone or a wrong end of the period is the most common mistake. Compare the sum of precipitation too.

## 7. Finish

- Add the source to [Data sources](../reference/sources.md) and to the tables in [Settings](../reference/settings.md).
- Describe in the pull request what you measured: stations, delay, differences from other sources.
- Run [the checks](set-up.md#checks).

## Other kinds of sources

If the source is not a file or a request for a whole network, implement the trait `Provider` from
`crates/collector/src/lib.rs` yourself. Its comments are the contract. The most important parts:

- `poll` returns only what is new since the last call, and an error if the source answers without any data for the whole
  window. An empty success would hide the gap;
- `fetch` returns everything for a period, no matter what `poll` has returned;
- values are in SI, time is in UTC.

Good examples: `metar` (a file with the latest reports and a separate archive), `shmu` (files by time), `wis2` (a
subscription instead of requests). Add the new type to `ProviderConfig` in `config.rs` and to `AnyProvider` in
`providers.rs`, both in `crates/weatherd/src/`.
