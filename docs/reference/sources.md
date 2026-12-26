# Data sources

Where the measurements come from. The `source` of a value is one of the names in this table, and the
id of a station starts with its prefix.

"Step" is how often a station usually reports. "Delay" is roughly how long after the measurement the
value reaches the service. Both were measured in December 2026 and can change.

| `source` | Prefix | Coverage | Step | Delay | Licence |
|---|---|---|---|---|---|
| `msc-swob` | `msc-` | Canada | 1 min, some stations 1 h | 1–5 min | [Data Server End-use Licence](https://github.com/ECCC-MSC/open-data/blob/master/docs/licence/readme_en.md) |
| `shmu` | `shmu-` | Slovakia | 1 min | 6–15 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `e-soh` | `esoh-` | Europe, EUMETNET | 10 min, some stations 1 h | 5–35 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `dwd-synop` | `synop-` | Europe, SYNOP reports | 1 h, Germany 10 min, some countries 3–6 h | up to 30 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `metar` | `metar-` | Europe, airports | 30 min | 2–6 min | [Public domain](https://www.weather.gov/disclaimer) |
| `dmi` | `dmi-` | Denmark, Faroe Islands, Greenland | 10 min | 1–20 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `fmi` | `fmi-` | Finland | 10 min | 2–4 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `imo` | `imo-` | Iceland | 10 min | 3–10 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `meteoswiss` | `meteoswiss-` | Switzerland | 10 min | 11 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `imgw` | `imgw-` | Poland | 10 min, temperature 20 min | 16–19 min | [Terms of IMGW-PIB](https://danepubliczne.imgw.pl/pl/regulations) |
| `arso` | `arso-` | Slovenia | 10 min | 11–18 min | [Terms of ARSO](https://meteo.arso.gov.si/uploads/meteo/help/en/notice.html) |
| `ilmateenistus` | `ilmateenistus-` | Estonia | 10 min, some stations 1 h | 1–9 min | [Terms, link required](https://www.ilmateenistus.ee/teenused/ilmainfo/eesti-vaatlusandmed-xml/) |
| `meteohub` | `meteohub-` | Italy, regional and amateur networks | 1–15 min, amateur 1 h | 30–70 min | [CC BY 4.0 or compatible](https://meteohub.agenziaitaliameteo.it/app/license) |
| `rmi` | `rmi-` | Belgium | 10 min | 4–8 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `geosphere` | `geosphere-` | Austria | 10 min | 2–14 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `smhi` | `smhi-` | Sweden | 1 h | 22 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `meteoromania` | `meteoromania-` | Romania | 1 h | 1–3 min | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| `dhmz` | `dhmz-` | Croatia | 1 h | 8–37 min | [Open Licence of Croatia](https://meteo.hr/proizvodi.php?section=podaci&param=xml_korisnici) |
| `lvgmc` | `lvgmc-` | Latvia | 1 h | 17 min | [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/) |
| `lhmt` | `lhmt-` | Lithuania | 1 h | 8–11 min | [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/) |
| `wis2` | `wis2-` | Austria and Serbia, WMO WIS 2.0 | 1 h | not measured | [WMO core data](https://wmo.int/wmo-unified-data-policy) |

## Switched off by default

The terms of these sources are unclear or forbid commercial use. The administrator can switch them on
and is then responsible for following the terms.

| `source` | Prefix | Coverage | Step | Delay | Terms |
|---|---|---|---|---|---|
| `buienradar` | `buienradar-` | Netherlands | 10 min | 6–12 min | [Attribution, non-commercial only](https://www.buienradar.nl/overbuienradar/gratis-weerdata) |
| `ipma` | `ipma-` | Portugal | 1 h | 36 min | [Attribution, non-commercial only](https://api.ipma.pt/) |
| `hungaromet` | `hungaromet-` | Hungary | 10 min | 8 min | [Changes need consent](https://odp.met.hu/ODP_General_Term_of_Use.pdf) |
| `chmi` | `chmi-` | Czechia | 10 min, published once an hour | 11–70 min | not stated |
| `cy-dom` | `cydom-` | Cyprus | 10 min | 6 min | not stated |

These countries still have stations in `dwd-synop`, `metar` and `e-soh`, but fewer, and most of them
report less often.

## Which text to show

`GET /v1/sources` returns the exact text for every source that is in use. See
[Credit the data sources](../guide/credit-the-sources.md).

## What the service changes

- All values are converted to the same units.
- Where a source does not give precipitation for the last hour, it is added up from shorter periods.
- Where a source does not give the dew point, it is calculated from temperature and humidity.
- `shmu`: wind is averaged over 2 minutes from one-minute values.
- `metar`: pressure at the station is calculated from QNH. Temperature is in whole degrees, and a
  visibility of 10,000 m means "10 km or more".
- Impossible values, and values that the source itself marks as wrong, are dropped.

## Things to know

- **One place can have several stations.** An airport can be in its national network, in `dwd-synop`,
  in `e-soh` and in `metar`. The values can differ a little.
- **`ipma`**: temperature, humidity and pressure are means over the hour that ends at `observed_at`.
- **`rmi`**: temperature, humidity and wind are means over 10 minutes.
- **`meteohub`** includes stations of amateurs. Their ids start with `meteohub-mnw-`.
- Stations of `ilmateenistus`, `meteoromania` and `dhmz` are identified by name, and of `meteohub` by
  coordinates. If a station is renamed or moved, it gets a new id.
