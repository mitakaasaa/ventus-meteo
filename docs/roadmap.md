# Roadmap

What is planned. Everything that is not listed here and is described in the [documentation](README.md) already
works.

## Before the first release

- **Comparison of sources** with each other and of stations with their neighbours. It should find sensors that
  are wrong by a constant amount, which the [monitor](develop/internals/station-monitor.md) cannot see. Known
  example: `dhmz-zavizan`.

## Terms of the sources

These sources are [off by default](decisions/0012-unclear-terms-are-off.md) until somebody has asked:

| Source | Question |
|---|---|
| `cy-dom` | No terms were found. May the data be stored, computed with and passed on? Ask the Department of Meteorology. |
| `chmi` | CC BY 4.0 is known only from others. The portal itself names no licence. |
| `hungaromet` | [The terms](https://odp.met.hu/ODP_General_Term_of_Use.pdf) want consent for changes, but list sums and means as examples that only need a remark. Is consent needed for hourly precipitation, dew point and daily values? Ask `service@met.hu`. |
| `ipma` | [Non-commercial only](https://api.ipma.pt/), and they ask to be told about the use, at `webmaster@ipma.pt`. |
| `buienradar` | [Non-commercial only](https://www.buienradar.nl/overbuienradar/gratis-weerdata), permission for mobile apps. The open data of KNMI would replace it, but needs a key. |

`lhmt` is on, under CC BY-SA 4.0. What this means for values computed from it, and for those who use them, has
to be decided.

## Later

- More [metrics](develop/source-notes/README.md#values-that-sources-have-and-the-service-does-not-collect),
  wind gusts first.
- More [sources](develop/source-notes/README.md#where-to-look-next).
