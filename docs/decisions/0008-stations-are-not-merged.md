# 0008: A location is a station, and stations are not merged

- Status: accepted
- Date: 2026-12-07, with several sources since 2026-12-22

## Context

People ask for the weather at a place. The sources have stations. The same physical station is often in
several sources: an airport is in `metar` and `dwd-synop`, and perhaps in a national network.

## Decision

- Data belongs to stations. There is no interpolation between them.
- The same station in two sources is two stations, with different ids: `metar-LZIB` and `synop-11816`. The
  prefix is the source.
- Only measurements are collected, not forecasts. If forecasts come, they get their own table.

## Alternatives

- Merging by coordinates: sources have different delays, steps and rounding, and one may be wrong. The merged
  value would jump between them, and nobody could say where it comes from.
- Values for any coordinates: this is a model, not a measurement.

## Consequences

- Every value has a clear origin and licence.
- A client has to choose a station. Several may be at the same place.
- Ids are in addresses and topics, so their form must not change.
- Two sources for one place make it possible to find broken sensors. This comparison is planned, but does not
  exist yet.
