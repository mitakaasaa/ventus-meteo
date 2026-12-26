# 0012: Sources with unclear terms are off by default

- Status: accepted
- Date: 2026-12-25

## Context

The service stores data, computes from it and passes it on. Not every weather service says that this is
allowed. The project is going to be open source, and others will run it without reading the terms of 26
sources.

## Decision

- A source is on by default only if its terms allow this use, also commercially.
- Five are off: `cy-dom` and `chmi` state no licence, `hungaromet` wants consent for changes, `buienradar` and
  `ipma` forbid commercial use. They can be switched on in `WEATHERD_PROVIDER`.
- `/v1/sources` gives the text that has to be shown for each source.

## Alternatives

- Removing them: the adapters work, and the weather services may still agree.
- Leaving them on with a warning: nobody reads it.

## Consequences

- The Netherlands, Czechia, Hungary, Portugal and Cyprus have fewer stations by default.
- The weather services still have to be asked. When one agrees, remove it from `OFF_BY_DEFAULT` in
  `crates/weatherd/src/config.rs`.
- `lhmt` is on, but under CC BY-SA: what this means for computed values is still open.
