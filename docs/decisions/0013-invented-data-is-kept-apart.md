# 0013: Invented data is never mixed with real data

- Status: accepted
- Date: 2026-12-18

## Context

Load tests need tens of thousands of stations. Asking real sources for them is impossible, so the stations are
invented. If they ever got into a real database or broker, clients could not tell them from real ones.

## Decision

The source `synthetic` is part of the service, and the service refuses to start if:

- the database has stations of the other kind. This is checked before the migrations;
- `WEATHERD_MQTT_CLIENT_ID` is not set for invented data;
- settings `WEATHERD_SYNTHETIC_*` are given together with real sources, which means that somebody forgot
  `WEATHERD_PROVIDER`.

## Consequences

- Load tests need their own database and broker, see [Test under load](../develop/load-testing.md).
- The weather depends only on the seed, the station and the minute. So two versions of the service can be
  compared event by event.
