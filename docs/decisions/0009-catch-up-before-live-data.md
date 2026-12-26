# 0009: Missed data goes through the rules before live data

- Status: accepted
- Date: 2026-12-14

## Context

After a stop, data for the time in between is in the archives of the sources. The rule engine does not go
back: it ignores measurements older than those it has checked. If live data came first, all starts and ends
during the stop would be lost.

## Decision

The last 25 hours are collected from old to new, **before** live data. Current values do not wait: they are
requested separately and shown at once, without rules. Everything older goes to the history in the background,
without events.

MQTT gets only the last event of each pair of station and rule. All of them are in `/v1/events`.

## Alternatives

- Live data first: events are lost, or come in the wrong order.
- Letting the engine go back in time: events that have been sent would have to be taken back.
- Waiting for the archive without a limit: if it is down, rules would stand still. After 10 minutes they
  continue with live data.

## Consequences

- After a stop the events are the same as without it, with their real times. They come later: 12 hours of
  Canada took 100 seconds.
- During this time `alerts/...` shows the old state with `stale: true`.
- Events older than 25 hours are never created.
- Details: [How missed data is collected](../develop/internals/catching-up.md).
