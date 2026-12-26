# 0006: An event is a change of state

- Status: accepted
- Date: 2026-12-06, the format on 2026-12-09

## Context

"Temperature below zero" is true for thousands of measurements in one night. Users want to hear about it once.
They also may receive a message twice, late, or not at all.

## Decision

- An event is sent when a rule **starts** or **ends**, not for each measurement. Hysteresis, debounce and
  cooldown keep a value near the limit from producing many events.
- The format is CloudEvents 1.0 in JSON.
- The `id` is given when the event is created and never changes. It grows with time. So clients can recognise
  repeats and old events, and `/v1/events` can use it as a cursor.
- An event says why it happened (`reason`): the weather, or an edit of the rule.
- Silence of a station is not an event. The state in `alerts/...` is marked `stale`, because nothing is known
  about the weather.

## Alternatives

- A message for each measurement that meets the condition: each client would have to work out the start and
  the end.
- Ending a rule when a station goes silent: it would claim that the frost is over.

## Consequences

- A rule can stay `active` forever if its station disappears. Clients have to look at `stale`.
- The last event of each pair of station and rule can never be deleted: the state is restored from it.
