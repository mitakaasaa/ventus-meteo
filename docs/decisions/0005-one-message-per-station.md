# 0005: One retained message per station

- Status: accepted. Replaces a topic per metric
- Date: 2026-12-20

## Context

At first each metric had a topic, `weather/{station}/{metric}`. With 30,000 stations this was 267,000 retained
messages and 30,000 messages a minute. The number of messages, not their size, was what made reconnecting
slow.

## Decision

- `weather/{station}` has the last known value of every metric, each with its own time.
- It is sent with **QoS 0**. With QoS 1 the broker would collect old values for clients that are offline, and
  at their return its full queue would drop the fresh ones. The service itself makes up for lost messages
  after a reconnect.
- `alerts/{station}/{rule}` is sent with QoS 1 and is retained: whoever has missed an event still sees whether
  the rule is active.

## Alternatives

- A topic per metric: a client can choose, but there are about eight times more messages.
- The last report as a whole, as in `/v1/current`: hourly pressure would disappear with the next one-minute
  report.
- One message for all rules of a station: an empty message means "this rule is not checked here any more", and
  that would be lost.

## Consequences

- 4,000 messages a minute instead of 30,000, and a quarter less memory in the broker.
- Who needs one metric receives all of them.
- `weather/...` and `/v1/current` differ: the first has the last known value of each metric, the second one
  report.
