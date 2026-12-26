# 0004: Mosquitto for live data, REST for the past

- Status: accepted
- Date: 2026-12-06, the limits on 2026-12-10

## Context

Clients want values and events without asking all the time. They also lose their connection, and want to know
what they have missed.

## Decision

MQTT with Mosquitto as the broker. The broker answers one question: **what is it like now?** It has the
current state (retained) and live events. Everything about the past is in the database and comes over REST:
`/v1/history` and `/v1/events` with a cursor.

An event has the same `id` in both, so a client can continue over REST from the last event it has handled.

## Alternatives

- NATS Core: does not keep messages. A new subscriber would wait for the next measurement, for some stations
  an hour.
- Relying on the broker to keep everything for clients that are offline: its queue is limited, and when it is
  full Mosquitto drops the new messages.

## Consequences

- Any MQTT client works.
- A client that must not miss an event needs both MQTT and REST.
- Up to about 30,000 stations the broker is not the limit. Beyond that, compare it with one that uses several
  cores (EMQX, NanoMQ).
