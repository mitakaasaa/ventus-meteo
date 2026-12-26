# 0011: The monitor only observes

- Status: accepted
- Date: 2026-12-24

## Context

Sensors break: a temperature that stays at 0 °C for days, wind of 50 m/s in calm weather. The service can
notice some of this. Should it hide such values?

## Decision

No. A separate task, `ventus-monitor`, marks stations and sensors in `/v1/stations`. Values stay as they are,
and rules use them. The client decides.

The limits are strict: a false mark is worse than a missing one.

## Alternatives

- Dropping suspicious values: a real hurricane or a rare frost looks like a fault, and exactly these matter
  most.
- Checking inside the rule engine: a mistake in the monitor could then stop alarms.

## Consequences

- A broken sensor can start a rule. Two stations in Italy did so with `strong_wind`.
- A failure of the monitor does not touch values and rules.
- The monitor and the engine share the code that decides when a station is silent, so they agree with each
  other.
