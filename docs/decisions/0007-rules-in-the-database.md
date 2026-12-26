# 0007: Rules are rows in the database

- Status: accepted
- Date: 2026-12-12

## Context

Rules are changed by an administrator and by users while the service runs. New kinds of rules will come. A
wrong edit must not send false events to thousands of stations.

## Decision

- A rule is a row in `rule`. Its definition is JSON, and its form is described by a type in the code
  (`RuleSpec`).
- The database says what is wanted, the rule engine what is in use. Once a minute they are compared. If
  something fails, the next comparison repairs it.
- **An edit does not reset states.** Each active state is compared with the new condition and ends only if it
  no longer holds.
- `metric`, `aggregate` and `direction` of a used rule cannot be changed, and an `id` is never used again.
  Otherwise one id would stand for two different rules in the history.
- A broken definition stops the rule, but its states stay.

## Alternatives

- A column for each field: a migration for every new kind of rule.
- Ending all states at each edit: a small change of the hysteresis would tell everybody that the frost is
  over.

## Consequences

- An edit works within a minute, over REST usually within 2 seconds.
- The database cannot check all of the JSON. A mistake made in `psql` is found when the rule is read, and is
  in the log.
- A rule can only be marked as deleted.
