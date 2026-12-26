# 0002: Current values and windows are in memory

- Status: accepted
- Date: 2026-12-06

## Context

Each measurement has to be compared with rules, some of them over 24 hours. Users ask mostly for current
values. If each of these went to the database, a slow database would stop everything.

## Decision

The processor holds the last values and 25 hours of measurements for each station and metric. Rules and
current values use only this memory. Every batch also goes straight to the database, so the memory is a copy
and never the only place. At the start it is filled from the database.

Merging works in the same way in both places, so they give the same answer.

## Alternatives

- Queries to the database for each check: too slow, and rules would stop together with the database.
- Writing summaries from memory to the database: TimescaleDB already computes them from the same rows.

## Consequences

- The processor never waits for the database.
- Memory grows with the number of stations, about 45 KB for each.
- A rule cannot look back more than 24 hours. A longer window would have to join old data from the database
  with new data from memory. That is possible for minimums, maximums and sums, but not for a median.
- A start takes seconds, because the last day has to be read.
