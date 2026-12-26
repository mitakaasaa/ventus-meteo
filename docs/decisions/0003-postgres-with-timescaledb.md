# 0003: Postgres with TimescaleDB for history

- Status: accepted
- Date: 2026-12-06

## Context

Measurements are a stream of rows by time. They have to be stored in batches, summarised by hour and day, and
deleted when old. Rules, users and events are ordinary tables with constraints and transactions.

## Decision

One Postgres database with the TimescaleDB extension. An observation is one row with a column for each metric.
Rows are kept for 30 days, hourly and daily values forever.

## Alternatives

- ClickHouse: faster for analysis of huge tables, but it does not fit frequent corrections of rows, and rules
  and users would still need another database.
- A row for each metric: up to nine times more rows, and a report would have to be put together again for each
  answer.
- Averages in the hourly values: a daily average computed from them would be wrong. They hold sums and counts
  instead.

## Consequences

- One database to back up.
- Deletion, compression and summaries are policies of TimescaleDB, not our code.
- A new metric is a new column, and the hourly and daily values have to be
  [created again](../develop/internals/database.md#create-an-aggregate-again).
