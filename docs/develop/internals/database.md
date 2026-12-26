# Database

Tables, writing and reading. Code: `crates/storage/`, structure: `migrations/`. The list of tables is in
[Architecture](../architecture.md#data).

## Observations

One row is a station, a time and a source, with a column for each metric. If the same row comes again,
`COALESCE` merges it: a new value wins, a missing one erases nothing. The memory of the processor does the
same, so both give the same answer.

`observation` has a chunk per day, is compressed after 7 days and deleted after 30. **Do not compress earlier
than the depth of the catch-up** (7 days): finding gaps in compressed chunks is several times slower. The test
`policies_match_the_backfill_depth` guards this.

## Writing

`crates/storage/src/writer.rs` describes the policy in detail. In short:

- rows are written together, every 5 seconds or 5,000 rows, with `UNNEST`;
- events are written at once and before the rows;
- while the database is down, up to 200,000 rows wait in memory, and the oldest are dropped first;
- a row that the database will never accept is found by halving and dropped. Otherwise it would stop all
  writing;
- a foreign lock is waited for 2 seconds, a hung connection 30.

## Hourly and daily values

`observation_1h` is computed by TimescaleDB from the rows, `observation_1d` from the hours. Both are
real-time: what has not been computed yet is added from the rows. Data that arrives late appears at the next
refresh, up to an hour later.

- **They hold sums and counts, not averages.** The mean of a day from the means of its hours would be wrong if
  hours have different numbers of measurements. For the wind direction there are sums of sine and cosine.
- **Precipitation is separate** (`observation_precipitation_1h`), because its hour is `(13:00, 14:00]`: the
  value of 14:00 is the rain from 13:00 to 14:00. Other metrics are moments, and their hour is
  `[13:00, 14:00)`. In TimescaleDB this is done with an offset of one minute, and reading joins both. An hour
  with nothing but precipitation has `samples = 0`.
- **The refresh looks back 8 and 9 days.** Less than the depth of the catch-up would miss late data. More than
  30 days would erase the hours whose rows have been deleted.
- **They are compressed after 10 days**, when no refresh touches them any more. Hourly values shrink to a
  quarter, precipitation to a thirtieth, and reading does not get slower. Change the refresh window and this
  number together; the test `policies_match_the_backfill_depth` guards it.
- **Chunks of the daily values are 90 days**, those of the hourly ones 10. Compression groups rows by station,
  and a station has only 10 daily rows in 10 days: such small groups took five times more space than without
  compression.

### Create an aggregate again

A column cannot be removed from an aggregate, so changing one means creating it again. **Everything older than
the rows, 30 days, is lost.** Follow the migrations `20261218000000` to `20261218000003`:

1. In one migration, remove the policies of **all** aggregates of `observation`, drop the aggregate and those
   built on it, and create them `WITH NO DATA`. While the migration is not committed, the scheduler of
   TimescaleDB starts refreshes again, and dropping collides with them. That is why the block has a retry.
2. Refresh in separate migrations with `-- no-transaction`, one `CALL refresh_continuous_aggregate` in each,
   hours before days.
3. Put all policies back in the last migration. Without a policy the values disappear after 30 days, together
   with the rows.
4. Put compression and the size of the chunks back too: they are gone with the old aggregate. Copy them from
   `20261226000000_compress_aggregates.sql`.

## Events

`event` has a row for each transition. It is an ordinary table, since its key is only the `id`.

- `id` is a UUIDv7 given by the rule engine. It is the same in MQTT, in the database and over REST, and its
  order is the order of creation. `/v1/events` uses it as a cursor.
- Events are kept for 90 days, **but the last one of each pair of station and rule is never deleted**: the
  state of the rule is restored from it. Without it a frost that lasts longer than that would start again
  after a restart. This condition cannot be written as a policy of TimescaleDB, so a task of the service does
  it once a day, in small pieces.
- There is no foreign key to `station`: events must be saved even if a batch of rows was lost.
- Changes of rules are in the same queue as events. If newer events were written first, somebody reading
  `/v1/events` would move the cursor past the closing events and never see them.

## Reading at the start

Windows, last values, intervals and states of rules are read in **one pass** over 25 hours
(`crates/weatherd/src/restore.rs`), in parts by station, 8 at a time, in a pool that is closed afterwards.

- The rows have no order on purpose. With `ORDER BY` Postgres took a separate page for almost every row, which
  was 12 times slower.
- 30,000 stations (6.7 million rows) take 7–9 s. Three separate reads took 50.
- An error here is fatal. Without the states the engine would start all active rules again.

`covered_minutes` has an `ORDER BY` before `LIMIT 1` for a reason: without it Postgres sometimes chose a plan
that took 7 minutes instead of 50 ms.

## State of stations

Only the monitor writes these tables. An hour in `station_health_1h` is the hour in which data was
**received**, and there is a row only if a delay was measured. So the number of its rows does not say how
available a station was. Completeness is not stored either: it comes from `samples` in `observation_1h`.

`station_health_1d` is refreshed 80 days back. It must stay below the 90 days for which the hours are kept, or
the refresh would erase days.

## Users and rules

- A hyphen in the `id` of a rule separates the owner from the rest: `alice-gale`. Built-in rules have none.
  The privacy of events depends on this, as `event` has only the `id`. A constraint in the table `rule` guards
  it.
- Only the SHA-256 of an API key is stored. A slow hash protects weak passwords, and a key has 256 random
  bits.
- `CHECK` constraints and triggers on `rule` refuse changes that the engine does not allow, also by hand in
  `psql`.
