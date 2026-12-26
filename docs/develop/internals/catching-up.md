# How missed data is collected

What happens after the service, the network or a source was down. Code: `crates/collector/src/runner.rs` (the
loop) and `backlog.rs` (gaps). The kinds of batches are in [Architecture](../architecture.md#after-a-stop),
the reason for the order in [decision 0009](../../decisions/0009-catch-up-before-live-data.md).

## Order

1. **Fresh values** (`Preview`): the last minutes of the source, right after the start and about once a minute
   until live data begins. Only for current values and `weather/...`. They are not written to the database:
   after a crash the next start would see fresh data and think that nothing is missing.
2. **Reports that came late** for the time before the stop (`Provider::fetch_late`, only `msc-swob`).
3. **The last 25 hours** (`CatchUp`), from old to new, before live data. Rules are checked, and events have
   their real time.
4. **Live data.**
5. **Everything older, and gaps that could not be filled** (`History`), in the background between polls, from
   new to old. No rules, no events.

Current values never wait. What waits are events, `alerts/...` and history: about 3–5 seconds for every 20
minutes of a stop (Canada). `/healthz` shows `catching_up`.

**First start** (nothing in the database for this source): live data begins at once, and all the past goes to
the background. There are no states of rules to continue.

## What counts as a gap

A minute without a single row of the source, found by looking at the data itself (`Storage::covered_minutes`).
There is no separate table. Every gap starts 10 minutes earlier than the data ended, because late reports of
the last minutes had not arrived yet.

If only some rows of a minute are missing, nobody notices.

Each source has its own gaps, order and patience. The rows it brings go through common channels.

## When the archive does not answer

- **The whole source is down**: wait and retry. The order stays.
- **Polls work, the archive does not**: live data waits for at most 10 minutes over the whole catch-up
  (`CATCH_UP_PATIENCE`). Then rules go on with live data, the rest moves to the background, and there are no
  events for that time (warning in the log).
- **One piece fails and its neighbours do not**: after three failures it is halved, down to a minute. Before a
  minute is skipped, the next one is tried. If that one fails too, the archive is down and nothing is skipped.
  So a report that the source cannot deliver costs one minute, not the whole catch-up.
- **In the background** the same halving works without waiting. After five refused minutes in a row the period
  is put aside as a whole, and tried again after 2 minutes, then less and less often, down to once an hour.

## When the database does not keep up

The writer tells the collector its state:

- `Failing`: the past is not requested. In the buffer of the writer it would push out live data. A short gap
  that needs one request is the exception: it is almost the same data as the live one, and stopping all rules
  for it would cost more.
- `Busy`: the next piece waits.

## MQTT during a catch-up

`weather/...` and `alerts/...` are about now, so the old values are collected and only the result is sent,
with the first live batch. If the catch-up pauses for a minute, the states of rules are sent anyway, since
otherwise `stale` would not go out.

**Events: only the last one of each pair of station and rule goes to MQTT.** All of them are in the database
and in `/v1/events`. They go out every 30 seconds: if the service crashed during a long catch-up, those
already in the database would never be sent, because the next start continues from them.

## Accepted limits

- Missed data is checked by the rules **as they are now**. A rule that was changed during the stop may give an
  event earlier than its change.
- Pieces that stay refused are given up when they are older than the depth of the catch-up, 7 days.
- A source that was silent itself is asked again about the same minutes at every start. This is cheap.

## Measurements

Canada only, on a laptop: the first start had live data after 3 s and 7 days (4 million rows) after 26 min.
After 12 hours of downtime live data began after 100 s. Transitions computed again by a separate script agreed
in all cases.
