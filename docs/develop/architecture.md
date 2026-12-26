# Architecture

## Overview

ventus-meteo is one program, `weatherd`. Inside it tasks run side by side and pass data through channels.
The database (Postgres with TimescaleDB) and the MQTT broker (Mosquitto) are separate and ready-made.

```mermaid
flowchart LR
  S[(Sources)] --> C[collector<br/>one task per source]
  C -->|batches| P[processor<br/>values, windows, rules]
  C -->|old data| W[storage writer]
  P --> W --> DB[(Postgres<br/>TimescaleDB)]
  P --> E[MQTT publisher] --> B[(Mosquitto)]
  P --> M[station monitor] --> DB
  DB -->|rules, once a minute| R[rule reloader] --> P
  A[REST API] -->|current values| P
  A -->|state of stations| M
  A -->|history, events, rules| DB
```

Three ideas explain most of the code:

- **What is needed now is in memory.** The processor holds the last values and 25 hours of measurements.
  Current values and rules never wait for the database.
- **The database is the truth about the past.** Everything in memory is restored from it at the start.
- **One owner for each state.** A task owns its data, and others ask it through a channel. There are no
  shared locks. A slow database or broker cannot stop the processor.

## Components

| Crate | Does | Start reading at |
|---|---|---|
| `core` | types that everybody shares: stations, observations, metrics, rules, events, units. No input or output | `src/observation.rs`, `src/rule.rs` |
| `collector` | asks the sources, converts to SI and UTC, collects what was missed | `src/lib.rs` (`Provider`), `src/runner.rs` |
| `processor` | last values, minute windows, rules | `src/lib.rs`, `src/rules.rs` |
| `storage` | all SQL: writing in batches, history, rules, keys | `src/lib.rs`, `src/writer.rs` |
| `events` | MQTT: the format of messages, the queue, the connection | `src/message.rs`, `src/outbox.rs` |
| `monitor` | outages, delays and sensor faults. Only watches: it changes neither rules nor values | `src/state.rs` |
| `api` | REST and its OpenAPI description | `src/lib.rs` |
| `weatherd` | the program: settings, start, stop, commands of the administrator | `src/main.rs`, `src/config.rs` |
| `loadtest` | the program for [load tests](load-testing.md) | `src/main.rs` |

`core` depends on no other crate, and `collector` and `events` only on `core`. In `Cargo.toml` the names have a
prefix: `ventus-core`.

## Main flows

### A measurement

1. A task of `collector` asks its source on a schedule. The adapter of the source parses the answer, checks and
   converts the values, and leaves only what is new.
2. The batch goes to `processor`. It updates the last values and the windows, and checks the rules that use the
   metrics in the batch.
3. The processor hands the same batch to the writer, the publisher and the monitor, and after it the events of the
   rules.
4. The writer collects rows for up to 5 seconds and writes them together. The publisher keeps only the latest state
   of each station until it is sent.

An observation with the same station, time and source can come again. Then the values are merged: a new value wins, a
missing one erases nothing. Memory and database do this in the same way.

### Rules

A rule produces an event only when its state changes. The state of each pair of station and rule is in the processor.
Its last change is in the table `event`, and the state is restored from there after a restart.

Rules live in the table `rule`. Once a minute, and right after a change over REST, the reloader reads them and hands
them to the processor, which closes the states that the new set no longer supports.

### After a stop

The collector finds the minutes without data and asks the archive of the source. The `Origin` of a batch says how it
relates to time, and each part acts on it:

| `Origin` | What it is | Current values | Rules | Database | MQTT |
|---|---|---|---|---|---|
| `Live` | an ordinary poll | yes | yes | yes | at once |
| `CatchUp` | the last 25 hours, from old to new, before live data | yes | yes | yes | the last state and event of each pair |
| `Preview` | fresh values in the meantime | yes | no | no, they come again | values only |
| `History` | older data and gaps, in the background | only if newer | no | yes | only if newer |

The order in `CatchUp` matters: rules do not look at measurements older than those they have already checked.
Data older than 25 hours goes from the collector straight to the writer.

### Start and stop

Start (`serve` in `crates/weatherd/src/main.rs`): settings, database, migrations, reading of the last 25 hours
(`restore.rs`), and only then the tasks. Anything that can fail comes before the tasks, so that a failed start changes
nothing outside the database.

Stop: the collector and the processor stop first, then the writer and the publisher finish what they have. All of it
takes at most 9 seconds, because `docker stop` kills after 10. What was not written is collected after the next start.

If any task ends by itself, the whole program stops with an error, and systemd starts it again.

## When something is slow or down

| Channel | Size | When it is full |
|---|---|---|
| collector → processor | 4 batches | the collector waits |
| collector → writer, old data | 1 batch | the collector asks for no more |
| processor → writer, publisher | 16 each | the message is dropped, `ERROR` in the log |
| processor → monitor | 64 | the batch is missing from the statistics |
| API → processor | 256 questions | the API answers 503 |

The writer and the publisher have their own queues behind these channels, so the channels fill up only when a task hangs.
The writer keeps up to 200,000 rows while the database is down. The publisher keeps the latest state of every station,
and up to 10,000 events while the broker is down.

## Data

| Table | Contents | Kept |
|---|---|---|
| `observation` | one row per station, time and source, a column for each metric | 30 days, compressed after 7 |
| `observation_1h`, `observation_1d` | sums, counts, minimums and maximums, updated by TimescaleDB | forever, compressed after 10 days |
| `observation_precipitation_1h`, `..._1d` | the same for precipitation, where an hour is `(13:00, 14:00]` | forever, compressed after 10 days |
| `station` | names and coordinates | forever |
| `rule`, `event` | rules and the changes of their states | rules forever, events 90 days, the last one of each pair forever |
| `api_user`, `api_key` | users and hashes of keys | forever |
| `station_outage`, `sensor_fault`, `station_health_1h`, `station_health_1d`, `monitor_state` | what the monitor has found | hourly rows 90 days, the rest forever |

Aggregates hold sums and counts instead of averages. This way a daily average can be exact, and the wind direction is
averaged as a direction.

## Read more

- [How the difficult parts work](internals/README.md): rules, catching up, database, MQTT, monitor, performance
- [Notes on the sources](source-notes/README.md): what each source does differently
- [Decisions](../decisions/README.md): why it is built this way

## Constraints

- One copy of the service runs at a time. A second one with the same login would take the MQTT connection away from the
  first.
- Memory grows with the number of stations: about 45 KB for each, mostly the windows of 25 hours.
- A gap is a minute without a single row of a source. If only a part of a minute is lost, nobody notices.
