# Performance

What the service can take, what limits it, and what was tried. How to measure:
[Test under load](../load-testing.md). The raw results are in `loadtest-results/`, each folder has a
`README.md`.

All numbers are from one laptop (i5-10210U, 7.6 GB of memory) that also ran the database, the broker and the
load itself. 10 % of the stations report every minute, 40 % every 10 minutes and 50 % every hour. 53 rules for
all stations, the worst case.

## Now

With 30,000 stations:

| | |
|---|---|
| Processor time | 0.5 % of one core over an hour with the full-hour peak, 21 % in the busiest 5 seconds |
| Memory | 1.3 GB, 1.4 GB at the start |
| Delay of `weather/...` | 0.2 s for half of the messages, 0.3 s for 99 %; 1.1 s in the hour peak |
| Start after an hour of downtime | 7–9 s until the state is read, then the catch-up |
| REST, 8 clients without pauses | 1,500–3,700 requests a second |

Processor time and the hour peak were measured on 19 December 2026, before the last changes to memory and
MQTT.

100,000 stations did not fit into this computer. By estimate they need about 4.5 GB.

**Processor time is not a limit anywhere.** What matters is the layout of data in memory, how often the same
rows are read, and the number of messages. This is why C, `unsafe` or a faster JSON library would not help
much.

## What was improved

| Problem | Change | Before → after, 30,000 stations |
|---|---|---|
| A burst of events filled a queue limit, and events were lost | the limit works only while the database or the broker is down | about 120,000 of 160,000 lost after an hour of downtime → 0 |
| The publisher slept 10 ms when the client queue was full | it waits for a signal | `weather/...` 99 %: 5.9 s → 0.3 s |
| The start read the same day three times | one pass, in parallel, without an order | 50 s → 7–9 s |
| A ring of 1,500 minutes for every metric | a list for stations that report rarely | 2.4 GB → 1.3 GB |
| `/v1/current` gave the whole network at once | pages of up to 1,000 stations | 99 % of requests for one station: 59 ms → 4 ms |
| A message per metric | a message per station | 30,200 messages a minute → 4,000 |
| Everything was sent again after each reconnect | the [mark](mqtt-publisher.md#after-a-connection-breaks) | about 740,000 messages → 4,000 |
| A stop during a catch-up took longer than 9 s | what has not been started is dropped and collected again | 9 s and killed → 6.5 s |

## Known limits, left as they are

- In the hour peak and after a restart, values wait for events and states of rules in the queue. After a
  restart with 30,000 stations this is 4–10 s.
- On the first start the database is busy with history, and with 30,000 stations `weather/...` was up to a
  minute late.
- From about 60,000 synthetic stations a piece of the past is larger than the buffer of the writer, and rows
  are lost.
- The broker needs about 1 KB for each retained message, and most of them are states of rules.

These are worth another look if the network grows to tens of thousands of stations.

## Ideas that were rejected

- **Hourly sums in the windows** instead of going through the measurements. A check of a 24-hour window takes
  about 5 µs, and a correction of a value would need the sum again.
- **`f16` in the windows**: loses precision.
- **Several brokers**: clients would have to connect to each one, and the broker is not the limit at 30,000
  stations.
- **Encoding JSON on several cores**: helps only in bursts.
