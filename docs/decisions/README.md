# Decisions

Why the project is built the way it is. Each page is one decision: the problem, what was chosen, what was
rejected and what it costs. If you want to change one of these, open an issue first.

The priorities behind all of them, in this order: correct data, convenience for the people who use it, low use
of memory and processor, speed of development.

| | Decision |
|---|---|
| [0001](0001-one-rust-program.md) | One program in Rust |
| [0002](0002-current-state-in-memory.md) | Current values and windows are in memory |
| [0003](0003-postgres-with-timescaledb.md) | Postgres with TimescaleDB for history |
| [0004](0004-mosquitto-for-live-data.md) | Mosquitto for live data, REST for the past |
| [0005](0005-one-message-per-station.md) | One retained message per station |
| [0006](0006-events-are-transitions.md) | An event is a change of state |
| [0007](0007-rules-in-the-database.md) | Rules are rows in the database |
| [0008](0008-stations-are-not-merged.md) | A location is a station, and stations are not merged |
| [0009](0009-catch-up-before-live-data.md) | Missed data goes through the rules before live data |
| [0010](0010-keys-and-private-rules.md) | API keys, and private rules that look as if they did not exist |
| [0011](0011-the-monitor-only-observes.md) | The monitor only observes |
| [0012](0012-unclear-terms-are-off.md) | Sources with unclear terms are off by default |
| [0013](0013-invented-data-is-kept-apart.md) | Invented data is never mixed with real data |
| [0014](0014-current-values-in-pages.md) | Current values of the whole network come in pages |
| [0015](0015-request-limits-in-the-service.md) | The service itself limits requests |
| [0016](0016-deployment-from-github.md) | Deployment from GitHub with a button |

To add one, copy the sections of an existing page and take the next number. A decision that no longer holds
stays here with the status `superseded by NNNN`.
