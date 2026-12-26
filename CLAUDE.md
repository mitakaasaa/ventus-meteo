# CLAUDE.md

ventus-meteo collects measurements of weather stations from open sources, converts them to the same units, and
serves them over REST and MQTT, with events when a rule starts or ends.

**Priorities, in this order:** correct data → convenience for the people who use it → low use of memory and
processor → speed of development.

This file has only rules and links. Explanations are in `docs/`. **Read the page about a part before you
change it**: many odd places in the code are there for a reason that was measured.

| Before you change | Read |
|---|---|
| anything | [Architecture](docs/develop/architecture.md), [Conventions](docs/develop/set-up.md#conventions) |
| rules, windows, `stale` | [How rules work](docs/develop/internals/rules.md) |
| the polling loop, gaps, `Origin` | [How missed data is collected](docs/develop/internals/catching-up.md) |
| tables, migrations, the writer, the start | [Database](docs/develop/internals/database.md) |
| MQTT | [How messages reach the broker](docs/develop/internals/mqtt-publisher.md), [format](docs/reference/mqtt.md) |
| the monitor | [How the station monitor decides](docs/develop/internals/station-monitor.md) |
| a source | [Notes on the sources](docs/develop/source-notes/README.md), [Add a data source](docs/develop/add-a-source.md) |
| anything for speed or memory | [Performance](docs/develop/internals/performance.md), [Test under load](docs/develop/load-testing.md) |

## Do not change without asking

- The [decisions](docs/decisions/README.md): one Rust program, current state in memory, Postgres with
  TimescaleDB, Mosquitto, and the others. No Go or C unless profiling shows that Rust is too slow.
- **Contracts with users**: REST answers (`model.rs` in the modules of `crates/api/src/`), MQTT topics and
  messages (`crates/events/src/message.rs`), the form of station ids and rule ids. Until the first release
  they may be changed without a new version, but say so clearly.
- The database structure, the format of events, a new crate, a heavy new dependency: a plan first, then code.

## Rules that are easy to break

- Never edit an existing migration, not even a comment.
- Real and synthetic data never share a database or a broker.
- `observation` holds measurements only. Forecasts would get their own table.
- The processor never waits for the database or the broker. Its hot path does not allocate and does not clone
  large structures.
- Every channel has a limit and a stated reaction to being full. No global `Mutex`: a task owns its state.
- Data is written to the database in batches, and SQL goes only through `sqlx::query!` and `query_as!`.
- Units are SI, time is `chrono::DateTime<Utc>`. The adapter of a source converts.
- A new source changes `collector`, its entry in `core` and the settings in `weatherd`, nothing else.
- Merging a repeated observation works the same in memory and in the database.
- No `unwrap()` or `expect()` outside tests and the start of `main`. `unsafe` only with a benchmark that
  proves the gain and a `// SAFETY:` comment.
- Optimise only after measuring, and give the numbers before and after.
- Tests never call real sources.
- Comments, documentation and messages are in English.
- If you change REST, MQTT, rules, sources, settings or `deploy/`, update `docs/` in the same pull request. A
  decision that changes gets a new page in `docs/decisions/`.

## Commands

```bash
docker compose -f deploy/docker-compose.yml up -d   # Postgres with TimescaleDB, Mosquitto
cargo run -p weatherd
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
sqlx migrate run && cargo sqlx prepare --workspace  # after a change of SQL or the database structure; commit .sqlx/
cargo bench -p ventus-processor                     # cost of checking rules
```

A task is ready when `fmt`, `clippy` and the tests pass. Details:
[Set up for development](docs/develop/set-up.md).

## Where things are

`crates/` (packages are called `ventus-<directory>`, the program is `weatherd`; what each does is in
[Architecture](docs/develop/architecture.md#components)), `migrations/`, `deploy/`, `docs/` (`guide/` for
users, `operate/` for administrators, `develop/`, `decisions/`, `reference/`, `examples/`),
`loadtest-results/` (load tests by date).

Versions of dependencies are in `[workspace.dependencies]` of the root `Cargo.toml`, lints in
`[workspace.lints]`.

## Tools for agents

- **codegraph**: an index of the code, connected in `.mcp.json`. Ask `codegraph_explore` first for questions
  about the code, then read or grep what it did not cover.
- **Skill `rust-best-practices`**: a copy of the skill of Apollo GraphQL with corrections for this project at
  the top of `SKILL.md`. To update it, replace the rest and keep the corrections.
- **Agents**: `web-researcher` checks facts on the internet (sources, documentation). `code-reviewer` reviews
  changes, read only: run it when asked, and before a large change is called ready.

## Plan

What is left is in the [roadmap](docs/roadmap.md). Remove what is done. If a task pulls in another item, say
so first.

## How to work with me

- I am learning and want to understand decisions: if a choice is not obvious, explain the trade-off briefly.
- Before large changes give a plan first, then code.
- Do not commit unless asked.
