# Set up for development

## Before you start

- Rust, installed with [rustup](https://rustup.rs). The toolchain and its components are taken from
  `rust-toolchain.toml`.
- Docker with Docker Compose.
- `sqlx-cli`, for the database used by the build:
  `cargo install sqlx-cli --version '^0.9' --no-default-features --features postgres,rustls`

## Steps

1. Start the database and the broker, and create the settings file:

   ```bash
   docker compose -f deploy/docker-compose.yml up -d
   cp .env.example .env
   ```

2. Create the database for the build:

   ```bash
   sqlx database create && sqlx migrate run
   ```

   SQL queries are checked while the code compiles, against the database `ventus_sqlx` from `.env`. It is
   separate from `weatherd`, the one that the running service uses. Do not delete it. Without `.env` the
   build uses the saved answers in `.sqlx/` instead and needs no database.

3. Build and run:

   ```bash
   cargo run -p weatherd
   ```

   `cargo run` does not read `.env`: the defaults of the service already match
   `deploy/docker-compose.yml`. Fewer sources make the start quicker:
   `WEATHERD_PROVIDER=metar WEATHERD_BACKFILL_HOURS=2 cargo run -p weatherd`.

VS Code offers the recommended extensions when you open the project, and has ready debugger configurations
for the service and for single tests.

## Checks

These have to pass before a change is ready:

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Tests never call the real sources. Some of them need the database and the broker from step 1, and `.env`:

| Tests | Need |
|---|---|
| `core`, `collector`, `processor` | nothing |
| `storage`, `monitor`, `weatherd`, the history, events, rules and stations of `api` | Postgres. Each test gets a database of its own and removes it |
| `crates/events/tests/mqtt.rs` | Mosquitto |

One crate: `cargo test -p ventus-core`. One test: `cargo test -p ventus-core names_are_unique`.

Notes for writing tests:

- Sources are tested on saved answers in `crates/collector/tests/fixtures/`, and failures against a fake
  HTTP server in `crates/collector/tests/http.rs`.
- Time in database tests is relative to now: old rows are deleted by the retention policy.
- A test that reads hourly or daily values first stops the background jobs of TimescaleDB
  (`stop_background_jobs`). Otherwise it may read in the middle of a refresh.
- The broker is shared, and retained messages outlive a test. Use your own client id and station ids,
  subscribe to exact topics, and clean up at the end.

## Change the database

1. Add a migration: `sqlx migrate add <name>`. **Never edit a migration that has been released**, not even a
   comment: the service refuses to start on a database where it was applied in another form.
2. Apply it: `sqlx migrate run`.
3. Save the answers for builds without a database, and commit them:

   ```bash
   cargo sqlx prepare --workspace
   ```

The service applies migrations by itself when it starts. Changing a continuous aggregate means creating it
again, which has traps. Follow the example of the migrations `20261218000000` to `20261218000003`.

## Conventions

- Comments, documentation and messages are in English.
- SQL goes only through `sqlx::query!` and `query_as!`, which check it while the code compiles.
- No `unwrap()` or `expect()` outside tests and the start of `main`. No `unsafe`. Clippy allows them inside `#[test]`;
  integration tests with helper functions need `#![allow(clippy::expect_used)]` at the top of the file.
- Libraries return errors made with `thiserror`; `anyhow` is only for the programs, `weatherd` and `loadtest`.
- Log with `tracing` and fields, not with text pasted together: `tracing::warn!(station, "...")`.
- Environment variables are read only in `crates/weatherd/src/config.rs`.
- Units inside the system are SI, time is UTC.
- Every channel has a limit and a stated reaction to being full.
- An optimisation comes with numbers before and after. For rules: `cargo bench -p ventus-processor`.
- Versions of dependencies are in the root `Cargo.toml`. Discuss a heavy new one first.
- **REST answers, MQTT messages, station ids and rule ids are a contract with users.** Adding a field is safe.
  Removing or renaming one, or changing its meaning, is not. See
  [how the format changes](../reference/mqtt.md#changes-of-the-format).
- If you change REST, MQTT, rules, sources, settings or `deploy/`, update `docs/` in the same pull request.

For the REST API:

- Errors are always `{"error": "..."}`, also for unknown paths and methods. A value that the database would refuse is 400,
  not 503.
- An answer with a measurement has `observed_at`, `fetched_at` and `source`. A missing value is `null`.
- Lists are inside `data`, so that fields can be added next to them, and have a fixed order.
- Something that belongs to another user is answered like something that does not exist, with 404. The owner is part of the
  SQL query. Answers that depend on the key have `Cache-Control: no-store`.
- Answers are described in `model.rs` of each module, apart from the types of `core`.

## Next

- [Architecture](architecture.md)
- [Add a data source](add-a-source.md)
- [Test under load](load-testing.md)
