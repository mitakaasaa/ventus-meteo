//! Load tests: prepares the load database, observes weatherd under load and loads the
//! REST API. The data comes from weatherd itself (`WEATHERD_PROVIDER=synthetic`), the broker from
//! `deploy/loadtest/docker-compose.yml`. The order of a run is in
//! `docs/develop/load-testing.md`.

mod api;
mod args;
mod observe;
mod proc;
mod setup;
mod stats;

use std::io::Write;

use anyhow::{Result, bail};
use tracing_subscriber::{EnvFilter, fmt};

use crate::args::Args;

const USAGE: &str = "\
usage:
  loadtest setup [--database-url URL] [--rules N] [--keys FILE]
      create the load database if missing, migrate it, add users load1… with API keys and
      N user rules (20 per user); keys go to FILE (default loadtest-results/keys.txt)
  loadtest observe --pid PID --duration DUR [--out DIR] [--database-url URL]
                   [--base-url URL] [--mqtt HOST:PORT] [--watch N] [--stations N]
      sample the weatherd process, MQTT, the database and /healthz until DUR has passed;
      writes samples.csv, latency.csv and summary.md to DIR
  loadtest api --duration DUR [--base-url URL] [--concurrency N] [--stations N]
               [--keys FILE] [--out DIR]
      load the REST API with a mix of requests; writes api.csv and api.md to DIR

DUR is a number with s, m or h: 90s, 60m, 1h. Defaults match deploy/loadtest:
database postgres://weatherd:weatherd@localhost:5432/ventus_load, API http://127.0.0.1:8090,
broker localhost:1884 (user and password from WEATHERD_MQTT_USERNAME and
WEATHERD_MQTT_PASSWORD, default weatherd).";

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,sqlx::postgres::notice=warn"));
    fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();

    let mut args = std::env::args().skip(1);
    let command = args.next();
    let args = Args::parse(args)?;
    match command.as_deref() {
        Some("setup") => setup::run(setup::Options::from_args(args)?).await,
        Some("observe") => observe::run(observe::Options::from_args(args)?).await,
        Some("api") => api::run(api::Options::from_args(args)?).await,
        Some("help" | "-h" | "--help") => {
            writeln!(std::io::stdout(), "{USAGE}")?;
            Ok(())
        }
        _ => bail!("unknown command\n{USAGE}"),
    }
}
