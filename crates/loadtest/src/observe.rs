//! `loadtest observe`: what happens to weatherd under load, for the whole run.
//!
//! - the process, every 5 s (`/proc/<pid>`): CPU time, RSS and its peak, threads;
//! - `/healthz`, every 5 s: status, `catching_up`, response time (of a failed one too);
//! - MQTT: events (`events/#`, `users/+/events/#`), how many and with what delay from the
//!   `fetched_at` of the measurement; temperature in `weather/<station>` at `--watch` stations, the
//!   end-to-end delay from receiving a report to its arrival at a consumer; `status/+`;
//! - the database, every 10 s: when the rows of the watched stations from a poll that came over
//!   MQTT appeared in the database (writing lags behind MQTT; accurate to 10 s); freshness of the
//!   data (the last `observed_at`); every 30 s, the size of the database and the number of events;
//! - at the end, a comparison of the events created during the run, over MQTT and in the database.
//!
//! The result is `samples.csv`, `latency.csv` and `summary.md` in `--out`.

mod broker;
mod database;
mod received;
mod report;

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;

use self::database::EventCheck;
use self::received::{Received, resolve};
use self::report::{Report, Row, SAMPLES_HEADER, write_row};
use crate::args::{self, Args};
use crate::{proc, stats};

/// How often to sample the process and `/healthz`.
const SAMPLE_EVERY: Duration = Duration::from_secs(5);
/// How often to ask the database about writes (every second sample) and about its size (every
/// sixth): the queries are not free for that same database.
const DB_WRITES_EVERY: u32 = 2;
const DB_SIZE_EVERY: u32 = 6;
/// Events of the last seconds of the run are left out of the comparison of MQTT with the database:
/// they may not have reached either. More than 30 s: this is how often the publisher sends the
/// events of an ongoing catch-up.
const EVENTS_SETTLE: TimeDelta = TimeDelta::seconds(35);
/// There is no need to watch more stations in `weather/...`: the sample is even as it is.
const MAX_WATCH: u32 = 10_000;

#[derive(Debug)]
pub struct Options {
    pub pid: u32,
    pub duration: Duration,
    pub out: PathBuf,
    pub database_url: String,
    pub base_url: String,
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_user: String,
    pub mqtt_password: String,
    /// How many stations to watch in `weather/...`.
    pub watch: u32,
    /// How many stations the synthetic network has: the watched ones are chosen from them.
    pub stations: u32,
}

impl Options {
    pub fn from_args(mut args: Args) -> Result<Self> {
        let mqtt: String = args.get_or("mqtt", "localhost:1884".to_owned())?;
        let (mqtt_host, mqtt_port) = mqtt.rsplit_once(':').context("--mqtt must be HOST:PORT")?;
        let env = |key: &str| std::env::var(key).unwrap_or_else(|_| "weatherd".to_owned());
        let options = Self {
            pid: args.required("pid")?,
            duration: args.duration("duration")?,
            out: args.get_or("out", PathBuf::from(args::OUT_DIR))?,
            database_url: args.get_or("database-url", args::DATABASE_URL.to_owned())?,
            base_url: args.get_or("base-url", args::BASE_URL.to_owned())?,
            mqtt_host: mqtt_host.to_owned(),
            mqtt_port: mqtt_port.parse().context("--mqtt port")?,
            // Login of the service: only it sees the `users/+/events/...` of all users.
            mqtt_user: env("WEATHERD_MQTT_USERNAME"),
            mqtt_password: env("WEATHERD_MQTT_PASSWORD"),
            watch: args.get_or("watch", 200)?,
            stations: args.get_or("stations", 10_000)?,
        };
        args.finish()?;
        ensure!(options.stations > 0, "--stations must be positive");
        ensure!(
            (1..=MAX_WATCH).contains(&options.watch),
            "--watch must be 1..={MAX_WATCH}"
        );
        Ok(options)
    }
}

pub async fn run(options: Options) -> Result<()> {
    args::refuse_overwrite(&options.out, &["samples.csv", "latency.csv", "summary.md"])?;
    let first = proc::sample(options.pid)
        .with_context(|| format!("cannot read /proc/{} (is --pid weatherd?)", options.pid))?;
    let own_first = proc::sample(std::process::id())?;
    std::fs::create_dir_all(&options.out)?;
    let pool = PgPool::connect(&options.database_url)
        .await
        .context("cannot connect to the load database")?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let stations = watched(options.watch, options.stations);
    // Unbounded: the listener stamps the arrival time, and it must not wait for the main loop
    // (which may be busy with a database query), otherwise the delay would include that wait too.
    // There are hundreds of messages a minute for 200 stations, memory is not at risk.
    let (heard_tx, mut heard) = mpsc::unbounded_channel();
    let listener = tokio::spawn(broker::listen(
        broker::connection(&options),
        stations.clone(),
        heard_tx,
    ));

    let samples = create_csv(&options.out.join("samples.csv"), SAMPLES_HEADER)?;
    let latency = create_csv(
        &options.out.join("latency.csv"),
        "time,kind,topic,latency_ms",
    )?;

    let started = Instant::now();
    let deadline = started + options.duration;
    let mut ticker = tokio::time::interval(SAMPLE_EVERY);
    // A late sample does not bring a pack of others after it: there are always about 5 s between
    // samples of `/proc`, otherwise the CPU percentage over milliseconds would be 0 or 200.
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut observer = Observer {
        process: ProcessWatch::new(options.pid, first),
        options,
        stations,
        pool,
        http,
        started,
        received: Received::new(latency),
        samples,
        rows: Vec::new(),
        write_ms: Vec::new(),
        tick: 0,
    };

    while Instant::now() < deadline {
        tokio::select! {
            _ = ticker.tick() => observer.sample().await?,
            Some(message) = heard.recv() => observer.received.take(message)?,
        }
    }
    listener.abort();
    // What has come but has not been processed has come too.
    while let Ok(message) = heard.try_recv() {
        observer.received.take(message)?;
    }
    observer.finish(&own_first).await
}

fn create_csv(path: &Path, header: &str) -> Result<BufWriter<File>> {
    let mut csv = BufWriter::new(File::create(path)?);
    writeln!(csv, "{header}")?;
    Ok(csv)
}

/// Everything the main loop needs and collects.
struct Observer {
    options: Options,
    /// The watched stations.
    stations: Vec<String>,
    pool: PgPool,
    http: reqwest::Client,
    started: Instant,
    process: ProcessWatch,
    received: Received,
    /// `samples.csv`.
    samples: BufWriter<File>,
    rows: Vec<Row>,
    /// How long each poll waited for the database.
    write_ms: Vec<f64>,
    /// Number of the current sample, from zero.
    tick: u32,
}

impl Observer {
    /// One sample: the process and `/healthz`, and the database when it is its turn.
    async fn sample(&mut self) -> Result<()> {
        let mut row = Row::default();
        self.process.sample(self.tick, &mut row);
        healthz(&self.http, &self.options.base_url, &mut row).await;
        if let Some(catching_up) = row.catching_up {
            self.received.catching_up = catching_up;
        }
        if self.tick.is_multiple_of(DB_WRITES_EVERY) {
            self.sample_writes(&mut row).await?;
        }
        if self.tick.is_multiple_of(DB_SIZE_EVERY)
            && let Err(error) = database::size_and_events(&self.pool, &mut row).await
        {
            tracing::warn!(%error, "cannot query the database");
        }
        self.tick += 1;
        write_row(
            &mut self.samples,
            self.started,
            &row,
            self.received.event_ids.len(),
            self.received.weather_ms.len(),
        )?;
        // Straight to disk: an interrupted run must leave something too.
        self.samples.flush()?;
        self.received.latency.flush()?;
        self.rows.push(row);
        Ok(())
    }

    /// Freshness of the database and the polls that have reached it.
    async fn sample_writes(&mut self, row: &mut Row) -> Result<()> {
        let asked = Utc::now();
        let (observed, written) = match database::writes(&self.pool, &self.stations).await {
            Ok(result) => result,
            Err(error) => {
                tracing::warn!(%error, "cannot query the database");
                return Ok(());
            }
        };
        row.observed_lag_s = observed.map(|t| (asked - t).num_milliseconds() as f64 / 1000.0);
        row.no_recent_data = observed.is_none();
        let lags = resolve(&mut self.received.polls, &written, asked);
        for (fetched, lag) in &lags {
            writeln!(
                self.received.latency,
                "{},db_write,{},{lag:.0}",
                stamp(asked),
                stamp(*fetched)
            )?;
        }
        row.write_lag_s = lags
            .iter()
            .map(|(_, ms)| *ms)
            .reduce(f64::max)
            .map(|ms| ms / 1000.0);
        self.write_ms.extend(lags.into_iter().map(|(_, ms)| ms));
        Ok(())
    }

    /// Compares the events with the database and writes the report. `own_first` is the sample of
    /// the observer itself at the start.
    async fn finish(mut self, own_first: &proc::Sample) -> Result<()> {
        self.samples.flush()?;
        self.received.latency.flush()?;

        let event_check = self.check_events().await;
        // Those that had not reached the database by the end, except the ones that came in the last
        // minute: they may not have had time.
        let cutoff = Utc::now() - TimeDelta::minutes(1);
        let unwritten = self
            .received
            .polls
            .values()
            .filter(|p| p.arrived < cutoff)
            .count();
        let own = proc::sample(std::process::id())?;
        let elapsed = self.started.elapsed();
        let report = Report {
            options: &self.options,
            elapsed,
            rows: &self.rows,
            weatherd_cpu: self.process.mean_cpu(),
            own_cpu: proc::cpu_pct(own_first, &own, elapsed),
            weather: stats::summarize(&mut self.received.weather_ms),
            events: stats::summarize(&mut self.received.event_ms),
            writes: stats::summarize(&mut self.write_ms),
            received: &self.received,
            unwritten,
            event_check,
        };
        let summary = report.to_markdown();
        std::fs::write(self.options.out.join("summary.md"), &summary)?;
        write!(std::io::stdout(), "{summary}")?;
        Ok(())
    }

    /// `None`: there was no subscription, or the database did not answer.
    async fn check_events(&self) -> Option<EventCheck> {
        let to = Utc::now() - EVENTS_SETTLE;
        let from = self.received.subscribed_at?;
        match database::compare_events(&self.pool, &self.received.event_ids, from, to).await {
            Ok(check) => Some(check),
            Err(error) => {
                tracing::warn!(%error, "cannot compare events with the database");
                None
            }
        }
    }
}

/// CPU, memory and threads of weatherd from sample to sample.
struct ProcessWatch {
    pid: u32,
    first: (Instant, proc::Sample),
    previous: (Instant, proc::Sample),
}

impl ProcessWatch {
    fn new(pid: u32, sample: proc::Sample) -> Self {
        let first = (Instant::now(), sample);
        Self {
            pid,
            first,
            previous: first,
        }
    }

    fn sample(&mut self, tick: u32, row: &mut Row) {
        let now = match proc::sample(self.pid) {
            Ok(now) => now,
            Err(error) => {
                tracing::warn!(%error, "cannot sample the process");
                return;
            }
        };
        let at = Instant::now();
        if tick == 0 {
            // The first sample is milliseconds after the start: over such an interval the tick
            // counter (10 ms) gives anything, so there is no CPU percentage.
            self.first = (at, now);
        } else {
            let (then_at, then) = self.previous;
            row.cpu_pct = proc::cpu_pct(&then, &now, at - then_at);
        }
        row.rss_mb = Some(now.rss_kb as f64 / 1024.0);
        row.hwm_mb = Some(now.hwm_kb as f64 / 1024.0);
        row.threads = Some(now.threads);
        self.previous = (at, now);
    }

    /// Over all the time between the first and the last sample.
    fn mean_cpu(&self) -> Option<f64> {
        let (first_at, first) = &self.first;
        let (last_at, last) = &self.previous;
        proc::cpu_pct(first, last, *last_at - *first_at)
    }
}

async fn healthz(http: &reqwest::Client, base_url: &str, row: &mut Row) {
    let started = Instant::now();
    let response = http.get(format!("{base_url}/healthz")).send().await;
    match response {
        Ok(response) => {
            row.healthz = Some(response.status().as_u16());
            let body = response.bytes().await.unwrap_or_default();
            let json: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
            row.catching_up = json["catching_up"].as_bool();
        }
        // If it did not answer, there is no status: the process and the weatherd log show the
        // reason.
        Err(error) => tracing::debug!(%error, "healthz failed"),
    }
    row.healthz_ms = Some(started.elapsed().as_secs_f64() * 1000.0);
}

fn stamp(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Stations to watch, evenly over the network and over all kinds of schedule. For the synthetic
/// provider the kind is given by the station number modulo 100 (`synthetic.rs`), so the step is
/// coprime with 100: otherwise with 10k stations and a step of 50 the sample would have only
/// one-minute and hourly ones, and with 100k only one-minute ones.
fn watched(watch: u32, stations: u32) -> Vec<String> {
    let watch = watch.clamp(1, stations.max(1));
    let mut step = (stations / watch).max(1);
    while step > 1 && gcd(step, 100) != 1 {
        step -= 1;
    }
    // `k * step < watch * step <= stations`: the numbers do not repeat.
    (0..watch)
        .map(|k| format!("syn-{}", u64::from(k) * u64::from(step) + 1))
        .collect()
}

fn gcd(a: u32, b: u32) -> u32 {
    if b == 0 { a } else { gcd(b, a % b) }
}

#[cfg(test)]
mod testing {
    use chrono::{DateTime, Utc};

    pub fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s)
            .expect("valid")
            .with_timezone(&Utc)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// The kind of a station is as in the synthetic provider: number − 1 modulo 100, 0–9 are
    /// one-minute, 10–49 10-minute, the rest hourly.
    fn kinds(stations: &[String]) -> (usize, usize, usize) {
        let mut kinds = (0, 0, 0);
        for station in stations {
            let n: u32 = station
                .strip_prefix("syn-")
                .and_then(|n| n.parse().ok())
                .expect("syn-<n>");
            match (n - 1) % 100 {
                0..=9 => kinds.0 += 1,
                10..=49 => kinds.1 += 1,
                _ => kinds.2 += 1,
            }
        }
        kinds
    }

    #[test]
    fn watched_stations_cover_every_cadence() {
        for network in [1_000, 10_000, 100_000, 1_000_000] {
            let stations = watched(200, network);
            assert_eq!(kinds(&stations), (20, 80, 100), "{network}");
            let unique: HashSet<&String> = stations.iter().collect();
            assert_eq!(unique.len(), 200, "{network}");
            let last: u32 = stations[199][4..].parse().expect("number");
            assert!(last <= network, "{network}");
            assert!(last > network / 2, "spread over the network: {network}");
        }
        assert_eq!(watched(500, 3), ["syn-1", "syn-2", "syn-3"]);
        assert_eq!(watched(0, 10), ["syn-1"]);
    }
}
