//! Entry point: config, logging, assembling the tasks, supervising them and graceful shutdown. With
//! arguments, administrator commands (`cli`).

mod cli;
mod config;
mod providers;
mod restore;

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, TimeDelta, Utc};
use tokio::net::TcpListener;
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::{mpsc, watch};
use tokio::task::{Id, JoinSet};
use tracing_subscriber::{EnvFilter, fmt};
use ventus_collector::{Covered, Provider, RunnerConfig};
use ventus_core::{Batch, Measurement, RuleSet, Source, WriterState};
use ventus_events::{RuleStates, Update};
use ventus_monitor::{Monitor, Readings};
use ventus_processor::{HotState, Outputs, RuleEngine, Windows};
use ventus_storage::{Past, RetentionSchedule, Storage, Write};

use crate::cli::Command;
use crate::config::Config;
use crate::providers::{AnyProvider, write_stations};
use crate::restore::{Bounds, Restored};

/// Capacity of the collector → processor channel. One element is the batch of one poll, so 4 is a
/// margin of several minutes. On overflow the collector waits.
const BATCH_CHANNEL_CAPACITY: usize = 4;
/// Capacity of the collector → storage writer channel for what was missed long ago. One element is
/// up to ~50 thousand rows (`meteohub`); until the writer takes it, the collector requests nothing
/// new.
const HISTORY_CHANNEL_CAPACITY: usize = 1;
/// How many API requests may wait for an answer from the processor. On overflow, 503.
const QUERY_CHANNEL_CAPACITY: usize = 256;
/// Capacity of the processor → storage writer channel. The writer itself buffers up to hundreds of
/// thousands of rows, so a full channel means that the writer hangs. On overflow the batch (or the
/// events of a batch) is dropped.
const STORAGE_CHANNEL_CAPACITY: usize = 16;
/// Capacity of the processor → MQTT publisher channel. The publisher does not wait for the broker
/// (it accumulates by itself, with conflation), so a full channel means that the publisher hangs.
/// On overflow the update (a batch or the events of a batch) is dropped.
const PUBLISHER_CHANNEL_CAPACITY: usize = 16;
/// Capacity of the processor → station monitor channel. The monitor does not wait for the database,
/// but there are many batches: each source has its own every minute or two. On overflow the batch
/// does not count in the figures.
const MONITOR_CHANNEL_CAPACITY: usize = 64;
/// For what period to restore the latest values at startup. An older observation is useless as a
/// "current" one.
const RESTORE_WINDOW: TimeDelta = TimeDelta::hours(24);
/// How often to check the rules against the database: an edit made with SQL takes effect no later
/// than this (an edit through the API takes effect at once).
const RULES_RELOAD_PERIOD: Duration = Duration::from_secs(60);
/// How long to wait for all tasks to stop after the signal: `docker stop` sends SIGKILL after 10 s.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(9);
/// How much of that to wait for open HTTP connections: a client that sent half of a request and
/// went silent would hold the shutdown forever.
const HTTP_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

#[tokio::main]
async fn main() -> Result<()> {
    match Command::parse(std::env::args().skip(1))? {
        Command::Serve => serve(Config::from_env().context("cannot load config")?).await,
        Command::Help => cli::print_usage(&mut std::io::stdout()),
        Command::Admin(command) => {
            let storage = Storage::connect(&config::database_url()?, 1)
                .await
                .context("cannot connect to database (DATABASE_URL)")?;
            let (mut out, mut notes) = (std::io::stdout(), std::io::stderr());
            cli::run(command, &storage, &mut out, &mut notes).await
        }
    }
}

async fn serve(config: Config) -> Result<()> {
    init_tracing();
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "weatherd starting");

    // Providers come first: they are cheap, and they tell whether this is the right database.
    let mut feeds = Vec::with_capacity(config.providers.len());
    for (provider, runner) in config.providers {
        let provider = AnyProvider::new(provider)?;
        let backfill = runner.backfill.min(provider.archive_depth());
        feeds.push((provider, RunnerConfig { backfill, ..runner }));
    }
    // We do not start without a database: history is part of the contract. If the database goes
    // away later, the writer buffers data in memory, while the hot state and /v1/current keep
    // working.
    let storage = Storage::connect(&config.database_url, config.db_max_connections)
        .await
        .context("cannot connect to database (DATABASE_URL)")?;
    // Before the migrations: a start on the wrong database must not have time to change it.
    let known = storage
        .station_sources()
        .await
        .context("cannot read station sources")?;
    for (provider, _) in &feeds {
        check_sources(&known, provider.source())?;
    }
    if config.migrate {
        storage
            .migrate()
            .await
            .context("database migration failed")?;
        tracing::info!("database migrations applied");
    }
    // Before the directories are written: the stations of a new source are not in the database yet,
    // and that shows that it has no observations.
    let mut covered = Vec::with_capacity(feeds.len());
    for (provider, runner) in &feeds {
        let source = provider.source();
        let new = !known.iter().any(|(name, _)| name == source.as_str());
        covered.push(load_covered(&storage, source, runner.backfill, new).await?);
    }
    for (provider, _) in &mut feeds {
        write_stations(&storage, provider).await?;
    }
    let Startup {
        mut state,
        engine,
        rule_states,
        rule_set,
        measurements,
        readings,
    } = {
        let restoring = Storage::connect(&config.database_url, config.db_restore_connections)
            .await
            .context("cannot connect to database (DATABASE_URL)")?;
        let startup = load_startup(&restoring, &covered, config.db_restore_connections).await;
        restoring.close().await;
        startup?
    };
    for (provider, _) in &feeds {
        state.expect(provider.source());
    }
    let sources = feeds.iter().map(|(provider, _)| provider.source());
    let monitor = load_monitor(&storage, sources, &measurements, readings).await?;

    // Everything that can fail goes before the tasks are started: we fail at once and with a clear
    // error.
    let sigterm = signal(SignalKind::terminate()).context("cannot listen for SIGTERM")?;
    let listener = bind_http(config.http_addr).await?;
    // Last: a failed start must not close rule states, as there would be no one to publish those
    // events.
    storage
        .commit_rule_changes(&rule_states.changes.closed, &rule_set.rules)
        .await
        .context("cannot apply rule changes")?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (batch_tx, batch_rx) = mpsc::channel::<Batch>(BATCH_CHANNEL_CAPACITY);
    let (history_tx, history_rx) = mpsc::channel::<Batch>(HISTORY_CHANNEL_CAPACITY);
    let (writer_state_tx, writer_state_rx) = watch::channel(WriterState::default());
    let (storage_tx, storage_rx) = mpsc::channel::<Write>(STORAGE_CHANNEL_CAPACITY);
    let (publisher_tx, publisher_rx) = mpsc::channel::<Update>(PUBLISHER_CHANNEL_CAPACITY);
    let (monitor_tx, monitor_rx) = mpsc::channel(MONITOR_CHANNEL_CAPACITY);
    let (processor_handle, queries) = ventus_processor::query_channel(QUERY_CHANNEL_CAPACITY);

    let mut tasks = Tasks::default();
    let past = Past {
        batches: history_rx,
        state: writer_state_tx,
    };
    tasks.spawn(
        "storage writer",
        ventus_storage::run_writer(
            storage.clone(),
            storage_rx,
            past,
            config.writer,
            shutdown_rx.clone(),
        ),
    );
    tasks.spawn(
        "mqtt publisher",
        ventus_events::run_publisher(config.mqtt, rule_states, measurements, publisher_rx),
    );
    let (monitor_handle, monitor_queries) = ventus_monitor::query_channel();
    tasks.spawn(
        "station monitor",
        ventus_monitor::run(storage.clone(), monitor, monitor_rx, monitor_queries),
    );
    let outputs = Outputs {
        storage: Some(storage_tx),
        publisher: Some(publisher_tx),
        monitor: Some(monitor_tx),
    };
    tasks.spawn(
        "processor",
        ventus_processor::run(
            state,
            engine,
            batch_rx,
            queries,
            outputs,
            shutdown_rx.clone(),
        ),
    );
    let collected = ventus_collector::Outputs {
        processor: batch_tx,
        history: history_tx,
        writer: writer_state_rx,
    };
    for ((provider, runner), covered) in feeds.into_iter().zip(covered) {
        tasks.spawn(
            format!("collector {}", provider.source()),
            ventus_collector::run(
                provider,
                collected.clone(),
                covered,
                runner,
                shutdown_rx.clone(),
            ),
        );
    }
    // Each collector has a copy of its own: otherwise the processor would not learn that all of
    // them have stopped.
    drop(collected);
    let (reloader, reload_requests) = ventus_processor::reload_channel();
    tasks.spawn(
        "rule reloader",
        ventus_processor::run_reloader(
            storage.clone(),
            processor_handle.clone(),
            rule_set,
            RULES_RELOAD_PERIOD,
            reload_requests,
            shutdown_rx.clone(),
        ),
    );
    tasks.spawn(
        "event retention",
        ventus_storage::run_event_retention(
            storage.clone(),
            RetentionSchedule::default(),
            shutdown_rx.clone(),
        ),
    );
    let api = ventus_api::serve(
        listener,
        processor_handle,
        monitor_handle,
        Some(storage),
        reloader,
        config.http_limits,
        wait_for(shutdown_rx.clone()),
    );
    tasks.spawn_fallible("http api", async move {
        tokio::select! {
            result = api => result.context("http server failed"),
            () = async {
                wait_for(shutdown_rx).await;
                tokio::time::sleep(HTTP_DRAIN_TIMEOUT).await;
            } => {
                tracing::warn!("some http connections are still open, not waiting for them");
                Ok(())
            }
        }
    });

    supervise(shutdown_tx, sigterm, tasks).await
}

/// The station monitor with what it knew before the restart: the rate of the stations, ongoing
/// outages and faults, series of values and descriptions.
async fn load_monitor(
    storage: &Storage,
    sources: impl Iterator<Item = Source>,
    measurements: &[Measurement],
    readings: Readings,
) -> Result<Monitor> {
    let saved_health = storage
        .saved_health(Utc::now() - Windows::HORIZON)
        .await
        .context("cannot load station health")?;
    let mut monitor = Monitor::new(sources, measurements, saved_health, Utc::now());
    monitor.restore_readings(readings);
    let stations = storage
        .station_infos()
        .await
        .context("cannot load stations")?;
    monitor.describe(stations);
    Ok(monitor)
}

async fn bind_http(configured: SocketAddr) -> Result<TcpListener> {
    let listener = TcpListener::bind(configured)
        .await
        .with_context(|| format!("cannot bind http on {configured}"))?;
    // Not `configured`: with port 0 the system chooses the port itself.
    let addr = listener.local_addr().context("cannot read http address")?;
    tracing::info!(%addr, "http api listening");
    if !configured.ip().is_loopback() {
        tracing::warn!(
            "http api is reachable from other hosts without TLS: API keys are sent in clear \
             text, put it behind a TLS proxy"
        );
    }
    Ok(listener)
}

/// Waits for the stop signal or for a task that ended too early, then stops all tasks. An error if
/// a task failed or did not stop in time.
async fn supervise(shutdown: watch::Sender<bool>, sigterm: Signal, mut tasks: Tasks) -> Result<()> {
    // All tasks live until the signal. If one ended earlier (an error, a panic), the service is
    // half-alive: we stop the others normally and exit with an error.
    let mut failure = tokio::select! {
        () = shutdown_signal(sigterm) => {
            tracing::info!("shutdown signal received, stopping");
            None
        }
        Some((task, result)) = tasks.next() => {
            let error = match result {
                Ok(()) => anyhow!("{task} stopped unexpectedly"),
                Err(e) => e.context(format!("{task} failed")),
            };
            tracing::error!(error = format!("{error:#}"), "task stopped before shutdown, stopping");
            Some(error)
        }
    };
    // A send error means that there are no receivers left: no one to stop.
    let _ = shutdown.send(true);

    // The collector, the processor, the API, the rule task and the event cleanup stop on the signal
    // (the processor finishes the batch it has started and drops those not started: the next start
    // will catch up on them); after that the channels set the order: the processor closes the
    // channels of the writer, the publisher and the monitor, the writer flushes its buffer to the
    // database, the publisher sends what has accumulated and publishes `offline`, the monitor
    // writes the unfinished hour.
    let stopped = tokio::time::timeout(SHUTDOWN_TIMEOUT, async {
        while let Some((task, result)) = tasks.next().await {
            match result {
                Ok(()) => tracing::debug!(task, "task stopped"),
                Err(error) => {
                    tracing::error!(
                        task,
                        error = format!("{error:#}"),
                        "task failed while stopping"
                    );
                    failure.get_or_insert(error.context(format!("{task} failed")));
                }
            }
        }
    })
    .await;
    if stopped.is_err() {
        tracing::error!(
            timeout_s = SHUTDOWN_TIMEOUT.as_secs(),
            "tasks did not stop in time, aborting them"
        );
        failure.get_or_insert(anyhow!("tasks did not stop in time"));
    }
    tracing::info!("stopped");
    failure.map_or(Ok(()), Err)
}

/// Long-lived tasks of the service with names for the logs.
#[derive(Default)]
struct Tasks {
    set: JoinSet<Result<()>>,
    names: HashMap<Id, String>,
}

impl Tasks {
    /// A task that has no errors to return.
    fn spawn<F>(&mut self, name: impl Into<String>, task: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_fallible(name, async move {
            task.await;
            Ok(())
        });
    }

    fn spawn_fallible<F>(&mut self, name: impl Into<String>, task: F)
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let handle = self.set.spawn(task);
        self.names.insert(handle.id(), name.into());
    }

    /// The next task that has ended: its name and result (a panic is an `Err` too). `None`: no
    /// tasks are left. May be cancelled (`JoinSet::join_next_with_id` is cancel-safe).
    async fn next(&mut self) -> Option<(String, Result<()>)> {
        let joined = self.set.join_next_with_id().await?;
        let (id, result) = match joined {
            Ok((id, result)) => (id, result),
            Err(e) => (e.id(), Err(anyhow!("task panicked or was cancelled: {e}"))),
        };
        let name = self
            .names
            .remove(&id)
            .unwrap_or_else(|| "unknown task".to_owned());
        Some((name, result))
    }
}

/// State at startup: the latest values of the stations and the rules.
struct Startup {
    /// The latest values of the stations, so that `/v1/current` is not empty right after a restart.
    state: HotState,
    engine: RuleEngine,
    rule_states: RuleStates,
    /// The loaded set: considered applied after `commit_rule_changes`.
    rule_set: RuleSet,
    /// The latest measurements of each metric at each station.
    measurements: Vec<Measurement>,
    /// Series of values over the last day, for the station monitor.
    readings: Readings,
}

/// An error is fatal: without the last transitions the engine would take ongoing frosts for new
/// ones and repeat `started`, and without the windows and the latest measurements it would check
/// what was missed differently than before the shutdown. Nothing is written to the database here.
/// `connections` is how many read queries run at a time (no more than the connections of
/// `storage`).
async fn load_startup(storage: &Storage, covered: &[Covered], connections: u32) -> Result<Startup> {
    let rule_set = storage.rules().await.context("cannot load rules")?;
    let applied = storage
        .applied_rules()
        .await
        .context("cannot load previously applied rules")?;
    let now = Utc::now();
    let Restored {
        transitions,
        stations,
        latest,
        windows,
        recent,
    } = restore::restore(
        storage,
        restore_bounds(covered, now),
        usize::try_from(connections)?,
    )
    .await
    .context("cannot restore state from database")?;
    let mut state = HotState::default();
    state.restore(&stations, &latest);
    let mut readings = Readings::default();
    windows.for_each_series(|station, metric, values| readings.add(station, metric, values));

    // First, the engine as it was when it stopped, then the edits made since: in the same way as a
    // running service would have applied them.
    let mut engine = RuleEngine::restore(applied, &transitions, &recent, windows);
    let changes = engine.reload(rule_set.clone(), now);
    if rule_set.rules.is_empty() {
        tracing::warn!("no enabled rules: rule events will not be produced");
    }
    tracing::info!(
        rules = rule_set.rules.len(),
        broken = rule_set.broken.len(),
        rule_states = transitions.len(),
        closed_rule_states = changes.closed.len(),
        retired_rule_states = changes.retired.len(),
        stale_rule_states = changes.freshness.len(),
        "rules loaded"
    );
    Ok(Startup {
        state,
        engine,
        rule_states: RuleStates {
            transitions,
            changes,
        },
        rule_set,
        measurements: recent,
        readings,
    })
}

fn restore_bounds(covered: &[Covered], now: DateTime<Utc>) -> Bounds {
    Bounds {
        windows_from: windows_from(covered, now),
        recent_from: recent_from(covered, now),
        hot_from: now - RESTORE_WINDOW,
    }
}

/// Since when the rule windows are needed. The measurements missed during downtime are checked
/// first, so the window is needed for them and not for "now".
///
/// With several sources, by the longest downtime: the windows are loaded in one pass.
fn windows_from(covered: &[Covered], now: DateTime<Utc>) -> DateTime<Utc> {
    // Nothing older than the horizon is caught up in order, so windows for that time will not be
    // needed.
    let first_checked = covered
        .iter()
        .filter_map(Covered::missing_from)
        .min()
        .map_or(now, |t| t.clamp(now - Windows::HORIZON, now));
    first_checked - Windows::HORIZON
}

/// Since when to look for the latest measurements of the stations: how often a metric arrives and
/// what its last value was. Counted from the last data collected and not from "now": otherwise
/// after more than a day of downtime nothing would be found, until the third report the engine
/// would not know that a station is hourly (a transition an hour later), and a new rule would check
/// again what had already been checked before the shutdown.
///
/// With several sources, from the one whose data ended earlier, but no deeper than the horizon from
/// the freshest: a single source that was disconnected for a month would make us read a month of
/// the others. The price is that the rate of its stations is unknown at first (a transition with
/// debounce one report later).
fn recent_from(covered: &[Covered], now: DateTime<Utc>) -> DateTime<Utc> {
    let last = || covered.iter().filter_map(Covered::last_data);
    let from = match last().min().zip(last().max()) {
        Some((oldest, newest)) => oldest.max(newest - Windows::HORIZON),
        None => now,
    };
    from - RESTORE_WINDOW
}

/// Synthetic data (load tests) and real data are not mixed in one database: synthetic data would
/// spoil the history, the current values and the MQTT of the real network, and real data would
/// spoil the measurements. By the station table: it is small, while a search for observations that
/// do not exist would go through all of them.
fn check_sources(known: &[(String, i64)], source: Source) -> Result<()> {
    if let Some((other, stations)) = foreign_source(known, source) {
        bail!(
            "the database already holds {stations} stations of source {other:?}, and synthetic \
             data must not share a database with real data: point DATABASE_URL at another one"
        );
    }
    Ok(())
}

/// A source of stations that cannot share a database with `source`.
fn foreign_source(sources: &[(String, i64)], source: Source) -> Option<&(String, i64)> {
    let synthetic = source == Source::Synthetic;
    sources
        .iter()
        .find(|(other, _)| (other == Source::Synthetic.as_str()) != synthetic)
}

/// For which minutes of the last `depth` the data of the source is already there: the collector
/// catches up on the rest. `new`: the database has no stations of the source yet, and therefore no
/// observations either, so there is no need to search for them (through all rows of the other
/// sources).
async fn load_covered(
    storage: &Storage,
    source: Source,
    depth: TimeDelta,
    new: bool,
) -> Result<Covered> {
    let started = Instant::now();
    let now = Utc::now();
    let since = now - depth;
    if new {
        tracing::info!(
            source = source.as_str(),
            "new source, nothing collected yet"
        );
        return Ok(Covered {
            since,
            minutes: Vec::new(),
            earlier: None,
        });
    }
    let minutes = storage
        .covered_minutes(source, since, now)
        .await
        .context("cannot find missing periods")?;
    let earlier = storage
        .last_observation_before(source, since)
        .await
        .context("cannot find older observations")?;
    tracing::info!(
        source = source.as_str(),
        depth_hours = depth.num_hours(),
        covered_minutes = minutes.len(),
        last = minutes.last().map(tracing::field::display),
        // There is data only before the catch-up depth: the downtime was longer than it.
        earlier = earlier.map(tracing::field::display),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "collected periods loaded"
    );
    Ok(Covered {
        since,
        minutes,
        earlier,
    })
}

/// A future that completes when the stop signal is set in `rx`.
async fn wait_for(mut rx: watch::Receiver<bool>) {
    // An error means that the sender is gone, which is a reason to stop too.
    let _ = rx.wait_for(|stop| *stop).await;
}

/// The log level is taken from `RUST_LOG`, `info` by default (without Postgres NOTICEs like
/// "relation already exists, skipping" during migrations).
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,sqlx::postgres::notice=warn"));
    fmt().with_env_filter(filter).init();
}

/// Waits for Ctrl+C or SIGTERM (sent by `docker stop`/systemd).
async fn shutdown_signal(mut sigterm: Signal) {
    tokio::select! {
        res = tokio::signal::ctrl_c() => {
            if let Err(error) = res {
                // Without a Ctrl+C handler SIGTERM remains: we wait for it.
                tracing::warn!(%error, "cannot listen for ctrl-c");
                sigterm.recv().await;
            }
        }
        _ = sigterm.recv() => {}
    }
}

#[cfg(test)]
mod tests {
    use sqlx::PgPool;
    use ventus_collector::{Provider, ProviderError, Span};
    use ventus_core::{
        Batch, Cause, Event, Metric, Metrics, Observation, Origin, RuleId, Source, StationAliases,
        StationId, StationInfo, Transition, Trigger, Window, WindowAggregate,
    };

    use super::*;

    fn frost_started(station: &str, value: f32) -> Event {
        let at = Utc::now() - TimeDelta::minutes(30);
        transition(station, "frost", Metric::Temperature, at, Some(value))
    }

    async fn execute(pool: &PgPool, sql: &'static str) {
        sqlx::query(sql).execute(pool).await.expect(sql);
    }

    async fn loaded(storage: &Storage) -> Startup {
        loaded_within(storage, TimeDelta::days(7)).await
    }

    /// `depth` is the catch-up depth.
    async fn loaded_within(storage: &Storage, depth: TimeDelta) -> Startup {
        let covered = load_covered(storage, Source::MscSwob, depth, false)
            .await
            .expect("covered minutes");
        // Several queries at a time, as in operation: the tests have only a few stations.
        load_startup(storage, &[covered], 3)
            .await
            .expect("state loads")
    }

    /// A service start up to launching the tasks: which events it created (station, reason).
    async fn start(storage: &Storage) -> Vec<(String, &'static str)> {
        let startup = loaded(storage).await;
        storage
            .commit_rule_changes(&startup.rule_states.changes.closed, &startup.rule_set.rules)
            .await
            .expect("commit");
        let closed = startup.rule_states.changes.closed.iter();
        closed
            .map(|e| (e.station.to_string(), e.cause.reason()))
            .collect()
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn rule_changes_close_states_exactly_once(pool: PgPool) {
        let storage = Storage::from_pool(pool.clone());
        assert!(start(&storage).await.is_empty());
        let events = [
            frost_started("msc-mild", -1.0),
            frost_started("msc-cold", -20.0),
        ];
        storage.write_events(&events).await.expect("events");
        assert!(start(&storage).await.is_empty(), "nothing changed");

        execute(
            &pool,
            "UPDATE rule SET definition = jsonb_set(definition, '{threshold}', '-10')
             WHERE id = 'frost'",
        )
        .await;
        let mild = ("msc-mild".to_owned(), "rule_changed");
        assert_eq!(start(&storage).await, [mild]);
        assert!(start(&storage).await.is_empty(), "already closed");

        execute(&pool, "UPDATE rule SET enabled = false WHERE id = 'frost'").await;
        let cold = ("msc-cold".to_owned(), "rule_disabled");
        assert_eq!(start(&storage).await, [cold]);
        assert!(start(&storage).await.is_empty(), "already closed");
    }

    const COLD_DAY: &str = r#"INSERT INTO rule (id, name, definition) VALUES ('cold_day', 'x',
        '{"kind": "window", "metric": "temperature", "aggregate": "max",
          "window_secs": 86400, "direction": "below", "threshold": 0}')"#;

    fn info(id: &str) -> StationInfo {
        StationInfo {
            id: StationId::from(id.to_owned()),
            source: Source::MscSwob,
            name: id.into(),
            lat: 45.0,
            lon: -75.0,
            elevation: None,
            aliases: StationAliases::default(),
        }
    }

    /// The only station of the tests that do not name theirs.
    fn station() -> StationInfo {
        info("msc-a")
    }

    fn temperature(at: DateTime<Utc>, t: f32) -> Observation {
        Observation {
            station: station().id,
            source: Source::MscSwob,
            observed_at: at,
            fetched_at: at,
            metrics: Metrics {
                temperature: Some(t),
                ..Metrics::default()
            },
        }
    }

    /// What the collector brings while catching up in order.
    fn caught_up(observations: Vec<Observation>) -> Batch {
        Batch {
            origin: Origin::CatchUp,
            observations,
            ..Batch::new(Source::MscSwob)
        }
    }

    /// The transition happened while the service was down: the window for the missed measurements
    /// begins earlier than a day before the start.
    #[sqlx::test(migrations = "../../migrations")]
    async fn window_rule_finds_the_transition_missed_during_downtime(pool: PgPool) {
        let storage = Storage::from_pool(pool.clone());
        execute(&pool, COLD_DAY).await;
        let now = Utc::now();
        // It got cold 33 hours ago, so a day of cold was reached 10 hours ago. We stopped 12 hours
        // ago.
        let hourly = |hours: std::ops::RangeInclusive<i64>| -> Vec<Observation> {
            let t = |ago| if ago > 33 { 5.0 } else { -5.0 };
            let observations = hours.rev();
            observations
                .map(|ago| temperature(now - TimeDelta::hours(ago), t(ago)))
                .collect()
        };
        let written = storage.write(&[station()], &hourly(12..=60)).await;
        written.expect("observations");

        // The catch-up depth is less than the downtime: there is no data within it, but there is
        // some before it.
        for (depth, missed) in [(7 * 24, 0..=12), (11, 0..=11)] {
            let startup = loaded_within(&storage, TimeDelta::hours(depth)).await;
            let mut engine = startup.engine;
            let events = engine.evaluate(&caught_up(hourly(missed)));
            let started: Vec<_> = events
                .iter()
                .filter(|e| e.rule.as_str() == "cold_day")
                .map(|e| (e.transition, (now - e.observed_at).num_hours()))
                .collect();
            assert_eq!(started, [(Transition::Started, 10)], "depth {depth} h");
        }
    }

    /// "Now" to a minute, like the time of reports: the database stores microseconds, and the same
    /// measurement from the database would seem older than the one that came again.
    fn this_minute() -> DateTime<Utc> {
        chrono::DurationRound::duration_trunc(Utc::now(), TimeDelta::minutes(1))
            .expect("truncatable")
    }

    /// Hourly temperature measurements `t` for `ago` (minutes ago), oldest first.
    fn hourly_minutes_ago(
        now: DateTime<Utc>,
        ago: std::ops::RangeInclusive<i64>,
        t: f32,
    ) -> Vec<Observation> {
        let ago = ago.rev().step_by(60).map(|m| now - TimeDelta::minutes(m));
        ago.map(|at| temperature(at, t)).collect()
    }

    /// Transitions of the rule `rule`: (transition, how many minutes ago, `previous_value`).
    fn transitions(
        events: &[Event],
        rule: &str,
        now: DateTime<Utc>,
    ) -> Vec<(Transition, i64, Option<f32>)> {
        let events = events.iter().filter(|e| e.rule.as_str() == rule);
        events
            .map(|e| {
                let previous = e.cause.trigger().and_then(|t| t.previous_value);
                (e.transition, (now - e.observed_at).num_minutes(), previous)
            })
            .collect()
    }

    /// Downtime longer than a day, an ordinary restart: the rate of the station comes from the
    /// measurements before the downtime. Otherwise until the third report the engine would not know
    /// that the station is hourly and would start a rule with debounce an hour later.
    #[sqlx::test(migrations = "../../migrations")]
    async fn cadence_survives_a_downtime_longer_than_a_day(pool: PgPool) {
        let storage = Storage::from_pool(pool.clone());
        // The rules have been checked before: this is how a working service restarts.
        assert!(start(&storage).await.is_empty());
        let now = this_minute();
        // Warm, then downtime of 24.5 h: less than the horizon, catching up goes in order.
        let before = hourly_minutes_ago(now, 1470..=2070, 5.0);
        storage
            .write(&[station()], &before)
            .await
            .expect("observations");

        let mut engine = loaded(&storage).await.engine;
        let missed = caught_up(hourly_minutes_ago(now, 870..=1410, -5.0));
        // A debounce of 5 minutes, reports once an hour: a transition on the very first one. After
        // a restart the previous checked value of the rule is unknown.
        let frost = transitions(&engine.evaluate(&missed), "frost", now);
        assert_eq!(frost, [(Transition::Started, 1410, None)]);
    }

    /// Downtime longer than the catch-up depth plus a day (here catching up is off, the downtime is
    /// 36 h): the rate of the station comes from the day before the last data in the database and
    /// not before the start of catching up, where there is no data.
    #[sqlx::test(migrations = "../../migrations")]
    async fn cadence_survives_a_downtime_longer_than_the_backfill(pool: PgPool) {
        let storage = Storage::from_pool(pool.clone());
        assert!(start(&storage).await.is_empty());
        let now = this_minute();
        let before = hourly_minutes_ago(now, 36 * 60..=60 * 60, 5.0);
        storage
            .write(&[station()], &before)
            .await
            .expect("observations");

        let mut engine = loaded_within(&storage, TimeDelta::zero()).await.engine;
        let live = Batch {
            observations: vec![temperature(now, -5.0)],
            ..Batch::new(Source::MscSwob)
        };
        // The station is hourly, the debounce is 5 minutes: a transition on the very first report.
        // The previous value is 36 h old, older than the horizon: unknown.
        let frost = transitions(&engine.evaluate(&live), "frost", now);
        assert_eq!(frost, [(Transition::Started, 0, None)]);
    }

    /// A new rule after downtime longer than a day starts from the next measurement: it does not
    /// check those already written that catching up brings again (the overlap), and it knows the
    /// previous value.
    #[sqlx::test(migrations = "../../migrations")]
    async fn new_rule_after_a_long_downtime_starts_with_the_next_measurement(pool: PgPool) {
        let storage = Storage::from_pool(pool.clone());
        let now = this_minute();
        let before = hourly_minutes_ago(now, 1470..=2070, -5.0);
        storage
            .write(&[station()], &before)
            .await
            .expect("observations");
        execute(
            &pool,
            r#"INSERT INTO rule (id, name, definition) VALUES ('cold_now', 'x',
               '{"kind": "threshold", "metric": "temperature", "direction": "below",
                 "threshold": 0}')"#,
        )
        .await;

        let mut engine = loaded(&storage).await.engine;
        // The first one is already in the database.
        let missed = caught_up(hourly_minutes_ago(now, 870..=1470, -5.0));
        let cold = transitions(&engine.evaluate(&missed), "cold_now", now);
        assert_eq!(cold, [(Transition::Started, 1410, Some(-5.0))]);
    }

    /// The writer keeps writing its buffer no longer than its deadline from the moment it noticed
    /// the signal (between write chunks, usually a fraction of a second): the margin up to the
    /// shutdown time is for that and for returning.
    #[test]
    fn writer_stops_within_the_shutdown_timeout() {
        let writer = ventus_storage::WriterConfig::default().shutdown_timeout;
        assert!(
            writer + Duration::from_secs(2) <= SHUTDOWN_TIMEOUT,
            "{writer:?}"
        );
    }

    #[test]
    fn synthetic_and_real_data_do_not_share_a_database() {
        let sources = |names: &[&str]| -> Vec<(String, i64)> {
            names.iter().map(|n| ((*n).to_owned(), 1)).collect()
        };
        let foreign = |names: &[&str], source| {
            foreign_source(&sources(names), source).map(|(name, _)| name.clone())
        };
        assert_eq!(foreign(&[], Source::Synthetic), None);
        assert_eq!(foreign(&[], Source::MscSwob), None);
        assert_eq!(foreign(&["synthetic"], Source::Synthetic), None);
        assert_eq!(foreign(&["msc-swob"], Source::MscSwob), None);
        // A second real source is no obstacle to a real one.
        assert_eq!(foreign(&["dmi", "msc-swob"], Source::MscSwob), None);
        let msc = Some("msc-swob".to_owned());
        assert_eq!(foreign(&["msc-swob", "synthetic"], Source::Synthetic), msc);
        assert_eq!(foreign(&["dmi"], Source::Synthetic), Some("dmi".to_owned()));
        let synthetic = Some("synthetic".to_owned());
        assert_eq!(
            foreign(&["msc-swob", "synthetic"], Source::MscSwob),
            synthetic
        );
    }

    /// A source with a catch-up depth of 7 days whose data ended `last` hours ago; `earlier`:
    /// before the depth, `earlier` hours ago.
    fn covered(now: DateTime<Utc>, last: Option<i64>, earlier: Option<i64>) -> Covered {
        let ago = |hours| now - TimeDelta::hours(hours);
        Covered {
            since: ago(7 * 24),
            minutes: last.map(ago).into_iter().collect(),
            earlier: earlier.map(ago),
        }
    }

    #[test]
    fn several_sources_are_restored_from_the_longest_downtime() {
        let now = Utc::now();
        let horizon = Windows::HORIZON.num_hours();
        let bounds = |last: &[Option<i64>]| {
            let covered: Vec<_> = last.iter().map(|l| covered(now, *l, None)).collect();
            let hours = |t: DateTime<Utc>| (now - t).num_hours();
            (
                hours(windows_from(&covered, now)),
                hours(recent_from(&covered, now)),
            )
        };
        assert_eq!(bounds(&[Some(1), Some(5)]), (5 + horizon, 5 + 24));
        // A new source asks for nothing: its data is not in the database.
        assert_eq!(bounds(&[Some(1), None]), (1 + horizon, 1 + 24));
        assert_eq!(bounds(&[None, None]), (horizon, 24));
        // One disconnected long ago does not make us read everything collected without it.
        let long_off = bounds(&[Some(1), Some(150)]);
        assert_eq!(long_off, (2 * horizon, 1 + horizon + 24));
    }

    /// The directory is written before the first observations, with coordinates.
    #[sqlx::test(migrations = "../../migrations")]
    async fn station_directory_is_written_before_collecting(pool: PgPool) {
        let storage = Storage::from_pool(pool);
        let mut shmu = ventus_collector::shmu::Shmu::new(ventus_collector::shmu::ShmuConfig {
            base_url: "http://localhost:1/".to_owned(),
            window: Duration::from_secs(1_800),
            user_agent: "test".to_owned(),
            request_timeout: Duration::from_secs(1),
        })
        .expect("provider");
        write_stations(&storage, &mut shmu).await.expect("written");
        let stations = storage.station_infos().await.expect("stations");
        assert_eq!(stations.len(), 98);
        let airport = stations.iter().find(|s| s.id.as_str() == "shmu-11816");
        let airport = airport.expect("Bratislava airport");
        assert_eq!((airport.lat, airport.lon), (48.170278, 17.2075));
        // There are no observations, so the source is seen as a new one although its stations are
        // already there.
        let covered = load_covered(&storage, Source::Shmu, TimeDelta::days(7), false).await;
        assert_eq!(covered.expect("covered").missing_from(), None);
    }

    /// The directory is not ours: whether invalid or unavailable, it must not prevent the others
    /// from starting.
    #[sqlx::test(migrations = "../../migrations")]
    async fn bad_station_directory_does_not_stop_the_start(pool: PgPool) {
        struct Directory(Option<StationInfo>);
        impl Provider for Directory {
            fn name(&self) -> &'static str {
                "test"
            }
            fn source(&self) -> Source {
                Source::ESoh
            }
            async fn poll(&mut self) -> Result<Batch, ProviderError> {
                Ok(Batch::new(Source::ESoh))
            }
            fn poll_window(&self) -> TimeDelta {
                TimeDelta::minutes(12)
            }
            async fn fetch(&mut self, _: Span) -> Result<Batch, ProviderError> {
                Ok(Batch::new(Source::ESoh))
            }
            fn fetch_span(&self) -> TimeDelta {
                TimeDelta::minutes(20)
            }
            fn step(&self) -> TimeDelta {
                TimeDelta::minutes(1)
            }
            async fn stations(&mut self) -> Result<Vec<StationInfo>, ProviderError> {
                let station = self.0.take().ok_or(ProviderError::NoData)?;
                Ok(vec![station])
            }
        }
        let storage = Storage::from_pool(pool);
        let mut directory = Directory(Some(StationInfo {
            source: Source::ESoh,
            name: "a\0b".to_owned(),
            ..info("esoh-1")
        }));
        let refused = write_stations(&storage, &mut directory).await;
        refused.expect("the row is refused, the start goes on");
        let unavailable = write_stations(&storage, &mut directory).await;
        unavailable.expect("the source is down, the start goes on");
        assert_eq!(storage.station_infos().await.expect("stations"), []);
    }

    #[test]
    fn windows_reach_back_from_the_first_measurement_to_check() {
        let now = Utc::now();
        let ago = |hours| now - TimeDelta::hours(hours);
        let horizon = Windows::HORIZON.num_hours();
        for (last, earlier, checked_from) in [
            (Some(5), Some(8 * 24), 5),
            // Catching up in order begins no earlier than the horizon.
            (Some(100), Some(8 * 24), horizon),
            (None, Some(8 * 24), horizon),
            // The first run: nothing to catch up on in order.
            (None, None, 0),
        ] {
            assert_eq!(
                windows_from(&[covered(now, last, earlier)], now),
                ago(checked_from + horizon)
            );
        }
    }

    #[test]
    fn recent_measurements_reach_back_from_the_last_collected_data() {
        let now = Utc::now();
        let ago = |hours| now - TimeDelta::hours(hours);
        // A day before the last data, even if it is older than the catch-up horizon.
        for (last, earlier, last_data) in [
            (Some(5), Some(8 * 24), 5),
            (Some(100), Some(8 * 24), 100),
            // Downtime longer than the catch-up depth: there is data only before its start, and the
            // day is counted back from that data and not from the start of catching up (there is no
            // data there).
            (None, Some(9 * 24), 9 * 24),
            // The first run.
            (None, None, 0),
        ] {
            assert_eq!(
                recent_from(&[covered(now, last, earlier)], now),
                ago(last_data + 24)
            );
        }
        // Catching up is off (`WEATHERD_BACKFILL_HOURS=0`), the downtime is 36 hours.
        let off = Covered {
            since: now,
            minutes: Vec::new(),
            earlier: Some(ago(36)),
        };
        assert_eq!(recent_from(std::slice::from_ref(&off), now), ago(36 + 24));
        assert_eq!(
            windows_from(std::slice::from_ref(&off), now),
            now - Windows::HORIZON
        );
    }

    /// After a start the window comes from the measurements in the database: it shows that the rule
    /// is still on, and an edit made while the service was down is checked against it too.
    #[sqlx::test(migrations = "../../migrations")]
    async fn window_rule_continues_from_stored_measurements(pool: PgPool) {
        let storage = Storage::from_pool(pool.clone());
        execute(&pool, COLD_DAY).await;
        assert!(start(&storage).await.is_empty());
        // A day ago it was −1, the rest of the time −5.
        let now = Utc::now();
        let observations: Vec<Observation> = (0..24)
            .map(|hours_ago| {
                let t = if hours_ago == 23 { -1.0 } else { -5.0 };
                temperature(now - TimeDelta::hours(hours_ago), t)
            })
            .collect();
        let written = storage.write(&[station()], &observations).await;
        written.expect("observations");
        let started = Event {
            rule: RuleId::new("cold_day").expect("valid rule id"),
            window: Some(Window {
                aggregate: WindowAggregate::Max,
                secs: 86_400,
            }),
            observed_at: now - TimeDelta::hours(20),
            ..frost_started("msc-a", -1.0)
        };
        storage.write_events(&[started]).await.expect("event");

        let startup = loaded(&storage).await;
        assert!(
            startup.rule_states.changes.is_empty(),
            "confirmed and not stale"
        );

        execute(
            &pool,
            "UPDATE rule SET definition = jsonb_set(definition, '{threshold}', '-3')
             WHERE id = 'cold_day'",
        )
        .await;
        let startup = loaded(&storage).await;
        let closed = &startup.rule_states.changes.closed;
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].cause.reason(), "rule_changed");
        assert_eq!(closed[0].cause.trigger().map(|t| t.value), Some(-1.0));
    }

    // Fast startup: a single pass over the stations restores what was written, checked against the
    // same computed in memory from what was written.

    fn reading(id: &str, at: DateTime<Utc>, i: i64) -> Observation {
        // Metrics come and go: pairs have different numbers of measurements.
        let some = |every: i64, v: f32| (i % every == 0).then_some(v);
        Observation {
            station: StationId::from(id.to_owned()),
            source: Source::MscSwob,
            observed_at: at,
            fetched_at: at + TimeDelta::seconds(30),
            metrics: Metrics {
                temperature: Some(-5.0 + (i % 17) as f32 * 0.5),
                dew_point: some(2, -8.0 + (i % 5) as f32),
                relative_humidity: some(3, 80.0),
                wind_speed: some(1, (i % 13) as f32),
                wind_direction: some(4, (i * 37 % 360) as f32),
                pressure_station: some(5, 1000.0 + (i % 7) as f32),
                pressure_msl: some(60, 1013.0),
                visibility: some(7, 900.0 + (i % 3) as f32 * 100.0),
                precipitation_1h: some(11, 0.2),
            },
        }
    }

    /// Reports of a station with the step `step` over `[from, to]`.
    fn series(id: &str, from: DateTime<Utc>, to: DateTime<Utc>, step: i64) -> Vec<Observation> {
        let mut out = Vec::new();
        let (mut at, mut i) = (from, 0);
        while at <= to {
            out.push(reading(id, at, i));
            at += TimeDelta::minutes(step);
            i += 1;
        }
        out
    }

    fn transition(
        station: &str,
        rule: &str,
        metric: Metric,
        at: DateTime<Utc>,
        cause: Option<f32>,
    ) -> Event {
        Event {
            id: uuid::Uuid::now_v7(),
            rule: RuleId::new(rule).expect("valid rule id"),
            station: StationId::from(station.to_owned()),
            transition: if cause.is_some() {
                Transition::Started
            } else {
                Transition::Ended
            },
            observed_at: at,
            metric,
            window: None,
            cause: cause.map_or(Cause::RuleDisabled, |value| {
                Cause::Threshold(Trigger {
                    value,
                    previous_value: None,
                    threshold: 0.0,
                    fetched_at: at,
                    source: Source::MscSwob,
                })
            }),
        }
    }

    /// What is written in the database.
    struct Written {
        stations: Vec<StationInfo>,
        observations: Vec<Observation>,
        events: Vec<Event>,
    }

    /// A network whose last data is at `last`.
    async fn network(storage: &Storage, last: DateTime<Utc>, future: bool) -> Written {
        let h = TimeDelta::hours;
        let mut observations = Vec::new();
        observations.extend(series("msc-min", last - h(30), last, 1));
        observations.extend(series("msc-ten", last - h(26), last, 10));
        observations.extend(series("msc-hour", last - h(96), last, 60));
        observations.extend(series("msc-busy", last - h(26), last, 1));
        // Went silent: nothing in the pass, but the rules have a state.
        observations.extend(series("msc-silent", last - h(120), last - h(72), 60));
        // A rare one: the pass has fewer than needed, the rest is before it.
        observations.extend(series("msc-sparse", last - h(96), last - h(72), 60));
        for ago in [20, 10, 1] {
            observations.push(reading("msc-sparse", last - h(ago), ago));
        }
        observations.extend(series("msc-off", last - h(96), last - h(72), 60));
        // A single report, in the pass but earlier than a day before the last data: not one of the
        // latest measurements.
        observations.push(reading(
            "msc-edge",
            last - h(24) - TimeDelta::minutes(30),
            0,
        ));
        observations.push(reading("msc-edge", last - h(2), 1));
        // The same for a pair with a rule state that began earlier: this report is one of the
        // latest measurements, from the pass itself and not from the deeper query.
        for (ago, i) in [(h(24) + TimeDelta::minutes(30), 0), (h(2), 1)] {
            observations.push(reading("msc-edge-rule", last - ago, i));
        }
        observations.extend(series("msc-old", last - h(240), last - h(239), 60));
        // In the database order (en_US) and in byte order these stations go differently: the parts
        // are divided by the database order.
        for (k, id) in ["msc-a", "msc-B", "msc-a-b", "msc-ab", "msc-a_c", "msc-Z9"]
            .into_iter()
            .enumerate()
        {
            let from = last - h(26) + TimeDelta::minutes(k as i64 * 7);
            observations.extend(series(id, from, last, 30));
        }
        if future {
            // The clock of the station is 3 minutes fast: the collector accepts such a report.
            observations.push(reading("msc-min", last + TimeDelta::minutes(3), 3));
        }
        let mut stations: Vec<_> = observations
            .iter()
            .map(|o| o.station.as_str().to_owned())
            .collect();
        stations.push("msc-empty".to_owned());
        stations.sort();
        stations.dedup();
        let stations: Vec<_> = stations.iter().map(|id| info(id)).collect();
        storage
            .write(&stations, &observations)
            .await
            .expect("observations");
        // The caught-up past lands in the table after newer rows: the pass gets it later than
        // those.
        let late = series("msc-late", last - h(25), last - h(13), 60);
        let (older, newer) = late.split_at(late.len() / 2);
        for part in [newer, older] {
            storage
                .write(&[info("msc-late")], part)
                .await
                .expect("late observations");
        }
        observations.extend(late.iter().cloned());
        let mut stations = stations;
        stations.push(info("msc-late"));

        use Metric::{Temperature, Visibility};
        let events = [
            transition("msc-silent", "frost", Temperature, last - h(96), Some(-1.0)),
            // Two rules on one pair: search from the earlier one.
            transition("msc-silent", "cold", Temperature, last - h(108), Some(-2.0)),
            // The earlier one comes second: search from it and not from the first.
            transition("msc-silent", "fog", Visibility, last - h(84), Some(800.0)),
            transition("msc-silent", "mist", Visibility, last - h(100), Some(700.0)),
            // A transition within the day: the search still goes from the start of the day.
            transition("msc-hour", "frost", Temperature, last - h(3), Some(-1.0)),
            transition("msc-sparse", "frost", Temperature, last - h(84), Some(0.6)),
            transition(
                "msc-edge-rule",
                "frost",
                Temperature,
                last - h(30),
                Some(-1.0),
            ),
            // The pass alone has enough.
            transition("msc-busy", "frost", Temperature, last - h(120), Some(-1.0)),
            // Disabled: there is no state, nothing deeper is searched.
            transition("msc-off", "frost", Temperature, last - h(84), None),
            // A pair for which the pass has other metrics but not this one.
            transition("msc-hour", "fog", Visibility, last - h(90), Some(900.0)),
            // Stations that are not in the table: before the first one, between the parts and after
            // the last one.
            transition("aaa-ghost", "frost", Temperature, last - h(5), Some(-1.0)),
            transition("msc-h-ghost", "frost", Temperature, last - h(5), Some(-1.0)),
            transition("zzz-ghost", "frost", Temperature, last - h(5), Some(-1.0)),
        ];
        storage.write_events(&events).await.expect("events");
        Written {
            stations,
            observations,
            events: events.to_vec(),
        }
    }

    /// What the startup must read, from what was written and without the database: the last
    /// transition of a pair (by id), the latest observation of a station not older than `hot_from`,
    /// the latest measurements of a pair since `recent_from` (for pairs with a rule state, since
    /// the earliest transition if it is before that) and the windows since `windows_from`.
    fn expected(written: &Written, bounds: Bounds) -> Restored {
        let mut last: HashMap<(StationId, RuleId), Event> = HashMap::new();
        for event in &written.events {
            let pair = (event.station.clone(), event.rule.clone());
            if last.get(&pair).is_none_or(|known| known.id < event.id) {
                last.insert(pair, event.clone());
            }
        }
        let transitions: Vec<Event> = last.into_values().collect();
        let mut since: HashMap<(StationId, Metric), DateTime<Utc>> = HashMap::new();
        for event in transitions.iter().filter(|e| e.cause.trigger().is_some()) {
            let at = since
                .entry((event.station.clone(), event.metric))
                .or_insert(event.observed_at);
            *at = (*at).min(event.observed_at);
        }

        let mut by_time = written.observations.clone();
        by_time.sort_by_key(|o| o.observed_at);
        let mut latest: HashMap<StationId, Observation> = HashMap::new();
        let mut pairs: HashMap<(StationId, Metric), Vec<Measurement>> = HashMap::new();
        let mut windows = Windows::default();
        for obs in &by_time {
            if obs.observed_at >= bounds.hot_from {
                latest.insert(obs.station.clone(), obs.clone());
            }
            if obs.observed_at >= bounds.windows_from {
                windows.insert(&obs.station, obs.observed_at, &obs.metrics);
            }
            for metric in Metric::ALL {
                let Some(value) = metric.get(&obs.metrics) else {
                    continue;
                };
                let pair = (obs.station.clone(), metric);
                let from = since
                    .get(&pair)
                    .map_or(bounds.recent_from, |&at| at.min(bounds.recent_from));
                if obs.observed_at >= from {
                    pairs.entry(pair).or_default().push(Measurement {
                        station: obs.station.clone(),
                        metric,
                        observed_at: obs.observed_at,
                        fetched_at: obs.fetched_at,
                        source: obs.source,
                        value,
                    });
                }
            }
        }
        let limit = ventus_core::RECENT_MEASUREMENTS;
        let recent = pairs
            .into_values()
            .flat_map(|mut values| values.split_off(values.len().saturating_sub(limit)))
            .collect();
        let stations = written
            .stations
            .iter()
            .filter(|s| latest.contains_key(&s.id))
            .cloned()
            .collect();
        Restored {
            transitions,
            stations,
            latest: latest.into_values().collect(),
            windows,
            recent,
        }
    }

    /// The order for comparison: pairs by station and metric (transitions by station and rule),
    /// within a pair the order in which they were read is kept (the sort is stable).
    fn ordered(mut r: Restored) -> Restored {
        r.transitions
            .sort_by(|a, b| (&a.station, &a.rule).cmp(&(&b.station, &b.rule)));
        r.stations.sort_by(|a, b| a.id.cmp(&b.id));
        r.latest.sort_by(|a, b| a.station.cmp(&b.station));
        r.recent
            .sort_by(|a, b| (&a.station, a.metric.name()).cmp(&(&b.station, b.metric.name())));
        r
    }

    async fn restores_what_was_written(
        storage: &Storage,
        written: &Written,
        depth: TimeDelta,
    ) -> Restored {
        let covered = load_covered(storage, Source::MscSwob, depth, false)
            .await
            .expect("covered");
        let bounds = restore_bounds(&[covered], Utc::now());
        let expected = ordered(expected(written, bounds));
        for connections in [1, 3] {
            let got = restore::restore(storage, bounds, connections)
                .await
                .expect("restore");
            let got = ordered(got);
            assert_eq!(
                got.transitions, expected.transitions,
                "connections {connections}"
            );
            assert_eq!(got.stations, expected.stations, "connections {connections}");
            assert_eq!(got.latest, expected.latest, "connections {connections}");
            assert_eq!(got.recent, expected.recent, "connections {connections}");
            assert!(got.windows == expected.windows, "connections {connections}");
        }
        expected
    }

    fn recent_of(restored: &Restored, station: &str) -> usize {
        let station = StationId::from(station.to_owned());
        restored
            .recent
            .iter()
            .filter(|m| m.station == station)
            .count()
    }

    #[sqlx::test(migrations = "../../migrations")]
    async fn one_pass_restores_what_was_written(pool: PgPool) {
        let storage = Storage::from_pool(pool);
        let written = network(&storage, this_minute(), true).await;
        let restored = restores_what_was_written(&storage, &written, TimeDelta::days(7)).await;
        // The check is not vacuous: there are both latest values and pairs read from deeper than
        // the pass.
        assert!(restored.latest.len() > 10);
        assert!(recent_of(&restored, "msc-silent") > 0);
        assert!(recent_of(&restored, "msc-sparse") > 3);
        assert_eq!(recent_of(&restored, "msc-off"), 0);
    }

    /// Downtime of 40 h: the windows and the latest measurements are counted from the last data and
    /// not from "now".
    #[sqlx::test(migrations = "../../migrations")]
    async fn one_pass_restores_after_a_long_downtime(pool: PgPool) {
        let storage = Storage::from_pool(pool);
        let written = network(&storage, this_minute() - TimeDelta::hours(40), false).await;
        let restored = restores_what_was_written(&storage, &written, TimeDelta::days(7)).await;
        assert!(restored.latest.is_empty(), "nothing in a day");
        assert!(recent_of(&restored, "msc-min") > 0);
        assert!(recent_of(&restored, "msc-silent") > 0);
    }

    /// Downtime longer than the catch-up depth: the last data is before its start.
    #[sqlx::test(migrations = "../../migrations")]
    async fn one_pass_restores_after_a_downtime_beyond_the_backfill(pool: PgPool) {
        let storage = Storage::from_pool(pool);
        let written = network(&storage, this_minute() - TimeDelta::hours(40), false).await;
        let restored = restores_what_was_written(&storage, &written, TimeDelta::hours(1)).await;
        assert!(recent_of(&restored, "msc-min") > 0);
    }
}
