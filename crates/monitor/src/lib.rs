//! Station monitor: data delay, data rate, outages of stations, sources and weatherd itself, and
//! sensor faults.
//!
//! It only observes: rules, events and `stale` are not affected. It is a task of its own ([`run`]):
//! it receives the same batches as the writer and the publisher and writes to the database itself
//! and rarely, changed outages and faults once a minute, station rows once an hour. The processor
//! does not wait for it.

mod handle;
mod state;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};
use ventus_core::Batch;
use ventus_storage::{HealthChanges, Storage, StorageError};

pub use handle::{MonitorHandle, QueryError, QueryReceiver, query_channel};
pub use state::{
    MetricHealth, Monitor, OpenFault, OpenOutage, Readings, SourceHealth, SourceStatus,
    StationFilter, StationHealth, StationPage,
};

/// How often to look for silent stations and write the changes: the silence thresholds start at 15
/// minutes.
const CHECK_INTERVAL: Duration = Duration::from_secs(60);
/// How long to wait for the database on shutdown: all of weatherd stops within 9 s.
const STOP_TIMEOUT: Duration = Duration::from_secs(4);

/// What was being written and how it ended: if it failed, we try again.
type Written = (HealthChanges, Result<(), StorageError>);
/// A write in progress.
type Writing = Pin<Box<dyn Future<Output = Written> + Send>>;

/// The monitor loop. Ends when the processor closes the batch channel: writes the unfinished hour
/// and returns.
pub async fn run(
    storage: Storage,
    mut monitor: Monitor,
    mut batches: mpsc::Receiver<Arc<Batch>>,
    QueryReceiver(mut queries): QueryReceiver,
) {
    let mut ticker = interval_at(Instant::now() + CHECK_INTERVAL, CHECK_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Batches are accepted during a write: a hung database must not fill up the channel.
    let mut writing: Option<Writing> = None;
    loop {
        tokio::select! {
            // API requests come last: no matter how many there are, batches and writes do not wait
            // for them.
            biased;
            batch = batches.recv() => match batch {
                Some(batch) => monitor.apply(&batch, Utc::now()),
                None => break,
            },
            _ = ticker.tick() => {
                monitor.check(Utc::now());
                if writing.is_none() {
                    writing = Some(write(storage.clone(), monitor.take_changes()));
                }
            }
            (changes, result) = finished(&mut writing) => {
                writing = None;
                written(&mut monitor, changes, result);
            }
            Some(query) = queries.recv() => query.answer(&monitor, Utc::now()),
        }
    }
    let last = async {
        if writing.is_some() {
            let (changes, result) = finished(&mut writing).await;
            written(&mut monitor, changes, result);
        }
        monitor.finish(Utc::now());
        write(storage, monitor.take_changes()).await.1
    };
    match timeout(STOP_TIMEOUT, last).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::error!(%error, "station health of the last hour not saved"),
        Err(_) => tracing::error!("database is slow, station health of the last hour not saved"),
    }
    tracing::info!("station monitor stops");
}

fn write(storage: Storage, changes: HealthChanges) -> Writing {
    Box::pin(async move {
        let result = storage.record_health(&changes).await;
        (changes, result)
    })
}

/// Waits for the write in progress; if there is none, never completes.
async fn finished(writing: &mut Option<Writing>) -> Written {
    match writing {
        Some(writing) => writing.await,
        None => std::future::pending().await,
    }
}

fn written(monitor: &mut Monitor, changes: HealthChanges, result: Result<(), StorageError>) {
    match result {
        Ok(()) => log_saved(&changes),
        Err(error) => {
            tracing::warn!(%error, "cannot save station health, will retry in a minute");
            monitor.give_back(changes);
        }
    }
}

fn log_saved(changes: &HealthChanges) {
    if changes.hours.is_empty() && changes.outages.is_empty() && changes.faults.is_empty() {
        return;
    }
    let outages_ended = changes.outages.iter().filter(|o| o.end.is_some()).count();
    let faults_ended = changes
        .faults
        .iter()
        .filter(|f| f.ended_at.is_some())
        .count();
    tracing::info!(
        stations = changes.hours.len(),
        outages_started = changes.outages.len() - outages_ended,
        outages_ended,
        faults_started = changes.faults.len() - faults_ended,
        faults_ended,
        "station health saved"
    );
}
