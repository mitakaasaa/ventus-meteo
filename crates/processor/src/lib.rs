//! Hot state (latest values), minute windows of measurements, aggregates over them and the rule
//! engine.
//!
//! A single task ([`run`]) owns the state. Only channels lead outside: batches from the collector
//! and requests from the API through [`ProcessorHandle`]. There are no shared `Mutex`/`RwLock`:
//! this can be turned into several tasks, sharded by station, without a rewrite.

mod minutes;
mod reload;
mod rules;
mod state;
mod window;

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};
use ventus_core::{Batch, Event, Origin, RuleSet, StationId};
use ventus_events::Update;
use ventus_storage::{AppliedRules, Write};

pub use reload::{ReloadRequests, RuleReloader, RuleSource, reload_channel, run_reloader};
pub use rules::RuleEngine;
pub use state::{ApplyStats, Current, CurrentPage, HotState, SourceSummary, Summary};
pub use window::Windows;

/// How many stations can be requested at once, as a list or as a page: 1,000 stations are ~0.4 MB
/// of JSON and a fraction of a millisecond in the processor task.
pub const MAX_STATIONS_PER_QUERY: usize = 1_000;

/// How long the API waits for an answer from the processor.
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);

/// How often to check whether the data behind rule states has gone stale if there are no batches
/// (with a batch the check is immediate). The threshold starts at 20 minutes, more often is
/// pointless.
const REFRESH_INTERVAL: Duration = Duration::from_secs(60);
/// How often to log the work counters ([`Stats`]).
const STATS_INTERVAL: Duration = Duration::from_secs(60);

enum Query {
    /// Stations as a list.
    Current {
        stations: Vec<StationId>,
        reply: oneshot::Sender<Vec<Current>>,
    },
    /// A page of stations in the order of ids.
    Page {
        after: Option<StationId>,
        limit: usize,
        reply: oneshot::Sender<CurrentPage>,
    },
    Summary {
        reply: oneshot::Sender<Summary>,
    },
    /// Replace the set of rules of the rule engine.
    ReloadRules {
        set: RuleSet,
        reply: oneshot::Sender<Result<(), QueryError>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum QueryError {
    /// The request queue is full (or, when replacing the rules, the channel of the writer or the
    /// publisher): the processor is overloaded.
    #[error("processor is busy")]
    Busy,
    /// The processor has stopped or did not answer in time.
    #[error("processor is unavailable")]
    Unavailable,
}

/// Access to the hot state for the API. Cheap to clone.
#[derive(Clone)]
pub struct ProcessorHandle {
    tx: mpsc::Sender<Query>,
}

impl ProcessorHandle {
    /// Current observations of the listed stations, in the order of the list. Unknown stations and
    /// stations without observations are left out.
    pub async fn current(&self, stations: Vec<StationId>) -> Result<Vec<Current>, QueryError> {
        self.ask(|reply| Query::Current { stations, reply }).await
    }

    /// A page of current observations: up to `limit` (at most [`MAX_STATIONS_PER_QUERY`]) stations
    /// by ascending id after `after` ([`HotState::page`]).
    pub async fn current_page(
        &self,
        after: Option<StationId>,
        limit: usize,
    ) -> Result<CurrentPage, QueryError> {
        let limit = limit.min(MAX_STATIONS_PER_QUERY);
        self.ask(|reply| Query::Page {
            after,
            limit,
            reply,
        })
        .await
    }

    pub async fn summary(&self) -> Result<Summary, QueryError> {
        self.ask(|reply| Query::Summary { reply }).await
    }

    /// Replaces the set of rules. On an error the set may still have been applied (the answer was
    /// late): the request has to be repeated, a repeat changes nothing.
    pub async fn reload_rules(&self, set: RuleSet) -> Result<(), QueryError> {
        self.ask(|reply| Query::ReloadRules { set, reply }).await?
    }

    async fn ask<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<T>) -> Query,
    ) -> Result<T, QueryError> {
        let (reply, rx) = oneshot::channel();
        // Overflow policy: do not wait, refuse at once (the API answers 503). Waiting in a queue
        // would only pile up hung HTTP requests.
        self.tx.try_send(make(reply)).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => QueryError::Busy,
            mpsc::error::TrySendError::Closed(_) => QueryError::Unavailable,
        })?;
        match tokio::time::timeout(QUERY_TIMEOUT, rx).await {
            Ok(Ok(value)) => Ok(value),
            _ => Err(QueryError::Unavailable),
        }
    }
}

/// Creates the request channel. `capacity` is how many API requests may wait in the queue.
pub fn query_channel(capacity: usize) -> (ProcessorHandle, QueryReceiver) {
    let (tx, rx) = mpsc::channel(capacity);
    (ProcessorHandle { tx }, QueryReceiver(rx))
}

/// The receiving side of the request channel; passed to [`run`].
pub struct QueryReceiver(mpsc::Receiver<Query>);

/// Where the processor forwards batches after applying them to the hot state, and rule events.
/// `None`: the output is off. The channels are bounded, on overflow the message is dropped with an
/// `error`: the processor waits for neither the database, nor the broker, nor the monitor.
///
/// All outputs share one batch (`Arc`): the processor does not copy it (the hot path has no
/// allocations except the `Arc` itself, one per batch). If the writer gets a batch while the
/// publisher or the monitor still holds it, the writer makes a copy, in its own task.
#[derive(Debug, Default)]
pub struct Outputs {
    /// Database writer: the whole batch, including observations that are outdated for the hot state
    /// (history needs late records), and rule events. Except [`Origin::Preview`]: those
    /// measurements will come again.
    pub storage: Option<mpsc::Sender<Write>>,
    /// MQTT publisher: the whole batch too (it decides for each metric whether the value is newer)
    /// and rule events.
    pub publisher: Option<mpsc::Sender<Update>>,
    /// Station monitor (`ventus-monitor`): every batch, including empty ones and
    /// [`Origin::Preview`]: they show whether the source responds.
    pub monitor: Option<mpsc::Sender<Arc<Batch>>>,
}

impl Outputs {
    /// Hands a processed batch to every output that needs it.
    fn send_batch(&self, batch: Batch) {
        let batch = Arc::new(batch);
        if let Some(monitor) = &self.monitor {
            send_to_monitor(monitor, &batch);
        }
        // An empty live batch is news too: catching up is over.
        if let Some(publisher) = &self.publisher
            && (!batch.is_empty() || batch.origin == Origin::Live)
        {
            send_to_publisher(publisher, &batch);
        }
        if let Some(storage) = &self.storage
            && !batch.is_empty()
            && batch.origin != Origin::Preview
        {
            send_to_storage(storage, batch);
        }
    }

    /// Rule events caused by one batch (in the order of creation): to the database and to MQTT, as
    /// a single message in each channel, after the batch itself.
    ///
    /// The events already have ids, the same in both outputs: a consumer that received an event
    /// over MQTT will find the same one in `/v1/events`. The copy for the second output is per
    /// event, not per batch: events are few.
    pub fn emit_events(&self, events: Vec<Event>) {
        if events.is_empty() {
            return;
        }
        let count = events.len();
        if let Some(storage) = &self.storage {
            match storage.try_send(Write::Events(events.clone())) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    tracing::error!(count, "storage channel full, events not persisted");
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    tracing::error!(count, "storage writer stopped, events not persisted");
                }
            }
        }
        if let Some(publisher) = &self.publisher {
            match publisher.try_send(Update::Events(events)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    tracing::error!(count, "publisher channel full, events not published");
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    tracing::error!(count, "publisher stopped, events not published");
                }
            }
        }
    }
}

/// The processor loop. Ends on the stop signal (`stop` became `true`) or when the batch channel is
/// closed. The channels in [`Outputs`] close with it: the writer and the publisher see that and
/// finish by themselves.
///
/// After the signal the processor lets nothing new out: it finishes the batch that is already being
/// checked (the engine cannot be interrupted) but sends neither the batch nor its events anywhere,
/// and drops the ones received but not started (`info` with their number). They are neither in the
/// database nor in MQTT, and the next start will find their minutes to be a gap and catch up, as if
/// the collector had stopped a little earlier. Otherwise a shutdown in the middle of catching up
/// would work through the whole channel (with 30k stations a catch-up chunk is 2–3.5 s of engine
/// work, and the channel holds up to four) and would add writes that the writer cannot finish
/// before the shutdown ends.
///
/// Someone may still hold a [`ProcessorHandle`] (an HTTP client sent half of a request and went
/// silent). We do not wait for them: requests get [`QueryError::Unavailable`], otherwise the
/// writer's buffer and the publisher's events would remain unsent.
pub async fn run(
    mut state: HotState,
    mut engine: RuleEngine,
    mut batches: mpsc::Receiver<Batch>,
    queries: QueryReceiver,
    outputs: Outputs,
    stop: watch::Receiver<bool>,
) {
    let stopped = stop.clone();
    let stopping = stop_requested(stop);
    tokio::pin!(stopping);
    let mut queries = queries.0;
    let mut queries_open = true;
    // The first check is not immediate: the publisher already knows the state at startup.
    let mut refresh_ticker = ticker(REFRESH_INTERVAL);
    let mut stats_ticker = ticker(STATS_INTERVAL);
    let mut work = Stats::new();

    loop {
        tokio::select! {
            // The report comes first: it is cheap and once a minute, while under load batches are
            // always ready and the last branches would never get their turn. Then batches: if both
            // queues are non-empty, an API response must take the data that has already arrived
            // into account.
            biased;
            _ = stats_ticker.tick() => work.report(),
            // Before batches: otherwise, while the channel is not empty, the signal would wait for
            // all of them.
            () = &mut stopping => {
                drop_unprocessed(&mut batches);
                break;
            }
            batch = batches.recv() => match batch {
                Some(batch) => {
                    let started = std::time::Instant::now();
                    let observations = batch.observations.len();
                    apply(&mut state, &batch);
                    // Fresh values ahead of catching up: in the database they would look like
                    // "everything is collected", and they would move the rule windows past what has
                    // not been checked yet.
                    let events = if batch.origin == Origin::Preview {
                        Vec::new()
                    } else {
                        engine.evaluate(&batch)
                    };
                    // The signal came during the check: the result goes where the others go.
                    if *stopped.borrow() {
                        tracing::info!(
                            observations,
                            events = events.len(),
                            "stopping: batch in progress not sent on"
                        );
                        drop_unprocessed(&mut batches);
                        break;
                    }
                    outputs.send_batch(batch);
                    // Events of a batch come after it, as a single message to each output.
                    work.events += events.len() as u64;
                    outputs.emit_events(events);
                    work.observations += observations as u64;
                    work.batch.add(started.elapsed());
                    work.refresh.measure(|| refresh(&mut engine, &outputs, Utc::now()));
                }
                None => break,
            },
            _ = refresh_ticker.tick() => {
                work.refresh.measure(|| refresh(&mut engine, &outputs, Utc::now()));
            }
            query = queries.recv(), if queries_open => match query {
                Some(query) => {
                    work.query.measure(|| answer(&state, &mut engine, &outputs, query));
                }
                None => queries_open = false,
            },
        }
    }
    // The last, incomplete period.
    work.report();
    tracing::info!("processor stops");
}

/// Ticks every `period`, for the first time after a whole period. If a tick comes late, the next
/// one is a period after it, not a series of ticks that catches up.
fn ticker(period: Duration) -> Interval {
    let mut ticker = interval_at(Instant::now() + period, period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

/// Applies a batch to the hot state and logs what came of it.
fn apply(state: &mut HotState, batch: &Batch) {
    let stats = state.apply(batch, Utc::now());
    tracing::debug!(
        observations = batch.observations.len(),
        replaced = stats.replaced,
        merged = stats.merged,
        stale = stats.stale,
        unknown_station = stats.unknown_station,
        "batch applied"
    );
    if stats.unknown_station > 0 {
        tracing::warn!(
            count = stats.unknown_station,
            "observations for stations without metadata"
        );
    }
}

/// Waits for the stop signal. If the sender disappeared without a signal, it is not the one to stop
/// us: from then on the processor lives while the batch channel is open.
async fn stop_requested(mut stop: watch::Receiver<bool>) {
    if stop.wait_for(|&stop| stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Shutdown: accepts no new batches (the collector, if it is still waiting for space, gets a
/// refusal) and drops the ones received.
fn drop_unprocessed(batches: &mut mpsc::Receiver<Batch>) {
    batches.close();
    let (mut dropped, mut observations) = (0usize, 0usize);
    while let Ok(batch) = batches.try_recv() {
        dropped += 1;
        observations += batch.observations.len();
    }
    if dropped > 0 {
        tracing::info!(
            batches = dropped,
            observations,
            "stopping: unprocessed batches dropped, the next start collects them again"
        );
    }
}

/// How much work was done since the last report: for load measurements and in operation. Time is
/// taken by the clock before and after, without allocations.
#[derive(Debug)]
struct Stats {
    /// Start of the period.
    since: std::time::Instant,
    observations: u64,
    events: u64,
    /// Batches: hot state, rules, sending to the outputs (without `refresh`).
    batch: Timing,
    /// Staleness checks: after every batch and by the timer.
    refresh: Timing,
    /// API requests and rule replacement.
    query: Timing,
}

impl Stats {
    /// Zero counters of a period that starts now.
    fn new() -> Self {
        Self {
            since: std::time::Instant::now(),
            observations: 0,
            events: 0,
            batch: Timing::default(),
            refresh: Timing::default(),
            query: Timing::default(),
        }
    }

    /// Logs the period and starts the next one.
    fn report(&mut self) {
        let done = std::mem::replace(self, Self::new());
        tracing::info!(
            period_ms = u64::try_from(done.since.elapsed().as_millis()).unwrap_or(u64::MAX),
            batches = done.batch.count,
            observations = done.observations,
            events = done.events,
            batch_us = micros(done.batch.total),
            batch_max_us = micros(done.batch.max),
            refreshes = done.refresh.count,
            refresh_us = micros(done.refresh.total),
            refresh_max_us = micros(done.refresh.max),
            queries = done.query.count,
            query_us = micros(done.query.total),
            query_max_us = micros(done.query.max),
            "processor stats"
        );
    }
}

/// How many times, how long in total and how long at most.
#[derive(Debug, Default, Clone, Copy)]
struct Timing {
    count: u64,
    total: Duration,
    max: Duration,
}

impl Timing {
    /// Does the work and counts how long it took.
    fn measure(&mut self, work: impl FnOnce()) {
        let started = std::time::Instant::now();
        work();
        self.add(started.elapsed());
    }

    fn add(&mut self, elapsed: Duration) {
        self.count += 1;
        self.total += elapsed;
        self.max = self.max.max(elapsed);
    }
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

/// A batch for the station monitor. A dropped one costs only its figures: the monitor does not
/// affect data and events.
fn send_to_monitor(monitor: &mpsc::Sender<Arc<Batch>>, batch: &Arc<Batch>) {
    let observations = batch.observations.len();
    match monitor.try_send(Arc::clone(batch)) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => {
            tracing::error!(observations, "monitor channel full, batch not counted");
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::error!(observations, "station monitor stopped, batch not counted");
        }
    }
}

/// Overflow policy: the batch is dropped with an `error` in the log, the processor does not wait.
/// The hot state and the API matter more than history; the writer has a buffer of its own, so a
/// full channel means that the writer hangs, and waiting for it is pointless.
fn send_to_storage(storage: &mpsc::Sender<Write>, batch: Arc<Batch>) {
    let observations = batch.observations.len();
    match storage.try_send(Write::Batch(batch)) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => {
            tracing::error!(observations, "storage channel full, batch not persisted");
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::error!(observations, "storage writer stopped, batch not persisted");
        }
    }
}

/// Overflow policy as for storage: the update is dropped with an `error`. The publisher does not
/// wait for the broker (it accumulates by itself, with conflation), so a full channel means that it
/// hangs.
fn send_to_publisher(publisher: &mpsc::Sender<Update>, batch: &Arc<Batch>) {
    let observations = batch.observations.len();
    match publisher.try_send(Update::Batch(Arc::clone(batch))) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => {
            tracing::error!(observations, "publisher channel full, mqtt update dropped");
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::error!(observations, "publisher stopped, mqtt update dropped");
        }
    }
}

/// Tells the publisher which rule states have gone stale or are confirmed again. Space in the
/// channel is taken before the computation: the engine considers what it reported as known, and
/// with a full channel the change would be lost, while this way it stays until the next check.
fn refresh(engine: &mut RuleEngine, outputs: &Outputs, now: DateTime<Utc>) {
    let Some(publisher) = &outputs.publisher else {
        return;
    };
    let Ok(permit) = publisher.try_reserve() else {
        tracing::warn!("publisher channel full or closed, freshness check postponed");
        return;
    };
    let changes = engine.refresh(now);
    if !changes.is_empty() {
        tracing::debug!(changes = changes.len(), "rule states changed freshness");
        permit.send(Update::Freshness(changes));
    }
}

/// Replaces the set of rules and passes the result to both outputs. If at least one of them has no
/// space, the engine is left alone: changes appear once, and dropped ones cannot be repeated.
fn reload_rules(
    engine: &mut RuleEngine,
    outputs: &Outputs,
    set: RuleSet,
    now: DateTime<Utc>,
) -> Result<(), QueryError> {
    let storage = reserve(outputs.storage.as_ref())?;
    let publisher = reserve(outputs.publisher.as_ref())?;
    let rules = set.rules.clone();
    let broken = set.broken.len();
    let changes = engine.reload(set, now);
    tracing::info!(
        rules = rules.len(),
        broken,
        closed_rule_states = changes.closed.len(),
        retired_rule_states = changes.retired.len(),
        "rules reloaded"
    );
    if let Some(permit) = storage {
        // Even without closed states: the database has to note which definitions we work with.
        permit.send(Write::RuleChanges(AppliedRules {
            closed: changes.closed.clone(),
            rules,
        }));
    }
    if let Some(permit) = publisher
        && !changes.is_empty()
    {
        permit.send(Update::Rules(changes));
    }
    Ok(())
}

/// Space in the channel; `None`: the output is off.
fn reserve<T>(
    channel: Option<&mpsc::Sender<T>>,
) -> Result<Option<mpsc::Permit<'_, T>>, QueryError> {
    let permit = channel.map(mpsc::Sender::try_reserve).transpose();
    permit.map_err(|e| match e {
        mpsc::error::TrySendError::Full(()) => QueryError::Busy,
        mpsc::error::TrySendError::Closed(()) => QueryError::Unavailable,
    })
}

fn answer(state: &HotState, engine: &mut RuleEngine, outputs: &Outputs, query: Query) {
    // A send error means that whoever asked has already left (timeout): there is no one to answer.
    match query {
        Query::Current { stations, reply } => {
            let found = stations.iter().filter_map(|id| state.current(id)).collect();
            let _ = reply.send(found);
        }
        Query::Page {
            after,
            limit,
            reply,
        } => {
            let _ = reply.send(state.page(after.as_ref(), limit));
        }
        Query::Summary { reply } => {
            let _ = reply.send(state.summary());
        }
        Query::ReloadRules { set, reply } => {
            let _ = reply.send(reload_rules(engine, outputs, set, Utc::now()));
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use tokio::task::JoinHandle;
    use ventus_core::{
        Cause, Direction, Metric, Metrics, Observation, Rule, RuleId, RuleSpec, Source,
        StationAliases, StationInfo, ThresholdSpec, Transition, Trigger,
    };

    use super::*;

    /// A processor without a stop signal: lives while the batch channel is open.
    fn until_closed(
        state: HotState,
        engine: RuleEngine,
        batches: mpsc::Receiver<Batch>,
        queries: QueryReceiver,
        outputs: Outputs,
    ) -> impl Future<Output = ()> {
        run(
            state,
            engine,
            batches,
            queries,
            outputs,
            watch::channel(false).1,
        )
    }

    /// A running processor without a monitor and the other ends of its channels.
    struct Running {
        batches: mpsc::Sender<Batch>,
        handle: ProcessorHandle,
        storage: mpsc::Receiver<Write>,
        publisher: mpsc::Receiver<Update>,
        task: JoinHandle<()>,
    }

    fn start(engine: RuleEngine) -> Running {
        let (batches, batch_rx) = mpsc::channel(4);
        let (handle, queries) = query_channel(8);
        let (storage_tx, storage) = mpsc::channel(8);
        let (publisher_tx, publisher) = mpsc::channel(8);
        let outputs = Outputs {
            storage: Some(storage_tx),
            publisher: Some(publisher_tx),
            ..Outputs::default()
        };
        let state = HotState::default();
        let task = tokio::spawn(until_closed(state, engine, batch_rx, queries, outputs));
        Running {
            batches,
            handle,
            storage,
            publisher,
            task,
        }
    }

    async fn stops(task: JoinHandle<()>) {
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("processor stops in time")
            .expect("no panic");
    }

    async fn send(batches: &mpsc::Sender<Batch>, batch: Batch) {
        batches.send(batch).await.expect("processor running");
    }

    fn batch(id: &str, temp: f32) -> Batch {
        let at = Utc
            .with_ymd_and_hms(2026, 12, 6, 18, 0, 0)
            .single()
            .expect("valid time");
        Batch {
            stations: vec![StationInfo {
                id: StationId::new("msc", id),
                source: Source::MscSwob,
                name: id.to_owned(),
                lat: 45.0,
                lon: -75.0,
                elevation: None,
                aliases: StationAliases::default(),
            }],
            observations: vec![Observation {
                station: StationId::new("msc", id),
                source: Source::MscSwob,
                observed_at: at,
                fetched_at: at,
                metrics: Metrics {
                    temperature: Some(temp),
                    ..Metrics::default()
                },
            }],
            ..Batch::new(Source::MscSwob)
        }
    }

    #[tokio::test]
    async fn answers_queries_from_applied_batches_and_stops() {
        let Running {
            batches,
            handle,
            mut storage,
            mut publisher,
            task,
        } = start(RuleEngine::default());

        send(&batches, batch("a", 1.5)).await;
        send(&batches, batch("b", 2.5)).await;

        let all = handle.current_page(None, 10).await.expect("answer");
        assert_eq!(all.data.len(), 2);
        assert!(!all.has_more);
        let rest = handle.current_page(Some(StationId::new("msc", "a")), 10);
        let rest = rest.await.expect("answer");
        assert_eq!(rest.data.len(), 1);
        assert_eq!(rest.data[0].station.id.as_str(), "msc-b");

        // Every batch went both to storage and to the publisher as a whole: the same one, without a
        // copy.
        let Some(Write::Batch(forwarded)) = storage.recv().await else {
            panic!("batch expected");
        };
        assert_eq!(forwarded.stations[0].id.as_str(), "msc-a");
        assert!(storage.recv().await.is_some());
        let Some(Update::Batch(published)) = publisher.recv().await else {
            panic!("batch expected");
        };
        assert!(
            Arc::ptr_eq(&published, &forwarded),
            "batch must not be copied"
        );
        assert!(publisher.recv().await.is_some());

        let one = handle
            .current(vec![
                StationId::new("msc", "b"),
                StationId::new("msc", "zzz"),
            ])
            .await
            .expect("answer");
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].observation.metrics.temperature, Some(2.5));

        assert_eq!(handle.summary().await.expect("answer").stations, 2);

        // The collector has stopped: the processor ends although the API still holds a handle.
        drop(batches);
        stops(task).await;
        assert!(storage.recv().await.is_none(), "writer can stop too");
        let after = handle.current_page(None, 10).await;
        assert_eq!(after.expect_err("stopped"), QueryError::Unavailable);
    }

    /// Frost: below `threshold`, hysteresis 0.5.
    fn frost(threshold: f32) -> Rule {
        Rule {
            id: RuleId::new("frost").expect("valid rule id"),
            spec: RuleSpec::Threshold(ThresholdSpec {
                metric: Metric::Temperature,
                direction: Direction::Below,
                threshold,
                hysteresis: 0.5,
                debounce_secs: 0,
                cooldown_secs: 0,
                stations: None,
            }),
        }
    }

    fn rules(rules: Vec<Rule>) -> RuleSet {
        RuleSet {
            rules,
            ..RuleSet::default()
        }
    }

    /// Fresh values ahead of catching up are visible at once, but they reach the database and the
    /// rules only in order.
    #[tokio::test]
    async fn preview_updates_current_values_only() {
        let (batch_tx, batch_rx) = mpsc::channel(4);
        let (handle, queries) = query_channel(8);
        let (storage_tx, mut storage_rx) = mpsc::channel(8);
        let (publisher_tx, mut publisher_rx) = mpsc::channel(8);
        let (monitor_tx, mut monitor_rx) = mpsc::channel(8);
        tokio::spawn(until_closed(
            HotState::default(),
            RuleEngine::new(vec![frost(0.0)]),
            batch_rx,
            queries,
            Outputs {
                storage: Some(storage_tx),
                publisher: Some(publisher_tx),
                monitor: Some(monitor_tx),
            },
        ));
        let send_from = async |origin| {
            let batch = Batch {
                origin,
                ..batch("a", -5.0)
            };
            send(&batch_tx, batch).await;
            handle.summary().await.expect("answer")
        };

        let summary = send_from(Origin::Preview).await;
        assert!(summary.catching_up && summary.newest_observed_at.is_some());
        let current = handle.current(vec![StationId::new("msc", "a")]).await;
        let current = current.expect("answer");
        assert_eq!(current[0].observation.metrics.temperature, Some(-5.0));
        let Ok(Update::Batch(published)) = publisher_rx.try_recv() else {
            panic!("batch expected");
        };
        assert_eq!(published.origin, Origin::Preview);
        assert!(!matches!(publisher_rx.try_recv(), Ok(Update::Events(_))));
        assert!(storage_rx.try_recv().is_err(), "not for history");
        // The monitor gets everything: this batch shows that the source responds.
        let seen = monitor_rx.try_recv().expect("batch for the monitor");
        assert_eq!(seen.origin, Origin::Preview);

        // The same measurements when catching up reached them.
        assert!(send_from(Origin::CatchUp).await.catching_up);
        assert!(matches!(storage_rx.try_recv(), Ok(Write::Batch(_))));
        let Ok(Write::Events(events)) = storage_rx.try_recv() else {
            panic!("events expected");
        };
        assert_eq!(events.len(), 1);
        assert!(send_from(Origin::History).await.catching_up);
        assert!(!send_from(Origin::Live).await.catching_up);
    }

    #[tokio::test]
    async fn reloaded_rules_go_to_both_outputs_and_work_at_once() {
        let Running {
            batches,
            handle,
            mut storage,
            mut publisher,
            ..
        } = start(RuleEngine::new(vec![frost(0.0)]));
        send(&batches, batch("a", -1.5)).await;
        // An answer to the request means that the batch has been processed.
        handle.summary().await.expect("answer");

        let colder = rules(vec![frost(-10.0)]);
        handle.reload_rules(colder.clone()).await.expect("applied");
        let mut stored = Vec::new();
        while let Ok(write) = storage.try_recv() {
            stored.push(write);
        }
        let Some(Write::RuleChanges(AppliedRules { closed, rules })) = stored.pop() else {
            panic!("rule changes expected last: {stored:?}");
        };
        assert_eq!(rules, colder.rules);
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].cause.reason(), "rule_changed");
        let mut published = Vec::new();
        while let Ok(update) = publisher.try_recv() {
            published.push(update);
        }
        let Some(Update::Rules(changes)) = published.pop() else {
            panic!("rule changes expected last: {published:?}");
        };
        assert_eq!(changes.closed, closed, "same events with the same ids");

        // The same set again: nothing to publish, and the database gets only a mark that it was
        // applied.
        handle.reload_rules(colder).await.expect("applied");
        assert!(publisher.try_recv().is_err());
        let Ok(Write::RuleChanges(again)) = storage.try_recv() else {
            panic!("rule changes expected");
        };
        assert!(again.closed.is_empty());
    }

    /// The monitor hangs: batches go past it, the other outputs get everything.
    #[tokio::test]
    async fn stuck_monitor_does_not_hold_the_rest() {
        let (batch_tx, batch_rx) = mpsc::channel(4);
        let (_handle, queries) = query_channel(8);
        let (storage_tx, mut storage_rx) = mpsc::channel(8);
        let (monitor_tx, mut monitor_rx) = mpsc::channel(1);
        let outputs = Outputs {
            storage: Some(storage_tx),
            monitor: Some(monitor_tx),
            ..Outputs::default()
        };
        for _ in 0..3 {
            batch_tx.send(batch("a", 1.0)).await.expect("room");
        }
        drop(batch_tx);
        let engine = RuleEngine::default();
        until_closed(HotState::default(), engine, batch_rx, queries, outputs).await;
        for _ in 0..3 {
            assert!(matches!(storage_rx.recv().await, Some(Write::Batch(_))));
        }
        assert!(monitor_rx.recv().await.is_some());
        assert!(monitor_rx.recv().await.is_none(), "the rest was dropped");
    }

    /// An engine with frost that has started and outputs with a publisher channel for one message.
    fn started_frost() -> (RuleEngine, Outputs, mpsc::Receiver<Update>) {
        let mut engine = RuleEngine::new(vec![frost(0.0)]);
        assert_eq!(engine.evaluate(&batch("a", -1.5)).len(), 1);
        let (publisher_tx, publisher_rx) = mpsc::channel(1);
        let outputs = Outputs {
            publisher: Some(publisher_tx),
            ..Outputs::default()
        };
        (engine, outputs, publisher_rx)
    }

    #[test]
    fn rules_are_not_reloaded_while_an_output_is_full() {
        let (mut engine, outputs, mut publisher_rx) = started_frost();
        let publisher = outputs.publisher.as_ref().expect("enabled");
        publisher
            .try_send(Update::Events(Vec::new()))
            .expect("one slot");

        let none = RuleSet::default;
        let result = reload_rules(&mut engine, &outputs, none(), Utc::now());
        assert_eq!(result, Err(QueryError::Busy));

        // There is space again: the closing was not lost.
        publisher_rx.try_recv().expect("filler");
        let result = reload_rules(&mut engine, &outputs, none(), Utc::now());
        assert_eq!(result, Ok(()));
        let Ok(Update::Rules(changes)) = publisher_rx.try_recv() else {
            panic!("rule changes expected");
        };
        assert_eq!((changes.closed.len(), changes.retired.len()), (1, 1));
    }

    #[test]
    fn staleness_waits_for_the_publisher_instead_of_being_lost() {
        let (mut engine, outputs, mut publisher_rx) = started_frost();
        let publisher = outputs.publisher.as_ref().expect("enabled");
        publisher
            .try_send(Update::Events(Vec::new()))
            .expect("one slot");
        refresh(&mut engine, &outputs, Utc::now());
        publisher_rx.try_recv().expect("filler");
        assert!(publisher_rx.try_recv().is_err(), "no place, nothing sent");

        refresh(&mut engine, &outputs, Utc::now());
        let Ok(Update::Freshness(changes)) = publisher_rx.try_recv() else {
            panic!("freshness expected");
        };
        assert!(changes[0].stale_since.is_some());
        refresh(&mut engine, &outputs, Utc::now());
        assert!(publisher_rx.try_recv().is_err(), "nothing new to report");
    }

    #[tokio::test]
    async fn rule_transition_goes_after_its_batch_to_both_outputs() {
        let Running {
            batches,
            handle,
            mut storage,
            mut publisher,
            task,
        } = start(RuleEngine::new(vec![frost(0.0)]));

        send(&batches, batch("a", -1.5)).await;
        assert!(matches!(storage.recv().await, Some(Write::Batch(_))));
        let Some(Write::Events(stored)) = storage.recv().await else {
            panic!("events expected after the batch");
        };
        assert!(matches!(publisher.recv().await, Some(Update::Batch(_))));
        let Some(Update::Events(published)) = publisher.recv().await else {
            panic!("events expected after the batch");
        };
        assert_eq!(stored.len(), 1);
        assert_eq!(stored, published, "same events with the same ids");
        assert_eq!(stored[0].station.as_str(), "msc-a");
        assert_eq!(stored[0].cause.trigger().map(|t| t.value), Some(-1.5));

        // A batch without a transition: no events, only the batch itself.
        send(&batches, batch("a", -2.0)).await;
        assert!(matches!(storage.recv().await, Some(Write::Batch(_))));
        drop(batches);
        drop(handle);
        stops(task).await;
        assert!(
            storage.recv().await.is_none(),
            "no events for the second batch"
        );
    }

    /// An empty live batch means that catching up is over: the publisher waits for it to send what
    /// it has accumulated, and there is nothing to write to the database.
    #[tokio::test]
    async fn empty_live_batch_ends_the_catch_up() {
        let Running {
            batches,
            handle,
            mut storage,
            mut publisher,
            ..
        } = start(RuleEngine::default());

        let past = Batch {
            origin: Origin::CatchUp,
            ..batch("a", 1.0)
        };
        for batch in [past, Batch::new(Source::MscSwob)] {
            send(&batches, batch).await;
        }
        for origin in [Origin::CatchUp, Origin::Live] {
            let update = tokio::time::timeout(Duration::from_secs(1), publisher.recv()).await;
            let Ok(Some(Update::Batch(batch))) = update else {
                panic!("batch expected");
            };
            assert_eq!(batch.origin, origin);
        }
        assert!(!handle.summary().await.expect("answer").catching_up);
        drop(batches);
        assert!(matches!(storage.recv().await, Some(Write::Batch(_))));
        assert!(storage.recv().await.is_none());
    }

    /// On the stop signal the batches received but not started are dropped, they reach neither the
    /// database nor MQTT, and the collector that is still waiting for space in the channel gets a
    /// refusal.
    #[tokio::test]
    async fn stop_drops_batches_not_yet_started() {
        let (batch_tx, batch_rx) = mpsc::channel(4);
        let (_handle, queries) = query_channel(8);
        let (storage_tx, mut storage_rx) = mpsc::channel(8);
        let (publisher_tx, mut publisher_rx) = mpsc::channel(8);
        let (stop_tx, stop) = watch::channel(false);
        // Batches are in the channel before the signal: the processor has not been started yet.
        for id in ["a", "b", "c"] {
            batch_tx.send(batch(id, 1.0)).await.expect("room");
        }
        stop_tx.send(true).expect("receiver alive");
        let outputs = Outputs {
            storage: Some(storage_tx),
            publisher: Some(publisher_tx),
            ..Outputs::default()
        };
        let (state, engine) = (HotState::default(), RuleEngine::default());
        let task = tokio::spawn(run(state, engine, batch_rx, queries, outputs, stop));
        stops(task).await;
        assert!(storage_rx.recv().await.is_none(), "nothing written");
        assert!(publisher_rx.recv().await.is_none(), "nothing published");
        assert!(batch_tx.send(batch("d", 1.0)).await.is_err());
    }

    #[tokio::test]
    async fn full_output_channels_do_not_block_processor() {
        let (batch_tx, batch_rx) = mpsc::channel(4);
        let (handle, queries) = query_channel(8);
        // The storage channel holds 1 batch, and no one reads it.
        let (storage_tx, _storage_rx) = mpsc::channel(1);
        // The publisher channel holds 1 update, and no one reads it either.
        let (publisher_tx, _publisher_rx) = mpsc::channel(1);
        let task = tokio::spawn(until_closed(
            HotState::default(),
            RuleEngine::default(),
            batch_rx,
            queries,
            Outputs {
                storage: Some(storage_tx),
                publisher: Some(publisher_tx),
                ..Outputs::default()
            },
        ));

        for (i, id) in ["a", "b", "c"].into_iter().enumerate() {
            send(&batch_tx, batch(id, i as f32)).await;
        }
        let page = handle.current_page(None, 10).await.expect("answer");
        assert_eq!(page.data.len(), 3);

        drop(batch_tx);
        drop(handle);
        stops(task).await;
    }

    #[test]
    fn events_go_to_storage_and_publisher_with_the_same_ids() {
        let (storage_tx, mut storage_rx) = mpsc::channel(1);
        let (publisher_tx, mut publisher_rx) = mpsc::channel(1);
        let outputs = Outputs {
            storage: Some(storage_tx),
            publisher: Some(publisher_tx),
            ..Outputs::default()
        };
        let event = Event {
            id: uuid::Uuid::now_v7(),
            rule: RuleId::new("frost").expect("valid rule id"),
            station: StationId::new("msc", "a"),
            transition: Transition::Started,
            observed_at: Utc::now(),
            metric: Metric::Temperature,
            window: None,
            cause: Cause::Threshold(Trigger {
                value: -0.4,
                previous_value: None,
                threshold: 0.0,
                fetched_at: Utc::now(),
                source: Source::MscSwob,
            }),
        };

        outputs.emit_events(Vec::new());
        assert!(storage_rx.try_recv().is_err(), "nothing to emit");

        outputs.emit_events(vec![event.clone()]);
        let Ok(Write::Events(stored)) = storage_rx.try_recv() else {
            panic!("events expected in storage");
        };
        let Ok(Update::Events(published)) = publisher_rx.try_recv() else {
            panic!("events expected in publisher");
        };
        assert_eq!(stored, vec![event.clone()]);
        assert_eq!(published, vec![event]);

        // The channels are full, and the processor does not wait: events are dropped (with an
        // `error` in the log).
        outputs.emit_events(vec![published[0].clone()]);
        outputs.emit_events(vec![published[0].clone()]);
    }

    #[tokio::test]
    async fn full_queue_is_reported_as_busy() {
        // The processor is not running: a queue for 1 request is filled by the very first one.
        let (handle, _queries) = query_channel(1);
        let h = handle.clone();
        let first = tokio::spawn(async move { h.summary().await });
        tokio::task::yield_now().await;
        assert_eq!(handle.summary().await, Err(QueryError::Busy));
        first.abort();
    }
}
