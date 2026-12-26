//! Background writing to the database in batches, with a buffer for the time the database is down.
//!
//! Policy:
//! - the buffer is flushed every `flush_interval` or at `flush_rows` rows; writing goes in chunks
//!   of at most `flush_rows` rows (after a database outage the buffer does not leave in one giant
//!   transaction; a written chunk is freed at once);
//! - rule events are written at once as they arrive, without waiting for observations (they are
//!   few, and consumers catch up on what they missed through `/v1/events`: the sooner an event is
//!   in the database, the smaller the window in which it is neither there nor in the live MQTT
//!   stream); on every flush they go first, in the order of creation. After a database outage they
//!   do not wait for dozens of transactions with accumulated observations; the price is that an
//!   event may appear in `/v1/events` seconds before its measurement appears in `/v1/history`;
//! - rule changes (closed states and applied definitions) are in the same queue as events, each in
//!   its own transaction. The order is that of creation: if we wrote newer events first, a consumer
//!   reading `/v1/events` at that moment would move its cursor past the closings and never see
//!   them. They have no limit: adjacent changes in the queue are merged (all closings, the last
//!   definition), and new ones appear only when the reloader has read the rules from the same
//!   database;
//! - the database works but does not let a rule change be written (someone else's transaction holds
//!   the `rule` row): the event queue waits while observations are written;
//! - a write error keeps the buffer and leads to a retry with a doubling pause. Waiting is bounded:
//!   someone else's lock or a hung connection is an error too;
//! - a row that the database will never accept (a value out of range, a table constraint) is
//!   dropped with an `error`, the others are written;
//! - the past that is caught up after downtime is taken only when writing goes well: with the
//!   database down it would push live data out of the buffer. The collector learns through
//!   [`Past::state`] about a failure and about writing falling behind, and does not request the
//!   past. The oldest part comes through a separate channel;
//! - if the buffer exceeds `max_buffered_rows`, the **oldest** rows are dropped (with an `error` in
//!   the log): memory is bounded, and fresh data is worth more. For events the limit
//!   (`max_buffered_events`) applies only while writing them fails: with a healthy database a burst
//!   is written in full;
//! - on shutdown (the `stop` signal) there is a last attempt to flush the buffer, no longer than
//!   `shutdown_timeout` from the moment the writer noticed the signal (between write chunks:
//!   usually a fraction of a second, up to `write_timeout` for a hung connection): first events and
//!   rule changes, since they are already in MQTT and without a record in the database the next
//!   start would create them again with other ids, then observations from old to new. A flush of
//!   observations started before the signal is interrupted between chunks, so that events do not
//!   wait for it; the processor's channel is read along the way, without waiting for the processor
//!   to finish the batch it has started. The buffer limits are lifted after the signal: the
//!   processor sends nothing new, and what was sent is already in memory. The past from the
//!   separate channel is not taken after the signal. Whatever did not make it is dropped (`error`):
//!   writing by time leaves the end unwritten, and catching up begins a gap 10 minutes before the
//!   data ended and brings the unwritten part back. The only thing it does not bring back is
//!   reports that were over 10 minutes late, in minutes already written, as with any partial loss
//!   (see `docs/develop/internals/catching-up.md`).

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use ventus_core::{Batch, Event, Observation, Rule, StationId, StationInfo, WriterState};

use crate::{Storage, StorageError};

/// How often to log the write counters ([`Stats`]).
const STATS_INTERVAL: Duration = Duration::from_secs(60);

/// What the processor hands to the writer.
#[derive(Debug)]
pub enum Write {
    /// A batch of observations, shared with the MQTT publisher (`Arc`).
    Batch(Arc<Batch>),
    /// Rule events of one batch, in the order of creation.
    Events(Vec<Event>),
    /// The rule engine has applied a new set of rules.
    RuleChanges(AppliedRules),
}

/// Result of applying a set of rules: written in one transaction
/// ([`Storage::commit_rule_changes`]).
#[derive(Debug, Clone, PartialEq)]
pub struct AppliedRules {
    /// Events that closed the states of changed and disabled rules.
    pub closed: Vec<Event>,
    /// Rules that are checked from now on.
    pub rules: Vec<Rule>,
}

/// Where to write. A separate trait, to test buffering and retries without a database.
pub trait WriterSink: Send {
    fn write(
        &mut self,
        stations: &[StationInfo],
        observations: &[Observation],
    ) -> impl Future<Output = Result<(), StorageError>> + Send;

    fn write_events(
        &mut self,
        events: &[Event],
    ) -> impl Future<Output = Result<(), StorageError>> + Send;

    fn write_rule_changes(
        &mut self,
        changes: &AppliedRules,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;
}

impl WriterSink for Storage {
    async fn write(
        &mut self,
        stations: &[StationInfo],
        observations: &[Observation],
    ) -> Result<(), StorageError> {
        Storage::write(self, stations, observations).await
    }

    async fn write_events(&mut self, events: &[Event]) -> Result<(), StorageError> {
        Storage::write_events(self, events).await
    }

    async fn write_rule_changes(&mut self, changes: &AppliedRules) -> Result<(), StorageError> {
        self.commit_rule_changes(&changes.closed, &changes.rules)
            .await
    }
}

#[derive(Debug, Clone)]
pub struct WriterConfig {
    pub flush_interval: Duration,
    pub flush_rows: usize,
    pub max_buffered_rows: usize,
    /// How many events to keep while writing them fails; beyond that the oldest are dropped. While
    /// it succeeds there is no limit: a burst (disabling a rule, catching up after downtime) is
    /// written in full.
    pub max_buffered_events: usize,
    /// Pause after the first error; then it doubles up to `max_backoff`.
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    /// How long to wait for one write (an ordinary one takes a fraction of a second).
    pub write_timeout: Duration,
    /// How long after the stop signal (once the writer has noticed it) to keep writing the buffer.
    /// Less than the shutdown time of weatherd: there has to be time both to notice the signal and
    /// to return (test `writer_stops_within_the_shutdown_timeout` in weatherd).
    pub shutdown_timeout: Duration,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_secs(5),
            flush_rows: 5_000,
            // ~6 hours of data at ~500 rows a minute, on the order of tens of MB.
            max_buffered_rows: 200_000,
            // The same as the event queue of the MQTT publisher.
            max_buffered_events: 10_000,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            write_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(6),
        }
    }
}

/// The link with whoever catches up on missed data.
#[derive(Debug)]
pub struct Past {
    /// The past that only history needs, bypassing the processor. What is left in the channel on
    /// shutdown is not written: the next start will find the gap and request it again.
    pub batches: mpsc::Receiver<Batch>,
    pub state: watch::Sender<WriterState>,
}

/// What to flush to the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flush {
    /// Only events and rule changes (new ones have come, we write them at once, observations wait
    /// for their time).
    Events,
    /// Everything: first events and rule changes, then observations.
    All,
}

/// An element of the event queue: they are written in the order of creation.
enum RuleWrite {
    /// Adjacent events accumulate together and are written with one query.
    Events(VecDeque<Event>),
    Changes(AppliedRules),
}

struct Buffer {
    stations: HashMap<StationId, StationInfo>,
    observations: VecDeque<Observation>,
    max_rows: usize,
    dropped_rows_total: u64,
    rule_writes: VecDeque<RuleWrite>,
    max_events: usize,
    dropped_events_total: u64,
}

impl Buffer {
    fn new(config: &WriterConfig) -> Self {
        Self {
            stations: HashMap::new(),
            observations: VecDeque::new(),
            max_rows: config.max_buffered_rows,
            dropped_rows_total: 0,
            rule_writes: VecDeque::new(),
            max_events: config.max_buffered_events,
            dropped_events_total: 0,
        }
    }

    fn push(&mut self, batch: Batch) {
        let Batch {
            source: _,
            origin: _,
            stations,
            mut observations,
        } = batch;
        for s in stations {
            self.stations.insert(s.id.clone(), s);
        }
        // By time: a flush interrupted between chunks by a shutdown leaves the beginning in time
        // written, and not a part of the stations for all minutes of the batch: such minutes would
        // look collected, and catching up would not bring their missing rows back.
        observations.sort_by_key(|o| o.observed_at);
        self.observations.extend(observations);
        let excess = self.observations.len().saturating_sub(self.max_rows);
        if excess > 0 {
            self.observations.drain(..excess);
            self.dropped_rows_total += excess as u64;
            tracing::error!(
                dropped = excess,
                dropped_total = self.dropped_rows_total,
                buffered = self.observations.len(),
                "storage buffer full, oldest observations dropped"
            );
        }
    }

    fn push_events(&mut self, events: Vec<Event>) {
        if let Some(RuleWrite::Events(last)) = self.rule_writes.back_mut() {
            last.extend(events);
        } else {
            self.rule_writes.push_back(RuleWrite::Events(events.into()));
        }
    }

    /// Limit of events: drops the oldest. Only while writing fails ([`Writer::push_events`],
    /// [`Writer::write_buffer`]).
    fn drop_excess_events(&mut self) {
        let excess = self.events().saturating_sub(self.max_events);
        if excess > 0 {
            let mut left = excess;
            for write in &mut self.rule_writes {
                if let RuleWrite::Events(events) = write {
                    let n = left.min(events.len());
                    events.drain(..n);
                    left -= n;
                }
            }
            self.dropped_events_total += excess as u64;
            tracing::error!(
                dropped = excess,
                dropped_total = self.dropped_events_total,
                buffered = self.events(),
                "storage event buffer full, oldest events dropped"
            );
        }
    }

    /// Adjacent changes are merged: through the API rules are edited as often as one likes, and
    /// each change holds the whole set. The outcome is the same as writing them one by one: all
    /// closings, and the last definition of each rule.
    fn push_changes(&mut self, changes: AppliedRules) {
        let Some(RuleWrite::Changes(last)) = self.rule_writes.back_mut() else {
            self.rule_writes.push_back(RuleWrite::Changes(changes));
            return;
        };
        let AppliedRules { closed, rules } = changes;
        last.closed.extend(closed);
        last.rules
            .retain(|old| rules.iter().all(|r| r.id != old.id));
        last.rules.extend(rules);
    }

    /// How many events wait to be written (closings inside rule changes do not count).
    fn events(&self) -> usize {
        let sizes = self.rule_writes.iter().map(|write| match write {
            RuleWrite::Events(events) => events.len(),
            RuleWrite::Changes(_) => 0,
        });
        sizes.sum()
    }

    fn rule_changes(&self) -> usize {
        let writes = self.rule_writes.iter();
        writes
            .filter(|write| matches!(write, RuleWrite::Changes(_)))
            .count()
    }

    fn has_rows(&self) -> bool {
        !self.observations.is_empty() || !self.stations.is_empty()
    }

    fn has_rule_writes(&self) -> bool {
        !self.rule_writes.is_empty()
    }
}

/// Retries after failures. The rule queue and observations have their own: a `rule` row held by
/// someone else's transaction is no reason not to write measurements or not to catch up.
struct Retry {
    failures: u32,
    at: Option<Instant>,
    initial: Duration,
    max: Duration,
}

impl Retry {
    fn new(config: &WriterConfig) -> Self {
        Self {
            failures: 0,
            at: None,
            initial: config.initial_backoff,
            max: config.max_backoff,
        }
    }

    fn waiting(&self) -> bool {
        self.at.is_some_and(|t| Instant::now() < t)
    }

    fn failed(&mut self) {
        self.failures = self.failures.saturating_add(1);
        self.at = Some(Instant::now() + backoff(self.initial, self.max, self.failures));
    }

    fn succeeded(&mut self) {
        if self.failures > 0 {
            tracing::info!(failures = self.failures, "storage recovered");
        }
        self.failures = 0;
        self.at = None;
    }
}

/// The write loop. Ends on the stop signal (`stop` became `true`) or when `rx` is closed (the
/// processor has stopped), after a last attempt to flush the buffer.
pub async fn run_writer<S: WriterSink>(
    sink: S,
    mut rx: mpsc::Receiver<Write>,
    past: Past,
    config: WriterConfig,
    stop: watch::Receiver<bool>,
) {
    let Past { mut batches, state } = past;
    let mut past_open = true;
    let mut ticker = tokio::time::interval(config.flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut stats_ticker =
        tokio::time::interval_at(Instant::now() + STATS_INTERVAL, STATS_INTERVAL);
    stats_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut writer = Writer {
        sink,
        buffer: Buffer::new(&config),
        rules_retry: Retry::new(&config),
        rows_retry: Retry::new(&config),
        state,
        config,
        stats: Stats::default(),
        stats_since: std::time::Instant::now(),
        reported_dropped_rows: 0,
        reported_dropped_events: 0,
        stop: stop.clone(),
        deadline: None,
    };
    let stopping = stop_requested(stop);
    tokio::pin!(stopping);

    loop {
        // The signal was noticed, here or in the middle of a write: from then on the last flush
        // writes. The `stopping` branch is not enough: without `biased`, select picks a random one
        // of the ready branches, and after the signal the loop would still take batches and the
        // past.
        if writer.stop_noticed() {
            break;
        }
        if rx.is_empty() {
            writer.change_state(WriterState::Busy, WriterState::Ready);
        }
        tokio::select! {
            // First: it is cheap and once a minute, while the other branches are always ready under
            // load.
            _ = stats_ticker.tick() => writer.report_stats(),
            // Wakes up the wait.
            () = &mut stopping => break,
            write = rx.recv() => match write {
                // The signal came while we were waiting: the last flush writes what was sent.
                Some(write) if writer.stop_noticed() => {
                    writer.take(write);
                    break;
                }
                Some(Write::Batch(batch)) => {
                    // The batch is shared with the MQTT publisher and the monitor: we take it
                    // without a copy if they have already released their references, otherwise we
                    // copy (here, not on the processor's hot path).
                    writer.buffer.push(Arc::unwrap_or_clone(batch));
                    if writer.buffer.observations.len() >= writer.config.flush_rows {
                        writer.flush(Flush::All).await;
                    }
                }
                Some(Write::Events(events)) => {
                    writer.push_events(events);
                    writer.flush(Flush::Events).await;
                }
                Some(Write::RuleChanges(changes)) => {
                    writer.buffer.push_changes(changes);
                    writer.flush(Flush::Events).await;
                }
                None => break,
            },
            batch = batches.recv(), if past_open && writer.rows_retry.failures == 0 => match batch {
                // The signal came while we were waiting: the past would eat into the time of events
                // and fresh rows, and the next start will find it as a gap.
                Some(batch) if writer.stop_noticed() => tracing::info!(
                    rows = batch.observations.len(),
                    "stopping: past observations not written, the next start collects them again"
                ),
                Some(batch) => {
                    writer.buffer.push(batch);
                    writer.flush(Flush::All).await;
                }
                None => past_open = false,
            },
            _ = ticker.tick() => writer.flush(Flush::All).await,
        }
    }
    // The last, incomplete period; the shutdown flush logs itself.
    writer.report_stats();
    writer.finish(rx).await;
    tracing::info!("storage writer stops");
}

/// Waits for the stop signal. If the sender disappeared without a signal, it is not the one to stop
/// us: from then on the writer lives while the channel is open.
async fn stop_requested(mut stop: watch::Receiver<bool>) {
    if stop.wait_for(|&stop| stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

struct Writer<S> {
    sink: S,
    buffer: Buffer,
    config: WriterConfig,
    /// Retries of the queue of events and rule changes.
    rules_retry: Retry,
    /// Retries of observations.
    rows_retry: Retry,
    state: watch::Sender<WriterState>,
    stats: Stats,
    /// Start of the period for which [`Stats`] accumulate.
    stats_since: std::time::Instant,
    /// How many were dropped on buffer overflow by the previous report.
    reported_dropped_rows: u64,
    reported_dropped_events: u64,
    /// The stop signal and until when to write after it (set when the writer notices it: between
    /// write chunks and at the start of every loop step).
    stop: watch::Receiver<bool>,
    deadline: Option<Instant>,
}

/// How much was written since the last report: for load measurements and in operation.
#[derive(Debug, Default)]
struct Stats {
    /// Written (without those the database rejected).
    rows: u64,
    events: u64,
    /// Rows and events rejected by the database (SQLSTATE classes 22 and 23): dropped.
    rejected_rows: u64,
    rejected_events: u64,
    /// Flushes that went to the database (successful or not).
    flushes: u64,
    flush_total: Duration,
    flush_max: Duration,
}

impl<S: WriterSink> Writer<S> {
    /// Queues events. During the pause after a failed write nothing will be written now, and the
    /// queue has a limit; otherwise the next flush writes all of it, however many there are.
    fn push_events(&mut self, events: Vec<Event>) {
        self.buffer.push_events(events);
        if self.rules_retry.waiting() {
            self.buffer.drop_excess_events();
        }
    }

    /// Like [`Writer::write_buffer`], with time measured: only flushes that went to the database
    /// count (a pause after a failure and an empty buffer are not a flush).
    async fn flush(&mut self, what: Flush) {
        let started = std::time::Instant::now();
        if self.write_buffer(what).await {
            let elapsed = started.elapsed();
            self.stats.flushes += 1;
            self.stats.flush_total += elapsed;
            self.stats.flush_max = self.stats.flush_max.max(elapsed);
        }
    }

    fn report_stats(&mut self) {
        let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        let stats = std::mem::take(&mut self.stats);
        let period = std::mem::replace(&mut self.stats_since, std::time::Instant::now());
        let dropped_rows = self.buffer.dropped_rows_total - self.reported_dropped_rows;
        let dropped_events = self.buffer.dropped_events_total - self.reported_dropped_events;
        self.reported_dropped_rows = self.buffer.dropped_rows_total;
        self.reported_dropped_events = self.buffer.dropped_events_total;
        tracing::info!(
            period_ms = u64::try_from(period.elapsed().as_millis()).unwrap_or(u64::MAX),
            rows = stats.rows,
            events = stats.events,
            rejected_rows = stats.rejected_rows,
            rejected_events = stats.rejected_events,
            dropped_rows,
            dropped_events,
            flushes = stats.flushes,
            flush_us = micros(stats.flush_total),
            flush_max_us = micros(stats.flush_max),
            buffered = self.buffer.observations.len(),
            buffered_stations = self.buffer.stations.len(),
            buffered_events = self.buffer.events(),
            "storage writer stats"
        );
    }

    /// Writes what it can: first events and rule changes, then (with `Flush::All`) observations.
    /// What is written is removed from the buffer at once, so an error in the middle does not force
    /// a repeat of what is already written. `true`: it went to the database.
    async fn write_buffer(&mut self, what: Flush) -> bool {
        self.change_state(WriterState::Ready, WriterState::Busy);
        let wrote_rules = self.buffer.has_rule_writes() && !self.rules_retry.waiting();
        if wrote_rules {
            match self.write_rules().await {
                Ok(()) => self.rules_retry.succeeded(),
                Err(error) => {
                    self.rules_retry.failed();
                    self.log_failure(&error, self.rules_retry.failures);
                    self.buffer.drop_excess_events();
                    // The database is down: observations would meet the same error after one more
                    // timeout.
                    if !error.is_rejection() {
                        self.rows_retry.failed();
                        self.report(false);
                        return true;
                    }
                }
            }
        }
        if !self.buffer.has_rows() {
            // There is nothing to write, but the database has answered. Otherwise a failure that
            // only events went through would stop catching up: it waits for the writer to be ready,
            // and without it there are no observations.
            if wrote_rules {
                self.rows_retry.succeeded();
                self.report(true);
            }
            return wrote_rules;
        }
        if what == Flush::Events || self.rows_retry.waiting() {
            return wrote_rules;
        }
        match self.write_rows().await {
            // Interrupted by the signal before the first chunk: the database was not asked.
            Ok(false) => {}
            Ok(true) => {
                self.rows_retry.succeeded();
                self.report(true);
            }
            Err(error) => {
                self.rows_retry.failed();
                self.log_failure(&error, self.rows_retry.failures);
                self.report(false);
            }
        }
        true
    }

    /// The last attempt on shutdown, regardless of the pauses and no longer than the deadline.
    /// What did not make it is counted and dropped.
    async fn finish(mut self, mut rx: mpsc::Receiver<Write>) {
        let deadline = self.start_deadline();
        let result = self.write_remaining(&mut rx, deadline).await;
        // We ran out of time: what has arrived is not written either.
        while let Ok(write) = rx.try_recv() {
            self.take(write);
        }
        let result = match result {
            // A write cut off by the deadline is not a database error.
            Err(StorageError::Timeout) if expired(Some(deadline)) => Ok(()),
            result => result,
        };
        self.log_finish(result);
    }

    /// Events and rule changes, then observations by time, until everything is written or the
    /// deadline comes. The processor's channel is read along the way: while the processor finishes
    /// the batch it has started (it will not send that one any more), what came earlier is written,
    /// and events that arrive go before the next chunk of observations.
    async fn write_remaining(
        &mut self,
        rx: &mut mpsc::Receiver<Write>,
        deadline: Instant,
    ) -> Result<(), StorageError> {
        let mut open = true;
        // Observations in the buffer are by batch, while they have to be written by time.
        let mut sorted = false;
        // A rule change that the database did not accept: the events after it wait, observations do
        // not.
        let mut refused = None;
        loop {
            while open {
                match rx.try_recv() {
                    Ok(write) => sorted &= self.take(write),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => open = false,
                }
            }
            if expired(Some(deadline)) {
                break;
            }
            if self.buffer.has_rule_writes() && refused.is_none() {
                match self.write_rules().await {
                    Ok(()) => {}
                    Err(error) if error.is_rejection() => refused = Some(error),
                    Err(error) => return Err(error),
                }
                continue;
            }
            if self.buffer.has_rows() {
                if !sorted {
                    // A write interrupted by the deadline leaves only the end in time unwritten,
                    // and catching up begins a gap 10 minutes before the data ended.
                    self.buffer
                        .observations
                        .make_contiguous()
                        .sort_by_key(|o| o.observed_at);
                    sorted = true;
                }
                self.write_chunk().await?;
                continue;
            }
            if !open {
                break;
            }
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(write)) => sorted &= self.take(write),
                Ok(None) => open = false,
                Err(_) => break,
            }
        }
        refused.map_or(Ok(()), Err)
    }

    /// How the last flush ended; what is left in the buffer is lost.
    fn log_finish(&self, result: Result<(), StorageError>) {
        let (rows, events) = (self.stats.rows, self.stats.events);
        let lost_rows = self.buffer.observations.len();
        let lost_events = self.buffer.events();
        let lost_rule_changes = self.buffer.rule_changes();
        let nothing_lost = lost_rows == 0 && lost_events == 0 && lost_rule_changes == 0;
        match result {
            Ok(()) if nothing_lost => {
                if rows + events > 0 {
                    tracing::info!(rows, events, "storage buffer flushed on shutdown");
                }
            }
            Ok(()) => tracing::error!(
                rows,
                events,
                lost_rows,
                lost_events,
                lost_rule_changes,
                timeout_s = self.config.shutdown_timeout.as_secs(),
                "storage flush on shutdown did not finish in time"
            ),
            Err(error) => tracing::error!(
                %error,
                rows,
                events,
                lost_rows,
                lost_events,
                lost_rule_changes,
                "storage flush on shutdown failed"
            ),
        }
    }

    /// Into the buffer, without limits (they are lifted). `true`: no observations were added.
    fn take(&mut self, write: Write) -> bool {
        match write {
            Write::Batch(batch) => {
                self.buffer.push(Arc::unwrap_or_clone(batch));
                false
            }
            Write::Events(events) => {
                self.buffer.push_events(events);
                true
            }
            Write::RuleChanges(changes) => {
                self.buffer.push_changes(changes);
                true
            }
        }
    }

    /// Whether the stop signal has come; if it has, stores the deadline.
    fn stop_noticed(&mut self) -> bool {
        if self.deadline.is_none() && *self.stop.borrow() {
            self.begin_stop();
        }
        self.deadline.is_some()
    }

    /// Deadline of the last flush: from the signal, or, without a signal (the processor stopped by
    /// itself), from this moment.
    fn start_deadline(&mut self) -> Instant {
        self.stop_noticed();
        self.deadline.unwrap_or_else(|| self.begin_stop())
    }

    fn begin_stop(&mut self) -> Instant {
        // After the signal the processor sends nothing new, and what was sent is already in memory:
        // limits would only drop it.
        self.buffer.max_rows = usize::MAX;
        self.buffer.max_events = usize::MAX;
        *self
            .deadline
            .insert(Instant::now() + self.config.shutdown_timeout)
    }

    /// Writes events and rule changes in the order of creation; events go in chunks of at most
    /// `flush_rows`. After the stop signal, no longer than the deadline (it is noticed between
    /// chunks): whatever did not make it stays in the buffer.
    async fn write_rules(&mut self) -> Result<(), StorageError> {
        let timeout = self.config.write_timeout;
        let mut written = 0;
        loop {
            self.stop_noticed();
            if expired(self.deadline) {
                break;
            }
            let Some(write) = self.buffer.rule_writes.front_mut() else {
                break;
            };
            match write {
                RuleWrite::Events(events) => {
                    let n = events.len().min(self.config.flush_rows.max(1));
                    let mut parts = Parts::new(&events.make_contiguous()[..n]);
                    while let Some(part) = parts.next() {
                        let limit = limit_until(self.deadline, timeout);
                        let result = self.sink.write_events(part);
                        parts.settle(part, within(limit, result).await)?;
                    }
                    let rejected = parts.rejected;
                    events.drain(..n);
                    written += n;
                    self.stats.events += (n - rejected) as u64;
                    self.stats.rejected_events += rejected as u64;
                    if !events.is_empty() {
                        continue;
                    }
                }
                RuleWrite::Changes(changes) => {
                    let limit = limit_until(self.deadline, timeout);
                    within(limit, self.sink.write_rule_changes(changes)).await?;
                }
            }
            self.buffer.rule_writes.pop_front();
        }
        tracing::debug!(events = written, "rule events flushed");
        Ok(())
    }

    /// Writes observations in chunks ([`Writer::write_chunk`]) until it notices the stop signal:
    /// after it events are written first, and observations wait for the last flush. `false`:
    /// interrupted before the first chunk. The number of rows would not tell that: a chunk may have
    /// stations only.
    async fn write_rows(&mut self) -> Result<bool, StorageError> {
        let mut rows = 0;
        let mut wrote = false;
        while self.buffer.has_rows() && !self.stop_noticed() {
            rows += self.write_chunk().await?;
            wrote = true;
        }
        tracing::debug!(rows, "storage flushed");
        Ok(wrote)
    }

    /// One chunk of observations, at most `flush_rows` rows, in its own transaction; stations go
    /// with the first chunk, observations refer to them. Each write takes no longer than the
    /// shutdown deadline, if there is one.
    async fn write_chunk(&mut self) -> Result<usize, StorageError> {
        let timeout = self.config.write_timeout;
        let stations: Vec<StationInfo> = self.buffer.stations.values().cloned().collect();
        let n = self
            .buffer
            .observations
            .len()
            .min(self.config.flush_rows.max(1));
        let chunk = &self.buffer.observations.make_contiguous()[..n];
        let mut rejected = 0;
        let limit = limit_until(self.deadline, timeout);
        match within(limit, self.sink.write(&stations, chunk)).await {
            // Because of a single bad row the database rejected the whole chunk. Stations go
            // separately and first: without them their observations will not be accepted.
            Err(error) if error.is_bad_row() => {
                tracing::warn!(%error, rows = n, "chunk rejected, looking for the bad row");
                let mut parts = Parts::new(&stations);
                while let Some(part) = parts.next() {
                    let limit = limit_until(self.deadline, timeout);
                    let result = self.sink.write(part, &[]);
                    parts.settle(part, within(limit, result).await)?;
                }
                let mut parts = Parts::new(chunk);
                while let Some(part) = parts.next() {
                    let limit = limit_until(self.deadline, timeout);
                    let result = self.sink.write(&[], part);
                    parts.settle(part, within(limit, result).await)?;
                }
                rejected = parts.rejected;
            }
            result => result?,
        }
        self.buffer.stations.clear();
        self.buffer.observations.drain(..n);
        self.stats.rows += (n - rejected) as u64;
        self.stats.rejected_rows += rejected as u64;
        Ok(n)
    }

    /// Tells the collector whether observations are being written. Whether the writer is free
    /// becomes known when it has gone through the channel.
    fn report(&self, ok: bool) {
        if ok {
            self.change_state(WriterState::Failing, WriterState::Busy);
        } else {
            self.state.send_replace(WriterState::Failing);
        }
    }

    fn change_state(&self, from: WriterState, to: WriterState) {
        self.state.send_if_modified(|state| {
            let changes = *state == from;
            if changes {
                *state = to;
            }
            changes
        });
    }

    fn log_failure(&self, error: &StorageError, failures: u32) {
        tracing::warn!(
            %error,
            failures,
            buffered = self.buffer.observations.len(),
            buffered_events = self.buffer.events(),
            buffered_rule_changes = self.buffer.rule_changes(),
            "storage write failed, will be retried"
        );
    }
}

/// Writing rows among which there may be a bad one: a rejected chunk is halved until a single row
/// is left, and that one is dropped. Otherwise a single row from a source would stop all writing:
/// repeating it is useless, and the others pile up behind it.
///
/// The loop over the parts is written out at each use: with a helper that takes the write as an
/// async closure the compiler cannot prove that the future of [`run_writer`] is `Send`.
struct Parts<'a, T> {
    pending: Vec<&'a [T]>,
    /// How many rows were dropped.
    rejected: usize,
}

impl<'a, T: std::fmt::Debug> Parts<'a, T> {
    fn new(rows: &'a [T]) -> Self {
        let mut parts = Self {
            pending: Vec::new(),
            rejected: 0,
        };
        parts.push(rows);
        parts
    }

    fn push(&mut self, rows: &'a [T]) {
        if !rows.is_empty() {
            self.pending.push(rows);
        }
    }

    /// The next chunk; the order of rows is preserved.
    fn next(&mut self) -> Option<&'a [T]> {
        self.pending.pop()
    }

    /// How writing a chunk ended. `Err`: the rows are not the reason, everything has to be
    /// repeated.
    fn settle(
        &mut self,
        part: &'a [T],
        result: Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        match result {
            Err(error) if error.is_bad_row() => {
                if let [row] = part {
                    tracing::error!(%error, ?row, "database rejects the row, dropped");
                    self.rejected += 1;
                } else {
                    let (first, second) = part.split_at(part.len() / 2);
                    self.push(second);
                    self.push(first);
                }
                Ok(())
            }
            other => other,
        }
    }
}

/// A write no longer than `limit`: a connection can hang in such a way that there will never be an
/// error.
async fn within(
    limit: Duration,
    write: impl Future<Output = Result<(), StorageError>>,
) -> Result<(), StorageError> {
    tokio::time::timeout(limit, write)
        .await
        .unwrap_or(Err(StorageError::Timeout))
}

/// The deadline has passed.
fn expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

/// How long to wait for one write: `timeout`, but no longer than the deadline.
fn limit_until(deadline: Option<Instant>, timeout: Duration) -> Duration {
    deadline.map_or(timeout, |d| {
        timeout.min(d.saturating_duration_since(Instant::now()))
    })
}

fn backoff(initial: Duration, max: Duration, failures: u32) -> Duration {
    let factor = 2u32.saturating_pow(failures.saturating_sub(1).min(16));
    initial.saturating_mul(factor).min(max)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, MutexGuard};

    use chrono::{TimeZone, Utc};
    use uuid::Uuid;
    use ventus_core::{
        Cause, Direction, Metric, Metrics, RuleId, RuleSpec, Source, StationAliases, ThresholdSpec,
        Transition, Trigger,
    };

    use super::*;

    const LOCK_TIMEOUT: &str = "55P03";
    const INVALID_TEXT: &str = "22021";

    /// A refusal of the server with this SQLSTATE.
    #[derive(Debug, thiserror::Error)]
    #[error("rejected: {0}")]
    struct Rejected(&'static str);

    impl sqlx::error::DatabaseError for Rejected {
        fn message(&self) -> &str {
            "rejected"
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.into())
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn rejected(code: &'static str) -> StorageError {
        StorageError::Db(sqlx::Error::Database(Box::new(Rejected(code))))
    }

    /// The database will not accept a station with this name and an event with this value.
    const BAD_NAME: &str = "bad";
    const BAD_VALUE: f32 = 666.0;

    /// A fake database: it can be "taken down", and one can see what was written.
    #[derive(Clone, Default)]
    struct FakeSink {
        state: Arc<Mutex<FakeState>>,
    }

    #[derive(Default)]
    struct FakeState {
        down: bool,
        /// The database works, but someone else's transaction holds the `rule` row.
        rules_locked: bool,
        /// The connection hangs: a write never finishes.
        hangs: bool,
        /// How long writing observations takes.
        delay: Duration,
        /// How long writing events takes.
        event_delay: Duration,
        attempts: usize,
        written: Vec<Observation>,
        stations_written: usize,
        events_written: Vec<Event>,
        rule_changes_written: Vec<AppliedRules>,
        /// Order of successful writes: `"rows"`, `"events"` or `"rules"`.
        calls: Vec<&'static str>,
    }

    impl WriterSink for FakeSink {
        async fn write(
            &mut self,
            stations: &[StationInfo],
            observations: &[Observation],
        ) -> Result<(), StorageError> {
            if self.state().hangs {
                std::future::pending::<()>().await;
            }
            let delay = self.state().delay;
            tokio::time::sleep(delay).await;
            let mut s = self.state();
            s.attempts += 1;
            if s.down {
                return Err(StorageError::Db(sqlx::Error::PoolTimedOut));
            }
            let orphan = |o: &Observation| o.station.as_str() == "msc-bad";
            if stations.iter().any(|s| s.name == BAD_NAME) || observations.iter().any(orphan) {
                return Err(rejected(INVALID_TEXT));
            }
            s.written.extend_from_slice(observations);
            s.stations_written += stations.len();
            s.calls.push("rows");
            Ok(())
        }

        async fn write_events(&mut self, events: &[Event]) -> Result<(), StorageError> {
            let delay = self.state().event_delay;
            tokio::time::sleep(delay).await;
            let mut s = self.state();
            s.attempts += 1;
            if s.down {
                return Err(StorageError::Db(sqlx::Error::PoolTimedOut));
            }
            let value = |e: &Event| e.cause.trigger().map(|t| t.value);
            if events.iter().any(|e| value(e) == Some(BAD_VALUE)) {
                return Err(rejected(INVALID_TEXT));
            }
            s.events_written.extend_from_slice(events);
            s.calls.push("events");
            Ok(())
        }

        async fn write_rule_changes(&mut self, changes: &AppliedRules) -> Result<(), StorageError> {
            let mut s = self.state();
            s.attempts += 1;
            if s.down {
                return Err(StorageError::Db(sqlx::Error::PoolTimedOut));
            }
            if s.rules_locked {
                return Err(rejected(LOCK_TIMEOUT));
            }
            s.rule_changes_written.push(changes.clone());
            s.calls.push("rules");
            Ok(())
        }
    }

    impl FakeSink {
        fn state(&self) -> MutexGuard<'_, FakeState> {
            self.state.lock().expect("not poisoned")
        }
        fn set_down(&self, down: bool) {
            self.state().down = down;
        }
        fn written(&self) -> usize {
            self.state().written.len()
        }
        fn attempts(&self) -> usize {
            self.state().attempts
        }
        /// Values of the written events, in the order of writing.
        fn event_values(&self) -> Vec<f32> {
            let state = self.state();
            let triggers = state
                .events_written
                .iter()
                .filter_map(|e| e.cause.trigger());
            triggers.map(|t| t.value).collect()
        }
    }

    /// A writer without a stop signal: lives while the channel is open.
    fn until_closed(
        sink: FakeSink,
        rx: mpsc::Receiver<Write>,
        past: Past,
        config: WriterConfig,
    ) -> impl Future<Output = ()> {
        run_writer(sink, rx, past, config, watch::channel(false).1)
    }

    fn past() -> (mpsc::Sender<Batch>, watch::Receiver<WriterState>, Past) {
        let (tx, batches) = mpsc::channel(1);
        let (state, receiver) = watch::channel(WriterState::default());
        (tx, receiver, Past { batches, state })
    }

    /// There is no past: the channel is closed.
    fn no_past() -> Past {
        past().2
    }

    fn batch(id: &str, rows: u32) -> Write {
        Write::Batch(Arc::new(rows_of(id, rows)))
    }

    fn rows_of(id: &str, rows: u32) -> Batch {
        let station = StationInfo {
            id: StationId::new("msc", id),
            source: Source::MscSwob,
            name: id.to_owned(),
            lat: 0.0,
            lon: 0.0,
            elevation: None,
            aliases: StationAliases::default(),
        };
        let observations = (0..rows)
            .map(|i| Observation {
                station: station.id.clone(),
                source: Source::MscSwob,
                observed_at: Utc
                    .timestamp_opt(1_800_000_000 + i64::from(i) * 60, 0)
                    .single()
                    .expect("valid time"),
                fetched_at: Utc::now(),
                metrics: Metrics::default(),
            })
            .collect();
        Batch {
            stations: vec![station],
            observations,
            ..Batch::new(Source::MscSwob)
        }
    }

    fn events(values: &[f32]) -> Write {
        Write::Events(
            values
                .iter()
                .map(|&value| Event {
                    id: Uuid::now_v7(),
                    rule: RuleId::new("frost").expect("valid rule id"),
                    station: StationId::new("msc", "a"),
                    transition: Transition::Started,
                    observed_at: Utc::now(),
                    metric: Metric::Temperature,
                    window: None,
                    cause: Cause::Threshold(Trigger {
                        value,
                        previous_value: None,
                        threshold: 0.0,
                        fetched_at: Utc::now(),
                        source: Source::MscSwob,
                    }),
                })
                .collect(),
        )
    }

    /// A new set of rules was applied, nothing had to be closed.
    fn no_changes() -> AppliedRules {
        AppliedRules {
            closed: Vec::new(),
            rules: Vec::new(),
        }
    }

    fn config() -> WriterConfig {
        WriterConfig {
            flush_interval: Duration::from_millis(100),
            flush_rows: 1_000,
            max_buffered_rows: 50,
            max_buffered_events: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(400),
            write_timeout: Duration::from_secs(1),
            shutdown_timeout: Duration::from_secs(1),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn flushes_on_interval_and_on_shutdown() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        tx.send(batch("a", 10)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(sink.written(), 10);

        tx.send(batch("a", 5)).await.expect("writer running");
        drop(tx);
        task.await.expect("no panic");
        assert_eq!(sink.written(), 15);
    }

    /// A shutdown in the middle of a flush: the chunk in progress is finished, then come events
    /// (they are already in MQTT), then observations by time until the deadline; the rest is
    /// dropped.
    #[tokio::test(start_paused = true)]
    async fn stop_writes_events_first_and_rows_until_the_deadline() {
        let sink = FakeSink::default();
        sink.state().delay = Duration::from_millis(300);
        let config = WriterConfig {
            flush_rows: 10,
            max_buffered_rows: 1_000,
            ..config()
        };
        let (tx, rx) = mpsc::channel(8);
        let (stop_tx, stop) = watch::channel(false);
        let task = tokio::spawn(run_writer(sink.clone(), rx, no_past(), config, stop));
        // A hundred minutes that arrived from new to old.
        let mut rows = rows_of("a", 100);
        rows.observations.reverse();
        tx.send(Write::Batch(Arc::new(rows)))
            .await
            .expect("writer running");
        tokio::time::sleep(Duration::from_millis(100)).await;
        tx.send(events(&[1.0])).await.expect("writer running");
        // In the middle of the second chunk: the processor has stopped and will send nothing more.
        tokio::time::sleep(Duration::from_millis(300)).await;
        stop_tx.send(true).expect("writer running");
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("stops by the deadline")
            .expect("no panic");

        let s = sink.state();
        assert_eq!(s.events_written.len(), 1);
        assert_eq!(s.calls[..3], ["rows", "rows", "events"]);
        // The deadline is a second from the signal, noticed after the second chunk: three more
        // chunks.
        assert_eq!(s.written.len(), 50);
        let minutes: Vec<i64> = s
            .written
            .iter()
            .map(|o| (o.observed_at.timestamp() - 1_800_000_000) / 60)
            .collect();
        assert_eq!(minutes, (0..50).collect::<Vec<_>>(), "oldest first");
    }

    /// What the processor sent before the shutdown is written in full, without the buffer limit: it
    /// is in memory anyway.
    #[tokio::test(start_paused = true)]
    async fn stop_writes_what_was_sent_without_the_cap() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let (stop_tx, stop) = watch::channel(false);
        for _ in 0..3 {
            tx.send(batch("a", 40)).await.expect("room");
        }
        stop_tx.send(true).expect("receiver alive");
        drop(tx);
        run_writer(sink.clone(), rx, no_past(), config(), stop).await;
        // The limit is 50 rows, 120 were sent.
        assert_eq!(sink.written(), 120);
    }

    /// While the processor finishes the batch it has started (the channel is open), events from the
    /// channel are already being written: they are in MQTT, and the processor's batch can take
    /// longer than the deadline.
    #[tokio::test(start_paused = true)]
    async fn stop_writes_events_while_the_processor_finishes() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let (stop_tx, stop) = watch::channel(false);
        tx.send(batch("a", 5)).await.expect("room");
        tx.send(events(&[1.0])).await.expect("room");
        stop_tx.send(true).expect("receiver alive");
        let task = tokio::spawn(run_writer(sink.clone(), rx, no_past(), config(), stop));
        tokio::time::sleep(Duration::from_millis(500)).await;
        {
            let s = sink.state();
            assert_eq!(s.calls, ["events", "rows"], "before the channel is closed");
        }
        // The processor still had time to send events (a race with the signal): they are written
        // too.
        tx.send(events(&[2.0])).await.expect("writer running");
        drop(tx);
        task.await.expect("no panic");
        let s = sink.state();
        assert_eq!(s.calls, ["events", "rows", "events"]);
        assert_eq!(s.events_written.len(), 2);
    }

    /// The signal comes in the middle of writing a long queue of events (started before it): the
    /// deadline applies here too, otherwise the shutdown would wait for the whole queue.
    #[tokio::test(start_paused = true)]
    async fn stop_cuts_a_long_event_queue_at_the_deadline() {
        let sink = FakeSink::default();
        sink.state().event_delay = Duration::from_millis(100);
        let config = WriterConfig {
            flush_rows: 1,
            max_buffered_events: 1_000,
            ..config()
        };
        let (tx, rx) = mpsc::channel(8);
        let (stop_tx, stop) = watch::channel(false);
        let task = tokio::spawn(run_writer(sink.clone(), rx, no_past(), config, stop));
        tx.send(events(&[1.0; 100])).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(150)).await;
        let signalled = tokio::time::Instant::now();
        stop_tx.send(true).expect("writer running");
        drop(tx);
        task.await.expect("no panic");
        // The signal is noticed after the second chunk (200 ms), the deadline is a second: ten more
        // chunks.
        let elapsed = signalled.elapsed();
        assert!(elapsed <= Duration::from_millis(1_100), "{elapsed:?}");
        assert_eq!(sink.state().events_written.len(), 12);
    }

    /// A chunk with a bad row is halved, and each write of a half takes no longer than the time
    /// left, not the time that was left when the chunk began.
    #[tokio::test(start_paused = true)]
    async fn stop_bounds_the_search_for_a_bad_row() {
        let sink = FakeSink::default();
        sink.state().delay = Duration::from_millis(100);
        let config = WriterConfig {
            shutdown_timeout: Duration::from_millis(250),
            ..config()
        };
        let (tx, rx) = mpsc::channel(8);
        let (stop_tx, stop) = watch::channel(false);
        let mut rows = rows_of("a", 40);
        rows.observations[20].station = StationId::new("msc", "bad");
        tx.send(Write::Batch(Arc::new(rows))).await.expect("room");
        stop_tx.send(true).expect("receiver alive");
        drop(tx);
        let started = tokio::time::Instant::now();
        run_writer(sink.clone(), rx, no_past(), config, stop).await;
        // Without a deadline for each half the search would take ~13 writes of 100 ms.
        let elapsed = started.elapsed();
        assert!(elapsed <= Duration::from_millis(250), "{elapsed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn history_waits_while_db_is_down() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let (history_tx, state, past) = past();
        let task = tokio::spawn(until_closed(sink.clone(), rx, past, config()));

        history_tx.send(rows_of("a", 10)).await.expect("running");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(sink.written(), 10);
        assert_eq!(*state.borrow(), WriterState::Ready);

        sink.set_down(true);
        tx.send(batch("a", 5)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(*state.borrow(), WriterState::Failing);
        history_tx.send(rows_of("a", 10)).await.expect("running");
        tokio::time::sleep(Duration::from_secs(10)).await;
        history_tx
            .try_send(rows_of("a", 10))
            .expect_err("not taken");

        sink.set_down(false);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(*state.borrow(), WriterState::Ready);
        assert_eq!(sink.written(), 25);
        // A closed history channel does not stop the writer.
        drop(history_tx);
        tx.send(batch("a", 1)).await.expect("writer running");
        drop(tx);
        task.await.expect("no panic");
        assert_eq!(sink.written(), 26);
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_buffer_while_db_is_down_and_retries() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        tx.send(batch("a", 10)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(sink.written(), 0);
        let attempts_while_down = sink.attempts();
        // Pauses of 100, 200, 400, 400 ms: a few attempts in a second rather than 10 (every tick).
        assert!(
            (2..=5).contains(&attempts_while_down),
            "{attempts_while_down}"
        );

        sink.set_down(false);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(sink.written(), 10);

        drop(tx);
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn drops_oldest_rows_when_buffer_is_full() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        tx.send(batch("a", 40)).await.expect("writer running");
        tx.send(batch("b", 40)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(50)).await;
        sink.set_down(false);
        drop(tx);
        task.await.expect("no panic");

        let state = sink.state();
        // The limit is 50: of 80 rows the last 50 remain, 10 from "a" and all 40 from "b".
        assert_eq!(state.written.len(), 50);
        let from_a = state
            .written
            .iter()
            .filter(|o| o.station.as_str() == "msc-a")
            .count();
        assert_eq!(from_a, 10);
    }

    #[tokio::test(start_paused = true)]
    async fn large_buffer_is_written_in_chunks_after_outage() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let mut cfg = config();
        cfg.flush_rows = 20;
        cfg.max_buffered_rows = 1_000;
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), cfg));

        // The database is down: we accumulate 50 rows (the threshold of 20 fires, but writing
        // fails).
        tx.send(batch("a", 50)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(50)).await;
        let attempts_while_down = sink.attempts();

        sink.set_down(false);
        tokio::time::sleep(Duration::from_millis(500)).await;
        {
            let state = sink.state();
            assert_eq!(state.written.len(), 50);
            // 50 rows in chunks of 20 are 3 writes; stations go only with the first chunk.
            assert_eq!(state.attempts - attempts_while_down, 3);
            assert_eq!(state.stations_written, 1);
        }

        drop(tx);
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn flushes_immediately_when_enough_rows() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let mut cfg = config();
        cfg.flush_interval = Duration::from_secs(3600);
        cfg.flush_rows = 20;
        cfg.max_buffered_rows = 1_000;
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), cfg));

        // The first tick of interval fires at once: let it pass idly.
        tokio::time::sleep(Duration::from_millis(1)).await;
        tx.send(batch("a", 25)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(sink.written(), 25);

        drop(tx);
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn events_are_written_immediately_without_waiting_for_rows() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let mut cfg = config();
        cfg.flush_interval = Duration::from_secs(3600);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), cfg));

        // The first tick of interval fires at once: let it pass idly.
        tokio::time::sleep(Duration::from_millis(1)).await;
        tx.send(batch("a", 5)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(sink.written(), 0, "rows wait for the interval");

        // Events do not wait for the interval, while the accumulated rows keep waiting for it.
        tx.send(events(&[1.0, 2.0])).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(1)).await;
        {
            let state = sink.state();
            assert_eq!(state.written.len(), 0);
            assert_eq!(state.events_written.len(), 2);
            assert_eq!(state.calls, ["events"]);
        }

        drop(tx);
        task.await.expect("no panic");
        assert_eq!(sink.written(), 5, "rows are flushed on shutdown");
    }

    #[tokio::test(start_paused = true)]
    async fn rule_changes_keep_their_place_among_events_while_db_is_down() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        let Write::Events(closed) = events(&[1.0]) else {
            panic!("events expected");
        };
        let changes = AppliedRules {
            closed,
            rules: Vec::new(),
        };
        tx.send(batch("a", 5)).await.expect("writer running");
        tx.send(events(&[0.0])).await.expect("writer running");
        tx.send(Write::RuleChanges(changes.clone()))
            .await
            .expect("writer running");
        tx.send(events(&[2.0])).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(50)).await;
        sink.set_down(false);
        tokio::time::sleep(Duration::from_millis(500)).await;
        {
            let s = sink.state();
            // The order of creation: a closing goes after the `started` it closes and before newer
            // events; observations are last.
            assert_eq!(s.calls, ["events", "rules", "events", "rows"]);
            assert_eq!(s.rule_changes_written, [changes]);
        }

        // A shutdown right after the change: it is not lost.
        tx.send(Write::RuleChanges(no_changes()))
            .await
            .expect("writer running");
        drop(tx);
        task.await.expect("no panic");
        let s = sink.state();
        assert_eq!(s.rule_changes_written.len(), 2);
    }

    /// Merged changes give the same as those written one by one.
    #[test]
    fn adjacent_rule_changes_are_merged_but_not_across_events() {
        let rule = |id: &str, threshold: f32| Rule {
            id: RuleId::new(id).expect("valid rule id"),
            spec: RuleSpec::Threshold(ThresholdSpec {
                metric: Metric::Temperature,
                direction: Direction::Below,
                threshold,
                hysteresis: 0.0,
                debounce_secs: 0,
                cooldown_secs: 0,
                stations: None,
            }),
        };
        let events = |values: &[f32]| match events(values) {
            Write::Events(events) => events,
            _ => panic!("events expected"),
        };
        let (first, second) = (events(&[1.0]), events(&[2.0]));
        let mut buffer = Buffer::new(&config());
        buffer.push_changes(AppliedRules {
            closed: first.clone(),
            rules: vec![rule("a", 0.0), rule("b", 0.0)],
        });
        // `b` was disabled meanwhile: its definition had already been applied, and the mark stays.
        buffer.push_changes(AppliedRules {
            closed: second.clone(),
            rules: vec![rule("a", -5.0)],
        });
        assert_eq!(buffer.rule_changes(), 1);
        let Some(RuleWrite::Changes(merged)) = buffer.rule_writes.front() else {
            panic!("changes expected");
        };
        assert_eq!(merged.closed, [first, second].concat());
        assert_eq!(merged.rules, [rule("b", 0.0), rule("a", -5.0)]);

        // There are events between the changes: the order of creation matters more.
        buffer.push_events(events(&[3.0]));
        buffer.push_changes(no_changes());
        assert_eq!(buffer.rule_changes(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn locked_rule_holds_back_events_but_not_observations() {
        let sink = FakeSink::default();
        sink.state().rules_locked = true;
        let (tx, rx) = mpsc::channel(8);
        let (history_tx, state, past) = past();
        let task = tokio::spawn(until_closed(sink.clone(), rx, past, config()));
        tx.send(Write::RuleChanges(no_changes()))
            .await
            .expect("writer running");
        tx.send(events(&[0.0])).await.expect("writer running");
        tx.send(batch("a", 5)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(sink.state().calls, ["rows"]);
        // A locked rule row does not hinder catching up.
        assert_eq!(*state.borrow(), WriterState::Ready);
        history_tx.send(rows_of("a", 3)).await.expect("running");
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(sink.written(), 8);

        sink.state().rules_locked = false;
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(tx);
        task.await.expect("no panic");
        let s = sink.state();
        assert_eq!(s.calls, ["rows", "rows", "rules", "events"]);
    }

    /// The database failure hit only events, there are no observations: catching up must go on
    /// after it although it has nothing to write yet.
    #[tokio::test(start_paused = true)]
    async fn recovery_is_reported_even_without_rows() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let (_history, state, past) = past();
        tokio::spawn(until_closed(sink.clone(), rx, past, config()));
        tx.send(events(&[1.0])).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*state.borrow(), WriterState::Failing);
        sink.set_down(false);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(*state.borrow(), WriterState::Ready);
    }

    /// A batch may bring stations without observations: writing them is a success too.
    #[tokio::test(start_paused = true)]
    async fn recovery_is_reported_after_stations_only() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let (_history, state, past) = past();
        tokio::spawn(until_closed(sink.clone(), rx, past, config()));
        tx.send(batch("a", 0)).await.expect("writer running");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(*state.borrow(), WriterState::Failing);
        sink.set_down(false);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(sink.state().stations_written, 1);
        assert_eq!(*state.borrow(), WriterState::Ready);
    }

    /// While a write is in progress or something waits in the channel, catching up is not hurried:
    /// the channel is short.
    #[tokio::test(start_paused = true)]
    async fn slow_database_is_reported_as_busy() {
        let sink = FakeSink::default();
        sink.state().delay = Duration::from_millis(300);
        let mut cfg = config();
        cfg.flush_rows = 10;
        let (tx, rx) = mpsc::channel(8);
        let (_history, state, past) = past();
        tokio::spawn(until_closed(sink.clone(), rx, past, cfg));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(*state.borrow(), WriterState::Ready);

        for _ in 0..2 {
            tx.send(batch("a", 10)).await.expect("writer running");
        }
        for written in [0, 10] {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(*state.borrow(), WriterState::Busy);
            assert_eq!(sink.written(), written);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*state.borrow(), WriterState::Ready);
        assert_eq!(sink.written(), 20);
    }

    /// Rows that the database will never accept are dropped one by one, the others are written.
    #[tokio::test(start_paused = true)]
    async fn bad_rows_do_not_stop_the_rest() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let (_history, state, past) = past();
        let task = tokio::spawn(until_closed(sink.clone(), rx, past, config()));
        for (station, rows) in [("a", 10), (BAD_NAME, 3), ("b", 10)] {
            tx.send(batch(station, rows)).await.expect("writer running");
        }
        tx.send(events(&[1.0, BAD_VALUE, 2.0, 3.0]))
            .await
            .expect("writer running");
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(*state.borrow(), WriterState::Ready);
        assert_eq!(sink.written(), 20);
        // Only the bad row was dropped, the order of creation is preserved (the queue limit in the
        // test is 3 events, but the database responds, so it does not apply).
        assert_eq!(sink.event_values(), [1.0, 2.0, 3.0]);
        tx.send(batch("a", 1)).await.expect("writer running");
        drop(tx);
        task.await.expect("no panic");
        assert_eq!(sink.written(), 21);
    }

    #[tokio::test(start_paused = true)]
    async fn hanging_write_is_an_error() {
        let sink = FakeSink::default();
        sink.state().hangs = true;
        let (tx, rx) = mpsc::channel(8);
        let (_history, state, past) = past();
        let task = tokio::spawn(until_closed(sink.clone(), rx, past, config()));
        tx.send(batch("a", 5)).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(*state.borrow(), WriterState::Failing);
        sink.state().hangs = false;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(*state.borrow(), WriterState::Ready);
        assert_eq!(sink.written(), 5);
        drop(tx);
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn burst_larger_than_the_cap_is_written_whole_while_db_answers() {
        let sink = FakeSink::default();
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        // The limit is 3 events, but the database responds: nothing to drop.
        tx.send(events(&[1.0, 2.0, 3.0, 4.0, 5.0]))
            .await
            .expect("writer running");
        tokio::time::sleep(Duration::from_millis(1)).await;
        let written = sink.state().events_written.len();
        assert_eq!(written, 5);

        drop(tx);
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn burst_is_trimmed_once_its_write_fails() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        // The first attempt is not in a pause after a failure yet: nothing to trim before it, after
        // it there is.
        tx.send(events(&[1.0, 2.0, 3.0, 4.0, 5.0]))
            .await
            .expect("writer running");
        tokio::time::sleep(Duration::from_millis(50)).await;
        sink.set_down(false);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(sink.event_values(), [3.0, 4.0, 5.0]);

        drop(tx);
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn events_behind_a_locked_rule_are_capped() {
        let sink = FakeSink::default();
        sink.state().rules_locked = true;
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        // The database responds, but the queue is stuck behind a rule change whose row is held by
        // someone else's transaction: the same limit saves memory.
        tx.send(Write::RuleChanges(no_changes()))
            .await
            .expect("writer running");
        tx.send(events(&[1.0, 2.0, 3.0, 4.0, 5.0]))
            .await
            .expect("writer running");
        tokio::time::sleep(Duration::from_millis(50)).await;
        sink.state().rules_locked = false;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(sink.event_values(), [3.0, 4.0, 5.0]);

        drop(tx);
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn events_wait_for_db_and_overflow_drops_oldest() {
        let sink = FakeSink::default();
        sink.set_down(true);
        let (tx, rx) = mpsc::channel(8);
        let task = tokio::spawn(until_closed(sink.clone(), rx, no_past(), config()));

        // The limit is 3 events: of 4 the last 3 remain.
        tx.send(batch("a", 5)).await.expect("writer running");
        tx.send(events(&[1.0, 2.0])).await.expect("writer running");
        tx.send(events(&[3.0, 4.0])).await.expect("writer running");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(sink.state().events_written.is_empty());

        sink.set_down(false);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(sink.event_values(), [2.0, 3.0, 4.0]);
        // After an outage events go first, without waiting for the accumulated observations.
        let calls = sink.state().calls.clone();
        assert_eq!(calls.first(), Some(&"events"));
        assert_eq!(sink.written(), 5);

        drop(tx);
        task.await.expect("no panic");
    }
}
