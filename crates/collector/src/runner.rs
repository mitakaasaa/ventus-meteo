//! The polling loop: live data and catching up on what was missed.
//!
//! A poll takes the last minutes ([`Provider::poll_window`]). If the previous one was earlier than
//! that (the service was down, the network was lost, the source did not respond), there is a gap
//! between them, and it is filled from the archive of the source ([`Provider::fetch`]):
//! - **recent** (not older than `RunnerConfig::recent`): before the next poll, oldest first
//!   ([`Origin::CatchUp`]). The order matters: the rule engine does not check measurements older
//!   than those already checked, and after live data the rule transitions of the downtime would be
//!   lost. So that current values do not wait for it, the last minutes are requested too, once per
//!   `RunnerConfig::interval` between the archive requests ([`Origin::Preview`]);
//! - **the rest**: in the background, in the pauses between polls, newest first
//!   ([`Origin::History`]): rules are not checked against it. The processor needs the recent part
//!   (rule windows), the old one goes past it, straight into history.
//!
//! Everything is in one task: no more than one request to the source at a time. While the database
//! is down, the past is not collected: it would push live data out of the writer's buffer; if the
//! database writes slowly, we wait. This does not apply to a short gap (a single archive request):
//! that is almost the same data as the live one, and stopping the rules because of it would cost
//! more.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use ventus_core::{Batch, Origin, WriterState};

use crate::backlog::{Covered, Holes, Span};
use crate::{Provider, ProviderError};

/// Pause after a failed request; doubles with every failure, including the first. It is short: the
/// window of the next poll closes a single failure, and there will be nothing to catch up on.
const RETRY: Duration = Duration::from_secs(5);
/// How long live data waits for catching up if the archive does not respond or the database is
/// down, over the whole catch-up: successful pieces between failures do not reset it. Time when the
/// whole source does not respond does not count: there is no live data anyway.
const CATCH_UP_PATIENCE: Duration = Duration::from_secs(600);
/// After this many failures in a row a piece is halved: only a part of it may be unavailable (a
/// single report that the archive cannot return). Failures before that have the usual pause (≈30
/// s).
const SPLIT_AFTER: u32 = 3;
/// After this many failures in a row of a one-step piece we check whether the archive responds at
/// all (the neighbouring step): skipping a piece when the archive is down, and not the piece, means
/// losing events for nothing.
const PROBE_AFTER: u32 = 2;
/// Pause before returning to the pieces of history that could not be fetched; doubles with every
/// round that gave nothing, including the first.
const HOLES_RETRY: Duration = Duration::from_secs(60);
const MAX_HOLES_RETRY: Duration = Duration::from_secs(3_600);

/// Polling schedule and catch-up depth.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Pause between successful polls.
    pub interval: Duration,
    /// A random addition to the pause (0..jitter), so as not to hit the source exactly on the
    /// clock.
    pub jitter: Duration,
    /// Upper limit of the pause on repeated errors (the pause doubles up to this value).
    pub max_backoff: Duration,
    /// How old the missed data to catch up on may be; zero: do not catch up.
    pub backfill: TimeDelta,
    /// Which part of the past the processor needs (windows and rule states), and not only history.
    pub recent: TimeDelta,
}

/// Where the collected data goes. Both channels are bounded, on overflow the collector waits.
#[derive(Debug, Clone)]
pub struct Outputs {
    /// The processor: live data and the recent past.
    pub processor: mpsc::Sender<Batch>,
    /// The database writer: the past that only history needs.
    pub history: mpsc::Sender<Batch>,
    /// Whether the writer is ready to accept the past.
    pub writer: watch::Receiver<WriterState>,
}

/// The polling loop of a provider until the stop signal. `covered` is what is already in the
/// database.
///
/// The channels are bounded: if a receiver cannot keep up, sending waits and the next poll is put
/// off (backpressure).
///
/// The stop signal interrupts everything, including a request (up to a timeout per page) and
/// waiting for space in a channel: otherwise `docker stop` would get to SIGKILL, and the writer
/// would have no time to flush its buffer. What was interrupted is not lost: at the next start it
/// is a gap in the data.
pub async fn run<P: Provider>(
    provider: P,
    outputs: Outputs,
    covered: Covered,
    config: RunnerConfig,
    mut shutdown: watch::Receiver<bool>,
) {
    let name = provider.name();
    let mut collector = Collector::new(provider, outputs, &covered, config);
    tokio::select! {
        Closed = collector.run() => {
            tracing::info!(provider = name, "receiver closed, collector stops");
        }
        _ = shutdown.changed() => {
            tracing::info!(provider = name, "shutdown, collector stops");
        }
    }
}

/// The receiver of the data has stopped.
#[derive(Debug)]
struct Closed;

#[derive(Debug)]
enum Failure {
    Closed,
    /// The source does not respond: there is no fresh data either.
    Source(ProviderError),
    /// There is fresh data, but catching up fails.
    CatchUp(CollectError),
}

#[derive(Debug, Error)]
enum CollectError {
    #[error(transparent)]
    Provider(#[from] ProviderError),
    #[error("database is not available, missed data is not collected")]
    StorageDown,
}

impl From<Closed> for Failure {
    fn from(_: Closed) -> Self {
        Self::Closed
    }
}

struct Collector<P> {
    provider: P,
    outputs: Outputs,
    config: RunnerConfig,
    /// Until when everything is collected (or listed in `holes`).
    complete_until: DateTime<Utc>,
    /// Gaps that are filled in the background.
    holes: Holes,
    /// Pieces of `holes` that could not be fetched: the next round comes after the others.
    failed_holes: Holes,
    /// When to begin the next round and how many rounds in a row gave nothing.
    retry_holes_at: Instant,
    fruitless_passes: u32,
    history: HistorySplit,
    /// Failures in a row of requests for the last minutes: a poll or fresh values.
    source_failures: u32,
    catch_up: CatchUp,
    /// When to request fresh values next if catching up is still going on.
    next_preview: Instant,
}

/// How badly catching up fails. Lives until live data begins.
#[derive(Debug, Default)]
struct CatchUp {
    /// Failures in a row.
    failures: u32,
    /// Failures in a row of the current piece: halving starts a new count.
    piece_failures: u32,
    /// How long live data has already waited because of failures, over the whole catch-up.
    waited: Duration,
    /// Since when time has not been added to `waited` yet.
    waiting_since: Option<Instant>,
    /// A piece could not be fetched and is being halved: how much to request at a time (`None`: as
    /// much as the source returns).
    span_limit: Option<TimeDelta>,
    /// Until when to request by `span_limit`: after that, whole pieces again.
    split_until: Option<DateTime<Utc>>,
    /// Whether the archive responds while a one-step piece cannot be fetched: `Some(true)`: the
    /// neighbouring step was returned (the piece itself is the problem), `Some(false)`: it was not
    /// (the archive is down), `None`: not checked.
    archive_answers: Option<bool>,
    /// What was late for the start of the break is already collected ([`Provider::fetch_late`]).
    late_fetched: bool,
}

impl CatchUp {
    /// A request started at `started` failed. Waiting is counted from the start of the first failed
    /// attempt: a timeout is also time that live data waits.
    fn failed(&mut self, started: Instant) {
        self.waiting_since.get_or_insert(started);
        self.failures = self.failures.saturating_add(1);
    }

    /// The piece itself could not be fetched (and not that, say, the database is down).
    fn piece_failed(&mut self) {
        self.piece_failures = self.piece_failures.saturating_add(1);
    }

    /// The piece up to `to` was received by a request started at `started`: the request itself
    /// would have been made without failures too.
    fn succeeded(&mut self, started: Instant, to: DateTime<Utc>) {
        if let Some(since) = self.waiting_since.take() {
            self.waited += started.saturating_duration_since(since);
        }
        self.failures = 0;
        self.piece_failures = 0;
        self.archive_answers = None;
        if self.split_until.is_some_and(|until| to >= until) {
            self.span_limit = None;
            self.split_until = None;
        }
    }

    /// The whole source has stopped responding, or we are waiting for the writer: this time we do
    /// not wait for the archive.
    fn pause(&mut self) {
        if let Some(since) = self.waiting_since.take() {
            self.waited += since.elapsed();
        }
    }

    /// How long live data has waited because of failures, including the current one.
    fn waited(&self) -> Duration {
        self.waited
            + self
                .waiting_since
                .map_or(Duration::ZERO, |since| since.elapsed())
    }

    /// What to do with the piece `span` that could not be fetched just now.
    fn next_step(&self, span: Span, step: TimeDelta) -> Retry {
        if self.span_limit.is_none() && self.piece_failures < SPLIT_AFTER {
            Retry::Same
        } else if span.duration() > step {
            Retry::Split
        } else if self.archive_answers == Some(true) {
            // The neighbouring step was returned and this one failed again: this one is the
            // problem.
            Retry::Skip
        } else if self.piece_failures < PROBE_AFTER {
            Retry::Same
        } else {
            Retry::Probe
        }
    }

    /// The next request is half of `span` (not less than the step `step`) until the end of the
    /// piece that we began to halve is passed.
    fn split(&mut self, span: Span, step: TimeDelta) {
        self.split_until.get_or_insert(span.to);
        self.span_limit = Some(half(span.duration(), step));
        self.piece_failures = 0;
        self.archive_answers = None;
    }

    /// The neighbouring step was returned (`true`) or not. If it was, the piece has one more
    /// attempt.
    fn probed(&mut self, answered: bool) {
        self.archive_answers = Some(answered);
        if answered {
            self.piece_failures = 0;
        }
    }

    /// A one-step piece cannot be fetched and is skipped: after that, whole pieces again.
    fn skipped(&mut self) {
        self.failures = 0;
        self.piece_failures = 0;
        self.span_limit = None;
        self.split_until = None;
        self.archive_answers = None;
    }

    /// Pause before the next attempt. While a piece is being halved and the archive responds, the
    /// pause is short: the piece is the suspect, and its halves are checked quickly. If the
    /// database or the archive is down, it is the usual growing one: frequent requests would give
    /// nothing there.
    fn retry_in(&self, max: Duration, error: &CollectError) -> Duration {
        let archive_works = self.archive_answers != Some(false);
        if self.span_limit.is_some() && archive_works && !matches!(error, CollectError::StorageDown)
        {
            RETRY
        } else {
            backoff(RETRY, max, self.failures)
        }
    }
}

/// How to go on after a failed piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retry {
    /// The same piece once more.
    Same,
    /// Half of the piece.
    Split,
    /// Check whether the archive responds (the neighbouring step).
    Probe,
    /// Skip the piece (to the background, without events).
    Skip,
}

/// How many unavailable steps in a row are looked for one by one while the archive responds. Beyond
/// that it is a period the archive does not return, and its pieces are put off as a whole:
/// otherwise a long period like this would be walked at a minute per poll, and the history older
/// than it would wait.
const MAX_REFUSED_STEPS: u32 = 5;

/// A piece of history that cannot be fetched is halved, as in catching up, so that a single
/// unavailable minute does not hold the whole piece. In the background no one is waiting, so there
/// is no patience and there are no pauses: each attempt comes after the next poll. But there is no
/// point in halving when the whole archive is down. So after a failure, if the archive did not
/// answer the request right before it, we check a step that the archive has already returned: if it
/// is returned, our piece is the problem; if not, the archive is down, and pieces are put off as a
/// whole, without halving and checks, until the first success. The round does not end at that:
/// otherwise an accidental failure of the check would throw away what has been walked, and a long
/// unavailable period with an unstable archive would never be passed.
#[derive(Debug, Default)]
struct HistorySplit {
    split: Option<Split>,
    archive: Archive,
    /// The last step that the archive returned, for the check.
    good: Option<Span>,
    /// Unavailable steps in a row: adjacent, without a success between them, while the archive
    /// responds.
    refused_steps: u32,
    /// Start of the last one put off: the next failure continues the series only if it ends here.
    refused_edge: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy)]
struct Split {
    /// How much to request at a time.
    limit: TimeDelta,
    /// How far (back: history goes from new to old): the start of the first piece that failed, but
    /// not older than the catch-up depth.
    until: DateTime<Utc>,
    /// Its end: newer gaps are halved on their own (a failure in one of those starts a new halving,
    /// and the previous one starts over later: extra requests, but no losses).
    end: DateTime<Utc>,
    /// The unavailable minute has been found and put off: from here on the piece doubles with every
    /// success.
    found: bool,
}

/// What is known about the archive by the time of the next failure.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum Archive {
    /// The previous request failed (or there were no requests): a check is needed.
    #[default]
    Unknown,
    /// The previous request succeeded.
    Answers,
    /// The check failed: until a success or a new round there are no checks and no halving.
    Down,
}

/// What to do with a piece that could not be fetched.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Refusal {
    /// Halve: the piece stays in place, the next request is half of it.
    Split,
    /// Put it off.
    Defer,
}

impl HistorySplit {
    /// How much to request from the gap that ends at `to`: `None` is as much as the source returns.
    fn limit(&self, to: DateTime<Utc>) -> Option<TimeDelta> {
        self.split.filter(|s| to <= s.end).map(|s| s.limit)
    }

    /// Which step to check after a failure. `None`: no check is needed, the previous request
    /// decides. It is needed in the middle of an unavailable period too: otherwise an archive that
    /// went down in the meantime would get requests one after another until the end of the round.
    fn probe(&self, step: TimeDelta, fallback: DateTime<Utc>) -> Option<Span> {
        (self.archive == Archive::Unknown)
            .then(|| self.good.or_else(|| Span::new(fallback - step, fallback)))
            .flatten()
    }

    /// A new round over what was put off: the archive could have come back or gone down (what we
    /// know is up to an hour old), and the unavailable part could have become shorter.
    fn new_pass(&mut self) {
        self.archive = Archive::Unknown;
        self.refused_steps = 0;
        self.refused_edge = None;
    }

    /// We collect nothing older than `oldest`: halving also ends where its piece has gone beyond
    /// the depth.
    fn forget_before(&mut self, oldest: DateTime<Utc>) {
        if let Some(split) = &mut self.split {
            if split.end <= oldest {
                self.split = None;
            } else {
                split.until = split.until.max(oldest);
            }
        }
        if self.good.is_some_and(|good| good.to <= oldest) {
            self.good = None;
        }
    }

    /// `span` was returned.
    fn answered(&mut self, span: Span, step: TimeDelta, max: TimeDelta) {
        self.archive = Archive::Answers;
        self.refused_steps = 0;
        self.refused_edge = None;
        self.good = Span::new(span.from.max(span.to - step), span.to);
        if let Some(split) = &mut self.split
            && span.to <= split.end
        {
            if span.from <= split.until {
                self.split = None;
            } else if split.found {
                split.limit = (split.limit * 2).min(max);
            }
        }
    }

    /// `span` was not returned; `alive`: the archive does respond (the previous request or the
    /// check).
    fn refused(&mut self, span: Span, step: TimeDelta, alive: bool) -> Refusal {
        if !alive {
            self.archive = Archive::Down;
            self.split = None;
            // The checked step itself may have become unavailable: the next check takes a fresh
            // one.
            self.good = None;
            return Refusal::Defer;
        }
        self.archive = Archive::Unknown;
        if self.refused_edge != Some(span.to) {
            self.refused_steps = 0;
        }
        let current = self.split.filter(|s| span.to <= s.end);
        if span.duration() > step {
            if self.refused_steps >= MAX_REFUSED_STEPS {
                if current.is_some() {
                    self.split = None;
                }
                self.refused_edge = Some(span.from);
                return Refusal::Defer;
            }
            self.split = Some(Split {
                limit: half(span.duration(), step),
                until: current.map_or(span.from, |s| s.until.min(span.from)),
                end: current.map_or(span.to, |s| s.end),
                found: false,
            });
            return Refusal::Split;
        }
        // The minute itself is unavailable.
        self.refused_steps = self.refused_steps.saturating_add(1);
        self.refused_edge = Some(span.from);
        if let Some(split) = &mut self.split
            && span.to <= split.end
        {
            if span.from <= split.until || self.refused_steps >= MAX_REFUSED_STEPS {
                self.split = None;
            } else {
                split.found = true;
            }
        }
        Refusal::Defer
    }
}

/// Half of `span`, rounded up to whole steps `step`, but not less than a step.
fn half(span: TimeDelta, step: TimeDelta) -> TimeDelta {
    let step = step.num_milliseconds().max(1);
    let steps = (span.num_milliseconds() + step - 1) / step;
    TimeDelta::milliseconds(step * ((steps + 1) / 2).max(1))
}

impl<P: Provider> Collector<P> {
    fn new(mut provider: P, outputs: Outputs, covered: &Covered, config: RunnerConfig) -> Self {
        // Catching up is off: we do not ask for the past at all.
        if let Some(last) = covered.last_data()
            && !config.backfill.is_zero()
        {
            provider.resume(last);
        }
        let overlap = overlap(&provider);
        let mut holes = covered.holes(provider.step(), overlap);
        let complete_until = match covered.last() {
            Some(last) => last - overlap,
            // We were down for longer than the catch-up depth.
            None if covered.earlier.is_some() => covered.since,
            // The first run: there are no rule states yet, nothing to bring up to date, so live
            // data comes at once and the past in the background.
            None => {
                let now = now();
                if let Some(all) = Span::new(covered.since, now - overlap) {
                    holes.add(all);
                }
                now - overlap
            }
        };
        Self {
            provider,
            outputs,
            config,
            complete_until,
            holes,
            failed_holes: Holes::default(),
            retry_holes_at: Instant::now(),
            fruitless_passes: 0,
            history: HistorySplit::default(),
            source_failures: 0,
            catch_up: CatchUp::default(),
            next_preview: Instant::now(),
        }
    }

    async fn run(&mut self) -> Closed {
        loop {
            let result = self.round().await;
            let polled = result.is_ok();
            let pause = match result {
                Ok(()) => self.config.interval,
                Err(Failure::Closed) => return Closed,
                Err(Failure::Source(error)) => {
                    self.catch_up.pause();
                    self.source_failures = self.source_failures.saturating_add(1);
                    let pause = backoff(RETRY, self.config.max_backoff, self.source_failures);
                    tracing::warn!(
                        provider = self.provider.name(),
                        %error,
                        failures = self.source_failures,
                        retry_in_s = pause.as_secs(),
                        "poll failed"
                    );
                    pause
                }
                Err(Failure::CatchUp(error)) => {
                    // Fresh values must keep coming without the archive too.
                    let pause = self.catch_up.retry_in(self.config.interval, &error);
                    tracing::warn!(
                        provider = self.provider.name(),
                        %error,
                        failures = self.catch_up.failures,
                        waited_s = self.catch_up.waited().as_secs(),
                        piece_minutes = self.catch_up.span_limit.map(|l| l.num_minutes()),
                        retry_in_s = pause.as_secs(),
                        "cannot fetch missed data"
                    );
                    pause
                }
            };
            let next = Instant::now() + pause + jitter(self.config.jitter);
            // The poll failed: all the more reason not to knock on the archive.
            if polled && let Err(Closed) = self.fill_holes(next).await {
                return Closed;
            }
            tokio::time::sleep_until(next).await;
        }
    }

    /// The recent missed part, then the poll.
    async fn round(&mut self) -> Result<(), Failure> {
        self.catch_up().await?;

        let polled_at = now();
        let batch = self.provider.poll().await.map_err(Failure::Source)?;
        self.source_failures = 0;
        self.catch_up = CatchUp::default();
        // Catching up is off: `complete_until` is the time of the previous poll minus the overlap.
        if self.config.backfill.is_zero()
            && let Some(lost) = Span::new(
                self.complete_until + overlap(&self.provider),
                polled_at - self.provider.poll_window(),
            )
        {
            tracing::warn!(
                provider = self.provider.name(),
                from = %lost.from,
                to = %lost.to,
                minutes = lost.duration().num_minutes(),
                "no backfill (WEATHERD_BACKFILL_HOURS=0 or the source has no archive): data for this period is not collected"
            );
        }
        // Catching up failed, but the poll succeeded. Live data is more important: the rest goes to
        // the background.
        if let Some(missed) = self.missed(polled_at) {
            tracing::warn!(
                provider = self.provider.name(),
                from = %missed.from,
                to = %missed.to,
                "cannot catch up, going live: rule events for this period will be missing"
            );
            self.holes.add(missed);
        }
        self.complete_until = polled_at - overlap(&self.provider);
        // Even an empty one: the receivers learn that catching up is over.
        self.outputs
            .processor
            .send(batch)
            .await
            .map_err(|_| Failure::Closed)
    }

    /// What was missed between what is collected and what a poll at the moment `now` will return.
    fn missed(&self, now: DateTime<Utc>) -> Option<Span> {
        let from = self.complete_until.max(now - self.config.backfill);
        Span::new(from, now - self.provider.poll_window())
    }

    /// Collects what was late for the start of the break. If it fails, catching up does not wait
    /// for it.
    async fn fetch_late(&mut self) -> Result<(), Closed> {
        let batch = match self.provider.fetch_late().await {
            Ok(batch) => batch,
            Err(error) => {
                tracing::warn!(
                    provider = self.provider.name(),
                    %error,
                    "cannot fetch what was late before the gap"
                );
                return Ok(());
            }
        };
        self.catch_up.late_fetched = true;
        // The downtime was long: rules are not checked against a past this old.
        let recent_from = now() - self.config.recent;
        let (recent, old): (Vec<_>, Vec<_>) =
            (batch.observations.into_iter()).partition(|obs| obs.observed_at >= recent_from);
        for (observations, origin, output) in [
            (old, Origin::History, &self.outputs.history),
            (recent, Origin::CatchUp, &self.outputs.processor),
        ] {
            if !observations.is_empty() {
                let batch = Batch {
                    source: batch.source,
                    origin,
                    stations: batch.stations.clone(),
                    observations,
                };
                send(output, batch).await?;
            }
        }
        Ok(())
    }

    /// Collects the recent missed part. `Ok`: it is time to poll, either because we have caught up
    /// or because it is not worth waiting any longer.
    async fn catch_up(&mut self) -> Result<(), Failure> {
        let mut reported = false;
        let mut late_asked = false;
        while let Some(missed) = self.missed(now()) {
            // A single request and then live data: we wait neither for separate fresh values nor
            // for the writer.
            let short = missed.duration() <= self.provider.fetch_span();
            if !short || self.catch_up.failures > 0 {
                self.preview().await?;
            }
            let Some(missed) = self.leave_old_to_background(missed) else {
                return Ok(());
            };
            if !short {
                // While we wait for the writer, we are not waiting for the archive.
                self.catch_up.pause();
                if !self.writer_is_free(self.next_preview).await {
                    continue;
                }
            }
            if !std::mem::replace(&mut reported, true) {
                tracing::info!(
                    provider = self.provider.name(),
                    from = %missed.from,
                    minutes = missed.duration().num_minutes(),
                    "catching up before live data"
                );
            }
            // Before all of the catching up: otherwise the rules would consider these measurements
            // already checked, and after a crash in the middle of catching up there would be no way
            // to find them.
            if !self.catch_up.late_fetched && !std::mem::replace(&mut late_asked, true) {
                self.fetch_late().await?;
            }
            // With a margin beyond the start of the polling window: it moves while the request is
            // running.
            let end = missed.to + self.provider.poll_window() - overlap(&self.provider);
            let limit = (self.catch_up.span_limit).unwrap_or_else(|| self.provider.fetch_span());
            let span = Span {
                from: missed.from,
                to: end.min(missed.from + limit),
            };
            let started = Instant::now();
            let fetched = if short {
                self.provider.fetch(span).await.map_err(CollectError::from)
            } else {
                self.fetch_past(span).await
            };
            match fetched {
                Ok(batch) => {
                    self.catch_up.succeeded(started, span.to);
                    self.complete_until = span.to;
                    let batch = Batch {
                        origin: Origin::CatchUp,
                        ..batch
                    };
                    send(&self.outputs.processor, batch).await?;
                }
                Err(error) => {
                    self.catch_up.failed(started);
                    if self.catch_up.waited() >= CATCH_UP_PATIENCE {
                        // We have waited long enough: live data now, the rest in the background.
                        tracing::warn!(
                            provider = self.provider.name(),
                            %error,
                            waited_s = self.catch_up.waited().as_secs(),
                            "missed data keeps failing, catch-up is given up"
                        );
                        return Ok(());
                    }
                    self.handle_failed_piece(span, error).await?;
                }
            }
        }
        if reported {
            tracing::info!(provider = self.provider.name(), "caught up, going live");
        }
        Ok(())
    }

    /// Catching up is only for the recent past, for which rules are checked: what is older goes to
    /// the background. Returns what remains to be caught up.
    fn leave_old_to_background(&mut self, missed: Span) -> Option<Span> {
        let recent_from = now() - self.config.recent;
        if missed.from >= recent_from {
            return Some(missed);
        }
        if let Some(old) = Span::new(missed.from, recent_from.min(missed.to)) {
            self.holes.add(old);
        }
        self.complete_until = recent_from;
        Span::new(recent_from, missed.to)
    }

    /// Decides what to do with a piece of catching up that could not be fetched. `Ok`: it is
    /// skipped, we go on at once; an error: we try again after a pause.
    async fn handle_failed_piece(
        &mut self,
        span: Span,
        error: CollectError,
    ) -> Result<(), Failure> {
        // The database is down: the piece has nothing to do with it, there is no reason to halve
        // it.
        if matches!(error, CollectError::StorageDown) {
            return Err(Failure::CatchUp(error));
        }
        self.catch_up.piece_failed();
        let step = self.provider.step();
        match self.catch_up.next_step(span, step) {
            Retry::Same => return Err(Failure::CatchUp(error)),
            Retry::Split => {
                self.catch_up.split(span, step);
                return Err(Failure::CatchUp(error));
            }
            Retry::Probe => {
                // The data of the neighbouring step is not needed: it will come in its turn, the
                // order is more important than one extra request.
                let next = Span::new(span.to, (span.to + step).min(now()));
                let answered = match next {
                    Some(next) => self.provider.fetch(next).await.is_ok(),
                    None => false,
                };
                self.catch_up.probed(answered);
                return Err(Failure::CatchUp(error));
            }
            Retry::Skip => {}
        }
        // A single step is unavailable: only it will be left without events.
        tracing::warn!(
            provider = self.provider.name(),
            %error,
            from = %span.from,
            to = %span.to,
            "cannot fetch this period, skipping it: its rule events will be missing"
        );
        self.holes.add(span);
        self.complete_until = span.to;
        self.catch_up.skipped();
        Ok(())
    }

    /// Fresh values until catching up reaches them: at once and then once per `interval`. Through
    /// `fetch` and not `poll`: a poll would remember them as collected and never return them again.
    async fn preview(&mut self) -> Result<(), Failure> {
        if Instant::now() < self.next_preview {
            return Ok(());
        }
        let now = now();
        let span = Span {
            from: now - self.provider.poll_window(),
            to: now,
        };
        let batch = self.provider.fetch(span).await.map_err(Failure::Source)?;
        self.source_failures = 0;
        self.next_preview = Instant::now() + self.config.interval;
        let batch = Batch {
            origin: Origin::Preview,
            ..batch
        };
        send(&self.outputs.processor, batch).await?;
        Ok(())
    }

    /// Waits until the writer has written what it received, but no longer than until `until`: the
    /// channel to it is short, and the processor, which does not wait for the database, would drop
    /// the excess.
    async fn writer_is_free(&mut self, until: Instant) -> bool {
        let free = self.outputs.writer.wait_for(|s| *s != WriterState::Busy);
        // An error means that the writer has stopped; sending will notice that.
        tokio::time::timeout_at(until, free).await.is_ok()
    }

    /// Fills gaps until it is time for the next poll. A request started in time is finished: the
    /// poll will wait for seconds, its window overlaps that.
    async fn fill_holes(&mut self, until: Instant) -> Result<(), Closed> {
        let oldest = now() - self.config.backfill;
        self.holes.forget_before(oldest);
        self.history.forget_before(oldest);
        if self.holes.is_empty() && Instant::now() >= self.retry_holes_at {
            self.holes = std::mem::take(&mut self.failed_holes);
            self.holes.forget_before(oldest);
            self.history.new_pass();
        }
        if self.holes.is_empty() {
            return Ok(());
        }
        let mut received = false;
        while Instant::now() < until && self.writer_is_free(until).await {
            let (max, step) = (self.provider.fetch_span(), self.provider.step());
            let Some(whole) = self.holes.newest(max) else {
                break;
            };
            let span = match self.history.limit(whole.to) {
                Some(limit) => self.holes.newest(limit).unwrap_or(whole),
                None => whole,
            };
            let output = if span.to > now() - self.config.recent {
                &self.outputs.processor
            } else {
                &self.outputs.history
            };
            // Space comes before the request: if the writer cannot keep up, there is no reason to
            // download, and the live poll must not wait.
            let reserved = tokio::time::timeout_at(until, output.clone().reserve_owned()).await;
            let permit = match reserved {
                Ok(Ok(permit)) => permit,
                Ok(Err(_)) => return Err(Closed),
                Err(_) => break,
            };
            match self.fetch_past(span).await {
                Ok(batch) => {
                    received = true;
                    self.fruitless_passes = 0;
                    self.history.answered(span, step, max);
                    self.holes.shrink(span);
                    if !batch.is_empty() {
                        permit.send(Batch {
                            origin: Origin::History,
                            ..batch
                        });
                    }
                }
                // The piece has nothing to do with it: we will go on from it.
                Err(CollectError::StorageDown) => break,
                Err(CollectError::Provider(error)) => {
                    self.handle_refused_history(span, error).await;
                    // We go on after the next poll.
                    break;
                }
            }
        }
        if self.holes.is_empty() && !self.failed_holes.is_empty() {
            self.fruitless_passes = self.fruitless_passes.saturating_add(1);
            let pause = backoff(HOLES_RETRY, MAX_HOLES_RETRY, self.fruitless_passes);
            self.retry_holes_at = Instant::now() + pause;
        }
        let left = self.holes.total() + self.failed_holes.total();
        if left.is_zero() {
            tracing::info!(provider = self.provider.name(), "missed history is filled");
        } else if received {
            tracing::info!(
                provider = self.provider.name(),
                left_minutes = left.num_minutes(),
                "filling missed history"
            );
        }
        Ok(())
    }

    /// Decides whether a piece of history that could not be fetched is tried again in smaller parts
    /// or deferred until the next pass.
    async fn handle_refused_history(&mut self, span: Span, error: ProviderError) {
        let step = self.provider.step();
        // Whether the archive responds. The data of the checked step is not needed: it is already
        // collected or will come with its own gap.
        let fallback = now() - self.provider.poll_window();
        let alive = match self.history.probe(step, fallback) {
            Some(probe) => self.provider.fetch(probe).await.is_ok(),
            None => self.history.archive != Archive::Down,
        };
        // Only this piece may be unavailable, and then the others must not wait.
        let refusal = self.history.refused(span, step, alive);
        tracing::warn!(
            provider = self.provider.name(),
            %error,
            from = %span.from,
            to = %span.to,
            archive_answers = alive,
            ?refusal,
            "cannot fetch missed history"
        );
        if refusal == Refusal::Defer {
            self.holes.shrink(span);
            self.failed_holes.add(span);
        }
    }

    /// A request to the archive, if there is somewhere to write.
    async fn fetch_past(&mut self, span: Span) -> Result<Batch, CollectError> {
        if *self.outputs.writer.borrow() == WriterState::Failing {
            return Err(CollectError::StorageDown);
        }
        Ok(self.provider.fetch(span).await?)
    }
}

/// "Now" for computing periods.
#[cfg(not(test))]
fn now() -> DateTime<Utc> {
    Utc::now()
}

/// Time is virtual in the tests: an hour's pause must give an hour's gap.
#[cfg(test)]
use tests::now;

/// How many of the last minutes of a poll to consider collected incompletely: reports are published
/// with a delay. The rest of the window (1/6) is a margin for the pause between polls: while the
/// pause is shorter, the next poll itself picks up what was late and there is no need to catch up.
fn overlap<P: Provider>(provider: &P) -> TimeDelta {
    provider.poll_window() * 5 / 6
}

async fn send(output: &mpsc::Sender<Batch>, batch: Batch) -> Result<(), Closed> {
    if batch.is_empty() {
        return Ok(());
    }
    output.send(batch).await.map_err(|_| Closed)
}

/// `initial * 2^failures`, but not more than `max`.
fn backoff(initial: Duration, max: Duration, failures: u32) -> Duration {
    let factor = 2u32.saturating_pow(failures.min(16));
    initial.saturating_mul(factor).min(max)
}

/// A pseudorandom addition 0..max. Cryptographic strength is not needed: we take the nanoseconds of
/// the clock so as not to pull in the `rand` dependency for one delay.
fn jitter(max: Duration) -> Duration {
    let max_ms = u64::try_from(max.as_millis()).unwrap_or(u64::MAX);
    if max_ms == 0 {
        return Duration::ZERO;
    }
    let nanos = u64::from(Utc::now().timestamp_subsec_nanos());
    Duration::from_millis(nanos % max_ms)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, LazyLock, Mutex};

    use ventus_core::{Metrics, Observation, Source, StationId};

    use super::*;
    use crate::synthetic::{Mix, Synthetic, SyntheticConfig};

    const WINDOW: TimeDelta = TimeDelta::minutes(12);

    /// Real time at the start plus the virtual time since then.
    pub(super) fn now() -> DateTime<Utc> {
        static START: LazyLock<(DateTime<Utc>, Instant)> =
            LazyLock::new(|| (Utc::now(), Instant::now()));
        let (time, instant) = *START;
        time + TimeDelta::from_std(instant.elapsed()).expect("in range")
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Call {
        Poll,
        Fetch(Span),
        /// A `fetch` of the last minutes.
        Preview,
    }

    /// A source that remembers requests; its archive or all of it can be "taken down".
    #[derive(Clone, Default)]
    struct Fake {
        state: Arc<Mutex<State>>,
    }

    #[derive(Default)]
    struct State {
        calls: Vec<Call>,
        source_down: bool,
        archive_down: bool,
        /// The archive does not return periods with these times.
        refuses: Vec<DateTime<Utc>>,
        /// How long the archive prepares a response.
        archive_delay: Duration,
        /// How long the archive thinks before it refuses (a timeout).
        failure_delay: Duration,
        /// This many of the next requests for the last minutes will fail.
        fail_next: u32,
        /// Every request with this number fails, to the archive or not.
        fail_every: Option<usize>,
        /// Every request to the archive with this number fails.
        archive_fails_every: Option<usize>,
        /// Only every request to the archive with this number succeeds.
        archive_succeeds_every: Option<usize>,
        /// How many requests to the archive there were.
        fetches: usize,
        /// Pieces that the archive returned.
        delivered: Vec<Span>,
        /// There is nothing new.
        empty: bool,
        /// Where to resume from ([`Provider::resume`]).
        resumed: Option<DateTime<Utc>>,
        /// How many of the next requests for late reports will fail; `None`: there are no late
        /// ones.
        late: Option<u32>,
    }

    impl Fake {
        fn state(&self) -> std::sync::MutexGuard<'_, State> {
            self.state.lock().expect("not poisoned")
        }

        fn fetched(&self) -> Vec<Span> {
            let state = self.state();
            let spans = state.calls.iter().filter_map(|c| match c {
                Call::Fetch(span) => Some(*span),
                _ => None,
            });
            spans.collect()
        }

        /// Requests of catching up: before the first poll (a poll comes only when catching up is
        /// over).
        fn caught_up(&self) -> Vec<Span> {
            let state = self.state();
            let calls = state.calls.iter().take_while(|c| **c != Call::Poll);
            let spans = calls.filter_map(|c| match c {
                Call::Fetch(span) => Some(*span),
                _ => None,
            });
            spans.collect()
        }

        fn count(&self, call: Call) -> usize {
            self.state().calls.iter().filter(|c| **c == call).count()
        }

        fn polls(&self) -> usize {
            self.count(Call::Poll)
        }

        fn answer(&self, call: Call, at: DateTime<Utc>) -> Result<Batch, ProviderError> {
            let mut state = self.state();
            state.calls.push(call);
            let unlucky = state
                .fail_every
                .is_some_and(|n| state.calls.len().is_multiple_of(n));
            let refused = match call {
                _ if unlucky => true,
                Call::Poll | Call::Preview if state.fail_next > 0 => {
                    state.fail_next -= 1;
                    true
                }
                Call::Poll | Call::Preview => state.source_down,
                Call::Fetch(span) => {
                    state.fetches += 1;
                    let n = state.fetches;
                    let refuses = &state.refuses;
                    state.source_down
                        || state.archive_down
                        || refuses.iter().any(|&t| span.from <= t && t < span.to)
                        || state
                            .archive_fails_every
                            .is_some_and(|k| n.is_multiple_of(k))
                        || state
                            .archive_succeeds_every
                            .is_some_and(|k| !n.is_multiple_of(k))
                }
            };
            if refused {
                return Err(ProviderError::Status {
                    status: 503,
                    url: "test".to_owned(),
                });
            }
            if let Call::Fetch(span) = call {
                state.delivered.push(span);
            }
            if state.empty {
                return Ok(Batch::new(Source::MscSwob));
            }
            Ok(observed(at))
        }
    }

    impl Provider for Fake {
        fn name(&self) -> &'static str {
            "fake"
        }

        fn source(&self) -> Source {
            Source::MscSwob
        }

        async fn poll(&mut self) -> Result<Batch, ProviderError> {
            self.answer(Call::Poll, now())
        }

        fn poll_window(&self) -> TimeDelta {
            WINDOW
        }

        async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
            if now() - span.to < TimeDelta::minutes(1) {
                return self.answer(Call::Preview, now());
            }
            let delay = self.state().archive_delay;
            tokio::time::sleep(delay).await;
            let answer = self.answer(Call::Fetch(span), span.from);
            if answer.is_err() {
                let delay = self.state().failure_delay;
                tokio::time::sleep(delay).await;
            }
            answer
        }

        fn resume(&mut self, last_data: DateTime<Utc>) {
            self.state().resumed = Some(last_data);
        }

        async fn fetch_late(&mut self) -> Result<Batch, ProviderError> {
            let mut state = self.state();
            match state.late {
                None => Ok(Batch::new(Source::MscSwob)),
                Some(0) => {
                    let last = state.resumed.expect("resumed");
                    Ok(observed(last - TimeDelta::minutes(40)))
                }
                Some(n) => {
                    state.late = Some(n - 1);
                    Err(ProviderError::NoData)
                }
            }
        }

        fn fetch_span(&self) -> TimeDelta {
            TimeDelta::hours(1)
        }

        fn step(&self) -> TimeDelta {
            TimeDelta::minutes(1)
        }
    }

    fn config() -> RunnerConfig {
        RunnerConfig {
            interval: Duration::from_secs(60),
            jitter: Duration::ZERO,
            max_backoff: Duration::from_secs(600),
            backfill: TimeDelta::days(7),
            recent: TimeDelta::hours(25),
        }
    }

    /// One observation with this time.
    fn observed(at: DateTime<Utc>) -> Batch {
        Batch {
            observations: vec![Observation {
                station: StationId::new("msc", "a"),
                source: Source::MscSwob,
                observed_at: at,
                fetched_at: now(),
                metrics: Metrics::default(),
            }],
            ..Batch::new(Source::MscSwob)
        }
    }

    /// The database has everything except the last `hours` hours.
    fn stopped(hours: i64) -> Covered {
        let since = now() - TimeDelta::days(7);
        let minutes = (7 * 24 - hours) * 60;
        Covered {
            since,
            minutes: (0..=minutes)
                .map(|m| since + TimeDelta::minutes(m))
                .collect(),
            earlier: Some(since - TimeDelta::hours(1)),
        }
    }

    /// The database has nothing for the last `hours` hours, we do not catch up on anything older.
    fn nothing_for(hours: i64, earlier: bool) -> (Covered, RunnerConfig) {
        let since = now() - TimeDelta::hours(hours);
        let covered = Covered {
            since,
            minutes: Vec::new(),
            earlier: earlier.then(|| since - TimeDelta::hours(1)),
        };
        let config = RunnerConfig {
            backfill: TimeDelta::hours(hours),
            ..config()
        };
        (covered, config)
    }

    struct Running {
        processor: mpsc::Receiver<Batch>,
        history: mpsc::Receiver<Batch>,
        writer: watch::Sender<WriterState>,
        stop: watch::Sender<bool>,
    }

    impl Running {
        /// The next batch; fresh values in the middle of catching up are skipped.
        async fn next(&mut self) -> Batch {
            let deadline = Instant::now() + Duration::from_secs(24 * 3_600);
            loop {
                let batch = self.processor.recv().await.expect("collector works");
                assert!(Instant::now() < deadline, "only fresh values for a day");
                if batch.origin != Origin::Preview {
                    return batch;
                }
            }
        }

        /// Batches for the processor up to the first live one, inclusive.
        async fn until_live(&mut self) -> Vec<Batch> {
            let mut batches = Vec::new();
            while batches.last().map(|b: &Batch| b.origin) != Some(Origin::Live) {
                batches.push(self.next().await);
            }
            batches
        }

        /// Receives and forgets everything, for tests that look only at the requests. The collector
        /// works while the returned senders are alive.
        fn discard_batches(mut self) -> (watch::Sender<WriterState>, watch::Sender<bool>) {
            tokio::spawn(async move { while self.history.recv().await.is_some() {} });
            tokio::spawn(async move { while self.processor.recv().await.is_some() {} });
            (self.writer, self.stop)
        }
    }

    fn start(fake: &Fake, covered: Covered, config: RunnerConfig) -> Running {
        spawn(fake.clone(), covered, config)
    }

    fn spawn<P: Provider + 'static>(
        provider: P,
        covered: Covered,
        config: RunnerConfig,
    ) -> Running {
        let (processor_tx, processor) = mpsc::channel(1_000);
        let (history_tx, history) = mpsc::channel(1);
        let (writer, writer_rx) = watch::channel(WriterState::Ready);
        let outputs = Outputs {
            processor: processor_tx,
            history: history_tx,
            writer: writer_rx,
        };
        let (stop, shutdown) = watch::channel(false);
        tokio::spawn(run(provider, outputs, covered, config, shutdown));
        Running {
            processor,
            history,
            writer,
            stop,
        }
    }

    /// A synthetic network on the virtual clock of the tests.
    struct SyntheticAt(Synthetic);

    impl Provider for SyntheticAt {
        fn name(&self) -> &'static str {
            self.0.name()
        }

        fn source(&self) -> Source {
            self.0.source()
        }

        async fn poll(&mut self) -> Result<Batch, ProviderError> {
            Ok(self.0.poll_at(now()))
        }

        fn poll_window(&self) -> TimeDelta {
            self.0.poll_window()
        }

        async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
            Ok(self.0.fetch_at(span, now()))
        }

        fn fetch_span(&self) -> TimeDelta {
            self.0.fetch_span()
        }

        fn step(&self) -> TimeDelta {
            self.0.step()
        }
    }

    /// (station, minute) pairs of the batches.
    fn pairs<'a>(batches: impl IntoIterator<Item = &'a Batch>) -> Vec<(String, DateTime<Utc>)> {
        let observations = batches.into_iter().flat_map(|b| &b.observations);
        let pairs = observations.map(|o| (o.station.as_str().to_owned(), o.observed_at));
        pairs.collect()
    }

    /// The synthetic provider with the real loop of the collector: after downtime (catching up,
    /// then a poll) exactly what the archive would return has come, without losses and without
    /// repeats within the catch-up and the poll.
    #[tokio::test(start_paused = true)]
    async fn synthetic_network_is_collected_whole_after_a_pause() {
        let network = SyntheticConfig {
            stations: 200,
            mix: Mix::default(),
            seed: 7,
        };
        let stopped_at = now() - TimeDelta::hours(3);
        let provider = SyntheticAt(Synthetic::new(network.clone()).expect("valid"));
        let mut running = spawn(provider, stopped(3), config());
        let mut batches = running.until_live().await;
        tokio::time::sleep(Duration::from_secs(30 * 60)).await;
        while let Ok(batch) = running.processor.try_recv() {
            batches.push(batch);
        }
        assert!(
            running.history.try_recv().is_err(),
            "all within the horizon"
        );
        let end = now();

        let (live, past): (Vec<&Batch>, Vec<&Batch>) =
            batches.iter().partition(|b| b.origin == Origin::Live);
        let past: Vec<&Batch> = past
            .into_iter()
            .filter(|b| b.origin == Origin::CatchUp)
            .collect();
        for part in [&live, &past] {
            let mut pairs = pairs(part.iter().copied());
            let all = pairs.len();
            pairs.sort();
            pairs.dedup();
            assert_eq!(pairs.len(), all, "no repeats");
        }
        // Everything published before the last poll: the delay is at most 8 minutes.
        let wanted = |t: &DateTime<Utc>| *t > stopped_at && *t <= end - TimeDelta::minutes(9);
        let mut got = pairs(batches.iter().filter(|b| b.origin != Origin::Preview));
        got.retain(|(_, t)| wanted(t));
        got.sort();
        got.dedup();
        let archive = Synthetic::new(network).expect("valid");
        let span = Span {
            from: stopped_at - TimeDelta::hours(1),
            to: end,
        };
        let mut expected = pairs([&archive.fetch_at(span, end + TimeDelta::hours(1))]);
        expected.retain(|(_, t)| wanted(t));
        expected.sort();
        assert!(expected.len() > 5_000, "{}", expected.len());
        assert_eq!(got.len(), expected.len());
        assert!(got == expected, "same pairs");
    }

    /// A period without breaks, oldest first.
    fn assert_continuous(spans: &[Span]) {
        for pair in spans.windows(2) {
            assert_eq!(pair[0].to, pair[1].from);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn missed_hours_come_in_order_before_live_data() {
        let fake = Fake::default();
        let mut running = start(&fake, stopped(5), config());

        let batches = running.until_live().await;
        let spans = fake.fetched();
        // 5 hours and a margin of 10 minutes for late reports, without the last 10 minutes.
        assert_eq!(spans.len(), 5);
        assert_continuous(&spans);
        let now = now();
        assert!(now - spans[0].from >= TimeDelta::minutes(5 * 60 + 10));
        // The polling window begins before the end of what was caught up: there is no gap between
        // them.
        assert!(spans[4].to > now - WINDOW && spans[4].to < now);

        let (_live, past) = batches.split_last().expect("not empty");
        assert!(past.iter().all(|b| b.origin == Origin::CatchUp));
        let times: Vec<_> = past.iter().map(|b| b.observations[0].observed_at).collect();
        assert!(times.is_sorted(), "{times:?}");
    }

    /// What was late for the shutdown comes before catching up, once; its failure does not hinder
    /// catching up.
    #[tokio::test(start_paused = true)]
    async fn late_data_from_before_the_gap_comes_first() {
        for failures in [0, 1] {
            let fake = Fake::default();
            fake.state().late = Some(failures);
            let covered = stopped(5);
            let last = covered.last().expect("data");
            let mut running = start(&fake, covered, config());

            let mut batches = running.until_live().await;
            assert_eq!(fake.state().resumed, Some(last));
            batches.retain(|b| b.origin == Origin::CatchUp);
            let times: Vec<_> = batches
                .iter()
                .map(|b| b.observations[0].observed_at)
                .collect();
            assert!(times.is_sorted(), "{times:?}");
            let late = times
                .iter()
                .filter(|&&t| t == last - TimeDelta::minutes(40));
            // It failed: the provider will return them with a poll.
            assert_eq!(late.count(), if failures == 0 { 1 } else { 0 });
            assert_eq!(fake.fetched().len(), 5);
        }
    }

    /// The downtime is longer than the rule horizon: what was late for its beginning is only for
    /// history.
    #[tokio::test(start_paused = true)]
    async fn late_data_older_than_the_rules_look_goes_to_history() {
        let fake = Fake::default();
        fake.state().late = Some(0);
        let covered = stopped(50);
        let late = covered.last().expect("data") - TimeDelta::minutes(40);
        let mut running = start(&fake, covered, config());
        let batch = running.history.recv().await.expect("collector works");
        assert_eq!(batch.origin, Origin::History);
        assert_eq!(batch.observations[0].observed_at, late);
        let batches = running.until_live().await;
        let mut times = batches.iter().map(|b| b.observations[0].observed_at);
        assert!(times.all(|t| t > late));
    }

    #[tokio::test(start_paused = true)]
    async fn no_backfill_means_nothing_to_resume() {
        let fake = Fake::default();
        let config = RunnerConfig {
            backfill: TimeDelta::zero(),
            ..config()
        };
        start(&fake, stopped(5), config).until_live().await;
        assert_eq!(fake.state().resumed, None);
    }

    #[tokio::test(start_paused = true)]
    async fn short_pause_needs_no_archive() {
        let fake = Fake::default();
        let mut covered = stopped(0);
        // The poll was a minute ago: the window of the next one will collect what was late.
        covered.minutes.push(now() - TimeDelta::minutes(1));
        let mut running = start(&fake, covered, config());
        assert_eq!(running.next().await.origin, Origin::Live);
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(fake.fetched(), []);
        assert!(fake.polls() >= 5);
    }

    #[tokio::test(start_paused = true)]
    async fn old_history_is_filled_after_going_live_and_bypasses_the_processor() {
        let fake = Fake::default();
        let mut running = start(&fake, stopped(48), config());
        assert_eq!(running.until_live().await.len(), 25 + 1);

        // 23 hours older than a day (and the margin of 10 minutes): newest first.
        let mut times = Vec::new();
        for _ in 0..24 {
            let batch = running.history.recv().await.expect("collector works");
            assert_eq!(batch.origin, Origin::History);
            times.push(batch.observations[0].observed_at);
        }
        assert!(times.iter().rev().is_sorted(), "{times:?}");
        assert!(times[0] < now() - config().recent);
        assert!(times[23] <= now() - TimeDelta::hours(48));

        // Everything is collected: only polls from here on.
        let fetched = fake.fetched().len();
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(fake.fetched().len(), fetched);
    }

    #[tokio::test(start_paused = true)]
    async fn first_launch_goes_live_at_once() {
        let fake = Fake::default();
        let (covered, config) = nothing_for(30, false);
        let mut running = start(&fake, covered, config);
        assert_eq!(running.next().await.origin, Origin::Live);
        // The past follows: for a day through the processor (rule windows), anything older into
        // history.
        assert_eq!(running.next().await.origin, Origin::History);
        running.history.recv().await.expect("collector works");
    }

    /// On the first run the source did not respond: the time from the start to the first poll is
    /// not lost.
    #[tokio::test(start_paused = true)]
    async fn first_launch_remembers_time_before_the_first_poll() {
        let fake = Fake::default();
        let (covered, config) = nothing_for(30, false);
        let (processor, _processor) = mpsc::channel(1);
        let (history, _history) = mpsc::channel(1);
        let (_writer, writer) = watch::channel(WriterState::Ready);
        let outputs = Outputs {
            processor,
            history,
            writer,
        };
        let collector = Collector::new(fake, outputs, &covered, config);
        assert_eq!(collector.missed(now()), None);
        let missed = collector.missed(now() + TimeDelta::hours(1));
        let missed = missed.expect("an hour without polls");
        assert_eq!(missed.duration().num_minutes(), 58);
    }

    /// We were down for longer than we catch up: there are rule states, and they have to be brought
    /// up to date in order.
    #[tokio::test(start_paused = true)]
    async fn long_downtime_is_not_a_first_launch() {
        let fake = Fake::default();
        let (covered, config) = nothing_for(6, true);
        let mut running = start(&fake, covered, config);
        let batches = running.until_live().await;
        assert_eq!(batches.len(), 6 + 1);
        assert_continuous(&fake.fetched());
    }

    /// Current values do not wait for catching up: the first ones come at once, then once a minute,
    /// and the order of what was missed does not change because of that.
    #[tokio::test(start_paused = true)]
    async fn fresh_values_come_at_once_and_every_minute() {
        let fake = Fake::default();
        fake.state().archive_delay = Duration::from_secs(20);
        let started = Instant::now();
        let mut running = start(&fake, stopped(10), config());
        let mut previews = Vec::new();
        let mut caught_up = 0;
        loop {
            let batch = running.processor.recv().await.expect("collector works");
            match batch.origin {
                Origin::Preview => previews.push(started.elapsed().as_secs()),
                Origin::CatchUp => caught_up += 1,
                Origin::Live => break,
                Origin::History => panic!("everything is recent"),
            }
        }
        // 10 hours of downtime and the minutes that passed while catching up.
        assert_eq!(caught_up, 10 + 1);
        assert_eq!(previews, [0, 60, 120, 180]);
        assert_continuous(&fake.fetched());
        // The poll does not know about them: it will return these minutes again, now for history
        // and rules.
        assert_eq!(fake.polls(), 1);

        // There is nothing to catch up on, so there is no reason for a separate request.
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(fake.count(Call::Preview), previews.len());
    }

    /// The source did not respond, then came back: what was missed still comes before live data.
    #[tokio::test(start_paused = true)]
    async fn order_is_kept_after_an_outage_of_the_source() {
        let fake = Fake::default();
        fake.state().source_down = true;
        let mut running = start(&fake, stopped(3), config());
        // Longer than we agree to wait for the archive: the poll fails too, so there is nothing to
        // wait for.
        tokio::time::sleep(CATCH_UP_PATIENCE * 6).await;
        assert!(fake.count(Call::Preview) > 0);
        running.processor.try_recv().expect_err("nothing yet");

        // The poll came back a little earlier than the archive: we give the archive time again.
        *fake.state() = State {
            archive_down: true,
            ..State::default()
        };
        while fake.fetched().is_empty() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(fake.polls(), 0);
        *fake.state() = State::default();
        // 3 hours of downtime, an hour without the source and a live batch.
        assert_eq!(running.until_live().await.len(), 3 + 1 + 1);
        assert_continuous(&fake.fetched());
    }

    #[tokio::test(start_paused = true)]
    async fn live_data_does_not_wait_for_a_broken_archive_forever() {
        let fake = Fake::default();
        fake.state().archive_down = true;
        let started = Instant::now();
        let mut running = start(&fake, stopped(3), config());
        assert_eq!(running.next().await.origin, Origin::Live);
        assert!(started.elapsed() >= CATCH_UP_PATIENCE);
        assert!(started.elapsed() < CATCH_UP_PATIENCE * 2);
        // All this time fresh values came every minute.
        assert!(fake.count(Call::Preview) >= 10);

        // The archive was down for even longer and came back: what was missed comes completely, but
        // no longer in order.
        tokio::time::sleep(Duration::from_secs(6 * 3_600)).await;
        assert!(fake.polls() > 300);
        fake.state().archive_down = false;
        fake.state().calls.clear();
        // 3 hours of downtime and the 10 minutes that we waited for the archive.
        let mut past = 0;
        while past < 4 {
            past += usize::from(running.next().await.origin == Origin::History);
        }
        tokio::time::sleep(Duration::from_secs(6 * 3_600)).await;
        assert_eq!(fake.fetched().len(), 4);
    }

    /// Rare failures of the source neither put live data off forever nor silence fresh values.
    #[tokio::test(start_paused = true)]
    async fn patience_ends_even_if_the_source_fails_now_and_then() {
        for every in 2..12 {
            let fake = Fake::default();
            *fake.state() = State {
                archive_down: true,
                fail_every: Some(every),
                ..State::default()
            };
            let mut running = start(&fake, stopped(3), config());
            let started = Instant::now();
            let mut last = started;
            loop {
                let batch = running.processor.recv().await.expect("collector works");
                // A minute between fresh values, a little more after a failure.
                assert!(last.elapsed() <= Duration::from_secs(180), "every {every}");
                last = Instant::now();
                let waited = started.elapsed();
                assert!(waited < CATCH_UP_PATIENCE * 2, "every {every}: {waited:?}");
                if batch.origin == Origin::Live {
                    assert!(waited >= CATCH_UP_PATIENCE, "every {every}: {waited:?}");
                    break;
                }
            }
        }
    }

    /// The window of the next poll closes a single failed poll: neither the archive nor the
    /// database is needed for that.
    #[tokio::test(start_paused = true)]
    async fn single_failed_poll_costs_nothing() {
        let fake = Fake::default();
        let mut running = start(&fake, stopped(0), config());
        assert_eq!(running.until_live().await.len(), 1);
        running.writer.send_replace(WriterState::Failing);
        fake.state().fail_next = 1;
        let polled = Instant::now();
        assert_eq!(running.next().await.origin, Origin::Live);
        assert!(polled.elapsed() < Duration::from_secs(90));
        assert_eq!(fake.fetched(), []);
    }

    /// A failure of several minutes with the database down: the gap is short, and the rules do not
    /// stop because of it.
    #[tokio::test(start_paused = true)]
    async fn short_gap_does_not_wait_for_the_database() {
        let fake = Fake::default();
        let mut running = start(&fake, stopped(0), config());
        running.until_live().await;
        running.writer.send_replace(WriterState::Failing);
        fake.state().source_down = true;
        tokio::time::sleep(Duration::from_secs(400)).await;
        fake.state().source_down = false;
        fake.state().calls.clear();
        let restored = Instant::now();
        let batches = running.until_live().await;
        let origins: Vec<_> = batches.iter().map(|b| b.origin).collect();
        assert_eq!(origins, [Origin::CatchUp, Origin::Live]);
        assert!(restored.elapsed() < Duration::from_secs(400));
        assert_eq!(fake.fetched().len(), 1);
    }

    /// The archive does not return one minute of the downtime: only it is left without events, and
    /// live data waits for it no longer than a couple of minutes. Accidental failures in between do
    /// not change that.
    #[tokio::test(start_paused = true)]
    async fn refused_minute_costs_only_that_minute() {
        for fails_every in [None, Some(5)] {
            let fake = Fake::default();
            let refused = now() - TimeDelta::hours(8) + TimeDelta::seconds(30);
            *fake.state() = State {
                refuses: vec![refused],
                archive_fails_every: fails_every,
                ..State::default()
            };
            let started = Instant::now();
            let mut running = start(&fake, stopped(12), config());
            let batches = running.until_live().await;
            let waited = started.elapsed();
            assert!(
                waited < Duration::from_secs(180),
                "{fails_every:?}: {waited:?}"
            );
            let times: Vec<_> = batches
                .iter()
                .map(|b| b.observations[0].observed_at)
                .collect();
            assert!(times.is_sorted(), "{times:?}");

            // Everything was returned except one minute, the one that the archive does not return.
            let delivered = fake.state().delivered.clone();
            let gaps: Vec<Span> = delivered
                .windows(2)
                .filter_map(|pair| Span::new(pair[0].to, pair[1].from))
                .collect();
            assert_eq!(gaps.len(), 1, "{fails_every:?}: {gaps:?}");
            let gap = gaps[0];
            assert_eq!(gap.duration(), TimeDelta::minutes(1));
            assert!(gap.from <= refused && refused < gap.to);

            // The archive has been repaired: the minute comes in the background.
            fake.state().refuses.clear();
            fake.state().archive_fails_every = None;
            loop {
                let batch = running.next().await;
                if batch.origin == Origin::History {
                    assert_eq!(batch.observations[0].observed_at, gap.from);
                    break;
                }
            }
        }
    }

    /// The archive went down for two and a half minutes in the middle of catching up: halving gets
    /// down to a minute, but it must not be skipped: the neighbouring one is unavailable too, so
    /// the piece is not the problem. The archive came back: there is not a single gap.
    #[tokio::test(start_paused = true)]
    async fn short_archive_outage_costs_nothing() {
        let fake = Fake::default();
        fake.state().archive_delay = Duration::from_secs(3);
        let mut running = start(&fake, stopped(12), config());
        assert_eq!(running.next().await.origin, Origin::CatchUp);
        fake.state().archive_down = true;
        tokio::time::sleep(Duration::from_secs(150)).await;
        fake.state().archive_down = false;
        let batches = running.until_live().await;
        assert!(batches.iter().all(|b| b.origin != Origin::History));

        // In the order of requests, without omissions: the background would have fetched anything
        // skipped later.
        let delivered = fake.state().delivered.clone();
        let gaps: Vec<Span> = delivered
            .windows(2)
            .filter_map(|pair| Span::new(pair[0].to, pair[1].from))
            .collect();
        assert!(gaps.is_empty(), "{gaps:?}");
        // The failures came with a growing pause and not every 5 s.
        let failed = fake.fetched().len() - fake.state().delivered.len();
        assert!(failed <= 14, "{failed} requests to a dead archive");
    }

    /// Patience is the time that live data waits because of failures, and the timeout of a failed
    /// request is waiting too. The archive returns each piece on the second attempt, the first is a
    /// timeout of 30 s.
    #[tokio::test(start_paused = true)]
    async fn failed_requests_count_towards_patience() {
        let fake = Fake::default();
        *fake.state() = State {
            archive_succeeds_every: Some(2),
            failure_delay: Duration::from_secs(30),
            ..State::default()
        };
        let started = Instant::now();
        let mut running = start(&fake, stopped(24), config());
        running.until_live().await;
        let waited = started.elapsed();
        assert!(
            waited >= CATCH_UP_PATIENCE && waited < CATCH_UP_PATIENCE + Duration::from_secs(120),
            "{waited:?}"
        );
    }

    /// A database that is down is not a failure of the piece: later, on a single failure of the
    /// archive, the piece is not halved at once, and while the database is down the pause between
    /// attempts grows in the middle of halving too.
    #[test]
    fn storage_down_is_not_a_failure_of_the_piece() {
        let step = TimeDelta::minutes(1);
        let piece =
            Span::new(now() - TimeDelta::hours(2), now() - TimeDelta::hours(1)).expect("not empty");
        let mut catch_up = CatchUp::default();
        for _ in 0..5 {
            catch_up.failed(Instant::now());
        }
        catch_up.failed(Instant::now());
        catch_up.piece_failed();
        assert_eq!(catch_up.next_step(piece, step), Retry::Same);

        catch_up.split(piece, step);
        let max = Duration::from_secs(60);
        let archive = CollectError::Provider(ProviderError::Status {
            status: 503,
            url: "test".to_owned(),
        });
        assert_eq!(catch_up.retry_in(max, &archive), RETRY);
        assert_eq!(catch_up.retry_in(max, &CollectError::StorageDown), max);
    }

    /// If a minute is unavailable while the neighbouring one is returned, only that minute is
    /// skipped; if the neighbouring one is not returned, the archive is down and there is nothing
    /// to skip.
    #[test]
    fn minute_is_skipped_only_while_the_archive_answers() {
        let step = TimeDelta::minutes(1);
        let from = now() - TimeDelta::hours(1);
        let minute = Span::new(from, from + step).expect("not empty");
        let mut catch_up = CatchUp {
            span_limit: Some(step),
            ..CatchUp::default()
        };
        let fail = |catch_up: &mut CatchUp| {
            catch_up.failed(Instant::now());
            catch_up.piece_failed();
            catch_up.next_step(minute, step)
        };
        assert_eq!(fail(&mut catch_up), Retry::Same);
        assert_eq!(fail(&mut catch_up), Retry::Probe);
        catch_up.probed(false);
        assert_eq!(fail(&mut catch_up), Retry::Probe);
        catch_up.probed(true);
        assert_eq!(fail(&mut catch_up), Retry::Skip);
    }

    /// The archive returns a piece on the third attempt: each one comes quickly by itself, but
    /// together they would put live data off for the whole catch-up. Patience is for the whole
    /// catch-up.
    #[tokio::test(start_paused = true)]
    async fn patience_is_shared_by_the_whole_catch_up() {
        let fake = Fake::default();
        fake.state().archive_succeeds_every = Some(3);
        let started = Instant::now();
        let mut running = start(&fake, stopped(24), config());
        let batches = running.until_live().await;
        let waited = started.elapsed();
        assert!(
            waited >= CATCH_UP_PATIENCE && waited < CATCH_UP_PATIENCE + Duration::from_secs(120),
            "{waited:?}"
        );
        let caught_up = batches.len() - 1;
        assert!((5..24).contains(&caught_up), "{caught_up}");
        // Failures one at a time do not halve pieces (the background catch-up that began right
        // after does halve them).
        let spans = fake.caught_up();
        assert!(!spans.is_empty());
        assert!(
            spans
                .iter()
                .all(|s| s.duration() == TimeDelta::hours(1) || s.to > now() - WINDOW)
        );
        // The rest is in the background.
        fake.state().archive_succeeds_every = None;
        while running.next().await.origin != Origin::History {}
    }

    /// The database writes more slowly than the archive responds: the next piece waits, fresh
    /// values do not.
    #[tokio::test(start_paused = true)]
    async fn catch_up_does_not_outrun_the_writer() {
        let fake = Fake::default();
        fake.state().archive_delay = Duration::from_secs(3);
        let mut running = start(&fake, stopped(5), config());
        assert_eq!(running.next().await.origin, Origin::CatchUp);
        running.writer.send_replace(WriterState::Busy);
        let previews = fake.count(Call::Preview);
        tokio::time::sleep(Duration::from_secs(600)).await;
        // The second piece has been requested, the third has not.
        assert_eq!(fake.fetched().len(), 2);
        assert!(fake.count(Call::Preview) >= previews + 9);
        assert_eq!(fake.polls(), 0);

        running.writer.send_replace(WriterState::Ready);
        running.until_live().await;
        assert_continuous(&fake.fetched());
    }

    /// The first poll after catching up brought nothing new, but catching up is over.
    #[tokio::test(start_paused = true)]
    async fn end_of_catch_up_is_announced_without_new_data() {
        let fake = Fake::default();
        fake.state().empty = true;
        let mut running = start(&fake, stopped(3), config());
        let first = running.processor.recv().await.expect("collector works");
        assert_eq!(first.origin, Origin::Live);
        assert!(first.is_empty());
    }

    /// A moment inside each minute of the period, for an archive that refuses all of it.
    fn every_minute_of(period: Span) -> Vec<DateTime<Utc>> {
        (0..period.duration().num_minutes())
            .map(|m| period.from + TimeDelta::minutes(m) + TimeDelta::seconds(30))
            .collect()
    }

    /// What of `[from, to)` `spans` leaves uncovered: the omissions, ascending.
    fn uncovered(mut spans: Vec<Span>, from: DateTime<Utc>, to: DateTime<Utc>) -> Vec<Span> {
        spans.sort_by_key(|s| s.from);
        let mut gaps = Vec::new();
        let mut reached = from;
        for s in spans {
            gaps.extend(Span::new(reached, s.from.min(to)));
            reached = reached.max(s.to);
        }
        gaps.extend(Span::new(reached, to));
        gaps
    }

    /// The archive does not return some minutes of history, both within the windows (through the
    /// processor) and older: a piece with them is halved, and only they are left without data; we
    /// return to them more and more rarely. The same for a continuous period of several minutes.
    #[tokio::test(start_paused = true)]
    async fn refused_history_minute_costs_only_that_minute() {
        for (hours_ago, minutes) in [(3, 1), (28, 1), (3, 3)] {
            let fake = Fake::default();
            let (covered, config) = nothing_for(30, false);
            let since = covered.since;
            let collected_until = now() - overlap(&fake);
            let first = now() - TimeDelta::hours(hours_ago) + TimeDelta::seconds(30);
            let refused: Vec<_> = (0..minutes)
                .map(|m| first + TimeDelta::minutes(m))
                .collect();
            fake.state().refuses = refused.clone();
            let running = start(&fake, covered, config);
            let _alive = running.discard_batches();

            tokio::time::sleep(Duration::from_secs(12 * 3_600)).await;
            let delivered = fake.state().delivered.clone();
            // By the time we got to the oldest, it had gone beyond the catch-up depth.
            let gaps = uncovered(delivered, since + TimeDelta::hours(1), collected_until);
            let case = format!("{minutes} min {hours_ago} h ago");
            assert_eq!(gaps.len(), 1, "{case}: {gaps:?}");
            assert_eq!(gaps[0].duration(), TimeDelta::minutes(minutes), "{case}");
            assert!(refused.iter().all(|&t| gaps[0].from <= t && t < gaps[0].to));
            // Halving takes about log2(60) requests, after that retries come more and more rarely,
            // down to once an hour (for the one 28 h ago, until the minute goes beyond the catch-up
            // depth).
            let bad = fake
                .fetched()
                .into_iter()
                .filter(|s| s.from <= first && first < s.to)
                .count();
            let most = 15 + 15 * usize::try_from(minutes).expect("small");
            assert!((6..most).contains(&bad), "{case}: {bad}");
        }
    }

    /// After a restart there is a single gap in history with an unavailable minute in it: there
    /// were no requests before, so nothing tells whether the archive is down; the check decides,
    /// and the piece is halved.
    #[tokio::test(start_paused = true)]
    async fn lone_refused_hole_is_split_after_a_restart() {
        let fake = Fake::default();
        let since = now() - TimeDelta::days(7);
        let hole = Span::new(
            now() - TimeDelta::hours(28),
            now() - TimeDelta::hours(28) + TimeDelta::minutes(40),
        )
        .expect("not empty");
        let covered = Covered {
            since,
            minutes: (0..=7 * 24 * 60)
                .map(|m| since + TimeDelta::minutes(m))
                .filter(|&t| !(hole.from < t && t < hole.to))
                .collect(),
            earlier: Some(since - TimeDelta::hours(1)),
        };
        let refused = hole.from + TimeDelta::minutes(20) + TimeDelta::seconds(30);
        fake.state().refuses = vec![refused];
        let running = start(&fake, covered, config());
        let _alive = running.discard_batches();

        tokio::time::sleep(Duration::from_secs(6 * 3_600)).await;
        let gaps = uncovered(fake.state().delivered.clone(), hole.from, hole.to);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert_eq!(gaps[0].duration(), TimeDelta::minutes(1));
        assert!(gaps[0].from <= refused && refused < gaps[0].to);
    }

    /// The archive does not return six hours of the past but returns the rest: after several
    /// minutes found one by one it is a period, and its pieces are put off as a whole. Otherwise it
    /// would be walked at a minute per poll, and the history older than it would wait for hours.
    #[tokio::test(start_paused = true)]
    async fn long_refused_period_does_not_hold_older_history() {
        let fake = Fake::default();
        let (covered, config) = nothing_for(30, false);
        let collected_until = now() - overlap(&fake);
        let period = Span::new(now() - TimeDelta::hours(20), now() - TimeDelta::hours(14))
            .expect("not empty");
        fake.state().refuses = every_minute_of(period);
        let running = start(&fake, covered, config);
        let _alive = running.discard_batches();

        tokio::time::sleep(Duration::from_secs(4 * 3_600)).await;
        // The catch-up depth has moved in 4 hours: we look from 25 h ago.
        let from = collected_until - TimeDelta::hours(25) + TimeDelta::minutes(10);
        let gaps = uncovered(fake.state().delivered.clone(), from, collected_until);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        let gap = gaps[0];
        assert!(gap.from <= period.from && period.to <= gap.to, "{gap:?}");
        // The piece at the old edge of the period is put off as a whole: it is not longer than an
        // hour.
        assert!(
            gap.duration() <= period.duration() + TimeDelta::hours(1),
            "{gap:?}"
        );
    }

    /// The archive went down while an unavailable period was being walked: the very first failure
    /// is checked, and after that pieces are put off without checks until a new round, not two
    /// requests per poll.
    #[tokio::test(start_paused = true)]
    async fn dead_archive_during_a_refused_period_is_not_probed_every_poll() {
        let fake = Fake::default();
        let (covered, config) = nothing_for(30, false);
        let period = Span::new(now() - TimeDelta::hours(28), now() - TimeDelta::hours(8))
            .expect("not empty");
        fake.state().refuses = every_minute_of(period);
        let running = start(&fake, covered, config);
        let _alive = running.discard_batches();

        tokio::time::sleep(Duration::from_secs(15 * 60)).await;
        // The minutes of the period have been found, its pieces are put off as a whole.
        let whole = |s: &Span| {
            s.duration() == fake.fetch_span() && period.from <= s.from && s.to <= period.to
        };
        assert!(fake.fetched().iter().any(whole), "{:?}", fake.fetched());
        let before = fake.fetched().len();
        fake.state().archive_down = true;
        tokio::time::sleep(Duration::from_secs(30 * 60)).await;
        let to_dead: Vec<i64> = fake
            .fetched()
            .into_iter()
            .skip(before)
            .map(|s| s.duration().num_minutes())
            .collect();
        // A request per poll and a check per round, not two requests per poll.
        let probes = to_dead.iter().filter(|&&m| m == 1).count();
        assert!(probes <= 3, "{to_dead:?}");
        assert!(to_dead.len() <= 31 + 3, "{to_dead:?}");
    }

    /// The archive does not return a long period and also fails at random: a failed check puts off
    /// only its own piece, the walk goes on, and the history older than the period is collected.
    /// Ending the round on it would throw away what has been walked, and the walk would never end.
    #[tokio::test(start_paused = true)]
    async fn unstable_archive_does_not_stop_a_refused_period_walk() {
        let fake = Fake::default();
        let (covered, config) = nothing_for(30, false);
        let collected_until = now() - overlap(&fake);
        let period = Span::new(now() - TimeDelta::hours(24), now() - TimeDelta::hours(4))
            .expect("not empty");
        *fake.state() = State {
            refuses: every_minute_of(period),
            archive_fails_every: Some(7),
            ..State::default()
        };
        let running = start(&fake, covered, config);
        let _alive = running.discard_batches();

        tokio::time::sleep(Duration::from_secs(3 * 3_600)).await;
        // Older than the period but still within the catch-up depth.
        let older = Span::new(
            collected_until - TimeDelta::hours(27),
            period.from - TimeDelta::hours(1),
        )
        .expect("not empty");
        let gaps = uncovered(fake.state().delivered.clone(), older.from, older.to);
        assert_eq!(gaps, [], "older history is collected");
    }

    /// A failed check forgets its step: if the step itself has become unavailable, the next check
    /// takes a fresh one right before the polling window.
    #[test]
    fn failed_probe_forgets_its_step() {
        let step = TimeDelta::minutes(1);
        let base = now() - TimeDelta::days(1);
        let at = |m: i64| base + TimeDelta::minutes(m);
        let span = |from: i64, to: i64| Span::new(at(from), at(to)).expect("not empty");

        let mut history = HistorySplit::default();
        history.answered(span(100, 160), step, TimeDelta::hours(1));
        assert_eq!(history.refused(span(0, 60), step, true), Refusal::Split);
        assert_eq!(history.probe(step, at(500)), Some(span(159, 160)));
        assert_eq!(history.refused(span(30, 60), step, false), Refusal::Defer);
        assert_eq!(
            history.limit(at(30)),
            None,
            "no split while the archive is down"
        );
        assert_eq!(
            history.probe(step, at(500)),
            None,
            "no probes while it is down"
        );
        history.new_pass();
        assert_eq!(history.probe(step, at(500)), Some(span(499, 500)));
    }

    /// A series consists of adjacent failures only: scattered unavailable minutes (for example, in
    /// a round over what was put off) do not make the next piece a "period", and it is halved.
    #[test]
    fn only_adjacent_refused_minutes_make_a_period() {
        let step = TimeDelta::minutes(1);
        let base = now() - TimeDelta::days(1);
        let at = |m: i64| base + TimeDelta::minutes(m);
        let span = |from: i64, to: i64| Span::new(at(from), at(to)).expect("not empty");

        let mut history = HistorySplit::default();
        for m in [500, 440, 380, 320, 260] {
            assert_eq!(history.refused(span(m, m + 1), step, true), Refusal::Defer);
        }
        assert_eq!(history.refused(span(100, 160), step, true), Refusal::Split);

        let mut history = HistorySplit::default();
        for m in (200..205).rev() {
            assert_eq!(history.refused(span(m, m + 1), step, true), Refusal::Defer);
        }
        assert_eq!(history.refused(span(140, 200), step, true), Refusal::Defer);
        // A piece not adjacent to the series is halved again.
        assert_eq!(history.refused(span(50, 110), step, true), Refusal::Split);
    }

    /// Halving also ends where its piece has gone beyond the catch-up depth, and it concerns only
    /// that piece: a newer gap (added by a poll) is requested as a whole.
    #[test]
    fn history_split_is_bounded_by_its_piece_and_the_depth() {
        let step = TimeDelta::minutes(1);
        let max = TimeDelta::hours(1);
        let base = now() - TimeDelta::days(1);
        let at = |m: i64| base + TimeDelta::minutes(m);
        let span = |from: i64, to: i64| Span::new(at(from), at(to)).expect("not empty");

        let mut history = HistorySplit::default();
        history.answered(span(100, 160), step, max);
        assert_eq!(history.refused(span(0, 60), step, true), Refusal::Split);
        assert_eq!(history.limit(at(60)), Some(TimeDelta::minutes(30)));
        assert_eq!(
            history.limit(at(200)),
            None,
            "a newer hole is fetched whole"
        );
        // The start of the piece has gone beyond the depth: halving ends at its edge.
        history.forget_before(at(10));
        history.answered(span(30, 60), step, max);
        assert!(history.limit(at(30)).is_some());
        history.answered(span(10, 30), step, max);
        assert_eq!(history.limit(at(10)), None);

        // The whole piece has gone beyond the depth: no halving, the checked step is forgotten.
        let mut history = HistorySplit::default();
        history.answered(span(60, 61), step, max);
        assert_eq!(history.refused(span(0, 60), step, true), Refusal::Split);
        history.forget_before(at(70));
        assert_eq!(history.limit(at(60)), None);
        assert_eq!(history.probe(step, at(500)), Some(span(499, 500)));
    }

    /// The archive responded, then went down. The first failure still halves the piece (the
    /// previous request succeeded), the second is checked, and after that pieces are put off as a
    /// whole, one per poll, without halving and checks (except the first one in each round). The
    /// archive came back: all of the history is collected.
    #[tokio::test(start_paused = true)]
    async fn dead_archive_does_not_split_history() {
        let fake = Fake::default();
        let (covered, config) = nothing_for(30, false);
        let since = covered.since;
        let collected_until = now() - overlap(&fake);
        fake.state().archive_delay = Duration::from_secs(10);
        let running = start(&fake, covered, config);
        let _alive = running.discard_batches();

        tokio::time::sleep(Duration::from_secs(90)).await;
        let answered = fake.state().delivered.len();
        assert!(answered > 0);
        fake.state().archive_down = true;
        tokio::time::sleep(Duration::from_secs(3_600)).await;
        let failed: Vec<Span> = fake.fetched().into_iter().skip(answered).collect();
        // At most a request per poll and a check per round (rounds come after 2, 4, 8, 16 min).
        let probes = failed
            .iter()
            .filter(|s| s.duration() == TimeDelta::minutes(1));
        assert!(probes.count() <= 6, "{failed:?}");
        assert!(failed.len() <= 60 + 6, "{}", failed.len());
        // Apart from the checks only the first piece is halved (halves of an hour: 30, 15, 8, 4, 2
        // min; pieces of other lengths were cut by the edge of the catch-up depth).
        let minutes: Vec<i64> = failed.iter().map(|s| s.duration().num_minutes()).collect();
        let split = minutes
            .iter()
            .filter(|m| [30, 15, 8, 4, 2].contains(*m))
            .count();
        assert!(split <= 1, "{minutes:?}");

        fake.state().archive_down = false;
        tokio::time::sleep(Duration::from_secs(4 * 3_600)).await;
        let delivered = fake.state().delivered.clone();
        let from = since + TimeDelta::hours(6);
        assert_eq!(uncovered(delivered, from, collected_until), []);
    }

    /// The database is down: we do not request the past; live data waits for it, but not forever.
    #[tokio::test(start_paused = true)]
    async fn nothing_is_collected_for_a_database_that_is_down() {
        let fake = Fake::default();
        let mut running = start(&fake, stopped(3), config());
        running.writer.send_replace(WriterState::Failing);
        let first = running.processor.recv().await.expect("collector works");
        assert_eq!(first.origin, Origin::Preview);
        assert_eq!(running.next().await.origin, Origin::Live);
        tokio::time::sleep(Duration::from_secs(3_600)).await;
        assert_eq!(fake.fetched(), []);
        assert!(fake.polls() > 50);

        running.writer.send_replace(WriterState::Ready);
        while running.next().await.origin != Origin::History {}
    }

    /// The writer cannot keep up: we do not request history, but live data goes on as usual.
    #[tokio::test(start_paused = true)]
    async fn busy_writer_stops_history_but_not_live_data() {
        let fake = Fake::default();
        let mut covered = stopped(0);
        covered.minutes.drain(..48 * 60);
        let mut running = start(&fake, covered, config());
        tokio::time::sleep(Duration::from_secs(600)).await;
        // One piece is in the channel, there is no space for a second one: it was not even
        // requested.
        assert_eq!(fake.fetched().len(), 1);
        assert!(fake.polls() >= 10);
        running.history.recv().await.expect("collector works");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(fake.fetched().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn zero_depth_turns_the_backfill_off() {
        for earlier in [false, true] {
            let fake = Fake::default();
            let (covered, config) = nothing_for(0, earlier);
            let _running = start(&fake, covered, config);
            tokio::time::sleep(Duration::from_secs(600)).await;
            assert_eq!(fake.fetched(), []);
            assert!(fake.polls() >= 10);
        }
    }

    #[test]
    fn backoff_doubles_and_is_capped() {
        let i = Duration::from_secs(60);
        let max = Duration::from_secs(600);
        assert_eq!(backoff(i, max, 1), Duration::from_secs(120));
        assert_eq!(backoff(i, max, 2), Duration::from_secs(240));
        assert_eq!(backoff(i, max, 4), max);
        assert_eq!(backoff(i, max, u32::MAX), max);
    }

    /// A source that never responds.
    struct Hanging;

    impl Provider for Hanging {
        fn name(&self) -> &'static str {
            "hanging"
        }

        fn source(&self) -> Source {
            Source::MscSwob
        }

        async fn poll(&mut self) -> Result<Batch, ProviderError> {
            std::future::pending().await
        }

        fn poll_window(&self) -> TimeDelta {
            WINDOW
        }

        async fn fetch(&mut self, _: Span) -> Result<Batch, ProviderError> {
            std::future::pending().await
        }

        fn fetch_span(&self) -> TimeDelta {
            WINDOW
        }

        fn step(&self) -> TimeDelta {
            WINDOW
        }
    }

    #[tokio::test]
    async fn shutdown_interrupts_hanging_requests() {
        for covered in [stopped(0), stopped(5)] {
            let (processor, _processor) = mpsc::channel(1);
            let (history, _history) = mpsc::channel(1);
            let (_writer, writer) = watch::channel(WriterState::Ready);
            let outputs = Outputs {
                processor,
                history,
                writer,
            };
            let (stop_tx, stop_rx) = watch::channel(false);
            let task = tokio::spawn(run(Hanging, outputs, covered, config(), stop_rx));
            tokio::task::yield_now().await;

            stop_tx.send(true).expect("runner is listening");
            tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .expect("runner stops without waiting for the source")
                .expect("no panic");
        }
    }

    #[test]
    fn jitter_stays_below_max() {
        let max = Duration::from_millis(500);
        for _ in 0..100 {
            assert!(jitter(max) < max);
        }
        assert_eq!(jitter(Duration::ZERO), Duration::ZERO);
    }
}
