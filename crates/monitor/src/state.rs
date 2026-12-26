//! State of the monitor: pure logic, no database and no channels. The time is always the argument
//! `now`.

mod overview;
mod quality;

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use uuid::Uuid;
use ventus_core::{
    Batch, Cadence, Delays, HourlyHealth, Measurement, Metric, Observation, Origin, Outage,
    OutageEnd, OutageScope, RECENT_MEASUREMENTS, SensorFault, Source, StationId, StationInfo,
};
use ventus_storage::{HealthChanges, SavedHealth};

pub use overview::{
    MetricHealth, OpenOutage, SourceHealth, SourceStatus, StationFilter, StationHealth, StationPage,
};
use quality::StationReadings;
pub use quality::{OpenFault, Readings};

/// A break in the monitor's work shorter than this is not an outage: the polling window of every
/// source is longer, and no data is lost in that time.
const MIN_DOWNTIME: TimeDelta = TimeDelta::minutes(5);
/// A station that has sent nothing for this long says nothing about the state of its source.
const ACTIVE: TimeDelta = TimeDelta::hours(25);
/// A source is working while at least one in this many of its stations has fresh data. The freshest
/// station alone is not enough: E-SOH happens to have one station out of 4200 responding.
const ALIVE_SHARE: usize = 20;
/// How many rows of hourly health to keep while the database is down: ~10 hours of all stations.
const MAX_PENDING_HOURS: usize = 200_000;

/// Changed rows that are not in the database yet, by id: the latest state replaces the previous one.
type Unsaved<T> = HashMap<Uuid, T>;

/// An ongoing outage; whose it is follows from who holds it.
#[derive(Debug, Clone, Copy)]
struct Open {
    id: Uuid,
    started_at: DateTime<Utc>,
}

impl Open {
    fn new(started_at: DateTime<Utc>) -> Self {
        Self {
            id: Uuid::now_v7(),
            started_at,
        }
    }

    fn outage(self, scope: OutageScope, end: Option<OutageEnd>) -> Outage {
        Outage {
            id: self.id,
            scope,
            started_at: self.started_at,
            end,
        }
    }
}

#[derive(Debug, Default)]
struct Station {
    /// `None`: no description has arrived yet.
    info: Option<StationInfo>,
    /// Times of the station's measurements, any metric.
    cadence: Cadence,
    /// The same for each metric: the failure of one sensor is not visible from the station as a
    /// whole.
    metrics: [Cadence; Metric::COUNT],
    /// For the current hour.
    delays: Delays,
    /// Delay of the last measurement for which it was measured.
    last_delay: Option<TimeDelta>,
    outage: Option<Open>,
    /// The measurement since which the station has been responding after its last outage: before
    /// that the whole station was silent, not single sensors.
    resumed_at: Option<DateTime<Utc>>,
    /// The source was down, and the station has not responded since.
    awaited: bool,
    readings: StationReadings,
    /// Ongoing sensor faults.
    faults: Vec<OpenFault>,
}

/// What is coming from the source now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Feed {
    /// Nothing: we have just started listening.
    Waiting,
    /// The past, in order: the last measurement of the stations is old, and that is not their
    /// silence.
    CatchingUp,
    Live,
}

#[derive(Debug)]
struct SourceState {
    /// By ascending id: overview pages are read from any point without sorting.
    stations: BTreeMap<StationId, Station>,
    feed: Feed,
    /// When the last non-empty batch arrived.
    heard_at: Option<DateTime<Utc>>,
    /// Since when the silence of a station is its own: before that we were not listening or the
    /// source was down. Short polling failures do not count: catching up closes them.
    listening_since: DateTime<Utc>,
    outage: Option<Open>,
    /// Stations that responded after an outage of the source: those that continued from the same
    /// point and those that did not.
    returned_late: usize,
    returned_with_gap: usize,
    /// Delays of all stations over the past hour.
    last_hour: Delays,
}

impl SourceState {
    fn new(now: DateTime<Utc>) -> Self {
        Self {
            stations: BTreeMap::new(),
            feed: Feed::Waiting,
            heard_at: None,
            listening_since: now,
            outage: None,
            returned_late: 0,
            returned_with_gap: 0,
            last_hour: Delays::default(),
        }
    }

    /// Up to what time at least one in [`ALIVE_SHARE`] stations of the source has data. Only those
    /// that responded within [`ACTIVE`] before `until` count.
    fn fresh_until(&self, until: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let mut last: Vec<DateTime<Utc>> = self
            .stations
            .values()
            .filter_map(|s| s.cadence.last())
            .filter(|&at| at >= until - ACTIVE)
            .collect();
        let needed = last.len().div_ceil(ALIVE_SHARE);
        let index = needed.checked_sub(1)?;
        let (_, at, _) = last.select_nth_unstable_by(index, |a, b| b.cmp(a));
        Some(*at)
    }

    fn start_outage(&mut self, open: Open) {
        self.outage = Some(open);
        self.returned_late = 0;
        self.returned_with_gap = 0;
        for station in self.stations.values_mut() {
            // Those that had sent nothing before are not waited for.
            station.awaited = station.cadence.last().is_some();
        }
    }

    fn end_outage(&mut self, at: DateTime<Utc>) {
        self.outage = None;
        self.listening_since = at;
        for station in self.stations.values_mut() {
            station.awaited = false;
        }
    }

    /// Takes one observation into account. One that is not newer than the known ones is a repeat, a
    /// correction or a late report, and does not count towards the delay: they cannot be told
    /// apart.
    fn observe(
        &mut self,
        source: Source,
        obs: &Observation,
        measure_delay: bool,
        unsaved_outages: &mut Unsaved<Outage>,
        unsaved_faults: &mut Unsaved<SensorFault>,
    ) {
        // The id is cloned only for a new station, which is almost never.
        let station = match self.stations.get_mut(&obs.station) {
            Some(station) => station,
            None => self.stations.entry(obs.station.clone()).or_default(),
        };
        // Before the novelty check: a late hourly report comes after the one-minute ones, and
        // sea-level pressure is only in it.
        for (metric, cadence) in Metric::ALL.into_iter().zip(&mut station.metrics) {
            if metric.get(&obs.metrics).is_some() {
                cadence.observe(obs.observed_at);
            }
        }
        station.read(source, obs, unsaved_faults);
        let last = station.cadence.last();
        if last.is_some_and(|last| obs.observed_at <= last) {
            return;
        }
        let continues = last.is_none_or(|last| obs.observed_at - last <= station.cadence.max_gap());
        if std::mem::take(&mut station.awaited) {
            station.resumed_at = Some(obs.observed_at);
            if continues {
                self.returned_late += 1;
            } else {
                self.returned_with_gap += 1;
            }
        }
        if let Some(open) = station.outage.take() {
            let end = OutageEnd {
                at: obs.fetched_at,
                late: Some(continues),
            };
            let scope = OutageScope::Station(obs.station.clone());
            unsaved_outages.insert(open.id, open.outage(scope, Some(end)));
            station.resumed_at = Some(obs.observed_at);
        }
        if measure_delay {
            // The nominal time of a report can be minutes later than its publication: such a
            // report is not late.
            let delay = (obs.fetched_at - obs.observed_at).max(TimeDelta::zero());
            station.delays.add(delay);
            station.last_delay = Some(delay);
        }
        station.cadence.observe(obs.observed_at);
    }
}

/// What is known about stations and sources. Filled by batches from the processor; decides by the
/// service clock once a minute ([`Monitor::check`]).
#[derive(Debug)]
pub struct Monitor {
    sources: HashMap<Source, SourceState>,
    /// When data last reached us ([`Monitor::listened_until`]).
    alive_at: Option<DateTime<Utc>>,
    /// Since when we have been listening without a break, short restarts included.
    up_since: DateTime<Utc>,
    /// When the last break longer than [`MIN_DOWNTIME`] ended: before that we were the silent ones.
    broke_at: Option<DateTime<Utc>>,
    /// Start of the current hour.
    hour: DateTime<Utc>,
    /// Finished hours, changed outages and faults that are not in the database yet.
    unsaved_hours: Vec<HourlyHealth>,
    unsaved_outages: Unsaved<Outage>,
    unsaved_faults: Unsaved<SensorFault>,
    /// Reusable buffer: the order of a batch's observations by time.
    order: Vec<usize>,
}

impl Monitor {
    /// `recent`: the latest measurements from the database (in any order); `saved`: what the
    /// monitor recorded before it was stopped. Stations and outages of sources that are not in
    /// `sources` are left alone: no one is polling them now.
    pub fn new(
        sources: impl IntoIterator<Item = Source>,
        recent: &[Measurement],
        saved: SavedHealth,
        now: DateTime<Utc>,
    ) -> Self {
        let mut monitor = Self {
            sources: sources
                .into_iter()
                .map(|source| (source, SourceState::new(now)))
                .collect(),
            alive_at: saved.alive_at,
            up_since: now,
            broke_at: Some(now),
            hour: hour_of(now),
            unsaved_hours: Vec::new(),
            unsaved_outages: HashMap::new(),
            unsaved_faults: HashMap::new(),
            order: Vec::new(),
        };
        let (ended, open): (Vec<_>, Vec<_>) =
            saved.outages.into_iter().partition(|o| o.end.is_some());
        monitor.restore_faults(saved.faults);
        let recent = monitor.restore_cadences(recent);
        for outage in open {
            monitor.restore_outage(outage, &recent);
        }
        // The break was short (a quick restart), so we never stopped listening: the silence of
        // stations is counted from their last measurements.
        if saved.alive_at.is_some() {
            monitor.listen_since(DateTime::<Utc>::MIN_UTC);
            monitor.broke_at = None;
        }
        monitor.restore_returns(ended);
        monitor.heartbeat(now);
        monitor
    }

    /// Station directory. Stations of sources that no one is polling now are skipped.
    pub fn describe(&mut self, stations: impl IntoIterator<Item = StationInfo>) {
        for info in stations {
            if let Some(state) = self.sources.get_mut(&info.source) {
                let station = state.stations.entry(info.id.clone()).or_default();
                station.info = Some(info);
            }
        }
    }

    /// State of the source that the station belongs to; `None`: no one is polling it.
    fn source_of(&mut self, station: &StationId) -> Option<&mut SourceState> {
        self.sources.get_mut(&Source::of_station(station)?)
    }

    fn restore_faults(&mut self, open: Vec<SensorFault>) {
        for fault in open {
            if let Some(state) = self.source_of(&fault.station) {
                let station = state.stations.entry(fault.station).or_default();
                station.faults.push(OpenFault {
                    id: fault.id,
                    metric: fault.metric,
                    kind: fault.kind,
                    started_at: fault.started_at,
                    value: fault.value,
                });
            }
        }
    }

    /// Rates of stations and of their metrics from the latest measurements. Returns the measurements
    /// of each station.
    fn restore_cadences<'a>(&mut self, recent: &'a [Measurement]) -> RecentTimes<'a> {
        let mut times = RecentTimes::new();
        for m in recent {
            times.entry(&m.station).or_default().push(Received {
                metric: m.metric,
                observed_at: m.observed_at,
                fetched_at: m.fetched_at,
            });
            if let Some(state) = self.sources.get_mut(&m.source)
                && !state.stations.contains_key(&m.station)
            {
                state.stations.insert(m.station.clone(), Station::default());
            }
        }
        for state in self.sources.values_mut() {
            for (id, station) in &mut state.stations {
                let Some(times) = times.get_mut(id) else {
                    continue;
                };
                times.sort_unstable_by_key(|t| (t.observed_at, t.fetched_at));
                for t in times.iter() {
                    station.metrics[t.metric.index()].observe(t.observed_at);
                    station.end_silence(id, t.metric, t.observed_at, &mut self.unsaved_faults);
                }
                // Metrics of a station arrive at different rates, and we need the rate of the
                // station as a whole.
                times.dedup_by_key(|t| t.observed_at);
                times.drain(..times.len().saturating_sub(RECENT_MEASUREMENTS));
                for t in times.iter() {
                    station.cadence.observe(t.observed_at);
                }
            }
        }
        times
    }

    /// An outage that was going on when the monitor was stopped.
    fn restore_outage(&mut self, outage: Outage, recent: &RecentTimes) {
        let Some(state) = outage
            .scope
            .source()
            .and_then(|source| self.sources.get_mut(&source))
        else {
            return;
        };
        let end_of_silence = |id: &StationId| end_after(recent.get(id)?, outage.started_at);
        let open = Open {
            id: outage.id,
            started_at: outage.started_at,
        };
        match outage.scope {
            OutageScope::Station(id) => {
                if let Some(end) = end_of_silence(&id) {
                    // The station came back, but the monitor had no time to record it.
                    if let Some(station) = state.stations.get_mut(&id) {
                        station.resumed_at = Some(end.at);
                    }
                    let ended = open.outage(OutageScope::Station(id), Some(end));
                    self.unsaved_outages.insert(ended.id, ended);
                } else {
                    let station = state.stations.entry(id).or_default();
                    // Silent for long: it is no longer among the recent measurements.
                    station.cadence.observe(open.started_at);
                    station.outage = Some(open);
                }
            }
            OutageScope::Source(_) => {
                state.start_outage(open);
                // Those that came back before the shutdown will tell nothing with their next
                // measurement.
                for (id, station) in &mut state.stations {
                    let Some(end) = end_of_silence(id) else {
                        continue;
                    };
                    station.awaited = false;
                    station.resumed_at = Some(end.at);
                    match end.late {
                        Some(true) => state.returned_late += 1,
                        Some(false) => state.returned_with_gap += 1,
                        None => {}
                    }
                }
            }
            OutageScope::Weatherd => {}
        }
    }

    /// Those that were silent recently and came back: silence before that time is neither a sensor
    /// failure nor an outage of the station, the same as without a restart.
    fn restore_returns(&mut self, ended: Vec<Outage>) {
        for outage in ended {
            let Some(end) = outage.end else {
                continue;
            };
            match outage.scope {
                OutageScope::Station(id) => {
                    let station = self
                        .source_of(&id)
                        .and_then(|state| state.stations.get_mut(&id));
                    if let Some(station) = station {
                        station.resumed_at = station.resumed_at.max(Some(end.at));
                    }
                }
                OutageScope::Source(source) => {
                    if let Some(state) = self.sources.get_mut(&source) {
                        state.listening_since = state.listening_since.max(end.at);
                    }
                }
                OutageScope::Weatherd => {
                    self.broke_at = self.broke_at.max(Some(end.at));
                    for state in self.sources.values_mut() {
                        state.listening_since = state.listening_since.max(end.at);
                    }
                }
            }
        }
    }

    /// Takes a batch into account. Observations go in ascending time.
    pub fn apply(&mut self, batch: &Batch, now: DateTime<Utc>) {
        self.heartbeat(now);
        self.close_hour(now);
        self.update_descriptions(&batch.stations);
        // The past collected after newer data: it says nothing about the present.
        if batch.origin == Origin::History {
            return;
        }
        let Some(state) = self.sources.get_mut(&batch.source) else {
            return;
        };
        if !batch.is_empty() {
            state.heard_at = Some(now);
        }
        // After startup and after a break the first poll brings what was waiting for us: such a
        // delay tells about us, not about the station.
        let measure_delay = batch.origin == Origin::Live && state.feed == Feed::Live;
        state.feed = if batch.origin == Origin::Live {
            Feed::Live
        } else {
            Feed::CatchingUp
        };
        // Fresh values ahead of catching up will come again, in order.
        if batch.origin == Origin::Preview {
            return;
        }
        let observations = &batch.observations;
        self.order.clear();
        self.order.extend(0..observations.len());
        self.order
            .sort_unstable_by_key(|&i| observations[i].observed_at);
        for &i in &self.order {
            state.observe(
                batch.source,
                &observations[i],
                measure_delay,
                &mut self.unsaved_outages,
                &mut self.unsaved_faults,
            );
        }
    }

    /// Station descriptions come with every batch but rarely change.
    fn update_descriptions(&mut self, stations: &[StationInfo]) {
        for info in stations {
            let known = self
                .sources
                .get(&info.source)
                .and_then(|state| state.stations.get(&info.id))
                .and_then(|station| station.info.as_ref());
            if known != Some(info) {
                self.describe([info.clone()]);
            }
        }
    }

    /// Who went silent and who came back. The silent ones send no data, hence the timer.
    pub fn check(&mut self, now: DateTime<Utc>) {
        let until = self.listened_until(now);
        self.close_hour(now);
        for (&source, state) in &mut self.sources {
            let unsaved = &mut self.unsaved_outages;
            check_source(source, state, self.up_since, self.broke_at, until, unsaved);
            // Stations are not judged while the source is down or catching up is running.
            if state.outage.is_none() && state.feed == Feed::Live {
                check_stations(source, state, unsaved, &mut self.unsaved_faults);
            }
        }
    }

    /// Notes that data is reaching us. If the last time was long ago, it was us who did not work
    /// all that time: weatherd was stopped, the machine was asleep or the network was down.
    fn heartbeat(&mut self, now: DateTime<Utc>) {
        if let Some(before) = self.alive_at
            && now - before > MIN_DOWNTIME
        {
            tracing::warn!(from = %before, to = %now, "nothing was collected from any source");
            let end = OutageEnd {
                at: now,
                late: None,
            };
            let outage = Open::new(before).outage(OutageScope::Weatherd, Some(end));
            self.unsaved_outages.insert(outage.id, outage);
            self.up_since = now;
            self.broke_at = Some(now);
            self.listen_since(now);
        }
        self.alive_at = Some(self.alive_at.map_or(now, |before| before.max(now)));
    }

    /// The silence of stations before `at` is not their own.
    fn listen_since(&mut self, at: DateTime<Utc>) {
        for state in self.sources.values_mut() {
            state.feed = Feed::Waiting;
            state.listening_since = at;
        }
    }

    /// Up to what time data is known to have been reaching us. With several sources, up to the last
    /// batch of any of them: if all are silent at once, it is us, not them. With a single source
    /// the two cannot be told apart, and the silence is considered its own.
    fn listened_until(&mut self, now: DateTime<Utc>) -> DateTime<Utc> {
        if self.sources.len() < 2 {
            self.heartbeat(now);
        }
        self.alive_at.map_or(now, |at| at.min(now))
    }

    /// The hour is over: its rows go to the write queue. A clock set back does not bring the past
    /// hour back.
    fn close_hour(&mut self, now: DateTime<Utc>) {
        let hour = hour_of(now);
        if hour > self.hour {
            self.take_hour();
            self.hour = hour;
        }
    }

    fn take_hour(&mut self) {
        for state in self.sources.values_mut() {
            state.last_hour = Delays::default();
            for (id, station) in &mut state.stations {
                if station.delays.counts.is_empty() {
                    continue;
                }
                let delays = std::mem::take(&mut station.delays);
                state.last_hour.merge(&delays);
                self.unsaved_hours.push(HourlyHealth {
                    station: id.clone(),
                    hour: self.hour,
                    interval: station.cadence.interval(),
                    steady: station.cadence.is_steady(),
                    delays: delays.counts,
                    max_delay: delays.max,
                });
            }
        }
        self.limit_hours();
    }

    /// Too much is unwritten (the database has been down for long): the oldest is dropped.
    fn limit_hours(&mut self) {
        let extra = self.unsaved_hours.len().saturating_sub(MAX_PENDING_HOURS);
        if extra > 0 {
            tracing::error!(
                rows = extra,
                "database is down too long, hourly station health dropped"
            );
            self.unsaved_hours.drain(..extra);
        }
    }

    /// Everything that has to be written; if writing fails, return it through
    /// [`Monitor::give_back`].
    pub fn take_changes(&mut self) -> HealthChanges {
        let mut outages: Vec<Outage> = self
            .unsaved_outages
            .drain()
            .map(|(_, outage)| outage)
            .collect();
        outages.sort_unstable_by_key(|o| o.id);
        let mut faults: Vec<SensorFault> = self
            .unsaved_faults
            .drain()
            .map(|(_, fault)| fault)
            .collect();
        faults.sort_unstable_by_key(|f| f.id);
        HealthChanges {
            hours: std::mem::take(&mut self.unsaved_hours),
            outages,
            faults,
            alive_at: self.alive_at,
        }
    }

    pub fn give_back(&mut self, mut changes: HealthChanges) {
        // Old hours first: they are the ones to be dropped.
        changes.hours.append(&mut self.unsaved_hours);
        self.unsaved_hours = changes.hours;
        self.limit_hours();
        for outage in changes.outages {
            // The outage may have ended while it was being written: the new state matters more.
            self.unsaved_outages.entry(outage.id).or_insert(outage);
        }
        for fault in changes.faults {
            self.unsaved_faults.entry(fault.id).or_insert(fault);
        }
    }

    /// Shutdown: the unfinished hour is written as is, the next start adds the rest.
    pub fn finish(&mut self, now: DateTime<Utc>) {
        self.listened_until(now);
        self.take_hour();
    }
}

fn hour_of(at: DateTime<Utc>) -> DateTime<Utc> {
    // An error is possible only for dates outside the nanosecond range.
    at.duration_trunc(TimeDelta::hours(1)).unwrap_or(at)
}

/// When a measurement was made and when it was received.
#[derive(Debug, Clone, Copy)]
struct Received {
    metric: Metric,
    observed_at: DateTime<Utc>,
    fetched_at: DateTime<Utc>,
}

/// Measurements of each station, oldest first, at most one per moment.
type RecentTimes<'a> = HashMap<&'a StationId, Vec<Received>>;

/// How the silence since `started_at` ended, judging by the recent measurements of the station
/// (`times`, oldest first); `None`: there is nothing newer.
fn end_after(times: &[Received], started_at: DateTime<Utc>) -> Option<OutageEnd> {
    let known = times.partition_point(|t| t.observed_at <= started_at);
    let first = times.get(known)?;
    let mut before = Cadence::default();
    for t in &times[..known] {
        before.observe(t.observed_at);
    }
    Some(OutageEnd {
        at: first.fetched_at,
        // The measurements before the silence are no longer visible, so the first one after it is
        // unknown too.
        late: before
            .last()
            .map(|last| first.observed_at - last <= before.max_gap()),
    })
}

/// Whether an outage of the source has started or ended. `until`: up to what time data is known to
/// have been reaching us.
fn check_source(
    source: Source,
    state: &mut SourceState,
    up_since: DateTime<Utc>,
    broke_at: Option<DateTime<Utc>>,
    until: DateTime<Utc>,
    unsaved: &mut Unsaved<Outage>,
) {
    let limit = source.stale_after();
    if let Some(open) = state.outage {
        // While catching up is running, the last measurements are old; whether the source is back
        // is visible only after it.
        let back = state.feed == Feed::Live
            && state
                .fresh_until(open.started_at)
                .is_some_and(|at| until - at <= limit);
        if back {
            let returned = state.returned_late + state.returned_with_gap;
            let late = (returned > 0).then_some(state.returned_late >= state.returned_with_gap);
            tracing::info!(source = source.as_str(), since = %open.started_at, late, "source is back");
            let end = OutageEnd { at: until, late };
            unsaved.insert(open.id, open.outage(OutageScope::Source(source), Some(end)));
            state.end_outage(until);
        }
        return;
    }
    let last_data = state.fresh_until(until);
    // While catching up is running, the last measurements are old; the batches show whether the
    // source responds.
    let answered = match state.feed {
        Feed::CatchingUp => state.heard_at,
        Feed::Waiting | Feed::Live => last_data,
    };
    // After startup the source is given time to respond.
    if until - answered.map_or(up_since, |at| at.max(up_since)) <= limit {
        return;
    }
    // It started at the last data; but what happened while we were not listening is unknown.
    let since = match (last_data, broke_at) {
        (Some(at), Some(broke_at)) => at.max(broke_at),
        (Some(at), None) => at,
        (None, _) => up_since,
    };
    tracing::warn!(source = source.as_str(), %since, "source is silent");
    let open = Open::new(since);
    unsaved.insert(open.id, open.outage(OutageScope::Source(source), None));
    state.start_outage(open);
}

/// Stations and metrics that went silent. The time is counted up to the last batch of the source,
/// not up to "now": a station is silent if the others have sent data meanwhile. Otherwise, when a
/// source goes down, some of its stations would get outages before the source itself.
fn check_stations(
    source: Source,
    state: &mut SourceState,
    unsaved_outages: &mut Unsaved<Outage>,
    unsaved_faults: &mut Unsaved<SensorFault>,
) {
    let Some(heard_at) = state.heard_at else {
        return;
    };
    for (id, station) in &mut state.stations {
        let Some(last) = station.cadence.last() else {
            continue;
        };
        if station.outage.is_some() {
            continue;
        }
        // The threshold is the same as for `stale` in `alerts/...`: the answers must not disagree.
        let quiet_since = last.max(state.listening_since);
        if station
            .cadence
            .is_stale(quiet_since, heard_at, source.max_delay())
        {
            let open = Open::new(last);
            unsaved_outages.insert(open.id, open.outage(OutageScope::Station(id.clone()), None));
            station.outage = Some(open);
        } else {
            station.find_silent(source, id, state.listening_since, unsaved_faults);
        }
    }
}

#[cfg(test)]
mod tests {
    use ventus_core::Metrics;

    use super::*;

    const SOURCE: Source = Source::MscSwob;

    /// Minutes from the start of the day; negative ones are yesterday.
    pub(super) fn at(minute: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_798_070_400, 0).expect("valid time") + TimeDelta::minutes(minute)
    }

    /// The inverse of [`at`].
    pub(super) fn minute(at_time: DateTime<Utc>) -> i64 {
        (at_time - at(0)).num_minutes()
    }

    fn id(station: &str) -> StationId {
        StationId::new(SOURCE.station_prefix(), station)
    }

    /// An observation made at minute `observed` and received at minute `got`.
    pub(super) fn observation(
        source: Source,
        station: &str,
        observed: i64,
        got: i64,
        metrics: Metrics,
    ) -> Observation {
        Observation {
            station: StationId::new(source.station_prefix(), station),
            source,
            observed_at: at(observed),
            fetched_at: at(got),
            metrics,
        }
    }

    /// A batch received at minute `got`: stations and the minutes of their measurements.
    fn batch(origin: Origin, got: i64, rows: &[(&str, i64)]) -> Batch {
        Batch {
            source: SOURCE,
            origin,
            stations: Vec::new(),
            observations: rows
                .iter()
                .map(|&(station, m)| observation(SOURCE, station, m, got, Metrics::default()))
                .collect(),
        }
    }

    fn monitor(now: i64) -> Monitor {
        Monitor::new([SOURCE], &[], SavedHealth::default(), at(now))
    }

    /// One-minute operation: every minute brings the measurements of these stations for the
    /// previous one.
    fn run_minutes(m: &mut Monitor, minutes: std::ops::RangeInclusive<i64>, stations: &[&str]) {
        for now in minutes {
            let rows: Vec<_> = stations.iter().map(|&s| (s, now - 1)).collect();
            m.apply(&batch(Origin::Live, now, &rows), at(now));
            m.check(at(now));
        }
    }

    /// Not a single batch arrives in these minutes.
    fn run_without_data(m: &mut Monitor, minutes: std::ops::RangeInclusive<i64>) {
        for now in minutes {
            m.check(at(now));
        }
    }

    /// Whose outage, from and to what minute, whether the data was late.
    type Row = (OutageScope, i64, Option<(i64, Option<bool>)>);

    fn outages(m: &mut Monitor) -> Vec<Row> {
        m.take_changes()
            .outages
            .into_iter()
            .map(|o| {
                let end = o.end.map(|e| (minute(e.at), e.late));
                (o.scope, minute(o.started_at), end)
            })
            .collect()
    }

    fn station(name: &str) -> OutageScope {
        OutageScope::Station(id(name))
    }

    #[test]
    fn silent_station_has_one_outage_until_it_returns() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a", "b"]);
        // From here on only `b` responds. The last measurement of `a` is minute 9, the threshold is
        // 20 minutes.
        run_minutes(&mut m, 11..=29, &["b"]);
        assert!(outages(&mut m).is_empty());
        run_minutes(&mut m, 30..=40, &["b"]);
        assert_eq!(outages(&mut m), [(station("a"), 9, None)]);
        run_minutes(&mut m, 41..=59, &["b"]);
        assert!(outages(&mut m).is_empty(), "already known");

        run_minutes(&mut m, 60..=61, &["a", "b"]);
        let end = Some((60, Some(false)));
        assert_eq!(outages(&mut m), [(station("a"), 9, end)]);
    }

    #[test]
    fn data_that_continues_from_the_same_minute_was_late_not_lost() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a", "b"]);
        run_minutes(&mut m, 11..=40, &["b"]);
        assert_eq!(outages(&mut m).len(), 1);
        let backlog: Vec<_> = (10..=40).rev().map(|minute| ("a", minute)).collect();
        m.apply(&batch(Origin::Live, 41, &backlog), at(41));
        let end = Some((41, Some(true)));
        assert_eq!(outages(&mut m), [(station("a"), 9, end)]);
    }

    #[test]
    fn silent_source_is_one_outage_not_one_per_station() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a", "b", "c"]);
        run_without_data(&mut m, 11..=100);
        let source = OutageScope::Source(SOURCE);
        assert_eq!(outages(&mut m), [(source.clone(), 9, None)]);
        // The data continued from the same point, except for `c`: it would have been silent anyway,
        // but we learn that only when its threshold passes after the source is back.
        let backlog: Vec<_> = (10..=100).flat_map(|m| [("a", m), ("b", m)]).collect();
        m.apply(&batch(Origin::Live, 101, &backlog), at(101));
        m.check(at(101));
        assert_eq!(outages(&mut m), [(source, 9, Some((101, Some(true))))]);
        run_minutes(&mut m, 102..=121, &["a", "b"]);
        assert!(outages(&mut m).is_empty());
        run_minutes(&mut m, 122..=122, &["a", "b"]);
        assert_eq!(outages(&mut m), [(station("c"), 9, None)]);
    }

    /// The source is back but did not give the past: most stations have a gap.
    #[test]
    fn source_without_an_archive_loses_the_data() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a", "b"]);
        run_without_data(&mut m, 11..=100);
        outages(&mut m);
        run_minutes(&mut m, 101..=101, &["a", "b"]);
        let end = Some((101, Some(false)));
        assert_eq!(outages(&mut m), [(OutageScope::Source(SOURCE), 9, end)]);
    }

    /// E-SOH, 2026-12-24: one station out of 4200 responded. The source is down although there is a
    /// fresh measurement; the other stations were not silent by themselves.
    #[test]
    fn source_with_almost_no_stations_is_down() {
        let names: Vec<String> = (0..60).map(|i| format!("s{i}")).collect();
        let all: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &all);
        run_minutes(&mut m, 11..=60, &all[..2]);
        assert_eq!(outages(&mut m), [(OutageScope::Source(SOURCE), 9, None)]);
        // One in twenty means it is working: single stations are silent.
        run_minutes(&mut m, 61..=61, &all[..3]);
        assert_eq!(outages(&mut m).len(), 1);
        run_minutes(&mut m, 62..=82, &all[..3]);
        assert_eq!(outages(&mut m).len(), 57);
    }

    /// The source has never responded since startup: nothing is known about the time before it.
    #[test]
    fn source_that_never_answered_is_down_since_the_start() {
        let mut m = monitor(100);
        run_without_data(&mut m, 101..=115);
        assert!(outages(&mut m).is_empty());
        m.check(at(116));
        let expected = (OutageScope::Source(SOURCE), 100, None);
        assert_eq!(outages(&mut m), [expected]);
        // It responded, but there is nothing to compare with: whether anything was lost is unknown.
        run_minutes(&mut m, 117..=117, &["a"]);
        let expected = (OutageScope::Source(SOURCE), 100, Some((117, None)));
        assert_eq!(outages(&mut m), [expected]);
    }

    /// All sources are silent at once: our own network is down.
    #[test]
    fn silence_of_every_source_at_once_is_our_downtime() {
        let sources = [SOURCE, Source::Shmu];
        let mut m = Monitor::new(sources, &[], SavedHealth::default(), at(0));
        let other = |now| Batch {
            observations: vec![observation(
                Source::Shmu,
                "x",
                now - 1,
                now,
                Metrics::default(),
            )],
            ..Batch::new(Source::Shmu)
        };
        for now in 1..=10 {
            m.apply(&batch(Origin::Live, now, &[("a", now - 1)]), at(now));
            m.apply(&other(now), at(now));
            m.check(at(now));
        }
        run_without_data(&mut m, 11..=200);
        assert!(outages(&mut m).is_empty(), "nothing is known yet");
        m.apply(&batch(Origin::Live, 201, &[("a", 200)]), at(201));
        m.check(at(201));
        let downtime = (OutageScope::Weatherd, 10, Some((201, None)));
        assert_eq!(outages(&mut m), [downtime]);

        // Only one responds: the other is silent.
        for now in 202..=217 {
            m.apply(&other(now), at(now));
            m.check(at(now));
        }
        // It starts no earlier than when we began listening again.
        let silent = (OutageScope::Source(SOURCE), 201, None);
        let found = outages(&mut m);
        assert!(found.contains(&silent), "{found:?}");
    }

    fn delays(m: &mut Monitor) -> Vec<(String, u32, i64)> {
        let mut rows: Vec<_> = m
            .take_changes()
            .hours
            .iter()
            .map(|h| {
                let count = h.delays.0.iter().sum();
                (h.station.to_string(), count, h.max_delay.num_minutes())
            })
            .collect();
        rows.sort();
        rows
    }

    #[test]
    fn delay_is_measured_on_new_live_data_only() {
        let mut m = monitor(0);
        // The first poll after startup brings what was waiting for us.
        m.apply(&batch(Origin::Live, 1, &[("a", -10), ("a", 0)]), at(1));
        m.apply(&batch(Origin::Live, 2, &[("a", 1)]), at(2));
        // A repeat, a correction or a late report: not newer than the known ones.
        m.apply(&batch(Origin::Live, 9, &[("a", 1), ("a", -5)]), at(9));
        m.apply(&batch(Origin::Live, 10, &[("a", 2), ("a", 9)]), at(10));
        // A break and catching up: the first poll after it does not count again.
        m.apply(&batch(Origin::CatchUp, 30, &[("a", 15)]), at(30));
        m.apply(&batch(Origin::Preview, 31, &[("a", 30)]), at(31));
        m.apply(&batch(Origin::Live, 32, &[("a", 31)]), at(32));
        m.apply(&batch(Origin::Live, 33, &[("a", 32)]), at(33));
        // The past collected after live data.
        m.apply(
            &batch(Origin::History, 34, &[("a", 33), ("b", -900)]),
            at(34),
        );
        // The report was published before its nominal time.
        m.apply(&batch(Origin::Live, 35, &[("a", 40)]), at(35));
        m.check(at(59));
        assert!(delays(&mut m).is_empty(), "the hour is not over");
        m.check(at(60));
        assert_eq!(delays(&mut m), [("msc-a".to_owned(), 5, 8)]);
        m.check(at(120));
        assert!(delays(&mut m).is_empty(), "nothing came in this hour");
    }

    #[test]
    fn stations_are_not_judged_while_missed_data_is_being_collected() {
        let mut m = monitor(0);
        // Catching up delivers the past in order: the last measurement of the stations is old.
        for now in 1..=60 {
            let hours_ago = now - 600;
            m.apply(&batch(Origin::CatchUp, now, &[("a", hours_ago)]), at(now));
            m.check(at(now));
        }
        assert!(outages(&mut m).is_empty());
        // Catching up is over, and nothing newer was found for `a`.
        run_minutes(&mut m, 61..=61, &["b"]);
        assert_eq!(outages(&mut m), [(station("a"), -540, None)]);
    }

    /// Polling keeps failing for a couple of minutes, and each time a short catch-up closes the
    /// gap: it does not reset the count of the stations' silence.
    #[test]
    fn short_gaps_in_polling_do_not_hide_a_silent_station() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a", "b"]);
        for now in 11..=30 {
            if now % 5 == 0 {
                m.apply(&batch(Origin::CatchUp, now, &[("b", now - 2)]), at(now));
            }
            m.apply(&batch(Origin::Live, now, &[("b", now - 1)]), at(now));
            m.check(at(now));
        }
        assert_eq!(outages(&mut m), [(station("a"), 9, None)]);
    }

    /// The source went down when some stations had an older last measurement than the others: their
    /// threshold passes before that of the source, but they were not silent by themselves.
    #[test]
    fn stations_with_older_data_do_not_go_silent_before_their_source() {
        for source in Source::ALL {
            let mut m = Monitor::new([source], &[], SavedHealth::default(), at(0));
            for now in 1..=730 {
                let due = |i: i64| now % 10 == 0 && now <= 600 && !(now == 600 && i % 3 == 0);
                let observations = (0..30)
                    .filter(|&i| due(i))
                    .map(|i| observation(source, &i.to_string(), now, now, Metrics::default()))
                    .collect();
                let live = Batch {
                    observations,
                    ..Batch::new(source)
                };
                m.apply(&live, at(now));
                m.check(at(now));
            }
            let expected = (OutageScope::Source(source), 600, None);
            assert_eq!(outages(&mut m), [expected], "{source}");
        }
    }

    #[test]
    fn downtime_of_weatherd_is_nobody_elses_fault() {
        let recent = measured("a", 0..=7);
        let restart = |now| restarted(&recent, Vec::new(), 8, now);
        assert!(outages(&mut restart(13)).is_empty(), "a short restart");
        let mut m = restart(300);
        let downtime = (OutageScope::Weatherd, 8, Some((300, None)));
        assert_eq!(outages(&mut m), [downtime]);
        m.apply(&batch(Origin::Live, 301, &[("b", 300)]), at(301));
        run_minutes(&mut m, 302..=320, &["b"]);
        assert!(outages(&mut m).is_empty());
        // The rate is known from the database: it is a one-minute station, no need to wait for it
        // as for an hourly one.
        run_minutes(&mut m, 321..=321, &["b"]);
        assert_eq!(outages(&mut m), [(station("a"), 7, None)]);
    }

    /// The laptop was asleep: the timer fired an hour later, and the sources had nothing to do with
    /// it.
    #[test]
    fn sleep_of_the_machine_is_downtime_of_weatherd() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a"]);
        m.check(at(70));
        m.apply(&batch(Origin::Live, 71, &[("a", 70)]), at(71));
        m.check(at(71));
        m.finish(at(72));
        let changes = m.take_changes();
        let slept = &changes.outages[..];
        assert_eq!(slept.len(), 1);
        assert_eq!(slept[0].scope, OutageScope::Weatherd);
        assert_eq!(slept[0].started_at, at(10));
        assert_eq!(slept[0].end.map(|e| e.at), Some(at(70)));
        // The delay was measured only before the sleep.
        assert_eq!(changes.hours.len(), 1);
        assert_eq!(changes.hours[0].hour, at(0));
        assert_eq!(changes.hours[0].max_delay, TimeDelta::minutes(1));
    }

    #[test]
    fn open_outages_survive_a_restart() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a", "b"]);
        run_minutes(&mut m, 11..=40, &["b"]);
        let changes = m.take_changes();
        let open = changes.outages.clone();
        assert_eq!(open.len(), 1);

        let saved = SavedHealth {
            outages: open.clone(),
            alive_at: changes.alive_at,
            ..SavedHealth::default()
        };
        let mut m = Monitor::new([SOURCE], &[], saved.clone(), at(41));
        run_minutes(&mut m, 41..=80, &["b"]);
        assert!(outages(&mut m).is_empty(), "the same outage goes on");
        run_minutes(&mut m, 81..=81, &["a", "b"]);
        let ended = m.take_changes().outages;
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].id, open[0].id);

        // The source is no longer polled: its outage is left alone.
        let mut m = Monitor::new([Source::Shmu], &[], saved, at(41));
        assert!(outages(&mut m).is_empty());
    }

    /// A measurement of a station of [`SOURCE`], received a minute later.
    pub(super) fn measurement(station: &str, metric: Metric, minute: i64) -> Measurement {
        Measurement {
            station: id(station),
            metric,
            observed_at: at(minute),
            fetched_at: at(minute + 1),
            source: SOURCE,
            value: 1.0,
        }
    }

    /// Temperatures of `station` at these minutes, as the startup pass returns them.
    fn measured(station: &str, minutes: impl IntoIterator<Item = i64>) -> Vec<Measurement> {
        minutes
            .into_iter()
            .map(|minute| measurement(station, Metric::Temperature, minute))
            .collect()
    }

    fn restarted(recent: &[Measurement], open: Vec<Outage>, alive: i64, now: i64) -> Monitor {
        let saved = SavedHealth {
            outages: open,
            alive_at: Some(at(alive)),
            ..SavedHealth::default()
        };
        Monitor::new([SOURCE], recent, saved, at(now))
    }

    /// The station came back and its measurements are in the database, but the monitor had no time
    /// to record the end of the outage.
    #[test]
    fn return_unseen_before_a_crash_is_found_at_the_next_start() {
        let open = |scope| vec![Open::new(at(3)).outage(scope, None)];
        for (recent, late) in [
            ([0, 1, 2, 3, 100, 101], Some(false)),
            ([0, 1, 2, 3, 4, 5], Some(true)),
            // The measurements before the silence are no longer among the recent ones.
            ([100, 101, 102, 103, 104, 105], None),
        ] {
            let recent = measured("a", recent);
            let first = recent.iter().find(|m| m.observed_at > at(3));
            let back = minute(first.expect("newer").fetched_at);
            let mut m = restarted(&recent, open(station("a")), 106, 107);
            let expected = (station("a"), 3, Some((back, late)));
            assert_eq!(outages(&mut m), [expected]);
        }

        let recent = measured("a", [0, 1, 2, 3, 100, 101]);
        let source = OutageScope::Source(SOURCE);
        let mut m = restarted(&recent, open(source.clone()), 102, 103);
        run_minutes(&mut m, 103..=103, &["a"]);
        let expected = (source, 3, Some((103, Some(false))));
        assert_eq!(outages(&mut m), [expected]);
    }

    #[test]
    fn quick_restart_does_not_move_the_start_of_silence() {
        let recent = measured("a", 0..=9);
        let mut m = restarted(&recent, Vec::new(), 21, 22);
        run_without_data(&mut m, 23..=37);
        assert!(outages(&mut m).is_empty(), "the source gets time to answer");
        m.check(at(38));
        let silent = (OutageScope::Source(SOURCE), 9, None);
        assert_eq!(outages(&mut m), [silent]);

        // And the station does not wait for its threshold from scratch.
        let mut m = restarted(&recent, Vec::new(), 29, 30);
        run_minutes(&mut m, 30..=30, &["b"]);
        assert_eq!(outages(&mut m), [(station("a"), 9, None)]);
    }

    /// We were not working from minute 10 to minute 40, the source did not respond after that, and
    /// weatherd was restarted once more: what the source did without us is still unknown.
    #[test]
    fn source_outage_does_not_cover_our_downtime_after_a_second_restart() {
        let recent = measured("a", 0..=9);
        let ours = Open::new(at(10)).outage(
            OutageScope::Weatherd,
            Some(OutageEnd {
                at: at(40),
                late: None,
            }),
        );
        let mut m = restarted(&recent, vec![ours], 44, 45);
        run_without_data(&mut m, 46..=61);
        let silent = (OutageScope::Source(SOURCE), 40, None);
        assert_eq!(outages(&mut m), [silent]);
    }

    #[test]
    fn unsaved_changes_are_kept_in_their_latest_state() {
        let mut m = monitor(0);
        run_minutes(&mut m, 1..=10, &["a", "b"]);
        run_minutes(&mut m, 11..=61, &["b"]);
        let failed = m.take_changes();
        assert_eq!((failed.hours.len(), failed.outages.len()), (2, 1));
        // While it was being written, the station came back and another hour ended.
        run_minutes(&mut m, 62..=121, &["a", "b"]);
        m.give_back(failed.clone());
        let retried = m.take_changes();
        assert_eq!(retried.outages.len(), 1);
        assert!(retried.outages[0].end.is_some());
        assert_eq!(retried.hours.len(), 4);
        assert_eq!(retried.hours[..2], failed.hours);
        assert_eq!(retried.alive_at, Some(at(121)));
    }
}
