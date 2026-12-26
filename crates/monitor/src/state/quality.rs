//! Whether values can be trusted: stuck sensors, spikes, impossible wind. The thresholds come from
//! a study of real data (`docs/develop/internals/station-monitor.md`). The rules are strict on
//! purpose: a false mark is worse than a missed one, and the values themselves are never dropped.

use super::*;
use ventus_core::FaultKind;

/// Only a broken sensor stays unchanged for this long: at healthy ones temperature and pressure
/// stood still for no more than 14 hours.
const STUCK_AFTER: TimeDelta = TimeDelta::hours(24);
/// Humidity stands still longer at healthy sensors.
const STUCK_HUMIDITY_AFTER: TimeDelta = TimeDelta::hours(36);
/// For sources with coarse rounding (whole degrees, eight wind directions): during a thaw 0 °C
/// lasted up to 43 hours at healthy airports.
const STUCK_COARSE_AFTER: TimeDelta = TimeDelta::hours(72);
/// The value must be the same in this many different hours. Not a number of measurements: a
/// one-minute station would collect it in the minutes before and after a silent night.
const STUCK_HOURS: u8 = 12;
/// In fog humidity stays near saturation for days.
const SATURATED: f32 = 95.0;
/// In weaker wind, m/s, the vane stands still at a healthy station too.
const VANE_MOVES: f32 = 2.0;

/// Number of spikes within [`SPIKES_WITHIN`] at which the sensor is considered faulty.
const SPIKES: usize = 3;
const SPIKES_WITHIN: TimeDelta = TimeDelta::hours(24);
/// Neighbours of a spike are no farther than this: in a few hours the weather changes by itself.
const SPIKE_NEIGHBOUR: TimeDelta = TimeDelta::hours(1);

/// Mean wind above this, m/s, is a category 2 hurricane; at healthy stations it was no more than 39
/// during the study.
const IMPLAUSIBLE_WIND: f32 = 45.0;
/// This many measurements in a row decide whether the wind is impossible, in both directions.
const WIND_STREAK: u8 = 3;

/// An ongoing fault.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OpenFault {
    pub(super) id: Uuid,
    pub metric: Metric,
    pub kind: FaultKind,
    /// By measurement time; for a metric that disappeared, the last of them.
    pub started_at: DateTime<Utc>,
    /// The value it was noticed on; `None` for a metric that disappeared.
    pub value: Option<f32>,
}

impl OpenFault {
    pub(super) fn new(
        metric: Metric,
        kind: FaultKind,
        started_at: DateTime<Utc>,
        value: Option<f32>,
    ) -> Self {
        Self {
            id: Uuid::now_v7(),
            metric,
            kind,
            started_at,
            value,
        }
    }

    fn is(&self, metric: Metric, kind: FaultKind) -> bool {
        self.metric == metric && self.kind == kind
    }

    pub(super) fn fault(self, station: &StationId, ended_at: Option<DateTime<Utc>>) -> SensorFault {
        SensorFault {
            id: self.id,
            station: station.clone(),
            metric: self.metric,
            kind: self.kind,
            started_at: self.started_at,
            ended_at,
            value: self.value,
        }
    }
}

/// At what deviation from both neighbours a value is a spike; `None`: not judged, because
/// precipitation and visibility change sharply by themselves and wind direction is an angle.
fn spike_size(metric: Metric) -> Option<f32> {
    match metric {
        Metric::Temperature => Some(10.0),
        Metric::DewPoint => Some(15.0),
        Metric::RelativeHumidity => Some(50.0),
        Metric::WindSpeed => Some(20.0),
        Metric::PressureStation | Metric::PressureMsl => Some(8.0),
        Metric::WindDirection | Metric::Visibility | Metric::Precipitation1h => None,
    }
}

/// How long this value may stay unchanged at a healthy sensor; `None`: as long as it likes.
fn stuck_after(source: Source, metric: Metric, value: f32) -> Option<TimeDelta> {
    let after = match metric {
        Metric::Visibility | Metric::Precipitation1h => return None,
        // Calm cannot be told from a frozen sensor: over a hundred stations read zero for a day.
        Metric::WindSpeed if value == 0.0 => return None,
        Metric::RelativeHumidity if value >= SATURATED => return None,
        Metric::RelativeHumidity => STUCK_HUMIDITY_AFTER,
        Metric::Temperature
        | Metric::DewPoint
        | Metric::WindSpeed
        | Metric::WindDirection
        | Metric::PressureStation
        | Metric::PressureMsl => STUCK_AFTER,
    };
    Some(match source {
        Source::Metar | Source::Ipma => after.max(STUCK_COARSE_AFTER),
        _ => after,
    })
}

#[derive(Debug, Clone, Copy)]
struct Reading {
    at: DateTime<Utc>,
    value: f32,
}

/// How one metric of a station changes: exactly as much of the past as the rules need.
#[derive(Debug)]
struct Series {
    last: Reading,
    before: Option<Reading>,
    /// The measurement since which the value has been the same.
    same_since: DateTime<Utc>,
    /// There was a different value before it, rather than "we have not seen it before".
    changed: bool,
    /// In how many different hours it was the same, and the last of them.
    hours: u8,
    hour: i64,
    /// Recent spikes, oldest first; empty slots are at the beginning.
    spikes: [Option<Reading>; SPIKES],
}

impl Series {
    fn new(first: Reading) -> Self {
        Self {
            last: first,
            before: None,
            same_since: first.at,
            changed: false,
            hours: 1,
            hour: hour_number(first.at),
            spikes: [None; SPIKES],
        }
    }

    /// `false`: the measurement is not newer than the last one and changes nothing.
    fn push(&mut self, metric: Metric, new: Reading) -> bool {
        if new.at <= self.last.at {
            return false;
        }
        if self.is_spike(metric, new) {
            self.spikes.rotate_left(1);
            self.spikes[SPIKES - 1] = Some(self.last);
        }
        let hour = hour_number(new.at);
        if new.value != self.last.value {
            self.same_since = new.at;
            self.changed = true;
            self.hours = 1;
        } else if hour != self.hour {
            self.hours = self.hours.saturating_add(1);
        }
        self.hour = hour;
        self.before = Some(self.last);
        self.last = new;
        true
    }

    /// The last measurement moved away from both neighbours to the same side: one jump there and
    /// back.
    fn is_spike(&self, metric: Metric, next: Reading) -> bool {
        let (Some(size), Some(before)) = (spike_size(metric), self.before) else {
            return false;
        };
        // Between two spikes a normal value is far from both neighbours too.
        if self.spikes[SPIKES - 1].is_some_and(|spike| spike.at == before.at) {
            return false;
        }
        let near = self.last.at - before.at <= SPIKE_NEIGHBOUR
            && next.at - self.last.at <= SPIKE_NEIGHBOUR;
        let (rise, fall) = (self.last.value - before.value, self.last.value - next.value);
        near && (rise.min(fall) >= size || rise.max(fall) <= -size)
    }

    fn stuck(&self, source: Source, metric: Metric) -> Option<Reading> {
        let after = stuck_after(source, metric, self.last.value)?;
        (self.hours >= STUCK_HOURS && self.last.at - self.same_since >= after).then_some(Reading {
            at: self.same_since,
            value: self.last.value,
        })
    }

    fn spiking(&self) -> Option<Reading> {
        self.spikes[0].filter(|first| self.last.at - first.at <= SPIKES_WITHIN)
    }

    /// When the fault ended; `None`: still going on.
    fn end_of(&self, fault: &OpenFault) -> Option<DateTime<Utc>> {
        match fault.kind {
            // After a restart the beginning of the series is not visible, but the same value means
            // the same fault.
            FaultKind::Stuck => {
                let other = fault.value != Some(self.last.value)
                    || (self.changed && self.same_since > fault.started_at);
                other.then_some(self.same_since)
            }
            // A day without spikes; one normal measurement is not enough, all those between spikes
            // are normal.
            FaultKind::Spikes => match self.spikes[SPIKES - 1] {
                Some(newest) => (self.last.at - newest.at > SPIKES_WITHIN).then_some(newest.at),
                // Restart: the database has no spikes over the last 25 hours.
                None => Some(self.last.at),
            },
            FaultKind::Silent | FaultKind::Implausible => None,
        }
    }
}

fn hour_number(at: DateTime<Utc>) -> i64 {
    at.timestamp().div_euclid(3600)
}

/// Wind measurements in a row on one side of [`IMPLAUSIBLE_WIND`].
#[derive(Debug, Clone, Copy)]
struct Streak {
    implausible: bool,
    first: Reading,
    len: u8,
}

/// Series of the metrics of one station.
#[derive(Debug, Default)]
pub(super) struct StationReadings {
    /// `None`: the metric has never come; behind a pointer because most stations do not have all of
    /// them.
    series: [Option<Box<Series>>; Metric::COUNT],
    wind: Option<Streak>,
}

impl StationReadings {
    /// Takes a value into account; `false`: there is nothing to judge by it.
    fn push(&mut self, metric: Metric, at: DateTime<Utc>, value: f32) -> bool {
        if matches!(metric, Metric::Visibility | Metric::Precipitation1h) {
            return false;
        }
        let new = Reading { at, value };
        let is_new = match &mut self.series[metric.index()] {
            Some(series) => series.push(metric, new),
            empty => {
                *empty = Some(Box::new(Series::new(new)));
                true
            }
        };
        if is_new && metric == Metric::WindSpeed {
            self.extend_wind_streak(new);
        }
        is_new
    }

    fn extend_wind_streak(&mut self, new: Reading) {
        let implausible = new.value >= IMPLAUSIBLE_WIND;
        match &mut self.wind {
            Some(streak) if streak.implausible == implausible => {
                streak.len = streak.len.saturating_add(1);
            }
            other => {
                *other = Some(Streak {
                    implausible,
                    first: new,
                    len: 1,
                });
            }
        }
    }

    /// What a fault of this kind was noticed on; `None`: no signs of it.
    fn found(&self, source: Source, metric: Metric, kind: FaultKind) -> Option<Reading> {
        let series = self.series[metric.index()].as_deref()?;
        match kind {
            FaultKind::Stuck => series.stuck(source, metric),
            FaultKind::Spikes => series.spiking(),
            FaultKind::Implausible if metric == Metric::WindSpeed => self
                .wind
                .filter(|s| s.implausible && s.len >= WIND_STREAK)
                .map(|s| s.first),
            FaultKind::Implausible | FaultKind::Silent => None,
        }
    }

    fn end_of(&self, fault: &OpenFault) -> Option<DateTime<Utc>> {
        match fault.kind {
            FaultKind::Implausible => self
                .wind
                .filter(|s| !s.implausible && s.len >= WIND_STREAK)
                .map(|s| s.first.at),
            _ => self.series[fault.metric.index()].as_deref()?.end_of(fault),
        }
    }
}

/// Station series read from the database at startup.
#[derive(Debug, Default)]
pub struct Readings(HashMap<StationId, StationReadings>);

impl Readings {
    /// `values`: values of the metric, oldest first.
    pub fn add(&mut self, station: &StationId, metric: Metric, values: &[(DateTime<Utc>, f32)]) {
        if values.is_empty() {
            return;
        }
        let readings = match self.0.get_mut(station) {
            Some(readings) => readings,
            None => self.0.entry(station.clone()).or_default(),
        };
        for &(at, value) in values {
            readings.push(metric, at, value);
        }
    }
}

/// Closes the faults for which `end` knows the end time.
fn end_faults(
    open: &mut Vec<OpenFault>,
    id: &StationId,
    unsaved: &mut Unsaved<SensorFault>,
    end: impl Fn(&OpenFault) -> Option<DateTime<Utc>>,
) {
    open.retain(|fault| {
        let Some(at) = end(fault) else {
            return true;
        };
        // The end is computed from the series, whose beginning a restart cuts off.
        let at = at.max(fault.started_at);
        unsaved.insert(fault.id, fault.fault(id, Some(at)));
        false
    });
}

impl Station {
    /// Takes the values of an observation into account and notes what has changed.
    pub(super) fn read(
        &mut self,
        source: Source,
        obs: &Observation,
        unsaved: &mut Unsaved<SensorFault>,
    ) {
        for metric in Metric::ALL {
            let Some(value) = metric.get(&obs.metrics) else {
                continue;
            };
            self.end_silence(&obs.station, metric, obs.observed_at, unsaved);
            // Not a gap but "nothing to judge": in calm weather the vane points anywhere.
            let windy = || obs.metrics.wind_speed.is_some_and(|v| v >= VANE_MOVES);
            if metric == Metric::WindDirection && !windy() {
                continue;
            }
            if self.readings.push(metric, obs.observed_at, value) {
                self.judge(source, &obs.station, metric, unsaved);
            }
        }
    }

    /// The metric is arriving again. Wind direction returns together with wind speed: while there
    /// is speed, direction is not judged ([`Station::is_silent`]), and without this it would wait
    /// for wind.
    pub(super) fn end_silence(
        &mut self,
        id: &StationId,
        metric: Metric,
        at: DateTime<Utc>,
        unsaved: &mut Unsaved<SensorFault>,
    ) {
        let silent = self.faults.iter().find(|f| f.is(metric, FaultKind::Silent));
        let Some(silent) = silent else {
            return;
        };
        // For direction this is also when speed disappeared: the last speeds before that can be
        // newer than the last direction, which does not mean it is back.
        if at <= silent.started_at {
            return;
        }
        end_faults(&mut self.faults, id, unsaved, |f| {
            let returned = f.is(metric, FaultKind::Silent)
                || (metric == Metric::WindSpeed && f.is(Metric::WindDirection, FaultKind::Silent));
            returned.then_some(at)
        });
    }

    fn start_fault(&mut self, id: &StationId, open: OpenFault, unsaved: &mut Unsaved<SensorFault>) {
        unsaved.insert(open.id, open.fault(id, None));
        self.faults.push(open);
    }

    /// Whether a fault has started or ended, judging by the values of the metric.
    fn judge(
        &mut self,
        source: Source,
        id: &StationId,
        metric: Metric,
        unsaved: &mut Unsaved<SensorFault>,
    ) {
        end_faults(&mut self.faults, id, unsaved, |f| {
            if f.metric == metric {
                self.readings.end_of(f)
            } else {
                None
            }
        });
        // Restart: there is a series, but the metric has already disappeared.
        if self.has_fault(metric, FaultKind::Silent) {
            return;
        }
        for kind in [FaultKind::Stuck, FaultKind::Spikes, FaultKind::Implausible] {
            if let Some(found) = self.readings.found(source, metric, kind)
                && !self.has_fault(metric, kind)
            {
                let open = OpenFault::new(metric, kind, found.at, Some(found.value));
                self.start_fault(id, open, unsaved);
            }
        }
    }

    fn has_fault(&self, metric: Metric, kind: FaultKind) -> bool {
        self.faults.iter().any(|f| f.is(metric, kind))
    }

    /// Metrics that the station has stopped sending.
    pub(super) fn find_silent(
        &mut self,
        source: Source,
        id: &StationId,
        listening_since: DateTime<Utc>,
        unsaved: &mut Unsaved<SensorFault>,
    ) {
        for metric in Metric::ALL {
            if self.is_silent(source, metric, listening_since)
                && !self.has_fault(metric, FaultKind::Silent)
                && let Some(last) = self.metrics[metric.index()].last()
            {
                // There are no more values and nothing to judge: a broken sensor may have been
                // removed.
                end_faults(&mut self.faults, id, unsaved, |f| {
                    (f.metric == metric).then_some(last)
                });
                let open = OpenFault::new(metric, FaultKind::Silent, last, None);
                self.start_fault(id, open, unsaved);
            }
        }
    }

    /// Whether a single metric that used to arrive regularly has disappeared: for one that comes
    /// now and then a sensor failure cannot be told from an ordinary gap.
    fn is_silent(&self, source: Source, metric: Metric, listening_since: DateTime<Utc>) -> bool {
        let is_lost = |metric| self.is_lost(source, metric, listening_since);
        match metric {
            // In light variable wind there is no direction (`VRB` in METAR), and the sensor is
            // fine.
            Metric::WindDirection => is_lost(metric) && is_lost(Metric::WindSpeed),
            // In these reports it is often observed by a person: at night or between the main hours
            // there is none.
            Metric::Visibility if matches!(source, Source::DwdSynop | Source::Metar) => false,
            _ => is_lost(metric),
        }
    }

    /// The threshold is that of `stale` in `alerts/...`, but the time is counted up to the last
    /// measurement of the station: if all of it is silent, the sensor is not to blame.
    fn is_lost(&self, source: Source, metric: Metric, listening_since: DateTime<Utc>) -> bool {
        let cadence = &self.metrics[metric.index()];
        let (Some(last), Some(until)) = (cadence.last(), self.cadence.last()) else {
            return false;
        };
        // While we were not listening or the whole station was silent, the metric could not have
        // arrived.
        let heard_since = self
            .resumed_at
            .map_or(listening_since, |at| at.max(listening_since));
        cadence.is_stale(last.max(heard_since), until, source.max_delay()) && cadence.is_steady()
    }
}

impl Monitor {
    /// Series from the database: without them a stuck sensor would take another day to find after
    /// every restart. Call before the first batch.
    pub fn restore_readings(&mut self, readings: Readings) {
        for (id, readings) in readings.0 {
            let station = Source::of_station(&id).and_then(|source| {
                let station = self.sources.get_mut(&source)?.stations.get_mut(&id)?;
                Some((source, station))
            });
            let Some((source, station)) = station else {
                continue;
            };
            station.readings = readings;
            for metric in Metric::ALL {
                station.judge(source, &id, metric, &mut self.unsaved_faults);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use ventus_core::Metrics;

    use super::*;
    use crate::state::tests::{at, measurement, minute, observation};

    const SWOB: Source = Source::MscSwob;

    fn id() -> StationId {
        StationId::new(SWOB.station_prefix(), "a")
    }

    /// Kind, start, end (minutes) and value.
    type Row = (FaultKind, i64, Option<i64>, Option<f32>);

    fn taken(m: &mut Monitor) -> Vec<Row> {
        let faults = m.take_changes().faults;
        let row = |f: SensorFault| {
            (
                f.kind,
                minute(f.started_at),
                f.ended_at.map(minute),
                f.value,
            )
        };
        faults.into_iter().map(row).collect()
    }

    fn monitor(source: Source) -> Monitor {
        Monitor::new([source], &[], SavedHealth::default(), at(0))
    }

    fn send(m: &mut Monitor, source: Source, minute: i64, values: &[(Metric, f32)]) {
        let mut metrics = Metrics::default();
        for &(metric, value) in values {
            *metric.slot(&mut metrics) = Some(value);
        }
        let batch = Batch {
            observations: vec![observation(source, "a", minute, minute, metrics)],
            ..Batch::new(source)
        };
        m.apply(&batch, at(minute));
    }

    /// The first minute at which the series `(minute, value)` gave a fault, and the fault itself.
    fn first_fault(
        source: Source,
        metric: Metric,
        series: impl IntoIterator<Item = (i64, f32)>,
    ) -> Option<(i64, Row)> {
        let mut m = monitor(source);
        series.into_iter().find_map(|(minute, value)| {
            send(&mut m, source, minute, &[(metric, value)]);
            taken(&mut m).pop().map(|row| (minute, row))
        })
    }

    /// Hourly measurements of the same value over four days.
    fn same(value: f32) -> impl Iterator<Item = (i64, f32)> {
        (0..=96).map(move |h| (h * 60, value))
    }

    #[test]
    fn value_is_stuck_after_its_own_time() {
        let after = |source, metric, value| {
            first_fault(source, metric, same(value)).map(|(minute, row)| {
                assert_eq!(row, (FaultKind::Stuck, 0, None, Some(value)));
                minute / 60
            })
        };
        assert_eq!(after(SWOB, Metric::Temperature, 0.0), Some(24));
        assert_eq!(after(SWOB, Metric::PressureMsl, 1013.0), Some(24));
        assert_eq!(after(SWOB, Metric::RelativeHumidity, 71.0), Some(36));
        assert_eq!(after(Source::Metar, Metric::Temperature, 0.0), Some(72));
        assert_eq!(after(Source::Ipma, Metric::DewPoint, 0.0), Some(72));
        assert_eq!(after(SWOB, Metric::WindSpeed, 0.1), Some(24));
        // Happens at healthy ones too.
        assert_eq!(after(SWOB, Metric::WindSpeed, 0.0), None);
        assert_eq!(after(SWOB, Metric::RelativeHumidity, 95.0), None);
        assert_eq!(after(SWOB, Metric::Visibility, 9999.0), None);
        assert_eq!(after(SWOB, Metric::Precipitation1h, 0.0), None);
    }

    #[test]
    fn one_other_value_ends_the_stuck_one() {
        let mut m = monitor(SWOB);
        let mut send = |hour: i64, value| {
            send(&mut m, SWOB, hour * 60, &[(Metric::Temperature, value)]);
            taken(&mut m)
        };
        for hour in 0..24 {
            assert_eq!(send(hour, 1.0), []);
        }
        let row = |end| (FaultKind::Stuck, 0, end, Some(1.0));
        assert_eq!(send(24, 1.0), [row(None)]);
        assert_eq!(send(25, 1.0), [], "already known");
        assert_eq!(send(26, 1.1), [row(Some(26 * 60))]);
        // The count starts from zero.
        for hour in 27..50 {
            assert_eq!(send(hour, 1.1), []);
        }
        assert_eq!(
            send(50, 1.1),
            [(FaultKind::Stuck, 26 * 60, None, Some(1.1))]
        );
    }

    /// A one-minute station was silent for a day and came back with the same value: there are many
    /// measurements, but it was seen in only two hours.
    #[test]
    fn silence_does_not_make_a_value_stuck() {
        let minutes = (0..60).chain(26 * 60..27 * 60).map(|m| (m, 4.0));
        assert_eq!(first_fault(SWOB, Metric::Temperature, minutes), None);
    }

    #[test]
    fn vane_is_judged_only_in_wind() {
        let stuck_with = |speed: f32| {
            let mut m = monitor(SWOB);
            for hour in 0..=30 {
                let speed = (Metric::WindSpeed, speed + hour as f32 * 0.01);
                send(
                    &mut m,
                    SWOB,
                    hour * 60,
                    &[(Metric::WindDirection, 157.0), speed],
                );
            }
            taken(&mut m)
        };
        assert_eq!(stuck_with(1.0), []);
        assert_eq!(stuck_with(2.0), [(FaultKind::Stuck, 0, None, Some(157.0))]);
    }

    /// Temperature is 5 °C every 10 minutes, and `value` at these minutes.
    fn spiky(m: &mut Monitor, minutes: std::ops::Range<i64>, spikes: &[i64], value: f32) {
        for minute in minutes.step_by(10) {
            // Adjacent values differ: nothing is stuck.
            let calm = 5.0 + (minute / 10 % 2) as f32;
            let value = if spikes.contains(&minute) {
                value
            } else {
                calm
            };
            send(m, SWOB, minute, &[(Metric::Temperature, value)]);
        }
    }

    #[test]
    fn three_spikes_in_a_day_are_a_fault_until_a_day_without_them() {
        let mut m = monitor(SWOB);
        spiky(&mut m, 0..1000, &[100, 500], -36.0);
        assert_eq!(taken(&mut m), []);
        spiky(&mut m, 1000..1020, &[1000], -36.0);
        let row = |end| (FaultKind::Spikes, 100, end, Some(-36.0));
        assert_eq!(taken(&mut m), [row(None)]);
        spiky(&mut m, 1020..2450, &[], 0.0);
        assert_eq!(taken(&mut m), [], "a day has not passed yet");
        spiky(&mut m, 2450..2470, &[], 0.0);
        assert_eq!(taken(&mut m), [row(Some(1000))]);
    }

    #[test]
    fn rare_spikes_and_real_changes_are_not_a_fault() {
        let mut m = monitor(SWOB);
        // The third one is over a day after the first.
        spiky(&mut m, 0..3000, &[100, 800, 1550], -36.0);
        assert_eq!(taken(&mut m), []);
        // It got colder and stayed so: sharp, but it did not come back.
        let mut m = monitor(SWOB);
        for (i, value) in [5.0, -7.0, -7.1, 6.0, 6.1, -8.0, -8.1, 7.0]
            .iter()
            .enumerate()
        {
            send(
                &mut m,
                SWOB,
                i as i64 * 10,
                &[(Metric::Temperature, *value)],
            );
        }
        assert_eq!(taken(&mut m), []);
        // The neighbours are too far apart: the weather could have changed between the reports.
        let mut m = monitor(SWOB);
        for i in 0..20 {
            let value = if i % 2 == 0 { 5.0 } else { -10.0 };
            send(&mut m, SWOB, i * 61, &[(Metric::Temperature, value)]);
        }
        assert_eq!(taken(&mut m), []);
    }

    #[test]
    fn spike_is_measured_from_both_neighbours() {
        let reading = |minute, value| Reading {
            at: at(minute),
            value,
        };
        let is_spike = |metric, [a, b, c]: [f32; 3]| {
            let mut series = Series::new(reading(0, a));
            series.push(metric, reading(1, b));
            series.is_spike(metric, reading(2, c))
        };
        let t = Metric::Temperature;
        assert!(is_spike(t, [0.0, 10.0, 0.0]));
        assert!(is_spike(t, [0.0, -10.0, 0.0]));
        assert!(!is_spike(t, [0.0, 10.0, 0.5]), "less than the size");
        assert!(!is_spike(t, [0.0, 10.0, 20.0]), "a slope");
        assert!(is_spike(Metric::PressureStation, [987.8, 720.2, 989.7]));
        assert!(!is_spike(Metric::Precipitation1h, [0.0, 50.0, 0.0]));
    }

    #[test]
    fn wind_is_judged_by_three_measurements_in_a_row() {
        let mut m = monitor(SWOB);
        let mut minute = 0;
        let mut wind = |values: &[f32]| {
            for &value in values {
                send(&mut m, SWOB, minute, &[(Metric::WindSpeed, value)]);
                minute += 10;
            }
            taken(&mut m)
        };
        assert_eq!(wind(&[30.0, 45.0, 52.0, 44.9, 50.0, 51.0]), []);
        let row = |end| (FaultKind::Implausible, 40, end, Some(50.0));
        assert_eq!(wind(&[52.0]), [row(None)]);
        assert_eq!(wind(&[44.0, 40.0, 53.0]), [], "still at it");
        assert_eq!(wind(&[40.0, 39.0, 38.0]), [row(Some(100))]);
    }

    #[test]
    fn late_and_repeated_measurements_change_nothing() {
        let mut m = monitor(SWOB);
        for hour in 0..24 {
            send(&mut m, SWOB, hour * 60, &[(Metric::Temperature, 1.0)]);
        }
        send(&mut m, SWOB, 600, &[(Metric::Temperature, 9.0)]);
        send(&mut m, SWOB, 24 * 60, &[(Metric::Temperature, 1.0)]);
        assert_eq!(taken(&mut m).len(), 1);
        send(&mut m, SWOB, 24 * 60, &[(Metric::Temperature, 9.0)]);
        assert_eq!(taken(&mut m), []);
    }

    /// Restart: `saved` are the ongoing faults, `series` is what the database has for 25 hours.
    fn restarted(saved: Vec<SensorFault>, metric: Metric, series: &[(i64, f32)]) -> Monitor {
        let now = at(100 * 60);
        let recent: Vec<_> = series
            .iter()
            .map(|&(minute, value)| Measurement {
                fetched_at: at(minute),
                value,
                ..measurement("a", metric, minute)
            })
            .collect();
        let saved = SavedHealth {
            faults: saved,
            alive_at: Some(now),
            ..SavedHealth::default()
        };
        let mut m = Monitor::new([SWOB], &recent, saved, now);
        let mut readings = Readings::default();
        let values: Vec<_> = series.iter().map(|&(m, v)| (at(m), v)).collect();
        readings.add(&id(), metric, &values);
        m.restore_readings(readings);
        m
    }

    fn open(metric: Metric, kind: FaultKind, start: i64, value: Option<f32>) -> SensorFault {
        OpenFault::new(metric, kind, at(start), value).fault(&id(), None)
    }

    /// Hours 75–100 are the 25 hours before the restart.
    fn last_day(value: impl Fn(i64) -> f32) -> Vec<(i64, f32)> {
        (75..=100).map(|h| (h * 60, value(h))).collect()
    }

    #[test]
    fn stuck_sensor_is_found_right_after_a_restart() {
        let t = Metric::Temperature;
        let mut m = restarted(Vec::new(), t, &last_day(|_| 0.0));
        let start = 75 * 60;
        assert_eq!(taken(&mut m), [(FaultKind::Stuck, start, None, Some(0.0))]);

        // The fault is already known, but its start is not visible in the last day of the database.
        let known = || vec![open(t, FaultKind::Stuck, 60, Some(0.0))];
        let mut m = restarted(known(), t, &last_day(|_| 0.0));
        assert_eq!(taken(&mut m), []);
        send(&mut m, SWOB, 101 * 60, &[(t, 0.0)]);
        assert_eq!(taken(&mut m), []);
        send(&mut m, SWOB, 102 * 60, &[(t, 0.4)]);
        let ended = |hour: i64| [(FaultKind::Stuck, 60, Some(hour * 60), Some(0.0))];
        assert_eq!(taken(&mut m), ended(102));

        // It ended, but there was no time to record it.
        let mut m = restarted(known(), t, &last_day(|h| if h < 90 { 0.0 } else { 3.0 }));
        assert_eq!(taken(&mut m), ended(90));
        // It changed and came back.
        let mut m = restarted(known(), t, &last_day(|h| if h == 90 { 3.0 } else { 0.0 }));
        assert_eq!(taken(&mut m), ended(91));
    }

    #[test]
    fn other_faults_survive_a_restart() {
        let t = Metric::Temperature;
        let spikes = || vec![open(t, FaultKind::Spikes, 60, Some(-36.0))];
        let calm = |h: i64| (h % 2) as f32;
        let mut m = restarted(
            spikes(),
            t,
            &last_day(|h| if h == 90 { -36.0 } else { calm(h) }),
        );
        assert_eq!(taken(&mut m), [], "a spike less than a day ago");
        let mut m = restarted(spikes(), t, &last_day(calm));
        assert_eq!(taken(&mut m).len(), 1);

        let wind = Metric::WindSpeed;
        let strong = || vec![open(wind, FaultKind::Implausible, 60, Some(50.0))];
        let storm = |h: i64| 50.0 + (h % 2) as f32;
        let mut m = restarted(strong(), wind, &last_day(storm));
        assert_eq!(taken(&mut m), []);
        let mut m = restarted(
            strong(),
            wind,
            &last_day(|h| if h < 90 { storm(h) } else { calm(h) }),
        );
        let ended = (FaultKind::Implausible, 60, Some(90 * 60), Some(50.0));
        assert_eq!(taken(&mut m), [ended]);
    }

    /// The sensor failed long ago: its metric is no longer among the measurements of the last day.
    #[test]
    fn missing_metric_is_remembered_until_it_returns() {
        let t = Metric::Temperature;
        let wind = Metric::WindSpeed;
        let known = || vec![open(wind, FaultKind::Silent, 60, None)];
        let mut m = restarted(known(), t, &last_day(|h| h as f32));
        send(&mut m, SWOB, 101 * 60, &[(t, 1.0)]);
        m.check(at(101 * 60));
        assert_eq!(taken(&mut m), []);
        send(&mut m, SWOB, 102 * 60, &[(t, 2.0), (wind, 3.0)]);
        let ended = |hour: i64| [(FaultKind::Silent, 60, Some(hour * 60), None)];
        assert_eq!(taken(&mut m), ended(102));
        // It came back before the restart, but there was no time to record it.
        let mut m = restarted(known(), wind, &last_day(|h| (h % 10) as f32));
        assert_eq!(taken(&mut m), ended(75));
    }

    /// The last speeds before the anemometer failed are newer than the last direction (it was
    /// calm): neither a restart nor a late report brings the direction back.
    #[test]
    fn speed_measured_before_the_failure_does_not_return_direction() {
        let known = vec![
            open(Metric::WindDirection, FaultKind::Silent, 80 * 60, None),
            open(Metric::WindSpeed, FaultKind::Silent, 90 * 60, None),
        ];
        let speeds: Vec<_> = (80..=90).map(|h| (h * 60, (h % 5) as f32)).collect();
        let mut m = restarted(known, Metric::WindSpeed, &speeds);
        assert_eq!(taken(&mut m), []);
        send(&mut m, SWOB, 85 * 60 + 1, &[(Metric::WindSpeed, 1.0)]);
        assert_eq!(taken(&mut m), []);
        send(&mut m, SWOB, 101 * 60, &[(Metric::WindSpeed, 1.0)]);
        assert_eq!(taken(&mut m).len(), 2);
    }

    /// A broken sensor was removed: the station is partial, not suspect, and stays so after a
    /// restart.
    #[test]
    fn removed_sensor_is_missing_and_not_suspect() {
        let (t, wind) = (Metric::Temperature, Metric::WindSpeed);
        let mut m = monitor(SWOB);
        // More often than every 5 minutes: otherwise the monitor would decide that it was not
        // working itself.
        for now in (0..40 * 60).step_by(4) {
            let mut values = vec![(wind, (now % 5) as f32)];
            if now <= 30 * 60 {
                values.push((t, 7.0));
            }
            send(&mut m, SWOB, now, &values);
            m.check(at(now));
        }
        let last = 30 * 60;
        let faults = m.take_changes().faults;
        let rows: Vec<_> = faults
            .iter()
            .map(|f| (f.kind, minute(f.started_at), f.ended_at.map(minute)))
            .collect();
        let expected = [
            (FaultKind::Stuck, 0, Some(last)),
            (FaultKind::Silent, last, None),
        ];
        assert_eq!(rows, expected);

        let known = || vec![open(t, FaultKind::Silent, 100 * 60, None)];
        let mut m = restarted(known(), t, &last_day(|_| 7.0));
        assert_eq!(taken(&mut m), []);
        // It came back with the same value: still stuck.
        send(&mut m, SWOB, 110 * 60, &[(t, 7.0)]);
        let kinds: Vec<_> = taken(&mut m).iter().map(|row| (row.0, row.2)).collect();
        let expected = [
            (FaultKind::Silent, Some(110 * 60)),
            (FaultKind::Stuck, None),
        ];
        assert_eq!(kinds, expected);
    }

    /// A normal value between two spikes is not a third spike.
    #[test]
    fn value_between_two_spikes_is_not_a_spike() {
        let mut m = monitor(SWOB);
        spiky(&mut m, 0..200, &[100, 120], -36.0);
        assert_eq!(taken(&mut m), []);
        spiky(&mut m, 200..300, &[220], -36.0);
        assert_eq!(taken(&mut m), [(FaultKind::Spikes, 100, None, Some(-36.0))]);
    }

    /// With a working speed sensor there may be no direction for long: the wind is light.
    #[test]
    fn direction_is_no_longer_missing_when_speed_returns() {
        let metrics = [Metric::WindSpeed, Metric::WindDirection];
        let known = metrics.map(|m| open(m, FaultKind::Silent, 60, None));
        let mut m = restarted(known.into(), Metric::Temperature, &last_day(|h| h as f32));
        send(&mut m, SWOB, 101 * 60, &[(Metric::WindSpeed, 1.0)]);
        let ended = (FaultKind::Silent, 60, Some(101 * 60), None);
        assert_eq!(taken(&mut m), [ended, ended]);
    }

    #[test]
    fn faults_of_sources_nobody_polls_are_left_alone() {
        let saved = SavedHealth {
            faults: vec![open(Metric::WindSpeed, FaultKind::Silent, 60, None)],
            ..SavedHealth::default()
        };
        let mut m = Monitor::new([Source::Shmu], &[], saved, at(100));
        assert_eq!(taken(&mut m), []);
    }

    /// The write failed, and the fault has ended in the meantime.
    #[test]
    fn unsaved_faults_are_kept_in_their_latest_state() {
        let mut m = monitor(SWOB);
        for minute in 0..3 {
            send(&mut m, SWOB, minute, &[(Metric::WindSpeed, 50.0)]);
        }
        let failed = m.take_changes();
        assert_eq!(failed.faults.len(), 1);
        for minute in 3..6 {
            send(&mut m, SWOB, minute, &[(Metric::WindSpeed, 5.0)]);
        }
        m.give_back(failed);
        let row = (FaultKind::Implausible, 0, Some(3), Some(50.0));
        assert_eq!(taken(&mut m), [row]);
    }
}
