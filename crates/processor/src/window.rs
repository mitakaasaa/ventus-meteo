//! Rule windows: the last 25 hours of measurements by minute and aggregates over them.
//!
//! - For each (station, metric) pair there is a buffer of measurements by minute ([`Minutes`]). A
//!   late or corrected measurement takes its own place, so the order of arrival does not affect the
//!   result. At startup ([`Windows`]) the buffers are filled from the database with the same values
//!   as before the restart.
//! - An aggregate is computed by a pass over the measurements of the window at every check: for a
//!   one-minute station a day takes a few microseconds (benchmark: `benches/rules.rs`). There are
//!   no intermediate sums: correcting a value would require recomputing them.
//! - A window can be **incomplete**: the station or weatherd was silent. Then not everything can be
//!   concluded from it, see [`Reading::proves`].

use std::collections::HashMap;

use chrono::{DateTime, TimeDelta, Utc};
use ventus_core::{Direction, Metric, Metrics, StationId, Window, WindowAggregate};

use crate::minutes::{CAPACITY, Minutes};

/// For how many minutes before itself a measurement answers. This is how hourly reports arrive, and
/// precipitation works the same way: a sum over the last hour.
const SPAN: usize = 60;
/// If the previous measurement is not older than this, the report was late, not lost.
const MAX_STEP: usize = 90;

/// What part of a period is covered by measurements if each of them answers for [`SPAN`] minutes
/// before itself. Measurements go from new to old.
#[derive(Default)]
struct Coverage {
    /// How many minutes from the end of the period have been examined.
    seen: usize,
    missing: usize,
}

impl Coverage {
    fn add(&mut self, age: usize) {
        self.missing += age.saturating_sub(self.seen);
        self.seen = self.seen.max(age + SPAN);
    }

    /// The oldest measurement (`age`) answers only for its own minute: the station was silent
    /// before it.
    fn cut_at(&mut self, age: usize) {
        self.seen = age + 1;
    }

    /// Counts the part of the hour of measurement `skipped` that goes beyond what has been
    /// examined, but no further than `until`. Returns how many minutes that is.
    fn extend(&mut self, skipped: usize, until: usize) -> usize {
        let end = until.min(skipped + SPAN).max(self.seen);
        let minutes = end - self.seen;
        self.seen = end;
        minutes
    }

    /// Whether at least 90 % of a period of `minutes` minutes is covered: a day may lose two hourly
    /// reports, three hours may lose none.
    fn is_full(&self, minutes: usize) -> bool {
        let missing = self.missing + minutes.saturating_sub(self.seen);
        missing * 10 <= minutes
    }
}

/// What is known about an aggregate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Reading {
    /// Lower and upper estimates. They differ only for precipitation ([`Rain`]), otherwise they are
    /// equal.
    low: f32,
    high: f32,
    certainty: Certainty,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Certainty {
    /// The window is complete (or this is the measurement itself): the value is correct.
    Exact,
    /// There are gaps; the real value is no less than this.
    AtLeast,
    /// There are gaps; the real value is no more than this.
    AtMost,
    /// There are gaps, and they could have shifted the value either way.
    Unknown,
}

impl Reading {
    /// The measurement itself, without a window.
    pub fn exact(value: f32) -> Self {
        Self {
            low: value,
            high: value,
            certainty: Certainty::Exact,
        }
    }

    /// The value to compare with the threshold while the rule is on (`active`) or off: of the two
    /// estimates, the one in favour of the current state. Otherwise transitions would depend on a
    /// guess that changes every minute, and the rule would keep starting and ending.
    pub fn value(self, direction: Direction, active: bool) -> f32 {
        if active == (direction == Direction::Above) {
            self.high
        } else {
            self.low
        }
    }

    /// Whether this value is enough to conclude that the rule is on (`active`) or off. For example,
    /// 25 mm over half of the window prove "more than 20 mm", since the other half can only add to
    /// it, while 10 mm do not prove "no more than 20".
    pub fn proves(self, direction: Direction, active: bool) -> bool {
        match (self.certainty, direction) {
            (Certainty::Exact, _) => true,
            (Certainty::Unknown, _) => false,
            (Certainty::AtLeast, Direction::Above) | (Certainty::AtMost, Direction::Below) => {
                active
            }
            (Certainty::AtLeast, Direction::Below) | (Certainty::AtMost, Direction::Above) => {
                !active
            }
        }
    }
}

/// Buffers of the metrics of one station.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct StationWindows([Minutes; Metric::COUNT]);

impl StationWindows {
    /// All metrics of the observation except empty and non-finite ones.
    fn insert_all(&mut self, at: DateTime<Utc>, metrics: &Metrics) {
        for metric in Metric::ALL {
            if let Some(value) = metric.get(metrics).filter(|v| v.is_finite()) {
                self.insert(metric, at, value);
            }
        }
    }

    /// Stores a measurement, be it new, late or corrected. `value` is a finite number.
    pub fn insert(&mut self, metric: Metric, at: DateTime<Utc>, value: f32) {
        // Wind direction is a circular angle, there are no threshold rules on it.
        if metric == Metric::WindDirection {
            return;
        }
        self.0[metric.index()].insert(minute_of(at), value);
    }

    /// Aggregate over the window that ends at `at`; `None`: there are no measurements in the
    /// window.
    ///
    /// The window is `(at − length, at]`; for `rise` and `drop` the start is included: "over 3
    /// hours" is a comparison with a measurement exactly three hours old.
    pub fn read(&self, metric: Metric, window: Window, at: DateTime<Utc>) -> Option<Reading> {
        let minutes = &self.0[metric.index()];
        let len = usize::try_from(window.secs / 60).unwrap_or(0);
        let to = minute_of(at);
        match window.aggregate {
            WindowAggregate::Sum => sum(minutes, to, len),
            WindowAggregate::Rise | WindowAggregate::Drop => {
                let scan = Scan::of(minutes, to, len + 1)?;
                let value = match window.aggregate {
                    WindowAggregate::Rise => f64::from(scan.latest) - f64::from(scan.min),
                    _ => f64::from(scan.max) - f64::from(scan.latest),
                };
                // 90 % of the window together with the hour before its start: that hour is answered
                // for by the measurement at the start of the window, with which we compare.
                let full = scan.coverage.is_full(len + SPAN);
                Some(reading(value, full, Certainty::AtLeast))
            }
            WindowAggregate::Min | WindowAggregate::Max | WindowAggregate::Avg => {
                let mut scan = Scan::of(minutes, to, len)?;
                // A single value after a long silence is not "the whole last hour" yet.
                let before = to - scan.oldest as i64 - 1;
                if minutes.back_from(before, MAX_STEP).next().is_none() {
                    scan.coverage.cut_at(scan.oldest);
                }
                let (value, otherwise) = match window.aggregate {
                    WindowAggregate::Min => (f64::from(scan.min), Certainty::AtMost),
                    WindowAggregate::Max => (f64::from(scan.max), Certainty::AtLeast),
                    _ => (scan.sum / f64::from(scan.count), Certainty::Unknown),
                };
                Some(reading(value, scan.coverage.is_full(len), otherwise))
            }
        }
    }
}

/// One pass over the window: everything that levels (not precipitation) need.
struct Scan {
    latest: f32,
    min: f32,
    max: f32,
    sum: f64,
    count: u32,
    /// How many minutes ago the oldest measurement of the window was.
    oldest: usize,
    coverage: Coverage,
}

impl Scan {
    fn of(minutes: &Minutes, to: i64, len: usize) -> Option<Self> {
        let mut values = minutes.back_from(to, len);
        let (age, value) = values.next()?;
        let mut scan = Self {
            latest: value,
            min: value,
            max: value,
            // `0.0 +` so that the mean of nothing but `-0.0` is `0.0` and not `-0.0`.
            sum: 0.0 + f64::from(value),
            count: 1,
            oldest: age,
            coverage: Coverage::default(),
        };
        scan.coverage.add(age);
        values.for_each(|(age, value)| {
            scan.min = scan.min.min(value);
            scan.max = scan.max.max(value);
            scan.sum += f64::from(value);
            scan.count += 1;
            scan.oldest = age;
            scan.coverage.add(age);
        });
        Some(scan)
    }
}

/// Precipitation over a window. Each measurement is a sum over the hour before it, so not every one
/// is taken (a one-minute station would count the rain dozens of times): the next one is at least
/// an hour away from the one taken. Of a measurement whose hour reaches beyond the start of the
/// window a share of the hour is taken: the rain is assumed to be uniform.
fn sum(minutes: &Minutes, to: i64, len: usize) -> Option<Reading> {
    let mut rain = Rain::default();
    let mut any = false;
    minutes.back_from(to, len).for_each(|(age, value)| {
        any = true;
        let value = f64::from(value);
        if age < rain.coverage.seen {
            rain.skipped = Some((age, value));
            return;
        }
        rain.fill_hole(age, value);
        rain.coverage.add(age);
        let part = value * SPAN.min(len - age) as f64 / SPAN as f64;
        rain.low += part;
        rain.high += part;
        rain.taken = value;
    });
    // There are no earlier measurements: how much of the skipped hour fell before the window is
    // unknown.
    rain.fill_hole(len, f64::INFINITY);
    any.then(|| Reading {
        low: rounded(rain.low),
        high: rounded(rain.high),
        ..reading(0.0, rain.coverage.is_full(len), Certainty::AtLeast)
    })
}

/// How much fell, from new measurements to old ones.
///
/// After the last measurement taken there may be a hole: the station was silent, or a report came
/// at 12:59 instead of 13:00. Part of the hole is covered by the hour of a skipped measurement, but
/// that hour also overlaps with the ones taken: how much of the rain fell into the hole itself is
/// unknown. It cannot be dropped, as it may be the whole downpour, and it cannot be counted in
/// full, as it may have been counted already. Hence two estimates.
#[derive(Default)]
struct Rain {
    /// No less than this: the hole got at least what is not in the ones taken.
    low: f64,
    /// This much if the rain was uniform.
    high: f64,
    /// The last measurement taken.
    taken: f64,
    /// The oldest one skipped after it: its hour reaches furthest.
    skipped: Option<(usize, f64)>,
    coverage: Coverage,
}

impl Rain {
    /// Closes the hole before the next measurement taken (`age`, `next`) with the hour of the
    /// skipped one.
    fn fill_hole(&mut self, age: usize, next: f64) {
        let Some((skipped, value)) = self.skipped.take() else {
            return;
        };
        let minutes = self.coverage.extend(skipped, age);
        if minutes == 0 {
            return;
        }
        let counted = if skipped + SPAN > age {
            self.taken + next
        } else {
            self.taken
        };
        let low = (value - counted).max(0.0);
        self.low += low;
        self.high += low.max(value * minutes as f64 / SPAN as f64);
    }
}

fn reading(value: f64, full: bool, otherwise: Certainty) -> Reading {
    Reading {
        certainty: if full { Certainty::Exact } else { otherwise },
        ..Reading::exact(rounded(value))
    }
}

/// Measurements come with one decimal place but are inexact in `f32`: 1013.3 − 1010.1 is 3.20001.
/// Without rounding, a "more than 3.2" rule would fire exactly at the threshold.
fn rounded(value: f64) -> f32 {
    ((value * 1000.0).round() / 1000.0) as f32
}

fn minute_of(at: DateTime<Utc>) -> i64 {
    at.timestamp().div_euclid(60)
}

/// Measurements over the last [`Windows::HORIZON`] from the database, so that after a restart the
/// windows are the same as before it.
#[derive(Debug, Default, PartialEq)]
pub struct Windows(HashMap<StationId, StationWindows>);

impl Windows {
    /// How much history is needed: anything older will not get into the buffers.
    pub const HORIZON: TimeDelta = TimeDelta::minutes(CAPACITY as i64);

    /// Any order: each measurement takes its own place.
    pub fn insert(&mut self, station: &StationId, at: DateTime<Utc>, metrics: &Metrics) {
        // A single lookup if the station already exists: at startup millions of rows go this way.
        if let Some(windows) = self.0.get_mut(station) {
            windows.insert_all(at, metrics);
            return;
        }
        let mut windows = StationWindows::default();
        windows.insert_all(at, metrics);
        self.0.insert(station.clone(), windows);
    }

    /// Adds the windows of other stations: at startup each part of the stations is read separately.
    /// A station that is in both is taken from `other`.
    pub fn merge(&mut self, other: Windows) {
        self.0.extend(other.0);
    }

    /// Yields the measurements of each (station, metric) pair over [`Windows::HORIZON`], oldest
    /// first; the time is accurate to a minute.
    pub fn for_each_series(&self, mut f: impl FnMut(&StationId, Metric, &[(DateTime<Utc>, f32)])) {
        let mut series = Vec::new();
        for (station, windows) in &self.0 {
            for metric in Metric::ALL {
                let minutes = &windows.0[metric.index()];
                let Some(newest) = minutes.newest() else {
                    continue;
                };
                series.clear();
                series.extend(
                    minutes
                        .back_from(newest, CAPACITY)
                        .filter_map(|(age, value)| {
                            let at = DateTime::from_timestamp((newest - age as i64) * 60, 0)?;
                            Some((at, value))
                        }),
                );
                series.reverse();
                f(station, metric, &series);
            }
        }
    }

    pub(crate) fn into_stations(self) -> impl Iterator<Item = (StationId, StationWindows)> {
        self.0.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: Metric = Metric::Temperature;
    const RAIN: Metric = Metric::Precipitation1h;

    /// Minute 0 is not at the boundary of a turn: otherwise crossing the edge of the ring would not
    /// be tested.
    fn at(minute: i64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + TimeDelta::minutes(100 * CAPACITY as i64 + 700 + minute)
    }

    fn window(aggregate: WindowAggregate, hours: u32) -> Window {
        Window {
            aggregate,
            secs: hours * 3600,
        }
    }

    fn filled(metric: Metric, points: impl IntoIterator<Item = (i64, f32)>) -> StationWindows {
        let mut w = StationWindows::default();
        for (minute, value) in points {
            w.insert(metric, at(minute), value);
        }
        w
    }

    /// The value and whether the window is complete.
    fn read(
        w: &StationWindows,
        metric: Metric,
        aggregate: WindowAggregate,
        hours: u32,
        minute: i64,
    ) -> Option<(f32, bool)> {
        let r = w.read(metric, window(aggregate, hours), at(minute))?;
        assert_eq!(r.low, r.high, "nothing to guess here");
        Some((r.low, r.certainty == Certainty::Exact))
    }

    /// Lower and upper precipitation estimates and whether the window is complete.
    fn rain(points: &[(i64, f32)], hours: u32, minute: i64) -> (f32, f32, bool) {
        let w = filled(RAIN, points.iter().copied());
        let r = w.read(RAIN, window(WindowAggregate::Sum, hours), at(minute));
        let r = r.expect("has data");
        (r.low, r.high, r.certainty == Certainty::Exact)
    }

    #[test]
    fn levels_cover_the_window_without_its_start() {
        // An outlier a minute before the window: it is not part of the window.
        let w = filled(
            T,
            (0..=180).map(|m| (m, if m == 0 { 99.0 } else { m as f32 })),
        );
        let read = |aggregate| read(&w, T, aggregate, 3, 180);
        assert_eq!(read(WindowAggregate::Min), Some((1.0, true)));
        assert_eq!(read(WindowAggregate::Max), Some((180.0, true)));
        assert_eq!(read(WindowAggregate::Avg), Some((90.5, true)));
    }

    #[test]
    fn rise_and_drop_compare_with_the_start_of_the_window_too() {
        // An hourly station: "over 3 hours" is a comparison with a measurement exactly three hours
        // old.
        let hourly = filled(T, [(0, 1.0), (60, 7.0), (120, 5.0), (180, 4.0), (240, 4.5)]);
        let read = |aggregate, minute| read(&hourly, T, aggregate, 3, minute);
        assert_eq!(read(WindowAggregate::Rise, 180), Some((3.0, true)));
        assert_eq!(read(WindowAggregate::Drop, 180), Some((3.0, true)));
        // An hour later the minimum of 1.0 is no longer in the window.
        assert_eq!(read(WindowAggregate::Rise, 240), Some((0.5, true)));
        assert_eq!(read(WindowAggregate::Drop, 240), Some((2.5, true)));
        // There is no measurement at the start of the window: nothing to compare with, although the
        // other hours are in place.
        assert_eq!(read(WindowAggregate::Rise, 120), Some((4.0, false)));
    }

    #[test]
    fn rain_is_not_counted_twice() {
        // An hour of rain: 6 mm from minute 60 to minute 120. A one-minute station sends the sum
        // over the last hour.
        let sliding = |m: i64| (m.clamp(60, 120) - (m - 60).clamp(60, 120)) as f32 * 0.1;
        let minute = filled(RAIN, (0..=360).map(|m| (m, sliding(m))));
        let hourly = filled(RAIN, (0..=6).map(|h| (h * 60, sliding(h * 60))));
        for w in [&minute, &hourly] {
            let read = |hours, minute| read(w, RAIN, WindowAggregate::Sum, hours, minute);
            assert_eq!(read(6, 360), Some((6.0, true)));
            assert_eq!(read(1, 120), Some((6.0, true)));
            assert_eq!(read(3, 240), Some((6.0, true)));
            assert_eq!(read(3, 300), Some((0.0, true)), "the rain has left");
        }
        // In the middle of the rain and between hourly reports.
        let read = |hours, at| read(&minute, RAIN, WindowAggregate::Sum, hours, at);
        // The report at minute 30 also answers for half an hour before the recording started, but
        // no further.
        assert_eq!(read(2, 90), Some((3.0, true)));
        assert_eq!(read(3, 90), Some((3.0, false)));
        assert_eq!(read(1, 90), Some((3.0, true)));
        assert_eq!(read(3, 270), Some((3.0, true)), "half of the rain has left");
    }

    #[test]
    fn missing_minutes_do_not_break_the_sum() {
        // Steady rain of 1 mm/h; there is not a single minute that is a multiple of an hour from
        // the end of the window.
        let points = (0..=360).filter(|m| m % 60 != 0 || *m == 360);
        let points: Vec<_> = points.map(|m| (m, 1.0)).collect();
        let (low, high, full) = rain(&points, 6, 360);
        assert!(full);
        assert!((5.9..=6.0).contains(&low), "{low}");
        assert_eq!(high, 6.0);
    }

    #[test]
    fn rain_before_a_hole_is_not_lost() {
        // A downpour until 12:00, and the next report is at 12:59 instead of 13:00: both cannot be
        // taken in a row, they share a minute. The second one has no rain, so the whole downpour
        // was earlier.
        let hourly = (0..=24).filter(|&h| h != 13).map(|h| (h * 60, 0.0));
        let mut late: Vec<_> = hourly.collect();
        late.extend([(12 * 60, 30.0), (12 * 60 + 59, 0.0)]);
        assert_eq!(rain(&late, 24, 24 * 60), (30.0, 30.0, true));

        // 30 mm in the hour before minute 360, then half an hour of silence: at 390 the running sum
        // is still 15, the rest is only in the skipped value.
        let shower = [(300, 0.0), (360, 30.0), (390, 15.0)];
        assert_eq!(rain(&shower, 2, 390), (30.0, 30.0, true));
        // The same if there are no measurements in the window before the downpour.
        assert_eq!(rain(&shower[1..], 2, 390), (30.0, 30.0, false));
        // The window starts in the middle of the downpour: 331–390.
        assert_eq!(rain(&shower, 1, 390), (15.0, 15.0, true));
    }

    #[test]
    fn rain_around_a_hole_is_not_counted_twice() {
        // Silence until minute 300; 10 mm between 290 and 300, both in the first measurement and in
        // the last.
        let shower = [(0, 0.0), (300, 10.0), (340, 10.0)];
        // Whether all of the rain is already counted or as much fell earlier is unknown.
        assert_eq!(rain(&shower, 6, 340), (10.0, 16.667, false));
        // The hour of the skipped one also reaches behind the next one taken: the 10 mm are the
        // same.
        let shower = [(0, 10.0), (2, 10.0), (61, 0.0)];
        assert_eq!(rain(&shower, 3, 61), (10.0, 10.167, false));
        // The hour of the skipped one began before the window: all of the rain could have fallen
        // earlier.
        let before = [(0, 12.0), (40, 0.0), (130, 0.0)];
        assert_eq!(rain(&before, 3, 130), (0.0, 6.0, false));
    }

    #[test]
    fn one_measurement_after_silence_is_not_an_hour() {
        let read = |points: &[(i64, f32)], aggregate, hours, minute| {
            let w = filled(T, points.iter().copied());
            read(&w, T, aggregate, hours, minute).expect("has data").1
        };
        for aggregate in [
            WindowAggregate::Min,
            WindowAggregate::Max,
            WindowAggregate::Avg,
        ] {
            assert!(!read(&[(0, 1.0)], aggregate, 1, 0), "the very first one");
            assert!(!read(&[(0, 1.0), (300, 1.0)], aggregate, 1, 300));
            assert!(!read(
                &[(0, 1.0), (300, 1.0), (301, 1.0)],
                aggregate,
                1,
                301
            ));
            // An hourly station: it has just one measurement for the last hour.
            assert!(read(&[(0, 1.0), (60, 1.0)], aggregate, 1, 60));
            assert!(read(&[(0, 1.0), (75, 1.0)], aggregate, 1, 75), "a late one");
        }
        // Precipitation is already a sum over an hour: one report is enough.
        let rain = filled(RAIN, [(0, 2.0)]);
        let sum = rain.read(RAIN, window(WindowAggregate::Sum, 1), at(0));
        assert_eq!(sum, Some(Reading::exact(2.0)));
    }

    #[test]
    fn window_is_full_if_nine_tenths_are_covered() {
        let hourly = |missing: &[i64]| {
            let hours = (0..=24).filter(|h| !missing.contains(h));
            filled(T, hours.map(|h| (h * 60, 1.0)))
        };
        let full = |w: &StationWindows, hours| {
            let (_, full) = read(w, T, WindowAggregate::Avg, hours, 24 * 60).expect("has data");
            full
        };
        // A day: with two lost reports the window is still complete, with three it is not.
        assert!(full(&hourly(&[5, 17]), 24));
        assert!(!full(&hourly(&[5, 6, 17]), 24));
        assert!(!full(&hourly(&[22]), 3));
        // A gap at the beginning is a gap like any other.
        assert!(!full(&hourly(&[1, 2, 3]), 24));
        // A report a couple of minutes early or late does not count as a gap.
        let uneven = filled(T, [(0, 1.0), (58, 1.0), (121, 1.0), (180, 1.0)]);
        assert_eq!(
            read(&uneven, T, WindowAggregate::Avg, 3, 180),
            Some((1.0, true))
        );
    }

    #[test]
    fn partial_window_proves_only_what_gaps_cannot_undo() {
        // A single measurement: the rest of the period is unknown.
        let temperature = filled(T, [(0, 5.0)]);
        let rain = filled(RAIN, [(0, 5.0)]);
        let proves = |aggregate, direction, active| {
            let (w, metric) = match aggregate {
                WindowAggregate::Sum => (&rain, RAIN),
                _ => (&temperature, T),
            };
            let reading = w.read(metric, window(aggregate, 6), at(0));
            reading.expect("has data").proves(direction, active)
        };
        for aggregate in WindowAggregate::ALL {
            // The side on which a gap only adds certainty: "below" for the minimum, "above" for the
            // others; a mean can be shifted either way by a gap.
            let (above, below) = match aggregate {
                WindowAggregate::Avg => (false, false),
                WindowAggregate::Min => (false, true),
                _ => (true, false),
            };
            let name = aggregate.name();
            assert_eq!(proves(aggregate, Direction::Above, true), above, "{name}");
            assert_eq!(proves(aggregate, Direction::Below, true), below, "{name}");
            let other_way = aggregate != WindowAggregate::Avg;
            assert_eq!(
                proves(aggregate, Direction::Above, false),
                other_way && !above,
                "{name}"
            );
            assert_eq!(
                proves(aggregate, Direction::Below, false),
                other_way && !below,
                "{name}"
            );
        }
    }

    #[test]
    fn late_and_corrected_measurements_take_their_place() {
        let in_order = filled(T, (0..=180).map(|m| (m, (m % 7) as f32)));
        let mut points: Vec<_> = (0..=180).map(|m| (m, (m % 7) as f32)).collect();
        points.reverse();
        // First a wrong value, then a correction.
        let mut w = filled(T, [(90, 50.0)]);
        for (minute, value) in points {
            w.insert(T, at(minute), value);
        }
        for aggregate in [WindowAggregate::Max, WindowAggregate::Avg] {
            assert_eq!(
                read(&w, T, aggregate, 3, 180),
                read(&in_order, T, aggregate, 3, 180)
            );
        }
    }

    #[test]
    fn measurements_older_than_the_buffer_are_forgotten() {
        let lap = CAPACITY as i64;
        let mut w = filled(T, (0..lap).map(|m| (m, 10.0)));
        // The station was silent longer than the buffer remembers: old values must not pass for new
        // ones.
        w.insert(T, at(2 * lap), 1.0);
        let read = |w: &StationWindows, minute| read(w, T, WindowAggregate::Max, 24, minute);
        assert_eq!(read(&w, 2 * lap), Some((1.0, false)));
        // It was silent for less: the rest of the past measurements is still in the window.
        w.insert(T, at(2 * lap + 100), 2.0);
        assert_eq!(read(&w, 2 * lap + 100), Some((2.0, false)));
        // Older than the buffer: it is not written and does no harm.
        w.insert(T, at(lap), 99.0);
        assert_eq!(read(&w, 2 * lap + 100), Some((2.0, false)));
    }

    #[test]
    fn older_measurement_does_not_see_newer_ones() {
        let w = filled(T, (0..CAPACITY as i64 + 30).map(|m| (m, m as f32)));
        let newest = CAPACITY as i64 + 29;
        let max = |minute| read(&w, T, WindowAggregate::Max, 24, minute);
        assert_eq!(max(newest), Some((newest as f32, true)));
        assert_eq!(max(newest - 30), Some((newest as f32 - 30.0, true)));
        // The ring has already overwritten the start of such a window: the window is incomplete
        // rather than filled with foreign values.
        let min = read(&w, T, WindowAggregate::Min, 24, 300);
        assert_eq!(min, Some((30.0, false)));
        assert_eq!(max(29), None);
    }

    #[test]
    fn f32_noise_does_not_cross_the_threshold() {
        // The difference of these two `f32` values is 3.2000122.
        let pressure = filled(T, [(0, 1013.3), (60, 1010.1)]);
        let drop = read(&pressure, T, WindowAggregate::Drop, 1, 60);
        assert_eq!(drop, Some((3.2, true)));
        let rain = filled(RAIN, (1..=6).map(|h| (h * 60, 0.1)));
        let sum = read(&rain, RAIN, WindowAggregate::Sum, 6, 360);
        assert_eq!(sum, Some((0.6, true)));
    }

    #[test]
    fn series_are_given_from_old_to_new() {
        let station = StationId::new("msc", "a");
        let mut windows = Windows::default();
        for (minute, value) in [(3, 3.0), (1, 1.0), (70, 7.0)] {
            let metrics = Metrics {
                temperature: Some(value),
                ..Metrics::default()
            };
            windows.insert(&station, at(minute) + TimeDelta::seconds(20), &metrics);
        }
        let mut found = Vec::new();
        windows.for_each_series(|id, metric, values| {
            found.push((id.clone(), metric, values.to_vec()));
        });
        let values = vec![(at(1), 1.0), (at(3), 3.0), (at(70), 7.0)];
        assert_eq!(found, [(station, Metric::Temperature, values)]);
    }

    #[test]
    fn wind_direction_has_no_window() {
        let w = filled(Metric::WindDirection, [(0, 359.0)]);
        let max = read(&w, Metric::WindDirection, WindowAggregate::Max, 1, 0);
        assert_eq!(max, None);
    }
}
