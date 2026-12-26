//! Which periods are not collected yet. Pure structures without clocks and network: what to catch
//! up on and in which order is tested without a provider.

use chrono::{DateTime, TimeDelta, Utc};

/// The period `[from, to)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
}

impl Span {
    /// `None`: the period is empty.
    pub fn new(from: DateTime<Utc>, to: DateTime<Utc>) -> Option<Self> {
        (from < to).then_some(Self { from, to })
    }

    pub fn duration(&self) -> TimeDelta {
        self.to - self.from
    }
}

/// What is already in the database: where to resume collecting after a restart.
#[derive(Debug, Clone, PartialEq)]
pub struct Covered {
    /// Since when we looked: nothing older is caught up.
    pub since: DateTime<Utc>,
    /// Minutes with observations of the source, ascending.
    pub minutes: Vec<DateTime<Utc>>,
    /// The last observation of the source before `since`, if any: tells long downtime from the
    /// first run.
    pub earlier: Option<DateTime<Utc>>,
}

impl Covered {
    /// The last minute with data. `None`: there is nothing for the whole period.
    pub fn last(&self) -> Option<DateTime<Utc>> {
        self.minutes.last().copied()
    }

    /// Since when there is no data: the last minute with data or, if the downtime is longer than
    /// the catch-up depth, its start (`since`; there is data only before it). `None`: the first
    /// run.
    pub fn missing_from(&self) -> Option<DateTime<Utc>> {
        self.last()
            .or_else(|| self.earlier.is_some().then_some(self.since))
    }

    /// The last data collected: the last minute with data or, if the downtime is longer than the
    /// catch-up depth, the last observation before it. `None`: the first run.
    pub fn last_data(&self) -> Option<DateTime<Utc>> {
        self.last().or(self.earlier)
    }

    /// Gaps before the last minute with data: intervals between neighbouring minutes that are
    /// longer than `step` (how often the source sends something new).
    ///
    /// Each begins `overlap` earlier: reports are published with a delay, and the last minutes
    /// before the shutdown were not collected completely.
    pub(crate) fn holes(&self, step: TimeDelta, overlap: TimeDelta) -> Holes {
        let mut holes = Holes::default();
        let mut before: Option<DateTime<Utc>> = None;
        for &minute in &self.minutes {
            let from = match before {
                // Before the first minute there was no data at all: nothing could be late.
                None => Some(self.since),
                Some(last) => (minute - last > step).then_some(last - overlap),
            };
            if let Some(hole) = from.and_then(|from| Span::new(from, minute)) {
                holes.add(hole);
            }
            before = Some(minute);
        }
        holes
    }
}

/// Periods without data: ascending, they neither overlap nor touch.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Holes(Vec<Span>);

impl Holes {
    /// Adds a period, merging it with those it touches.
    pub fn add(&mut self, mut span: Span) {
        self.0.retain(|s| {
            let apart = s.to < span.from || span.to < s.from;
            if !apart {
                span.from = span.from.min(s.from);
                span.to = span.to.max(s.to);
            }
            apart
        });
        let at = self.0.partition_point(|s| s.from < span.from);
        self.0.insert(at, span);
    }

    /// The newest piece not longer than `max`: the recent past is needed more than that of a week
    /// ago.
    pub fn newest(&self, max: TimeDelta) -> Option<Span> {
        let last = self.0.last()?;
        Span::new(last.from.max(last.to - max), last.to)
    }

    /// Removes the `span` returned by [`Holes::newest`]: its data has been received.
    pub fn shrink(&mut self, span: Span) {
        if let Some(last) = self.0.last_mut() {
            last.to = last.to.min(span.from);
            if last.from >= last.to {
                self.0.pop();
            }
        }
    }

    /// Forgets everything older than `oldest`.
    pub fn forget_before(&mut self, oldest: DateTime<Utc>) {
        self.0.retain_mut(|s| {
            s.from = s.from.max(oldest);
            s.from < s.to
        });
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// How much time is left to collect, for the logs.
    pub fn total(&self) -> TimeDelta {
        self.0.iter().map(Span::duration).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(minute: i64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + TimeDelta::days(20_000) + TimeDelta::minutes(minute)
    }

    fn span(from: i64, to: i64) -> Span {
        Span::new(at(from), at(to)).expect("not empty")
    }

    fn minutes(n: i64) -> TimeDelta {
        TimeDelta::minutes(n)
    }

    fn holes(covered: &[i64], step: i64) -> Vec<Span> {
        let covered = Covered {
            since: at(0),
            minutes: covered.iter().map(|&m| at(m)).collect(),
            earlier: None,
        };
        covered.holes(minutes(step), minutes(10)).0
    }

    #[test]
    fn hole_starts_before_the_last_minute_with_data() {
        // Data up to minute 20 and from minute 50: reports for 10–20 may not have been published in
        // time.
        let covered: Vec<i64> = (0..=20).chain(50..60).collect();
        assert_eq!(holes(&covered, 1), [span(10, 50)]);
    }

    #[test]
    fn time_before_the_first_minute_is_a_hole() {
        assert_eq!(holes(&[30, 31, 32], 1), [span(0, 30)]);
        assert_eq!(holes(&[0, 1, 2], 1), []);
        assert_eq!(holes(&[], 1), []);
    }

    #[test]
    fn pauses_between_reports_are_not_holes() {
        // A source that is updated every 10 minutes.
        assert_eq!(holes(&[0, 10, 20, 30], 10), []);
        assert_eq!(holes(&[0, 10, 30], 10), [span(0, 30)]);
        // And once an hour.
        assert_eq!(holes(&[0, 60, 120], 60), []);
        assert_eq!(holes(&[0, 60, 180], 60), [span(50, 180)]);
    }

    #[test]
    fn close_holes_are_merged() {
        // The second gap with its margin back covers a short stretch with data.
        assert_eq!(holes(&[0, 30, 31, 60], 1), [span(-10, 60)]);
    }

    #[test]
    fn added_spans_are_sorted_and_merged() {
        let mut h = Holes::default();
        h.add(span(50, 60));
        h.add(span(0, 10));
        h.add(span(20, 30));
        assert_eq!(h.0, [span(0, 10), span(20, 30), span(50, 60)]);
        assert_eq!(h.total(), minutes(30));
        // Touches the first one, overlaps the second.
        h.add(span(10, 25));
        assert_eq!(h.0, [span(0, 30), span(50, 60)]);
        h.add(span(-5, 100));
        assert_eq!(h.0, [span(-5, 100)]);
    }

    #[test]
    fn too_old_parts_are_forgotten() {
        let mut h = Holes::default();
        h.add(span(0, 10));
        h.add(span(20, 30));
        h.forget_before(at(25));
        assert_eq!(h.0, [span(25, 30)]);
    }

    #[test]
    fn newest_pieces_go_first() {
        let mut h = Holes::default();
        h.add(span(0, 10));
        h.add(span(20, 50));
        let mut taken = Vec::new();
        while let Some(piece) = h.newest(minutes(20)) {
            taken.push(piece);
            h.shrink(piece);
        }
        assert_eq!(taken, [span(30, 50), span(20, 30), span(0, 10)]);
        assert!(h.is_empty());
    }
}
