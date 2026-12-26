//! How often a metric arrives at a station: this decides what "confirmed" means and what "went
//! silent" means.
//!
//! A mean per metric is useless here: at half of the stations temperature comes every minute, at
//! the other half once an hour. So the interval is estimated per (station, metric) pair as the
//! median of the recent gaps: one long gap (the station was silent, weatherd was stopped) does not
//! shift it, unlike a mean. The station monitor estimates the frequency of a whole station in the
//! same way, from the measurements of any metric.

use chrono::{DateTime, TimeDelta, Utc};

/// How many recent gaps to remember. Odd, so that the median is an exact value.
const GAPS: usize = 7;
/// With fewer gaps than this the interval is considered unknown.
const MIN_GAPS: usize = 3;
/// How many recent measurements to read from the database to restore the whole estimate.
pub const RECENT_MEASUREMENTS: usize = GAPS + 1;

/// What to assume while the interval is unknown: the rarest of the usual ones, once an hour.
const ASSUMED_INTERVAL: TimeDelta = TimeDelta::hours(1);
/// A gap shorter than this is not a gap even for a one-minute station: reports are minutes late.
const MIN_MAX_GAP: TimeDelta = TimeDelta::minutes(10);
/// Gaps up to this long are normal jitter for a frequent station, even if the median is smaller.
const STEADY_GAP: TimeDelta = TimeDelta::minutes(5);

#[derive(Debug, Clone, Copy, Default)]
pub struct Cadence {
    last: Option<DateTime<Utc>>,
    /// Recent gaps, seconds; a circular buffer.
    gaps: [u32; GAPS],
    len: usize,
    next: usize,
}

impl Cadence {
    /// Takes a measurement into account. One that is not newer than the last is ignored.
    pub fn observe(&mut self, at: DateTime<Utc>) {
        if let Some(last) = self.last {
            if at <= last {
                return;
            }
            self.gaps[self.next] = u32::try_from((at - last).num_seconds()).unwrap_or(u32::MAX);
            self.next = (self.next + 1) % GAPS;
            self.len = (self.len + 1).min(GAPS);
        }
        self.last = Some(at);
    }

    /// Time of the last measurement.
    pub fn last(&self) -> Option<DateTime<Utc>> {
        self.last
    }

    /// Usual interval between measurements; `None`: not enough data yet.
    pub fn interval(&self) -> Option<TimeDelta> {
        if self.len < MIN_GAPS {
            return None;
        }
        let mut gaps = self.gaps;
        let gaps = &mut gaps[..self.len];
        gaps.sort_unstable();
        // For an even count, the smaller of the two middle ones: it is better to err towards
        // "arrives often", then the rule waits for a confirmation.
        Some(TimeDelta::seconds(i64::from(gaps[(self.len - 1) / 2])))
    }

    /// A longer interval is a gap: the measurements on its edges do not confirm each other.
    pub fn max_gap(&self) -> TimeDelta {
        longest_pause(self.interval().unwrap_or(ASSUMED_INTERVAL)).max(MIN_MAX_GAP)
    }

    /// Whether the time from the measurement at `last` to `now` is longer than the station is
    /// usually silent. `delay` is how long a measurement usually takes to reach us
    /// ([`Source::max_delay`]).
    ///
    /// [`Source::max_delay`]: crate::Source::max_delay
    pub fn is_stale(&self, last: DateTime<Utc>, now: DateTime<Utc>, delay: TimeDelta) -> bool {
        let silence = now - last - delay;
        // The first check is cheap, and for a healthy station it is enough: this is asked for every
        // metric of every station.
        silence > MIN_MAX_GAP && silence > self.max_silence()
    }

    /// Whether all recent gaps are short: the measurements arrive regularly, and the usual interval
    /// tells when to expect the next one. Not while there are too few gaps.
    pub fn is_steady(&self) -> bool {
        if self.len < GAPS {
            return false;
        }
        let Some(interval) = self.interval() else {
            return false;
        };
        let limit = longest_pause(interval).max(STEADY_GAP);
        self.gaps
            .iter()
            .all(|&gap| TimeDelta::seconds(i64::from(gap)) <= limit)
    }

    /// How long a station may be silent before its data counts as stale, without the delivery time.
    /// The median cannot be trusted here: in bad weather an hourly station sends special reports
    /// minutes apart, the median drops, and the silence until the next scheduled report would look
    /// like a failure. So a station counts as frequent only if **all** recent gaps are short
    /// ([`Cadence::is_steady`]); otherwise we wait as for an hourly one.
    fn max_silence(&self) -> TimeDelta {
        if self.is_steady() {
            self.max_gap()
        } else {
            self.max_gap().max(longest_pause(ASSUMED_INTERVAL))
        }
    }
}

/// The longest normal pause between measurements that usually come once per `interval`. 2.5
/// intervals: one lost report is not a gap yet, two are.
fn longest_pause(interval: TimeDelta) -> TimeDelta {
    interval * 5 / 2
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The estimate after measurements at these minutes.
    fn cadence(minutes: &[i64]) -> Cadence {
        let mut c = Cadence::default();
        for &m in minutes {
            c.observe(DateTime::UNIX_EPOCH + TimeDelta::minutes(m));
        }
        c
    }

    #[test]
    fn interval_is_unknown_until_three_gaps() {
        assert_eq!(cadence(&[0, 1, 2]).interval(), None);
        assert_eq!(
            cadence(&[0, 1, 2, 3]).interval(),
            Some(TimeDelta::minutes(1))
        );
        // While unknown, the same as for an hourly station.
        assert_eq!(cadence(&[]).max_gap(), TimeDelta::minutes(150));
    }

    #[test]
    fn one_long_gap_does_not_change_the_interval() {
        let c = cadence(&[0, 1, 2, 3, 183, 184]);
        assert_eq!(c.interval(), Some(TimeDelta::minutes(1)));
        assert_eq!(c.max_gap(), TimeDelta::minutes(10));
    }

    #[test]
    fn interval_follows_the_last_gaps_only() {
        // The station switched from one-minute to hourly reports: the old gaps are pushed out.
        let mut minutes: Vec<i64> = (0..10).collect();
        minutes.extend((1..=4).map(|h| 9 + h * 60));
        assert_eq!(cadence(&minutes).interval(), Some(TimeDelta::hours(1)));
        assert_eq!(cadence(&minutes).max_gap(), TimeDelta::minutes(150));
    }

    #[test]
    fn even_number_of_gaps_takes_the_shorter_middle() {
        assert_eq!(
            cadence(&[0, 1, 2, 62, 122]).interval(),
            Some(TimeDelta::minutes(1))
        );
    }

    #[test]
    fn only_a_steadily_frequent_station_is_stale_soon() {
        let at = |m: i64| DateTime::UNIX_EPOCH + TimeDelta::minutes(m);
        for (minutes, limit) in [
            (&[0, 1, 2, 3, 4, 5, 6, 7][..], 20),    // one-minute: 10 + 10
            (&[0, 1, 2, 7, 8, 9, 10, 11], 20),      // with a usual 5-minute hiccup
            (&[0, 60, 120, 180], 160),              // hourly: 150 + 10
            (&[0, 180, 360, 540], 460),             // every three hours: 450 + 10
            (&[0, 1, 2, 3, 4, 5, 6], 160),          // short history: as hourly
            (&[0, 10, 20, 30, 40, 50, 60, 70], 35), // every 10 minutes: 25 + 10
            // An hourly station that sends special reports: the median is 2 minutes, but the next
            // scheduled report is an hour away.
            (&[0, 8, 10, 11, 13, 14, 16, 24], 160),
        ] {
            let c = cadence(minutes);
            let last = minutes[minutes.len() - 1];
            let stale = |now, delay| c.is_stale(at(last), now, TimeDelta::minutes(delay));
            assert!(!stale(at(last + limit), 10), "{minutes:?}");
            assert!(
                stale(at(last + limit) + TimeDelta::seconds(1), 10),
                "{minutes:?}"
            );
            // A source that publishes an hour later is waited for exactly an hour longer.
            let later = at(last + limit + 60);
            assert!(!stale(later, 70), "{minutes:?}");
            assert!(stale(later + TimeDelta::seconds(1), 70), "{minutes:?}");
        }
    }

    #[test]
    fn stale_and_repeated_measurements_are_ignored() {
        assert_eq!(
            cadence(&[0, 60, 30, 60, 120, 180]).interval(),
            Some(TimeDelta::hours(1))
        );
    }
}
