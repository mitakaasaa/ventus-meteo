//! State of stations and sources: outages and data delay. Computed by `ventus-monitor`; rules and
//! events are not affected.

use chrono::{DateTime, TimeDelta, Utc};
use uuid::Uuid;

use crate::metric::Metric;
use crate::observation::Source;
use crate::station::StationId;

/// Who was silent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutageScope {
    /// A single station while its source was working.
    Station(StationId),
    /// A whole source: one record instead of one for each of its stations.
    Source(Source),
    /// Ourselves: weatherd was stopped, the machine was asleep or the network was down.
    Weatherd,
}

impl OutageScope {
    /// Whose outage it is: for a station, its source; for weatherd, no one's.
    pub fn source(&self) -> Option<Source> {
        match self {
            Self::Station(id) => Source::of_station(id),
            Self::Source(source) => Some(*source),
            Self::Weatherd => None,
        }
    }

    pub fn station(&self) -> Option<&StationId> {
        match self {
            Self::Station(id) => Some(id),
            Self::Source(_) | Self::Weatherd => None,
        }
    }

    /// Name of the cause in the database.
    pub fn cause(&self) -> &'static str {
        match self {
            Self::Station(_) => "station",
            Self::Source(_) => "source",
            Self::Weatherd => "weatherd",
        }
    }
}

/// An outage: how long there was no data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outage {
    /// UUIDv7: writing the same outage again updates the same row.
    pub id: Uuid,
    pub scope: OutageScope,
    /// Last measurement before the silence; for weatherd, when data last reached us; for a source
    /// that went silent while we were not listening, when we started listening again.
    pub started_at: DateTime<Utc>,
    /// `None`: still going on.
    pub end: Option<OutageEnd>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutageEnd {
    /// When data came again (the time it was received, not measured).
    pub at: DateTime<Utc>,
    /// The data continued from the same point: it was late, not lost. `None`: unknown; for weatherd
    /// always, because only catching up shows what the source's archive still has.
    pub late: Option<bool>,
}

/// What is wrong with the sensor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FaultKind {
    /// The metric used to arrive regularly and now does not, although the others do.
    Silent,
    /// The value has not changed for too long.
    Stuck,
    /// The value jumps away again and again and comes right back.
    Spikes,
    /// Values that almost never occur in weather, several times in a row.
    Implausible,
}

impl FaultKind {
    pub const ALL: [Self; 4] = [Self::Silent, Self::Stuck, Self::Spikes, Self::Implausible];

    /// Name in the database.
    pub fn name(self) -> &'static str {
        match self {
            Self::Silent => "silent",
            Self::Stuck => "stuck",
            Self::Spikes => "spikes",
            Self::Implausible => "implausible",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.name() == name)
    }
}

/// A sensor fault. Times are those of the measurements (`observed_at`).
#[derive(Debug, Clone, PartialEq)]
pub struct SensorFault {
    /// UUIDv7: writing the same fault again updates the same row.
    pub id: Uuid,
    pub station: StationId,
    pub metric: Metric,
    pub kind: FaultKind,
    /// The first of the measurements that reveal it; for a metric that disappeared, the last one
    /// before that.
    pub started_at: DateTime<Utc>,
    /// The first normal measurement; for spikes, the last of them; `None`: still going on.
    pub ended_at: Option<DateTime<Utc>>,
    /// The value it was noticed on; `None` for a metric that disappeared.
    pub value: Option<f32>,
}

/// Upper bounds of the delay buckets, minutes; anything longer goes into a separate bucket. Denser
/// where the delay of most sources lies.
pub const DELAY_BOUNDS_MIN: [i64; 11] = [1, 2, 3, 5, 10, 15, 20, 30, 45, 60, 120];

/// Number of buckets: one per bound plus "longer".
pub const DELAY_BUCKETS: usize = DELAY_BOUNDS_MIN.len() + 1;

/// Delays sorted into buckets. Unlike p95, buckets can be added up over any period and any number
/// of stations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DelayCounts(pub [u32; DELAY_BUCKETS]);

impl DelayCounts {
    pub fn add(&mut self, delay: TimeDelta) {
        let bucket = DELAY_BOUNDS_MIN
            .iter()
            .position(|&m| delay <= TimeDelta::minutes(m))
            .unwrap_or(DELAY_BUCKETS - 1);
        self.0[bucket] = self.0[bucket].saturating_add(1);
    }

    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|&n| n == 0)
    }

    pub fn total(&self) -> u64 {
        self.0.iter().copied().map(u64::from).sum()
    }
}

/// Delays over a period: by bucket and the longest one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Delays {
    pub counts: DelayCounts,
    pub max: TimeDelta,
}

impl Delays {
    pub fn add(&mut self, delay: TimeDelta) {
        self.counts.add(delay);
        self.max = self.max.max(delay);
    }

    pub fn merge(&mut self, other: &Self) {
        for (sum, n) in self.counts.0.iter_mut().zip(other.counts.0) {
            *sum = sum.saturating_add(n);
        }
        self.max = self.max.max(other.max);
    }

    /// The delay within which `percent` percent of the measurements arrived: the upper bound of the
    /// bucket that holds this measurement, the buckets tell no more. `None`: no measurements.
    pub fn quantile(&self, percent: u64) -> Option<TimeDelta> {
        let rank = (self.counts.total() * percent).div_ceil(100).max(1);
        let mut seen = 0;
        let bucket = self.counts.0.iter().position(|&n| {
            seen += u64::from(n);
            seen >= rank
        })?;
        // Beyond the last bound only the longest delay is known.
        let bound = DELAY_BOUNDS_MIN.get(bucket);
        Some(bound.map_or(self.max, |&m| TimeDelta::minutes(m).min(self.max)))
    }
}

/// How a station is doing now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StationStatus {
    /// Data is arriving.
    Ok,
    /// Data is arriving, but some of the metrics the station used to send are gone.
    Partial,
    /// Data is arriving, but the values of some metrics cannot be trusted.
    Suspect,
    /// The station is silent although its source is working.
    Silent,
    /// The whole source is down: nothing is known about the station itself.
    SourceDown,
    /// There is no fresh data and the reason is unknown: the station has never sent anything,
    /// weatherd has just started, or it is too early to call it an outage.
    Unknown,
}

impl StationStatus {
    pub const ALL: [Self; 6] = [
        Self::Ok,
        Self::Partial,
        Self::Suspect,
        Self::Silent,
        Self::SourceDown,
        Self::Unknown,
    ];
}

/// What is known about a station for an hour in which data arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HourlyHealth {
    pub station: StationId,
    /// Start of the hour, by the time of receipt: once the hour is over, the record is final.
    pub hour: DateTime<Utc>,
    /// Usual interval between measurements; `None`: too few measurements yet.
    pub interval: Option<TimeDelta>,
    /// The intervals are regular ([`Cadence::is_steady`]).
    ///
    /// [`Cadence::is_steady`]: crate::Cadence::is_steady
    pub steady: bool,
    pub delays: DelayCounts,
    pub max_delay: TimeDelta,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delay_goes_to_the_first_bucket_that_holds_it() {
        let bucket = |seconds| {
            let mut counts = DelayCounts::default();
            counts.add(TimeDelta::seconds(seconds));
            counts.0.iter().position(|&n| n == 1)
        };
        assert_eq!(bucket(0), Some(0));
        assert_eq!(bucket(60), Some(0), "the bound belongs to its bucket");
        assert_eq!(bucket(61), Some(1));
        assert_eq!(bucket(120 * 60), Some(10));
        assert_eq!(bucket(120 * 60 + 1), Some(11));
        assert_eq!(bucket(1_000_000), Some(11));
    }
}
