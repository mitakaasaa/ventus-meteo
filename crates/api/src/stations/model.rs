//! Format of the module's responses. Separate from the domain types: internals can be changed
//! without breaking consumers. A change of these structs is a change of the public contract.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;
use ventus_core::{
    Attribution as Terms, Delays, FaultKind as Kind, Outage, OutageScope, SensorFault,
    StationStatus as Status,
};
use ventus_monitor::{
    MetricHealth, OpenFault, OpenOutage, SourceHealth, SourceStatus as Feed, StationHealth,
};
use ventus_storage::{HealthPoint, Resolution};

/// How a station is doing now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum StationStatus {
    /// Data is arriving.
    Ok,
    /// Data is arriving, but some of the metrics the station used to send are gone: `silent` in
    /// `faults`.
    Partial,
    /// Data is arriving, but the values of some metrics cannot be trusted: which and why is in
    /// `faults`.
    Suspect,
    /// The station is silent although its source is working.
    Silent,
    /// The whole source is down: nothing is known about the station itself.
    SourceDown,
    /// There is no fresh data and the reason is unknown: the station has never sent anything, the
    /// service has just started and is catching up (`catching_up` in `/v1/sources`), or it is too
    /// early to call the silence an outage.
    Unknown,
}

impl From<Status> for StationStatus {
    fn from(status: Status) -> Self {
        match status {
            Status::Ok => Self::Ok,
            Status::Partial => Self::Partial,
            Status::Suspect => Self::Suspect,
            Status::Silent => Self::Silent,
            Status::SourceDown => Self::SourceDown,
            Status::Unknown => Self::Unknown,
        }
    }
}

impl From<StationStatus> for Status {
    fn from(status: StationStatus) -> Self {
        match status {
            StationStatus::Ok => Self::Ok,
            StationStatus::Partial => Self::Partial,
            StationStatus::Suspect => Self::Suspect,
            StationStatus::Silent => Self::Silent,
            StationStatus::SourceDown => Self::SourceDown,
            StationStatus::Unknown => Self::Unknown,
        }
    }
}

/// What is wrong with the sensor. The service does not drop suspicious values: they are in the
/// responses and in MQTT, and rules fire on them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum FaultKind {
    /// The metric used to arrive regularly and now does not, although the others do. Wind direction
    /// without speed does not get here (in light variable wind there is none), nor does visibility
    /// at `dwd-synop` and `metar` (a person often observes it).
    Silent,
    /// The value has not changed for a day (humidity: 36 hours, `metar` and `ipma`: 72). Not
    /// judged: humidity of 95 % and above, wind of 0 m/s, direction in wind below 2 m/s,
    /// visibility, precipitation.
    Stuck,
    /// At least three times in a day the value jumped away and came right back.
    Spikes,
    /// Wind of 45 m/s or more three measurements in a row. Once in a while this is a real
    /// hurricane.
    Implausible,
}

impl From<Kind> for FaultKind {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Silent => Self::Silent,
            Kind::Stuck => Self::Stuck,
            Kind::Spikes => Self::Spikes,
            Kind::Implausible => Self::Implausible,
        }
    }
}

/// An ongoing sensor fault.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct CurrentFault {
    /// The metric, named as in `/v1/current`.
    #[schema(example = "wind_speed")]
    pub metric: &'static str,
    pub kind: FaultKind,
    /// Since which measurement (UTC); for a metric that disappeared, its last measurement.
    pub started_at: DateTime<Utc>,
    /// The value it was noticed on; `null` for a metric that disappeared.
    pub value: Option<f32>,
}

impl From<OpenFault> for CurrentFault {
    fn from(f: OpenFault) -> Self {
        Self {
            metric: f.metric.name(),
            kind: f.kind.into(),
            started_at: f.started_at,
            value: f.value,
        }
    }
}

/// Who was silent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OutageCause {
    /// The station itself: other stations of the source were sending data.
    Station,
    /// The whole source.
    Source,
    /// This service: it was stopped or had no network.
    Weatherd,
}

impl From<&OutageScope> for OutageCause {
    fn from(scope: &OutageScope) -> Self {
        match scope {
            OutageScope::Station(_) => Self::Station,
            OutageScope::Source(_) => Self::Source,
            OutageScope::Weatherd => Self::Weatherd,
        }
    }
}

/// An ongoing outage.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct CurrentOutage {
    pub cause: OutageCause,
    /// Time of the last measurement before the silence; for a source that went silent while the
    /// service was not running, since when this is known.
    pub started_at: DateTime<Utc>,
}

impl From<OpenOutage> for CurrentOutage {
    fn from(outage: OpenOutage) -> Self {
        Self {
            cause: (&outage.scope).into(),
            started_at: outage.started_at,
        }
    }
}

/// A station in the overview: description and current state.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct StationSummary {
    /// Station identifier, for example `msc-1096453`.
    pub station: String,
    /// Station name.
    pub name: String,
    /// Data source, for example `msc-swob`.
    pub source: String,
    /// Latitude, degrees (WGS84).
    pub lat: f64,
    /// Longitude, degrees (WGS84).
    pub lon: f64,
    /// Height of the station above sea level, m.
    pub elevation: Option<f32>,
    pub status: StationStatus,
    /// Time of the last measurement (UTC).
    pub last_observed_at: Option<DateTime<Utc>>,
    /// Usual interval between measurements, seconds (median of the last seven); `null`: too few
    /// measurements yet.
    pub interval_secs: Option<i64>,
    /// The intervals are regular: `interval_secs` tells when to expect the next measurement.
    /// `false`: the station sends data irregularly or there are too few measurements yet.
    pub steady: bool,
    /// Delay of the last measurement, seconds: from the time of the measurement until the service
    /// received it. `null`: not measured since the service started.
    pub delay_secs: Option<i64>,
    /// Ongoing sensor faults, by start time.
    pub faults: Vec<CurrentFault>,
    /// The ongoing outage; `null`: there is none.
    pub outage: Option<CurrentOutage>,
}

impl From<StationHealth> for StationSummary {
    fn from(s: StationHealth) -> Self {
        Self {
            station: s.info.id.to_string(),
            name: s.info.name,
            source: s.info.source.to_string(),
            lat: s.info.lat,
            lon: s.info.lon,
            elevation: s.info.elevation,
            status: s.status.into(),
            last_observed_at: s.last_observed_at,
            interval_secs: s.interval.map(|i| i.num_seconds()),
            steady: s.steady,
            delay_secs: s.last_delay.map(|d| d.num_seconds()),
            faults: s.faults.into_iter().map(CurrentFault::from).collect(),
            outage: s.outage.map(CurrentOutage::from),
        }
    }
}

/// A page of the station overview.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct StationList {
    /// Stations, sorted by `station`.
    pub data: Vec<StationSummary>,
    /// Cursor for the next page: pass it as `after`. On an empty page the cursor equals the `after`
    /// that was passed; `null` if `after` was not given and there are no matching stations.
    #[schema(example = "msc-1096453")]
    pub next_after: Option<String>,
    /// There are more stations after this page: request the next one with `after = next_after`.
    pub has_more: bool,
}

/// Delays over a period: from the time of a measurement until the service received it. They are
/// accurate to the boundaries of 1, 2, 3, 5, 10, 15, 20, 30, 45, 60 and 120 minutes: half of the
/// measurements came **no later** than `p50_secs`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct DelayStats {
    /// How many measurements are counted: only those that came in time, without the ones caught up
    /// after downtime.
    pub measurements: u64,
    pub p50_secs: i64,
    pub p95_secs: i64,
    pub max_secs: i64,
}

impl DelayStats {
    /// `None`: there are no measurements in the period.
    pub(super) fn new(delays: &Delays) -> Option<Self> {
        Some(Self {
            measurements: delays.counts.total(),
            p50_secs: delays.quantile(50)?.num_seconds(),
            p95_secs: delays.quantile(95)?.num_seconds(),
            max_secs: delays.max.num_seconds(),
        })
    }
}

/// One metric of a station.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct MetricState {
    pub last_observed_at: DateTime<Utc>,
    /// Usual interval between measurements of the metric, seconds; `null`: too few of them yet.
    pub interval_secs: Option<i64>,
}

/// The whole station: the same as in the overview, and details for the last day and week.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct StationDetails {
    #[serde(flatten)]
    pub summary: StationSummary,
    /// ICAO code (airports).
    pub icao: Option<String>,
    /// WMO index.
    pub wmo: Option<String>,
    /// Transport Canada code.
    pub tc: Option<String>,
    /// Metrics the station has sent, named as in `/v1/current`. After a restart of the service,
    /// only those of the last day before it stopped.
    pub metrics: BTreeMap<&'static str, MetricState>,
    /// Delays over the last 24 hours; `null`: there were no measurements. An hour that has just
    /// ended appears here up to a minute late.
    pub delay_24h: Option<DelayStats>,
    /// Share of the measurements received in those expected at the current `interval_secs`, 0–1,
    /// over the day before the last hour that should have arrived by now. Downtime of the service
    /// that was caught up later does not lower it (caught-up data is counted up to an hour late),
    /// while for a station that appeared within this period it is low. `null` for a station with
    /// `steady: false`: how many to expect is unknown.
    pub completeness_24h: Option<f64>,
    /// The same over 7 days.
    pub completeness_7d: Option<f64>,
}

impl StationDetails {
    pub(super) fn new(
        station: StationHealth,
        delays: &Delays,
        completeness: [Option<f64>; 2],
    ) -> Self {
        let aliases = station.info.aliases.clone();
        let state = |m: &MetricHealth| MetricState {
            last_observed_at: m.last_observed_at,
            interval_secs: m.interval.map(|i| i.num_seconds()),
        };
        Self {
            metrics: station
                .metrics
                .iter()
                .map(|m| (m.metric.name(), state(m)))
                .collect(),
            summary: station.into(),
            icao: aliases.icao,
            wmo: aliases.wmo,
            tc: aliases.tc,
            delay_24h: DelayStats::new(delays),
            completeness_24h: completeness[0],
            completeness_7d: completeness[1],
        }
    }
}

/// Interval of the health history.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub enum HealthResolution {
    #[default]
    #[serde(rename = "1h")]
    Hour,
    /// UTC days.
    #[serde(rename = "1d")]
    Day,
}

impl HealthResolution {
    pub(super) fn stored(self) -> Resolution {
        match self {
            Self::Hour => Resolution::Hour,
            Self::Day => Resolution::Day,
        }
    }

    pub(super) fn default_span(self) -> TimeDelta {
        match self {
            Self::Hour => TimeDelta::days(7),
            Self::Day => TimeDelta::days(90),
        }
    }

    /// Hourly delay rows are kept for this long.
    pub(super) fn max_span(self) -> TimeDelta {
        match self {
            Self::Hour => TimeDelta::days(90),
            Self::Day => TimeDelta::days(3660),
        }
    }
}

/// State of a station over an hour or a day.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct StationHealthPoint {
    /// Start of the interval (UTC).
    pub time: DateTime<Utc>,
    /// How many measurements were made in the interval, including those that came later.
    pub samples: i64,
    /// Usual interval between measurements at the end of the interval, seconds.
    pub interval_secs: Option<i32>,
    /// The intervals were regular (for a day, all day long); `null`: unknown.
    pub steady: Option<bool>,
    /// Delays of the measurements **received** in the interval; `null`: they were not measured,
    /// because the station was silent or the service was not running or was catching up.
    pub delay: Option<DelayStats>,
}

impl From<HealthPoint> for StationHealthPoint {
    fn from(p: HealthPoint) -> Self {
        let received = p.received.as_ref();
        Self {
            time: p.bucket,
            samples: p.samples,
            interval_secs: received.and_then(|r| r.interval_secs),
            steady: received.map(|r| r.steady),
            delay: received.and_then(|r| DelayStats::new(&r.delays)),
        }
    }
}

/// Health history of a station.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct StationHealthHistory {
    pub station: String,
    pub resolution: HealthResolution,
    /// Start of the period (inclusive), UTC.
    pub from: DateTime<Utc>,
    /// End of the period (exclusive), UTC.
    pub to: DateTime<Utc>,
    /// By ascending time. An interval for which there is nothing is absent; an unfinished hour has
    /// no delays or incomplete ones.
    pub data: Vec<StationHealthPoint>,
}

/// How an outage ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OutageOutcome {
    /// The data continued from the same point: it was late, not lost.
    Late,
    /// The data continued with a gap.
    Gap,
}

/// An outage because of which the station had no data.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct OutageItem {
    pub id: Uuid,
    pub cause: OutageCause,
    /// Time of the last measurement before the silence; for `weatherd`, when data last came.
    pub started_at: DateTime<Utc>,
    /// When data came again; `null`: the outage is still going on.
    pub ended_at: Option<DateTime<Utc>>,
    /// `null`: the outage is still going on, or it is unknown (always for `weatherd`: it catches up
    /// on what was missed later if the source has an archive).
    pub outcome: Option<OutageOutcome>,
}

impl From<Outage> for OutageItem {
    fn from(o: Outage) -> Self {
        Self {
            id: o.id,
            cause: (&o.scope).into(),
            started_at: o.started_at,
            ended_at: o.end.map(|e| e.at),
            outcome: o.end.and_then(|e| e.late).map(|late| {
                if late {
                    OutageOutcome::Late
                } else {
                    OutageOutcome::Gap
                }
            }),
        }
    }
}

/// Outages of a station.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct OutageList {
    pub station: String,
    /// Start of the period (inclusive), UTC.
    pub from: DateTime<Utc>,
    /// End of the period (exclusive), UTC.
    pub to: DateTime<Utc>,
    /// `true`: there are more outages than the limit, the newest are returned: narrow the period.
    pub truncated: bool,
    /// Outages that were going on for at least a part of the period, newest first.
    pub data: Vec<OutageItem>,
}

/// A sensor fault.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct FaultItem {
    pub id: Uuid,
    /// The metric, named as in `/v1/current`.
    #[schema(example = "wind_speed")]
    pub metric: &'static str,
    pub kind: FaultKind,
    /// Since which measurement (UTC); for a metric that disappeared, its last measurement.
    pub started_at: DateTime<Utc>,
    /// The first normal measurement, for `spikes` the last spike; `null`: still going on.
    pub ended_at: Option<DateTime<Utc>>,
    /// The value it was noticed on; `null` for a metric that disappeared.
    pub value: Option<f32>,
}

impl From<SensorFault> for FaultItem {
    fn from(f: SensorFault) -> Self {
        Self {
            id: f.id,
            metric: f.metric.name(),
            kind: f.kind.into(),
            started_at: f.started_at,
            ended_at: f.ended_at,
            value: f.value,
        }
    }
}

/// Sensor faults of a station.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct FaultList {
    pub station: String,
    /// Start of the period (inclusive), UTC.
    pub from: DateTime<Utc>,
    /// End of the period (exclusive), UTC.
    pub to: DateTime<Utc>,
    /// `true`: there are more faults than the limit, the newest are returned: narrow the period.
    pub truncated: bool,
    /// Faults that were going on for at least a part of the period, newest first.
    pub data: Vec<FaultItem>,
}

/// State of a source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SourceStatus {
    /// Data is arriving.
    Ok,
    /// The source is down: almost none of its stations have fresh data.
    Down,
    /// There is no fresh data, but it does not count as an outage yet: the service has just
    /// started, or it is too early.
    Unknown,
}

/// How many stations of the source are in each state.
#[derive(Debug, Clone, Default, PartialEq, Serialize, ToSchema)]
pub struct StationCounts {
    pub total: usize,
    pub ok: usize,
    pub partial: usize,
    pub suspect: usize,
    pub silent: usize,
    pub source_down: usize,
    pub unknown: usize,
}

/// A data source.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct SourceItem {
    /// The source, as in the `source` of measurements.
    #[schema(example = "msc-swob")]
    pub source: String,
    pub status: SourceStatus,
    pub stations: StationCounts,
    pub newest_observed_at: Option<DateTime<Utc>>,
    /// When data last came from the source; `null`: not since the service started.
    pub received_at: Option<DateTime<Utc>>,
    /// Missed data is being caught up: events and history lag behind.
    pub catching_up: bool,
    /// Delays of all its stations over the current and the past hour; `null`: not measured yet.
    pub delay: Option<DelayStats>,
    /// Since when the source has been down; `null`: it is not.
    pub outage_since: Option<DateTime<Utc>>,
    /// Whose data it is and how to credit it; `null` — synthetic data.
    pub attribution: Option<Attribution>,
}

/// Terms of a data source. Show `notice` wherever you show its data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct Attribution {
    /// Who made the measurements or publishes them.
    pub provider: &'static str,
    /// Page of the data or of its terms.
    pub url: &'static str,
    /// Name of the licence, or the terms in short if it has none.
    #[schema(example = "CC BY 4.0")]
    pub license: &'static str,
    /// Text of the licence; `null` — the provider does not publish one.
    pub license_url: Option<&'static str>,
    /// Text to show next to the data.
    #[schema(example = "Source: MeteoSwiss")]
    pub notice: &'static str,
    /// What this service changed in the data: many licences require saying so.
    pub changes: &'static str,
}

impl From<Terms> for Attribution {
    fn from(t: Terms) -> Self {
        Self {
            provider: t.provider,
            url: t.url,
            license: t.license,
            license_url: t.license_url,
            notice: t.notice,
            changes: t.changes,
        }
    }
}

impl From<SourceHealth> for SourceItem {
    fn from(s: SourceHealth) -> Self {
        let mut stations = StationCounts::default();
        for (status, n) in Status::ALL.into_iter().zip(s.stations) {
            let count = match status {
                Status::Ok => &mut stations.ok,
                Status::Partial => &mut stations.partial,
                Status::Suspect => &mut stations.suspect,
                Status::Silent => &mut stations.silent,
                Status::SourceDown => &mut stations.source_down,
                Status::Unknown => &mut stations.unknown,
            };
            *count = n;
            stations.total += n;
        }
        Self {
            source: s.source.to_string(),
            status: match s.status {
                Feed::Ok => SourceStatus::Ok,
                Feed::Down => SourceStatus::Down,
                Feed::Unknown => SourceStatus::Unknown,
            },
            stations,
            newest_observed_at: s.newest_observed_at,
            received_at: s.received_at,
            catching_up: s.catching_up,
            delay: DelayStats::new(&s.delays),
            outage_since: s.outage_since,
            attribution: s.source.attribution().map(Attribution::from),
        }
    }
}

/// Data sources that the service is polling now.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct SourceList {
    pub data: Vec<SourceItem>,
}
