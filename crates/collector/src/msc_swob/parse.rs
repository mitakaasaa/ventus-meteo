//! Parsing of an OGC API `swob-realtime` response and normalization into domain types. No I/O.

use std::collections::HashMap;

use chrono::{DateTime, Duration, Timelike, Utc};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use ventus_core::units::to_si;
use ventus_core::{
    Batch, Metric, Metrics, Observation, Source, StationAliases, StationId, StationInfo,
};

use crate::is_safe_id;

/// The SWOB quality flag `-qa`: 100 = the check was passed. No flag = the quality is unknown (we
/// accept). Everything else (−10 suppressed, −1 missing, 0 error, 10 doubtful, 15 warning, 20
/// inconsistent) is dropped. The number is compared as a whole: 100.7 is not 100.
const QA_PASSED: f64 = 100.0;

/// How far the observation time may be ahead of our clock (clock skew). A record that is further
/// ahead is put off until its time comes ([`Dedup::ingest`]).
const MAX_CLOCK_SKEW_MIN: i64 = 5;

/// One page of the response (a GeoJSON FeatureCollection).
#[derive(Debug)]
pub struct Page {
    pub features: Vec<Feature>,
    /// How many records could not be parsed.
    pub malformed: usize,
    links: Vec<Link>,
}

/// A page before its records are parsed.
#[derive(Deserialize)]
struct RawPage<'a> {
    #[serde(default, borrow)]
    features: Vec<&'a RawValue>,
    #[serde(default)]
    links: Vec<Link>,
}

impl Page {
    /// Link to the next page, if there is one.
    pub fn next_url(&self) -> Option<&str> {
        self.links
            .iter()
            .find(|l| l.rel == "next")
            .map(|l| l.href.as_str())
    }
}

#[derive(Debug, Deserialize)]
struct Link {
    rel: String,
    href: String,
}

#[derive(Debug, Deserialize)]
pub struct Feature {
    /// Name of the SWOB file, for example `2026-12-06-1811-CZEV-AUTO-minute-swob.xml`. Unique for
    /// each report (corrections get a suffix), which makes it the deduplication key.
    pub id: String,
    geometry: Option<Geometry>,
    properties: Props,
}

#[derive(Debug, Deserialize)]
struct Geometry {
    /// `[lon, lat, elevation?]`
    coordinates: Vec<f64>,
}

impl Feature {
    pub(super) fn processed_at(&self) -> Option<DateTime<Utc>> {
        self.properties.processed_date_tm
    }
}

/// Value of a SWOB element: the number itself, the unit and the quality flag.
#[derive(Debug, Default)]
struct Element {
    value: Option<f64>,
    uom: Option<String>,
    qa: Option<f64>,
}

/// Properties of a record. Each SWOB element is the flat fields `name`, `name-uom`, `name-qa`.
#[derive(Debug, Deserialize)]
struct Props {
    #[serde(rename = "msc_id-value", default, deserialize_with = "lenient_string")]
    msc_id: Option<String>,
    #[serde(rename = "stn_nam-value", default, deserialize_with = "lenient_text")]
    name: Option<String>,
    #[serde(rename = "tc_id-value", default, deserialize_with = "lenient_text")]
    tc_id: Option<String>,
    #[serde(
        rename = "icao_stn_id-value",
        default,
        deserialize_with = "lenient_text"
    )]
    icao: Option<String>,
    #[serde(
        rename = "wmo_synop_id-value",
        default,
        deserialize_with = "lenient_text"
    )]
    wmo: Option<String>,
    #[serde(rename = "date_tm-value", default, deserialize_with = "lenient_time")]
    observed_at: Option<DateTime<Utc>>,
    /// When the source processed the report. Requested only for late ones.
    #[serde(default, deserialize_with = "lenient_time")]
    processed_date_tm: Option<DateTime<Utc>>,

    /// The remaining fields: the elements `name`, `name-uom`, `name-qa`. The function [`element`]
    /// assembles them into an [`Element`]: this way the table [`ELEMENTS`] stays the only place
    /// where the needed elements are listed.
    #[serde(flatten)]
    rest: HashMap<String, serde_json::Value>,
}

fn element(raw: &HashMap<String, serde_json::Value>, name: &str) -> Element {
    let value = raw.get(name).and_then(value_as_f64);
    let uom = raw
        .get(&format!("{name}-uom"))
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    let qa = raw.get(&format!("{name}-qa")).and_then(value_as_f64);
    Element { value, uom, qa }
}

/// Which SWOB element gives which metric.
///
/// Wind is the 2-minute mean: both one-minute and hourly reports have it, so the meaning of the
/// metric does not depend on the kind of report (only one-minute ones have a 1-minute mean).
///
/// We do not request `-data_flag-value` (SWOB-ML §4.6: 4 is incomplete, computed from a part of the
/// source data): values with it are accepted. For precipitation that is an hourly sum without some
/// of the minutes, lower than the real one by their precipitation; if we dropped it, a station
/// whose flag stays for a whole hour would have no precipitation for an hour (see
/// `docs/develop/source-notes/msc-swob.md`). Each requested flag adds 5 % to the response.
pub const ELEMENTS: [(&str, Metric); 9] = [
    ("air_temp", Metric::Temperature),
    ("dwpt_temp", Metric::DewPoint),
    ("rel_hum", Metric::RelativeHumidity),
    ("avg_wnd_spd_10m_pst2mts", Metric::WindSpeed),
    ("avg_wnd_dir_10m_pst2mts", Metric::WindDirection),
    ("stn_pres", Metric::PressureStation),
    ("mslp", Metric::PressureMsl),
    ("vis", Metric::Visibility),
    ("pcpn_amt_pst1hr", Metric::Precipitation1h),
];

/// Why a record was dropped as a whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    NoStationId,
    InvalidStationId,
    NoTime,
    FutureTime,
    NoGeometry,
    NoValidMetrics,
}

/// Why a single value was dropped (the other values of the record are kept).
#[derive(Debug, Clone, PartialEq)]
pub enum ValueDrop {
    Quality(f64),
    MissingUnit,
    Unit(String),
    OutOfRange(f32),
    /// Precipitation has accumulated since the beginning of the hour and not over the last hour
    /// ([`is_partial_hour`]).
    PartialHour,
}

/// A normalized record.
#[derive(Debug, Clone, PartialEq)]
pub struct Normalized {
    pub station: StationInfo,
    pub observation: Observation,
    pub dropped: Vec<(Metric, ValueDrop)>,
}

/// Counters of one poll, for the logs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub rows: usize,
    pub duplicates: usize,
    pub new_observations: usize,
    pub rejected: usize,
    /// Records from the future: not accepted until their time comes.
    pub deferred: usize,
    pub dropped_values: usize,
}

impl Stats {
    pub fn add(&mut self, other: Stats) {
        self.rows += other.rows;
        self.duplicates += other.duplicates;
        self.new_observations += other.new_observations;
        self.rejected += other.rejected;
        self.deferred += other.deferred;
        self.dropped_values += other.dropped_values;
    }
}

/// Records are parsed one by one: an invalid one is dropped. Otherwise, while it is in the polling
/// window, the data of the whole network would be lost because of it.
pub fn parse_page(body: &[u8]) -> Result<Page, serde_json::Error> {
    let raw: RawPage = serde_json::from_slice(body)?;
    let mut features = Vec::with_capacity(raw.features.len());
    for feature in &raw.features {
        match serde_json::from_str(feature.get()) {
            Ok(feature) => features.push(feature),
            Err(error) => tracing::debug!(%error, "malformed record"),
        }
    }
    Ok(Page {
        malformed: raw.features.len() - features.len(),
        features,
        links: raw.links,
    })
}

/// Converts one record to domain types: SI, checks of quality and ranges.
pub fn normalize(
    feature: &Feature,
    fetched_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Normalized, Rejection> {
    let p = &feature.properties;

    let msc_id = p.msc_id.as_deref().ok_or(Rejection::NoStationId)?;
    if !is_safe_id(msc_id) {
        return Err(Rejection::InvalidStationId);
    }
    let observed_at = p.observed_at.ok_or(Rejection::NoTime)?;
    if observed_at > now + Duration::minutes(MAX_CLOCK_SKEW_MIN) {
        return Err(Rejection::FutureTime);
    }
    let coords = feature
        .geometry
        .as_ref()
        .map(|g| g.coordinates.as_slice())
        .unwrap_or_default();
    let (lon, lat) = match coords {
        [lon, lat, ..] if lon.is_finite() && lat.is_finite() => (*lon, *lat),
        _ => return Err(Rejection::NoGeometry),
    };

    let mut metrics = Metrics::default();
    let mut dropped = Vec::new();
    for (name, metric) in ELEMENTS {
        match convert(metric, &element(&p.rest, name)) {
            Ok(Some(_))
                if metric == Metric::Precipitation1h
                    && is_partial_hour(&feature.id, observed_at) =>
            {
                dropped.push((metric, ValueDrop::PartialHour));
            }
            Ok(Some(v)) => *metric.slot(&mut metrics) = Some(v),
            Ok(None) => {}
            Err(reason) => dropped.push((metric, reason)),
        }
    }
    if metrics.is_empty() {
        return Err(Rejection::NoValidMetrics);
    }

    let id = StationId::new(Source::MscSwob.station_prefix(), msc_id);
    Ok(Normalized {
        station: StationInfo {
            id: id.clone(),
            source: Source::MscSwob,
            name: p.name.clone().unwrap_or_else(|| msc_id.to_owned()),
            lat,
            lon,
            elevation: coords.get(2).filter(|e| e.is_finite()).map(|e| *e as f32),
            aliases: StationAliases {
                icao: p.icao.clone(),
                wmo: p.wmo.clone(),
                tc: p.tc_id.clone(),
            },
        },
        observation: Observation {
            station: id,
            source: Source::MscSwob,
            observed_at,
            fetched_at,
            metrics,
        },
        dropped,
    })
}

/// Precipitation in this report is not over the last hour, although the element has the same name.
///
/// In one-minute reports `pcpn_amt_pst1hr` is a sum over a moving hour. The other stations send a
/// report once an hour, and in bad weather special ones too, and in those it is what has
/// accumulated since the beginning of the hour: 21:00 = 3.2 mm, 21:04 = 0. Measured on 13 Dec 2026:
/// this is so in all 17 pairs "an even hour with precipitation, followed by a special report"; at
/// frequent stations the value did not drop in any of the 127.
fn is_partial_hour(id: &str, observed_at: DateTime<Utc>) -> bool {
    !id.contains("-minute-") && observed_at.minute() != 0
}

/// `Ok(None)`: there is no value (this is not an error), `Err`: there is a value, but it is
/// unusable.
fn convert(metric: Metric, e: &Element) -> Result<Option<f32>, ValueDrop> {
    let Some(raw) = e.value else {
        return Ok(None);
    };
    if let Some(qa) = e.qa
        && qa != QA_PASSED
    {
        return Err(ValueDrop::Quality(qa));
    }
    let unit = e.uom.as_deref().ok_or(ValueDrop::MissingUnit)?;
    let si = to_si(metric, raw, unit).map_err(|err| ValueDrop::Unit(err.unit))?;
    if !metric.is_plausible(si) {
        return Err(ValueDrop::OutOfRange(si));
    }
    Ok(Some(si))
}

/// State between polls: which records have already been seen.
///
/// Polling goes with an overlapping window (otherwise late records are lost), so the same record
/// comes several times: we drop it by `id`.
#[derive(Debug, Default)]
pub struct Dedup {
    seen: HashMap<String, DateTime<Utc>>,
}

impl Dedup {
    /// Parses a page and adds only new records to `batch`.
    pub fn ingest(
        &mut self,
        page: Page,
        fetched_at: DateTime<Utc>,
        now: DateTime<Utc>,
        batch: &mut Batch,
    ) -> Stats {
        let mut stats = Stats {
            rows: page.features.len() + page.malformed,
            rejected: page.malformed,
            ..Stats::default()
        };
        for feature in page.features {
            if self.seen.contains_key(&feature.id) {
                stats.duplicates += 1;
                continue;
            }
            let seen_at = feature.properties.observed_at.unwrap_or(now);
            match normalize(&feature, fetched_at, now) {
                Ok(n) => {
                    for (metric, reason) in &n.dropped {
                        tracing::debug!(
                            station = %n.station.id,
                            metric = metric.name(),
                            ?reason,
                            "value dropped"
                        );
                    }
                    stats.dropped_values += n.dropped.len();
                    stats.new_observations += 1;
                    batch.stations.push(n.station);
                    batch.observations.push(n.observation);
                }
                // Its time has not come yet (by the clock of the station or by ours): we do not
                // remember the record, and the poll that returns it after that time will accept it
                // in the usual way. It will merge with the real report for the same minute like any
                // two.
                Err(Rejection::FutureTime) => {
                    tracing::debug!(id = %feature.id, "record from the future deferred");
                    stats.deferred += 1;
                    continue;
                }
                // Parsing again will not fix the rest.
                Err(reason) => {
                    tracing::debug!(id = %feature.id, ?reason, "record rejected");
                    stats.rejected += 1;
                }
            }
            self.seen.insert(feature.id, seen_at);
        }
        stats
    }

    /// Forgets records older than `cutoff`: the polling window will not return them any more.
    pub fn prune(&mut self, cutoff: DateTime<Utc>) {
        self.seen.retain(|_, t| *t >= cutoff);
    }

    pub fn contains(&self, id: &str) -> bool {
        self.seen.contains_key(id)
    }

    pub fn len(&self) -> usize {
        self.seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

// --- Tolerant parsing: missing values in SWOB may be `null`, an empty string or "MSNG". ---

fn value_as_f64(v: &serde_json::Value) -> Option<f64> {
    match v {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
    .filter(|f: &f64| f.is_finite())
}

fn lenient_string<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let v = Option::<serde_json::Value>::deserialize(d)?;
    Ok(match v {
        Some(serde_json::Value::String(s)) => Some(s.trim().to_owned()).filter(|s| !s.is_empty()),
        Some(serde_json::Value::Number(n)) => Some(n.to_string()),
        _ => None,
    })
}

/// Text that gets into the database and the API. We remove control characters: Postgres would not
/// accept a zero byte.
fn lenient_text<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let text = lenient_string(d)?.map(|s| s.replace(char::is_control, ""));
    Ok(text.filter(|s| !s.is_empty()))
}

fn lenient_time<'de, D: Deserializer<'de>>(d: D) -> Result<Option<DateTime<Utc>>, D::Error> {
    let v = Option::<String>::deserialize(d)?;
    Ok(v.and_then(|s| DateTime::parse_from_rfc3339(s.trim()).ok())
        .map(|t| t.with_timezone(&Utc)))
}
