//! Values from a network's response: checks, units and what is computed from them.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, TimeDelta, Utc};
use roxmltree::{Document, Node};
use serde::{Deserialize, Deserializer};
use ventus_core::derive::saturated;
use ventus_core::units::to_si;
use ventus_core::{Metric, Metrics, Observation, Source, StationAliases, StationId, StationInfo};

use crate::rain::TenMinuteRain;
use crate::values::{derived_dew_point, trace_as_zero};
use crate::{ProviderError, Span, is_safe_id};

/// A measurement time further in the future than this is a wrong clock, we do not accept it.
const MAX_AHEAD: TimeDelta = TimeDelta::minutes(5);

/// Measurements of one response by station and time.
#[derive(Debug)]
pub struct Readings {
    source: Source,
    stations: HashMap<StationId, StationInfo>,
    values: BTreeMap<(StationId, DateTime<Utc>), Metrics>,
    /// 10-minute precipitation: station, end of the period, mm.
    rain: Vec<(StationId, DateTime<Utc>, f32)>,
    /// Records that could not be parsed.
    pub malformed: usize,
    /// Values outside the physical range or in unknown units.
    pub dropped_values: usize,
    /// Observations from the future.
    pub deferred: usize,
    /// Stations from which we are still waiting for new measurements: the file is being updated, or
    /// the last hour is already there.
    pub pending: usize,
}

/// A station as the source describes it.
#[derive(Debug, Clone, Default)]
pub(super) struct Station<'a> {
    pub code: &'a str,
    pub name: &'a str,
    pub lat: f64,
    pub lon: f64,
    pub elevation: Option<f64>,
    /// WMO index or WIGOS id, if there is one.
    pub wmo: Option<&'a str>,
}

impl Station<'_> {
    /// `None`: the code cannot be used in an id, or there are no coordinates.
    pub fn info(&self, source: Source) -> Option<StationInfo> {
        let on_earth = (-90.0..=90.0).contains(&self.lat) && (-180.0..=180.0).contains(&self.lon);
        if !is_safe_id(self.code) || !on_earth || (self.lat == 0.0 && self.lon == 0.0) {
            return None;
        }
        // A WIGOS id has the WMO index at the end: `0-20000-0-06679`.
        let wmo = self.wmo.map(|w| w.strip_prefix("0-20000-0-").unwrap_or(w));
        let wmo = wmo.filter(|w| w.len() == 5 && w.bytes().all(|b| b.is_ascii_digit()));
        let name: String = self.name.chars().filter(|c| !c.is_control()).collect();
        Some(StationInfo {
            id: StationId::new(source.station_prefix(), self.code),
            source,
            name: name.trim().to_owned(),
            lat: self.lat,
            lon: self.lon,
            elevation: self.elevation.map(|e| e as f32).filter(|e| e.is_finite()),
            aliases: StationAliases {
                wmo: wmo.map(str::to_owned),
                ..StationAliases::default()
            },
        })
    }
}

impl Readings {
    pub fn new(source: Source) -> Self {
        Self {
            source,
            stations: HashMap::new(),
            values: BTreeMap::new(),
            rain: Vec::new(),
            malformed: 0,
            dropped_values: 0,
            deferred: 0,
            pending: 0,
        }
    }

    /// A station from the data itself. `None`: an invalid one, its values are skipped.
    pub(super) fn station(&mut self, station: &Station<'_>) -> Option<StationId> {
        let Some(info) = station.info(self.source) else {
            self.malformed += 1;
            return None;
        };
        let id = info.id.clone();
        self.stations.insert(id.clone(), info);
        Some(id)
    }

    /// A station whose coordinates are in the directory.
    pub(super) fn listed(&mut self, code: &str) -> Option<StationId> {
        if !is_safe_id(code) {
            self.malformed += 1;
            return None;
        }
        Some(StationId::new(self.source.station_prefix(), code))
    }

    /// A value in the units of the source. An invalid one is dropped and counted.
    pub(super) fn set(
        &mut self,
        station: &StationId,
        at: DateTime<Utc>,
        metric: Metric,
        value: f64,
        unit: &str,
    ) {
        let value = to_si(metric, value, unit).ok().map(|v| match metric {
            Metric::RelativeHumidity => saturated(v),
            // A trace: there was precipitation, but less than 0.1 mm.
            Metric::Precipitation1h if (-0.1..0.0).contains(&v) => 0.0,
            _ => v,
        });
        // Completely dry air does not exist: zero is a placeholder for a missing value.
        let stub = |v: f32| metric == Metric::RelativeHumidity && v <= 0.0;
        match value.filter(|v| metric.is_plausible(*v) && !stub(*v)) {
            Some(value) => {
                let metrics = self.values.entry((station.clone(), at)).or_default();
                *metric.slot(metrics) = Some(value);
            }
            None => self.dropped_values += 1,
        }
    }

    /// Precipitation over the 10 minutes that ended at `at`, mm.
    pub(super) fn rain(&mut self, station: &StationId, at: DateTime<Utc>, mm: f64) {
        let mm = trace_as_zero(mm);
        if Metric::Precipitation1h.is_plausible(mm as f32) {
            self.rain.push((station.clone(), at, mm as f32));
        } else {
            self.dropped_values += 1;
        }
    }

    /// Adds the response to a neighbouring request.
    pub fn merge(&mut self, other: Self) {
        self.stations.extend(other.stations);
        for (key, metrics) in other.values {
            self.values.entry(key).or_default().merge_from(&metrics);
        }
        self.rain.extend(other.rain);
        self.malformed += other.malformed;
        self.dropped_values += other.dropped_values;
        self.pending += other.pending;
    }

    pub fn take_stations(&mut self) -> HashMap<StationId, StationInfo> {
        std::mem::take(&mut self.stations)
    }

    /// Time of the freshest measurement not later than `now`: a time in the future is a wrong
    /// clock.
    pub(super) fn latest(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let times = self.values.keys().map(|(_, at)| *at);
        times.filter(|at| *at <= now).max()
    }

    /// Observations for `[span.from, span.to)`: values of the source, hourly precipitation from
    /// ten-minute values and the dew point where it is missing. `rain` is the ten-minute values of
    /// previous responses, the new ones are added to it.
    pub fn observations(
        &mut self,
        rain: &mut TenMinuteRain<StationId>,
        span: Span,
        fetched_at: DateTime<Utc>,
    ) -> Vec<Observation> {
        for (station, at, mm) in self.rain.drain(..) {
            rain.insert(&station, at, mm);
            // A station that has only a rain gauge has no other values.
            self.values.entry((station, at)).or_default();
        }
        let mut observations = Vec::with_capacity(self.values.len());
        for ((station, observed_at), mut metrics) in std::mem::take(&mut self.values) {
            if observed_at < span.from || observed_at >= span.to {
                continue;
            }
            if observed_at > fetched_at + MAX_AHEAD {
                self.deferred += 1;
                continue;
            }
            if metrics.precipitation_1h.is_none() {
                metrics.precipitation_1h = rain.hour(&station, observed_at);
            }
            if metrics.dew_point.is_none() {
                metrics.dew_point = derived_dew_point(&metrics);
            }
            if metrics.is_empty() {
                continue;
            }
            observations.push(Observation {
                station,
                source: self.source,
                observed_at,
                fetched_at,
                metrics,
            });
        }
        observations
    }
}

/// A station name fit for a URL and a topic: `Tartu-Tõravere` → `tartu-toravere`.
pub(super) fn slug(name: &str) -> String {
    let mut slug = String::with_capacity(name.len());
    for c in name.chars().flat_map(char::to_lowercase) {
        let c = match c {
            'ä' | 'ă' | 'â' => 'a',
            'õ' | 'ö' => 'o',
            'ü' => 'u',
            'î' => 'i',
            'š' | 'ș' | 'ş' => 's',
            'ț' | 'ţ' => 't',
            'ž' => 'z',
            'č' | 'ć' => 'c',
            'đ' => 'd',
            c if c.is_ascii_alphanumeric() => c,
            _ => '-',
        };
        if c != '-' || !(slug.is_empty() || slug.ends_with('-')) {
            slug.push(c);
        }
    }
    slug.truncate(slug.trim_end_matches('-').len());
    slug
}

/// Direction by the name of a compass point, degrees.
pub(super) fn compass(name: &str) -> Option<f64> {
    const POINTS: [&str; 16] = [
        "N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW",
        "NW", "NNW",
    ];
    let index = POINTS.iter().position(|point| *point == name)?;
    Some(index as f64 * 22.5)
}

/// A number; anything else is a missing value and not an invalid record: the neighbouring values
/// are not to blame.
pub(super) fn number<'de, D: Deserializer<'de>>(value: D) -> Result<Option<f64>, D::Error> {
    Ok(serde_json::Value::deserialize(value)?.as_f64())
}

pub(super) fn parse_xml(xml: &str) -> Result<Document<'_>, ProviderError> {
    Document::parse(xml).map_err(|e| ProviderError::Format(e.to_string()))
}

/// Non-empty text of a child XML element.
pub(super) fn child_text<'a>(node: Node<'a, '_>, name: &str) -> Option<&'a str> {
    let child = node.children().find(|n| n.has_tag_name(name))?;
    child.text().map(str::trim).filter(|text| !text.is_empty())
}
